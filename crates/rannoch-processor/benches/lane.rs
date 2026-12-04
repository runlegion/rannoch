//! NFR-RANNOCH-024: the events a second one lane runs, end to end.
//!
//! On demand, not in CI: `cargo bench -p rannoch-processor --bench lane`, as the inbox bench in
//! rannoch-core runs. It sends 1,000,000 events of one `ty` from one producer through the real
//! queue, once to the default lane and once to a lane that lists the `ty` and has four workers,
//! each running a one-step `store` flow, and prints events a second from the first send to the
//! last event's 2 on disk. The lanes are the process's settings, so each run is a child process
//! of this binary, started with `LANE_BENCH` set to its lane.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage, clock};
use rannoch_events::Events;
use rannoch_processor::{FlowDoc, Processor, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::Store;
use rusqlite::Connection;
use serde_json::{Value, json};
use uuid::Uuid;

/// How many events the producer sends.
const EVENTS: usize = 1_000_000;

/// The `ty` of the events.
const ITEM: u16 = 12;

/// The app's `ty`.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Ty(u16);
impl From<Ty> for u16 {
    fn from(t: Ty) -> u16 {
        t.0
    }
}
impl TryFrom<u16> for Ty {
    type Error = ();
    fn try_from(v: u16) -> Result<Self, ()> {
        Ok(Ty(v))
    }
}

/// The flow of `ITEM`: one `store` step.
fn flows() -> Result<String, Box<dyn Error>> {
    let doc: FlowDoc = serde_json::from_value(json!({
        "name": "item", "ty": ITEM, "takes": {"n": "number"},
        "steps": [{"do": "store", "with": {"store": {"table": "items", "row": {"n": "$n"}}}}]
    }))?;
    check(&[("item.json".to_owned(), doc)], &[]).map_err(|errors| errors.join("\n").into())
}

fn main() -> Result<(), Box<dyn Error>> {
    if let Ok(lane) = std::env::var("LANE_BENCH") {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        return runtime.block_on(bench(&lane));
    }
    for lane in ["default", "listed"] {
        let status = Command::new(std::env::current_exe()?)
            .env("LANE_BENCH", lane)
            .status()?;
        if !status.success() {
            return Err(format!("the {lane} lane's run failed: {status}").into());
        }
    }
    Ok(())
}

async fn bench(lane: &str) -> Result<(), Box<dyn Error>> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("lane_bench_{lane}"));
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    let (path, settings) = (dir.join("store.db"), dir.join("app.toml"));
    // The default lane is the settings' default; the listed lane lists the `ty`, with 4 workers.
    let toml = match lane {
        "listed" => format!("[lane.items]\ntys = [{ITEM}]\nworkers = 4\n"),
        _ => String::new(),
    };
    fs::write(&settings, toml)?;

    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    store.apply()?;
    let ready = || -> Result<Connection, Box<dyn Error>> {
        match rannoch_store::open(&path, &rannoch_core::migrator())? {
            rannoch_store::Opened::Ready(conn) => Ok(conn),
            rannoch_store::Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
        }
    };
    ready()?.execute_batch("CREATE TABLE items (n INTEGER)")?;
    let processor = Arc::new(Processor::<Ty, Value>::new(
        &flows()?,
        Vec::new(),
        ready()?,
    )?);
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let append = Events::new(ready()?, signal.clone()).with_writes(processor.writes());
    let rannoch = Rannoch::open(Config {
        store: Some(store),
        append: Some(Arc::new(append) as Arc<dyn Append<Ty, Value>>),
        settings: Some(settings),
        ..Config::default()
    })?;
    let queue = Queue::start(
        ready()?,
        wake,
        rannoch.sender(),
        processor,
        Settings::new(Duration::from_millis(100)),
    );

    let sender = rannoch.sender();
    let read = ready()?;
    let start = clock::elapsed();
    for n in 0..EVENTS {
        sender.send(Event {
            id: Uuid::nil(),
            source: None,
            ty: Ty(ITEM),
            data: json!({ "n": n }),
            run_at: None,
            status: Status::Added,
        })?;
    }
    let sql = "SELECT count(*) FROM _events WHERE status = 2";
    while read.query_row(sql, [], |r| r.get::<_, i64>(0))? < i64::try_from(EVENTS)? {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let took = clock::elapsed() - start;

    drop(signal);
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    tokio::task::spawn_blocking(move || queue.join()).await??;
    let rate = f64::from(u32::try_from(EVENTS)?) / took.as_secs_f64();
    println!("{lane} lane: {EVENTS} events, {rate:.0} events/s end to end ({took:?})");
    fs::remove_dir_all(&dir)?;
    Ok(())
}
