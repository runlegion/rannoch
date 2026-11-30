//! The store flow's rate: N events, each writing one row through the built-in store step, sent
//! through Sender::send; the time until every one has its 2. The same source is built against
//! rannoch's crates as they are (toys/hood) and against the typed copies (toys/typed).
//!
//! Usage: rate <dir> <n>

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage};
use rannoch_events::Events;
use rannoch_processor::{FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const FLOWS: &str = r#"[
  ["other.json", {"name": "other", "ty": 44, "takes": {"a": "string", "b": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other",
      "row": {"a": "$a", "b": "$b"}}}}]}]
]"#;

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (dir, n): (PathBuf, i64) = (PathBuf::from(&args[1]), args[2].parse()?);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let (path, settings) = (dir.join("store.db"), dir.join("rannoch.config.toml"));
    // Settings text from the environment, to try lane settings.
    fs::write(&settings, std::env::var("RATE_SETTINGS").unwrap_or_default())?;
    rannoch_settings::load(&settings).map_err(|e| format!("settings: {e:?}"))?;
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending().map_err(|e| format!("{e:?}"))? {
        store.apply().map_err(|e| format!("{e:?}"))?;
    }
    let conn = ready(&path)?;
    conn.execute_batch("CREATE TABLE other (a TEXT, b TEXT, PRIMARY KEY (a, b))")?;
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let flows = check(&docs, &Vec::<Sig>::new()).map_err(|e| e.join("\n"))?;
    let processor: Processor<u16, Value> = Processor::new(&flows, Vec::new(), ready(&path)?)?;
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal).with_writes(processor.writes());
    let append: Arc<dyn Append<u16, Value>> = Arc::new(events);
    let rannoch = Rannoch::open(Config { store: Some(store), append: Some(append), settings: None })
        .map_err(|e| format!("open: {e:?}"))?;
    let sender = rannoch.sender();
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), Arc::new(processor),
        Settings::new(Duration::from_millis(100)));
    let start = Instant::now();
    for i in 0..n {
        let data = json!({"a": format!("a{i}"), "b": "x"});
        let event = Event { id: Uuid::nil(), source: None, ty: 44u16, data, run_at: None, status: Status::Added };
        sender.send(event).map_err(|e| format!("{e:?}"))?;
    }
    let sent = start.elapsed();
    // Polled seldom, so the poll is not what is measured.
    let done = loop {
        sleep(Duration::from_millis(100));
        let rows: i64 = conn.query_row("SELECT count(*) FROM other", [], |r| r.get(0))?;
        if rows >= n || start.elapsed() > Duration::from_secs(300) {
            break rows;
        }
    };
    let took = start.elapsed();
    #[allow(clippy::cast_precision_loss)]
    let rate = done as f64 / took.as_secs_f64();
    println!("{n} sent in {sent:?}; {done} rows written in {took:?}: {rate:.0} events/s");
    drop(sender);
    rannoch.shutdown();
    let _ = queue.join();
    Ok(())
}
