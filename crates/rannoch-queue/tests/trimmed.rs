//! #290 on a trimmed default lane: a `ty` leaves the store when its last event is trimmed, and
//! the queue's statement cache does not shrink with it, so the lanes' reads are not prepared
//! again when it returns. The test runs the real store, rannoch, `Events` wrapped in a `Trimmed`
//! and the queue, with this binary's settings file, loaded once for the process: trim on for the
//! default lane. It runs with the clock frozen.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rannoch_core::{Append, Config, Event, Rannoch, Sender, Status, Storage};
use rannoch_events::Events;
use rannoch_events_trim::Trimmed;
use rannoch_queue::{Chain, Flow, Flows, Queue, Row, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use rusqlite::{Connection, StatementStatus};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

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
    fn try_from(v: u16) -> std::result::Result<Self, ()> {
        Ok(Ty(v))
    }
}

/// The app's flows: for every `ty`, a step that sends its 2, then counts its run.
struct Counted(Arc<AtomicUsize>);

impl Flows<Ty, Value> for Counted {
    fn flow(&self, _ty: u16) -> Option<Arc<Flow<Ty, Value>>> {
        let ran = Arc::clone(&self.0);
        Some(Arc::new(Flow {
            run: Box::new(
                move |event: &Row,
                      _root: &Row,
                      sender: &Sender<Ty, Value>,
                      _: bool,
                      _: &Chain<'_>| {
                    let two = Event {
                        id: Uuid::nil(),
                        source: Some(event.id),
                        ty: Ty(event.ty),
                        data: Value::Null,
                        run_at: None,
                        status: Status::Processed,
                    };
                    sender.send(two).map_err(|e| e.to_string())?;
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
            ),
        }))
    }
}

/// Loads this binary's settings, once for the process.
fn settings() -> Result<()> {
    static LOADED: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let loaded = LOADED.get_or_init(|| {
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("queue-trimmed.toml");
        fs::write(&path, "[lane.default]\nevents_trim = true\n").map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())
    });
    Ok(loaded.clone()?)
}

/// The path of a new store for `name`, in a directory of its own.
fn store(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("queue-trimmed")
        .join(name);
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    Ok(dir.join("store.db"))
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// How many rows `_events` at `path` holds.
fn rows(path: &Path) -> Result<i64> {
    Ok(ready(path)?.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?)
}

/// Waits, 50 ms of the frozen clock at a time and up to five minutes of it, until `ready` holds.
async fn until(ready: impl Fn() -> Result<bool>) -> Result<()> {
    for _ in 0..6_000 {
        if ready()? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("not within five minutes of the frozen clock".into())
}

/// How many statements of the lanes' reads ran on the queue's connection, and how many of them
/// were prepared again, over `rounds` events of each of `tys` sent one at a time, each run and
/// trimmed before the next is sent. A statement's run count starts at 1 when it is prepared, so
/// one that ran before and counts 1 again was prepared again.
async fn prepared_again(name: &str, tys: &[u16], rounds: usize) -> Result<(usize, usize)> {
    settings()?;
    let path = store(name)?;
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending()? {
        store.apply()?;
    }
    let (signal, wake) = mpsc::unbounded_channel();
    let append = Trimmed::new(Events::new(ready(&path)?, signal));
    let rannoch = Rannoch::<Ty, Value>::open(Config {
        store: Some(store),
        append: Some(Arc::new(append) as Arc<dyn Append<Ty, Value>>),
        ..Config::default()
    })?;
    let (reads, again) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (read, prepared_again) = (Arc::clone(&reads), Arc::clone(&again));
    let mut seen = HashSet::new();
    let hook = move |event: TraceEvent<'_>| {
        if let TraceEvent::Profile(stmt, _) = event {
            let sql = stmt.sql();
            let of_a_read = ["SELECT e.id, ", "SELECT max(e.id)", "SELECT ty FROM"]
                .iter()
                .any(|start| sql.starts_with(start));
            if !of_a_read {
                return;
            }
            read.fetch_add(1, Ordering::SeqCst);
            let first_run = stmt.get_status(StatementStatus::Run) == 1;
            if !seen.insert(sql.into_owned()) && first_run {
                prepared_again.fetch_add(1, Ordering::SeqCst);
            }
        }
    };
    let mut conn = ready(&path)?;
    conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(hook))?;
    let ran = Arc::new(AtomicUsize::new(0));
    let flows = Arc::new(Counted(Arc::clone(&ran)));
    let settings = Settings::new(Duration::from_millis(100));
    let queue = Queue::start(conn, wake, rannoch.sender(), flows, settings);
    let each = tys.iter().cycle().take(tys.len() * rounds);
    for (sent, &ty) in (1..).zip(each) {
        let event = Event {
            id: Uuid::nil(),
            source: None,
            ty: Ty(ty),
            data: json!({}),
            run_at: None,
            status: Status::Added,
        };
        rannoch.sender().send(event)?;
        until(|| Ok(ran.load(Ordering::SeqCst) == sent && rows(&path)? == 0)).await?;
    }
    tokio::task::spawn_blocking(move || {
        rannoch.shutdown();
        queue.join()
    })
    .await??;
    Ok((reads.load(Ordering::SeqCst), again.load(Ordering::SeqCst)))
}

#[tokio::test(start_paused = true)]
async fn a_trimmed_default_lane_prepares_no_statement_again_when_a_ty_returns() -> Result<()> {
    for count in [3_u16, 6] {
        // Given a default lane with trim on, and four events of each of `count` `ty`s sent one at
        // a time, each run and trimmed before the next, so each `ty` leaves the store and returns
        let tys: Vec<u16> = (60..60 + count).collect();

        // When the queue runs them
        let (reads, again) = prepared_again(&format!("tys_{count}"), &tys, 4).await?;

        // Then no statement of the lanes' reads was prepared again
        println!("{count} tys: {reads} statements of the lanes' reads ran, {again} prepared again");
        assert!(reads > 0, "{count} tys");
        assert_eq!(again, 0, "{count} tys");
    }
    Ok(())
}
