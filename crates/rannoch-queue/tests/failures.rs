//! #108: each failure the queue meets about an event becomes one -1 for that event, whose data
//! names the reason. Each test runs the real store, rannoch, `Events`, the queue and the app's
//! one processor, `order`, whose up always fails, wired by rannoch-flow from a flow file; over
//! `_events` seeded from the app's forgr factory as a crash or a change to the app's `ty` leaves
//! it. A run that panics, the runs channel closing and a panic on the queue's task have no test
//! here. Every test runs with the clock frozen.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rannoch_core::clock::new_id;
use rannoch_core::forgr::_events;
use rannoch_core::{Append, Config, Rannoch};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Registry};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::Value;
use tokio::sync::mpsc;
use uuid::Uuid;

/// The app's `ty`: 80 to 87, and no other.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Ty(u16);
impl From<Ty> for u16 {
    fn from(t: Ty) -> u16 {
        t.0
    }
}
impl TryFrom<u16> for Ty {
    type Error = u16;
    fn try_from(v: u16) -> std::result::Result<Self, u16> {
        if (80..=87).contains(&v) {
            Ok(Ty(v))
        } else {
            Err(v)
        }
    }
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The app's one processor, at 87: it fails every order.
struct Order;

impl Processor for Order {
    type Input = Value;
    type Output = Value;
    fn up(&self, _: Value, _: Uuid) -> std::result::Result<Value, String> {
        Err("the order failed".to_owned())
    }
    fn down(&self, _: Value, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Writes the app's flow file and loads settings naming its folder, once for the process and
/// before rannoch opens.
fn settings() -> std::result::Result<(), String> {
    static DONE: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let write = || -> Result<()> {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("failures-flows");
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir)?;
        fs::write(
            dir.join("order.json"),
            r#"{"name": "order", "steps": [{"do": "order"}]}"#,
        )?;
        let settings = dir.with_extension("toml");
        fs::write(&settings, format!("[flow]\ndir = '{}'\n", dir.display()))?;
        Ok(rannoch_settings::load(&settings)?)
    };
    DONE.get_or_init(|| write().map_err(|e| e.to_string()))
        .clone()
}

/// A migrated store in a fresh directory `name`, applied by opening rannoch once.
async fn store(name: &str) -> Result<PathBuf> {
    settings()?;
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    let path = dir.join("store.db");
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    let config = Config {
        store: Some(store),
        ..Config::default()
    };
    let rannoch = Rannoch::<Ty, Value>::open(config)?;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    Ok(path)
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// A row for the app's forgr factory: id, source, ty, data, `run_at` and status.
type Seed<'a> = (&'a str, Option<&'a str>, i64, &'a str, Option<&'a str>, i64);

fn seed(path: &Path, rows: &[Seed<'_>]) -> Result<()> {
    let conn = ready(path)?;
    for &(id, source, ty, data, run_at, status) in rows {
        let row = _events::factory().id(id.to_owned()).ty(ty).data(data);
        let row = match source {
            Some(source) => row.source(source.to_owned()),
            None => row,
        };
        let row = match run_at {
            Some(at) => row.run_at(at.to_owned()),
            None => row,
        };
        row.status(status).insert(&conn)?;
    }
    Ok(())
}

/// The app: rannoch over the store with `Events` as its append, and the queue handing each event
/// to its processor.
struct App {
    signal: mpsc::UnboundedSender<()>,
    rannoch: Rannoch<Ty, Value>,
    queue: Queue,
}

impl App {
    fn start(path: &Path, settings: Settings) -> Result<Self> {
        let mut registry = Registry::default();
        registry.register("order", Ty(87), Order)?;
        let processor = Arc::new(Wired::read(registry)?);
        let (signal, wake) = mpsc::unbounded_channel();
        let events = Events::new(ready(path)?, signal.clone());
        let rannoch = Rannoch::open(Config {
            store: Some(Arc::new(Store::new(
                path.to_owned(),
                rannoch_core::migrator(),
            ))),
            append: Some(Arc::new(events) as Arc<dyn Append<Ty, Value>>),
            ..Config::default()
        })?;
        let queue = Queue::start(ready(path)?, wake, rannoch.sender(), processor, settings);
        Ok(Self {
            signal,
            rannoch,
            queue,
        })
    }

    /// Signals the queue twice, a pass apart, so an event it would take twice is taken twice.
    async fn signal_twice(&self) -> Result<()> {
        for _ in 0..2 {
            self.signal.send(())?;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(())
    }

    /// Stops the app; every event it sent is then on disk. Shutdown and join block, so they run
    /// through `spawn_blocking`.
    async fn stop(self) -> Result<()> {
        drop(self.signal);
        let (rannoch, queue) = (self.rannoch, self.queue);
        tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        })
        .await??;
        Ok(())
    }
}

/// One attempt and a short first wait.
fn once() -> Settings {
    Settings {
        attempts: 1,
        ..Settings::new(Duration::from_millis(100))
    }
}

/// The (status, ty, data) of each row whose source is `id`, in order of id.
fn about(path: &Path, id: &str) -> Result<Vec<(i64, i64, String)>> {
    let conn = ready(path)?;
    let sql = "SELECT status, ty, data FROM _events WHERE source = ?1 ORDER BY id";
    let mut select = conn.prepare(sql)?;
    let rows = select.query_map([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// `why` as the append writes the queue's text: a JSON string.
fn said(why: &str) -> String {
    Value::from(why).to_string()
}

fn id() -> String {
    new_id().to_string()
}

/// 357-364: the queue cannot send a status of the app's `T` for this event, so it writes the -1.
#[tokio::test(start_paused = true)]
async fn a_due_event_whose_ty_is_not_the_apps_gets_a_minus_1() -> Result<()> {
    let path = store("ty_not_the_apps").await?;
    let event = id();
    seed(&path, &[(&event, None, 9, r#"{"ticket":"t1"}"#, None, 0)])?;

    let app = App::start(&path, once())?;
    app.signal_twice().await?;
    app.stop().await?;

    assert_eq!(
        about(&path, &event)?,
        [(-1, 9, said("ty 9 is not the app's"))]
    );
    Ok(())
}

/// 426-428 and 447-457: a failed run whose retry's wait overflows.
#[tokio::test(start_paused = true)]
async fn a_failed_run_whose_retry_wait_overflows_gets_a_minus_1_and_no_retry() -> Result<()> {
    no_retry("retry_wait_overflows", Duration::MAX).await
}

/// The same, for a wait a `SignedDuration` holds that ends past `Timestamp::MAX`.
#[tokio::test(start_paused = true)]
async fn a_failed_run_whose_retry_would_pass_the_end_of_time_gets_a_minus_1_and_no_retry()
-> Result<()> {
    let ten_thousand_years = Duration::from_hours(24 * 366 * 10_000);
    no_retry("retry_past_the_end", ten_thousand_years).await
}

/// Runs an order that fails with `first_wait` too long to add: it gets no retry, and a -1 that
/// says why.
async fn no_retry(name: &str, first_wait: Duration) -> Result<()> {
    let path = store(name).await?;
    let event = id();
    seed(&path, &[(&event, None, 87, r#"{"order":"o1"}"#, None, 0)])?;
    let settings = Settings {
        attempts: 2,
        ..Settings::new(first_wait)
    };

    let app = App::start(&path, settings)?;
    app.signal_twice().await?;
    app.stop().await?;

    let rows = [
        (1, 87, said("taken")),
        (-1, 87, said("the order failed")),
        (-1, 87, said("its retry's wait overflows")),
        // Its -1 is not retried, so the step has ended for good, and its down's event takes it
        // back (FR-RANNOCH-147).
        (0, 87, r#"{"down":{"order":"o1"}}"#.to_owned()),
    ];
    assert_eq!(about(&path, &event)?, rows);
    Ok(())
}
