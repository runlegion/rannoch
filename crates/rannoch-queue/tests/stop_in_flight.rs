//! A toy: the README's stop made while a run is still going. The README says: "To stop, drop
//! any signal sender the app kept, call `rannoch.shutdown()`, then `queue.join()`", and the docs
//! go on that every run that started then gets its result into the record, so that an event with
//! a 1 and no 2 or -1 after a proper stop cannot be. The existing tests stop the queue between
//! events; these stop it while a step is held at a gate, release the step during the stop, read
//! `_events`, then start again on the same store and note what runs again.
//!
//! Every test runs the real store, rannoch, `Events` and the queue over a file of its own, with
//! the clock frozen; while a step waits at its gate, or a join or a shutdown runs on a blocking
//! thread, tokio does not move the clock on its own, so a test moves it by hand. The lanes are
//! this binary's settings file: lane `one`, of one worker, and lane `many`, of three.
//!
//! Two wirings of the append's signal to the queue. `Direct` is the README's and the crate's
//! example's: the append holds the queue's signal sender, and the app keeps a clone. `Relay` is
//! the app's own: the append signals a channel of the app's and a task of the app's passes each
//! signal on to the queue, so the app can close the queue's signal while rannoch is still open.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::{Append, Config, Error, Event, Rannoch, Sender, Status, Storage};
use rannoch_events::Events;
use rannoch_queue::{Flow, Flows, Queue, Row, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The `ty` of lane `one`'s events, and of lane `many`'s.
const ONE: u16 = 51;
const MANY: u16 = 52;

/// The lanes beside the default and the scheduled lane.
const LANES: &str = "[lane.one]\ntys = [51]\n\n[lane.many]\ntys = [52]\nworkers = 3\n";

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

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What rannoch answered a run's send of its 2.
type Answer = std::result::Result<Status, Error>;

/// What the steps did, and the gate every run waits at while it is shut.
struct Steps {
    /// Each run, in the order they started: its `ty`, its `n` and whether the queue said it was
    /// cut short.
    ran: Mutex<Vec<(u16, u64, bool)>>,
    /// Each 2 a run sent, in the order sent: its event's `n` and what rannoch answered.
    sent: Mutex<Vec<(u64, Answer)>>,
    shut: Mutex<bool>,
    opened: Condvar,
    /// Told each run's `n` as it comes to the shut gate.
    arrived: mpsc::UnboundedSender<u64>,
}

impl Steps {
    /// Steps whose runs wait at the gate while `shut`; the receiver hears each one that comes to
    /// it.
    fn new(shut: bool) -> (Arc<Self>, mpsc::UnboundedReceiver<u64>) {
        let (arrived, hears) = mpsc::unbounded_channel();
        let steps = Self {
            ran: Mutex::default(),
            sent: Mutex::default(),
            shut: Mutex::new(shut),
            opened: Condvar::new(),
            arrived,
        };
        (Arc::new(steps), hears)
    }

    /// The run of `ty`'s event `n`: noted, and held while the gate is shut.
    fn run(&self, ty: u16, n: u64, cut_short: bool) {
        lock(&self.ran).push((ty, n, cut_short));
        let mut shut = lock(&self.shut);
        if *shut {
            let _ = self.arrived.send(n);
            while *shut {
                shut = self
                    .opened
                    .wait(shut)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
    }

    /// Opens the gate for good.
    fn open(&self) {
        *lock(&self.shut) = false;
        self.opened.notify_all();
    }

    /// Each run, sorted by `ty` and `n`: with several workers, runs start in any order.
    fn ran(&self) -> Vec<(u16, u64, bool)> {
        let mut ran = lock(&self.ran).clone();
        ran.sort_unstable();
        ran
    }

    /// Each 2 sent and what rannoch answered, sorted by `n`.
    fn sent(&self) -> Vec<(u64, Answer)> {
        let mut sent = lock(&self.sent).clone();
        sent.sort_unstable_by_key(|s| s.0);
        sent
    }
}

/// The app's flows: for every `ty`, a step that runs through `Steps`, then sends its 2 and notes
/// what rannoch answered.
struct Probe(Arc<Steps>);

impl Flows<Ty, Value> for Probe {
    fn flow(&self, _ty: u16) -> Option<Arc<Flow<Ty, Value>>> {
        let steps = Arc::clone(&self.0);
        Some(Arc::new(Flow {
            run: Box::new(
                move |event: &Row, _root: &Row, sender: &Sender<Ty, Value>, cut_short: bool| {
                    let data: Value =
                        serde_json::from_str(&event.data).map_err(|e| e.to_string())?;
                    let n = data["n"].as_u64().unwrap_or_default();
                    steps.run(event.ty, n, cut_short);
                    let two = Event {
                        id: Uuid::nil(),
                        source: Some(event.id),
                        ty: Ty(event.ty),
                        data: json!("ran"),
                        run_at: None,
                        status: Status::Processed,
                    };
                    let answer = sender.send(two);
                    lock(&steps.sent).push((n, answer));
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
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("stop_in_flight.toml");
        fs::write(&path, LANES).map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())
    });
    Ok(loaded.clone()?)
}

/// The path of a new store for the test `name`, in a directory of its own.
fn store(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("stop_in_flight")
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

/// How the app wires the append's signal to the queue.
#[derive(Debug, Clone, Copy)]
enum Wiring {
    /// The README's: the append holds the queue's signal sender, and the app keeps a clone.
    Direct,
    /// The app's own: the append signals a channel of the app's, and a task of the app's passes
    /// each signal on to the queue.
    Relay,
}

/// The app: rannoch, the queue running the steps, and the signal sender it kept or its relay.
struct App {
    rannoch: Rannoch<Ty, Value>,
    queue: Queue,
    /// `Direct`: the signal sender the app kept.
    kept: Option<mpsc::UnboundedSender<()>>,
    /// `Relay`: the task that passes the append's signals on to the queue, holding the queue's
    /// only signal sender.
    relay: Option<JoinHandle<()>>,
}

impl App {
    fn start(path: &Path, steps: &Arc<Steps>, wiring: Wiring) -> Result<Self> {
        settings()?;
        let store = Arc::new(Store::new(path.to_owned(), rannoch_core::migrator()));
        if store.pending()? {
            store.apply()?;
        }
        let (signal, wake) = mpsc::unbounded_channel();
        let (to_append, kept, relay) = match wiring {
            Wiring::Direct => (signal.clone(), Some(signal), None),
            Wiring::Relay => {
                let (to_relay, mut relayed) = mpsc::unbounded_channel::<()>();
                let relay = tokio::spawn(async move {
                    while relayed.recv().await.is_some() {
                        if signal.send(()).is_err() {
                            return;
                        }
                    }
                });
                (to_relay, None, Some(relay))
            }
        };
        let events = Events::new(ready(path)?, to_append);
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(Arc::new(events) as Arc<dyn Append<Ty, Value>>),
            ..Config::default()
        })?;
        let flows = Arc::new(Probe(Arc::clone(steps)));
        let settings = Settings::new(Duration::from_millis(100));
        let queue = Queue::start(ready(path)?, wake, rannoch.sender(), flows, settings);
        Ok(Self {
            rannoch,
            queue,
            kept,
            relay,
        })
    }
}

/// Moves the frozen clock on by hand, 50 ms at a time, `times` times, letting every task run.
async fn by_hand(times: u32) {
    for _ in 0..times {
        tokio::time::advance(Duration::from_millis(50)).await;
    }
}

/// The README's stop, made while runs wait at the gate: the app drops the signal sender it kept,
/// then shuts rannoch down and joins the queue, both on one blocking thread. The gate opens once
/// shutdown has begun, which a query shows by its `Closed`, so each run held there was still
/// running when shutdown was called and finishes during the stop.
async fn readme_stop(app: App, steps: &Steps) -> Result<()> {
    let App {
        rannoch,
        queue,
        kept,
        relay,
    } = app;
    let probe = rannoch.sender();
    drop(kept);
    let stopping = tokio::task::spawn_blocking(move || {
        rannoch.shutdown();
        queue.join()
    });
    // A query is refused `Config` here, no lane carrying queries, until shutdown has begun.
    while !matches!(probe.query(Ty(ONE), Value::Null), Err(Error::Closed)) {
        tokio::task::yield_now().await;
    }
    steps.open();
    stopping.await??;
    drop(relay);
    Ok(())
}

/// The stop the relay allows: the app ends its relay, which closes the queue's signal while
/// rannoch is still open, joins the queue, then shuts rannoch down. The gate opens once the join
/// has begun and the lanes have had a second of the clock to see their wake close.
async fn relay_stop(app: App, steps: &Steps) -> Result<()> {
    let App {
        rannoch,
        queue,
        kept,
        relay,
    } = app;
    drop(kept);
    if let Some(relay) = relay {
        relay.abort();
        let _ = relay.await;
    }
    let joining = tokio::task::spawn_blocking(move || queue.join());
    by_hand(20).await;
    if joining.is_finished() {
        return Err("the queue was joined while a run was going".into());
    }
    steps.open();
    joining.await??;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    Ok(())
}

/// A restart takes time: each rannoch stamps its ids with a counter of its own, so one opened in
/// the same frozen millisecond as the last can stamp ids below the last one's.
async fn restart_takes_time() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// Starts the app again on the store at `path`, the README's way and with the gate open, waits
/// until no event is left with no 2 and no -1, and a second more, then stops it the README's way
/// with nothing running. What its steps did.
async fn restart(path: &Path) -> Result<Arc<Steps>> {
    restart_takes_time().await;
    let (steps, _) = Steps::new(false);
    let app = App::start(path, &steps, Wiring::Direct)?;
    for _ in 0..6_000 {
        if left(path)? == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let App {
        rannoch,
        queue,
        kept,
        ..
    } = app;
    drop(kept);
    tokio::task::spawn_blocking(move || {
        rannoch.shutdown();
        queue.join()
    })
    .await??;
    Ok(steps)
}

/// An event of `ty` whose data is `{"n": n}`.
fn event(ty: u16, n: u64) -> Event<Ty, Value> {
    Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(ty),
        data: json!({ "n": n }),
        run_at: None,
        status: Status::Added,
    }
}

/// Sends an event of `ty` for each of `ns`.
fn send(rannoch: &Rannoch<Ty, Value>, ty: u16, ns: impl IntoIterator<Item = u64>) -> Result<()> {
    for n in ns {
        rannoch.sender().send(event(ty, n))?;
    }
    Ok(())
}

/// Each event of `ty` in the record at `path`, in id order: its `n`, and the status of each row
/// about it in id order.
fn record(path: &Path, ty: u16) -> Result<Vec<(u64, Vec<i64>)>> {
    let conn = ready(path)?;
    let sql = "SELECT id, json_extract(data, '$.n') FROM _events
        WHERE ty = ?1 AND source IS NULL ORDER BY id";
    let mut events = conn.prepare(sql)?;
    let found = events.query_map([ty], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
    let found = found.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut about = conn.prepare("SELECT status FROM _events WHERE source = ?1 ORDER BY id")?;
    let mut out = Vec::new();
    for (id, n) in found {
        let statuses = about.query_map([&id], |r| r.get::<_, i64>(0))?;
        let statuses = statuses.collect::<rusqlite::Result<Vec<i64>>>()?;
        out.push((u64::try_from(n)?, statuses));
    }
    Ok(out)
}

/// Each row about `ty`'s event `n` in the record at `path`, in id order: its status and data.
fn rows_about(path: &Path, ty: u16, n: u64) -> Result<Vec<(i64, String)>> {
    let conn = ready(path)?;
    let sql = "SELECT s.status, s.data FROM _events s JOIN _events e ON e.id = s.source
        WHERE e.ty = ?1 AND e.source IS NULL AND json_extract(e.data, '$.n') = ?2
        ORDER BY s.id";
    let mut select = conn.prepare(sql)?;
    let keys = rusqlite::params![ty, i64::try_from(n)?];
    let rows = select.query_map(keys, |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Each event in the record at `path` with a 1 and no 2 and no -1, in id order: its `ty` and
/// `n`. The docs say a proper stop leaves none.
fn one_and_no_result(path: &Path) -> Result<Vec<(u16, u64)>> {
    let conn = ready(path)?;
    let sql = "SELECT e.ty, json_extract(e.data, '$.n') FROM _events e
        WHERE e.source IS NULL
          AND EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status = 1)
          AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))
        ORDER BY e.id";
    let mut select = conn.prepare(sql)?;
    let rows = select.query_map([], |r| Ok((r.get::<_, u16>(0)?, r.get::<_, i64>(1)?)))?;
    let mut out = Vec::new();
    for row in rows {
        let (ty, n) = row?;
        out.push((ty, u64::try_from(n)?));
    }
    Ok(out)
}

/// How many events in the record at `path` have no 2 and no -1, started or not.
fn left(path: &Path) -> Result<i64> {
    let sql = "SELECT count(*) FROM _events e WHERE e.source IS NULL
        AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))";
    Ok(ready(path)?.query_row(sql, [], |r| r.get(0))?)
}

/// Prints the record of `ty` and each row about the events `ns`, for the report.
fn show(path: &Path, ty: u16, ns: impl IntoIterator<Item = u64>) -> Result<()> {
    println!("record of ty {ty}: {:?}", record(path, ty)?);
    for n in ns {
        println!("  rows about {n}: {:?}", rows_about(path, ty, n)?);
    }
    println!("  with a 1 and no result: {:?}", one_and_no_result(path)?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_readme_stop_under_a_running_step_leaves_its_event_with_a_1_and_no_2() -> Result<()> {
    // Predicted: lane `one` sends the event's 1 and its step waits at the gate. The README's stop
    // sets rannoch closed before the gate opens, so the step's 2 is refused `Closed` and never
    // written, while the last hand-over writes the 1: the record holds the event with a 1 and no
    // 2 or -1, which the docs say a proper stop never leaves. On restart the lane reads it again,
    // tells the run it was cut short, and it gets a second 1 and a 2.
    let path = store("one_in_flight")?;
    let (steps, mut arrived) = Steps::new(true);
    let app = App::start(&path, &steps, Wiring::Direct)?;
    send(&app.rannoch, ONE, [1])?;
    assert_eq!(arrived.recv().await, Some(1));

    readme_stop(app, &steps).await?;

    show(&path, ONE, [1])?;
    assert_eq!(steps.sent(), [(1, Err(Error::Closed))]);
    assert_eq!(record(&path, ONE)?, [(1, vec![1])]);
    assert_eq!(one_and_no_result(&path)?, [(ONE, 1)]);

    let again = restart(&path).await?;
    show(&path, ONE, [1])?;
    println!("ran again: {:?}", again.ran());
    assert_eq!(again.ran(), [(ONE, 1, true)]);
    assert_eq!(record(&path, ONE)?, [(1, vec![1, 1, 2])]);
    assert_eq!(one_and_no_result(&path)?, Vec::<(u16, u64)>::new());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_readme_stop_under_several_running_steps_leaves_each_with_a_1_and_no_2() -> Result<()> {
    // Predicted: lane `many`, of three workers, starts all three events, each step waiting at the
    // gate. The README's stop refuses all three 2s; the record holds the three with a 1 and no 2
    // or -1. On restart all three run again, each told it was cut short, and each gets a second 1
    // and a 2.
    let path = store("several_in_flight")?;
    let (steps, mut arrived) = Steps::new(true);
    let app = App::start(&path, &steps, Wiring::Direct)?;
    send(&app.rannoch, MANY, 1..=3)?;
    for _ in 0..3 {
        arrived.recv().await.ok_or("a step never started")?;
    }

    readme_stop(app, &steps).await?;

    show(&path, MANY, 1..=3)?;
    let refused = (1..=3).map(|n| (n, Err(Error::Closed))).collect::<Vec<_>>();
    assert_eq!(steps.sent(), refused);
    assert_eq!(
        record(&path, MANY)?,
        [(1, vec![1]), (2, vec![1]), (3, vec![1])]
    );
    assert_eq!(one_and_no_result(&path)?, [(MANY, 1), (MANY, 2), (MANY, 3)]);

    let again = restart(&path).await?;
    show(&path, MANY, 1..=3)?;
    println!("ran again: {:?}", again.ran());
    assert_eq!(
        again.ran(),
        [(MANY, 1, true), (MANY, 2, true), (MANY, 3, true)]
    );
    let each = (1..=3).map(|n| (n, vec![1, 1, 2])).collect::<Vec<_>>();
    assert_eq!(record(&path, MANY)?, each);
    assert_eq!(one_and_no_result(&path)?, Vec::<(u16, u64)>::new());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_readme_stop_leaves_the_events_waiting_behind_a_running_step_at_0() -> Result<()> {
    // Predicted: lane `one` starts event 1 and its step waits at the gate; events 2 to 5 wait
    // unread behind it. The README's stop refuses 1's 2, and the lane starts nothing more: its
    // next 1 would be refused, and its wake closes once the append drops. The record holds 1 with
    // a 1 and no 2, and 2 to 5 with no row about them. On restart 1 runs again, cut short, then 2
    // to 5 run for the first time.
    let path = store("waiting_behind")?;
    let (steps, mut arrived) = Steps::new(true);
    let app = App::start(&path, &steps, Wiring::Direct)?;
    send(&app.rannoch, ONE, 1..=5)?;
    assert_eq!(arrived.recv().await, Some(1));

    readme_stop(app, &steps).await?;

    show(&path, ONE, 1..=5)?;
    assert_eq!(steps.ran(), [(ONE, 1, false)]);
    assert_eq!(steps.sent(), [(1, Err(Error::Closed))]);
    let mut waiting = vec![(1, vec![1])];
    waiting.extend((2..=5).map(|n| (n, Vec::new())));
    assert_eq!(record(&path, ONE)?, waiting);
    assert_eq!(one_and_no_result(&path)?, [(ONE, 1)]);

    let again = restart(&path).await?;
    show(&path, ONE, 1..=5)?;
    println!("ran again: {:?}", again.ran());
    let mut ran = vec![(ONE, 1, true)];
    ran.extend((2..=5).map(|n| (ONE, n, false)));
    assert_eq!(again.ran(), ran);
    let mut done = vec![(1, vec![1, 1, 2])];
    done.extend((2..=5).map(|n| (n, vec![1, 2])));
    assert_eq!(record(&path, ONE)?, done);
    assert_eq!(one_and_no_result(&path)?, Vec::<(u16, u64)>::new());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn joining_the_queue_before_shutdown_waits_for_shutdown_and_so_is_no_stop() -> Result<()> {
    // Predicted: with the README's wiring the append holds the queue's signal sender until
    // shutdown drops it, so a join made first, after the app drops the sender it kept, does not
    // return while rannoch is open. Released, the step's 2 is accepted, and the lane, its wake
    // still open, goes on to run events 2 to 5 while the join waits. With nothing left to run the
    // join still waits; shutdown then lets it return. No event is left with a 1 and no result,
    // but only because the queue ran out of work: this order drains the lane, it does not stop
    // it. On restart nothing runs.
    let path = store("join_first")?;
    let (steps, mut arrived) = Steps::new(true);
    let app = App::start(&path, &steps, Wiring::Direct)?;
    send(&app.rannoch, ONE, 1..=5)?;
    assert_eq!(arrived.recv().await, Some(1));
    let App {
        rannoch,
        queue,
        kept,
        ..
    } = app;
    drop(kept);
    let joining = tokio::task::spawn_blocking(move || queue.join());
    by_hand(20).await;
    assert!(!joining.is_finished());

    steps.open();
    for _ in 0..6_000 {
        if left(&path)? == 0 {
            break;
        }
        by_hand(1).await;
    }
    by_hand(20).await;
    assert!(
        !joining.is_finished(),
        "the join returned with rannoch open"
    );
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    joining.await??;

    show(&path, ONE, [1])?;
    let ran: Vec<_> = (1..=5).map(|n| (ONE, n, false)).collect();
    assert_eq!(steps.ran(), ran);
    let each: Vec<_> = (1..=5).map(|n| (n, vec![1, 2])).collect();
    assert_eq!(record(&path, ONE)?, each);
    assert_eq!(one_and_no_result(&path)?, Vec::<(u16, u64)>::new());

    let again = restart(&path).await?;
    println!("ran again: {:?}", again.ran());
    assert_eq!(again.ran(), Vec::<(u16, u64, bool)>::new());
    assert_eq!(record(&path, ONE)?, each);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn closing_the_queues_signal_then_joining_then_shutting_down_writes_the_running_steps_2()
-> Result<()> {
    // Predicted: with the relay, the app ends it, which closes the queue's signal while rannoch is
    // still open; lane `one` sees its wake close and reads nothing more, and the join waits for
    // its step. Released, the step's 2 is accepted, and shutdown's last hand-over writes it. The
    // record holds 1 with its 1 and its 2, events 2 to 5 with no row about them, and no event with
    // a 1 and no result. On restart 2 to 5 run, none cut short, and 1 does not run again.
    let path = store("relay_one")?;
    let (steps, mut arrived) = Steps::new(true);
    let app = App::start(&path, &steps, Wiring::Relay)?;
    send(&app.rannoch, ONE, 1..=5)?;
    assert_eq!(arrived.recv().await, Some(1));

    relay_stop(app, &steps).await?;

    show(&path, ONE, 1..=5)?;
    assert_eq!(steps.ran(), [(ONE, 1, false)]);
    assert_eq!(steps.sent(), [(1, Ok(Status::Added))]);
    let mut waiting = vec![(1, vec![1, 2])];
    waiting.extend((2..=5).map(|n| (n, Vec::new())));
    assert_eq!(record(&path, ONE)?, waiting);
    assert_eq!(one_and_no_result(&path)?, Vec::<(u16, u64)>::new());

    let again = restart(&path).await?;
    show(&path, ONE, 1..=5)?;
    println!("ran again: {:?}", again.ran());
    let ran: Vec<_> = (2..=5).map(|n| (ONE, n, false)).collect();
    assert_eq!(again.ran(), ran);
    let each: Vec<_> = (1..=5).map(|n| (n, vec![1, 2])).collect();
    assert_eq!(record(&path, ONE)?, each);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn closing_the_queues_signal_then_joining_then_shutting_down_writes_every_running_2()
-> Result<()> {
    // Predicted: the same stop with lane `many`'s three steps waiting at the gate: the join waits
    // for all three, their 2s are accepted, and shutdown's last hand-over writes them. No event
    // is left with a 1 and no result, and on restart nothing runs.
    let path = store("relay_several")?;
    let (steps, mut arrived) = Steps::new(true);
    let app = App::start(&path, &steps, Wiring::Relay)?;
    send(&app.rannoch, MANY, 1..=3)?;
    for _ in 0..3 {
        arrived.recv().await.ok_or("a step never started")?;
    }

    relay_stop(app, &steps).await?;

    show(&path, MANY, 1..=3)?;
    let accepted: Vec<_> = (1..=3).map(|n| (n, Ok(Status::Added))).collect();
    assert_eq!(steps.sent(), accepted);
    let each: Vec<_> = (1..=3).map(|n| (n, vec![1, 2])).collect();
    assert_eq!(record(&path, MANY)?, each);
    assert_eq!(one_and_no_result(&path)?, Vec::<(u16, u64)>::new());

    let again = restart(&path).await?;
    println!("ran again: {:?}", again.ran());
    assert_eq!(again.ran(), Vec::<(u16, u64, bool)>::new());
    assert_eq!(record(&path, MANY)?, each);
    Ok(())
}
