//! FR-RANNOCH-153's scenarios, from `tests/features/fr_rannoch_153.feature`, one test each but
//! "The record's size does not slow a lane", whose test is in `src/lane.rs`, beside the lane's
//! read it counts; one that a lane's read is one snapshot of the store, for "A lane with one
//! worker runs its events in id order"; one that a lane's read after finding nothing left to
//! do goes on from the last event it passed, for "a lane's start": "Every read after it goes on
//! from the cursor and does not grow"; one that with 30 `ty`s in the store a lane that has
//! started prepares no statement of its read again, for #290; and four at a batch of 64, for
//! what `toys/lane-batch` proved a batch keeps: id order across a lane's `ty`s, an event that
//! lands while a batch is held running in its turn, and a stop mid-batch of either kind. The
//! lanes are this binary's settings file, loaded once for the process: lanes `a` and `b` of one
//! worker each, lane `long` of four, lane `cd`, of two `ty`s and one worker, lane `eight`, of one
//! worker and a batch of 8, and lane `wide`, of two `ty`s, one worker and a batch of 64, beside
//! the default lane, whose `ty` here is 40. Each test runs the real store, rannoch, `Events` and
//! the queue over a file of its own, and reads the record from `_events`. Every test runs with
//! the clock frozen; while a step waits at its gate, tokio does not move the clock on its own, so
//! a test holding one moves it by hand.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rannoch_core::{Append, Config, Event, Rannoch, Sender, Status, Storage, clock};
use rannoch_events::Events;
use rannoch_queue::{Chain, Flow, Flows, Queue, Row, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use rusqlite::{Connection, StatementStatus};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The `ty` of the default lane's events, of lane `a`'s, lane `b`'s and lane `long`'s.
const COUNT: u16 = 40;
const A: u16 = 41;
const B: u16 = 42;
const LONG: u16 = 45;
/// The `ty`s of lane `cd`'s events, which its read takes as two ranges, 46's first.
const C: u16 = 46;
const D: u16 = 47;
/// The `ty` of lane `eight`'s events, and the two of lane `wide`'s, 49's range read first.
const EIGHT: u16 = 48;
const E: u16 = 49;
const F: u16 = 50;

/// The lanes beside the default and the scheduled lane.
const LANES: &str = "[lane.a]\ntys = [41]\n\n[lane.b]\ntys = [42]\n\n[lane.long]\ntys = [45]\nworkers = 4\n\n[lane.cd]\ntys = [46, 47]\n\n[lane.eight]\ntys = [48]\nbatch = 8\n\n[lane.wide]\ntys = [49, 50]\nbatch = 64\n";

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

/// The gate a run waits at while it is shut: every run of the `ty`, or only that of the `n` it
/// names.
type Gate = Option<(u16, Option<u64>)>;

/// A run: its `ty`, its `n`, when it started, and the steps' `reads` as it started.
type Ran = (u16, u64, DateTime<Utc>, usize);

/// What the steps did, and their gate.
struct Steps {
    /// Each run, in the order they started.
    ran: Mutex<Vec<Ran>>,
    /// How many reads of one lane the queue has made, when the app counts them.
    reads: AtomicUsize,
    /// How many runs are going, and the most that went at once.
    going: Mutex<(usize, usize)>,
    gate: Mutex<Gate>,
    opened: Condvar,
    /// Told each time a run comes to the shut gate.
    arrived: mpsc::UnboundedSender<()>,
}

impl Steps {
    /// Steps whose runs wait at `gate`; the receiver hears each one that comes to it.
    fn new(gate: Gate) -> (Arc<Self>, mpsc::UnboundedReceiver<()>) {
        let (arrived, hears) = mpsc::unbounded_channel();
        let steps = Self {
            ran: Mutex::default(),
            reads: AtomicUsize::new(0),
            going: Mutex::default(),
            gate: Mutex::new(gate),
            opened: Condvar::new(),
            arrived,
        };
        (Arc::new(steps), hears)
    }

    /// The run of `ty`'s event `n`: noted, and held while the gate is shut on it.
    fn run(&self, ty: u16, n: u64) {
        let reads = self.reads.load(Ordering::SeqCst);
        lock(&self.ran).push((ty, n, clock::now(), reads));
        {
            let mut going = lock(&self.going);
            going.0 += 1;
            going.1 = going.1.max(going.0);
        }
        let mut gate = lock(&self.gate);
        if gate.is_some_and(|(t, at)| t == ty && at.is_none_or(|at| at == n)) {
            let _ = self.arrived.send(());
            while gate.is_some() {
                gate = self
                    .opened
                    .wait(gate)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
        drop(gate);
        lock(&self.going).0 -= 1;
    }

    /// Opens the gate for good.
    fn open(&self) {
        *lock(&self.gate) = None;
        self.opened.notify_all();
    }

    /// The `n` of each run of `ty`, in the order they started.
    fn ns(&self, ty: u16) -> Vec<u64> {
        let ran = lock(&self.ran);
        ran.iter().filter(|r| r.0 == ty).map(|r| r.1).collect()
    }

    /// For each run of the `tys`, in the order they started, which of the lane's reads picked it
    /// up, counted from the read that picked up the first: 0 for that read, 1 for the next.
    fn reads_at_start(&self, tys: &[u16]) -> Vec<usize> {
        let ran = lock(&self.ran);
        let reads: Vec<usize> = ran
            .iter()
            .filter(|r| tys.contains(&r.0))
            .map(|r| r.3)
            .collect();
        let first = reads.first().copied().unwrap_or_default();
        reads.into_iter().map(|r| r - first).collect()
    }
}

/// The app's flows: for every `ty`, a step that runs through `Steps`, then sends its 2.
struct Probe(Arc<Steps>);

impl Flows<Ty, Value> for Probe {
    fn flow(&self, _ty: u16) -> Option<Arc<Flow<Ty, Value>>> {
        let steps = Arc::clone(&self.0);
        Some(Arc::new(Flow {
            run: Box::new(
                move |event: &Row,
                      _root: &Row,
                      sender: &Sender<Ty, Value>,
                      _: bool,
                      _: &Chain<'_>| {
                    let data: Value =
                        serde_json::from_str(&event.data).map_err(|e| e.to_string())?;
                    steps.run(event.ty, data["n"].as_u64().unwrap_or_default());
                    let two = Event {
                        id: Uuid::nil(),
                        source: Some(event.id),
                        ty: Ty(event.ty),
                        data: Value::Null,
                        run_at: None,
                        status: Status::Processed,
                    };
                    // Refused once rannoch has shut down under the run.
                    let _ = sender.send(two);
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
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("fr_rannoch_153.toml");
        fs::write(&path, LANES).map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())
    });
    Ok(loaded.clone()?)
}

/// The path of a new store for the test `name`, in a directory of its own.
fn store(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("fr_rannoch_153")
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

/// Rannoch over the store at `path`, its migrations applied, with `Events` as its append,
/// signalling on `signal`.
fn rannoch(path: &Path, signal: mpsc::UnboundedSender<()>) -> Result<Rannoch<Ty, Value>> {
    settings()?;
    let store = Arc::new(Store::new(path.to_owned(), rannoch_core::migrator()));
    if store.pending()? {
        store.apply()?;
    }
    let events = Events::new(ready(path)?, signal);
    Ok(Rannoch::open(Config {
        store: Some(store),
        append: Some(Arc::new(events) as Arc<dyn Append<Ty, Value>>),
        ..Config::default()
    })?)
}

/// The app: rannoch, and the queue running the steps.
struct App {
    rannoch: Rannoch<Ty, Value>,
    queue: Queue,
}

impl App {
    fn start(path: &Path, steps: &Arc<Steps>) -> Result<Self> {
        Self::start_with(path, steps, |_| Ok(()))
    }

    /// As `start`, with `hook` given the queue's connection before the queue starts.
    fn start_with(
        path: &Path,
        steps: &Arc<Steps>,
        hook: impl FnOnce(&mut Connection) -> Result<()>,
    ) -> Result<Self> {
        let (signal, wake) = mpsc::unbounded_channel();
        Self::open(path, steps, signal, wake, hook)
    }

    /// As `start`, with each read of `ty`'s range on the queue's connection counted in the
    /// steps' `reads`, so each run notes which of its lane's reads picked it up.
    fn counting(path: &Path, steps: &Arc<Steps>, ty: u16) -> Result<Self> {
        let (signal, wake) = mpsc::unbounded_channel();
        Self::open(path, steps, signal, wake, count_reads(steps, ty))
    }

    /// As `counting`, with the append's signals passed on to the queue by a relay the test can
    /// end, so it can close the queue's signal while rannoch is open.
    fn relayed(path: &Path, steps: &Arc<Steps>, ty: u16) -> Result<(Self, JoinHandle<()>)> {
        let (signal, wake) = mpsc::unbounded_channel();
        let (to_relay, mut relayed) = mpsc::unbounded_channel::<()>();
        let relay = tokio::spawn(async move {
            while relayed.recv().await.is_some() {
                if signal.send(()).is_err() {
                    return;
                }
            }
        });
        let app = Self::open(path, steps, to_relay, wake, count_reads(steps, ty))?;
        Ok((app, relay))
    }

    /// Rannoch with `Events` signalling on `signal`, and the queue woken by `wake`, with `hook`
    /// given the queue's connection before the queue starts.
    fn open(
        path: &Path,
        steps: &Arc<Steps>,
        signal: mpsc::UnboundedSender<()>,
        wake: mpsc::UnboundedReceiver<()>,
        hook: impl FnOnce(&mut Connection) -> Result<()>,
    ) -> Result<Self> {
        let rannoch = rannoch(path, signal)?;
        let flows = Arc::new(Probe(Arc::clone(steps)));
        let settings = Settings::new(Duration::from_millis(100));
        let mut conn = ready(path)?;
        hook(&mut conn)?;
        let queue = Queue::start(conn, wake, rannoch.sender(), flows, settings);
        Ok(Self { rannoch, queue })
    }

    /// Shuts rannoch down, which closes the queue's signal, then joins the queue. Both block, so
    /// they run through `spawn_blocking`.
    async fn stop(self) -> Result<()> {
        let Self { rannoch, queue } = self;
        tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        })
        .await??;
        Ok(())
    }

    /// Stops the app the clean way, while a run waits at the steps' gate: `relay` ends, which
    /// closes the queue's signal while rannoch is open; the queue is joined, which waits for that
    /// run, so the gate opens; then rannoch shuts down, which writes the run's 2.
    async fn stop_cleanly(self, relay: JoinHandle<()>, steps: &Steps) -> Result<()> {
        let Self { rannoch, queue } = self;
        relay.abort();
        let _ = relay.await;
        let joining = tokio::task::spawn_blocking(move || queue.join());
        for _ in 0..20 {
            tokio::time::advance(Duration::from_millis(50)).await;
        }
        if joining.is_finished() {
            return Err("the queue's join did not wait for the run at the gate".into());
        }
        steps.open();
        joining.await??;
        tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
        Ok(())
    }
}

/// A hook for the queue's connection that counts each read of `ty`'s range in the steps'
/// `reads`: one for each read of the lane that lists `ty`.
fn count_reads(steps: &Arc<Steps>, ty: u16) -> impl FnOnce(&mut Connection) -> Result<()> {
    let counted = Arc::clone(steps);
    move |conn| {
        let range = format!("e.ty = {ty} AND e.id > ?1");
        let hook = move |event: TraceEvent<'_>| {
            if let TraceEvent::Stmt(_, sql) = event
                && sql.starts_with("SELECT e.id, e.source")
                && sql.contains(&range)
            {
                counted.reads.fetch_add(1, Ordering::SeqCst);
            }
        };
        conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(hook))?;
        Ok(())
    }
}

/// A restart takes time: each rannoch stamps its ids with a counter of its own, so one opened in
/// the same frozen millisecond as the last can stamp ids below the last one's.
async fn restart_takes_time() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// An event of `ty` whose data is `{"n": n}`.
fn event(ty: u16, n: u64, run_at: Option<DateTime<Utc>>) -> Event<Ty, Value> {
    Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(ty),
        data: json!({ "n": n }),
        run_at,
        status: Status::Added,
    }
}

/// Sends an event of `ty` for each of `ns`.
fn send(rannoch: &Rannoch<Ty, Value>, ty: u16, ns: impl IntoIterator<Item = u64>) -> Result<()> {
    for n in ns {
        rannoch.sender().send(event(ty, n, None))?;
    }
    Ok(())
}

/// Each status about an event of `ty` in the record at `path`, in id order: the status and that
/// event's `n`.
fn about(path: &Path, ty: u16) -> Result<Vec<(i64, u64)>> {
    about_all(path, &[ty])
}

/// Each status about an event of any of the `tys` in the record at `path`, in id order: the
/// status and that event's `n`.
fn about_all(path: &Path, tys: &[u16]) -> Result<Vec<(i64, u64)>> {
    let list = tys
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT s.status, json_extract(e.data, '$.n') FROM _events s
        JOIN _events e ON e.id = s.source
        WHERE e.ty IN ({list}) AND e.status = 0 AND s.status <> 0 ORDER BY s.id"
    );
    let conn = ready(path)?;
    let mut select = conn.prepare(&sql)?;
    let rows = select.query_map([], |r| Ok((r.get(0)?, r.get::<_, i64>(1)?)))?;
    let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    let n = |n: i64| u64::try_from(n).unwrap_or_default();
    Ok(rows
        .into_iter()
        .map(|(status, at)| (status, n(at)))
        .collect())
}

/// How many events of `ty` have their 2 in the record at `path`.
fn done(path: &Path, ty: u16) -> Result<usize> {
    Ok(about(path, ty)?.iter().filter(|s| s.0 == 2).count())
}

/// How many events of the `tys` have landed in the record at `path`, finished or not.
fn landed(path: &Path, tys: &[u16]) -> Result<usize> {
    let list = tys
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT count(*) FROM _events WHERE status = 0 AND ty IN ({list})");
    let count: i64 = ready(path)?.query_row(&sql, [], |r| r.get(0))?;
    Ok(usize::try_from(count)?)
}

/// The 1 and then the 2 of each of `ns`, one event after another.
fn each_one_then_two(ns: impl IntoIterator<Item = u64>) -> Vec<(i64, u64)> {
    ns.into_iter().flat_map(|n| [(1, n), (2, n)]).collect()
}

/// Waits, 50 ms of the frozen clock at a time and up to five minutes of it, until `ready` holds
/// of the record at `path`; `by_hand` moves the clock itself, as a test holding a step at its gate
/// must.
async fn until(path: &Path, by_hand: bool, ready: impl Fn(&Path) -> Result<bool>) -> Result<()> {
    for _ in 0..6_000 {
        if ready(path)? {
            return Ok(());
        }
        let step = Duration::from_millis(50);
        if by_hand {
            tokio::time::advance(step).await;
        } else {
            tokio::time::sleep(step).await;
        }
    }
    Err("not within five minutes of the frozen clock".into())
}

#[tokio::test(start_paused = true)]
async fn a_lane_runs_its_events_in_order_one_at_a_time() -> Result<()> {
    // Given a lane with one worker and a hundred events sent to it
    let path = store("in_order")?;
    let (steps, _) = Steps::new(None);
    let app = App::start(&path, &steps)?;
    send(&app.rannoch, COUNT, 1..=100)?;

    // When the queue runs
    until(&path, false, |p| Ok(done(p, COUNT)? == 100)).await?;
    app.stop().await?;

    // Then the events run in id order
    assert_eq!(steps.ns(COUNT), (1..=100).collect::<Vec<_>>());
    // And each event's 1 is sent after the result of the event before it
    assert_eq!(about(&path, COUNT)?, each_one_then_two(1..=100));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_slow_lane_does_not_hold_up_another() -> Result<()> {
    // Given a step on one lane that does not finish
    let path = store("slow_lane")?;
    let (steps, mut arrived) = Steps::new(Some((A, None)));
    let app = App::start(&path, &steps)?;
    send(&app.rannoch, A, [1])?;
    arrived.recv().await.ok_or("lane a's step never started")?;

    // And fifty events sent to another lane
    send(&app.rannoch, B, 1..=50)?;

    // When the queue runs
    until(&path, true, |p| Ok(done(p, B)? == 50)).await?;

    // Then all fifty finish, while lane a's step has not
    assert_eq!(steps.ns(B), (1..=50).collect::<Vec<_>>());
    assert_eq!(about(&path, A)?, [(1, 1)]);
    steps.open();
    until(&path, false, |p| Ok(done(p, A)? == 1)).await?;
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn a_lane_for_long_work_runs_several_at_once() -> Result<()> {
    // Given a lane with four workers and a step that takes a long time
    let path = store("long_work")?;
    let (steps, mut arrived) = Steps::new(Some((LONG, None)));
    let app = App::start(&path, &steps)?;

    // When eight events are sent to it
    send(&app.rannoch, LONG, 1..=8)?;

    // Then four run at once
    for _ in 0..4 {
        arrived.recv().await.ok_or("a step never started")?;
    }
    for _ in 0..20 {
        tokio::time::advance(Duration::from_millis(50)).await;
    }
    let mut started = steps.ns(LONG);
    started.sort_unstable();
    assert_eq!(started, [1, 2, 3, 4]);
    assert_eq!(lock(&steps.going).0, 4);
    steps.open();
    until(&path, false, |p| Ok(done(p, LONG)? == 8)).await?;
    app.stop().await?;
    assert_eq!(lock(&steps.going).1, 4);

    // And their 1s are sent in id order
    let ones: Vec<u64> = about(&path, LONG)?
        .into_iter()
        .filter(|s| s.0 == 1)
        .map(|s| s.1)
        .collect();
    assert_eq!(ones, (1..=8).collect::<Vec<_>>());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lane_goes_on_from_where_it_was() -> Result<()> {
    // Given a lane that has finished sixty of a hundred events and is stopped: sixty run, then
    // the other forty sent while the queue is stopped
    let path = store("goes_on")?;
    let (first, _) = Steps::new(None);
    let app = App::start(&path, &first)?;
    send(&app.rannoch, COUNT, 1..=60)?;
    until(&path, false, |p| Ok(done(p, COUNT)? == 60)).await?;
    app.stop().await?;
    restart_takes_time().await;
    let (signal, _) = mpsc::unbounded_channel();
    let stopped = rannoch(&path, signal)?;
    send(&stopped, COUNT, 61..=100)?;
    tokio::task::spawn_blocking(move || stopped.shutdown()).await?;
    assert_eq!(about(&path, COUNT)?, each_one_then_two(1..=60));

    // When the queue starts again
    restart_takes_time().await;
    let (again, _) = Steps::new(None);
    let app = App::start(&path, &again)?;
    until(&path, false, |p| Ok(done(p, COUNT)? == 100)).await?;
    app.stop().await?;

    // Then the other forty run in id order
    assert_eq!(again.ns(COUNT), (61..=100).collect::<Vec<_>>());
    // And none of the sixty runs again
    assert_eq!(about(&path, COUNT)?, each_one_then_two(1..=100));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_event_caught_in_flight_runs_again() -> Result<()> {
    // Given the queue stopped while an event had its 1 and no 2 or -1: rannoch shuts down under
    // the 30th's run, so its 1 is written and its 2 refused
    let path = store("in_flight")?;
    let (first, mut arrived) = Steps::new(Some((COUNT, Some(30))));
    let app = App::start(&path, &first)?;
    send(&app.rannoch, COUNT, 1..=100)?;
    arrived.recv().await.ok_or("the 30th step never started")?;
    let App { rannoch, queue } = app;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    first.open();
    tokio::task::spawn_blocking(move || queue.join()).await??;
    let mut record = each_one_then_two(1..=29);
    record.push((1, 30));
    assert_eq!(about(&path, COUNT)?, record);

    // When the queue starts again
    restart_takes_time().await;
    let (again, _) = Steps::new(None);
    let app = App::start(&path, &again)?;
    until(&path, false, |p| Ok(done(p, COUNT)? == 100)).await?;
    app.stop().await?;

    // Then that event runs once more
    // And the events after it run in id order
    assert_eq!(again.ns(COUNT), (30..=100).collect::<Vec<_>>());
    record.extend(each_one_then_two(30..=100));
    assert_eq!(about(&path, COUNT)?, record);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_event_waits_for_its_time() -> Result<()> {
    // Given an event sent with a run_at an hour away; the store keeps a run_at to the
    // millisecond, so the test sends a whole one
    let path = store("scheduled")?;
    let (steps, _) = Steps::new(None);
    let app = App::start(&path, &steps)?;
    let hour = clock::now() + TimeDelta::hours(1);
    let run_at = DateTime::from_timestamp_millis(hour.timestamp_millis()).ok_or("no time")?;
    app.rannoch.sender().send(event(COUNT, 1, Some(run_at)))?;

    // When less than an hour has passed
    tokio::time::sleep(Duration::from_secs(3_599)).await;

    // Then it has not run
    assert_eq!(steps.ns(COUNT), Vec::<u64>::new());
    assert_eq!(about(&path, COUNT)?, Vec::<(i64, u64)>::new());

    // And once the hour has passed, it runs
    until(&path, false, |p| Ok(done(p, COUNT)? == 1)).await?;
    app.stop().await?;
    let ran = lock(&steps.ran).clone();
    assert_eq!(ran.len(), 1);
    assert!(ran[0].2 >= run_at, "ran at {} before {run_at}", ran[0].2);
    assert_eq!(about(&path, COUNT)?, each_one_then_two([1]));
    Ok(())
}

/// Writes `e9`, an event of `ty` 46, and `e10`, of `ty` 47, to the store at `path` in one
/// transaction, each at status 0 with its `n` as its data.
fn write_two(path: &Path, e9: Uuid, e10: Uuid) -> Result<()> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    let tx = conn.transaction()?;
    let insert = "INSERT INTO _events (id, source, ty, data, run_at, status)
        VALUES (?1, NULL, ?2, ?3, NULL, 0)";
    for (id, ty, n) in [(e9, C, 9), (e10, D, 10)] {
        let data = json!({ "n": n }).to_string();
        tx.execute(insert, rusqlite::params![id.to_string(), ty, data])?;
    }
    tx.commit()?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lanes_read_is_one_snapshot_of_the_store() -> Result<()> {
    // Given lane `cd`, of one worker, whose read of `ty` 46 finds nothing; as its read of `ty` 47
    // begins, E9, of 46, and E10, of 47, are written in one transaction, E9 stamped first
    let path = store("one_snapshot")?;
    let (steps, _) = Steps::new(None);
    let (e9, e10) = (clock::new_id(), clock::new_id());
    let wrote: Arc<Mutex<Option<std::result::Result<(), String>>>> = Arc::default();
    let pending = Arc::new(Mutex::new(Some(path.clone())));
    let outcome = Arc::clone(&wrote);
    let range = format!("e.ty = {D} ");
    let app = App::start_with(&path, &steps, move |conn| {
        let hook = move |event: TraceEvent<'_>| {
            if let TraceEvent::Stmt(_, sql) = event
                && sql.contains(&range)
                && let Some(path) = lock(&pending).take()
            {
                *lock(&outcome) = Some(write_two(&path, e9, e10).map_err(|e| e.to_string()));
            }
        };
        conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(hook))?;
        Ok(())
    })?;
    until(&path, false, |_| Ok(lock(&wrote).is_some())).await?;
    lock(&wrote).take().ok_or("E9 and E10 were not written")??;

    // When another lane's event is sent, and its batch's signal wakes every lane
    send(&app.rannoch, A, [1])?;
    until(&path, false, |p| Ok(done(p, C)? == 1 && done(p, D)? == 1)).await?;
    app.stop().await?;

    // Then E9 runs, and runs before E10
    let ran: Vec<(u16, u64)> = lock(&steps.ran)
        .iter()
        .filter(|r| r.0 == C || r.0 == D)
        .map(|r| (r.0, r.1))
        .collect();
    assert_eq!(ran, [(C, 9), (D, 10)]);
    Ok(())
}

/// The store steps of each run of lane `a`'s range and of the scheduled lane's `run_at` range,
/// in the order they ran, on a queue over `finished` events with their 1 and their 2 and nothing
/// left to do, half of them lane `a`'s and half the scheduled lane's: two reads of each, the
/// first at the queue's start and the next when another lane's batch wakes every lane.
async fn two_empty_reads(name: &str, finished: i64) -> Result<(Vec<i32>, Vec<i32>)> {
    let path = store(name)?;
    let (steps, _) = Steps::new(None);
    let a_reads: Arc<Mutex<Vec<i32>>> = Arc::default();
    let scheduled_reads: Arc<Mutex<Vec<i32>>> = Arc::default();
    let (a_seen, scheduled_seen) = (Arc::clone(&a_reads), Arc::clone(&scheduled_reads));
    let app = App::start_with(&path, &steps, move |conn| {
        let rows =
            "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < ?1 - 1),
            k(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM k WHERE k < 2)
            INSERT INTO _events (id, source, ty, data, run_at, status)
            SELECT printf('00000000-0000-7000-8000-%012x', 3 * n + k),
              CASE k WHEN 0 THEN NULL ELSE printf('00000000-0000-7000-8000-%012x', 3 * n) END,
              CASE n % 2 WHEN 0 THEN 41 ELSE 43 END, '{\"n\":0}',
              CASE WHEN k = 0 AND n % 2 = 1 THEN '2030-01-01T00:00:00Z' END, k
            FROM c CROSS JOIN k";
        conn.execute(rows, [finished])?;
        // Each statement's steps count from when it was prepared, so a run's own steps are the
        // count less the runs before it: the queue prepares no range again between its reads.
        let note = |runs: &Mutex<Vec<i32>>, steps: i32| {
            let mut runs = lock(runs);
            let before: i32 = runs.iter().sum();
            runs.push(steps - before);
        };
        let hook = move |event: TraceEvent<'_>| {
            if let TraceEvent::Profile(stmt, _) = event {
                let (sql, steps) = (stmt.sql(), stmt.get_status(StatementStatus::VmStep));
                if sql.starts_with("SELECT e.id, e.source") && sql.contains(&format!("e.ty = {A} "))
                {
                    note(&a_seen, steps);
                } else if sql.starts_with("SELECT e.id, e.run_at")
                    && sql.contains("INDEXED BY _events_scheduled")
                {
                    note(&scheduled_seen, steps);
                }
            }
        };
        conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(hook))?;
        Ok(())
    })?;
    let read = |n: usize| lock(&a_reads).len() >= n && lock(&scheduled_reads).len() >= n;
    until(&path, false, |_| Ok(read(1))).await?;
    send(&app.rannoch, B, [1])?;
    until(&path, false, |p| Ok(done(p, B)? == 1)).await?;
    until(&path, false, |_| Ok(read(2))).await?;
    app.stop().await?;
    let (a, scheduled) = (lock(&a_reads).clone(), lock(&scheduled_reads).clone());
    Ok((a, scheduled))
}

#[tokio::test(start_paused = true)]
async fn a_lane_that_found_nothing_left_to_do_goes_on_from_the_last_event_it_passed() -> Result<()>
{
    // Given queues over ten thousand and a hundred thousand finished events, lane `a`'s and the
    // scheduled lane's, and nothing left to do
    let mut next = Vec::new();
    for finished in [10_000_i64, 100_000] {
        // When each lane reads at the queue's start, finds nothing, and reads again on a signal
        let (a, scheduled) = two_empty_reads(&format!("empty_{finished}"), finished).await?;
        println!(
            "{finished} finished: lane a's range {a:?} steps, the scheduled lane's {scheduled:?}"
        );
        next.push((a[1], scheduled[1]));
    }

    // Then each lane's next read takes the same store steps on both
    assert_eq!(next[0], next[1]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn with_30_tys_in_the_store_a_lane_that_has_started_prepares_no_statement_again() -> Result<()>
{
    // Given the queue's connection, traced for each statement of a lane's read as it finishes:
    // each range, the last event a range passed, and the step through the store's `ty`s. A
    // statement's run count starts at 1 when it is prepared, so a read whose statement ran before
    // and counts 1 again was prepared again.
    let path = store("thirty_tys")?;
    let (steps, _) = Steps::new(None);
    let (reads, again) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (read, prepared_again) = (Arc::clone(&reads), Arc::clone(&again));
    let app = App::start_with(&path, &steps, move |conn| {
        let mut seen = std::collections::HashSet::new();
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
        conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(hook))?;
        Ok(())
    })?;

    // When two events of each of 30 `ty`s that no lane lists, 60 to 89, are sent after the queue
    // has started, and the default lane finds each `ty` in the store and runs its events
    let tys: Vec<u16> = (60..90).collect();
    for &ty in &tys {
        send(&app.rannoch, ty, 1..=2)?;
    }
    let twos =
        |p: &Path| -> Result<usize> { Ok(about_all(p, &tys)?.iter().filter(|s| s.0 == 2).count()) };
    until(&path, false, |p| Ok(twos(p)? == 60)).await?;
    app.stop().await?;

    // Then its reads, and every other lane's, prepared no statement again
    let (reads, again) = (reads.load(Ordering::SeqCst), again.load(Ordering::SeqCst));
    println!("{reads} statements of the lanes' reads ran, {again} of them prepared again");
    assert!(reads >= 60, "{reads}");
    assert_eq!(again, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lane_picks_up_a_batch() -> Result<()> {
    // Given a lane with one worker and a batch of eight, and twenty events sent to it
    let path = store("picks_up_a_batch")?;
    let (steps, _) = Steps::new(None);
    let app = App::counting(&path, &steps, EIGHT)?;
    send(&app.rannoch, EIGHT, 1..=20)?;

    // When the queue runs
    until(&path, false, |p| Ok(done(p, EIGHT)? == 20)).await?;
    app.stop().await?;

    // Then the lane reads its events eight at a time: the first eight from one read, the next
    // eight from the next, the last four from the one after
    let in_eights: Vec<usize> = (0..20).map(|i| i / 8).collect();
    assert_eq!(steps.reads_at_start(&[EIGHT]), in_eights);
    // And the events run in id order
    assert_eq!(steps.ns(EIGHT), (1..=20).collect::<Vec<_>>());
    // And each event's 1 is sent after the result of the event before it
    assert_eq!(about(&path, EIGHT)?, each_one_then_two(1..=20));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lane_stopped_with_events_picked_up() -> Result<()> {
    // Given a lane with a batch of eight that is stopped after it has run three of them: eight
    // sent, picked up in one read, and the app closing the queue's signal while the third runs,
    // joining the queue, then shutting rannoch down
    let path = store("stopped_with_events_picked_up")?;
    let (first, mut arrived) = Steps::new(Some((EIGHT, Some(3))));
    let (app, relay) = App::relayed(&path, &first, EIGHT)?;
    send(&app.rannoch, EIGHT, 1..=8)?;
    arrived.recv().await.ok_or("the third step never started")?;
    app.stop_cleanly(relay, &first).await?;
    assert_eq!(first.reads_at_start(&[EIGHT]), [0, 0, 0]);
    assert_eq!(about(&path, EIGHT)?, each_one_then_two(1..=3));

    // When the queue starts again
    restart_takes_time().await;
    let (again, _) = Steps::new(None);
    let app = App::start(&path, &again)?;
    until(&path, false, |p| Ok(done(p, EIGHT)? == 8)).await?;
    app.stop().await?;

    // Then the other five run once each, in id order
    assert_eq!(again.ns(EIGHT), (4..=8).collect::<Vec<_>>());
    // And none of the three runs again
    assert_eq!(about(&path, EIGHT)?, each_one_then_two(1..=8));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn at_a_batch_of_64_a_lane_of_two_tys_runs_its_events_in_id_order_across_them() -> Result<()>
{
    // Given lane `wide`, of one worker and a batch of 64, and a hundred events sent to it, of
    // `ty` 49 and 50 in turn, the first held at the gate
    let path = store("wide_two_tys")?;
    let ty = |n: u64| if n % 2 == 1 { E } else { F };
    let (steps, mut arrived) = Steps::new(Some((E, Some(1))));
    let app = App::counting(&path, &steps, E)?;
    for n in 1..=100 {
        send(&app.rannoch, ty(n), [n])?;
    }
    arrived.recv().await.ok_or("the first step never started")?;

    // When fifty more land, of each `ty` in turn, while the lane holds the rest of its first read
    for n in 101..=150 {
        send(&app.rannoch, ty(n), [n])?;
    }
    until(&path, true, |p| Ok(landed(p, &[E, F])? == 150)).await?;
    steps.open();
    let twos = |p: &Path| Ok(about_all(p, &[E, F])?.iter().filter(|s| s.0 == 2).count() == 150);
    until(&path, false, twos).await?;
    app.stop().await?;

    // Then every event runs in id order across both `ty`s, each to its result before the next
    // starts
    let ran: Vec<(u16, u64)> = lock(&steps.ran).iter().map(|r| (r.0, r.1)).collect();
    assert_eq!(ran, (1..=150).map(|n| (ty(n), n)).collect::<Vec<_>>());
    assert_eq!(about_all(&path, &[E, F])?, each_one_then_two(1..=150));
    // And the lane picked them up 64 at a time, merged across both ranges
    let in_64s: Vec<usize> = (0..150).map(|i| i / 64).collect();
    assert_eq!(steps.reads_at_start(&[E, F]), in_64s);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn at_a_batch_of_64_an_event_that_lands_while_a_batch_is_held_runs_in_its_turn() -> Result<()>
{
    // Given ten events sent to lane `wide`, picked up in one read, the first held at the gate
    let path = store("wide_lands")?;
    let (steps, mut arrived) = Steps::new(Some((E, Some(1))));
    let app = App::counting(&path, &steps, E)?;
    send(&app.rannoch, E, 1..=10)?;
    arrived.recv().await.ok_or("the first step never started")?;

    // When an eleventh lands while the lane holds the other nine
    send(&app.rannoch, E, [11])?;
    until(&path, true, |p| Ok(landed(p, &[E])? == 11)).await?;
    steps.open();
    until(&path, false, |p| Ok(done(p, E)? == 11)).await?;
    app.stop().await?;

    // Then it runs in its turn, after the ten, each to its result before the next starts
    assert_eq!(steps.ns(E), (1..=11).collect::<Vec<_>>());
    assert_eq!(about(&path, E)?, each_one_then_two(1..=11));
    // The ten from one read, the eleventh from the next
    let mut reads = vec![0; 10];
    reads.push(1);
    assert_eq!(steps.reads_at_start(&[E]), reads);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn at_a_batch_of_64_a_stop_under_a_run_mid_batch_runs_each_event_not_run_once_and_no_finished_one_again()
-> Result<()> {
    // Given a hundred events sent to lane `wide`, and rannoch shut down under the 30th's run,
    // which leaves the record a crash leaves: the 30th with a 1 and no result, 31 to 64 held
    // with no 1, 65 to 100 not yet read
    let path = store("wide_stop_under_a_run")?;
    let (first, mut arrived) = Steps::new(Some((E, Some(30))));
    let app = App::counting(&path, &first, E)?;
    send(&app.rannoch, E, 1..=100)?;
    arrived.recv().await.ok_or("the 30th step never started")?;
    let App { rannoch, queue } = app;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    first.open();
    tokio::task::spawn_blocking(move || queue.join()).await??;
    assert_eq!(first.reads_at_start(&[E]), [0; 30]);
    let mut record = each_one_then_two(1..=29);
    record.push((1, 30));
    assert_eq!(about(&path, E)?, record);

    // When the queue starts again
    restart_takes_time().await;
    let (again, _) = Steps::new(None);
    let app = App::start(&path, &again)?;
    until(&path, false, |p| Ok(done(p, E)? == 100)).await?;
    app.stop().await?;

    // Then the 30th runs once more, each of 31 to 100 runs once, in id order, and none of 1 to
    // 29 runs again
    assert_eq!(again.ns(E), (30..=100).collect::<Vec<_>>());
    record.extend(each_one_then_two(30..=100));
    assert_eq!(about(&path, E)?, record);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn at_a_batch_of_64_a_clean_stop_mid_batch_runs_each_event_not_run_once_and_no_finished_one_again()
-> Result<()> {
    // Given a hundred events sent to lane `wide`, and the app closing the queue's signal while
    // the 30th runs, joining the queue, then shutting rannoch down: the 30th finishes, and 31 to
    // 64, held, are dropped with no 1
    let path = store("wide_clean_stop")?;
    let (first, mut arrived) = Steps::new(Some((E, Some(30))));
    let (app, relay) = App::relayed(&path, &first, E)?;
    send(&app.rannoch, E, 1..=100)?;
    arrived.recv().await.ok_or("the 30th step never started")?;
    app.stop_cleanly(relay, &first).await?;
    assert_eq!(first.reads_at_start(&[E]), [0; 30]);
    assert_eq!(about(&path, E)?, each_one_then_two(1..=30));

    // When the queue starts again
    restart_takes_time().await;
    let (again, _) = Steps::new(None);
    let app = App::start(&path, &again)?;
    until(&path, false, |p| Ok(done(p, E)? == 100)).await?;
    app.stop().await?;

    // Then each of 31 to 100 runs once, in id order, and none of 1 to 30 runs again
    assert_eq!(again.ns(E), (31..=100).collect::<Vec<_>>());
    assert_eq!(about(&path, E)?, each_one_then_two(1..=100));
    Ok(())
}
