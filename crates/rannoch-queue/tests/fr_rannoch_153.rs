//! FR-RANNOCH-153's scenarios, from `tests/features/fr_rannoch_153.feature`, one test each but
//! "The record's size does not slow a lane", whose test is in `src/lane.rs`, beside the lane's
//! read it counts; one that a lane's read is one snapshot of the store, for "A lane with one
//! worker runs its events in id order"; and one that a lane's read after finding nothing left to
//! do goes on from the last event it passed, for "a lane's start": "Every read after it goes on
//! from the cursor and does not grow." The lanes are this binary's settings file, loaded once
//! for the process: lanes `a` and `b` of one worker each, lane `long` of four, and lane `cd`, of
//! two `ty`s and one worker, beside the default lane, whose `ty` here is 40. Each test runs the real store, rannoch, `Events` and the queue over a
//! file of its own, and reads the record from `_events`. Every test runs with the clock frozen;
//! while a step waits at its gate, tokio does not move the clock on its own, so a test holding
//! one moves it by hand.

use std::fs;
use std::path::{Path, PathBuf};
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

/// The lanes beside the default and the scheduled lane.
const LANES: &str = "[lane.a]\ntys = [41]\n\n[lane.b]\ntys = [42]\n\n[lane.long]\ntys = [45]\nworkers = 4\n\n[lane.cd]\ntys = [46, 47]\n";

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

/// What the steps did, and their gate.
struct Steps {
    /// Each run's `ty`, `n` and when it started, in the order they started.
    ran: Mutex<Vec<(u16, u64, DateTime<Utc>)>>,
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
            going: Mutex::default(),
            gate: Mutex::new(gate),
            opened: Condvar::new(),
            arrived,
        };
        (Arc::new(steps), hears)
    }

    /// The run of `ty`'s event `n`: noted, and held while the gate is shut on it.
    fn run(&self, ty: u16, n: u64) {
        lock(&self.ran).push((ty, n, clock::now()));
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
    let sql = "SELECT s.status, json_extract(e.data, '$.n') FROM _events s
        JOIN _events e ON e.id = s.source
        WHERE e.ty = ?1 AND e.status = 0 AND s.status <> 0 ORDER BY s.id";
    let conn = ready(path)?;
    let mut select = conn.prepare(sql)?;
    let rows = select.query_map([ty], |r| Ok((r.get(0)?, r.get::<_, i64>(1)?)))?;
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
        // count less the runs before it.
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
