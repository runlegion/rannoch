// A queue that is only its loop (src/queue.rs), against its predictions. The predictions were
// written before the code, verbatim from the brief; each result is recorded beside it.
//
// Q1. Order: 100 events sent to one lane run in id order; each gets its 1 and then its 2, and no
//     event's 1 is sent before the previous event's result.
//     HELD: 100 of 100 in id order, each 1 then 2, no 1 before the previous result.
// Q2. One in hand: at no time does a lane have more than one event with a 1 and no 2 or -1.
//     HELD: the most in hand at once, over three lanes running together, was 1, 1 and 1.
// Q3. Lanes are independent: with a step that blocks on lane A, 50 events on lane B all finish.
//     HELD: lane B finished 50 of 50 while lane A's step stayed blocked.
// Q4. Restart, clean: after 60 of 100 events have run and the queue is stopped and started
//     again, the remaining 40 run in order and none of the 60 runs twice.
//     HELD: the second start ran exactly 61..=100, in order.
// Q5. Restart, in flight: when the queue stops with one event holding a 1 and no result, the
//     next start runs that event once more, then the rest in order.
//     HELD: stopped holding 30; the second start ran 30 once more, then 31..=100 in order.
// Q6. Start cost is flat: the time to find a lane's start point (its newest 1 and the first
//     event after it) with 1,000,000 finished events in `_events` is within 2x of the time with
//     10,000.
//     HELD for the lane's own history, release build: the default lane 6.1 -> 6.6 us (1.10x),
//     lane a 6.1 -> 6.6 us (1.08x). Not predicted, measured beside it: the default lane reads
//     one range of `_events_status_id` for every ty not listed, so with no work of its own and
//     the history on lane a it walks lane a's rows: 815 us -> 145,607 us (179x). The scheduled
//     lane's start walks back through every 1 when no scheduled event has ever run: 1.4 ms ->
//     185 ms.
// Q7. Read cost is flat: the time for one lane read (next event after the cursor) with
//     1,000,000 finished events behind the cursor is within 2x of the time with 10,000.
//     HELD for the lane's own history: the default lane 1.5 -> 1.7 us (1.11x), lane a 1.5 -> 1.6
//     us (1.08x). The default lane's idle read over lane a's history: 387 us -> 76,611 us (198x),
//     for the same cause as in Q6.
// Q8. Speed: 10,000 no-op single-step events through one lane run at no less than half the
//     events per second of the built rannoch-queue on the same events, same store, same
//     machine. (Kessel's confidence: 0.6.)
//     HELD: medians of three alternating rounds, built 92,750/s, the loop 85,812/s: 0.93x.
// Q9. Scheduled: an event with a `run_at` does not run before it and runs once the paused clock
//     is advanced past it.
//     HELD: not run 49 ms before its run_at; ran 357 us after it.
// Q10. Retry: a step that always fails gets exactly `attempts` runs, each after the first
//     waiting twice the wait before, and nothing is sent after the last -1.
//     HELD: 4 runs of 4; the waits between them 100, 200 and 400 ms; nothing after the last -1.
// Q11. Scheduled read cost: the time to find the earliest due scheduled event with 1,000,000
//     finished scheduled events in `_events` is within 2x of the time with 10,000. (Kessel
//     predicts this one FAILS: ordered by run_at there is no id cursor to skip the finished
//     ones. Measure it and say what the read does.)
//     FAILED, as predicted: 1,095 us -> 179,043 us (163.5x). The read scans `_events_scheduled`
//     whole, probes `_events_source` for each scheduled event ever written to drop the ones
//     with a result, and sorts what is left by run_at in a temp b-tree. The scheduled start
//     stayed flat (3.2 -> 3.6 us), since here the newest 1 is a scheduled one.
// Q12. Size: the loop, without tests, is at most 150 lines.
//     FAILED: 244 lines (src/queue.rs after rustfmt). About 30 are the chain walk and the retry,
//     25 the stop and the fan-out of the append's one signal, 20 parsing a row into an event, 15
//     the scheduled lane's own reads and its wait for its result on disk, and about 25 rustfmt's
//     defaults breaking struct literals and a signature the loop could write on one line each.
//
// The measurements (Q6, Q7, Q8, Q11) run in real time and are ignored by default; run each
// alone: `cargo test -p rannoch-toy-proofs --test queue <name> -- --ignored --nocapture`.

mod common;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use common::{Result, db, one_at_a_time, pending, queue, rows, settings, settle};
use rannoch_core::{Event, Status, Storage, clock};
use rannoch_store::{Opened, Store};
use rannoch_toy_proofs::{App, Options, Processor, Record, Registry, Ty, queue as lanes};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use uuid::Uuid;

/// The default lane's `ty`s: a step that counts, a no-op step, and a step that always fails.
const COUNT: u16 = 40;
const NOOP: u16 = 43;
const FAIL: u16 = 44;
/// Lane a's and lane b's `ty`s.
const A: u16 = 41;
const B: u16 = 42;
/// The lanes this binary's settings give beside the default and the scheduled lane.
const LANES: &str = "[lane.a]\ntys = [41]\n\n[lane.b]\ntys = [42]\n";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---- the steps ----

/// What the steps did, each run's step, `n` and time; and the one run that waits at the gate.
struct Runs {
    log: Mutex<Vec<(&'static str, u64, DateTime<Utc>)>>,
    gate: Mutex<Option<(&'static str, u64)>>,
    opened: Condvar,
    entered: mpsc::UnboundedSender<()>,
}

impl Runs {
    /// Runs whose step `gate` names waits in its up for `open`; the receiver hears it arrive.
    fn new(gate: Option<(&'static str, u64)>) -> (Arc<Self>, mpsc::UnboundedReceiver<()>) {
        let (entered, arrived) = mpsc::unbounded_channel();
        let runs = Self {
            log: Mutex::default(),
            gate: Mutex::new(gate),
            opened: Condvar::new(),
            entered,
        };
        (Arc::new(runs), arrived)
    }

    fn enter(&self, name: &'static str, n: u64) {
        lock(&self.log).push((name, n, clock::now()));
        let mut gate = lock(&self.gate);
        if *gate == Some((name, n)) {
            let _ = self.entered.send(());
            while gate.is_some() {
                gate = self
                    .opened
                    .wait(gate)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
    }

    fn open(&self) {
        *lock(&self.gate) = None;
        self.opened.notify_all();
    }

    /// The `n` of each run of `name`, in the order they ran.
    fn ns(&self, name: &str) -> Vec<u64> {
        lock(&self.log)
            .iter()
            .filter(|r| r.0 == name)
            .map(|r| r.1)
            .collect()
    }

    /// When each run of `name` started.
    fn times(&self, name: &str) -> Vec<DateTime<Utc>> {
        lock(&self.log)
            .iter()
            .filter(|r| r.0 == name)
            .map(|r| r.2)
            .collect()
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct N {
    n: u64,
}

/// A step that notes its run, waits at the gate when it is the gate's, and fails when told to.
struct Probe {
    name: &'static str,
    fails: bool,
    runs: Arc<Runs>,
}

impl Processor for Probe {
    type Input = N;
    type Output = N;
    fn up(&self, input: N, _first: Uuid) -> std::result::Result<N, String> {
        self.runs.enter(self.name, input.n);
        if self.fails {
            return Err(format!("{} failed", self.name));
        }
        Ok(input)
    }
    fn down(&self, _input: N, _first: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// A step that does nothing.
struct Noop;

impl Processor for Noop {
    type Input = Value;
    type Output = Value;
    fn up(&self, _input: Value, _first: Uuid) -> std::result::Result<Value, String> {
        Ok(Value::Null)
    }
    fn down(&self, _input: Value, _first: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

fn registry(runs: &Arc<Runs>) -> Result<Registry> {
    let mut registry = Registry::default();
    let steps = [
        ("count", COUNT, false),
        ("a", A, false),
        ("b", B, false),
        ("fail", FAIL, true),
    ];
    for (name, ty, fails) in steps {
        let runs = Arc::clone(runs);
        let probe = Probe { name, fails, runs };
        registry
            .register(name, ty, probe)
            .map_err(|e| format!("{e:?}"))?;
    }
    registry
        .register("noop", NOOP, Noop)
        .map_err(|e| format!("{e:?}"))?;
    Ok(registry)
}

// ---- the app ----

/// A path for a new store, with this binary's settings loaded.
fn store(name: &str) -> Result<PathBuf> {
    settings(LANES)?;
    db(name)
}

/// The app over `db` on the toy's loop, with `settings` for the queue.
fn start(db: &Path, runs: &Arc<Runs>, settings: rannoch_queue::Settings) -> Result<App> {
    let options = Options::new(settings);
    Ok(App::start_loop(db, registry(runs)?, options).map_err(|e| format!("{e:?}"))?)
}

/// Sends an event of `ty` for each `n`.
fn send(app: &App, ty: u16, ns: impl IntoIterator<Item = u64>) -> Result<()> {
    for n in ns {
        common::send(app, ty, json!({ "n": n }))?;
    }
    Ok(())
}

// ---- reads of the record ----

/// Each status about an event of `ty`, in id order: the status and the event's `n`.
fn about(rows: &[Record], ty: u16) -> Vec<(i64, u64)> {
    let n_of: HashMap<Uuid, u64> = rows
        .iter()
        .filter(|r| r.status == 0 && r.ty == ty)
        .map(|r| (r.id, r.data["n"].as_u64().unwrap_or(0)))
        .collect();
    rows.iter()
        .filter(|r| r.status != 0)
        .filter_map(|r| Some((r.status, *n_of.get(&r.source?)?)))
        .collect()
}

/// How many events of `ty` have a 2.
fn done(rows: &[Record], ty: u16) -> usize {
    about(rows, ty).iter().filter(|(s, _)| *s == 2).count()
}

/// The 1 and then the 2 of each of `ns`, in turn.
fn one_then_two(ns: impl IntoIterator<Item = u64>) -> Vec<(i64, u64)> {
    ns.into_iter().flat_map(|n| [(1, n), (2, n)]).collect()
}

/// The most events of `tys` with a 1 and no 2 or -1 at once, reading the record in id order.
fn most_in_hand(rows: &[Record], tys: &[u16]) -> usize {
    let (mut held, mut most) = (HashSet::new(), 0);
    for r in rows.iter().filter(|r| tys.contains(&r.ty)) {
        match (r.status, r.source) {
            (1, Some(s)) => {
                held.insert(s);
            }
            (2 | -1, Some(s)) => {
                held.remove(&s);
            }
            _ => {}
        }
        most = most.max(held.len());
    }
    most
}

/// Polls `_events` every 50 ms of the frozen clock, moved by hand: while a step waits at the gate,
/// tokio does not move the clock on its own.
async fn advance_until(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
    for _ in 0..4000 {
        tokio::time::advance(Duration::from_millis(50)).await;
        let rows = rows(db)?;
        if done(&rows) {
            return Ok(rows);
        }
    }
    Err("not done within 200 s of the frozen clock".into())
}

// ---- Q1 to Q5, Q9 and Q10, on the frozen clock ----

#[tokio::test(start_paused = true)]
async fn q1_a_hundred_events_on_one_lane_run_in_id_order_each_1_then_2() -> Result<()> {
    let _one = one_at_a_time().await;
    let db = store("q1")?;
    let (runs, _) = Runs::new(None);
    let app = start(&db, &runs, queue())?;
    send(&app, COUNT, 1..=100)?;
    let rows = settle(&db, |rows| done(rows, COUNT) == 100).await?;
    app.stop().await?;

    assert_eq!(runs.ns("count"), (1..=100).collect::<Vec<_>>());
    // In the record's id order: 1, 2 of the first; 1, 2 of the second; and so on.
    assert_eq!(about(&rows, COUNT), one_then_two(1..=100));
    println!("Q1: 100 of 100 in id order, each 1 then 2, no 1 before the previous result");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn q2_no_lane_holds_more_than_one_event_with_a_1_and_no_result() -> Result<()> {
    let _one = one_at_a_time().await;
    let db = store("q2")?;
    let (runs, _) = Runs::new(None);
    let app = start(&db, &runs, queue())?;
    send(&app, COUNT, 1..=100)?;
    send(&app, A, 1..=50)?;
    send(&app, B, 1..=50)?;
    let finished = |rows: &[Record]| done(rows, COUNT) + done(rows, A) + done(rows, B) == 200;
    let rows = settle(&db, finished).await?;
    app.stop().await?;

    let most = [[COUNT], [A], [B]].map(|tys| most_in_hand(&rows, &tys));
    println!("Q2: the most in hand at once, default, a, b: {most:?}");
    assert_eq!(most, [1, 1, 1]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn q3_a_step_that_blocks_lane_a_does_not_hold_up_lane_b() -> Result<()> {
    let _one = one_at_a_time().await;
    let db = store("q3")?;
    let (runs, mut arrived) = Runs::new(Some(("a", 1)));
    let app = start(&db, &runs, queue())?;
    send(&app, A, [1])?;
    send(&app, B, 1..=50)?;
    arrived.recv().await.ok_or("lane a's step never started")?;

    let rows = advance_until(&db, |rows| done(rows, B) == 50).await?;
    println!(
        "Q3: lane b finished {} of 50 while lane a's step blocked",
        done(&rows, B)
    );
    assert_eq!(about(&rows, A), [(1, 1)]);
    assert_eq!(runs.ns("b"), (1..=50).collect::<Vec<_>>());
    assert_eq!(most_in_hand(&rows, &[B]), 1);

    runs.open();
    let rows = settle(&db, |rows| done(rows, A) == 1).await?;
    app.stop().await?;
    assert_eq!(about(&rows, A), one_then_two([1]));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn q4_after_a_clean_stop_at_60_the_next_start_runs_the_other_40_in_order() -> Result<()> {
    let _one = one_at_a_time().await;
    let db = store("q4")?;
    let (runs, mut arrived) = Runs::new(Some(("count", 60)));
    let app = start(&db, &runs, queue())?;
    send(&app, COUNT, 1..=100)?;
    arrived.recv().await.ok_or("the 60th step never started")?;
    // The 60th is running: the loop closes, so it reads nothing after it, then the 60th finishes.
    app.close();
    runs.open();
    app.stop().await?;

    let rows = rows(&db)?;
    assert_eq!(about(&rows, COUNT), one_then_two(1..=60));
    assert_eq!(pending(&rows).len(), 40);

    // A restart takes time. Two rannochs stamping in one frozen millisecond, each with an id
    // counter of its own, give ids whose order is not the order they were sent in.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (again, _) = Runs::new(None);
    let app = start(&db, &again, queue())?;
    let rows = settle(&db, |rows| done(rows, COUNT) == 100).await?;
    app.stop().await?;
    println!("Q4: the second start ran {:?}", again.ns("count"));
    assert_eq!(again.ns("count"), (61..=100).collect::<Vec<_>>());
    assert_eq!(about(&rows, COUNT), one_then_two(1..=100));
    assert_eq!(most_in_hand(&rows, &[COUNT]), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn q5_an_event_left_with_a_1_and_no_result_runs_once_more_at_the_next_start() -> Result<()> {
    let _one = one_at_a_time().await;
    let db = store("q5")?;
    let (runs, mut arrived) = Runs::new(Some(("count", 30)));
    let app = start(&db, &runs, queue())?;
    send(&app, COUNT, 1..=100)?;
    arrived.recv().await.ok_or("the 30th step never started")?;
    // Rannoch shuts down under the 30th's run: its 1 is on disk, and its 2 is refused.
    let loop_ = app.kill().await?;
    runs.open();
    loop_.join().await;

    let rows = rows(&db)?;
    let mut first = one_then_two(1..=29);
    first.push((1, 30));
    assert_eq!(about(&rows, COUNT), first);
    assert_eq!(runs.ns("count"), (1..=30).collect::<Vec<_>>());

    // A restart takes time. Two rannochs stamping in one frozen millisecond, each with an id
    // counter of its own, give ids whose order is not the order they were sent in.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (again, _) = Runs::new(None);
    let app = start(&db, &again, queue())?;
    let rows = settle(&db, |rows| done(rows, COUNT) == 100).await?;
    app.stop().await?;
    println!("Q5: the second start ran {:?}", again.ns("count"));
    assert_eq!(again.ns("count"), (30..=100).collect::<Vec<_>>());
    // The 30th has its first 1, then a second as it runs again, then its 2.
    let mut all = one_then_two(1..=29);
    all.extend([(1, 30)]);
    all.extend(one_then_two(30..=100));
    assert_eq!(about(&rows, COUNT), all);
    assert_eq!(most_in_hand(&rows, &[COUNT]), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn q9_a_scheduled_event_does_not_run_before_its_run_at_and_runs_once_it_passes() -> Result<()>
{
    let _one = one_at_a_time().await;
    let db = store("q9")?;
    let (runs, _) = Runs::new(None);
    let app = start(&db, &runs, queue())?;
    // The store keeps a `run_at` to the millisecond, so the test sends a whole one.
    let soon = clock::now() + TimeDelta::seconds(10);
    let run_at = DateTime::from_timestamp_millis(soon.timestamp_millis()).ok_or("no time")?;
    app.sender().send(Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(COUNT),
        data: json!({ "n": 1 }),
        run_at: Some(run_at),
        status: Status::Added,
    })?;

    let mut last_look = clock::now();
    while clock::now() + TimeDelta::milliseconds(50) < run_at {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(runs.ns("count").is_empty(), "it ran before its run_at");
        last_look = clock::now();
    }
    let early = rows(&db)?;
    assert!(
        early.iter().all(|r| r.status == 0),
        "a status before its run_at"
    );
    let rows = settle(&db, |rows| done(rows, COUNT) == 1).await?;
    app.stop().await?;

    let ran = runs.times("count");
    let before = (run_at - last_look).num_milliseconds();
    let after = (ran[0] - run_at).num_microseconds().unwrap_or(i64::MAX);
    println!("Q9: not run {before} ms before its run_at; ran {after} us after it");
    assert_eq!(ran.len(), 1);
    assert!(ran[0] >= run_at);
    assert_eq!(about(&rows, COUNT), one_then_two([1]));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn q10_a_step_that_always_fails_gets_its_attempts_each_wait_twice_the_last() -> Result<()> {
    let _one = one_at_a_time().await;
    let db = store("q10")?;
    let (runs, _) = Runs::new(None);
    let settings = rannoch_queue::Settings {
        attempts: 4,
        ..rannoch_queue::Settings::new(Duration::from_millis(100))
    };
    let app = start(&db, &runs, settings)?;
    send(&app, FAIL, [1])?;
    let failed = |rows: &[Record]| rows.iter().filter(|r| r.status == -1).count() == 4;
    let rows = settle(&db, failed).await?;
    tokio::time::sleep(Duration::from_secs(60)).await;
    let later = common::rows(&db)?;
    app.stop().await?;

    let times = runs.times("fail");
    let waits: Vec<i64> = times
        .windows(2)
        .map(|w| (w[1] - w[0]).num_microseconds().unwrap_or(i64::MAX))
        .collect();
    println!(
        "Q10: {} runs; the waits between them, in us: {waits:?}",
        times.len()
    );
    assert_eq!(times.len(), 4);
    // Each wait twice the one before, to within twice the millisecond a `run_at` is kept to.
    for w in waits.windows(2) {
        assert!((w[1] - 2 * w[0]).abs() <= 2000, "{waits:?}");
    }
    let last = rows.iter().rfind(|r| r.status == -1).ok_or("no -1")?;
    assert!(
        later.iter().all(|r| r.id <= last.id),
        "a row after the last -1"
    );
    assert_eq!(later.len(), rows.len());
    Ok(())
}

// ---- the measurements, in real time ----

/// A new migrated store, and a connection to it.
fn empty(name: &str) -> Result<(PathBuf, Connection)> {
    let path = store(name)?;
    Store::new(path.clone(), rannoch_core::migrator()).apply()?;
    let Opened::Ready(conn) = rannoch_store::open(&path, &rannoch_core::migrator())? else {
        return Err("migrations pending".into());
    };
    Ok((path, conn))
}

/// Inserts `count` events of `ty` in one transaction, numbered from `base`: each its 0, and,
/// when `finished`, its 1 and its 2 after it; a past `run_at` on each 0 when `scheduled`.
fn insert(
    c: &Connection,
    base: i64,
    count: i64,
    ty: u16,
    finished: bool,
    scheduled: bool,
) -> Result<()> {
    let sql = "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < ?2 - 1),
        k(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM k WHERE k < ?4)
        INSERT INTO _events (id, source, ty, data, run_at, status)
        SELECT printf('00000000-0000-7000-8000-%012x', ?1 + 3 * n + k),
          CASE k WHEN 0 THEN NULL ELSE printf('00000000-0000-7000-8000-%012x', ?1 + 3 * n) END,
          ?3, CASE k WHEN 0 THEN '{\"n\":0}' WHEN 1 THEN '\"taken\"' ELSE 'null' END,
          CASE WHEN k = 0 AND ?5 THEN printf('2026-01-01T00:00:%02d.000Z', n % 60) END, k
        FROM c CROSS JOIN k";
    let last_k = if finished { 2 } else { 0 };
    c.execute(sql, params![base, count, ty, last_k, scheduled])?;
    Ok(())
}

/// The time of one call of `f` in microseconds: the least mean of five rounds of about 20 ms.
fn time(mut f: impl FnMut() -> Result<()>) -> Result<f64> {
    let at = clock::elapsed();
    f()?;
    let single = at.elapsed().as_nanos().max(1);
    let calls = u32::try_from(20_000_000 / single)
        .unwrap_or(5000)
        .clamp(1, 5000);
    let mut best = f64::MAX;
    for _ in 0..5 {
        let at = clock::elapsed();
        for _ in 0..calls {
            f()?;
        }
        best = best.min(at.elapsed().as_secs_f64() * 1e6 / f64::from(calls));
    }
    Ok(best)
}

/// The query plan of `sql`, with the nil id for each parameter, one step to a line.
fn plan(c: &Connection, sql: &str) -> Result<String> {
    let mut select = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let nil = Uuid::nil().to_string();
    let keys = rusqlite::params_from_iter(std::iter::repeat_n(&nil, select.parameter_count()));
    let steps: Vec<String> = select
        .query_map(keys, |r| r.get::<_, String>(3))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(steps.join(" | "))
}

/// A lane's start (its newest 1 and the first event after it) and its read after its cursor, in
/// microseconds; the event the start found to run first, none expected.
fn start_and_read(c: &Connection, reads: &[String; 2]) -> Result<(f64, f64, String)> {
    let (cursor, again) = lanes::start(c, reads)?;
    assert!(again.is_none(), "every 1 in these stores has its 2");
    let first = lanes::read(c, &reads[0], [&cursor])?.ok_or("no event after the cursor")?;
    let start = time(|| {
        let (cursor, _) = lanes::start(c, reads)?;
        lanes::read(c, &reads[0], [&cursor])?;
        Ok(())
    })?;
    let read = time(|| {
        lanes::read(c, &reads[0], [&cursor])?;
        Ok(())
    })?;
    Ok((start, read, format!("ty {}", first.ty)))
}

#[tokio::test]
#[ignore = "a measurement in real time on 1,000,000 rows: run it alone"]
async fn q6_q7_a_lanes_start_and_read_with_10_000_and_1_000_000_rows_behind_it() -> Result<()> {
    let _one = one_at_a_time().await;
    let (default, a) = (
        lanes::reads("default", &[], &[A, B]),
        lanes::reads("a", &[A], &[A, B]),
    );
    let scheduled = lanes::reads("scheduled", &[], &[A, B]);
    let mut table = Vec::new();
    // The 1,000,000-row ceiling: 333,330 finished events (0, 1, 2 each) and 10 waiting, against
    // 3,330 and 10; one store whose history is the default lane's, one whose history is lane a's.
    for finished in [3_330, 333_330] {
        for (own, other) in [(COUNT, A), (A, COUNT)] {
            let (path, c) = empty("q6q7")?;
            insert(&c, 0, finished, own, true, false)?;
            insert(&c, 3 * finished, 5, own, false, false)?;
            insert(&c, 3 * finished + 15, 5, other, false, false)?;
            c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
            let rows: i64 = c.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?;
            for (lane, reads) in [("default", &default), ("a", &a)] {
                let (start, read, first) = start_and_read(&c, reads)?;
                let whose = if (lane == "a") == (own == A) {
                    "own"
                } else {
                    "other"
                };
                println!(
                    "{rows} rows, {whose} history, lane {lane}: start {start:.1} us, read {read:.1} us, first {first}"
                );
                table.push((finished, own, lane, start, read));
            }
            let at = clock::elapsed();
            lanes::start(&c, &scheduled)?;
            println!("{rows} rows: the scheduled lane's start {:?}", at.elapsed());
            if finished > 10_000 && own == COUNT {
                for (lane, reads) in [("default", &default), ("a", &a)] {
                    println!("plan, lane {lane}, next: {}", plan(&c, &reads[0])?);
                    println!("plan, lane {lane}, newest 1: {}", plan(&c, &reads[1])?);
                }
            }
            drop(c);
            fs::remove_dir_all(path.parent().ok_or("no folder")?)?;
        }
    }
    for (own, lane) in [(COUNT, "default"), (A, "a")] {
        let pick = |n| {
            table
                .iter()
                .find(|t| t.0 == n && t.1 == own && t.2 == lane)
                .map(|t| (t.3, t.4))
        };
        let (Some(small), Some(large)) = (pick(3_330), pick(333_330)) else {
            return Err("a measurement is missing".into());
        };
        println!(
            "lane {lane} on its own history: Q6 start {:.1} -> {:.1} us ({:.2}x); Q7 read {:.1} -> {:.1} us ({:.2}x)",
            small.0,
            large.0,
            large.0 / small.0,
            small.1,
            large.1,
            large.1 / small.1
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "a measurement in real time on 1,000,000 rows: run it alone"]
async fn q11_the_scheduled_read_with_10_000_and_1_000_000_rows_of_finished_scheduled_events()
-> Result<()> {
    let _one = one_at_a_time().await;
    let reads = lanes::reads("scheduled", &[], &[A, B]);
    let mut times = Vec::new();
    for finished in [3_330, 333_330] {
        let (path, c) = empty("q11")?;
        insert(&c, 0, finished, COUNT, true, true)?;
        insert(&c, 3 * finished, 10, COUNT, false, true)?;
        c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        let rows: i64 = c.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?;
        let due = lanes::read(&c, &reads[0], [])?.ok_or("no due event")?;
        assert_eq!(
            due.id.as_u128() & 0xffff_ffff_ffff,
            u128::try_from(3 * finished)?
        );
        let read = time(|| {
            lanes::read(&c, &reads[0], [])?;
            Ok(())
        })?;
        let start = time(|| {
            lanes::start(&c, &reads)?;
            Ok(())
        })?;
        println!(
            "{rows} rows: the earliest due read {read:.1} us; the scheduled start {start:.1} us"
        );
        println!("plan: {}", plan(&c, &reads[0])?);
        times.push(read);
        drop(c);
        fs::remove_dir_all(path.parent().ok_or("no folder")?)?;
    }
    println!(
        "Q11: {:.1} -> {:.1} us ({:.1}x)",
        times[0],
        times[1],
        times[1] / times[0]
    );
    Ok(())
}

/// The template store for Q8: 10,000 waiting no-op events on the default lane.
fn ten_thousand() -> Result<PathBuf> {
    let (path, c) = empty("q8-template")?;
    insert(&c, 0, 10_000, NOOP, false, false)?;
    c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(path)
}

/// Events per second through the app's queue, the loop when `lean`, over a copy of `template`:
/// from the app's start until all 10,000 2s are on disk.
async fn rate(template: &Path, lean: bool) -> Result<f64> {
    let path = db("q8")?;
    fs::copy(template, &path)?;
    let (runs, _) = Runs::new(None);
    let options = Options::new(queue());
    let at = clock::elapsed();
    let app = if lean {
        App::start_loop(&path, registry(&runs)?, options)
    } else {
        App::start(&path, registry(&runs)?, options)
    }
    .map_err(|e| format!("{e:?}"))?;
    let Opened::Ready(c) = rannoch_store::open(&path, &rannoch_core::migrator())? else {
        return Err("migrations pending".into());
    };
    let twos = "SELECT count(*) FROM _events WHERE status = 2";
    while c.query_row(twos, [], |r| r.get::<_, i64>(0))? < 10_000 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let took = at.elapsed();
    app.stop().await?;
    drop(c);
    fs::remove_dir_all(path.parent().ok_or("no folder")?)?;
    Ok(10_000.0 / took.as_secs_f64())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement in real time: run it alone"]
async fn q8_ten_thousand_no_op_events_through_one_lane_against_the_built_queue() -> Result<()> {
    let _one = one_at_a_time().await;
    let template = ten_thousand()?;
    let (mut built, mut lean) = (Vec::new(), Vec::new());
    for round in 1..=3 {
        built.push(rate(&template, false).await?);
        lean.push(rate(&template, true).await?);
        println!(
            "round {round}: built {:.0}/s, loop {:.0}/s",
            built[round - 1],
            lean[round - 1]
        );
    }
    built.sort_by(f64::total_cmp);
    lean.sort_by(f64::total_cmp);
    println!(
        "Q8: medians built {:.0}/s, loop {:.0}/s: the loop at {:.2}x",
        built[1],
        lean[1],
        lean[1] / built[1]
    );
    fs::remove_dir_all(template.parent().ok_or("no folder")?)?;
    Ok(())
}
