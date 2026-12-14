//! A toy for FR-RANNOCH-147 rev 7 (draft): an event cut short by a crash. "An event that already
//! has a 1 when its lane reads it was running when the process died; it runs as a retry does,
//! its down and then its up in one run, on its own payload. Its 1 stays in the record and it gets
//! a second."
//!
//! The queue reads whether the event has a 1 before it sends its own, and hands the run that one
//! fact as `cut_short`. The queue's `Flow` has no down, so the up, the down and "down first" are
//! this file's processor, after the toy in `toys/proofs/tests/up_down.rs` on `toys/proofs`: an up
//! sends its payload to a stand-in ontology and a down takes back whatever of it is there, so a
//! test counts whether the ontology holds a payload once or twice. Every test runs the real store,
//! rannoch, `Events` and the queue, with the clock frozen.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::TimeDelta;
use rannoch_core::clock::{self, new_id};
use rannoch_core::forgr::_events;
use rannoch_core::{Append, Config, Event, Rannoch, Sender, Status};
use rannoch_events::Events;
use rannoch_queue::{Flow, Flows, Queue, Row, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use tokio::sync::mpsc;
use uuid::{NoContext, Timestamp, Uuid};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The app's `ty`: 1, the one `ty` with a flow.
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

/// The payload of every test's event.
const PAYLOAD: &str = r#"{"text":"hello"}"#;

/// What the test's processor did, and what its ontology holds.
#[derive(Debug, Default)]
struct State {
    /// The ontology: each payload an up sent it and no down took back.
    held: Vec<String>,
    /// Each run, in order: whether the queue said it was cut short, and each part it entered,
    /// `"down"` or `"up"`, with the payload that part was given.
    runs: Vec<(bool, Vec<(&'static str, String)>)>,
    /// How many of the ups to come fail.
    failing: u32,
}

type Shared = Arc<Mutex<State>>;

fn lock(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The app's flows: one, for `ty` 1.
struct OneFlow(Arc<Flow<Ty, String>>);
impl Flows<Ty, String> for OneFlow {
    fn flow(&self, ty: u16) -> Option<Arc<Flow<Ty, String>>> {
        (ty == 1).then(|| Arc::clone(&self.0))
    }
}

/// The flow for `ty` 1, run on its root's payload, which is the event's own unless it is a retry.
/// With `down_first`, a run the queue says was cut short, and a retry, runs its down and then its
/// up; any other run, its up alone. The down takes the payload back from the ontology, whatever
/// of it is there. The up sends the payload to the ontology, then fails when `failing` says so,
/// sending its -1 before it returns `Err`, or else sends its 2.
fn flow(state: Shared, down_first: bool) -> Arc<dyn Flows<Ty, String>> {
    let run = move |event: &Row, root: &Row, sender: &Sender<Ty, String>, cut_short: bool| {
        let payload = root.data.clone();
        let retry = root.id != event.id;
        let mut s = lock(&state);
        let mut parts = Vec::new();
        if down_first && (cut_short || retry) {
            parts.push(("down", payload.clone()));
            s.held.retain(|held| *held != payload);
        }
        parts.push(("up", payload.clone()));
        s.held.push(payload);
        s.runs.push((cut_short, parts));
        let failed = s.failing > 0;
        s.failing = s.failing.saturating_sub(1);
        drop(s);
        let (status, data) = if failed {
            (Status::Binned, "up failed")
        } else {
            (Status::Processed, "ran")
        };
        let _ = sender.send(Event {
            id: Uuid::nil(),
            source: Some(event.id),
            ty: Ty(event.ty),
            data: data.to_owned(),
            run_at: None,
            status,
        });
        if failed { Err(data.to_owned()) } else { Ok(()) }
    };
    Arc::new(OneFlow(Arc::new(Flow { run: Box::new(run) })))
}

/// A new database path in a fresh directory `name`, migrated by opening rannoch once.
async fn store(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("cut_short")
        .join(name);
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    let path = dir.join("store.db");
    let rannoch = Rannoch::<Ty, String>::open(Config {
        store: Some(Arc::new(Store::new(path.clone(), rannoch_core::migrator()))),
        ..Config::default()
    })?;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    Ok(path)
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// An id stamped `seconds` before now, as a process that has since died stamped it. Under the
/// frozen clock an id the test makes now and one the broker stamps share a millisecond, and the
/// two counters order them by chance; a crash's rows were written before the restart.
fn ago(seconds: i64) -> Uuid {
    let at = clock::now() - TimeDelta::seconds(seconds);
    let secs = u64::try_from(at.timestamp()).unwrap_or(0);
    Uuid::new_v7(Timestamp::from_unix(
        NoContext,
        secs,
        at.timestamp_subsec_nanos(),
    ))
}

/// Writes a row from the app's forgr factory, of `ty` 1, with the id `id`, and returns it.
fn put(path: &Path, id: Uuid, source: Option<Uuid>, data: &str, status: i64) -> Result<Uuid> {
    let row = _events::factory()
        .id(id.to_string())
        .ty(1)
        .data(data)
        .status(status);
    match source {
        Some(source) => row.source(source.to_string()),
        None => row,
    }
    .insert(&ready(path)?)?;
    Ok(id)
}

/// The (status, data) of each row whose source is `id`, in id order.
fn about(path: &Path, id: Uuid) -> Result<Vec<(i64, String)>> {
    let conn = ready(path)?;
    let mut select =
        conn.prepare("SELECT status, data FROM _events WHERE source = ?1 ORDER BY id")?;
    let rows = select.query_map([id.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// How many rows `_events` holds.
fn count(path: &Path) -> Result<i64> {
    Ok(ready(path)?.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?)
}

/// `text` as the append writes the app's `String` data: a JSON string.
fn said(text: &str) -> String {
    format!("\"{text}\"")
}

/// Whether `event` has a 2.
fn has_2(path: &Path, event: Uuid) -> Result<bool> {
    Ok(about(path, event)?.iter().any(|r| r.0 == 2))
}

/// Starts rannoch and the queue over `path` with `flows` and a first wait of 100 ms, signals once,
/// waits on the clock until `done` or ten seconds pass, then shuts rannoch down and joins the
/// queue.
async fn run_until(
    path: &Path,
    flows: Arc<dyn Flows<Ty, String>>,
    done: impl Fn() -> Result<bool>,
) -> Result<()> {
    let (signal, wake) = mpsc::unbounded_channel();
    let rannoch = Rannoch::open(Config {
        store: Some(Arc::new(Store::new(
            path.to_owned(),
            rannoch_core::migrator(),
        ))),
        append: Some(
            Arc::new(Events::new(ready(path)?, signal.clone())) as Arc<dyn Append<Ty, String>>
        ),
        ..Config::default()
    })?;
    let settings = Settings::new(Duration::from_millis(100));
    let queue = Queue::start(ready(path)?, wake, rannoch.sender(), flows, settings);
    signal.send(())?;
    let start = clock::elapsed();
    while !done()? && start.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(signal);
    tokio::task::spawn_blocking(move || {
        rannoch.shutdown();
        queue.join()
    })
    .await??;
    Ok(())
}

/// A store as a crash leaves it: one event with a 1 on disk and no 2 or -1, both written a
/// minute ago, and an ontology that holds the payload its first run's up sent before the process
/// died.
async fn after_a_crash(name: &str) -> Result<(PathBuf, Uuid, Shared)> {
    let path = store(name).await?;
    let event = put(&path, ago(60), None, PAYLOAD, 0)?;
    put(&path, ago(59), Some(event), &said("taken"), 1)?;
    let state = Shared::default();
    lock(&state).held.push(PAYLOAD.to_owned());
    Ok((path, event, state))
}

#[tokio::test(start_paused = true)]
async fn a_cut_short_event_runs_its_down_then_its_up_in_one_run_and_the_ontology_holds_it_once()
-> Result<()> {
    // Predicted: the queue tells the run it was cut short; the down runs, then the up, in one run,
    // each on the event's own payload; the event gets a second 1 and then a 2, the down no event
    // of its own; the ontology holds the payload once.
    let (path, event, state) = after_a_crash("cut_short_down_first").await?;

    run_until(&path, flow(Arc::clone(&state), true), || {
        has_2(&path, event)
    })
    .await?;

    let s = lock(&state);
    println!("runs: {:?}\nheld: {:?}", s.runs, s.held);
    let parts = vec![("down", PAYLOAD.to_owned()), ("up", PAYLOAD.to_owned())];
    assert_eq!(s.runs, [(true, parts)]);
    assert_eq!(s.held, [PAYLOAD]);
    let rows = [(1, said("taken")), (1, said("taken")), (2, said("ran"))];
    assert_eq!(about(&path, event)?, rows);
    assert_eq!(count(&path)?, 4);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn control_a_cut_short_event_run_without_its_down_leaves_the_payload_held_twice() -> Result<()>
{
    // Predicted: the same store with the down-first behaviour switched off: the queue still tells
    // the run it was cut short, the up runs alone, and the ontology holds the payload twice.
    let (path, event, state) = after_a_crash("cut_short_no_down").await?;

    run_until(&path, flow(Arc::clone(&state), false), || {
        has_2(&path, event)
    })
    .await?;

    let s = lock(&state);
    println!("runs: {:?}\nheld: {:?}", s.runs, s.held);
    assert_eq!(s.runs, [(true, vec![("up", PAYLOAD.to_owned())])]);
    assert_eq!(s.held, [PAYLOAD, PAYLOAD]);
    let rows = [(1, said("taken")), (1, said("taken")), (2, said("ran"))];
    assert_eq!(about(&path, event)?, rows);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_event_that_never_started_runs_its_up_alone() -> Result<()> {
    // Predicted: an event with no 1 about it: the queue tells the run it was not cut short, the up
    // runs alone and the down is not entered; the event gets one 1 and a 2; the ontology holds the
    // payload once.
    let path = store("never_started").await?;
    let event = put(&path, new_id(), None, PAYLOAD, 0)?;
    let state = Shared::default();

    run_until(&path, flow(Arc::clone(&state), true), || {
        has_2(&path, event)
    })
    .await?;

    let s = lock(&state);
    println!("runs: {:?}\nheld: {:?}", s.runs, s.held);
    assert_eq!(s.runs, [(false, vec![("up", PAYLOAD.to_owned())])]);
    assert_eq!(s.held, [PAYLOAD]);
    assert_eq!(about(&path, event)?, [(1, said("taken")), (2, said("ran"))]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_retry_still_runs_its_down_then_its_up_on_its_first_attempts_payload() -> Result<()> {
    // Predicted: the first up sends the payload to the ontology and fails; the queue sends a
    // retry. The retry, not cut short, runs its down and then its up in one run on the first
    // attempt's payload, and gets a 1 and a 2, the down no event of its own; the ontology holds
    // the payload once.
    let path = store("retry_down_first").await?;
    let first = put(&path, new_id(), None, PAYLOAD, 0)?;
    let state = Shared::default();
    lock(&state).failing = 1;
    // The first attempt's retry: the event at 0 whose source it is.
    let retry_of = || -> Result<Option<Uuid>> {
        let conn = ready(&path)?;
        let sql = "SELECT id FROM _events WHERE source = ?1 AND status = 0";
        let mut select = conn.prepare(sql)?;
        let mut ids = select.query_map([first.to_string()], |r| r.get::<_, String>(0))?;
        Ok(ids.next().transpose()?.map(|id| id.parse()).transpose()?)
    };

    // The queue runs the first attempt, then the retry once its wait has passed.
    let retried = || -> Result<bool> {
        Ok(retry_of()?.map(|id| has_2(&path, id)).transpose()? == Some(true))
    };
    run_until(&path, flow(Arc::clone(&state), true), retried).await?;

    let s = lock(&state);
    println!("runs: {:?}\nheld: {:?}", s.runs, s.held);
    let p = || PAYLOAD.to_owned();
    assert_eq!(
        s.runs,
        [
            (false, vec![("up", p())]),
            (false, vec![("down", p()), ("up", p())])
        ]
    );
    assert_eq!(s.held, [PAYLOAD]);
    let retry = retry_of()?.ok_or("no retry")?;
    let first_rows = about(&path, first)?;
    assert_eq!(
        first_rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        [1, -1, 0]
    );
    assert_eq!(about(&path, retry)?, [(1, said("taken")), (2, said("ran"))]);
    assert_eq!(count(&path)?, 6);
    Ok(())
}
