//! Issues #187's and #188's scenarios, from `tests/features/fr_rannoch_132.feature`, one test
//! each, and one test for #187's two FR-RANNOCH-129 criteria: the cursor is always on, and it is the id of the
//! last event read. The settings and the logger are held for the life of the process, so each
//! test re-runs this test binary as a child process that runs it alone with its settings file;
//! the child records the queue's `debug` lines, which name the lane that read each event and
//! what the lane holds. Every test runs with the clock frozen.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rannoch_core::clock;
use rannoch_core::forgr::_events;
use rannoch_core::{Append, Config, Event, Rannoch, Sender, Status};
use rannoch_events::Events;
use rannoch_queue::{Flow, Flows, Queue, Row, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use tokio::sync::mpsc;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Set in the child process to the settings file's path.
const SETTINGS: &str = "RANNOCH_QUEUE_FR_RANNOCH_132_SETTINGS";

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

/// The queue's `debug` lines, kept in the child.
struct Lines(Mutex<Vec<String>>);

impl log::Log for Lines {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target().starts_with("rannoch_queue")
    }
    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            let line = record.args().to_string();
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(line);
        }
    }
    fn flush(&self) {}
}

static LINES: Lines = Lines(Mutex::new(Vec::new()));

fn lines() -> Vec<String> {
    LINES
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Where the lane `name` started the run of `id` among every lane's starts, from their `debug`
/// lines.
fn started(name: &str, id: Uuid) -> Option<usize> {
    let line = format!("lane {name} started {id}");
    let starts = lines();
    let starts = starts.iter().filter(|l| l.contains(" started "));
    starts
        .enumerate()
        .find_map(|(at, l)| (*l == line).then_some(at))
}

/// The lane whose dispatcher read `id`, from its `debug` line.
fn lane_of(id: Uuid) -> Option<String> {
    let end = format!(" read {id}");
    lines().iter().find_map(|line| {
        let lane = line.strip_prefix("lane ")?.strip_suffix(&end)?;
        Some(lane.to_owned())
    })
}

/// An empty directory of the test's own.
fn dir(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("fr_rannoch_132")
        .join(name);
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// Runs `test` alone in a child process of this test binary with the settings file `toml`, and
/// checks it passed; `false`. In the child, loads the settings and sets the logger; `true`.
fn child(test: &str, toml: &str) -> Result<bool> {
    if let Ok(settings) = std::env::var(SETTINGS) {
        log::set_logger(&LINES).map_err(|_| "a logger is already set")?;
        log::set_max_level(log::LevelFilter::Debug);
        drop(Rannoch::<Ty, String>::open(Config {
            settings: Some(settings.into()),
            ..Config::default()
        })?);
        return Ok(true);
    }
    let path = dir(test)?.join("app.toml");
    fs::write(&path, toml)?;
    let output = Command::new(std::env::current_exe()?)
        .args([test, "--exact", "--nocapture"])
        .env(SETTINGS, &path)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}");
    Ok(false)
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// The app's flows, by `ty`.
struct ByTy(HashMap<u16, Arc<Flow<Ty, String>>>);
impl Flows<Ty, String> for ByTy {
    fn flow(&self, ty: u16) -> Option<Arc<Flow<Ty, String>>> {
        self.0.get(&ty).cloned()
    }
}

/// A flow whose run is `run`.
fn flow(run: impl Fn(&Row) + Send + Sync + 'static) -> Arc<Flow<Ty, String>> {
    Arc::new(Flow {
        run: Box::new(move |event: &Row, _: &Row, _: &Sender<Ty, String>| {
            run(event);
            Ok(())
        }),
    })
}

/// The app: a migrated store, rannoch with `Events` as its append, and the queue over `flows`.
struct App {
    signal: mpsc::UnboundedSender<()>,
    rannoch: Rannoch<Ty, String>,
    queue: Queue,
}

impl App {
    /// A migrated store under `name`, with `seed` run over it before the queue starts.
    async fn start(
        name: &str,
        flows: ByTy,
        seed: impl FnOnce(&mut Connection) -> Result<()>,
    ) -> Result<Self> {
        let path = dir(&format!("{name}-store"))?.join("store.db");
        let migrated = Rannoch::<Ty, String>::open(Config {
            store: Some(Arc::new(Store::new(path.clone(), rannoch_core::migrator()))),
            ..Config::default()
        })?;
        tokio::task::spawn_blocking(move || migrated.shutdown()).await?;
        seed(&mut ready(&path)?)?;
        Self::open(&path, flows)
    }

    /// Opens rannoch and starts the queue over `flows` on the migrated store at `path`.
    fn open(path: &Path, flows: ByTy) -> Result<Self> {
        let store = Arc::new(Store::new(path.to_owned(), rannoch_core::migrator()));
        let (signal, wake) = mpsc::unbounded_channel();
        let append = Arc::new(Events::new(ready(path)?, signal.clone()));
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(append as Arc<dyn Append<Ty, String>>),
            ..Config::default()
        })?;
        let settings = Settings::new(Duration::from_millis(100));
        let flows = Arc::new(flows);
        let queue = Queue::start(ready(path)?, wake, rannoch.sender(), flows, settings);
        Ok(Self {
            signal,
            rannoch,
            queue,
        })
    }

    /// Sends an event of `ty` with `data` and, when given, `run_at`.
    fn send(&self, ty: u16, data: &str, run_at: Option<DateTime<Utc>>) -> Result<()> {
        self.rannoch.sender().send(Event {
            id: Uuid::nil(),
            source: None,
            ty: Ty(ty),
            data: data.to_owned(),
            run_at,
            status: Status::Added,
        })?;
        Ok(())
    }

    /// Stops the app. Shutdown and join block, so they run through `spawn_blocking`.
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

/// Waits up to `limit` on the clock for `done`, advancing the clock 20 ms at a time: a run held
/// at a gate is a blocking task, which keeps the frozen clock from advancing on its own.
async fn until(limit: Duration, done: impl Fn() -> bool) -> bool {
    let start = clock::elapsed();
    while start.elapsed() < limit {
        if done() {
            return true;
        }
        tokio::time::advance(Duration::from_millis(20)).await;
    }
    done()
}

/// A gate a run waits at until it is opened.
#[derive(Default)]
struct Gate(Mutex<bool>, Condvar);

impl Gate {
    fn wait(&self) {
        let open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        drop(
            self.1
                .wait_while(open, |open| !*open)
                .unwrap_or_else(PoisonError::into_inner),
        );
    }
    fn open(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.1.notify_all();
    }
}

/// Opens its gate when dropped, so a test that fails leaves no run waiting at it.
struct Opens(Arc<Gate>);

impl Drop for Opens {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// What the flows ran, in order: each event's data, id and the time it ran.
type Ran = Arc<Mutex<Vec<(String, Uuid, DateTime<Utc>)>>>;

/// Notes that `event` ran, now.
fn note(ran: &Ran, event: &Row) {
    let mut runs = ran.lock().unwrap_or_else(PoisonError::into_inner);
    runs.push((event.data.clone(), event.id, clock::now()));
}

fn ran(ran: &Ran) -> Vec<(String, Uuid, DateTime<Utc>)> {
    ran.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

/// The run of the event whose data is `data`.
fn run_of(ran: &Ran, data: &str) -> Option<(usize, Uuid, DateTime<Utc>)> {
    let data = format!("\"{data}\"");
    let runs = self::ran(ran);
    let at = runs.iter().position(|r| r.0 == data)?;
    Some((at, runs[at].1, runs[at].2))
}

#[tokio::test(start_paused = true)]
async fn each_event_goes_to_its_lane_and_run_at_events_to_the_scheduled_lane() -> Result<()> {
    const NAME: &str = "each_event_goes_to_its_lane_and_run_at_events_to_the_scheduled_lane";
    // Given a settings file whose lane table lists ty 12 in lane 'items', a ty 30 that no lane
    // lists
    if !child(NAME, "[lane.items]\ntys = [12]\n")? {
        return Ok(());
    }
    let record: Ran = Arc::default();
    let gate = Arc::new(Gate::default());
    let _opens = Opens(gate.clone());
    let (r12, r30, gate30) = (record.clone(), record.clone(), gate.clone());
    let flows = ByTy(HashMap::from([
        (12, flow(move |e| note(&r12, e))),
        (
            30,
            flow(move |e| {
                note(&r30, e);
                // The default lane's run of "held" waits at the gate.
                if e.data == "\"held\"" {
                    gate30.wait();
                }
            }),
        ),
    ]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;

    // And a ty 12 event with a run_at an hour away
    let run_at = clock::now() + TimeDelta::hours(1);

    // When events of ty 12 and 30 and the scheduled event are sent
    app.send(12, "item", None)?;
    app.send(30, "page", None)?;
    app.send(12, "scheduled", Some(run_at))?;
    let both = || run_of(&record, "item").is_some() && run_of(&record, "page").is_some();
    assert!(
        until(Duration::from_secs(5), both).await,
        "{:?}",
        ran(&record)
    );

    // and, before the hour is up, the default lane holds a run at the gate and an event behind it
    tokio::time::advance(Duration::from_secs(3500)).await;
    app.send(30, "held", None)?;
    app.send(30, "behind", None)?;
    let held = || run_of(&record, "held").is_some();
    assert!(until(Duration::from_secs(5), held).await);
    assert!(
        run_of(&record, "scheduled").is_none(),
        "ran before its run_at"
    );

    // and the clock advances past the hour
    tokio::time::advance(Duration::from_secs(200)).await;

    // Then the scheduled event waits on the default lane's due event
    assert!(clock::now() > run_at);
    assert!(
        run_of(&record, "scheduled").is_none(),
        "ran ahead of 'behind'"
    );
    gate.open();
    let scheduled = || run_of(&record, "scheduled").is_some();
    assert!(until(Duration::from_secs(5), scheduled).await);

    // and runs only once its run_at comes and after the other lanes' due events
    let (_, scheduled, when) = run_of(&record, "scheduled").ok_or("not run")?;
    assert!(when >= run_at, "ran at {when}, before {run_at}");
    let last = started("scheduled", scheduled).ok_or("no start")?;
    for (lane, other) in [("items", "item"), ("default", "page"), ("default", "held")] {
        let (_, id, _) = run_of(&record, other).ok_or(other)?;
        let first = started(lane, id).ok_or(other)?;
        assert!(first < last, "{other} started after the scheduled event");
    }
    let behind = || run_of(&record, "behind").is_some();
    assert!(until(Duration::from_secs(5), behind).await);
    let (_, id, _) = run_of(&record, "behind").ok_or("behind")?;
    assert!(started("default", id).ok_or("behind")? < last);

    // And the ty 12 event is in lane 'items', the ty 30 event in the default lane, and the
    // scheduled event in the scheduled lane
    let (_, item, _) = run_of(&record, "item").ok_or("item")?;
    let (_, page, _) = run_of(&record, "page").ok_or("page")?;
    assert_eq!(lane_of(item).as_deref(), Some("items"));
    assert_eq!(lane_of(page).as_deref(), Some("default"));
    assert_eq!(lane_of(scheduled).as_deref(), Some("scheduled"));
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn a_lanes_cursor_does_not_wait_on_another_lane() -> Result<()> {
    const NAME: &str = "a_lanes_cursor_does_not_wait_on_another_lane";
    if !child(NAME, "[lane.big]\ntys = [1]\n\n[lane.small]\ntys = [2]\n")? {
        return Ok(());
    }
    // Given lane 'big' holding a run that does not finish and lane 'small' with 12,000 events
    // behind it
    let (gate, going) = (Arc::new(Gate::default()), Arc::new(AtomicUsize::new(0)));
    let _opens = Opens(gate.clone());
    let small = Arc::new(AtomicUsize::new(0));
    let (big_gate, big_going, counted) = (gate.clone(), going.clone(), small.clone());
    let flows = ByTy(HashMap::from([
        (
            1,
            flow(move |_| {
                big_going.store(1, Ordering::SeqCst);
                big_gate.wait();
                big_going.store(2, Ordering::SeqCst);
            }),
        ),
        (
            2,
            flow(move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
            }),
        ),
    ]));
    let seed = |conn: &mut Connection| -> Result<()> {
        let tx = conn.transaction()?;
        let row = |ty: i64| {
            _events::factory()
                .id(clock::new_id().to_string())
                .ty(ty)
                .data("{}")
                .status(0)
        };
        row(1).insert(&tx)?;
        for _ in 0..12_000 {
            row(2).insert(&tx)?;
        }
        tx.commit()?;
        Ok(())
    };

    // When the dispatchers run
    let app = App::start(NAME, flows, seed).await?;
    app.signal.send(())?;

    // Then every 'small' event is dispatched while the 'big' run is still going
    let all = || small.load(Ordering::SeqCst) == 12_000;
    assert!(until(Duration::from_secs(3600), all).await);
    assert_eq!(going.load(Ordering::SeqCst), 1, "the big run is not going");
    gate.open();
    let finished = || going.load(Ordering::SeqCst) == 2;
    assert!(until(Duration::from_secs(5), finished).await);
    app.stop().await
}

/// The lane `name`'s holdings, in bytes, from each of its `debug` lines after a read.
fn holdings(name: &str) -> Vec<usize> {
    let start = format!("lane {name} read ");
    lines()
        .iter()
        .filter(|line| line.starts_with(&start))
        .filter_map(|line| {
            let (_, bytes) = line.split_once(", holding ")?;
            bytes.strip_suffix(" bytes")?.parse().ok()
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_lane_reads_in_bounded_chunks() -> Result<()> {
    const NAME: &str = "a_lane_reads_in_bounded_chunks";
    const MB: usize = 1024 * 1024;
    // Given a lane with a 1 MB memory limit
    let settings = format!("[lane.bounded]\ntys = [3]\nmemory_limit_bytes = {MB}\n");
    if !child(NAME, &settings)? {
        return Ok(());
    }
    let done = Arc::new(AtomicUsize::new(0));
    let counted = done.clone();
    let flows = ByTy(HashMap::from([(
        3,
        flow(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
        }),
    )]));

    // and 50 MB of its events waiting in _events: 500 of 100 KB each
    let data = format!("\"{}\"", "x".repeat(100 * 1024));
    let seed = |conn: &mut Connection| -> Result<()> {
        let tx = conn.transaction()?;
        for _ in 0..500 {
            _events::factory()
                .id(clock::new_id().to_string())
                .ty(3)
                .data(data.clone())
                .status(0)
                .insert(&tx)?;
        }
        tx.commit()?;
        Ok(())
    };

    // When its dispatcher runs
    let app = App::start(NAME, flows, seed).await?;
    app.signal.send(())?;

    // Then every event is dispatched
    let all = || done.load(Ordering::SeqCst) == 500;
    assert!(until(Duration::from_secs(3600), all).await);

    // and it never holds more than 1 MB of read events, reading more as it finishes them
    let held = holdings("bounded");
    assert!(held.len() >= 50, "{} reads", held.len());
    assert!(held.iter().all(|bytes| *bytes <= MB), "{held:?}");
    app.stop().await
}

/// The cursor of each of the default lane's reads, from its `debug` lines.
fn cursors() -> Vec<String> {
    lines()
        .iter()
        .filter_map(|line| {
            let rest = line.strip_prefix("lane default read ")?;
            let (_, rest) = rest.split_once(" events up to ")?;
            let (cursor, _) = rest.split_once(", holding ")?;
            Some(cursor.to_owned())
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_cursor_reads_each_event_as_it_is_added_and_is_the_last_id_read() -> Result<()> {
    const NAME: &str = "the_cursor_reads_each_event_as_it_is_added_and_is_the_last_id_read";
    if !child(NAME, "")? {
        return Ok(());
    }
    // Given the queue running over an empty store
    let record: Ran = Arc::default();
    let pages = record.clone();
    let flows = ByTy(HashMap::from([(30, flow(move |e| note(&pages, e)))]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;

    // When events are added one at a time, a second apart
    let mut ids = Vec::new();
    for page in ["first", "second", "third"] {
        let sent = clock::now();
        app.send(30, page, None)?;

        // Then the cursor reads each as it is added, on the append's signal
        let read = || run_of(&record, page).is_some();
        assert!(until(Duration::from_secs(5), read).await, "{page} not read");
        let (_, id, _) = run_of(&record, page).ok_or(page)?;

        // and the cursor is the id of the last event read, a UUIDv7 whose time is when it was
        // accepted
        assert_eq!(cursors().last(), Some(&id.to_string()));
        assert_eq!(id.get_version_num(), 7);
        let (secs, nanos) = id.get_timestamp().ok_or("no time")?.to_unix();
        let at = DateTime::from_timestamp(i64::try_from(secs)?, nanos).ok_or("not a time")?;
        assert_eq!(at.timestamp_millis(), sent.timestamp_millis());
        ids.push(id);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(ids.is_sorted());
    assert_eq!(cursors().len(), 3, "{:?}", cursors());
    app.stop().await
}

/// A row of `ty` at `status` about `source`, its data `data`, its id the next from the clock.
fn put(conn: &Connection, source: Option<Uuid>, ty: i64, data: &str, status: i64) -> Result<Uuid> {
    let id = clock::new_id();
    let row = _events::factory()
        .id(id.to_string())
        .ty(ty)
        .data(data.to_owned())
        .status(status);
    match source {
        Some(source) => row.source(source.to_string()),
        None => row,
    }
    .insert(conn)?;
    Ok(id)
}

/// An event of `ty` whose data is `name` as a JSON string, with `taken` its 1, and with `done`
/// its 2.
fn event(conn: &Connection, ty: i64, name: &str, taken: bool, done: bool) -> Result<Uuid> {
    let id = put(conn, None, ty, &format!("\"{name}\""), 0)?;
    if taken {
        put(conn, Some(id), ty, "\"taken\"", 1)?;
    }
    if done {
        put(conn, Some(id), ty, "\"made\"", 2)?;
    }
    Ok(id)
}

/// The lane `lane`'s checkpoint at `cursor`, as the dispatcher writes it.
fn checkpoint(conn: &Connection, ty: i64, lane: &str, cursor: Uuid) -> Result<()> {
    let data = serde_json::json!({"$checkpoint": {"lane": lane, "cursor": cursor.to_string()}});
    put(conn, None, ty, &data.to_string(), 2)?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_restart_resumes_each_lane_from_its_checkpoint() -> Result<()> {
    const NAME: &str = "a_restart_resumes_each_lane_from_its_checkpoint";
    if !child(
        NAME,
        "[lane.items]\ntys = [12]\n\n[lane.fresh]\ntys = [14]\n",
    )? {
        return Ok(());
    }
    // Given a store whose lanes have checkpoints and events after them, some finished and some
    // not: the default lane with two checkpoints, lane 'items' with one, and lane 'fresh' with
    // none
    let mut ids = HashMap::new();
    let seed = |conn: &mut Connection| -> Result<()> {
        let old = event(conn, 30, "a0", true, true)?;
        checkpoint(conn, 30, "default", old)?;
        let last = event(conn, 30, "a1", true, true)?;
        checkpoint(conn, 30, "default", last)?;
        ids.insert("a2", event(conn, 30, "a2", true, true)?);
        ids.insert("a3", event(conn, 30, "a3", true, false)?);
        ids.insert("a4", event(conn, 30, "a4", false, false)?);
        let b1 = event(conn, 12, "b1", true, true)?;
        checkpoint(conn, 12, "items", b1)?;
        ids.insert("b2", event(conn, 12, "b2", true, false)?);
        ids.insert("c1", event(conn, 14, "c1", true, true)?);
        ids.insert("c2", event(conn, 14, "c2", false, false)?);
        ids.insert("a1", last);
        ids.insert("b1", b1);
        Ok(())
    };
    let record: Ran = Arc::default();
    let flows = || {
        let tys = [30, 12, 14].map(|ty| {
            let record = record.clone();
            (ty, flow(move |e| note(&record, e)))
        });
        ByTy(HashMap::from(tys))
    };

    // When rannoch opens again
    let app = App::start(NAME, flows(), seed).await?;
    let path = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("fr_rannoch_132")
        .join(format!("{NAME}-store"))
        .join("store.db");

    // Then each lane's cursor starts at its checkpoint
    let resumes =
        |lane: &str, at: Uuid| lines().contains(&format!("lane {lane} resumes from {at}"));
    let started = || {
        resumes("default", ids["a1"])
            && resumes("items", ids["b1"])
            && resumes("fresh", Uuid::nil())
    };
    assert!(
        until(Duration::from_secs(5), started).await,
        "{:?}",
        lines()
    );

    // and dispatches every event after it again, finished or not, each once
    let after = ["a2", "a3", "a4", "b2", "c1", "c2"];
    let all = || after.iter().all(|name| run_of(&record, name).is_some());
    assert!(
        until(Duration::from_secs(5), all).await,
        "{:?}",
        ran(&record)
    );
    let names = |record: &Ran| {
        let mut names: Vec<String> = ran(record).into_iter().map(|r| r.0).collect();
        names.sort();
        names
    };
    let expected: Vec<String> = after.iter().map(|name| format!("\"{name}\"")).collect();
    assert_eq!(names(&record), expected);

    // and no hunt runs: past the hour the hunt waited, nothing is sent again
    tokio::time::advance(Duration::from_secs(3601)).await;
    until(Duration::from_secs(1), || false).await;
    assert_eq!(names(&record), expected);
    let store = ready(&path)?;
    let hung: i64 = store.query_row(
        "SELECT count(*) FROM _events WHERE data = '\"hung\"'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(hung, 0);

    // And each lane wrote its checkpoint, so a restart after a clean stop dispatches nothing again
    let wrote = |lane: &str, at: Uuid| {
        lines().contains(&format!("lane {lane} wrote its checkpoint at {at}"))
    };
    let periodic = || wrote("default", ids["a4"]);
    assert!(
        until(Duration::from_secs(5), periodic).await,
        "{:?}",
        lines()
    );
    app.stop().await?;
    assert!(wrote("items", ids["b2"]), "{:?}", lines());
    assert!(wrote("fresh", ids["c2"]), "{:?}", lines());
    let again = App::open(&path, flows())?;
    again.signal.send(())?;
    until(Duration::from_secs(2), || false).await;
    assert_eq!(names(&record), expected);
    again.stop().await
}
