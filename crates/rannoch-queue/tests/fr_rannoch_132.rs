//! Issues #187's and #189's scenarios, from `tests/features/fr_rannoch_132.feature`, one test each, and one
//! test for its two FR-RANNOCH-129 criteria: the cursor is always on, and it is the id of the
//! last event read. Issue #194's scenarios follow, one test each: the 1 is sent when the event is
//! read, and one for each of its four FR-RANNOCH-129 criteria. The settings and the logger are held for the life of the process, so each
//! test re-runs this test binary as a child process that runs it alone with its settings file;
//! the child records the queue's `debug` lines, which name the lane that read each event. Every
//! test runs with the clock frozen.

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
use rannoch_queue::{Chain, Flow, Flows, Queue, Row, Settings};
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
        run: Box::new(
            move |event: &Row, _: &Row, _: &Sender<Ty, String>, _: bool, _: &Chain<'_>| {
                run(event);
                Ok(())
            },
        ),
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
        let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
        let migrated = Rannoch::<Ty, String>::open(Config {
            store: Some(store.clone()),
            ..Config::default()
        })?;
        tokio::task::spawn_blocking(move || migrated.shutdown()).await?;
        seed(&mut ready(&path)?)?;
        let (signal, wake) = mpsc::unbounded_channel();
        let append = Arc::new(Events::new(ready(&path)?, signal.clone()));
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(append as Arc<dyn Append<Ty, String>>),
            ..Config::default()
        })?;
        let settings = Settings::new(Duration::from_millis(100));
        let flows = Arc::new(flows);
        let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), flows, settings);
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
async fn a_lane_listed_under_default_reads_and_runs_its_tys() -> Result<()> {
    const NAME: &str = "a_lane_listed_under_default_reads_and_runs_its_tys";
    // Given a settings file whose default lane lists ty 5
    if !child(NAME, "[lane.default]\ntys = [5]\n")? {
        return Ok(());
    }
    let record: Ran = Arc::default();
    let (r5, r30) = (record.clone(), record.clone());
    let flows = ByTy(HashMap::from([
        (5, flow(move |e| note(&r5, e))),
        (30, flow(move |e| note(&r30, e))),
    ]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;

    // When events of ty 5 and of ty 30, which no lane lists, are sent
    app.send(5, "listed", None)?;
    app.send(30, "unlisted", None)?;

    // Then the default lane reads and runs both
    let both = || run_of(&record, "listed").is_some() && run_of(&record, "unlisted").is_some();
    assert!(
        until(Duration::from_secs(5), both).await,
        "{:?}",
        ran(&record)
    );
    for data in ["listed", "unlisted"] {
        let (_, id, _) = run_of(&record, data).ok_or(data)?;
        assert_eq!(lane_of(id).as_deref(), Some("default"));
    }
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn a_ty_listed_under_scheduled_is_read_and_run_by_the_scheduled_lane() -> Result<()> {
    const NAME: &str = "a_ty_listed_under_scheduled_is_read_and_run_by_the_scheduled_lane";
    // Given a settings file whose scheduled lane lists ty 6
    if !child(NAME, "[lane.scheduled]\ntys = [6]\n")? {
        return Ok(());
    }
    let record: Ran = Arc::default();
    let r6 = record.clone();
    let flows = ByTy(HashMap::from([(6, flow(move |e| note(&r6, e)))]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;

    // When an event of ty 6 with no run_at is sent
    app.send(6, "listed", None)?;

    // Then the scheduled lane reads and runs it
    let ran_it = || run_of(&record, "listed").is_some();
    assert!(
        until(Duration::from_secs(5), ran_it).await,
        "{:?}",
        ran(&record)
    );
    let (_, id, _) = run_of(&record, "listed").ok_or("listed")?;
    assert_eq!(lane_of(id).as_deref(), Some("scheduled"));
    app.stop().await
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
    assert!(clock::now() > run_at);
    gate.open();
    let scheduled = || run_of(&record, "scheduled").is_some();
    assert!(until(Duration::from_secs(5), scheduled).await);

    // and runs only once its run_at comes
    let (_, scheduled, when) = run_of(&record, "scheduled").ok_or("not run")?;
    assert!(when >= run_at, "ran at {when}, before {run_at}");
    let behind = || run_of(&record, "behind").is_some();
    assert!(until(Duration::from_secs(5), behind).await);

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
    // Given lane 'big' holding a run that does not finish and lane 'small' with 12 events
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
        for _ in 0..12 {
            row(2).insert(&tx)?;
        }
        tx.commit()?;
        Ok(())
    };

    // When the dispatchers run
    let app = App::start(NAME, flows, seed).await?;
    app.signal.send(())?;

    // Then every 'small' event is dispatched while the 'big' run is still going
    let all = || small.load(Ordering::SeqCst) == 12;
    assert!(until(Duration::from_secs(3600), all).await);
    assert_eq!(going.load(Ordering::SeqCst), 1, "the big run is not going");
    gate.open();
    let finished = || going.load(Ordering::SeqCst) == 2;
    assert!(until(Duration::from_secs(5), finished).await);
    app.stop().await
}

/// The cursor after each of the default lane's reads, the id of the event it read, from its
/// `debug` lines.
fn cursors() -> Vec<String> {
    lines()
        .iter()
        .filter_map(|line| Some(line.strip_prefix("lane default read ")?.to_owned()))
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

/// The store `App::start` made for the test `name`.
fn store_of(name: &str) -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("fr_rannoch_132")
        .join(format!("{name}-store"))
        .join("store.db")
}

/// A row of `_events`: id, source, ty, data, `run_at` and status.
type Stored = (Uuid, Option<Uuid>, u16, String, Option<DateTime<Utc>>, i64);

/// Every row of `_events` in the store at `path`, in id order.
fn rows(path: &Path) -> Result<Vec<Stored>> {
    let conn = ready(path)?;
    let mut select =
        conn.prepare("SELECT id, source, ty, data, run_at, status FROM _events ORDER BY id")?;
    let read = select.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Option<String>>(1)?,
            r.get::<_, u16>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, i64>(5)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in read {
        let (id, source, ty, data, run_at, status) = row?;
        let source = source.map(|s| s.parse()).transpose()?;
        let run_at = run_at.map(|t| t.parse()).transpose()?;
        out.push((id.parse()?, source, ty, data, run_at, status));
    }
    Ok(out)
}

/// The rows at `status` whose source is `id`.
fn about(rows: &[Stored], id: Uuid, status: i64) -> Vec<Stored> {
    let about = rows.iter().filter(|r| r.1 == Some(id) && r.5 == status);
    about.cloned().collect()
}

/// The event sent with `data`, as the append writes it: a JSON string.
fn sent(rows: &[Stored], data: &str) -> Option<Stored> {
    let data = format!("\"{data}\"");
    rows.iter()
        .find(|r| r.5 == 0 && r.1.is_none() && r.3 == data)
        .cloned()
}

/// The attempts of the chain that starts at `first`: it, then each retry, a 0 whose source is
/// the attempt before it.
fn chain(rows: &[Stored], first: &Stored) -> Vec<Stored> {
    let mut chain = vec![first.clone()];
    while let Some(retry) = chain.last().and_then(|at| about(rows, at.0, 0).pop()) {
        chain.push(retry);
    }
    chain
}

/// A flow that sends `result` at `status` about the event it runs, then returns `Err` with that
/// result when `status` is -1, as a run that fails does.
fn sends(status: Status, result: &'static str) -> Arc<Flow<Ty, String>> {
    Arc::new(Flow {
        run: Box::new(
            move |event: &Row, _: &Row, sender: &Sender<Ty, String>, _: bool, _: &Chain<'_>| {
                let result = format!("{result} {}", event.id);
                sender
                    .send(Event {
                        id: Uuid::nil(),
                        source: Some(event.id),
                        ty: Ty(event.ty),
                        data: result.clone(),
                        run_at: None,
                        status,
                    })
                    .map_err(|e| e.to_string())?;
                if status == Status::Binned {
                    return Err(result);
                }
                Ok(())
            },
        ),
    })
}

/// A flow that panics.
fn panics() -> Arc<Flow<Ty, String>> {
    Arc::new(Flow {
        run: Box::new(
            |_: &Row, _: &Row, _: &Sender<Ty, String>, _: bool, _: &Chain<'_>| panic!("boom"),
        ),
    })
}

#[tokio::test(start_paused = true)]
async fn the_1_is_sent_when_the_event_is_read() -> Result<()> {
    const NAME: &str = "the_1_is_sent_when_the_event_is_read";
    if !child(NAME, "")? {
        return Ok(());
    }
    // Given a lane holding three events, whose first two runs each wait at a gate
    let (first, second) = (Arc::new(Gate::default()), Arc::new(Gate::default()));
    let (_first, _second) = (Opens(first.clone()), Opens(second.clone()));
    let record: Ran = Arc::default();
    let (pages, gates) = (record.clone(), (first.clone(), second.clone()));
    let flows = ByTy(HashMap::from([(
        30,
        flow(move |e| {
            note(&pages, e);
            match e.data.as_str() {
                "\"first\"" => gates.0.wait(),
                "\"second\"" => gates.1.wait(),
                _ => {}
            }
        }),
    )]));
    let seed = |conn: &mut Connection| -> Result<()> {
        for page in ["first", "second", "third"] {
            _events::factory()
                .id(clock::new_id().to_string())
                .ty(30)
                .data(format!("\"{page}\""))
                .status(0)
                .insert(conn)?;
        }
        Ok(())
    };
    let app = App::start(NAME, flows, seed).await?;
    let path = store_of(NAME);
    let ones = || -> Result<Vec<String>> {
        let rows = rows(&path)?;
        let mut read = Vec::new();
        for page in ["first", "second", "third"] {
            let event = sent(&rows, page).ok_or(page)?;
            if !about(&rows, event.0, 1).is_empty() {
                read.push(page.to_owned());
            }
        }
        Ok(read)
    };
    let has = |pages: &[&str]| ones().is_ok_and(|read| read == pages);

    // When its dispatcher reads the first to process it
    app.signal.send(())?;
    assert!(until(Duration::from_secs(5), || has(&["first"])).await);

    // Then only the first has a 1, and the others have none until each is read
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(ones()?, ["first"]);
    first.open();
    assert!(until(Duration::from_secs(5), || has(&["first", "second"])).await);
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(ones()?, ["first", "second"]);
    second.open();
    let all = || has(&["first", "second", "third"]);
    assert!(until(Duration::from_secs(5), all).await, "{:?}", ones());
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn the_queue_only_adds_rows_to_events() -> Result<()> {
    const NAME: &str = "the_queue_only_adds_rows_to_events";
    if !child(NAME, "[queue]\nattempts = 3\nfirst_wait_ms = 100\n")? {
        return Ok(());
    }
    // Given a store that notes each change to a row of _events or removal of one
    let seed = |conn: &mut Connection| -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE changed (what TEXT NOT NULL);
            CREATE TRIGGER updated BEFORE UPDATE ON _events
            BEGIN INSERT INTO changed VALUES ('updated ' || old.id); END;
            CREATE TRIGGER deleted BEFORE DELETE ON _events
            BEGIN INSERT INTO changed VALUES ('deleted ' || old.id); END;",
        )?;
        Ok(())
    };
    let flows = ByTy(HashMap::from([
        (1, sends(Status::Processed, "made")),
        (2, sends(Status::Binned, "failed")),
    ]));
    let app = App::start(NAME, flows, seed).await?;
    let path = store_of(NAME);

    // When the queue runs an event that succeeds, one that fails until its chain is dead, and
    // one with no flow
    app.send(1, "made", None)?;
    app.send(2, "fails", None)?;
    app.send(3, "lost", None)?;
    let done = || -> Result<bool> {
        let rows = rows(&path)?;
        let (Some(made), Some(fails), Some(lost)) = (
            sent(&rows, "made"),
            sent(&rows, "fails"),
            sent(&rows, "lost"),
        ) else {
            return Ok(false);
        };
        let chain = chain(&rows, &fails);
        let dead = chain.len() == 3 && chain.iter().all(|a| about(&rows, a.0, -1).len() == 1);
        Ok(dead && !about(&rows, made.0, 2).is_empty() && !about(&rows, lost.0, -1).is_empty())
    };
    assert!(until(Duration::from_secs(30), || done().unwrap_or(false)).await);
    tokio::time::advance(Duration::from_secs(1)).await;

    // Then the queue has added rows, and changed and deleted none
    let conn = ready(&path)?;
    let mut select = conn.prepare("SELECT what FROM changed")?;
    let changed: Vec<String> = select
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(changed, Vec::<String>::new());
    drop(select);
    drop(conn);
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn each_retry_comes_due_later_than_the_one_before_it() -> Result<()> {
    const NAME: &str = "each_retry_comes_due_later_than_the_one_before_it";
    // Given a flow that fails every time, in a lane whose batches, and so each failed attempt's
    // -1, land well after the attempt's retry comes due
    let toml = "[queue]\nattempts = 4\nfirst_wait_ms = 100\n\n[lane.slow]\ntys = [2]\nheartbeat_ms = 1000\n";
    if !child(NAME, toml)? {
        return Ok(());
    }
    let flows = ByTy(HashMap::from([(2, sends(Status::Binned, "failed"))]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;
    let path = store_of(NAME);

    // When an event is sent and its attempts fail
    app.send(2, "fails", None)?;
    let retries = || -> Result<Vec<Stored>> {
        let rows = rows(&path)?;
        let Some(first) = sent(&rows, "fails") else {
            return Ok(Vec::new());
        };
        Ok(chain(&rows, &first).split_off(1))
    };
    let three = || retries().is_ok_and(|r| r.len() >= 3);
    assert!(
        until(Duration::from_secs(30), three).await,
        "{:?}",
        retries()
    );

    // Then each retry is a new event, and each retry's run_at is later than the one before it
    let retries = retries()?;
    let ids: Vec<Uuid> = retries.iter().map(|r| r.0).collect();
    assert!(ids.is_sorted(), "{ids:?}");
    let due: Vec<DateTime<Utc>> = retries.iter().filter_map(|r| r.4).collect();
    assert_eq!(due.len(), retries.len(), "a retry with no run_at");
    assert!(due.windows(2).all(|w| w[0] < w[1]), "{due:?}");
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn every_minus_1_carries_its_reason() -> Result<()> {
    const NAME: &str = "every_minus_1_carries_its_reason";
    if !child(NAME, "[queue]\nattempts = 2\nfirst_wait_ms = 100\n")? {
        return Ok(());
    }
    // Given a flow that fails every time, a flow that panics, and a ty with no flow
    let flows = ByTy(HashMap::from([
        (2, sends(Status::Binned, "failed")),
        (4, panics()),
    ]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;
    let path = store_of(NAME);

    // When an event of each is sent, and the failing one's chain runs out of attempts
    app.send(2, "fails", None)?;
    app.send(3, "lost", None)?;
    app.send(4, "panics", None)?;
    let done = || -> Result<bool> {
        let rows = rows(&path)?;
        let (Some(fails), Some(lost), Some(panics)) = (
            sent(&rows, "fails"),
            sent(&rows, "lost"),
            sent(&rows, "panics"),
        ) else {
            return Ok(false);
        };
        let chain = chain(&rows, &fails);
        let dead = chain.len() == 2 && chain.iter().all(|a| about(&rows, a.0, -1).len() == 1);
        Ok(dead && !about(&rows, lost.0, -1).is_empty() && !about(&rows, panics.0, -1).is_empty())
    };
    assert!(until(Duration::from_secs(30), || done().unwrap_or(false)).await);
    tokio::time::advance(Duration::from_secs(1)).await;

    // Then the dead letter is a -1, and every -1 carries its reason
    let rows = rows(&path)?;
    let reason = |event: &Stored| -> Result<String> {
        let minus = about(&rows, event.0, -1);
        let [(.., data, _, _)] = minus.as_slice() else {
            return Err(format!("{} has {} -1s", event.0, minus.len()).into());
        };
        Ok(serde_json::from_str::<String>(data)?)
    };
    let fails = sent(&rows, "fails").ok_or("fails")?;
    let chain = chain(&rows, &fails);
    let dead = chain.last().ok_or("no attempt")?;
    assert_eq!(reason(dead)?, format!("failed {}", dead.0));
    assert_eq!(reason(&sent(&rows, "lost").ok_or("lost")?)?, "no processor");
    let panicked = reason(&sent(&rows, "panics").ok_or("panics")?)?;
    assert_eq!(panicked, "the run panicked: boom");
    for minus in rows.iter().filter(|r| r.5 == -1) {
        let why: String = serde_json::from_str(&minus.3)?;
        assert!(!why.trim().is_empty(), "the -1 {} has no reason", minus.0);
    }
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn every_event_has_the_event_that_added_it_as_its_source() -> Result<()> {
    const NAME: &str = "every_event_has_the_event_that_added_it_as_its_source";
    if !child(NAME, "[queue]\nattempts = 2\nfirst_wait_ms = 100\n")? {
        return Ok(());
    }
    // Given a flow that succeeds, a flow that fails every time, and a ty with no flow
    let flows = ByTy(HashMap::from([
        (1, sends(Status::Processed, "made")),
        (2, sends(Status::Binned, "failed")),
    ]));
    let app = App::start(NAME, flows, |_| Ok(())).await?;
    let path = store_of(NAME);

    // When an event of each is sent and the queue has done with them
    app.send(1, "made", None)?;
    app.send(2, "fails", None)?;
    app.send(3, "lost", None)?;
    let done = || -> Result<bool> {
        let rows = rows(&path)?;
        let (Some(made), Some(fails), Some(lost)) = (
            sent(&rows, "made"),
            sent(&rows, "fails"),
            sent(&rows, "lost"),
        ) else {
            return Ok(false);
        };
        let chain = chain(&rows, &fails);
        let dead = chain.len() == 2 && chain.iter().all(|a| about(&rows, a.0, -1).len() == 1);
        Ok(dead && !about(&rows, made.0, 2).is_empty() && !about(&rows, lost.0, -1).is_empty())
    };
    assert!(until(Duration::from_secs(30), || done().unwrap_or(false)).await);
    tokio::time::advance(Duration::from_secs(1)).await;

    // Then every event but the three sent has a source, the event that added it
    let rows = rows(&path)?;
    let sent3: Vec<Stored> = ["made", "fails", "lost"]
        .iter()
        .filter_map(|data| sent(&rows, data))
        .collect();
    assert_eq!(sent3.len(), 3);
    for row in rows.iter().filter(|r| !sent3.contains(r)) {
        let source = row.1.ok_or(format!("{} has no source", row.0))?;
        let added = rows.iter().find(|r| r.0 == source);
        let added = added.ok_or(format!("{}'s source {source} is not in _events", row.0))?;
        assert_eq!(added.5, 0, "{}'s source is a status, not an event", row.0);
    }

    // And each event the queue added itself has its own: each 1 the event it read, the -1 the
    // event with no flow, and the retry the attempt that failed before it
    let events: Vec<&Stored> = rows.iter().filter(|r| r.5 == 0).collect();
    for event in &events {
        assert_eq!(
            about(&rows, event.0, 1).len(),
            1,
            "{} has no one 1",
            event.0
        );
    }
    let lost = sent(&rows, "lost").ok_or("lost")?;
    let minus = about(&rows, lost.0, -1);
    let [(.., why, _, _)] = minus.as_slice() else {
        return Err("the event with no flow has no one -1".into());
    };
    assert_eq!(why, "\"no processor\"");
    let fails = sent(&rows, "fails").ok_or("fails")?;
    let chain = chain(&rows, &fails);
    assert_eq!(chain.len(), 2);
    assert_eq!(
        chain[1].1,
        Some(fails.0),
        "the retry's source is not the failed attempt"
    );
    assert_eq!(events.len(), 4, "{events:?}");
    app.stop().await
}

/// The data of each event that has a 1, in the order the 1s were sent, which is the order of the
/// 1s' ids.
fn ones_in_order(path: &Path) -> Result<Vec<String>> {
    let rows = rows(path)?;
    let mut ones = Vec::new();
    for one in rows.iter().filter(|r| r.5 == 1) {
        let event = rows.iter().find(|r| Some(r.0) == one.1).ok_or("no event")?;
        ones.push(event.3.clone());
    }
    Ok(ones)
}

#[tokio::test(start_paused = true)]
async fn a_lane_starts_its_held_events_in_id_order() -> Result<()> {
    const NAME: &str = "a_lane_starts_its_held_events_in_id_order";
    if !child(NAME, "")? {
        return Ok(());
    }
    // Given a lane whose dispatcher has read several events
    let pages: Vec<String> = (0..8).map(|i| format!("\"page{i}\"")).collect();
    let flows = ByTy(HashMap::from([(30, flow(|_| {}))]));
    let seed = |conn: &mut Connection| -> Result<()> {
        for page in &pages {
            _events::factory()
                .id(clock::new_id().to_string())
                .ty(30)
                .data(page.clone())
                .status(0)
                .insert(conn)?;
        }
        Ok(())
    };
    let app = App::start(NAME, flows, seed).await?;
    let path = store_of(NAME);

    // When it starts them
    app.signal.send(())?;
    let all = || ones_in_order(&path).is_ok_and(|ones| ones.len() == pages.len());
    assert!(until(Duration::from_secs(5), all).await);

    // Then their 1s are sent in id order
    assert_eq!(ones_in_order(&path)?, pages);
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn the_scheduled_lane_starts_the_first_held_event_that_is_due() -> Result<()> {
    const NAME: &str = "the_scheduled_lane_starts_the_first_held_event_that_is_due";
    if !child(NAME, "")? {
        return Ok(());
    }
    // Given the scheduled lane holds an event not yet due before one that is due
    let (later, due) = (
        clock::now() + TimeDelta::hours(1),
        clock::now() - TimeDelta::minutes(1),
    );
    let seed = |conn: &mut Connection| -> Result<()> {
        for (data, run_at) in [("\"later\"", later), ("\"due\"", due)] {
            _events::factory()
                .id(clock::new_id().to_string())
                .ty(30)
                .data(data)
                .run_at(run_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .status(0)
                .insert(conn)?;
        }
        Ok(())
    };
    let flows = ByTy(HashMap::from([(30, flow(|_| {}))]));
    let app = App::start(NAME, flows, seed).await?;
    let path = store_of(NAME);

    // When it starts its next event
    app.signal.send(())?;
    let one = || ones_in_order(&path).is_ok_and(|ones| !ones.is_empty());
    assert!(until(Duration::from_secs(5), one).await);

    // Then the 1 it sends is for the one that is due
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(ones_in_order(&path)?, ["\"due\""]);
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn a_lane_with_two_workers_has_two_events_in_their_runs_at_once() -> Result<()> {
    const NAME: &str = "a_lane_with_two_workers_has_two_events_in_their_runs_at_once";
    if !child(NAME, "[lane.items]\ntys = [30]\nworkers = 2\n")? {
        return Ok(());
    }
    let gate = Arc::new(Gate::default());
    let _opens = Opens(gate.clone());
    let going = Arc::new(AtomicUsize::new(0));
    let (g, n) = (gate.clone(), going.clone());
    let flows = ByTy(HashMap::from([(
        30,
        flow(move |_| {
            n.fetch_add(1, Ordering::SeqCst);
            g.wait();
        }),
    )]));
    let seed = |conn: &mut Connection| -> Result<()> {
        for i in 0..2 {
            _events::factory()
                .id(clock::new_id().to_string())
                .ty(30)
                .data(format!("\"e{i}\""))
                .status(0)
                .insert(conn)?;
        }
        Ok(())
    };
    let app = App::start(NAME, flows, seed).await?;
    app.signal.send(())?;
    let both = || going.load(Ordering::SeqCst) == 2;
    let ok = until(Duration::from_secs(5), both).await;
    let at_once = going.load(Ordering::SeqCst);
    gate.open();
    assert!(ok, "two workers ran {at_once} of two events at once");
    app.stop().await
}

#[tokio::test(start_paused = true)]
async fn a_chain_read_failure_is_retried_while_wake_signals_keep_arriving() -> Result<()> {
    const NAME: &str = "a_chain_read_failure_is_retried_while_wake_signals_keep_arriving";
    if !child(NAME, "[lane.items]\ntys = [30]\n")? {
        return Ok(());
    }
    let ran = Arc::new(AtomicUsize::new(0));
    let r = ran.clone();
    let flows = ByTy(HashMap::from([(
        30,
        flow(move |_| {
            r.fetch_add(1, Ordering::SeqCst);
        }),
    )]));
    let (s, minus, e) = (clock::new_id(), clock::new_id(), clock::new_id());
    let seed = move |conn: &mut Connection| -> Result<()> {
        conn.execute(
            "INSERT INTO _events (id, source, ty, data, run_at, status) VALUES (?1, NULL, 31, X'00', NULL, 0)",
            [s.to_string()],
        )?;
        conn.execute(
            "INSERT INTO _events (id, source, ty, data, run_at, status) VALUES (?1, ?2, 31, '\"no\"', NULL, -1)",
            [minus.to_string(), s.to_string()],
        )?;
        conn.execute(
            "INSERT INTO _events (id, source, ty, data, run_at, status) VALUES (?1, ?2, 30, '\"e\"', NULL, 0)",
            [e.to_string(), s.to_string()],
        )?;
        Ok(())
    };
    let app = App::start(NAME, flows, seed).await?;
    app.signal.send(())?;
    let failed = || {
        lines()
            .iter()
            .any(|l| l.contains("could not read the chain"))
    };
    assert!(
        until(Duration::from_secs(5), failed).await,
        "no chain failure: {:?}",
        lines()
    );
    // The store recovers: the chain can be read now.
    let store = store_of(NAME);
    ready(&store)?.execute(
        "UPDATE _events SET data = '\"s\"' WHERE id = ?1",
        [s.to_string()],
    )?;
    // Steady wakes, one every 20 ms, for 5 s; first_wait is 100 ms.
    let mut at = None;
    for i in 0..250 {
        app.signal.send(())?;
        tokio::time::advance(Duration::from_millis(20)).await;
        tokio::task::yield_now().await;
        if ran.load(Ordering::SeqCst) > 0 {
            at = Some(i);
            break;
        }
    }
    let quiet = until(Duration::from_secs(1), || ran.load(Ordering::SeqCst) > 0).await;
    eprintln!("ran under steady wakes after tick {at:?}; ran once wakes stopped: {quiet}");
    assert!(
        at.is_some(),
        "the event did not run in 5 s of steady wakes (ran after they stopped: {quiet})"
    );
    app.stop().await
}
