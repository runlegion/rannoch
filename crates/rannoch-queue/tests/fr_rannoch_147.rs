//! FR-RANNOCH-147's four scenarios of `tests/features/fr_rannoch_147.feature`, one test each: a
//! run of a flow of three steps through the real store, rannoch, `Events` and the queue, its
//! processors registered with rannoch-processor and wired by rannoch-flow from the flow file this
//! binary's settings name. Each step's up adds the input it is given to a stand-in for the app's
//! knowledge, and its down takes that input back, whatever of it is there. Each test runs over a
//! store of its own and reads the record from `_events`. Every test runs with the clock frozen.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage, clock};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Registry};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The `ty` of each step: count, shout and sign.
const COUNT: u16 = 60;
const SHOUT: u16 = 61;
const SIGN: u16 = 62;

/// The flow: count, then shout, then sign.
const FLOW: &str = r#"{ "name": "note", "steps": [
  { "do": "count", "next": "shout" },
  { "do": "shout", "next": "sign" },
  { "do": "sign" }
] }"#;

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

#[derive(Serialize, Deserialize)]
struct Note {
    text: String,
}

#[derive(Serialize, Deserialize)]
struct Counted {
    text: String,
    words: usize,
}

#[derive(Serialize, Deserialize)]
struct Signed {
    signed: String,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The app's knowledge, and what the test makes the steps do.
#[derive(Default)]
struct App {
    /// Each input an up added and no down took back, with the step's name.
    knowledge: Mutex<Vec<(&'static str, Value)>>,
    /// How many of each step's next ups fail, after adding.
    failing: Mutex<HashMap<&'static str, u32>>,
    /// The steps whose downs fail.
    stuck: Mutex<HashSet<&'static str>>,
}

impl App {
    /// The up every step shares: adds `input` to the knowledge, then fails when told to.
    fn up(&self, name: &'static str, input: &impl Serialize) -> std::result::Result<(), String> {
        lock(&self.knowledge).push((name, json!(input)));
        let mut failing = lock(&self.failing);
        match failing.get_mut(name) {
            Some(times) if *times > 0 => {
                *times -= 1;
                Err(format!("{name} failed"))
            }
            _ => Ok(()),
        }
    }

    /// The down every step shares: takes `input` back from the knowledge, or fails when told to.
    fn down(&self, name: &'static str, input: &impl Serialize) -> std::result::Result<(), String> {
        if lock(&self.stuck).contains(name) {
            return Err(format!("{name} cannot be taken back"));
        }
        let input = json!(input);
        lock(&self.knowledge).retain(|(n, held)| !(*n == name && *held == input));
        Ok(())
    }

    fn knowledge(&self) -> Vec<(&'static str, Value)> {
        lock(&self.knowledge).clone()
    }
}

/// Counts a note's words.
struct Count(Arc<App>);
/// Shouts a counted note.
struct Shout(Arc<App>);
/// Signs a shouted note.
struct Sign(Arc<App>);

impl Processor for Count {
    type Input = Note;
    type Output = Counted;
    fn up(&self, input: Note, _: Uuid) -> std::result::Result<Counted, String> {
        self.0.up("count", &input)?;
        let words = input.text.split_whitespace().count();
        Ok(Counted {
            text: input.text,
            words,
        })
    }
    fn down(&self, input: Note, _: Uuid) -> std::result::Result<(), String> {
        self.0.down("count", &input)
    }
}

impl Processor for Shout {
    type Input = Counted;
    type Output = Counted;
    fn up(&self, input: Counted, _: Uuid) -> std::result::Result<Counted, String> {
        self.0.up("shout", &input)?;
        Ok(Counted {
            text: input.text.to_uppercase(),
            words: input.words,
        })
    }
    fn down(&self, input: Counted, _: Uuid) -> std::result::Result<(), String> {
        self.0.down("shout", &input)
    }
}

impl Processor for Sign {
    type Input = Counted;
    type Output = Signed;
    fn up(&self, input: Counted, _: Uuid) -> std::result::Result<Signed, String> {
        self.0.up("sign", &input)?;
        Ok(Signed {
            signed: format!("{} ({} words)", input.text, input.words),
        })
    }
    fn down(&self, input: Counted, _: Uuid) -> std::result::Result<(), String> {
        self.0.down("sign", &input)
    }
}

/// Writes the flow file and loads settings naming its folder, once for the process and before
/// rannoch opens.
fn settings() -> std::result::Result<(), String> {
    static DONE: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let write = || -> Result<()> {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("fr-rannoch-147-flows");
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir)?;
        fs::write(dir.join("note.json"), FLOW)?;
        let settings = dir.with_extension("toml");
        fs::write(&settings, format!("[flow]\ndir = '{}'\n", dir.display()))?;
        Ok(rannoch_settings::load(&settings)?)
    };
    DONE.get_or_init(|| write().map_err(|e| e.to_string()))
        .clone()
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// A row of `_events`.
#[derive(Debug, Clone)]
struct Row {
    id: Uuid,
    source: Option<Uuid>,
    ty: u16,
    data: Value,
    status: i64,
}

/// Every row of `_events`, in id order.
fn record(path: &Path) -> Result<Vec<Row>> {
    let conn = ready(path)?;
    let sql = "SELECT id, source, ty, data, status FROM _events ORDER BY id";
    let mut select = conn.prepare(sql)?;
    let rows = select.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Option<String>>(1)?,
            r.get::<_, u16>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, i64>(4)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (id, source, ty, data, status) = row?;
        out.push(Row {
            id: id.parse()?,
            source: source.map(|s| s.parse()).transpose()?,
            ty,
            data: serde_json::from_str(&data)?,
            status,
        });
    }
    Ok(out)
}

/// Whether `r` is a down's event: at status 0, its data an object whose one field is `down`.
fn is_down(r: &Row) -> bool {
    r.status == 0
        && r.data
            .as_object()
            .is_some_and(|o| o.len() == 1 && o.contains_key("down"))
}

/// The statuses about `id`, in id order.
fn statuses(rows: &[Row], id: Uuid) -> Vec<(i64, Value)> {
    rows.iter()
        .filter(|r| r.source == Some(id) && r.status != 0)
        .map(|r| (r.status, r.data.clone()))
        .collect()
}

/// The events of `ty` that are not down's events: the step's attempts, in id order.
fn attempts(rows: &[Row], ty: u16) -> Vec<&Row> {
    rows.iter()
        .filter(|r| r.status == 0 && r.ty == ty && !is_down(r))
        .collect()
}

/// Whether count's down's event has a status: the take-back has reached the first step.
fn taken_back(rows: &[Row]) -> bool {
    rows.iter()
        .any(|r| is_down(r) && r.ty == COUNT && !statuses(rows, r.id).is_empty())
}

/// Runs a note through the flow over a fresh store `name`, its steps' ups failing as `failing`
/// says and the downs of `stuck` failing, until `ended` holds of the record and 5 s more of the
/// clock have passed, long enough for any retry's wait; the store and the app.
async fn run(
    name: &str,
    failing: &[(&'static str, u32)],
    stuck: &[&'static str],
    ended: impl Fn(&[Row]) -> bool,
) -> Result<(PathBuf, Arc<App>)> {
    settings()?;
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("fr-rannoch-147")
        .join(name);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let path = dir.join("store.db");
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    store.apply()?;
    let app = Arc::new(App::default());
    lock(&app.failing).extend(failing.iter().copied());
    lock(&app.stuck).extend(stuck.iter().copied());
    let mut registry = Registry::default();
    registry.register("count", Ty(COUNT), Count(app.clone()))?;
    registry.register("shout", Ty(SHOUT), Shout(app.clone()))?;
    registry.register("sign", Ty(SIGN), Sign(app.clone()))?;
    let wired = Arc::new(Wired::<Ty, Value>::read(registry)?);
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal);
    let rannoch = Rannoch::open(Config {
        store: Some(store),
        append: Some(Arc::new(events) as Arc<dyn Append<Ty, Value>>),
        ..Config::default()
    })?;
    let settings = Settings {
        attempts: 3,
        ..Settings::new(Duration::from_millis(100))
    };
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), wired, settings);

    rannoch.sender().send(Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(COUNT),
        data: json!({ "text": "rannoch keeps every event" }),
        run_at: None,
        status: Status::Added,
    })?;
    let start = clock::elapsed();
    while !ended(&record(&path)?) {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the run did not end"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    tokio::task::spawn_blocking(move || {
        rannoch.shutdown();
        queue.join()
    })
    .await??;
    Ok((path, app))
}

/// Every line logged at `error` in this process.
struct Lines(Mutex<Vec<String>>);

impl log::Log for Lines {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() == log::Level::Error
    }
    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            lock(&self.0).push(record.args().to_string());
        }
    }
    fn flush(&self) {}
}

static LINES: Lines = Lines(Mutex::new(Vec::new()));

/// Starts keeping every line logged at `error`, once a process.
fn keep_errors() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if log::set_logger(&LINES).is_ok() {
            log::set_max_level(log::LevelFilter::Error);
        }
    });
}

#[tokio::test(start_paused = true)]
async fn a_step_that_stumbles_is_run_again_cleanly() -> Result<()> {
    // Given a flow whose step adds to the app's knowledge and fails the first time it runs
    // When the app sends an event and the step's retry works
    let signed = |rows: &[Row]| {
        attempts(rows, SIGN)
            .iter()
            .any(|e| statuses(rows, e.id).iter().any(|s| s.0 == 2))
    };
    let (path, app) = run("stumbles", &[("count", 1)], &[], signed).await?;
    let rows = record(&path)?;
    let counts = attempts(&rows, COUNT);
    println!(
        "count's attempts: {}; knowledge: {:?}",
        counts.len(),
        app.knowledge()
    );

    // Then the app's knowledge holds what the step adds once, not twice
    let note = json!({ "text": "rannoch keeps every event" });
    let held = app.knowledge();
    assert_eq!(counts.len(), 2);
    assert_eq!(held.iter().filter(|(n, _)| *n == "count").count(), 1);
    assert_eq!(held[0], ("count", note));

    // And the flow goes on to the step that follows
    let next = rows.iter().find(|r| r.ty == SHOUT && r.status == 0);
    assert_eq!(next.and_then(|r| r.source), Some(counts[1].id));
    assert_eq!(
        held.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        ["count", "shout", "sign"]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_flow_that_cannot_finish_is_taken_back() -> Result<()> {
    // Given a flow of several steps that each add to the app's knowledge, whose last step never
    // works
    // When the app sends an event and the last step has used all its attempts
    let (path, app) = run("cannot_finish", &[("sign", u32::MAX)], &[], taken_back).await?;
    let rows = record(&path)?;
    let signs = attempts(&rows, SIGN);
    let after: Vec<(u16, bool)> = signs
        .iter()
        .flat_map(|s| {
            rows.iter()
                .filter(|r| r.source == Some(s.id) && r.status == 0)
        })
        .map(|r| (r.ty, is_down(r)))
        .collect();
    println!(
        "sign's attempts: {}; sent from them: {after:?}; knowledge: {:?}",
        signs.len(),
        app.knowledge()
    );

    // Then nothing follows the last step: from its attempts, only its retries and its own down
    assert_eq!(signs.len(), 3);
    assert_eq!(after, [(SIGN, false), (SIGN, false), (SIGN, true)]);
    assert!(
        signs
            .iter()
            .all(|s| statuses(&rows, s.id).iter().all(|st| st.0 != 2))
    );

    // And the app's knowledge holds nothing the run added
    assert_eq!(app.knowledge(), []);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_taken_back_flow_is_in_the_record() -> Result<()> {
    // Given a flow that could not finish and was taken back
    let (path, _) = run("in_the_record", &[("sign", u32::MAX)], &[], taken_back).await?;

    // When someone reads the record of events
    let rows = record(&path)?;
    let downs: Vec<(u16, Value, Vec<i64>)> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| {
            let st = statuses(&rows, r.id).into_iter().map(|s| s.0).collect();
            (r.ty, r.data.clone(), st)
        })
        .collect();
    for down in &downs {
        println!("taken back: {down:?}");
    }

    // Then they find, for every step that ran, that it was taken back, the last step first
    let given = |ty| json!({ "down": attempts(&rows, ty)[0].data });
    assert_eq!(
        downs,
        [
            (SIGN, given(SIGN), vec![1, 2]),
            (SHOUT, given(SHOUT), vec![1, 2]),
            (COUNT, given(COUNT), vec![1, 2]),
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failed_taking_back_is_one_and_done() -> Result<()> {
    keep_errors();
    // Given a flow being taken back, one of whose steps cannot be taken back
    // When that step's taking back fails
    let failing = [("sign", u32::MAX)];
    let (path, app) = run("one_and_done", &failing, &["shout"], taken_back).await?;
    let rows = record(&path)?;
    let shout_downs: Vec<&Row> = rows
        .iter()
        .filter(|r| is_down(r) && r.ty == SHOUT)
        .collect();
    let down = shout_downs.first().ok_or("no down for shout")?;
    let st = statuses(&rows, down.id);
    let from_it: Vec<&Row> = rows
        .iter()
        .filter(|r| r.source == Some(down.id) && r.status == 0)
        .collect();
    let logged: Vec<String> = lock(&LINES.0)
        .iter()
        .filter(|l| l.contains(&down.id.to_string()))
        .cloned()
        .collect();
    println!(
        "shout's down {}: {st:?}; sent from it: {from_it:?}; logged: {logged:?}",
        down.id
    );
    println!("knowledge: {:?}", app.knowledge());

    // Then it is not tried again
    assert_eq!(shout_downs.len(), 1);
    assert_eq!(
        st,
        [
            (1, json!("taken")),
            (-1, json!("shout cannot be taken back"))
        ]
    );
    assert!(from_it.is_empty());

    // And an error is logged
    assert_eq!(
        logged,
        [format!(
            "the down {} failed: shout cannot be taken back",
            down.id
        )]
    );
    Ok(())
}
