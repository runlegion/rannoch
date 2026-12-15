//! What rannoch-flow's test binaries share: the app's processors and the knowledge they add to,
//! the settings file (loaded once a process), flow files on disk, the app over the real store and
//! queue, rows written to `_events` by hand, reads of `_events`, and the lines logged at `error`.
#![allow(dead_code, reason = "each test binary uses its own part")]

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::clock::new_id;
use rannoch_core::forgr::_events;
use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Registry};
use rannoch_queue::Queue;
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(crate) const READ: u16 = 10;
pub(crate) const CHECK: u16 = 11;
pub(crate) const ACCEPT: u16 = 12;
pub(crate) const REJECT: u16 = 13;

/// Read, then check, then accept.
pub(crate) const PIPE: &str = r#"{
  "name": "pipe",
  "steps": [
    { "do": "read", "next": "check" },
    { "do": "check", "next": "accept" },
    { "do": "accept" }
  ]
}"#;

/// Read, then check, then accept when ok is true, else reject.
pub(crate) const BRANCH: &str = r#"{
  "name": "intake",
  "steps": [
    { "do": "read", "next": "check" },
    { "do": "check", "next": [
      { "if": { "ok": true }, "next": "accept" },
      { "next": "reject" }
    ] },
    { "do": "accept" },
    { "do": "reject" }
  ]
}"#;

/// Read, alone.
pub(crate) const ONE: &str = r#"{ "name": "one", "steps": [ { "do": "read" } ] }"#;

/// A number that is not one of the app's `ty`s.
pub(crate) const NOT_THE_APPS: u16 = 77;

/// The app's `ty`: any number but [`NOT_THE_APPS`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Ty(pub(crate) u16);

impl From<Ty> for u16 {
    fn from(ty: Ty) -> u16 {
        ty.0
    }
}

impl TryFrom<u16> for Ty {
    type Error = ();
    fn try_from(n: u16) -> std::result::Result<Ty, ()> {
        if n == NOT_THE_APPS {
            Err(())
        } else {
            Ok(Ty(n))
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The app's knowledge, a stand-in the test owns: it keeps what each up sends it, and gives up
/// whatever of a payload it holds when a down takes it back.
#[derive(Debug, Default)]
pub(crate) struct Ontology {
    held: Mutex<Vec<(&'static str, Value)>>,
    log: Mutex<Vec<(&'static str, &'static str, Value)>>,
}

impl Ontology {
    fn send(&self, from: &'static str, data: Value) {
        lock(&self.held).push((from, data.clone()));
        lock(&self.log).push(("send", from, data));
    }

    /// Takes back whatever of `data` from `from` it holds, which may be nothing.
    fn take_back(&self, from: &'static str, data: &Value) {
        lock(&self.held).retain(|(f, d)| !(*f == from && d == data));
        lock(&self.log).push(("take back", from, data.clone()));
    }
}

/// What the test makes the processors do, and what they did.
#[derive(Debug, Default)]
pub(crate) struct Script {
    failing: Mutex<HashMap<&'static str, u32>>,
    failing_downs: Mutex<HashMap<&'static str, u32>>,
    panicking: Mutex<HashSet<&'static str>>,
    downs_off: Mutex<bool>,
    entered: Mutex<Vec<(&'static str, Uuid)>>,
    ran: Mutex<Vec<(&'static str, &'static str, Uuid)>>,
    outputs: Mutex<Vec<(&'static str, Value)>>,
    ontology: Ontology,
}

impl Script {
    /// `name`'s next `times` ups fail, after sending their input to the knowledge.
    pub(crate) fn fail_ups(&self, name: &'static str, times: u32) {
        lock(&self.failing).insert(name, times);
    }

    /// `name`'s next `times` downs fail, taking nothing back.
    pub(crate) fn fail_downs(&self, name: &'static str, times: u32) {
        lock(&self.failing_downs).insert(name, times);
    }

    /// `name`'s ups panic, after sending their input to the knowledge.
    pub(crate) fn panic_ups(&self, name: &'static str) {
        lock(&self.panicking).insert(name);
    }

    /// The knowledge holds `data` from `from`, as an up sent it before its process stopped.
    pub(crate) fn sent_before(&self, from: &'static str, data: Value) {
        lock(&self.ontology.held).push((from, data));
    }

    /// Every down takes nothing back: the control of a down that runs.
    pub(crate) fn downs_off(&self) {
        *lock(&self.downs_off) = true;
    }

    /// Each time an up or a down was entered, in order: its processor's name, `up` or `down`,
    /// and the step's id it was handed.
    pub(crate) fn ran(&self) -> Vec<(&'static str, &'static str, Uuid)> {
        lock(&self.ran).clone()
    }

    /// Each up and down entered, in order: its processor's name, and `up` or `down`.
    pub(crate) fn parts(&self) -> Vec<(&'static str, &'static str)> {
        self.ran()
            .into_iter()
            .map(|(n, what, _)| (n, what))
            .collect()
    }

    /// What the knowledge holds: each payload an up sent and no down took back, with the name of
    /// the processor that sent it.
    pub(crate) fn held(&self) -> Vec<(&'static str, Value)> {
        lock(&self.ontology.held).clone()
    }

    /// Each send to the knowledge and each take back, in order: `send` or `take back`, the
    /// processor's name, and the payload.
    pub(crate) fn knowledge_log(&self) -> Vec<(&'static str, &'static str, Value)> {
        lock(&self.ontology.log).clone()
    }

    /// Each time an up was entered: its processor's name and the step's id it was handed.
    pub(crate) fn entered(&self) -> Vec<(&'static str, Uuid)> {
        lock(&self.entered).clone()
    }

    /// Each result an up returned, with its processor's name.
    pub(crate) fn outputs(&self) -> Vec<(&'static str, Value)> {
        lock(&self.outputs).clone()
    }
}

/// What a processor holds: its name and the script.
pub(crate) struct Hands {
    name: &'static str,
    script: Arc<Script>,
}

impl Hands {
    /// The up's part every processor shares: notes it was entered with `step`, sends `input` to
    /// the knowledge, then panics or fails when the script says so.
    fn up<I: Serialize>(&self, input: &I, step: Uuid) -> std::result::Result<(), String> {
        lock(&self.script.entered).push((self.name, step));
        lock(&self.script.ran).push((self.name, "up", step));
        let data = serde_json::to_value(input).map_err(|e| e.to_string())?;
        self.script.ontology.send(self.name, data);
        let panics = lock(&self.script.panicking).contains(self.name);
        assert!(!panics, "{} panicked", self.name);
        let mut failing = lock(&self.script.failing);
        if let Some(times) = failing.get_mut(self.name)
            && *times > 0
        {
            *times -= 1;
            return Err(format!("{} failed", self.name));
        }
        Ok(())
    }

    fn output<O: Serialize>(&self, output: O) -> std::result::Result<O, String> {
        let data = serde_json::to_value(&output).map_err(|e| e.to_string())?;
        lock(&self.script.outputs).push((self.name, data));
        Ok(output)
    }

    /// The down every processor shares: notes it was entered with `step`, fails when the script
    /// says so, else takes `input` back from the knowledge, whatever of it is there.
    fn down<I: Serialize>(&self, input: &I, step: Uuid) -> std::result::Result<(), String> {
        lock(&self.script.ran).push((self.name, "down", step));
        let mut failing = lock(&self.script.failing_downs);
        if let Some(times) = failing.get_mut(self.name)
            && *times > 0
        {
            *times -= 1;
            return Err(format!("{}'s down failed", self.name));
        }
        drop(failing);
        if *lock(&self.script.downs_off) {
            return Ok(());
        }
        let data = serde_json::to_value(input).map_err(|e| e.to_string())?;
        self.script.ontology.take_back(self.name, &data);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Text {
    pub(crate) text: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Measured {
    pub(crate) text: String,
    pub(crate) length: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Checked {
    pub(crate) text: String,
    pub(crate) ok: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Accepted {
    pub(crate) accepted: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Rejected {
    pub(crate) rejected: String,
}

pub(crate) struct Read(Hands);
pub(crate) struct Check(Hands);
pub(crate) struct Accept(Hands);
pub(crate) struct Reject(Hands);

impl Processor for Read {
    type Input = Text;
    type Output = Measured;
    fn up(&self, input: Text, step: Uuid) -> std::result::Result<Measured, String> {
        self.0.up(&input, step)?;
        let length = input.text.chars().count();
        self.0.output(Measured {
            text: input.text,
            length,
        })
    }
    fn down(&self, input: Text, step: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input, step)
    }
}

impl Processor for Check {
    type Input = Measured;
    type Output = Checked;
    fn up(&self, input: Measured, step: Uuid) -> std::result::Result<Checked, String> {
        self.0.up(&input, step)?;
        self.0.output(Checked {
            ok: input.length > 3,
            text: input.text,
        })
    }
    fn down(&self, input: Measured, step: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input, step)
    }
}

impl Processor for Accept {
    type Input = Text;
    type Output = Accepted;
    fn up(&self, input: Text, step: Uuid) -> std::result::Result<Accepted, String> {
        self.0.up(&input, step)?;
        self.0.output(Accepted {
            accepted: input.text,
        })
    }
    fn down(&self, input: Text, step: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input, step)
    }
}

impl Processor for Reject {
    type Input = Text;
    type Output = Rejected;
    fn up(&self, input: Text, step: Uuid) -> std::result::Result<Rejected, String> {
        self.0.up(&input, step)?;
        self.0.output(Rejected {
            rejected: input.text,
        })
    }
    fn down(&self, input: Text, step: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input, step)
    }
}

/// Every processor the app has, registered.
pub(crate) fn registry(script: &Arc<Script>) -> Result<Registry<Ty>> {
    let hands = |name| Hands {
        name,
        script: Arc::clone(script),
    };
    let mut registry = Registry::default();
    registry.register("read", Ty(READ), Read(hands("read")))?;
    registry.register("check", Ty(CHECK), Check(hands("check")))?;
    registry.register("accept", Ty(ACCEPT), Accept(hands("accept")))?;
    registry.register("reject", Ty(REJECT), Reject(hands("reject")))?;
    Ok(registry)
}

/// A read that is not one of the app's, for registering by hand.
pub(crate) fn read_processor(name: &'static str) -> Read {
    Read(Hands {
        name,
        script: Arc::default(),
    })
}

/// This test binary's folder.
pub(crate) fn home() -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("rannoch-flow")
        .join(env!("CARGO_CRATE_NAME"))
}

/// The folder the settings name for flows.
pub(crate) fn flows_dir() -> PathBuf {
    home().join("flows")
}

/// Writes this binary's settings file, `[flow] dir` and then `extra`, and loads it, once a
/// process: the settings are loaded once for the life of the process.
pub(crate) fn settings(extra: &str) -> Result<PathBuf> {
    static LOADED: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    let loaded = LOADED.get_or_init(|| {
        let home = home();
        drop(fs::remove_dir_all(&home));
        fs::create_dir_all(flows_dir()).map_err(|e| e.to_string())?;
        let path = home.join("app.toml");
        let text = format!("[flow]\ndir = '{}'\n\n{extra}", flows_dir().display());
        fs::write(&path, text).map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())?;
        Ok(path)
    });
    Ok(loaded.clone()?)
}

/// One test at a time in a binary: they share the flows folder.
pub(crate) async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// Empties the flows folder.
pub(crate) fn clear_flows() -> Result<()> {
    for entry in fs::read_dir(flows_dir())? {
        fs::remove_file(entry?.path())?;
    }
    Ok(())
}

/// Writes a flow file into the flows folder, whole: written beside it, then moved in.
pub(crate) fn write_flow(file: &str, json: &str) -> Result<()> {
    let written = home().join(format!("{file}.writing"));
    fs::write(&written, json)?;
    fs::rename(&written, flows_dir().join(file))?;
    Ok(())
}

/// Loads the settings and puts exactly `flows` in the flows folder.
pub(crate) fn flows(flows: &[(&str, &str)]) -> Result<()> {
    settings("")?;
    clear_flows()?;
    for (file, json) in flows {
        write_flow(file, json)?;
    }
    Ok(())
}

/// A path for a new store.
pub(crate) fn db(name: &str) -> Result<PathBuf> {
    let dir = home().join("db").join(format!("{name}-{}", new_id()));
    fs::create_dir_all(&dir)?;
    Ok(dir.join("store.db"))
}

/// The queue's settings for the tests: 3 attempts, the first wait 100 ms.
pub(crate) fn queue() -> rannoch_queue::Settings {
    rannoch_queue::Settings {
        attempts: 3,
        ..rannoch_queue::Settings::new(Duration::from_millis(100))
    }
}

/// A connection to the migrated store at `db`.
pub(crate) fn ready(db: &Path) -> Result<Connection> {
    match rannoch_store::open(db, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// The app: rannoch over its store, and the queue running its wired processors.
pub(crate) struct App {
    rannoch: Rannoch<Ty, Value>,
    queue: Queue,
}

impl App {
    /// Starts the app over the store at `db`, as an app does: reads its flow files and wires
    /// `registry` by them, opens rannoch with `append` made from the events crate's, and starts
    /// the queue. The settings are loaded.
    pub(crate) fn start_with(
        db: &Path,
        registry: Registry<Ty>,
        append: impl FnOnce(Events) -> Arc<dyn Append<Ty, Value>>,
    ) -> Result<Self> {
        Self::start_queue(db, registry, append, queue())
    }

    /// As `start_with`, the queue's settings `settings`.
    pub(crate) fn start_queue(
        db: &Path,
        registry: Registry<Ty>,
        append: impl FnOnce(Events) -> Arc<dyn Append<Ty, Value>>,
        settings: rannoch_queue::Settings,
    ) -> Result<Self> {
        let wired = Arc::new(Wired::<Ty, Value>::read(registry)?);
        let store = Arc::new(Store::new(db.to_owned(), rannoch_core::migrator()));
        if store.pending()? {
            store.apply()?;
        }
        let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
        let events = Events::new(ready(db)?, signal);
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(append(events)),
            ..Config::default()
        })?;
        let queue = Queue::start(ready(db)?, wake, rannoch.sender(), wired, settings);
        Ok(Self { rannoch, queue })
    }

    /// As `start_with`, the events crate's append as it is.
    pub(crate) fn start(db: &Path, registry: Registry<Ty>) -> Result<Self> {
        Self::start_with(db, registry, |events| Arc::new(events))
    }

    /// The app sends an event of `ty` with `data`, with no source.
    pub(crate) fn send(&self, ty: u16, data: Value) -> Result<()> {
        self.rannoch.sender().send(Event {
            id: Uuid::nil(),
            source: None,
            ty: Ty(ty),
            data,
            run_at: None,
            status: Status::Added,
        })?;
        Ok(())
    }

    /// Shuts rannoch down and joins the queue: every event sent is then on disk.
    pub(crate) async fn stop(self) -> Result<()> {
        let Self { rannoch, queue } = self;
        tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        })
        .await??;
        Ok(())
    }
}

/// A test's world: its store and its script.
pub(crate) struct World {
    pub(crate) db: PathBuf,
    pub(crate) script: Arc<Script>,
}

impl World {
    /// Loads the settings, puts `flows` in the flows folder, and makes a new store.
    pub(crate) fn new(name: &str, files: &[(&str, &str)]) -> Result<Self> {
        flows(files)?;
        Ok(Self {
            db: db(name)?,
            script: Arc::default(),
        })
    }

    /// Starts the app over the world's store with every processor registered.
    pub(crate) fn start(&self) -> Result<App> {
        App::start(&self.db, registry(&self.script)?)
    }

    /// As `start`, the queue's settings `settings`.
    pub(crate) fn start_queue(&self, settings: rannoch_queue::Settings) -> Result<App> {
        let registry = registry(&self.script)?;
        App::start_queue(&self.db, registry, |events| Arc::new(events), settings)
    }

    /// Makes the world's store, as an app's start does, with nothing in it.
    pub(crate) fn migrate(&self) -> Result<()> {
        let store = Store::new(self.db.clone(), rannoch_core::migrator());
        if store.pending()? {
            store.apply()?;
        }
        Ok(())
    }
}

/// Writes a row to `_events` at `db` by hand, as a process that has since stopped wrote it, with
/// a new id; the id.
pub(crate) fn put(
    db: &Path,
    source: Option<Uuid>,
    ty: u16,
    data: &Value,
    status: i64,
) -> Result<Uuid> {
    let id = new_id();
    let row = _events::factory()
        .id(id.to_string())
        .ty(i64::from(ty))
        .data(data.to_string())
        .status(status);
    match source {
        Some(source) => row.source(source.to_string()),
        None => row,
    }
    .insert(&ready(db)?)?;
    Ok(id)
}

/// A second of the frozen clock: rows written by hand before it are stamped below any id rannoch
/// stamps after it, which a single frozen millisecond would not promise.
pub(crate) async fn a_second_later() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// A row of `_events`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Record {
    pub(crate) id: Uuid,
    pub(crate) source: Option<Uuid>,
    pub(crate) ty: u16,
    pub(crate) data: Value,
    pub(crate) status: i64,
}

/// Every row of `_events`, in id order.
pub(crate) fn rows(db: &Path) -> Result<Vec<Record>> {
    let conn = ready(db)?;
    let sql = "SELECT id, source, ty, data, status FROM _events ORDER BY id";
    let mut select = conn.prepare(sql)?;
    let raw = select.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Option<String>>(1)?,
            r.get::<_, u16>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, i64>(4)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in raw {
        let (id, source, ty, data, status) = row?;
        out.push(Record {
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
pub(crate) fn is_down(r: &Record) -> bool {
    r.status == 0
        && r.data
            .as_object()
            .is_some_and(|o| o.len() == 1 && o.contains_key("down"))
}

/// The events: rows at status 0.
pub(crate) fn events(rows: &[Record]) -> Vec<&Record> {
    rows.iter().filter(|r| r.status == 0).collect()
}

/// The (status, data) of each status about `id`, in id order.
pub(crate) fn statuses(rows: &[Record], id: Uuid) -> Vec<(i64, Value)> {
    rows.iter()
        .filter(|r| r.source == Some(id) && r.status != 0)
        .map(|r| (r.status, r.data.clone()))
        .collect()
}

/// The events at status 0 whose source is `id`.
pub(crate) fn sent_from(rows: &[Record], id: Uuid) -> Vec<&Record> {
    rows.iter()
        .filter(|r| r.source == Some(id) && r.status == 0)
        .collect()
}

/// The events at status 0 that no status names yet.
pub(crate) fn pending(rows: &[Record]) -> Vec<&Record> {
    events(rows)
        .into_iter()
        .filter(|e| !rows.iter().any(|r| r.source == Some(e.id) && r.status != 0))
        .collect()
}

/// Polls `_events` every 50 ms of the frozen clock until `done` holds with nothing pending, three
/// polls running; the rows then.
pub(crate) async fn settle(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
    let mut quiet = 0;
    for _ in 0..4000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rows = rows(db)?;
        if done(&rows) && pending(&rows).is_empty() {
            quiet += 1;
            if quiet == 3 {
                return Ok(rows);
            }
        } else {
            quiet = 0;
        }
    }
    Err("the run did not settle within 200 s of the frozen clock".into())
}

/// Whether some event of `ty` has a status of `status`.
pub(crate) fn has(rows: &[Record], ty: u16, status: i64) -> bool {
    events(rows)
        .iter()
        .filter(|e| e.ty == ty)
        .any(|e| statuses(rows, e.id).iter().any(|(s, _)| *s == status))
}

/// Prints the rows, one a line, for the record.
pub(crate) fn show(rows: &[Record]) {
    for r in rows {
        let source = r.source.map(|s| s.to_string()[24..].to_owned());
        println!(
            "  {} src={:?} ty={} st={} data={}",
            &r.id.to_string()[24..],
            source,
            r.ty,
            r.status,
            r.data
        );
    }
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
pub(crate) fn keep_errors() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if log::set_logger(&LINES).is_ok() {
            log::set_max_level(log::LevelFilter::Error);
        }
    });
}

/// The lines logged at `error` so far that name `id`.
pub(crate) fn errors_about(id: Uuid) -> Vec<String> {
    let id = id.to_string();
    lock(&LINES.0)
        .iter()
        .filter(|line| line.contains(&id))
        .cloned()
        .collect()
}
