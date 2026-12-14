//! What every test binary of the toy shares: the app's processors and its stand-in ontology, the
//! settings file (loaded once a process), flow files on disk, and reads of `_events`.
#![allow(dead_code, unreachable_pub)]

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::clock::new_id;
use rannoch_core::{Event, Status};
use rannoch_store::Opened;
use rannoch_toy_proofs::{App, Options, Processor, Record, Registry, Ty};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub const READ: u16 = 10;
pub const CHECK: u16 = 11;
pub const ACCEPT: u16 = 12;
pub const REJECT: u16 = 13;
pub const NEAR: u16 = 30;

/// Read, then check, then accept.
pub const PIPE: &str = r#"{
  "name": "pipe",
  "steps": [
    { "do": "read", "next": "check" },
    { "do": "check", "next": "accept" },
    { "do": "accept" }
  ]
}"#;

/// Read, then check, then accept when ok is true, else reject.
pub const BRANCH: &str = r#"{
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
pub const ONE: &str = r#"{ "name": "one", "steps": [ { "do": "read" } ] }"#;

// ---- the app's ontology, a stand-in the test owns ----

/// Keeps what it is sent, and gives it up when asked to take it back.
#[derive(Debug, Default)]
pub struct Ontology {
    held: Mutex<Vec<(String, Value)>>,
    log: Mutex<Vec<(&'static str, String, Value)>>,
}

impl Ontology {
    pub fn send(&self, from: &str, data: Value) {
        lock(&self.held).push((from.to_owned(), data.clone()));
        lock(&self.log).push(("send", from.to_owned(), data));
    }

    /// Takes back whatever of `data` from `from` it holds, which may be nothing.
    pub fn take_back(&self, from: &str, data: &Value) {
        lock(&self.held).retain(|(f, d)| !(f == from && d == data));
        lock(&self.log).push(("take back", from.to_owned(), data.clone()));
    }

    pub fn held(&self) -> Vec<(String, Value)> {
        lock(&self.held).clone()
    }

    pub fn log(&self) -> Vec<(&'static str, String, Value)> {
        lock(&self.log).clone()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---- what the test makes the processors do, and what they did ----

#[derive(Debug, Default)]
pub struct Script {
    failing_ups: Mutex<HashMap<&'static str, u32>>,
    failing_downs: Mutex<HashSet<&'static str>>,
    entered: Mutex<Vec<(&'static str, &'static str)>>,
    outputs: Mutex<Vec<(&'static str, Value)>>,
}

impl Script {
    /// `name`'s next `times` ups fail.
    pub fn fail_ups(&self, name: &'static str, times: u32) {
        lock(&self.failing_ups).insert(name, times);
    }

    /// `name`'s downs fail.
    pub fn fail_downs(&self, name: &'static str) {
        lock(&self.failing_downs).insert(name);
    }

    /// Each time a processor's code was entered: its name and `up` or `down`.
    pub fn entered(&self) -> Vec<(&'static str, &'static str)> {
        lock(&self.entered).clone()
    }

    /// Each result an up returned, with its processor's name.
    pub fn outputs(&self) -> Vec<(&'static str, Value)> {
        lock(&self.outputs).clone()
    }
}

/// What a processor holds: its name, the ontology and the script.
pub struct Hands {
    name: &'static str,
    ontology: Arc<Ontology>,
    script: Arc<Script>,
}

impl Hands {
    /// The up's part every processor shares: sends its input to the ontology, then fails when
    /// the script says so.
    fn up<I: Serialize>(&self, input: &I) -> std::result::Result<(), String> {
        lock(&self.script.entered).push((self.name, "up"));
        let data = serde_json::to_value(input).map_err(|e| e.to_string())?;
        self.ontology.send(self.name, data);
        let mut failing = lock(&self.script.failing_ups);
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

    /// The down every processor shares: asks the ontology to take its input back.
    fn down<I: Serialize>(&self, input: &I) -> std::result::Result<(), String> {
        lock(&self.script.entered).push((self.name, "down"));
        if lock(&self.script.failing_downs).contains(self.name) {
            return Err(format!("{}'s down failed", self.name));
        }
        let data = serde_json::to_value(input).map_err(|e| e.to_string())?;
        self.ontology.take_back(self.name, &data);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Text {
    pub text: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Measured {
    pub text: String,
    pub length: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Checked {
    pub text: String,
    pub ok: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Accepted {
    pub accepted: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Rejected {
    pub rejected: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Near {
    pub near: Vec<String>,
}

pub struct Read(Hands);
pub struct Check(Hands);
pub struct Accept(Hands);
pub struct Reject(Hands);
/// A query.
pub struct Nearby(Hands);

impl Processor for Read {
    type Input = Text;
    type Output = Measured;
    fn up(&self, input: Text, _first: Uuid) -> std::result::Result<Measured, String> {
        self.0.up(&input)?;
        let length = input.text.chars().count();
        self.0.output(Measured {
            text: input.text,
            length,
        })
    }
    fn down(&self, input: Text, _first: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input)
    }
}

impl Processor for Check {
    type Input = Measured;
    type Output = Checked;
    fn up(&self, input: Measured, _first: Uuid) -> std::result::Result<Checked, String> {
        self.0.up(&input)?;
        self.0.output(Checked {
            ok: input.length > 3,
            text: input.text,
        })
    }
    fn down(&self, input: Measured, _first: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input)
    }
}

impl Processor for Accept {
    type Input = Text;
    type Output = Accepted;
    fn up(&self, input: Text, _first: Uuid) -> std::result::Result<Accepted, String> {
        self.0.up(&input)?;
        self.0.output(Accepted {
            accepted: input.text,
        })
    }
    fn down(&self, input: Text, _first: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input)
    }
}

impl Processor for Reject {
    type Input = Text;
    type Output = Rejected;
    fn up(&self, input: Text, _first: Uuid) -> std::result::Result<Rejected, String> {
        self.0.up(&input)?;
        self.0.output(Rejected {
            rejected: input.text,
        })
    }
    fn down(&self, input: Text, _first: Uuid) -> std::result::Result<(), String> {
        self.0.down(&input)
    }
}

impl Processor for Nearby {
    type Input = Text;
    type Output = Near;
    fn query(&self) -> bool {
        true
    }
    fn up(&self, input: Text, _first: Uuid) -> std::result::Result<Near, String> {
        lock(&self.0.script.entered).push((self.0.name, "up"));
        self.0.output(Near {
            near: vec![format!("{}s", input.text)],
        })
    }
    fn down(&self, _input: Text, _first: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Every processor the app has, registered.
pub fn registry(ontology: &Arc<Ontology>, script: &Arc<Script>) -> Result<Registry> {
    let hands = |name| Hands {
        name,
        ontology: Arc::clone(ontology),
        script: Arc::clone(script),
    };
    let mut registry = Registry::default();
    let refused = |e| format!("{e:?}");
    registry
        .register("read", READ, Read(hands("read")))
        .map_err(refused)?;
    registry
        .register("check", CHECK, Check(hands("check")))
        .map_err(refused)?;
    registry
        .register("accept", ACCEPT, Accept(hands("accept")))
        .map_err(refused)?;
    registry
        .register("reject", REJECT, Reject(hands("reject")))
        .map_err(refused)?;
    registry
        .register("near", NEAR, Nearby(hands("near")))
        .map_err(refused)?;
    Ok(registry)
}

/// A processor that is not one of the app's, for registering by hand.
pub fn read_processor(name: &'static str) -> Read {
    Read(Hands {
        name,
        ontology: Arc::default(),
        script: Arc::default(),
    })
}

// ---- settings, flow files and the store ----

/// This test binary's folder.
pub fn home() -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("toy-proofs")
        .join(env!("CARGO_CRATE_NAME"))
}

/// The folder the settings name for flows.
pub fn flows_dir() -> PathBuf {
    home().join("flows")
}

/// Writes this binary's settings file, `[flow] dir` and then `extra`, and loads it, once a
/// process: the settings are loaded once for the life of the process.
pub fn settings(extra: &str) -> Result<PathBuf> {
    static LOADED: OnceLock<std::result::Result<PathBuf, String>> = OnceLock::new();
    let loaded = LOADED.get_or_init(|| {
        let home = home();
        let _ = fs::remove_dir_all(&home);
        fs::create_dir_all(flows_dir()).map_err(|e| e.to_string())?;
        let path = home.join("rannoch.config.toml");
        let text = format!("[flow]\ndir = '{}'\n\n{extra}", flows_dir().display());
        fs::write(&path, text).map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())?;
        Ok(path)
    });
    Ok(loaded.clone()?)
}

/// One test at a time in a binary: they share the flows folder.
pub async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// Empties the flows folder.
pub fn clear_flows() -> Result<()> {
    for entry in fs::read_dir(flows_dir())? {
        fs::remove_file(entry?.path())?;
    }
    Ok(())
}

/// Writes a flow file into the flows folder, whole: written beside it, then moved in.
pub fn write_flow(file: &str, json: &str) -> Result<()> {
    let written = home().join(format!("{file}.writing"));
    fs::write(&written, json)?;
    fs::rename(&written, flows_dir().join(file))?;
    Ok(())
}

/// A path for a new store.
pub fn db(name: &str) -> Result<PathBuf> {
    let dir = home().join("db").join(format!("{name}-{}", new_id()));
    fs::create_dir_all(&dir)?;
    Ok(dir.join("store.db"))
}

/// The queue's settings for the tests: 3 attempts, the first wait 100 ms.
pub fn queue() -> rannoch_queue::Settings {
    rannoch_queue::Settings {
        attempts: 3,
        ..rannoch_queue::Settings::new(Duration::from_millis(100))
    }
}

/// A test's world: its store, its ontology and its script.
pub struct World {
    pub db: PathBuf,
    pub ontology: Arc<Ontology>,
    pub script: Arc<Script>,
}

impl World {
    /// Loads the settings, puts `flows` in the flows folder, and makes a new store.
    pub fn new(name: &str, flows: &[(&str, &str)]) -> Result<Self> {
        settings("")?;
        Self::with(name, flows)
    }

    /// As `new`, with the settings already loaded.
    pub fn with(name: &str, flows: &[(&str, &str)]) -> Result<Self> {
        clear_flows()?;
        for (file, json) in flows {
            write_flow(file, json)?;
        }
        Ok(Self {
            db: db(name)?,
            ontology: Arc::default(),
            script: Arc::default(),
        })
    }

    pub fn start(&self) -> Result<App> {
        self.start_with(Options::new(queue()))
    }

    pub fn start_with(&self, options: Options) -> Result<App> {
        let registry = registry(&self.ontology, &self.script)?;
        Ok(App::start(&self.db, registry, options).map_err(|e| format!("{e:?}"))?)
    }
}

/// The app sends an event of `ty` with `data`, with no source.
pub fn send(app: &App, ty: u16, data: Value) -> Result<()> {
    app.sender().send(Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(ty),
        data,
        run_at: None,
        status: Status::Added,
    })?;
    Ok(())
}

// ---- reads of _events ----

/// Every row of `_events`, in id order.
pub fn rows(db: &Path) -> Result<Vec<Record>> {
    let Opened::Ready(conn) = rannoch_store::open(db, &rannoch_core::migrator())? else {
        return Err("the store has pending migrations".into());
    };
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

/// The events: rows at status 0.
pub fn events(rows: &[Record]) -> Vec<&Record> {
    rows.iter().filter(|r| r.status == 0).collect()
}

/// The (status, data) of each status about `id`, in id order.
pub fn statuses(rows: &[Record], id: Uuid) -> Vec<(i64, Value)> {
    rows.iter()
        .filter(|r| r.source == Some(id) && r.status != 0)
        .map(|r| (r.status, r.data.clone()))
        .collect()
}

/// The events at status 0 whose source is `id`.
pub fn sent_from(rows: &[Record], id: Uuid) -> Vec<&Record> {
    rows.iter()
        .filter(|r| r.source == Some(id) && r.status == 0)
        .collect()
}

/// Whether `r` is a down event: its data an object whose one field is `down`.
pub fn is_down(r: &Record) -> bool {
    r.status == 0
        && r.data
            .as_object()
            .is_some_and(|o| o.len() == 1 && o.contains_key("down"))
}

/// The events at status 0 that no status names yet.
pub fn pending(rows: &[Record]) -> Vec<&Record> {
    events(rows)
        .into_iter()
        .filter(|e| !rows.iter().any(|r| r.source == Some(e.id) && r.status != 0))
        .collect()
}

/// Polls `_events` every 50 ms of the frozen clock until `done` holds with nothing pending, three
/// polls running; the rows then.
pub async fn settle(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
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
pub fn has(rows: &[Record], ty: u16, status: i64) -> bool {
    events(rows)
        .iter()
        .filter(|e| e.ty == ty)
        .any(|e| statuses(rows, e.id).iter().any(|(s, _)| *s == status))
}

/// Prints the rows, one a line, for the report.
pub fn show(rows: &[Record]) {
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

// ---- the log ----

/// Every line logged in this process.
pub struct Lines(Mutex<Vec<(log::Level, String)>>);

impl log::Log for Lines {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &log::Record<'_>) {
        lock(&self.0).push((record.level(), record.args().to_string()));
    }
    fn flush(&self) {}
}

static LINES: Lines = Lines(Mutex::new(Vec::new()));

/// Starts keeping every line logged at `error`, once a process.
pub fn keep_errors() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if log::set_logger(&LINES).is_ok() {
            log::set_max_level(log::LevelFilter::Error);
        }
    });
}

/// The lines logged at `error` so far.
pub fn errors_logged() -> Vec<String> {
    lock(&LINES.0)
        .iter()
        .filter(|(level, _)| *level == log::Level::Error)
        .map(|(_, line)| line.clone())
        .collect()
}
