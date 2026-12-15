//! What rannoch-flow's test binaries share: the app's processors, the settings file (loaded once
//! a process), flow files on disk, the app over the real store and queue, and reads of `_events`.
#![allow(dead_code, reason = "each test binary uses its own part")]

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::clock::new_id;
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

/// The app's `ty`: any number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Ty(pub(crate) u16);

impl From<Ty> for u16 {
    fn from(ty: Ty) -> u16 {
        ty.0
    }
}

impl From<u16> for Ty {
    fn from(n: u16) -> Ty {
        Ty(n)
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the test makes the processors do, and what they did.
#[derive(Debug, Default)]
pub(crate) struct Script {
    failing: Mutex<HashMap<&'static str, u32>>,
    entered: Mutex<Vec<(&'static str, Uuid)>>,
    outputs: Mutex<Vec<(&'static str, Value)>>,
}

impl Script {
    /// `name`'s next `times` ups fail.
    pub(crate) fn fail_ups(&self, name: &'static str, times: u32) {
        lock(&self.failing).insert(name, times);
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
    /// The up's part every processor shares: notes it was entered with `step`, then fails when
    /// the script says so.
    fn up(&self, step: Uuid) -> std::result::Result<(), String> {
        lock(&self.script.entered).push((self.name, step));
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
        self.0.up(step)?;
        let length = input.text.chars().count();
        self.0.output(Measured {
            text: input.text,
            length,
        })
    }
    fn down(&self, _: Text, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

impl Processor for Check {
    type Input = Measured;
    type Output = Checked;
    fn up(&self, input: Measured, step: Uuid) -> std::result::Result<Checked, String> {
        self.0.up(step)?;
        self.0.output(Checked {
            ok: input.length > 3,
            text: input.text,
        })
    }
    fn down(&self, _: Measured, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

impl Processor for Accept {
    type Input = Text;
    type Output = Accepted;
    fn up(&self, input: Text, step: Uuid) -> std::result::Result<Accepted, String> {
        self.0.up(step)?;
        self.0.output(Accepted {
            accepted: input.text,
        })
    }
    fn down(&self, _: Text, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

impl Processor for Reject {
    type Input = Text;
    type Output = Rejected;
    fn up(&self, input: Text, step: Uuid) -> std::result::Result<Rejected, String> {
        self.0.up(step)?;
        self.0.output(Rejected {
            rejected: input.text,
        })
    }
    fn down(&self, _: Text, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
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
        let queue = Queue::start(ready(db)?, wake, rannoch.sender(), wired, queue());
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
