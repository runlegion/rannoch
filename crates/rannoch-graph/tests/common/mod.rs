//! What the FR-RANNOCH-154 binaries share, the toy's (rannoch branch `toys/proofs` at f21278f,
//! `tests/fr127/mod.rs`) on the built base: an app over a real store, its processors registered
//! with rannoch-processor and wired by rannoch-flow's `Wired` on the real queue. The processors
//! write the app's ontology through its own SQL during their up and their down and report what
//! they wrote with `rannoch_processor::wrote`, or do not.
//!
//! The ontology is one table, `links`: weighted rows keyed by the id of their step's first
//! attempt, every row kept and none changed. "A row written and not reported" is a row `hush`'s
//! up writes through the queue and does not report, or one of the test's own rows, written before
//! any hood. "The app walks" is `Hoods::walk_from` on its registry's hoods; a walk made with no
//! hood warm is the same walk on a new `Hoods`.
#![allow(dead_code, reason = "each test binary uses its own part")]

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::clock::{new_id, now};
use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_graph::Hoods;
use rannoch_processor::{Processor, Registry};
use rannoch_queue::Queue;
use rannoch_store::{Opened, Store};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// A processor whose up writes its links and reports none of them.
pub(crate) const HUSH: u16 = 61;
/// The `ty`s the tests give their processors, all on the default lane.
pub(crate) const KEEP: u16 = 60;
pub(crate) const P1: u16 = 62;
pub(crate) const P2: u16 = 63;
pub(crate) const FLOP: u16 = 64;
pub(crate) const STUB: u16 = 65;
pub(crate) const BOOM: u16 = 66;

/// The cap of a walk: more than any hood here holds, unless a test says otherwise.
pub(crate) const CAP: u64 = 1_000;

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The app's `ty`: any number.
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
        Ok(Ty(n))
    }
}

// ---- the ontology ----

const ONTOLOGY: &str = "
    CREATE TABLE links (id INTEGER PRIMARY KEY, from_id TEXT NOT NULL, to_id TEXT NOT NULL,
        weight INTEGER NOT NULL, step TEXT, valid INTEGER NOT NULL);
    CREATE INDEX links_link ON links (from_id, to_id);
    CREATE INDEX links_step ON links (step, from_id, to_id);
    CREATE TRIGGER links_kept BEFORE DELETE ON links BEGIN SELECT RAISE(ABORT, 'erased'); END;
    CREATE TRIGGER links_unchanged BEFORE UPDATE ON links
        BEGIN SELECT RAISE(ABORT, 'changed'); END;";

/// `links` in the app's store, through one connection of its own.
pub(crate) struct Ontology {
    db: PathBuf,
    conn: Mutex<Option<Connection>>,
}

impl Ontology {
    fn new(db: PathBuf) -> Self {
        Self {
            db,
            conn: Mutex::new(None),
        }
    }

    /// Makes `links` in the app's store, which the app's start has migrated.
    fn open(&self) -> Result<()> {
        let conn = ready(&self.db)?;
        conn.execute_batch(ONTOLOGY)?;
        *lock(&self.conn) = Some(conn);
        Ok(())
    }

    fn with<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> std::result::Result<T, String> {
        let held = lock(&self.conn);
        let conn = held.as_ref().ok_or("the ontology is not open")?;
        f(conn).map_err(|e| e.to_string())
    }

    /// A processor's write: one row from -> to of `weight`, keyed by `step`. Once it is committed,
    /// the ontology reports it to the base when `report`, and says nothing when not.
    fn add(
        &self,
        from: &str,
        to: &str,
        weight: i64,
        step: Uuid,
        report: bool,
    ) -> std::result::Result<(), String> {
        let sql =
            "INSERT INTO links (from_id, to_id, weight, step, valid) VALUES (?1, ?2, ?3, ?4, ?5)";
        let row = params![from, to, weight, step.to_string(), now().timestamp_millis()];
        self.with(|c| c.execute(sql, row).map(|_| ()))?;
        if report {
            rannoch_processor::wrote("links", "from_id", from);
        }
        Ok(())
    }

    /// The test's own rows, each from -> to at 1, keyed by no step and reported to no one, in one
    /// transaction.
    pub(crate) fn put<S: AsRef<str>>(&self, links: &[(S, S)]) -> Result<()> {
        let sql = "INSERT INTO links (from_id, to_id, weight, valid) VALUES (?1, ?2, 1, ?3)";
        let at = now().timestamp_millis();
        self.with(|c| {
            let tx = c.unchecked_transaction()?;
            {
                let mut insert = tx.prepare(sql)?;
                for (from, to) in links {
                    insert.execute(params![from.as_ref(), to.as_ref(), at])?;
                }
            }
            tx.commit()
        })?;
        Ok(())
    }

    /// What the rows of from -> to keyed by `step` sum to.
    fn left(&self, from: &str, to: &str, step: Uuid) -> std::result::Result<i64, String> {
        let sql = "SELECT coalesce(sum(weight), 0) FROM links
            WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
        self.with(|c| c.query_row(sql, params![step.to_string(), from, to], |r| r.get(0)))
    }

    /// Drops `links`, so the store can answer no walk over it.
    pub(crate) fn drop_links(&self) -> Result<()> {
        Ok(self.with(|c| c.execute_batch("DROP TABLE links"))?)
    }
}

// ---- the processors ----

/// One link a step writes: from, to and the weight its up gives it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Link(pub(crate) String, pub(crate) String, pub(crate) i64);

/// A run's payload: the links each step writes, by the step's name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Work {
    #[serde(default)]
    pub(crate) links: BTreeMap<String, Vec<Link>>,
}

/// The payload of one step, `name`, writing `links`.
pub(crate) fn work(name: &str, links: &[(&str, &str, i64)]) -> Work {
    let links = links
        .iter()
        .map(|(f, t, w)| Link((*f).to_owned(), (*t).to_owned(), *w));
    Work {
        links: BTreeMap::from([(name.to_owned(), links.collect())]),
    }
}

/// What a processor does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Its up writes its links and reports them; its down cancels what the rows its step wrote
    /// still sum to, and reports that.
    Works,
    /// As `Works`, but the up fails on its step's first attempt, after writing.
    FailsFirst,
    /// As `Works`, but the up fails on every attempt, after writing.
    FailsAlways,
    /// Its up writes its links and reports none of them.
    Hush,
    /// Its up writes and reports its links, then panics. Its down takes nothing back: a step
    /// whose up panicked is taken back (FR-RANNOCH-147), and a down that cancelled the link would
    /// hide whether the hood had learned it.
    Panics,
    /// Its up writes and reports, then fails; its down cancels and reports, then panics.
    DownPanics,
}

/// A processor that writes its links, as its mode says.
pub(crate) struct Write {
    name: &'static str,
    mode: Mode,
    ontology: Arc<Ontology>,
    failed_once: Mutex<HashSet<Uuid>>,
}

impl Processor for Write {
    type Input = Work;
    type Output = Work;

    fn up(&self, input: Work, first: Uuid) -> std::result::Result<Work, String> {
        for Link(from, to, weight) in input.links.get(self.name).into_iter().flatten() {
            self.ontology
                .add(from, to, *weight, first, self.mode != Mode::Hush)?;
        }
        match self.mode {
            Mode::FailsFirst if lock(&self.failed_once).insert(first) => {
                Err(format!("{}'s first attempt failed", self.name))
            }
            Mode::FailsAlways | Mode::DownPanics => Err(format!("{} failed", self.name)),
            Mode::Panics => panic!("{} panicked", self.name),
            _ => Ok(input),
        }
    }

    fn down(&self, input: Work, first: Uuid) -> std::result::Result<(), String> {
        if self.mode == Mode::Panics {
            return Ok(());
        }
        for Link(from, to, _) in input.links.get(self.name).into_iter().flatten() {
            let left = self.ontology.left(from, to, first)?;
            if left != 0 {
                self.ontology
                    .add(from, to, -left, first, self.mode != Mode::Hush)?;
            }
        }
        assert!(
            self.mode != Mode::DownPanics,
            "{}'s down panicked",
            self.name
        );
        Ok(())
    }
}

// ---- the app's append, with a reader in it ----

/// What the probe read: the `ty` and status of the batch it read at, and its walk from a.
pub(crate) type Seen = Arc<Mutex<Vec<(u16, i64, std::result::Result<Value, String>)>>>;

/// The app's append, the events crate's, with a reader in it: once a batch holding a status it
/// watches has committed, and before the append returns, the walk from a, 3 hops, through the
/// app's hoods. No reader that sees that status on disk can read before the probe does.
struct Probe {
    events: Events,
    hoods: Hoods,
    watch: Vec<(u16, i64)>,
    seen: Seen,
}

impl std::fmt::Debug for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Probe")
            .field("watch", &self.watch)
            .finish_non_exhaustive()
    }
}

fn code(status: Status) -> i64 {
    match status {
        Status::Processed => 2,
        Status::Binned => -1,
        Status::InProgress => 1,
        Status::Added => 0,
    }
}

impl Append<Ty, Value> for Probe {
    fn append(
        &self,
        batch: &[Event<Ty, Value>],
    ) -> std::result::Result<Vec<Event<Ty, Value>>, rannoch_core::Error> {
        let replies = Append::<Ty, Value>::append(&self.events, batch)?;
        for (ty, status) in &self.watch {
            let hit = |e: &Event<Ty, Value>| e.ty.0 == *ty && code(e.status) == *status;
            if batch.iter().any(hit) {
                // The status is on disk: the events crate committed it before returning.
                let walked = self.hoods.walk_from(&options(3, CAP), "a");
                lock(&self.seen).push((*ty, *status, walked));
            }
        }
        Ok(replies)
    }
}

// ---- the settings, the folders and the store ----

/// This test binary's folder.
fn home() -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("rannoch-graph")
        .join(env!("CARGO_CRATE_NAME"))
}

fn flows_dir() -> PathBuf {
    home().join("flows")
}

/// Writes this binary's settings file, `[flow] dir` and then `extra`, and loads it, once a
/// process: the settings are loaded once for the life of the process.
fn settings(extra: &str) -> Result<()> {
    static LOADED: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let loaded = LOADED.get_or_init(|| {
        let home = home();
        drop(fs::remove_dir_all(&home));
        fs::create_dir_all(flows_dir()).map_err(|e| e.to_string())?;
        let path = home.join("app.toml");
        let text = format!("[flow]\ndir = '{}'\n\n{extra}", flows_dir().display());
        fs::write(&path, text).map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())
    });
    Ok(loaded.clone()?)
}

/// Puts exactly `flows` in the flows folder.
fn flows(flows: &[(&str, &str)]) -> Result<()> {
    for entry in fs::read_dir(flows_dir())? {
        fs::remove_file(entry?.path())?;
    }
    for (file, json) in flows {
        fs::write(flows_dir().join(file), json)?;
    }
    Ok(())
}

/// One test at a time in a binary: they share the flows folder and the one store.
pub(crate) async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// A connection to the migrated store at `db`.
pub(crate) fn ready(db: &Path) -> Result<Connection> {
    match rannoch_store::open(db, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// The queue for most tests: 3 attempts, the first wait 100 ms.
pub(crate) fn queue() -> rannoch_queue::Settings {
    rannoch_queue::Settings {
        attempts: 3,
        ..rannoch_queue::Settings::new(Duration::from_millis(100))
    }
}

/// The queue for a test that reads between attempts: 3 attempts, the first wait 2 s.
pub(crate) fn slow() -> rannoch_queue::Settings {
    rannoch_queue::Settings {
        attempts: 3,
        ..rannoch_queue::Settings::new(Duration::from_secs(2))
    }
}

/// Points the one store, the one rannoch-graph's reads open, at `path` until another store is
/// made; the store, whose checkpointer opens `path` a second after it is made unless dropped.
pub(crate) fn redirect(path: &Path) -> Store {
    Store::new(path.to_owned(), rannoch_core::migrator())
}

// ---- the app ----

/// The processors a test gives the app, beside `hush`: name, `ty` and mode.
pub(crate) type Steps<'a> = &'a [(&'static str, u16, Mode)];

/// A test's app over its store, `links` made in it, the hoods its registry holds, which every
/// walk of the app reads, when each of its walks was made, and what the probe saw.
pub(crate) struct Run {
    pub(crate) db: PathBuf,
    pub(crate) ontology: Arc<Ontology>,
    pub(crate) hoods: Hoods,
    rannoch: Rannoch<Ty, Value>,
    queue: Queue,
    walks: Mutex<Vec<(String, i64)>>,
    seen: Seen,
}

/// Loads this binary's settings, `extra`, puts `flows` in the flows folder, registers `hush` and
/// `steps`, starts the app on a new store `name` under `queue` with the probe watching `watch`,
/// and makes `links` in the store.
pub(crate) fn start(
    extra: &str,
    name: &str,
    flows_given: &[(&str, &str)],
    steps: Steps<'_>,
    queue: rannoch_queue::Settings,
    watch: &[(u16, i64)],
) -> Result<Run> {
    settings(extra)?;
    flows(flows_given)?;
    let dir = home().join("db").join(format!("{name}-{}", new_id()));
    fs::create_dir_all(&dir)?;
    let db = dir.join("store.db");
    let ontology = Arc::new(Ontology::new(db.clone()));
    // Made once the settings are loaded: its hoods read the decay time from them.
    let mut registry = Registry::<Ty>::default();
    let hoods = registry.hoods().clone();
    let all = [("hush", HUSH, Mode::Hush)]
        .into_iter()
        .chain(steps.iter().copied());
    for (name, ty, mode) in all {
        let write = Write {
            name,
            mode,
            ontology: Arc::clone(&ontology),
            failed_once: Mutex::default(),
        };
        registry.register(name, Ty(ty), write)?;
    }
    let wired = Arc::new(Wired::<Ty, Value>::read(registry)?);
    let store = Arc::new(Store::new(db.clone(), rannoch_core::migrator()));
    if store.pending()? {
        store.apply()?;
    }
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let seen = Seen::default();
    let probe = Probe {
        events: Events::new(ready(&db)?, signal),
        hoods: hoods.clone(),
        watch: watch.to_vec(),
        seen: Arc::clone(&seen),
    };
    let rannoch = Rannoch::open(Config {
        store: Some(store),
        append: Some(Arc::new(probe)),
        ..Config::default()
    })?;
    let queue = Queue::start(ready(&db)?, wake, rannoch.sender(), wired, queue);
    ontology.open()?;
    Ok(Run {
        db,
        ontology,
        hoods,
        rannoch,
        queue,
        walks: Mutex::default(),
        seen,
    })
}

impl Run {
    /// The app walks `node` to `hops`, through its hoods.
    pub(crate) fn walk(&self, node: &str, hops: i64) -> Result<Value> {
        self.walk_capped(node, hops, CAP)
    }

    /// As `walk`, to `cap`.
    pub(crate) fn walk_capped(&self, node: &str, hops: i64, cap: u64) -> Result<Value> {
        lock(&self.walks).push((node.to_owned(), micros()));
        Ok(self.hoods.walk_from(&options(hops, cap), node)?)
    }

    /// The app's walk of `node` to 3 hops, and the walk made with no hood warm, at one moment.
    pub(crate) fn both(&self, node: &str) -> Result<(Value, Value)> {
        Ok((self.walk(node, 3)?, cold(node, 3)?))
    }

    /// When each of the app's walks of `node` was made, in rannoch's microseconds.
    pub(crate) fn walks_of(&self, node: &str) -> Vec<i64> {
        let walks = lock(&self.walks);
        let of = walks.iter().filter(|(n, _)| n == node);
        of.map(|(_, at)| *at).collect()
    }

    /// The longest the app went without walking `node`, from its first walk of it, in ms.
    pub(crate) fn longest_unwalked(&self, node: &str) -> i64 {
        let at = self.walks_of(node);
        at.windows(2).map(|w| w[1] - w[0]).max().unwrap_or(0) / 1_000
    }

    /// The app sends an event of `ty` with `work`, with no source.
    pub(crate) fn send(&self, ty: u16, work: &Work) -> Result<()> {
        self.rannoch.sender().send(Event {
            id: Uuid::nil(),
            source: None,
            ty: Ty(ty),
            data: serde_json::to_value(work)?,
            run_at: None,
            status: Status::Added,
        })?;
        Ok(())
    }

    /// The ontology writes `links` through `hush`'s up, through the queue, and reports none of
    /// them; once its 2 is on disk and the queue is idle.
    pub(crate) async fn quietly(&self, links: &[(&str, &str)]) -> Result<()> {
        let before = count(&rows(&self.db)?, HUSH, 2);
        let links: Vec<(&str, &str, i64)> = links.iter().map(|(f, t)| (*f, *t, 1)).collect();
        self.send(HUSH, &work("hush", &links))?;
        settle(&self.db, |rows| count(rows, HUSH, 2) > before).await?;
        Ok(())
    }

    /// What the probe saw at `ty`'s `status`, in order.
    pub(crate) fn seen_at(&self, ty: u16, status: i64) -> Vec<std::result::Result<Value, String>> {
        let seen = lock(&self.seen);
        let at = seen.iter().filter(|(t, s, _)| *t == ty && *s == status);
        at.map(|(.., walked)| walked.clone()).collect()
    }

    /// Shuts rannoch down and joins the queue: every event sent is then on disk.
    pub(crate) async fn stop(self) -> Result<()> {
        let Self { rannoch, queue, .. } = self;
        tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        })
        .await??;
        Ok(())
    }
}

// ---- the walks ----

/// A walk over `links` to `hops` and `cap`: the options `Hoods::walk_from` takes.
pub(crate) fn options(hops: i64, cap: u64) -> Value {
    let via = json!({ "links": { "from": "from_id", "to": "to_id", "weight": "weight",
        "time": "valid" } });
    json!({ "via": via, "hops": hops, "cap": cap })
}

/// The walk of `node` to `hops` with no hood warm: on hoods of their own, so what the store gives
/// now.
pub(crate) fn cold(node: &str, hops: i64) -> Result<Value> {
    Ok(Hoods::default().walk_from(&options(hops, CAP), node)?)
}

/// A walk's nodes: each id with its hops.
pub(crate) type Nodes = Vec<(String, i64)>;

/// The nodes of a walk.
pub(crate) fn nodes(walk: &Value) -> Result<Nodes> {
    let list = walk["nodes"].as_array().ok_or("no nodes")?;
    list.iter()
        .map(|n| {
            let id = n["id"].as_str().ok_or("no id")?.to_owned();
            Ok((id, n["hops"].as_i64().ok_or("no hops")?))
        })
        .collect()
}

/// The nodes `(id, hops)`, as text.
pub(crate) fn ns(list: &[(&str, i64)]) -> Nodes {
    list.iter().map(|(id, h)| ((*id).to_owned(), *h)).collect()
}

/// Whether a walk reaches `node`.
pub(crate) fn reaches(walk: &Value, node: &str) -> bool {
    walk["nodes"]
        .as_array()
        .is_some_and(|list| list.iter().any(|n| n["id"] == node))
}

// ---- the record and the clock ----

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

/// How many status rows of `ty` at `status` `_events` holds.
pub(crate) fn count(rows: &[Record], ty: u16, status: i64) -> usize {
    rows.iter()
        .filter(|r| r.ty == ty && r.status == status)
        .count()
}

/// Whether `r` is a down's event: at status 0, its data an object whose one field is `down`.
pub(crate) fn is_down(r: &Record) -> bool {
    r.status == 0
        && r.data
            .as_object()
            .is_some_and(|o| o.len() == 1 && o.contains_key("down"))
}

/// The statuses about `id`, in id order.
pub(crate) fn statuses(rows: &[Record], id: Uuid) -> Vec<i64> {
    let about = rows
        .iter()
        .filter(|r| r.source == Some(id) && r.status != 0);
    about.map(|r| r.status).collect()
}

/// The events at status 0 that no status names yet.
fn pending(rows: &[Record]) -> usize {
    let events = rows.iter().filter(|r| r.status == 0);
    events
        .filter(|e| !rows.iter().any(|r| r.source == Some(e.id) && r.status != 0))
        .count()
}

/// Polls `_events` every 50 ms of the frozen clock until `done` holds, whatever is pending; the
/// rows then.
pub(crate) async fn until(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
    for _ in 0..4000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rows = rows(db)?;
        if done(&rows) {
            return Ok(rows);
        }
    }
    Err("not within 200 s of the frozen clock".into())
}

/// Polls `_events` every 50 ms of the frozen clock until `done` holds with nothing pending, three
/// polls running; the rows then.
pub(crate) async fn settle(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
    let mut quiet = 0;
    for _ in 0..4000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rows = rows(db)?;
        if done(&rows) && pending(&rows) == 0 {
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

/// Prints the rows, one a line, for the record.
pub(crate) fn show(rows: &[Record]) {
    for r in rows {
        let source = r.source.map(|s| s.to_string()[24..].to_owned());
        let id = &r.id.to_string()[24..];
        println!(
            "  {id} src={source:?} ty={} st={} data={}",
            r.ty, r.status, r.data
        );
    }
}

/// Rannoch's clock, in microseconds.
pub(crate) fn micros() -> i64 {
    now().timestamp_micros()
}

/// Advances the frozen clock to `at`, in rannoch's microseconds.
pub(crate) async fn advance_to(at: i64) -> Result<()> {
    let by = u64::try_from(at - micros()).map_err(|_| "the clock is past it")?;
    tokio::time::advance(Duration::from_micros(by)).await;
    Ok(())
}

// ---- the decay time, in both binaries ----

/// Hoods of d1 and e1, warmed together, a row then written from each and not reported, and left
/// unwalked: a millisecond short of `decay_ms` d1's is walked; at `decay_ms` e1's is walked, then
/// d1's, walked a millisecond before. What the three walks gave, in that order.
pub(crate) async fn released_after(run: &Run, decay_ms: i64) -> Result<[Nodes; 3]> {
    run.ontology.put(&[("d1", "d2"), ("e1", "e2")])?;
    let warmed = micros();
    assert_eq!(nodes(&run.walk("d1", 3)?)?, ns(&[("d2", 1)]));
    assert_eq!(nodes(&run.walk("e1", 3)?)?, ns(&[("e2", 1)]));
    run.quietly(&[("d1", "d9"), ("e1", "e9")]).await?;

    let short = warmed + decay_ms * 1_000 - 1_000;
    advance_to(short).await?;
    let warm = nodes(&run.walk("d1", 3)?)?;
    advance_to(short + 1_000).await?;
    let released = nodes(&run.walk("e1", 3)?)?;
    let still = nodes(&run.walk("d1", 3)?)?;
    println!(
        "decay {decay_ms} ms: at {} ms d1 {warm:?}; at {} ms e1 {released:?}, d1 {still:?}",
        (short - warmed) / 1_000,
        (short + 1_000 - warmed) / 1_000
    );
    // Each walk ran at the moment it was meant to.
    assert_eq!(run.walks_of("d1"), [warmed, short, short + 1_000]);
    assert_eq!(run.walks_of("e1"), [warmed, short + 1_000]);
    Ok([warm, released, still])
}
