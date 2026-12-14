//! What the FR-127 binaries share: an app on the toy's base (`App::start_warm`), with the one
//! `Hoods` the base folds into, processors that write the app's ontology through its own SQL
//! during their up and their down and report what they wrote (`rannoch_toy_proofs::wrote`), or
//! do not, a query that walks through the app's hoods, and the reads a warm walk is compared with.
//!
//! The ontology is `warm_through_queue.rs`'s `links`: weighted rows keyed by the id of their
//! step's first attempt, every row kept and none changed; here with indexes, for the soaks and
//! for c8's hood of 20,001 nodes. "The app walks" is a query: the walker is a query processor on
//! the bypass lane `reads`, which each binary's settings give, answered by the base's `Ask`. A
//! walk made with no hood warm is rannoch-graph's `walk` step on a new `Hoods`.
#![allow(dead_code, unreachable_pub)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use rannoch_core::clock::now;
use rannoch_core::{Append, Event, Status};
use rannoch_events::Events;
use rannoch_graph::Hoods;
use rannoch_store::Opened;
use rannoch_toy_proofs::{App, Options, Processor, Record, Registry, Ty};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::common::{self, Result, World};

/// The walk query's `ty`, on the bypass lane `reads`.
pub const WALK: u16 = 90;
/// A processor whose up writes its links and reports none of them.
pub const HUSH: u16 = 61;
/// The `ty`s the criteria's tests give their processors, all on the default lane.
pub const KEEP: u16 = 60;
pub const P1: u16 = 62;
pub const P2: u16 = 63;
pub const FLOP: u16 = 64;
pub const STUB: u16 = 65;
pub const BOOM: u16 = 66;
pub const CUT: u16 = 67;

/// The cap of every walk save c8's: more than any hood here holds.
pub const CAP: u64 = 1_000;

pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---- the ontology ----

const ONTOLOGY: &str = "
    CREATE TABLE links (id INTEGER PRIMARY KEY, from_id TEXT NOT NULL, to_id TEXT NOT NULL,
        weight INTEGER NOT NULL, step TEXT, valid INTEGER NOT NULL);
    CREATE INDEX links_link ON links (from_id, to_id);
    CREATE INDEX links_to ON links (to_id);
    CREATE INDEX links_step ON links (step, from_id, to_id);
    CREATE TRIGGER links_kept BEFORE DELETE ON links BEGIN SELECT RAISE(ABORT, 'erased'); END;
    CREATE TRIGGER links_unchanged BEFORE UPDATE ON links
        BEGIN SELECT RAISE(ABORT, 'changed'); END;";

/// One link a step writes: from, to and the weight its up gives it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Link(pub String, pub String, pub i64);

/// `links` in the app's store, through one connection of its own.
pub struct Ontology {
    db: PathBuf,
    conn: Mutex<Option<Connection>>,
    /// Each node a processor's write reported to the base, in order.
    reported: Mutex<Vec<String>>,
}

impl Ontology {
    fn new(db: PathBuf) -> Self {
        Self {
            db,
            conn: Mutex::new(None),
            reported: Mutex::new(Vec::new()),
        }
    }

    /// Makes `links` in the app's store, which the app's start has migrated.
    fn open(&self) -> Result<()> {
        let Opened::Ready(conn) = rannoch_store::open(&self.db, &rannoch_core::migrator())? else {
            return Err("the store has pending migrations".into());
        };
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

    /// A processor's write: one row from -> to of `weight`, keyed by `step`, valid now. Once it
    /// is committed, the ontology says so to the base when `report`, and says nothing when not.
    pub fn add(
        &self,
        from: &str,
        to: &str,
        weight: i64,
        step: Uuid,
        report: bool,
    ) -> std::result::Result<(), String> {
        let sql =
            "INSERT INTO links (from_id, to_id, weight, step, valid) VALUES (?1, ?2, ?3, ?4, ?5)";
        let at = now().timestamp_millis();
        let row = params![from, to, weight, step.to_string(), at];
        self.with(|c| c.execute(sql, row).map(|_| ()))?;
        if report {
            rannoch_toy_proofs::wrote("links", "from_id", from);
            lock(&self.reported).push(from.to_owned());
        }
        Ok(())
    }

    /// The test's own rows, each from -> to at 1, keyed by no step and said to no one, in one
    /// transaction.
    pub fn put<S: AsRef<str>>(&self, links: &[(S, S)]) -> Result<()> {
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
    pub fn left(&self, from: &str, to: &str, step: Uuid) -> std::result::Result<i64, String> {
        let sql = "SELECT coalesce(sum(weight), 0) FROM links
            WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
        self.with(|c| c.query_row(sql, params![step.to_string(), from, to], |r| r.get(0)))
    }

    /// What the rows between `a` and `b` sum to, both ways: `learned`'s score, by plain SQL.
    pub fn between(&self, a: &str, b: &str) -> Result<f64> {
        let sql = "SELECT total(weight) FROM links
            WHERE (from_id = ?1 AND to_id = ?2) OR (from_id = ?2 AND to_id = ?1)";
        Ok(self.with(|c| c.query_row(sql, params![a, b], |r| r.get(0)))?)
    }

    /// Drops `links`, so the store can answer no walk over it.
    pub fn drop_links(&self) -> Result<()> {
        Ok(self.with(|c| c.execute_batch("DROP TABLE links"))?)
    }

    /// The nodes reported since the last call.
    pub fn reported(&self) -> Vec<String> {
        std::mem::take(&mut *lock(&self.reported))
    }
}

// ---- what the processors and the walker share, and what they marked ----

/// One mark: who made it, what it marks, its place in the order of every mark, the ticker's
/// count then, and rannoch's clock then, in microseconds.
#[derive(Debug, Clone)]
pub struct Mark {
    pub who: String,
    pub what: &'static str,
    pub seq: u64,
    pub tick: u64,
    pub at: i64,
}

pub struct Shared {
    pub ontology: Arc<Ontology>,
    /// Each finished step with a tag: the id of its first attempt and the links it wrote.
    pub done: Mutex<HashMap<u64, (Uuid, Vec<Link>)>>,
    failed_once: Mutex<HashSet<Uuid>>,
    log: Mutex<Vec<Mark>>,
    seq: AtomicU64,
    /// A count a ticker thread raises as fast as it can, when one runs: c8's measure of how
    /// long something took, since the clock is frozen.
    pub ticks: Arc<AtomicU64>,
    /// How many ups and downs run now, the most that ran at once, and how many started while
    /// another ran.
    running: AtomicUsize,
    pub most_at_once: AtomicUsize,
    pub started_beside_another: AtomicUsize,
}

/// An up or a down running, counted until dropped.
struct Running<'a>(&'a Shared);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Shared {
    fn running(&self) -> Running<'_> {
        let before = self.running.fetch_add(1, Ordering::SeqCst);
        self.most_at_once.fetch_max(before + 1, Ordering::SeqCst);
        if before > 0 {
            self.started_beside_another.fetch_add(1, Ordering::SeqCst);
        }
        Running(self)
    }

    fn new(ontology: Arc<Ontology>) -> Self {
        Self {
            ontology,
            done: Mutex::new(HashMap::new()),
            failed_once: Mutex::new(HashSet::new()),
            log: Mutex::new(Vec::new()),
            seq: AtomicU64::new(0),
            ticks: Arc::new(AtomicU64::new(0)),
            running: AtomicUsize::new(0),
            most_at_once: AtomicUsize::new(0),
            started_beside_another: AtomicUsize::new(0),
        }
    }

    pub fn mark(&self, who: &str, what: &'static str) {
        let mut log = lock(&self.log);
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        log.push(Mark {
            who: who.to_owned(),
            what,
            seq,
            tick: self.ticks.load(Ordering::SeqCst),
            at: now().timestamp_micros(),
        });
    }

    pub fn marks(&self) -> Vec<Mark> {
        lock(&self.log).clone()
    }

    pub fn first(&self, who: &str, what: &str) -> Option<Mark> {
        lock(&self.log)
            .iter()
            .find(|m| m.who == who && m.what == what)
            .cloned()
    }
}

/// A run's payload: a tag, and the links each step writes, by the step's name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Work {
    #[serde(default)]
    pub tag: u64,
    #[serde(default)]
    pub links: BTreeMap<String, Vec<Link>>,
}

/// The payload of one step, `name`, writing `links`.
pub fn work(name: &str, links: &[(&str, &str, i64)]) -> Work {
    Work::default().with(name, links)
}

impl Work {
    /// This payload with `name` writing `links` as well.
    pub fn with(mut self, name: &str, links: &[(&str, &str, i64)]) -> Self {
        let links = links
            .iter()
            .map(|(f, t, w)| Link((*f).to_owned(), (*t).to_owned(), *w));
        self.links.insert(name.to_owned(), links.collect());
        self
    }
}

/// What a processor does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Its up writes its links and reports them; its down cancels what the rows its step wrote
    /// still sum to, and reports that.
    Works,
    /// As `Works`, but the up fails on its step's first attempt, after writing.
    FailsFirst,
    /// As `Works`, but the up fails on every attempt, after writing.
    FailsAlways,
    /// Its up writes its links and reports none of them.
    Hush,
    /// Its up takes back the links of the earlier step its tag names, keyed by that step.
    Untake,
    /// Its up writes and reports its links, then panics.
    Panics,
    /// Its up writes and reports, then fails; its down cancels and reports, then fails.
    DownFails,
    /// Its up writes and reports, then fails; its down cancels and reports, then panics.
    DownPanics,
    /// As `Works`, marking `returning` as the last thing its up does.
    Marked,
}

/// A processor that writes `links`, as its mode says.
pub struct Write {
    name: &'static str,
    mode: Mode,
    shared: Arc<Shared>,
}

impl Processor for Write {
    type Input = Work;
    type Output = Work;

    fn up(&self, input: Work, first: Uuid) -> std::result::Result<Work, String> {
        let _running = self.shared.running();
        let ontology = &self.shared.ontology;
        if self.mode == Mode::Untake {
            let target = lock(&self.shared.done).get(&input.tag).cloned();
            let (step, links) = target.ok_or_else(|| format!("no step {}", input.tag))?;
            for Link(from, to, _) in &links {
                let left = ontology.left(from, to, step)?;
                if left != 0 {
                    ontology.add(from, to, -left, step, true)?;
                }
            }
            return Ok(input);
        }
        let mine = input.links.get(self.name).cloned().unwrap_or_default();
        for Link(from, to, weight) in &mine {
            ontology.add(from, to, *weight, first, self.mode != Mode::Hush)?;
        }
        match self.mode {
            Mode::FailsFirst if lock(&self.shared.failed_once).insert(first) => {
                return Err(format!("{}'s first attempt failed", self.name));
            }
            Mode::FailsAlways | Mode::DownFails | Mode::DownPanics => {
                return Err(format!("{} failed", self.name));
            }
            Mode::Panics => panic!("{} panicked", self.name),
            Mode::Marked => self.shared.mark(self.name, "returning"),
            _ => {}
        }
        if input.tag != 0 {
            lock(&self.shared.done).insert(input.tag, (first, mine));
        }
        Ok(input)
    }

    fn down(&self, input: Work, first: Uuid) -> std::result::Result<(), String> {
        let _running = self.shared.running();
        if self.mode == Mode::Untake {
            return Ok(());
        }
        let ontology = &self.shared.ontology;
        for Link(from, to, _) in input.links.get(self.name).into_iter().flatten() {
            let left = ontology.left(from, to, first)?;
            if left != 0 {
                ontology.add(from, to, -left, first, self.mode != Mode::Hush)?;
            }
        }
        if self.mode == Mode::DownFails {
            return Err(format!("{}'s down failed", self.name));
        }
        assert!(
            self.mode != Mode::DownPanics,
            "{}'s down panicked",
            self.name
        );
        Ok(())
    }
}

/// What the app asks the walker.
#[derive(Debug, Deserialize)]
pub struct WalkAsk {
    pub node: String,
    pub hops: i64,
    pub cap: u64,
    #[serde(default)]
    pub mark: Option<String>,
}

/// The app's walk: a query whose up walks through the app's one `Hoods`, marking when its walk
/// starts and when it has returned, under the ask's mark, or its node when it has none.
pub struct Walker {
    hoods: Hoods,
    shared: Arc<Shared>,
}

impl Processor for Walker {
    type Input = WalkAsk;
    type Output = Value;

    fn query(&self) -> bool {
        true
    }

    fn up(&self, ask: WalkAsk, _: Uuid) -> std::result::Result<Value, String> {
        let who = ask.mark.clone().unwrap_or_else(|| ask.node.clone());
        self.shared.mark(&who, "walk");
        let walked = walk_in(&self.hoods, &ask.node, ask.hops, ask.cap).map_err(|e| e.to_string());
        self.shared.mark(&who, "walked");
        walked
    }

    fn down(&self, _: WalkAsk, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

// ---- the app's append, with a reader in it ----

/// What the probe read: the `ty` and status of the batch it read at, and its walk from a.
pub type Seen = Arc<Mutex<Vec<(u16, i64, std::result::Result<Value, String>)>>>;

/// The app's append, the events crate's, with a reader in it: once a batch holding a status it
/// watches has committed, and before the append returns, the walk from a, 3 hops, through the
/// app's hoods. No reader that sees that status on disk can read before the probe does.
struct Probe {
    events: Events,
    hoods: Hoods,
    watch: Vec<(u16, i64)>,
    seen: Seen,
    shared: Arc<Shared>,
}

impl std::fmt::Debug for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Probe")
            .field("watch", &self.watch)
            .finish_non_exhaustive()
    }
}

fn status_code(status: Status) -> i64 {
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
            let hit = |e: &Event<Ty, Value>| e.ty.0 == *ty && status_code(e.status) == *status;
            if batch.iter().any(hit) {
                // The status is on disk: the events crate committed it before returning.
                let walked = walk_in(&self.hoods, "a", 3, CAP).map_err(|e| e.to_string());
                lock(&self.seen).push((*ty, *status, walked));
                self.shared
                    .mark(&format!("probe {ty} {status}"), "committed");
            }
        }
        Ok(replies)
    }

    fn rows(&self, rows: &[Value]) -> std::result::Result<(), rannoch_core::Error> {
        Append::<Ty, Value>::rows(&self.events, rows)
    }
}

// ---- the app ----

/// A test's app over its store, `links` made in it, the one `Hoods` every read shares, and what
/// the probe saw.
pub struct Run {
    pub world: World,
    pub shared: Arc<Shared>,
    pub app: App,
    pub hoods: Hoods,
    pub seen: Seen,
}

/// The processors a test gives the app, beside the walker and `hush`: name, `ty` and mode.
pub type Steps<'a> = &'a [(&'static str, u16, Mode)];

/// Loads this binary's settings, `extra`, puts `flows` in the flows folder, registers the walker,
/// `hush` and `steps`, starts the app on a new store under `queue` with the base folding into its
/// one `Hoods`, the probe watching `watch`, and makes `links` in the store.
pub fn start(
    extra: &str,
    name: &str,
    flows: &[(&str, &str)],
    steps: Steps<'_>,
    queue: rannoch_queue::Settings,
    watch: &[(u16, i64)],
) -> Result<Run> {
    common::settings(extra)?;
    let world = World::with(name, flows)?;
    let ontology = Arc::new(Ontology::new(world.db.clone()));
    let shared = Arc::new(Shared::new(ontology));
    // Made once the settings are loaded: it reads the decay time from them.
    let hoods = Hoods::default();
    let mut registry = Registry::default();
    let refused = |e| format!("{e:?}");
    let walker = Walker {
        hoods: hoods.clone(),
        shared: Arc::clone(&shared),
    };
    registry.register("walk", WALK, walker).map_err(refused)?;
    let all = [("hush", HUSH, Mode::Hush)]
        .into_iter()
        .chain(steps.iter().copied());
    for (name, ty, mode) in all {
        let write = Write {
            name,
            mode,
            shared: Arc::clone(&shared),
        };
        registry.register(name, ty, write).map_err(refused)?;
    }
    let seen = Seen::default();
    let probe = {
        let (hoods, seen, shared) = (hoods.clone(), Arc::clone(&seen), Arc::clone(&shared));
        let watch = watch.to_vec();
        move |events| {
            Arc::new(Probe {
                events,
                hoods,
                watch,
                seen,
                shared,
            }) as Arc<dyn Append<Ty, Value>>
        }
    };
    let app = App::start_warm(
        &world.db,
        registry,
        Options::new(queue),
        Some(hoods.clone()),
        probe,
    )
    .map_err(|e| format!("{e:?}"))?;
    shared.ontology.open()?;
    Ok(Run {
        world,
        shared,
        app,
        hoods,
        seen,
    })
}

impl Run {
    /// The app walks `node` to `hops`: a query, answered by the walker.
    pub async fn walk(&self, node: &str, hops: i64) -> Result<Value> {
        self.ask(node, hops, CAP, None).await
    }

    /// As `walk`, to `cap`, under `mark`.
    pub async fn ask(&self, node: &str, hops: i64, cap: u64, mark: Option<&str>) -> Result<Value> {
        Ok(self.ask_later(node, hops, cap, mark)?.await??)
    }

    /// The query, sent; its answer comes on the receiver.
    pub fn ask_later(
        &self,
        node: &str,
        hops: i64,
        cap: u64,
        mark: Option<&str>,
    ) -> Result<oneshot::Receiver<std::result::Result<Value, String>>> {
        let data = json!({ "node": node, "hops": hops, "cap": cap, "mark": mark });
        Ok(self.app.sender().query(Ty(WALK), data)?)
    }

    /// The app sends an event of `ty` with `work`, with no source.
    pub fn send(&self, ty: u16, work: &Work) -> Result<()> {
        common::send(&self.app, ty, serde_json::to_value(work)?)
    }

    /// The ontology writes `links` through `hush`'s up, through the queue, and reports none of
    /// them; once its 2 is on disk and the queue is idle.
    pub async fn quietly(&self, links: &[(&str, &str)]) -> Result<()> {
        let before = count(&common::rows(&self.world.db)?, HUSH, 2);
        let links: Vec<(&str, &str, i64)> = links.iter().map(|(f, t)| (*f, *t, 1)).collect();
        self.send(HUSH, &work("hush", &links))?;
        common::settle(&self.world.db, |rows| count(rows, HUSH, 2) > before).await?;
        Ok(())
    }

    /// When each of the walker's walks marked `who` started, in rannoch's microseconds.
    pub fn walks_of(&self, who: &str) -> Vec<i64> {
        let marks = self.shared.marks();
        let walks = marks.iter().filter(|m| m.who == who && m.what == "walk");
        walks.map(|m| m.at).collect()
    }

    /// What the probe saw at `ty`'s `status`, in order.
    pub fn seen_at(&self, ty: u16, status: i64) -> Vec<std::result::Result<Value, String>> {
        let seen = lock(&self.seen);
        let at = seen.iter().filter(|(t, s, _)| *t == ty && *s == status);
        at.map(|(.., walked)| walked.clone()).collect()
    }
}

// ---- rannoch-graph's reads ----

/// `links` as rannoch-graph's steps are told to read it.
pub fn via() -> Value {
    json!({ "links": { "from": "from_id", "to": "to_id", "weight": "weight", "time": "valid" } })
}

/// Runs rannoch-graph's step `name` from `node` through `hoods`.
fn graph(hoods: &Hoods, name: &str, options: &Value, node: &str) -> Result<Value> {
    let step = rannoch_graph::actions(hoods)
        .into_iter()
        .find(|a| a.sig().action == name)
        .ok_or("no such step")?;
    let mut input = Map::new();
    input.insert("node".to_owned(), json!(node));
    Ok(Value::Object(step.run(options, &input)?))
}

/// The `walk` step's walk from `node` over `links` to `hops` and `cap`, through `hoods`: what it
/// gives as `walk`, its nodes and whether the cap cut it.
pub fn walk_in(hoods: &Hoods, node: &str, hops: i64, cap: u64) -> Result<Value> {
    let options = json!({ "via": via(), "hops": hops, "cap": cap });
    let mut walked = graph(hoods, "walk", &options, node)?;
    Ok(walked["walk"].take())
}

/// The same walk with no hood warm: on hoods of its own, so what the store gives now.
pub fn cold(node: &str, hops: i64) -> Result<Value> {
    walk_in(&Hoods::default(), node, hops, CAP)
}

/// `learned`'s score of `to` from `from`, through `hoods`; 0 when it scores none.
pub fn learned(hoods: &Hoods, from: &str, to: &str) -> Result<f64> {
    let options = json!({ "via": via(), "cap": CAP });
    let scores = graph(hoods, "learned", &options, from)?;
    let list = scores["scores"]["nodes"].as_array().ok_or("no scores")?;
    Ok(list
        .iter()
        .find(|n| n["id"] == to)
        .and_then(|n| n["score"].as_f64())
        .unwrap_or(0.0))
}

/// A walk's nodes: each id with its hops.
pub type Nodes = Vec<(String, i64)>;

/// The nodes of a walk.
pub fn nodes(walk: &Value) -> Result<Nodes> {
    let list = walk["nodes"].as_array().ok_or("no nodes")?;
    list.iter()
        .map(|n| {
            let id = n["id"].as_str().ok_or("no id")?.to_owned();
            Ok((id, n["hops"].as_i64().ok_or("no hops")?))
        })
        .collect()
}

/// The nodes `(id, hops)`, as text.
pub fn ns(list: &[(&str, i64)]) -> Nodes {
    list.iter().map(|(id, h)| ((*id).to_owned(), *h)).collect()
}

/// Whether a walk reaches `node`.
pub fn reaches(walk: &Value, node: &str) -> bool {
    walk["nodes"]
        .as_array()
        .is_some_and(|list| list.iter().any(|n| n["id"] == node))
}

// ---- the queue, the store and the clock ----

/// How many status rows of `ty` at `status` `_events` holds.
pub fn count(rows: &[Record], ty: u16, status: i64) -> usize {
    rows.iter()
        .filter(|r| r.ty == ty && r.status == status)
        .count()
}

/// Polls `_events` every 50 ms of the frozen clock until `done` holds, whatever is pending; the
/// rows then.
pub async fn until(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
    for _ in 0..4000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rows = common::rows(db)?;
        if done(&rows) {
            return Ok(rows);
        }
    }
    Err("not within 200 s of the frozen clock".into())
}

/// Events at 0 after `?1` with no 2 or -1 yet, and every row.
const PENDING: &str = "SELECT
    (SELECT count(*) FROM _events e WHERE e.status = 0 AND e.id > ?1
        AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))),
    (SELECT count(*) FROM _events),
    (SELECT coalesce(max(id), '') FROM _events)";

/// Polls `_events` every 50 ms of the frozen clock until no event after `since` lacks a 2 or a
/// -1 and no row is added, three polls running; `since` is then the last id. The queue is idle.
pub async fn idle(conn: &Connection, since: &mut String) -> Result<()> {
    let (mut quiet, mut last) = (0, -1_i64);
    for _ in 0..40_000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (pending, all, newest): (i64, i64, String) =
            conn.query_row(PENDING, [&*since], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        if pending == 0 && all == last {
            quiet += 1;
            if quiet == 3 {
                *since = newest;
                return Ok(());
            }
        } else {
            quiet = 0;
        }
        last = all;
    }
    Err("the queue was not idle within 2,000 s of the frozen clock".into())
}

/// A connection to the store at `db`.
pub fn connect(db: &Path) -> Result<Connection> {
    let Opened::Ready(conn) = rannoch_store::open(db, &rannoch_core::migrator())? else {
        return Err("the store has pending migrations".into());
    };
    Ok(conn)
}

/// Rannoch's clock, in microseconds.
pub fn micros() -> i64 {
    now().timestamp_micros()
}

/// Advances the frozen clock to `at`, in rannoch's microseconds.
pub async fn advance_to(at: i64) -> Result<()> {
    let by = u64::try_from(at - micros()).map_err(|_| "the clock is past it")?;
    tokio::time::advance(Duration::from_micros(by)).await;
    Ok(())
}

/// Points the one store, the one rannoch-graph's reads open, at `path` until another store is
/// made; the store, whose checkpointer opens `path` a second after it is made unless dropped.
pub fn redirect(path: &Path) -> rannoch_store::Store {
    rannoch_store::Store::new(path.to_owned(), rannoch_core::migrator())
}

/// The queue for a test that reads between attempts: 3 attempts, the first wait 2 s.
pub fn slow() -> rannoch_queue::Settings {
    rannoch_queue::Settings {
        attempts: 3,
        ..rannoch_queue::Settings::new(Duration::from_secs(2))
    }
}

/// A thread that raises `ticks` as fast as it can until dropped.
pub struct Ticker {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Ticker {
    pub fn start(ticks: &Arc<AtomicU64>) -> Self {
        let (stop, ticks) = (Arc::new(AtomicBool::new(false)), Arc::clone(ticks));
        let stopped = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                ticks.fetch_add(1, Ordering::Relaxed);
                std::hint::spin_loop();
            }
        });
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Ticker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            drop(thread.join());
        }
    }
}

// ---- c10, in both binaries ----

/// c10: hoods of d1 and e1, warmed together, an unreported row then written from each, and
/// left unwalked: a millisecond short of `decay_ms` d1's is walked; at `decay_ms` e1's is walked,
/// then d1's, walked a millisecond before. What the three walks gave, in that order.
pub async fn released_after(run: &Run, decay_ms: i64) -> Result<[Nodes; 3]> {
    run.shared.ontology.put(&[("d1", "d2"), ("e1", "e2")])?;
    assert_eq!(nodes(&run.walk("d1", 3).await?)?, ns(&[("d2", 1)]));
    assert_eq!(nodes(&run.walk("e1", 3).await?)?, ns(&[("e2", 1)]));
    let (d, e) = (run.walks_of("d1"), run.walks_of("e1"));
    assert_eq!(d, e, "the two hoods were not warmed at one moment");
    let warmed = e[0];
    run.quietly(&[("d1", "d9"), ("e1", "e9")]).await?;

    let short = warmed + decay_ms * 1_000 - 1_000;
    advance_to(short).await?;
    let warm = nodes(&run.walk("d1", 3).await?)?;
    advance_to(short + 1_000).await?;
    let released = nodes(&run.walk("e1", 3).await?)?;
    let still = nodes(&run.walk("d1", 3).await?)?;
    println!(
        "decay {decay_ms} ms: at {} ms d1 {warm:?}; at {} ms e1 {released:?}, d1 {still:?}",
        (short - warmed) / 1_000,
        (short + 1_000 - warmed) / 1_000
    );
    // Each walk ran at the moment it was meant to: the clock did not move on while it ran.
    assert_eq!(run.walks_of("d1"), [warmed, short, short + 1_000]);
    assert_eq!(run.walks_of("e1"), [warmed, short + 1_000]);
    Ok([warm, released, still])
}
