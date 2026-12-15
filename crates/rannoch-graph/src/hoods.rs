//! Warm hoods: a cluster of an app's facts held in memory, read without the store, folded when a
//! committed row touches it, and released when it is not used.
//!
//! A hood is made by a walk: its root, each node it reached with its hop count, and the edges
//! out of every node inside its last hop. A walk reads a hood when it is the hood's own, or
//! starts from a node the hood holds and asks no more than the hood has left from that node.
//! [`Warm`] folds each committed row into the hoods it touches by reading that node's edges
//! again from the store, and a hood not read for the decay time is released.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use rannoch_core::{Append, Error, Event, Status, clock};
use rannoch_events::Writes;
use rusqlite::{Connection, ToSql};
use serde_json::{Map, Value, json};

use crate::{Via, bound, cap, hops, queries, quote, vias, walk};

/// What the decay time is when the settings give none, in milliseconds.
const DECAY_MS: u64 = 30_000;

/// Where a committed row touches the hoods: its table, a column hoods walk from, and the
/// row's value in it, read as text.
type Touch = (String, String, String);

/// The microseconds of rannoch's clock, which a hood's last use is counted in.
fn micros() -> u64 {
    u64::try_from(clock::now().timestamp_micros()).unwrap_or(0)
}

/// A node as text, as a row's value in a `from` column names it.
fn text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

/// A walk's options, parsed: its via tables, its hops and its cap.
fn parse(options: &Value) -> Result<(Vec<Via>, i64, usize), String> {
    Ok((vias(options)?, hops(options)?, cap(options)?))
}

/// The nodes `(id, hops)` in the order a walk gives them: nearest first, then by id.
fn nearest(mut nodes: Vec<(&str, i64)>) -> Vec<(&str, i64)> {
    nodes.sort_unstable_by(|a, b| (a.1, a.0).cmp(&(b.1, b.0)));
    nodes
}

/// What a walk gives: its `nodes` and whether the cap `cut` it. Each value is built whole, not
/// serialized, which is most of what a warm call costs.
fn walked(nodes: &[(&str, i64)], cut: bool) -> Value {
    let node = |(id, hops): &(&str, i64)| {
        let mut node = Map::new();
        node.insert("hops".to_owned(), Value::from(*hops));
        node.insert("id".to_owned(), Value::String((*id).to_owned()));
        Value::Object(node)
    };
    let mut walk = Map::new();
    walk.insert(
        "nodes".to_owned(),
        Value::Array(nodes.iter().map(node).collect()),
    );
    walk.insert("cut".to_owned(), Value::Bool(cut));
    Value::Object(walk)
}

/// A walk's own node, via tables, hops, cap and time: what a hood is asked.
struct Ask<'a> {
    root: &'a str,
    via: &'a [Via],
    hops: i64,
    cap: usize,
    at: Option<i64>,
}

/// One warm hood: what a walk reached, and the edges to walk on from inside it.
#[derive(Debug)]
struct Hood {
    /// The order the hoods were made in; a hood made after a look has an id past its mark.
    id: u64,
    root: String,
    /// The walk's via tables, sorted.
    via: Vec<Via>,
    hops: i64,
    cap: usize,
    at: Option<i64>,
    /// Each node held, with its fewest hops from the root; the root is held at 0.
    depth: HashMap<String, i64>,
    /// The same nodes in the order a walk gives them: hops, then id.
    order: BTreeSet<(i64, String)>,
    /// The nodes each node inside the last hop has an edge to, over every via table. A hood the
    /// cap cut holds none: a row from a node in it reads the hood again whole.
    out: HashMap<String, Vec<String>>,
    /// Whether the cap cut the walk.
    cut: bool,
    /// When the hood was last used, in [`micros`]; read and set under the shared lock.
    used: AtomicU64,
}

impl Hood {
    /// Whether the hood has not been used for `decay` microseconds at `now`.
    fn idle(&self, now: u64, decay: u64) -> bool {
        now.saturating_sub(self.used.load(Ordering::Relaxed)) >= decay
    }

    /// Holds `node` at `hops`, moving it when it is held further.
    fn hold(&mut self, node: String, hops: i64) {
        if let Some(was) = self.depth.insert(node.clone(), hops) {
            self.order.remove(&(was, node.clone()));
        }
        self.order.insert((hops, node));
    }

    /// The far nodes of `node` over every via table, from the store, as of the hood's time for
    /// a table that names one, a text time read as recorded time. A row whose `to` is NULL gives
    /// none.
    fn edges(&self, conn: &Connection, node: &str) -> Result<Vec<String>, String> {
        let mut far = Vec::new();
        let bound = self.at.map(bound);
        for (table, from, to, time, weight) in &self.via {
            let (time, weight) = (time.as_deref().map(quote), weight.as_deref().map(quote));
            let (table, from, to) = (quote(table), quote(from), quote(to));
            let sql = queries::hood_edges(&table, &from, &to, time.as_deref(), weight.as_deref());
            let mut st = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
            let args: [&dyn ToSql; 3] = [&node, &self.at, &bound];
            let args = &args[..=2 * usize::from(time.is_some())];
            let rows = st.query_map(args, |r| r.get::<_, Option<String>>(0));
            for to in rows.map_err(|e| e.to_string())? {
                far.extend(to.map_err(|e| e.to_string())?);
            }
        }
        Ok(far)
    }

    /// Takes in the edges of each node of `from`, at its hop count, read again from the store,
    /// and goes outward: a far node that is new, or nearer, and inside the last hop has its own
    /// edges read in turn, until none is. Whether the hood must be read again whole, where it
    /// stops: it went past its cap, or a node it read again no longer has an edge the hood held,
    /// a link ended or a row deleted, which taking in what is new cannot drop.
    fn expand(&mut self, conn: &Connection, from: Vec<(String, i64)>) -> Result<bool, String> {
        let mut queue = VecDeque::from(from);
        while let Some((node, d)) = queue.pop_front() {
            if d >= self.hops || self.depth.get(&node).is_some_and(|have| *have < d) {
                continue;
            }
            let far = self.edges(conn, &node)?;
            if let Some(held) = self.out.get(&node) {
                let now: HashSet<&str> = far.iter().map(String::as_str).collect();
                if held.iter().any(|to| !now.contains(to.as_str())) {
                    return Ok(true);
                }
            }
            for to in &far {
                if self.depth.get(to).is_none_or(|have| *have > d + 1) {
                    self.hold(to.clone(), d + 1);
                    if self.depth.len() - 1 > self.cap {
                        return Ok(true);
                    }
                    queue.push_back((to.clone(), d + 1));
                }
            }
            self.out.insert(node, far);
        }
        Ok(false)
    }

    /// Reads the hood whole from the store, in one read transaction. A walk the cap cuts is the
    /// store's own capped walk, and holds no edges.
    fn seed(&mut self, conn: &Connection) -> Result<(), String> {
        let conn = conn.unchecked_transaction().map_err(|e| e.to_string())?;
        self.depth.clear();
        self.order.clear();
        self.out.clear();
        self.cut = false;
        self.hold(self.root.clone(), 0);
        let (hops, cap, at) = (self.hops, self.cap, self.at);
        // A walk of no hops reads nothing, but the store still answers for a table it lacks. The
        // expand starts with no edge held, so only the cap stops it.
        if hops <= 0 {
            walk(&conn, &self.via, &self.root, hops, cap, at).map_err(|e| e.to_string())?;
        } else if self.expand(&conn, vec![(self.root.clone(), 0)])? {
            let walked = walk(&conn, &self.via, &self.root, hops, cap, at);
            let (nodes, _) = walked.map_err(|e| e.to_string())?;
            self.depth.clear();
            self.order.clear();
            self.hold(self.root.clone(), 0);
            for (node, hops) in nodes {
                self.hold(node, hops);
            }
            self.out.clear();
            self.cut = true;
        }
        Ok(())
    }

    /// Reads the edges of `node` again, a node the hood holds inside its last hop, and takes in
    /// what is new. A hood the cap cut, or one this finds past its cap or with a held edge gone,
    /// is read again whole; then true.
    fn fold(&mut self, conn: &Connection, node: &str) -> Result<bool, String> {
        let held = self.depth.get(node).copied();
        let Some(d) = held.filter(|d| *d < self.hops) else {
            return Ok(false);
        };
        if self.cut || self.expand(conn, vec![(node.to_owned(), d)])? {
            self.seed(conn)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Folds each of `nodes`, until one reads the hood whole, which has the rest. Every node
    /// whose edges are read again, touched or reached from one, is checked for a held edge gone,
    /// so a fold that reads another run's ended link first still reads the hood whole.
    fn fold_all(&mut self, conn: &Connection, nodes: &BTreeSet<String>) -> Result<(), String> {
        for node in nodes {
            if self.fold(conn, node)? {
                break;
            }
        }
        Ok(())
    }

    /// The nodes of `touches` this hood walks from and holds inside its last hop, once each.
    fn touched(&self, touches: &[Touch]) -> BTreeSet<String> {
        let walks = |table: &str, column: &str| {
            let from = |(t, from, ..): &Via| t == table && from == column;
            self.via.iter().any(from)
        };
        let inside = |node: &str| self.depth.get(node).is_some_and(|d| *d < self.hops);
        let touches = touches.iter();
        let touches = touches.filter(|(table, column, node)| walks(table, column) && inside(node));
        touches.map(|(.., node)| node.clone()).collect()
    }

    /// What the hood's own walk gives.
    fn result(&self) -> Value {
        let nodes = self.order.iter().filter(|(_, node)| *node != self.root);
        let nodes: Vec<(&str, i64)> = nodes
            .map(|(d, node)| (node.as_str(), *d))
            .take(self.cap)
            .collect();
        walked(&nodes, self.cut)
    }

    /// What a walk of another key gives from inside this hood, when it can: the hood holds the
    /// walk's node, its via tables are the walk's, neither has a time, the walk goes no farther
    /// than the hood has left from that node, and the cap did not cut the hood. The nodes
    /// reached along the hood's edges, each at its fewest hops from the walk's node.
    fn inside(&self, ask: &Ask<'_>) -> Option<Value> {
        if self.cut || self.at.is_some() || ask.at.is_some() || self.via != ask.via {
            return None;
        }
        let left = self.hops.saturating_sub(*self.depth.get(ask.root)?);
        if ask.hops > left {
            return None;
        }
        let mut seen: HashMap<&str, i64> = HashMap::from([(ask.root, 0)]);
        let mut queue = VecDeque::from([(ask.root, 0)]);
        while let Some((node, d)) = queue.pop_front() {
            if d >= ask.hops {
                continue;
            }
            for far in self.out.get(node).into_iter().flatten() {
                if !seen.contains_key(far.as_str()) {
                    seen.insert(far, d + 1);
                    queue.push_back((far, d + 1));
                }
            }
        }
        seen.remove(ask.root);
        let mut nodes = nearest(seen.into_iter().collect());
        let cut = nodes.len() > ask.cap;
        nodes.truncate(ask.cap);
        Some(walked(&nodes, cut))
    }
}

/// The hoods, and what they walk.
#[derive(Debug)]
struct Kept {
    /// By the key of the walk that made each.
    hoods: HashMap<String, Hood>,
    /// Each table a hood walks, with the columns it is walked from.
    watched: HashMap<String, HashSet<String>>,
    /// The id the next hood made gets.
    next: u64,
    /// How long a hood may go unused, in [`micros`].
    decay: u64,
}

impl Kept {
    /// Whether a hood has gone unused for the decay time.
    fn idle(&self, now: u64) -> bool {
        self.hoods.values().any(|hood| hood.idle(now, self.decay))
    }

    /// What the hood a walk reads gives: the one of its own key, else the first that answers it
    /// from inside; none that is idle is read. The hood read is used at `now`.
    fn answer(&self, key: &str, ask: &Ask<'_>, now: u64) -> Option<Value> {
        let live = |hood: &&Hood| !hood.idle(now, self.decay);
        let own = self.hoods.get(key).filter(live);
        let own = own.map(|hood| (hood, hood.result()));
        let (hood, result) = own.or_else(|| {
            let mut live = self.hoods.values().filter(live);
            live.find_map(|hood| Some((hood, hood.inside(ask)?)))
        })?;
        hood.used.store(now, Ordering::Relaxed);
        Some(result)
    }

    /// Keeps `hood` under `key`.
    fn keep(&mut self, key: String, hood: Hood) {
        self.next = hood.id + 1;
        self.hoods.insert(key, hood);
        self.reindex();
    }

    /// Releases the hoods under `keys`.
    fn release(&mut self, keys: impl IntoIterator<Item = String>) {
        for key in keys {
            self.hoods.remove(&key);
        }
        self.reindex();
    }

    /// Releases every hood unused for the decay time.
    fn sweep(&mut self, now: u64) {
        let idle = self.hoods.iter().filter(|(_, h)| h.idle(now, self.decay));
        let idle: Vec<String> = idle.map(|(key, _)| key.clone()).collect();
        self.release(idle);
    }

    /// Releases every hood made since `mark` was the next id.
    fn release_since(&mut self, mark: u64) {
        let late = self.hoods.iter().filter(|(_, hood)| hood.id >= mark);
        let late: Vec<String> = late.map(|(key, _)| key.clone()).collect();
        self.release(late);
    }

    /// Lists again what the hoods walk.
    fn reindex(&mut self) {
        self.watched.clear();
        for hood in self.hoods.values() {
            for (table, from, ..) in &hood.via {
                let columns = self.watched.entry(table.clone()).or_default();
                columns.insert(from.clone());
            }
        }
    }
}

/// The batch's rows, looked at before the append took them, and when.
#[derive(Debug)]
pub(crate) struct Looked {
    /// For each row into a table a hood walks, each column a hood walks from, with its value.
    touches: Vec<Touch>,
    /// The id the next hood made had at the look; none for rows already written.
    since: Option<u64>,
}

/// The warm hoods: [`Hoods::walk_from`] reads through them, [`Hoods::fold`] keeps them current
/// from what an up or a down wrote, and a [`Warm`] append from the rows it commits. A hood is
/// released after it goes unused for the decay time, `hood_decay_ms` in the `[graph]` section of
/// the app's settings, in milliseconds, and 30000 when it does not set it. [`Hoods::default`]
/// reads it, so an app that sets it loads its settings before it makes its `Hoods`. Clones share
/// the hoods.
#[derive(Debug, Clone)]
pub struct Hoods(Arc<RwLock<Kept>>);

impl Default for Hoods {
    /// No hood warm, with the decay time of the `[graph]` section of the loaded settings, 30
    /// seconds when it has none.
    fn default() -> Self {
        let section: Map<String, Value> = rannoch_settings::section("graph");
        let decay = section.get("hood_decay_ms").and_then(Value::as_u64);
        Self(Arc::new(RwLock::new(Kept {
            hoods: HashMap::new(),
            watched: HashMap::new(),
            next: 0,
            decay: decay.unwrap_or(DECAY_MS).saturating_mul(1_000),
        })))
    }
}

impl Hoods {
    /// The hoods for reading: many readers hold it at once.
    fn read(&self) -> RwLockReadGuard<'_, Kept> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// The hoods for a first walk or a fold: one holds it, and no reader does.
    fn write(&self) -> RwLockWriteGuard<'_, Kept> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Releases the hoods unused for the decay time. A reader's lock is enough to find there
    /// are none.
    fn release_idle(&self) {
        let now = micros();
        if self.read().idle(now) {
            self.write().sweep(micros());
        }
    }

    /// The walk from `node` by `options`, the `walk` options the crate docs give:
    /// `{"nodes": [{"id", "hops"}, ..], "cut": bool}`. With `at`, a whole number of ms, in its
    /// options, the walk is as of `at`; with none, it reads the store as it is now. A warm hood
    /// answers it, and the store is not read, when it is the walk's own or, for a walk with no
    /// `at`, when the walk is from a node inside it: a walk with an `at` is answered only by its
    /// own hood. Else the one store, `rannoch_store::Store::connection`, is read, and the walk is
    /// kept as a hood of its own. Hoods unused for the decay time are not read, and are released.
    ///
    /// # Errors
    ///
    /// An option that does not parse, an `at` that is not a whole number, or the store's reason.
    pub fn walk_from(&self, options: &Value, node: &str) -> Result<Value, String> {
        let at = match options.get("at") {
            None => None,
            Some(at) => Some(at.as_i64().ok_or("at is not a whole number")?),
        };
        self.walk(options, node, at, store)
    }

    /// Folds into the hoods each node an up or a down wrote to or took a row back from, as the
    /// ontology reported it, `(table, column, node)`, once its writes are committed, through the
    /// look and the fold a [`Warm`] append's rows go through. Hoods unused for the decay time are
    /// released; then each hood that walks `table` from `column`, and holds `node` inside its
    /// last hop, reads that node's edges again from the one store. With no hood warm, nothing is
    /// read. It is the link from rannoch-processor's base, which calls it; an app does not.
    #[doc(hidden)]
    pub fn fold(&self, wrote: &[(String, String, String)]) {
        self.release_idle();
        let rows: Vec<Value> = wrote
            .iter()
            .map(|(table, column, node)| {
                let mut row = Map::new();
                row.insert(column.clone(), Value::from(node.as_str()));
                json!({ "store": { "table": table, "row": row } })
            })
            .collect();
        let looked = self.look(rows.iter());
        // Committed already: a hood made since had them.
        let looked = Looked {
            since: None,
            ..looked
        };
        self.cool(&looked, &store);
    }

    /// The walk from `root` by `options` as of `at`. A hood answers it, and its use is
    /// recorded, when it is the walk's own or the walk is from a node inside it; else the
    /// store is read on `open`'s connection, with the hoods locked so no fold passes the read
    /// by, and the walk is kept as a hood of its own. Hoods unused for the decay time are not
    /// read, and are released.
    pub(crate) fn walk(
        &self,
        options: &Value,
        root: &str,
        at: Option<i64>,
        open: impl FnOnce() -> Result<Connection, String>,
    ) -> Result<Value, String> {
        let (mut via, hops, cap) = parse(options)?;
        via.sort();
        let key = format!("{options}\u{0}{root}\u{0}{at:?}");
        let ask = Ask {
            root,
            via: &via,
            hops,
            cap,
            at,
        };
        let kept = self.read();
        let now = micros();
        if let Some(result) = kept.answer(&key, &ask, now) {
            let idle = kept.idle(now);
            drop(kept);
            if idle {
                self.release_idle();
            }
            return Ok(result);
        }
        drop(kept);
        let mut kept = self.write();
        let now = micros();
        kept.sweep(now);
        // Another walk may have made it while this one waited for the lock.
        if let Some(result) = kept.answer(&key, &ask, now) {
            return Ok(result);
        }
        let mut hood = Hood {
            id: kept.next,
            root: root.to_owned(),
            via,
            hops,
            cap,
            at,
            depth: HashMap::new(),
            order: BTreeSet::new(),
            out: HashMap::new(),
            cut: false,
            used: AtomicU64::new(now),
        };
        hood.seed(&open()?)?;
        let result = hood.result();
        kept.keep(key, hood);
        Ok(result)
    }

    /// Looks at the rows `items` of a batch, `{"store": {"table": T, "row": {column: value}}}`
    /// each, for what a fold needs: for a row into a table a hood walks, the table and the
    /// value of each column a hood walks from, and nothing else of it; the rows are not copied
    /// or parsed before their table is checked, and with no hood warm they are not read at all.
    /// Whether a node is in a hood, and at which hop, is not decided here.
    pub(crate) fn look<'v>(&self, items: impl Iterator<Item = &'v Value>) -> Looked {
        let kept = self.read();
        let mut touches = Vec::new();
        if !kept.hoods.is_empty() {
            for item in items {
                let store = &item["store"];
                let Some(table) = store["table"].as_str() else {
                    continue;
                };
                let (Some(columns), Some(row)) =
                    (kept.watched.get(table), store["row"].as_object())
                else {
                    continue;
                };
                for column in columns {
                    if let Some(value) = row.get(column) {
                        touches.push((table.to_owned(), column.clone(), text(value)));
                    }
                }
            }
        }
        Looked {
            touches,
            since: Some(kept.next),
        }
    }

    /// Folds what `looked` saw of a batch the append committed into the hoods, and says how
    /// many hoods it read again. A hood made since the look is dropped first, for it may have
    /// read the store before the commit. Then each hood that walks a table a row went into,
    /// from a node the hood holds inside its last hop, reads that node's edges again from the
    /// store through `open`'s connection, which is opened once, and only when a hood needs it.
    /// A row says which node to look at and nothing more: the store may have ignored it. A hood
    /// whose read fails is dropped, so its next walk reads the store. A batch that touches
    /// no hood, and made none, costs a look at the hoods.
    pub(crate) fn cool(
        &self,
        looked: &Looked,
        open: &dyn Fn() -> Result<Connection, String>,
    ) -> usize {
        let made = |kept: &Kept| looked.since.is_some_and(|since| kept.next > since);
        if looked.touches.is_empty() && !made(&self.read()) {
            return 0;
        }
        let mut kept = self.write();
        if let Some(since) = looked.since {
            kept.release_since(since);
        }
        let mut conn: Option<Result<Connection, String>> = None;
        let (mut folded, mut dropped) = (0, Vec::new());
        for (key, hood) in &mut kept.hoods {
            let nodes = hood.touched(&looked.touches);
            if nodes.is_empty() {
                continue;
            }
            let conn = conn.get_or_insert_with(open);
            let done = conn.as_ref().map_err(Clone::clone);
            let done = done.and_then(|conn| hood.fold_all(conn, &nodes));
            if done.is_ok() {
                folded += 1;
            } else {
                dropped.push(key.clone());
            }
        }
        kept.release(dropped);
        folded
    }
}

/// A connection to the one store.
fn store() -> Result<Connection, String> {
    rannoch_store::Store::connection().map_err(|e| e.to_string())
}

/// The app's append, with each batch's `store` rows folded into the hoods they touch once the
/// batch commits, whichever lane they came from.
///
/// After the inner append commits a batch, the hoods that walk a table one of its rows went
/// into, from a node they hold inside their last hop, read that node's edges again from the
/// store and take in what is new; the row's own content is never used, for the store may have
/// ignored it. A row that touches no hood changes none, and with no hood warm a batch's rows
/// are not read. A hood unused for its decay time is released at each append, and at each
/// run's rows, whether or not they touch a hood. A hood the fold cannot read the store for is
/// dropped, and its next walk reads the store.
#[derive(Debug)]
pub struct Warm<A> {
    append: A,
    writes: Writes,
    hoods: Hoods,
}

impl<A> Warm<A> {
    /// `append`, which writes the store rows the processor's `writes` holds, with the `hoods`
    /// its committed rows touch kept current: each batch it commits, and each run of rows it
    /// writes for a query, is folded into them. The fold reads the store through
    /// `rannoch_store::Store::connection`.
    #[must_use]
    pub fn new(append: A, writes: Writes, hoods: Hoods) -> Self {
        Self {
            append,
            writes,
            hoods,
        }
    }
}

impl<T, D, A: Append<T, D>> Append<T, D> for Warm<A> {
    fn append(&self, batch: &[Event<T, D>]) -> Result<Vec<Event<T, D>>, Error> {
        self.hoods.release_idle();
        // The rows of each 2, looked at where they lie, before the append takes them.
        let looked = {
            let held = self.writes.lock().unwrap_or_else(PoisonError::into_inner);
            let twos = batch.iter().filter(|e| e.status == Status::Processed);
            let items = twos.filter_map(|e| held.get(&e.source?)).flatten();
            self.hoods.look(items)
        };
        let replies = self.append.append(batch)?;
        self.hoods.cool(&looked, &store);
        Ok(replies)
    }

    fn rows(&self, rows: &[Value]) -> Result<(), Error> {
        self.hoods.release_idle();
        self.append.rows(rows)?;
        self.fold_rows(rows);
        Ok(())
    }

    fn rows_explained(&self, rows: &[Value]) -> Result<(), String> {
        self.hoods.release_idle();
        self.append.rows_explained(rows)?;
        self.fold_rows(rows);
        Ok(())
    }
}

impl<A> Warm<A> {
    /// Folds rows the append has written into the warm hoods.
    fn fold_rows(&self, rows: &[Value]) {
        let looked = self.hoods.look(rows.iter());
        // Written already: a hood made since had them.
        let looked = Looked {
            since: None,
            ..looked
        };
        self.hoods.cool(&looked, &store);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use rusqlite::Connection;
    use serde_json::{Value, json};
    use uuid::Uuid;

    use rannoch_core::{Append, Error, Event, Status};
    use rannoch_events::Writes;

    use super::{Hoods, Looked, Warm, nearest, parse, walked};
    use crate::tests::{DOCS, store};
    use crate::walk;

    /// The process has one store, so the tests that make it take turns.
    static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A database file holding the app's ontology, removed when it is dropped.
    struct Db(PathBuf);

    impl Db {
        fn new() -> Self {
            let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
            std::fs::create_dir_all(&target).unwrap();
            let path = target.join(format!(
                "rannoch-hoods-{}.db",
                rannoch_core::clock::new_id()
            ));
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(DOCS).unwrap();
            conn.execute_batch("CREATE TABLE refs (src TEXT, dst TEXT PRIMARY KEY)")
                .unwrap();
            Self(path)
        }

        fn conn(&self) -> Connection {
            Connection::open(&self.0).unwrap()
        }

        /// A connection to it, as a walk's or a fold's `open` makes one.
        fn open(&self) -> Result<Connection, String> {
            Connection::open(&self.0).map_err(|e| e.to_string())
        }
    }

    impl Drop for Db {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let mut path = self.0.clone().into_os_string();
                path.push(suffix);
                drop(std::fs::remove_file(path));
            }
        }
    }

    /// Runs `sql` on `db`.
    fn run(db: &Db, sql: &str) {
        db.conn().execute_batch(sql).unwrap();
    }

    /// The options of a walk over `cites` to `hops` and `cap`.
    fn cites(hops: i64, cap: usize) -> Value {
        json!({ "via": { "cites": { "from": "doc", "to": "cited" } }, "hops": hops, "cap": cap })
    }

    /// A store row into `cites`, as the processor's `store` step carries it.
    fn cite(doc: &str, cited: &str) -> Value {
        json!({ "store": { "table": "cites", "row": { "doc": doc, "cited": cited } } })
    }

    /// The walk the store gives, with no hood, as the step gives it.
    fn cold(conn: &Connection, options: &Value, root: &str, at: Option<i64>) -> Value {
        let (mut via, hops, cap) = parse(options).unwrap();
        via.sort();
        let (nodes, cut) = walk(conn, &via, root, hops, cap, at).unwrap();
        let nodes: Vec<(&str, i64)> = nodes.iter().map(|(n, h)| (n.as_str(), *h)).collect();
        walked(&nodes, cut)
    }

    fn ids(walked: &Value) -> Vec<&str> {
        let nodes = walked["nodes"].as_array().unwrap();
        nodes.iter().map(|n| n["id"].as_str().unwrap()).collect()
    }

    /// The nodes of a walk with their hops.
    fn hopped(walked: &Value) -> Vec<(&str, i64)> {
        let nodes = walked["nodes"].as_array().unwrap();
        let nodes = nodes.iter();
        nodes
            .map(|n| (n["id"].as_str().unwrap(), n["hops"].as_i64().unwrap()))
            .collect()
    }

    fn none() -> Result<Connection, String> {
        Err("no store".to_owned())
    }

    /// Looks at `rows`, then folds them, reading the store through `open`; how many hoods it
    /// read again.
    fn fold(hoods: &Hoods, rows: &[Value], open: &dyn Fn() -> Result<Connection, String>) -> usize {
        let looked = hoods.look(rows.iter());
        hoods.cool(
            &Looked {
                since: None,
                ..looked
            },
            open,
        )
    }

    /// FR-RANNOCH-127-c1: every walk the step makes is warm. The second walk is the kept copy,
    /// read with no connection; a committed row from a node the hood holds is folded into it,
    /// reading that node's edges again, and the next walk reads no store and equals a cold walk;
    /// a row that touches no hood reads nothing and changes none.
    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_127_c1() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('d2', 'd3'), ('d9', 'd8')",
        );
        let options = cites(3, 10);
        let hoods = Hoods::default();
        let opened = Cell::new(0);
        let open = || {
            opened.set(opened.get() + 1);
            db.open()
        };

        let first = hoods.walk(&options, "d1", None, open).unwrap();
        let again = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!((ids(&first), &again), (vec!["d2", "d3"], &first));
        assert_eq!(opened.get(), 1);

        // d3 cites d4: d3 is a node the hood holds inside its last hop, so it is folded in.
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d3', 'd4')");
        assert_eq!(fold(&hoods, &[cite("d3", "d4")], &open), 1);
        assert_eq!(opened.get(), 2);
        let read = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(read, cold(&db.conn(), &options, "d1", None));
        assert_eq!(ids(&read), ["d2", "d3", "d4"]);

        // d9 is no node the hood holds, and doc_titles is none of its via tables: nothing is
        // read, and the hood is as it was.
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d9', 'd1')");
        let elsewhere = [
            cite("d9", "d1"),
            json!({ "store": { "table": "doc_titles", "row": {} } }),
        ];
        assert_eq!(fold(&hoods, &elsewhere, &open), 0);
        assert_eq!(opened.get(), 2);
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), read);
    }

    /// The fold takes no edge from a row: a row naming an edge no write made, and a row the
    /// store ignored because another row held its key, change no hood.
    #[tokio::test(start_paused = true)]
    async fn a_fold_reads_the_store_and_takes_nothing_from_the_row() {
        let db = Db::new();
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let options = cites(3, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "d1", None, || db.open()).unwrap();

        // d2 cites d7 in no table: the hood reads d2 again and finds nothing new.
        assert_eq!(fold(&hoods, &[cite("d2", "d7")], &|| db.open()), 1);
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), before);

        // refs keys its rows by dst: far1 is elsewhere's, so a1's row for it is ignored.
        run(
            &db,
            "INSERT INTO refs VALUES ('q', 'a1'), ('elsewhere', 'far1');
            INSERT INTO refs VALUES ('a1', 'far1') ON CONFLICT DO NOTHING",
        );
        let refs =
            json!({ "via": { "refs": { "from": "src", "to": "dst" } }, "hops": 2, "cap": 10 });
        let hood = hoods.walk(&refs, "q", None, || db.open()).unwrap();
        assert_eq!(ids(&hood), ["a1"]);
        let ignored =
            json!({ "store": { "table": "refs", "row": { "src": "a1", "dst": "far1" } } });
        assert_eq!(fold(&hoods, &[ignored], &|| db.open()), 1);
        assert_eq!(hoods.walk(&refs, "q", None, none).unwrap(), hood);
    }

    /// A row that gives a held node a nearer way moves it, and the nodes past it, nearer.
    #[tokio::test(start_paused = true)]
    async fn a_nearer_way_to_a_held_node_moves_it_and_what_is_past_it() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('R', 'A'), ('A', 'B'), ('B', 'C'), ('C', 'D')",
        );
        let options = cites(3, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "R", None, || db.open()).unwrap();
        assert_eq!(hopped(&before), [("A", 1), ("B", 2), ("C", 3)]);

        run(&db, "INSERT INTO cites (doc, cited) VALUES ('R', 'B')");
        assert_eq!(fold(&hoods, &[cite("R", "B")], &|| db.open()), 1);
        let after = hoods.walk(&options, "R", None, none).unwrap();
        assert_eq!(hopped(&after), [("A", 1), ("B", 1), ("C", 2), ("D", 3)]);
        assert_eq!(after, cold(&db.conn(), &options, "R", None));
    }

    /// A row from a node in no hood, or held only at a hood's last hop, or that does not name
    /// the column hoods walk from, or goes into a table no hood walks, is skipped: no store is
    /// opened, and the hood is kept as it was.
    #[tokio::test(start_paused = true)]
    async fn a_row_from_a_node_in_no_hood_or_at_the_last_hop_is_skipped() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('d2', 'd3')",
        );
        let options = cites(2, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        assert_eq!(hopped(&before), [("d2", 1), ("d3", 2)]);

        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d3', 'd4'), ('d9', 'd1')",
        );
        let skipped = [
            cite("d3", "d4"),
            cite("d9", "d1"),
            json!({ "store": { "table": "cites", "row": { "cited": "d1" } } }),
            json!({ "store": { "table": "wrote", "row": { "author": "d1", "doc": "d1" } } }),
        ];
        assert_eq!(fold(&hoods, &skipped, &none), 0);
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), before);
    }

    /// A row looks at the columns hoods walk from, and nothing else of it; with no hood warm a
    /// batch's rows are not read at all.
    #[tokio::test(start_paused = true)]
    async fn a_look_takes_only_the_columns_hoods_walk_from() {
        let items = [
            json!({ "store": { "table": "cites", "row": { "doc": "d1", "cited": "d2", "written": 5 } } }),
            json!({ "store": { "table": "wrote", "row": { "author": "ada", "doc": "d1" } } }),
            json!({ "store": { "table": "cites", "row": { "doc": 7 } } }),
        ];
        let read = Cell::new(0);
        let counted = || items.iter().inspect(|_| read.set(read.get() + 1));
        let hoods = Hoods::default();
        assert_eq!(hoods.look(counted()).touches.len(), 0);
        assert_eq!(read.get(), 0);

        let db = Db::new();
        hoods.walk(&cites(2, 10), "d1", None, || db.open()).unwrap();
        let looked = hoods.look(counted());
        assert_eq!(read.get(), 3);
        let touches = [("cites", "doc", "d1"), ("cites", "doc", "7")];
        let touches = touches.map(|(t, c, n)| (t.to_owned(), c.to_owned(), n.to_owned()));
        assert_eq!(looked.touches, touches);
    }

    /// A hood the cap cut is read again whole when a row's from-node is in it, and a hood a
    /// fold takes past its cap is read again whole: each equals a cold walk, `cut` included.
    #[tokio::test(start_paused = true)]
    async fn a_hood_the_cap_cut_or_a_fold_takes_past_its_cap_is_read_again_whole() {
        let db = Db::new();
        let hub: Vec<String> = (2..=8).map(|n| format!("('d1', 'd{n}')")).collect();
        run(
            &db,
            &format!("INSERT INTO cites (doc, cited) VALUES {}", hub.join(", ")),
        );
        let options = cites(3, 5);
        let hoods = Hoods::default();
        let cut = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        assert_eq!(
            (ids(&cut), &cut["cut"]),
            (vec!["d2", "d3", "d4", "d5", "d6"], &json!(true))
        );

        // d0 sorts before d2: the capped walk now holds it, and no longer d6.
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd0')");
        assert_eq!(fold(&hoods, &[cite("d1", "d0")], &|| db.open()), 1);
        let after = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(after, cold(&db.conn(), &options, "d1", None));
        assert_eq!(ids(&after), ["d0", "d2", "d3", "d4", "d5"]);

        // A row from a node the cap left out is skipped.
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d7', 'd0')");
        assert_eq!(fold(&hoods, &[cite("d7", "d0")], &none), 0);

        // A hood under its cap, taken past it by one row's node.
        let small = Db::new();
        run(
            &small,
            "INSERT INTO cites (doc, cited) VALUES ('e1', 'e2'), ('e1', 'e3')",
        );
        let options = cites(3, 4);
        let uncut = hoods.walk(&options, "e1", None, || small.open()).unwrap();
        assert_eq!(
            (ids(&uncut), &uncut["cut"]),
            (vec!["e2", "e3"], &json!(false))
        );
        let more: Vec<String> = (4..=6).map(|n| format!("('e1', 'e{n}')")).collect();
        run(
            &small,
            &format!("INSERT INTO cites (doc, cited) VALUES {}", more.join(", ")),
        );
        assert_eq!(fold(&hoods, &[cite("e1", "e6")], &|| small.open()), 1);
        let past = hoods.walk(&options, "e1", None, none).unwrap();
        assert_eq!(past, cold(&small.conn(), &options, "e1", None));
        assert_eq!(
            (ids(&past), &past["cut"]),
            (vec!["e2", "e3", "e4", "e5"], &json!(true))
        );
    }

    /// A hood of a walk with `at` reads its edges as of `at`, in its first walk and in every
    /// fold; a via table that names no time is followed whole.
    #[tokio::test(start_paused = true)]
    async fn a_hood_as_of_a_time_reads_as_of_it_in_every_fold() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO wrote VALUES ('ada', 'd1');
            INSERT INTO cites VALUES ('d1', 'd2', 1000)",
        );
        let options = json!({ "via": {
            "cites": { "from": "doc", "to": "cited", "time": "written" },
            "wrote": { "from": "author", "to": "doc" } }, "hops": 3, "cap": 10 });
        let hoods = Hoods::default();
        let at = Some(1_500);
        let first = hoods.walk(&options, "ada", at, || db.open()).unwrap();
        assert_eq!(hopped(&first), [("d1", 1), ("d2", 2)]);

        // One row after `at`, one before, and one into the table that names no time.
        run(
            &db,
            "INSERT INTO cites VALUES ('d1', 'd3', 2000), ('d2', 'd4', 1200);
            INSERT INTO wrote VALUES ('ada', 'd9')",
        );
        let rows = [
            json!({ "store": { "table": "cites", "row": { "doc": "d1", "cited": "d3", "written": 2000 } } }),
            json!({ "store": { "table": "cites", "row": { "doc": "d2", "cited": "d4", "written": 1200 } } }),
            json!({ "store": { "table": "wrote", "row": { "author": "ada", "doc": "d9" } } }),
        ];
        assert_eq!(fold(&hoods, &rows, &|| db.open()), 1);
        let after = hoods.walk(&options, "ada", at, none).unwrap();
        assert_eq!(after, cold(&db.conn(), &options, "ada", at));
        assert_eq!(hopped(&after), [("d1", 1), ("d9", 1), ("d2", 2), ("d4", 3)]);
        // The walk of now is a hood of its own, and holds the row after `at`.
        let now = hoods.walk(&options, "ada", None, || db.open()).unwrap();
        assert!(ids(&now).contains(&"d3"));
    }

    /// #285: a walk as of a time over a via whose `time` holds v7 ids follows the rows recorded at
    /// or before `at`, read fresh and from its hood after a fold, the weights of an ended link
    /// included; in a column declared TEXT and in one declared with no type.
    #[tokio::test(start_paused = true)]
    async fn an_as_of_walk_reads_recorded_time_fresh_and_after_a_fold() {
        let id = |ms| uuid::Builder::from_unix_timestamp_millis(ms, &[0; 10]).into_uuid();
        let options = json!({ "via": { "said": { "from": "src", "to": "dst", "time": "event",
            "weight": "weight" } }, "hops": 2, "cap": 10 });
        for declared in ["TEXT", ""] {
            let db = Db::new();
            run(
                &db,
                &format!(
                    "CREATE TABLE said (src TEXT, dst TEXT, weight INTEGER, event {declared});
                    INSERT INTO said VALUES ('x', 'y', 1, '{}')",
                    id(100)
                ),
            );
            let hoods = Hoods::default();
            let then = hoods.walk(&options, "x", Some(150), || db.open()).unwrap();
            let later = hoods.walk(&options, "x", Some(500), || db.open()).unwrap();
            assert_eq!(ids(&then), ["y"], "{declared}");
            assert_eq!(ids(&later), ["y"], "{declared}");

            // The link from x to y ends at 200, and x links to z at 300.
            run(
                &db,
                &format!(
                    "INSERT INTO said VALUES ('x', 'y', -1, '{}'), ('x', 'z', 1, '{}')",
                    id(200),
                    id(300)
                ),
            );
            let x = [json!({ "store": { "table": "said", "row": { "src": "x" } } })];
            assert_eq!(fold(&hoods, &x, &|| db.open()), 2, "{declared}");
            for (at, want) in [(150, vec!["y"]), (250, vec![]), (500, vec!["z"])] {
                let fresh = cold(&db.conn(), &options, "x", Some(at));
                assert_eq!(ids(&fresh), want, "{declared} fresh as of {at}");
            }
            for at in [150, 500] {
                let warm = hoods.walk(&options, "x", Some(at), none).unwrap();
                let fresh = cold(&db.conn(), &options, "x", Some(at));
                assert_eq!(warm, fresh, "{declared} warm as of {at}");
            }
        }
    }

    /// A fold whose read of the store fails drops the hood, so its next walk reads the store;
    /// a hood it did not need to read is kept.
    #[tokio::test(start_paused = true)]
    async fn a_fold_whose_read_fails_drops_the_hood() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('e1', 'e2')",
        );
        let options = cites(3, 10);
        let hoods = Hoods::default();
        for root in ["d1", "e1"] {
            hoods.walk(&options, root, None, || db.open()).unwrap();
        }
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d2', 'd3')");

        // Neither no connection nor a store without the table can be read.
        let empty = || Connection::open_in_memory().map_err(|e| e.to_string());
        let opens: [&dyn Fn() -> Result<Connection, String>; 2] = [&none, &empty];
        for open in opens {
            assert_eq!(fold(&hoods, &[cite("d2", "d3")], open), 0);
            let opened = Cell::new(0);
            let read = hoods.walk(&options, "d1", None, || {
                opened.set(opened.get() + 1);
                db.open()
            });
            assert_eq!((opened.get(), ids(&read.unwrap())), (1, vec!["d2", "d3"]));
        }
        assert!(hoods.walk(&options, "e1", None, none).is_ok());
    }

    /// A graph of 40 nodes, 100 edges, with cycles, as the toy's walk checks made it.
    fn tangle(db: &Db) {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut below = |n: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        let rows: Vec<String> = (0..100)
            .map(|_| format!("('n{}', 'n{}')", below(40), below(40)))
            .collect();
        run(
            db,
            &format!(
                "INSERT OR IGNORE INTO cites (doc, cited) VALUES {}",
                rows.join(", ")
            ),
        );
    }

    /// A walk of a node a hood holds, over the same tables, to as many hops as the hood has left
    /// from it, reads the hood and gives what the store gives, each node at its fewest hops from
    /// the walk's node; a walk the rule does not allow reads the store, and is kept as a hood
    /// of its own.
    #[tokio::test(start_paused = true)]
    async fn a_walk_from_inside_a_hood_reads_the_hood() {
        let db = Db::new();
        tangle(&db);
        let big = cites(3, 1_000);
        let conn = db.conn();
        let held = {
            let hoods = Hoods::default();
            let first = hoods.walk(&big, "n0", None, || db.open()).unwrap();
            let mut held = hopped(&first)
                .iter()
                .map(|(n, h)| ((*n).to_owned(), *h))
                .collect::<Vec<_>>();
            held.push(("n0".to_owned(), 0));
            held
        };
        assert!(held.len() > 20, "{}", held.len());
        let (mut answered, mut refused) = (0, 0);
        for (node, depth) in &held {
            for hops in 0..=3 {
                for cap in [3, 1_000] {
                    let hoods = Hoods::default();
                    hoods.walk(&big, "n0", None, || db.open()).unwrap();
                    let asked = cites(hops, cap);
                    let opened = Cell::new(0);
                    let got = hoods.walk(&asked, node, None, || {
                        opened.set(opened.get() + 1);
                        db.open()
                    });
                    assert_eq!(
                        got.unwrap(),
                        cold(&conn, &asked, node, None),
                        "{node} {hops} {cap}"
                    );
                    let allowed = hops <= 3 - depth;
                    assert_eq!(opened.get(), i32::from(!allowed), "{node} {hops} {cap}");
                    // An answered walk makes no hood; one the store answered is kept as its own.
                    assert_eq!(hoods.read().hoods.len(), if allowed { 1 } else { 2 });
                    answered += i32::from(allowed);
                    refused += i32::from(!allowed);
                }
            }
        }
        assert!(answered > 50 && refused > 50, "{answered} {refused}");
    }

    /// The nodes a walk from inside a hood reaches are counted from the walk's node, not taken
    /// from the hood's hop counts: d3 is held at 2, and reaches d2 and d4 at 1.
    #[tokio::test(start_paused = true)]
    async fn a_walk_from_inside_counts_hops_from_its_own_node() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('d2', 'd3'), ('d3', 'd2'), ('d3', 'd4')",
        );
        let hoods = Hoods::default();
        let first = hoods.walk(&cites(3, 10), "d1", None, || db.open()).unwrap();
        assert_eq!(hopped(&first), [("d2", 1), ("d3", 2), ("d4", 3)]);
        let inner = hoods.walk(&cites(1, 10), "d3", None, none).unwrap();
        assert_eq!(hopped(&inner), [("d2", 1), ("d4", 1)]);
        // The walk's own cap, and its own cut.
        let capped = hoods.walk(&cites(1, 1), "d3", None, none).unwrap();
        assert_eq!(
            (hopped(&capped), &capped["cut"]),
            (vec![("d2", 1)], &json!(true))
        );
    }

    /// Where the hood cannot answer a walk of another key, the store does: the walk's tables
    /// are not the hood's, either has a time, the hood's cap cut it, or the node is not held.
    #[tokio::test(start_paused = true)]
    async fn a_walk_the_rule_does_not_allow_reads_the_store() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites VALUES ('d1', 'd2', 1000), ('d1', 'd3', 1000), ('d2', 'd4', 1000);
            INSERT INTO wrote VALUES ('d2', 'd5')",
        );
        let timed = json!({ "via": { "cites": { "from": "doc", "to": "cited", "time": "written" } },
            "hops": 3, "cap": 10 });
        let tables = json!({ "via": { "cites": { "from": "doc", "to": "cited" },
            "wrote": { "from": "author", "to": "doc" } }, "hops": 1, "cap": 10 });
        let asks = [
            (cites(1, 10), "d1", Some(1_500)),
            (tables, "d2", None),
            (cites(1, 10), "zz", None),
            (timed.clone(), "d2", None),
        ];
        let opens = |hoods: &Hoods, options: &Value, node: &str, at| {
            let opened = Cell::new(0);
            let got = hoods.walk(options, node, at, || {
                opened.set(opened.get() + 1);
                db.open()
            });
            (opened.get(), got.unwrap())
        };
        let hoods = Hoods::default();
        hoods.walk(&cites(3, 10), "d1", None, || db.open()).unwrap();
        for (options, node, at) in &asks {
            let (opened, got) = opens(&hoods, options, node, *at);
            assert_eq!(
                (opened, got),
                (1, cold(&db.conn(), options, node, *at)),
                "{node}"
            );
        }

        // A hood the cap cut, and a hood with a time, answer none of another key.
        let cut = Hoods::default();
        cut.walk(&cites(3, 1), "d1", None, || db.open()).unwrap();
        assert_eq!(opens(&cut, &cites(1, 10), "d2", None).0, 1);
        let at = Hoods::default();
        at.walk(&timed, "d1", Some(2_000), || db.open()).unwrap();
        assert_eq!(opens(&at, &timed, "d2", None).0, 1);
    }

    /// A via that names a column the table lacks fails the walk with the store's reason, as on
    /// main, whichever of `from`, `to` and `time` it is, and no hood is kept: the name is read
    /// as a column of the table and never as a string.
    #[tokio::test(start_paused = true)]
    async fn a_via_naming_a_column_the_table_lacks_fails_and_keeps_no_hood() {
        let db = Db::new();
        run(&db, "INSERT INTO cites VALUES ('d1', 'd2', 1000)");
        let hoods = Hoods::default();
        for (from, to, time) in [
            ("nope", "cited", "written"),
            ("doc", "nope", "written"),
            ("doc", "cited", "nope"),
        ] {
            let via = json!({ "cites": { "from": from, "to": to, "time": time } });
            let options = json!({ "via": via, "hops": 2, "cap": 10 });
            let failed = hoods.walk(&options, "d1", None, || db.open());
            let failed = failed.unwrap_err();
            assert!(failed.starts_with("no such column: e.nope"), "{failed}");
            // The store's own walk fails the same way.
            let (via, hops, cap) = parse(&options).unwrap();
            let own = walk(&db.conn(), &via, "d1", hops, cap, None);
            assert!(
                own.unwrap_err()
                    .to_string()
                    .starts_with("no such column: e.nope")
            );
            assert_eq!(hoods.read().hoods.len(), 0);
        }
    }

    /// FR-RANNOCH-127: readers do not wait on each other. One reader's guard on the hoods is
    /// held, and a second walk of a warm hood, made on another thread, returns while it is.
    #[tokio::test(start_paused = true)]
    #[allow(
        clippy::await_holding_lock,
        reason = "the guard held is what the test is of"
    )]
    async fn readers_of_a_warm_hood_do_not_wait_on_each_other() {
        let db = Db::new();
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let hoods = Hoods::default();
        let first = hoods.walk(&cites(2, 10), "d1", None, || db.open()).unwrap();

        let held = hoods.read();
        let other = hoods.clone();
        let second =
            tokio::task::spawn_blocking(move || other.walk(&cites(2, 10), "d1", None, none));
        // The clock is frozen, so a bound on the wait is a count of turns, not a time.
        for _ in 0..5_000_000 {
            if second.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let waited = !second.is_finished();
        drop(held);
        assert!(!waited, "the second walk waited for the first reader");
        assert_eq!(second.await.unwrap().unwrap(), first);
    }

    /// A hood idle for its decay time is released, and one a millisecond short of it is not.
    /// Each hood is warm, a row is written to its table outside the append, and the walk of it
    /// tells a kept hood from one read again.
    #[tokio::test(start_paused = true)]
    async fn an_idle_hood_is_released() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('e1', 'e2')",
        );
        let options = cites(3, 10);
        let hoods = Hoods::default();
        for root in ["d1", "e1"] {
            hoods.walk(&options, root, None, || db.open()).unwrap();
        }
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd9'), ('e1', 'e9')",
        );

        // A millisecond short of 30 seconds: d1's hood is read, and so used again.
        tokio::time::advance(Duration::from_millis(29_999)).await;
        let short = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(ids(&short), ["d2"]);

        // At 30 seconds e1's is released; d1's, used a millisecond ago, is not.
        tokio::time::advance(Duration::from_millis(1)).await;
        let released = hoods.walk(&options, "e1", None, || db.open()).unwrap();
        assert_eq!(ids(&released), ["e2", "e9"]);
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), short);

        // 31 seconds with no walk of it.
        tokio::time::advance(Duration::from_secs(31)).await;
        let after = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        assert_eq!(ids(&after), ["d2", "d9"]);
    }

    /// Each walk of a hood resets its decay.
    #[tokio::test(start_paused = true)]
    async fn each_walk_of_a_hood_resets_its_decay() {
        let db = Db::new();
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let options = cites(3, 10);
        let hoods = Hoods::default();
        hoods.walk(&options, "d1", None, || db.open()).unwrap();
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd9')");

        // 29 seconds, and again 29 more: 58 seconds since the hood was made, each warm.
        for _ in 0..2 {
            tokio::time::advance(Duration::from_secs(29)).await;
            let walked = hoods.walk(&options, "d1", None, none).unwrap();
            assert_eq!(ids(&walked), ["d2"]);
        }
        // A millisecond short of 30 seconds after the last walk the hood is still warm, and that
        // walk resets it; 30 seconds after that one it is released.
        tokio::time::advance(Duration::from_millis(29_999)).await;
        let warm = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(ids(&warm), ["d2"]);
        tokio::time::advance(Duration::from_secs(30)).await;
        let released = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        assert_eq!(ids(&released), ["d2", "d9"]);
    }

    /// A walk from inside a hood resets the hood it reads, and a fold does not.
    #[tokio::test(start_paused = true)]
    async fn a_walk_from_inside_resets_the_hood_it_reads_and_a_fold_does_not() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('d2', 'd3')",
        );
        let hoods = Hoods::default();
        hoods.walk(&cites(3, 10), "d1", None, || db.open()).unwrap();

        // At 20 seconds a walk from d2 reads the hood, and at 40 the hood is warm, though it is
        // 40 seconds since it was made.
        tokio::time::advance(Duration::from_secs(20)).await;
        hoods.walk(&cites(1, 10), "d2", None, none).unwrap();
        tokio::time::advance(Duration::from_secs(20)).await;
        hoods.walk(&cites(3, 10), "d1", None, none).unwrap();

        // A fold at 60 does not reset it: at 70 it has been idle for 30 seconds.
        tokio::time::advance(Duration::from_secs(20)).await;
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d2', 'd4')");
        assert_eq!(fold(&hoods, &[cite("d2", "d4")], &|| db.open()), 1);
        tokio::time::advance(Duration::from_secs(10)).await;
        hoods.walk(&cites(3, 10), "d1", None, none).unwrap_err();
    }

    /// An inner append that fails, or takes each event's held items as the real one does.
    #[derive(Debug)]
    struct Stub(Writes, bool);

    impl Append<u8, ()> for Stub {
        fn append(&self, batch: &[Event<u8, ()>]) -> Result<Vec<Event<u8, ()>>, Error> {
            if self.1 {
                return Err(Error::Store);
            }
            let mut held = self.0.lock().unwrap();
            for source in batch.iter().filter_map(|e| e.source) {
                held.remove(&source);
            }
            Ok(Vec::new())
        }

        fn rows(&self, _: &[Value]) -> Result<(), Error> {
            if self.1 { Err(Error::Store) } else { Ok(()) }
        }
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-791b-89b5-49ba4f8faaad: warm hoods of 3 hops over a via
    /// table that names a weight equal the same walk read fresh from the store after each of
    /// 150 rows, about a third of them ending a link; a hood is read whole when one does.
    #[tokio::test(start_paused = true)]
    async fn a_hood_stays_equal_to_the_store_when_links_it_holds_end() {
        let db = Db::new();
        run(
            &db,
            "CREATE TABLE ties (src TEXT, dst TEXT, weight INTEGER)",
        );
        let options = json!({ "via": { "ties": { "from": "src", "to": "dst", "weight": "weight" } },
            "hops": 3, "cap": 1000 });
        let tie = |src: &str, dst: &str| json!({ "store": { "table": "ties", "row": { "src": src, "dst": dst } } });
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut below = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let roots = ["n1", "n2", "n3", "n4"];
        let hoods = Hoods::default();
        let mut live: Vec<(String, String)> = Vec::new();
        for _ in 0..40 {
            let (src, dst) = (format!("n{}", below(25)), format!("n{}", below(25)));
            run(
                &db,
                &format!("INSERT INTO ties VALUES ('{src}', '{dst}', 1)"),
            );
            live.push((src, dst));
        }
        for root in roots {
            hoods.walk(&options, root, None, || db.open()).unwrap();
        }
        let mut ended = 0;
        for _ in 0..150 {
            let (src, dst, weight) = if below(3) == 0 && !live.is_empty() {
                let (src, dst) =
                    live.swap_remove(usize::try_from(below(live.len() as u64)).unwrap());
                ended += 1;
                (src, dst, -1)
            } else {
                let (src, dst) = (format!("n{}", below(25)), format!("n{}", below(25)));
                live.push((src.clone(), dst.clone()));
                (src, dst, 1)
            };
            run(
                &db,
                &format!("INSERT INTO ties VALUES ('{src}', '{dst}', {weight})"),
            );
            fold(&hoods, &[tie(&src, &dst)], &|| db.open());
            for root in roots {
                let warm = hoods.walk(&options, root, None, none).unwrap();
                assert_eq!(warm, cold(&db.conn(), &options, root, None), "{root}");
            }
        }
        assert!(ended > 30);
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-791b-89b5-49ba4f8faaad: a batch of several rows, one of
    /// which brings a held node nearer and another ends a link it holds, leaves the hood equal
    /// to the walk read fresh.
    #[tokio::test(start_paused = true)]
    async fn a_batch_that_brings_a_node_nearer_and_ends_its_link_reads_the_hood_whole() {
        let db = Db::new();
        run(
            &db,
            "CREATE TABLE ties (src TEXT, dst TEXT, weight INTEGER)",
        );
        run(
            &db,
            "INSERT INTO ties VALUES ('c', 'a', 1), ('a', 'n', 1), ('n', 'y', 1)",
        );
        let options = json!({ "via": { "ties": { "from": "src", "to": "dst", "weight": "weight" } },
            "hops": 3, "cap": 100 });
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "c", None, || db.open()).unwrap();
        assert_eq!(hopped(&before), [("a", 1), ("n", 2), ("y", 3)]);
        let tie = |src: &str, dst: &str| json!({ "store": { "table": "ties", "row": { "src": src, "dst": dst } } });
        run(&db, "INSERT INTO ties VALUES ('c', 'n', 1), ('n', 'y', -1)");
        fold(&hoods, &[tie("c", "n"), tie("n", "y")], &|| db.open());
        let warm = hoods.walk(&options, "c", None, none).unwrap();
        assert_eq!(hopped(&warm), [("a", 1), ("n", 1)]);
        assert_eq!(warm, cold(&db.conn(), &options, "c", None));
    }

    /// FR-RANNOCH-154, 01a276bc-bf04-70a0-bca4-a715dd8f16ca: two runs that overlap. One's down
    /// has committed the row ending b->c and not yet returned when the other's up commits a->b,
    /// which brings b nearer. After both report and fold, in either order, the hood equals the
    /// walk read fresh.
    #[tokio::test(start_paused = true)]
    async fn two_overlapping_runs_leave_the_hood_equal_to_the_store_in_either_order_of_folds() {
        let _one = ONE.lock().await;
        for up_first in [true, false] {
            let db = Db::new();
            let _store = the_store(&db);
            run(
                &db,
                "CREATE TABLE ties (src TEXT, dst TEXT, weight INTEGER);
                INSERT INTO ties VALUES ('a', 'm', 1), ('m', 'b', 1), ('b', 'c', 1)",
            );
            let options = json!({ "via": { "ties": { "from": "src", "to": "dst",
                "weight": "weight" } }, "hops": 4, "cap": 100 });
            let hoods = Hoods::default();
            let before = hoods.walk(&options, "a", None, || db.open()).unwrap();
            assert_eq!(hopped(&before), [("m", 1), ("b", 2), ("c", 3)]);

            // The down's row, then the up's; neither run has folded yet.
            run(&db, "INSERT INTO ties VALUES ('b', 'c', -1)");
            run(&db, "INSERT INTO ties VALUES ('a', 'b', 1)");
            let (up, down) = (("ties", "src", "a"), ("ties", "src", "b"));
            let folds = if up_first { [up, down] } else { [down, up] };
            for (table, column, node) in folds {
                hoods.fold(&[(table.to_owned(), column.to_owned(), node.to_owned())]);
            }
            let warm = hoods.walk(&options, "a", None, none).unwrap();
            assert_eq!(hopped(&warm), [("b", 1), ("m", 1)], "up first: {up_first}");
            assert_eq!(warm, cold(&db.conn(), &options, "a", None));
        }
    }

    /// FR-RANNOCH-154, 01a276bc-bf04-70a0-bca4-a715dd8f16ca, with FR-RANNOCH-147's "the ontology
    /// chooses how to take it back": a row the hood holds an edge over, deleted from a via table
    /// that names no weight and reported, is folded, and the hood equals the walk read fresh.
    #[tokio::test(start_paused = true)]
    async fn a_reported_delete_from_a_table_with_no_weight_is_folded() {
        let _one = ONE.lock().await;
        let db = Db::new();
        let _store = the_store(&db);
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('d2', 'd3')",
        );
        let options = cites(3, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        assert_eq!(hopped(&before), [("d2", 1), ("d3", 2)]);

        run(&db, "DELETE FROM cites WHERE doc = 'd2'");
        hoods.fold(&[("cites".to_owned(), "doc".to_owned(), "d2".to_owned())]);
        let warm = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(hopped(&warm), [("d2", 1)]);
        assert_eq!(warm, cold(&db.conn(), &options, "d1", None));
    }

    /// An event whose source is `source`, at `status`.
    fn event(source: Uuid, status: Status) -> Event<u8, ()> {
        Event {
            id: rannoch_core::clock::new_id(),
            source: Some(source),
            ty: 1,
            data: (),
            run_at: None,
            status,
        }
    }

    /// #284: `walk_from` walks as of the `at` its options give: a link after it ended, as of
    /// before it ended, is followed, and the same walk with no `at` does not follow it. An `at`
    /// that is not a whole number is refused with the reason.
    #[tokio::test(start_paused = true)]
    async fn walk_from_walks_as_of_the_at_its_options_give() {
        let _one = ONE.lock().await;
        let db = Db::new();
        let _store = the_store(&db);
        run(
            &db,
            "CREATE TABLE ties (src TEXT, dst TEXT, weight INTEGER, at_ms INTEGER);
            INSERT INTO ties VALUES ('a', 'b', 1, 100), ('a', 'b', -1, 200)",
        );
        let now = json!({ "via": { "ties": { "from": "src", "to": "dst", "time": "at_ms",
            "weight": "weight" } }, "hops": 1, "cap": 10 });
        let at = |at: Value| {
            let mut options = now.clone();
            options["at"] = at;
            options
        };
        let hoods = Hoods::default();
        let walked = |options: &Value| hoods.walk_from(options, "a");
        assert_eq!(ids(&walked(&at(json!(150))).unwrap()), ["b"]);
        assert_eq!(ids(&walked(&at(json!(250))).unwrap()), [] as [&str; 0]);
        assert_eq!(ids(&walked(&now).unwrap()), [] as [&str; 0]);
        for not in [json!(1.5), json!("150")] {
            let refused = walked(&at(not));
            assert_eq!(refused, Err("at is not a whole number".to_owned()));
        }
    }

    /// The store the process has, over `db`; held until dropped.
    fn the_store(db: &Db) -> rannoch_store::Store {
        rannoch_store::Store::new(db.0.clone(), rannoch_core::migrator())
    }

    /// A `Warm` folds the hood a 2's held store row touches once the inner append commits, reading
    /// the store through the one store; it folds nothing when the append fails or for an event
    /// that is not a 2.
    #[tokio::test(start_paused = true)]
    async fn warm_folds_the_hoods_a_committed_2_touches() {
        let _one = ONE.lock().await;
        let db = Db::new();
        let _store = the_store(&db);
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let options = cites(2, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "d1", None, || db.open()).unwrap();

        let writes = Writes::default();
        let touching = cite("d2", "d5");
        let (one, two) = (rannoch_core::clock::new_id(), rannoch_core::clock::new_id());
        writes.lock().unwrap().insert(one, vec![touching.clone()]);
        writes.lock().unwrap().insert(two, vec![touching]);
        // What the inner append commits is stood for by this write.
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d2', 'd5')");

        let failing = Warm::new(Stub(writes.clone(), true), writes.clone(), hoods.clone());
        assert!(failing.append(&[event(two, Status::Processed)]).is_err());
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), before);

        let warm = Warm::new(Stub(writes.clone(), false), writes.clone(), hoods.clone());
        warm.append(&[event(one, Status::InProgress)]).unwrap();
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), before);

        warm.append(&[event(two, Status::Processed)]).unwrap();
        assert!(writes.lock().unwrap().is_empty());
        let after = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(after, cold(&db.conn(), &options, "d1", None));
        assert_eq!(ids(&after), ["d2", "d5"]);
    }

    /// A `Warm` folds the rows of a run with no event into the hoods they touch once the inner
    /// append has written them, and folds nothing when it cannot.
    #[tokio::test(start_paused = true)]
    async fn warm_folds_the_hoods_the_rows_of_a_query_touch() {
        let _one = ONE.lock().await;
        let db = Db::new();
        let _store = the_store(&db);
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let options = cites(2, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        let writes = Writes::default();
        let touching = cite("d2", "d5");
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d2', 'd5')");

        let failing = Warm::new(Stub(writes.clone(), true), writes.clone(), hoods.clone());
        assert_eq!(
            failing.rows(std::slice::from_ref(&touching)),
            Err(Error::Store)
        );
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), before);

        let warm = Warm::new(Stub(writes.clone(), false), writes, hoods.clone());
        warm.rows(&[touching]).unwrap();
        let after = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(after, cold(&db.conn(), &options, "d1", None));
        assert_eq!(ids(&after), ["d2", "d5"]);
    }

    /// `rows_explained` folds a warm hood as `rows` does, and gives the inner append's reason.
    #[tokio::test(start_paused = true)]
    async fn warm_explained_rows_fold_the_hoods_the_rows_touch() {
        let _one = ONE.lock().await;
        let db = Db::new();
        let _store = the_store(&db);
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let options = cites(2, 10);
        let hoods = Hoods::default();
        let before = hoods.walk(&options, "d1", None, || db.open()).unwrap();
        let writes = Writes::default();
        let touching = cite("d2", "d5");
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d2', 'd5')");

        let failing = Warm::new(Stub(writes.clone(), true), writes.clone(), hoods.clone());
        assert_eq!(
            failing.rows_explained(std::slice::from_ref(&touching)),
            Err("store: the store failed".to_owned())
        );
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), before);

        let warm = Warm::new(Stub(writes.clone(), false), writes, hoods.clone());
        warm.rows_explained(&[touching]).unwrap();
        let after = hoods.walk(&options, "d1", None, none).unwrap();
        assert_eq!(after, cold(&db.conn(), &options, "d1", None));
        assert_eq!(ids(&after), ["d2", "d5"]);
    }

    /// An idle hood is released at each append and each run of rows, whether or not they touch
    /// a hood; one used since is kept.
    #[tokio::test(start_paused = true)]
    async fn idle_hoods_are_released_at_each_append_and_run_of_rows() {
        let db = Db::new();
        run(
            &db,
            "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2'), ('e1', 'e2')",
        );
        let options = cites(2, 10);
        let writes = Writes::default();
        let hoods = Hoods::default();
        let warm = Warm::new(Stub(writes.clone(), false), writes, hoods.clone());
        let warmed = || {
            for root in ["d1", "e1"] {
                hoods.walk(&options, root, None, || db.open()).unwrap();
            }
        };
        for appended in [true, false] {
            warmed();
            tokio::time::advance(Duration::from_secs(20)).await;
            hoods.walk(&options, "d1", None, none).unwrap();
            tokio::time::advance(Duration::from_secs(10)).await;
            assert_eq!(hoods.read().hoods.len(), 2);
            if appended {
                warm.append(&[]).unwrap();
            } else {
                warm.rows(&[]).unwrap();
            }
            assert_eq!(hoods.read().hoods.len(), 1);
            hoods.walk(&options, "d1", None, none).unwrap();
            tokio::time::advance(Duration::from_secs(31)).await;
            warm.rows(&[]).unwrap();
            assert_eq!(hoods.read().hoods.len(), 0);
        }
    }

    /// An idle hood is released at an append or a run of rows whose write fails too.
    #[tokio::test(start_paused = true)]
    async fn idle_hoods_are_released_when_the_write_fails() {
        let db = Db::new();
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let writes = Writes::default();
        let hoods = Hoods::default();
        let failing = Warm::new(Stub(writes.clone(), true), writes, hoods.clone());
        let options = cites(2, 10);
        hoods.walk(&options, "d1", None, || db.open()).unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        assert_eq!(failing.rows(&[]), Err(Error::Store));
        assert_eq!(hoods.read().hoods.len(), 0);

        hoods.walk(&options, "d1", None, || db.open()).unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(failing.append(&[]).is_err());
        assert_eq!(hoods.read().hoods.len(), 0);
    }

    /// An inner append that makes a hood while it commits: its walk reads the store before the
    /// row is written, as a first walk may while a batch commits.
    #[derive(Debug)]
    struct Racing {
        hoods: Hoods,
        db: PathBuf,
    }

    impl Append<u8, ()> for Racing {
        fn append(&self, _: &[Event<u8, ()>]) -> Result<Vec<Event<u8, ()>>, Error> {
            let open = || Connection::open(&self.db).map_err(|e| e.to_string());
            self.hoods.walk(&cites(2, 10), "d1", None, open).unwrap();
            let conn = open().unwrap();
            conn.execute("INSERT INTO cites (doc, cited) VALUES ('d1', 'd9')", [])
                .unwrap();
            Ok(Vec::new())
        }

        fn rows(&self, _: &[Value]) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Every hood made since the look, while the append committed, is dropped once it has: the
    /// look saw no hood, so the fold has nothing to fold, and the hood read the store before the
    /// row was in it.
    #[tokio::test(start_paused = true)]
    async fn a_hood_made_while_an_append_commits_is_dropped_after_it() {
        let db = Db::new();
        run(&db, "INSERT INTO cites (doc, cited) VALUES ('d1', 'd2')");
        let hoods = Hoods::default();
        let racing = Racing {
            hoods: hoods.clone(),
            db: db.0.clone(),
        };
        let writes = Writes::default();
        let source = rannoch_core::clock::new_id();
        writes
            .lock()
            .unwrap()
            .insert(source, vec![cite("d1", "d9")]);
        let warm = Warm::new(racing, writes, hoods.clone());
        warm.append(&[event(source, Status::Processed)]).unwrap();

        assert_eq!(hoods.read().hoods.len(), 0);
        let read = hoods.walk(&cites(2, 10), "d1", None, || db.open()).unwrap();
        assert_eq!(ids(&read), ["d2", "d9"]);
    }

    /// An as-of walk is kept apart from the same walk now, and from one as of another time.
    #[tokio::test(start_paused = true)]
    async fn an_as_of_walk_is_its_own_hood() {
        let options = json!({ "via": { "cites": { "from": "doc", "to": "cited", "time": "written" } },
            "hops": 2, "cap": 10 });
        let open = || {
            let conn = store(DOCS);
            let cites = "INSERT INTO cites VALUES ('d1', 'd2', 1000), ('d1', 'd3', 2000)";
            conn.execute_batch(cites).map_err(|e| e.to_string())?;
            Ok(conn)
        };
        let hoods = Hoods::default();
        let now = hoods.walk(&options, "d1", None, open).unwrap();
        assert_eq!(ids(&now), ["d2", "d3"]);
        let then = hoods.walk(&options, "d1", Some(1_500), open).unwrap();
        assert_eq!(ids(&then), ["d2"]);
        assert_eq!(hoods.walk(&options, "d1", Some(1_500), none).unwrap(), then);
        assert_eq!(hoods.walk(&options, "d1", None, none).unwrap(), now);
    }

    /// The nodes of a walk are nearest first, then by id.
    #[tokio::test(start_paused = true)]
    async fn nodes_are_nearest_first_then_by_id() {
        let nodes = nearest(vec![("b", 2), ("c", 1), ("a", 2), ("d", 1)]);
        assert_eq!(nodes, [("c", 1), ("d", 1), ("a", 2), ("b", 2)]);
    }

    /// Each walk option that does not parse gives the reason.
    #[tokio::test(start_paused = true)]
    async fn an_option_that_does_not_parse_fails_with_the_reason() {
        let fails = |options: Value| parse(&options).unwrap_err();
        assert_eq!(fails(json!({})), "via is not an object");
        assert_eq!(
            fails(json!({ "via": { "cites": { "from": "doc" } } })),
            "via cites has no from and to"
        );
        let via = json!({ "cites": { "from": "doc", "to": "cited" } });
        assert_eq!(
            fails(json!({ "via": via, "hops": 1.5 })),
            "hops is not a whole number"
        );
        assert_eq!(
            fails(json!({ "via": via, "hops": 2, "cap": -1 })),
            "cap is not a whole number"
        );
    }
}
