//! The hood, second form: a read-write lock so calls do not wait on each other, relations
//! named by a declaration and walked either way, rows carried with nodes, a cap, and an as-of
//! time. The fold is called by Events (typed rows, in-place typed crates).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use rannoch_events::StoreRow;
use rusqlite::Connection;
use serde_json::Value;
use tokio::time::Instant;

/// A relation as a hood walks it: its table, the column it goes from and the one it goes to,
/// and the column of its rows' time when it has one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Via {
    pub name: String,
    pub table: String,
    pub from: String,
    pub to: String,
    pub time: Option<String>,
}

/// The columns of a table's row carried with each node that is a key of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Carry {
    pub table: String,
    pub key: String,
    pub columns: Vec<String>,
}

/// What a hood is of.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Shape {
    pub root: String,
    pub via: Vec<Via>,
    pub hops: u32,
    pub cap: Option<usize>,
    pub at: Option<i64>,
    pub carry: Vec<Carry>,
}

type Opener<'a> = &'a dyn Fn() -> Result<Connection, String>;

#[derive(Debug)]
struct Hood {
    key: String,
    shape: Shape,
    depth: HashMap<String, u32>,
    out: HashMap<String, Vec<(usize, String)>>,
    rows: HashMap<String, Vec<Value>>,
    cut: bool,
    /// Milliseconds since the hoods began, at the last call.
    used: AtomicU64,
}

#[derive(Debug)]
struct Kept {
    hoods: HashMap<u64, Hood>,
    by_key: HashMap<String, u64>,
    by_node: HashMap<String, Vec<u64>>,
    watched: HashMap<String, HashMap<String, usize>>,
    next: u64,
    decay: Duration,
    began: Instant,
    seeds: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Folded {
    pub watched: usize,
    pub touched: usize,
    pub folded: usize,
    pub reseeded: usize,
}

#[derive(Debug, Clone)]
pub struct Hoods(Arc<RwLock<Kept>>);

fn text(value: &Value) -> String {
    value.as_str().map_or_else(|| value.to_string(), str::to_owned)
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sql_text(value: rusqlite::types::Value) -> Option<String> {
    match value {
        rusqlite::types::Value::Text(t) => Some(t),
        rusqlite::types::Value::Integer(n) => Some(n.to_string()),
        rusqlite::types::Value::Real(x) => Some(x.to_string()),
        _ => None,
    }
}

impl Hood {
    /// The far nodes of `node` over each via, from the store, as of the hood's time.
    fn edges(&self, conn: &Connection, node: &str) -> Result<Vec<(usize, String)>, String> {
        let mut edges = Vec::new();
        for (v, via) in self.shape.via.iter().enumerate() {
            let timed = via.time.as_ref().zip(self.shape.at);
            let mut sql = format!(
                "SELECT {} FROM {} WHERE {} = ?1",
                quote(&via.to),
                quote(&via.table),
                quote(&via.from)
            );
            // One statement shape either way: with no time, the second parameter is unused.
            match timed {
                Some((time, _)) => sql.push_str(&format!(" AND {} <= ?2", quote(time))),
                None => sql.push_str(" AND ?2 >= 0"),
            }
            let mut st = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
            let at = timed.map_or(0, |(_, at)| at);
            let rows = st.query_map(rusqlite::params![node, at], |r| r.get(0));
            for to in rows.map_err(|e| e.to_string())? {
                if let Some(to) = sql_text(to.map_err(|e| e.to_string())?) {
                    edges.push((v, to));
                }
            }
        }
        Ok(edges)
    }

    /// The carried row of `node`, read from the store when a carry's table holds it.
    fn carry(&mut self, conn: &Connection, node: &str) -> Result<(), String> {
        for carry in &self.shape.carry {
            let columns: Vec<String> = carry.columns.iter().map(|c| quote(c)).collect();
            let sql = format!(
                "SELECT {} FROM {} WHERE {} = ?1",
                columns.join(", "),
                quote(&carry.table),
                quote(&carry.key)
            );
            let mut st = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
            let mut rows = st.query([node]).map_err(|e| e.to_string())?;
            if let Some(r) = rows.next().map_err(|e| e.to_string())? {
                let mut row = Vec::with_capacity(carry.columns.len());
                for i in 0..carry.columns.len() {
                    row.push(match r.get_ref(i).map_err(|e| e.to_string())? {
                        rusqlite::types::ValueRef::Integer(n) => Value::from(n),
                        rusqlite::types::ValueRef::Real(x) => Value::from(x),
                        rusqlite::types::ValueRef::Text(t) => Value::from(String::from_utf8_lossy(t)),
                        _ => Value::Null,
                    });
                }
                self.rows.insert(node.to_owned(), row);
            }
        }
        Ok(())
    }
}

impl Kept {
    fn now(&self) -> u64 {
        u64::try_from(Instant::now().duration_since(self.began).as_millis()).unwrap_or(u64::MAX)
    }

    fn sweep(&mut self) -> usize {
        let (now, decay) = (self.now(), u64::try_from(self.decay.as_millis()).unwrap_or(u64::MAX));
        let idle: Vec<u64> = self
            .hoods
            .iter()
            .filter(|(_, h)| now.saturating_sub(h.used.load(Ordering::Relaxed)) >= decay)
            .map(|(id, _)| *id)
            .collect();
        for id in &idle {
            self.release(*id);
        }
        idle.len()
    }

    fn unindex(&mut self, id: u64) {
        let Some(hood) = self.hoods.get(&id) else { return };
        for node in hood.depth.keys() {
            if let Some(ids) = self.by_node.get_mut(node) {
                ids.retain(|i| *i != id);
                if ids.is_empty() {
                    self.by_node.remove(node);
                }
            }
        }
    }

    fn release(&mut self, id: u64) {
        self.unindex(id);
        let Some(hood) = self.hoods.remove(&id) else { return };
        self.by_key.remove(&hood.key);
        for via in &hood.shape.via {
            if let Some(froms) = self.watched.get_mut(&via.table) {
                if let Some(n) = froms.get_mut(&via.from) {
                    *n -= 1;
                    if *n == 0 {
                        froms.remove(&via.from);
                    }
                }
                if froms.is_empty() {
                    self.watched.remove(&via.table);
                }
            }
        }
    }

    /// Reads hood `id` whole from the store: level by level, each level's nodes in id order, up
    /// to its cap.
    fn seed(&mut self, id: u64, conn: &Connection) -> Result<(), String> {
        self.unindex(id);
        self.seeds += 1;
        let Some(hood) = self.hoods.get_mut(&id) else { return Ok(()) };
        hood.depth.clear();
        hood.out.clear();
        hood.rows.clear();
        hood.cut = false;
        let root = hood.shape.root.clone();
        hood.depth.insert(root.clone(), 0);
        hood.carry(conn, &root)?;
        let cap = hood.shape.cap.unwrap_or(usize::MAX);
        let mut level: BTreeSet<String> = BTreeSet::from([root]);
        'levels: for d in 0..hood.shape.hops {
            let mut next = BTreeSet::new();
            for node in &level {
                let edges = hood.edges(conn, node)?;
                for (_, to) in &edges {
                    if !hood.depth.contains_key(to) {
                        next.insert(to.clone());
                    }
                }
                hood.out.insert(node.clone(), edges);
            }
            for to in &next {
                // The root does not count against the cap.
                if hood.depth.len() > cap {
                    hood.cut = true;
                    break 'levels;
                }
                hood.depth.insert(to.clone(), d + 1);
                hood.carry(conn, to)?;
            }
            level = next;
        }
        if hood.cut {
            // Edges to nodes the cap left out are not held.
            let depth = &hood.depth;
            for edges in hood.out.values_mut() {
                edges.retain(|(_, to)| depth.contains_key(to));
            }
            let held: Vec<String> = hood.out.keys().filter(|n| !depth.contains_key(*n)).cloned().collect();
            for n in held {
                hood.out.remove(&n);
            }
        }
        let nodes: Vec<String> = hood.depth.keys().cloned().collect();
        for node in nodes {
            self.by_node.entry(node).or_default().push(id);
        }
        Ok(())
    }
}

impl Hoods {
    pub fn new(decay: Duration) -> Self {
        Self(Arc::new(RwLock::new(Kept {
            hoods: HashMap::new(),
            by_key: HashMap::new(),
            by_node: HashMap::new(),
            watched: HashMap::new(),
            next: 0,
            decay,
            began: Instant::now(),
            seeds: 0,
        })))
    }

    fn read(&self) -> RwLockReadGuard<'_, Kept> {
        self.0.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Kept> {
        self.0.write().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn open(&self, shape: &Shape, open: Opener<'_>) -> Result<u64, String> {
        let mut guard = self.write();
        let kept = &mut *guard;
        kept.sweep();
        let key = format!("{shape:?}");
        let now = kept.now();
        if let Some(id) = kept.by_key.get(&key).copied() {
            if let Some(hood) = kept.hoods.get(&id) {
                hood.used.store(now, Ordering::Relaxed);
            }
            return Ok(id);
        }
        let id = kept.next;
        kept.next += 1;
        let hood = Hood {
            key: key.clone(),
            shape: shape.clone(),
            depth: HashMap::new(),
            out: HashMap::new(),
            rows: HashMap::new(),
            cut: false,
            used: AtomicU64::new(now),
        };
        kept.hoods.insert(id, hood);
        kept.by_key.insert(key, id);
        for v in &shape.via {
            *kept.watched.entry(v.table.clone()).or_default().entry(v.from.clone()).or_default() += 1;
        }
        kept.seed(id, &open()?)?;
        Ok(id)
    }

    /// The far nodes of `node` over the relation named `via`, with the row each carries; `None`
    /// when the hood is gone or the node is not in it. Reads no store, and takes only the read
    /// lock.
    pub fn over<R>(
        &self,
        id: u64,
        node: &str,
        via: &str,
        mut each: impl FnMut(&str, u32, Option<&[Value]>) -> Option<R>,
    ) -> Option<Vec<R>> {
        let kept = self.read();
        let hood = kept.hoods.get(&id)?;
        hood.used.store(kept.now(), Ordering::Relaxed);
        hood.depth.get(node)?;
        let v = hood.shape.via.iter().position(|x| x.name == via)?;
        let mut out = Vec::new();
        for (ev, to) in hood.out.get(node).into_iter().flatten() {
            if *ev == v {
                let depth = hood.depth.get(to).copied().unwrap_or(u32::MAX);
                if let Some(r) = each(to, depth, hood.rows.get(to).map(Vec::as_slice)) {
                    out.push(r);
                }
            }
        }
        Some(out)
    }

    /// The nodes `node` reaches inside the hood in at most `hops`, over every relation.
    pub fn reach(&self, id: u64, node: &str, hops: u32) -> Option<usize> {
        let kept = self.read();
        let hood = kept.hoods.get(&id)?;
        hood.used.store(kept.now(), Ordering::Relaxed);
        hood.depth.get(node)?;
        let mut seen: HashMap<&str, u32> = HashMap::from([(node, 0)]);
        let mut queue = std::collections::VecDeque::from([(node, 0u32)]);
        while let Some((n, d)) = queue.pop_front() {
            if d >= hops {
                continue;
            }
            for (_, to) in hood.out.get(n).into_iter().flatten() {
                if !seen.contains_key(to.as_str()) {
                    seen.insert(to.as_str(), d + 1);
                    queue.push_back((to.as_str(), d + 1));
                }
            }
        }
        Some(seen.len() - 1)
    }

    pub fn nodes(&self, id: u64) -> Option<(BTreeMap<String, u32>, bool)> {
        let kept = self.read();
        let hood = kept.hoods.get(&id)?;
        hood.used.store(kept.now(), Ordering::Relaxed);
        Some((hood.depth.iter().map(|(n, d)| (n.clone(), *d)).collect(), hood.cut))
    }

    pub fn seeds(&self) -> u64 {
        self.read().seeds
    }

    pub fn sweep(&self) -> usize {
        self.write().sweep()
    }

    /// Folds `rows` into the hoods they touch. A hood the cap cut is read again whole.
    pub fn fold(&self, rows: &[&StoreRow], open: Opener<'_>) -> Result<Folded, String> {
        let mut done = Folded::default();
        // Most batches touch nothing: decide that under the read lock.
        let hits = {
            let kept = self.read();
            if kept.hoods.is_empty() {
                return Ok(done);
            }
            let mut hits: Vec<(u64, usize, String, String)> = Vec::new();
            for stored in rows {
                let StoreRow::Store { table, row } = *stored;
                let Some(froms) = kept.watched.get(table) else { continue };
                done.watched += 1;
                let mut touched = false;
                for column in froms.keys() {
                    let Some(value) = row.get(column) else { continue };
                    let owned;
                    let node = match value.as_str() {
                        Some(node) => node,
                        None => {
                            owned = value.to_string();
                            owned.as_str()
                        }
                    };
                    let Some(ids) = kept.by_node.get(node) else { continue };
                    touched = true;
                    for id in ids {
                        let Some(hood) = kept.hoods.get(id) else { continue };
                        if hood.depth.get(node).is_none_or(|d| *d >= hood.shape.hops) {
                            continue;
                        }
                        for (v, via) in hood.shape.via.iter().enumerate() {
                            if via.table != *table || via.from != *column {
                                continue;
                            }
                            // A row written after the hood's time is not in it.
                            let late = via.time.as_ref().zip(hood.shape.at).is_some_and(|(time, at)| {
                                row.get(time).and_then(Value::as_i64).is_none_or(|t| t > at)
                            });
                            if late {
                                continue;
                            }
                            if let Some(to) = row.get(&via.to) {
                                hits.push((*id, v, node.to_owned(), text(to)));
                            }
                        }
                    }
                }
                done.touched += usize::from(touched);
            }
            hits
        };
        if hits.is_empty() {
            return Ok(done);
        }
        let mut guard = self.write();
        let kept = &mut *guard;
        let mut conn: Option<Connection> = None;
        let mut reseed: BTreeSet<u64> = BTreeSet::new();
        for (id, v, node, to) in hits {
            let Some(hood) = kept.hoods.get_mut(&id) else { continue };
            let Some(d) = hood.depth.get(&node).copied() else { continue };
            if d >= hood.shape.hops {
                continue;
            }
            if hood.out.get(&node).is_some_and(|e| e.iter().any(|(ev, eto)| *ev == v && *eto == to)) {
                continue;
            }
            done.folded += 1;
            if hood.cut {
                reseed.insert(id);
                continue;
            }
            hood.out.entry(node).or_default().push((v, to.clone()));
            let nd = d + 1;
            let known = hood.depth.get(&to).copied();
            if known.is_none_or(|have| have > nd) {
                // A new node, or a nearer way to one: read from it on, from the store.
                if conn.is_none() {
                    conn = Some(open()?);
                }
                let Some(conn) = conn.as_ref() else { continue };
                let mut level = vec![(to, nd)];
                while let Some((n, nd)) = level.pop() {
                    if hood.depth.get(&n).is_some_and(|have| *have <= nd) {
                        continue;
                    }
                    if !hood.depth.contains_key(&n) {
                        kept.by_node.entry(n.clone()).or_default().push(id);
                        hood.carry(conn, &n)?;
                    }
                    hood.depth.insert(n.clone(), nd);
                    if hood.shape.cap.is_some_and(|cap| hood.depth.len() > cap + 1) {
                        reseed.insert(id);
                        break;
                    }
                    if nd < hood.shape.hops {
                        if !hood.out.contains_key(&n) {
                            let edges = hood.edges(conn, &n)?;
                            hood.out.insert(n.clone(), edges);
                        }
                        for (_, far) in &hood.out[&n] {
                            level.push((far.clone(), nd + 1));
                        }
                    }
                }
            }
        }
        for id in reseed {
            if conn.is_none() {
                conn = Some(open()?);
            }
            if let Some(conn) = conn.as_ref() {
                kept.seed(id, conn)?;
                done.reseeded += 1;
            }
        }
        Ok(done)
    }
}

/// One declared relation.
#[derive(Debug, Clone)]
pub struct Relation {
    pub name: String,
    pub table: String,
    pub from: String,
    pub to: String,
    pub time: Option<String>,
    /// Whether it is walked backwards too.
    pub back: bool,
}

/// The relations an app declares once.
#[derive(Debug, Clone, Default)]
pub struct Declaration(pub Vec<Relation>);

impl Declaration {
    pub fn parse(json: &Value) -> Self {
        let relations = json["relations"].as_object().into_iter().flatten().map(|(name, r)| Relation {
            name: name.clone(),
            table: r["table"].as_str().unwrap_or(name).to_owned(),
            from: r["from"].as_str().unwrap_or_default().to_owned(),
            to: r["to"].as_str().unwrap_or_default().to_owned(),
            time: r["time"].as_str().map(str::to_owned),
            back: r["back"].as_bool().unwrap_or(false),
        });
        Self(relations.collect())
    }

    /// Each relation with no index leading with the column it is walked from.
    pub fn check(&self, conn: &Connection) -> Result<Vec<String>, String> {
        let leads = |table: &str| -> Result<BTreeSet<String>, String> {
            let mut leads = BTreeSet::new();
            let mut list = conn
                .prepare(&format!("PRAGMA index_list({})", quote(table)))
                .map_err(|e| e.to_string())?;
            let names: Vec<String> = list
                .query_map([], |r| r.get(1))
                .map_err(|e| e.to_string())?
                .filter_map(Result::ok)
                .collect();
            for name in names {
                let mut info = conn
                    .prepare(&format!("PRAGMA index_info({})", quote(&name)))
                    .map_err(|e| e.to_string())?;
                let first: Option<String> = info
                    .query_map([], |r| r.get(2))
                    .map_err(|e| e.to_string())?
                    .filter_map(Result::ok)
                    .next();
                leads.extend(first);
            }
            Ok(leads)
        };
        let mut errors = Vec::new();
        for r in &self.0 {
            let leads = leads(&r.table)?;
            if !leads.contains(&r.from) {
                errors.push(format!("{}: no index on {} leads with {}", r.name, r.table, r.from));
            }
            if r.back && !leads.contains(&r.to) {
                errors.push(format!("{}<-: no index on {} leads with {}", r.name, r.table, r.to));
            }
        }
        Ok(errors)
    }

    /// The relations `names` name, each as a via; `name<-` walks it backwards.
    pub fn via(&self, names: &[&str]) -> Result<Vec<Via>, String> {
        names
            .iter()
            .map(|name| {
                let (plain, back) = name.strip_suffix("<-").map_or((*name, false), |n| (n, true));
                let r = self.0.iter().find(|r| r.name == plain).ok_or(format!("no relation {plain}"))?;
                if back && !r.back {
                    return Err(format!("{plain} is not declared to be walked backwards"));
                }
                let (from, to) = if back { (&r.to, &r.from) } else { (&r.from, &r.to) };
                Ok(Via {
                    name: (*name).to_owned(),
                    table: r.table.clone(),
                    from: from.clone(),
                    to: to.clone(),
                    time: r.time.clone(),
                })
            })
            .collect()
    }
}
