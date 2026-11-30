//! The hood under test: a root's neighbourhood held in memory as nodes and edges, read by any
//! number of calls, changed by folding in the store rows that touch it, and released when no
//! call has used it for the decay time. Copied from toys/hood without its append wrapper and
//! its tests: here Events calls the fold.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rannoch_events::StoreRow;
use rusqlite::Connection;
use serde_json::Value;
use tokio::time::Instant;

/// A table a hood walks: its name, the column it goes from and the one it goes to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Via {
    pub table: String,
    pub from: String,
    pub to: String,
}

impl Via {
    pub fn new(table: &str, from: &str, to: &str) -> Self {
        Self {
            table: table.to_owned(),
            from: from.to_owned(),
            to: to.to_owned(),
        }
    }
}

type Opener<'a> = &'a dyn Fn() -> Result<Connection, String>;

#[derive(Debug)]
struct Hood {
    key: String,
    via: Vec<Via>,
    hops: u32,
    /// Each node with its hop count.
    depth: HashMap<String, u32>,
    /// The edges out of each node inside the last hop: the via's index and the far node.
    out: HashMap<String, Vec<(usize, String)>>,
    used: Instant,
}

#[derive(Debug, Default)]
struct Kept {
    hoods: HashMap<u64, Hood>,
    by_key: HashMap<String, u64>,
    /// The hoods each node is in.
    by_node: HashMap<String, Vec<u64>>,
    /// How many hoods walk each table.
    /// For each table a hood walks, the columns hoods walk it from, with how many do.
    watched: HashMap<String, HashMap<String, usize>>,
    next: u64,
    decay: Duration,
    /// Counters the toy reads.
    seeds: u64,
    reads: u64,
}

/// What one batch's fold did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Folded {
    /// Rows whose table a hood walks.
    pub watched: usize,
    /// Rows whose from-node is in a hood.
    pub touched: usize,
    /// Rows that changed a hood.
    pub folded: usize,
}

/// The warm hoods.
#[derive(Debug, Clone)]
pub struct Hoods(Arc<Mutex<Kept>>);

fn text(value: &Value) -> String {
    value.as_str().map_or_else(|| value.to_string(), str::to_owned)
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl Kept {
    /// Releases every hood idle for the decay time, with its index entries.
    fn sweep(&mut self) -> usize {
        let now = Instant::now();
        let idle: Vec<u64> = self
            .hoods
            .iter()
            .filter(|(_, h)| now.duration_since(h.used) >= self.decay)
            .map(|(id, _)| *id)
            .collect();
        self.release(&idle)
    }

    /// Releases the hoods `ids`, with their index entries; how many.
    fn release(&mut self, ids: &[u64]) -> usize {
        let idle = ids;
        for id in idle {
            let Some(hood) = self.hoods.remove(id) else { continue };
            self.by_key.remove(&hood.key);
            for node in hood.depth.keys() {
                if let Some(ids) = self.by_node.get_mut(node) {
                    ids.retain(|i| i != id);
                    if ids.is_empty() {
                        self.by_node.remove(node);
                    }
                }
            }
            for via in &hood.via {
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
        idle.len()
    }

    /// Walks on from `queue`'s nodes, each at its hop count, reading from the store the edges of
    /// each node inside the last hop that the hood does not hold yet.
    fn expand(&mut self, id: u64, mut queue: VecDeque<(String, u32)>, open: Opener<'_>) -> Result<(), String> {
        let mut conn: Option<Connection> = None;
        let Some(hood) = self.hoods.get_mut(&id) else { return Ok(()) };
        while let Some((node, d)) = queue.pop_front() {
            if d >= hood.hops || hood.depth.get(&node).is_some_and(|have| *have < d) {
                continue;
            }
            if !hood.out.contains_key(&node) {
                if conn.is_none() {
                    conn = Some(open()?);
                }
                let Some(conn) = conn.as_ref() else { continue };
                self.reads += 1;
                let mut edges = Vec::new();
                for (v, via) in hood.via.iter().enumerate() {
                    let sql = format!(
                        "SELECT {} FROM {} WHERE {} = ?1",
                        quote(&via.to),
                        quote(&via.table),
                        quote(&via.from)
                    );
                    let mut st = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
                    let rows = st
                        .query_map([&node], |r| r.get::<_, rusqlite::types::Value>(0))
                        .map_err(|e| e.to_string())?;
                    for to in rows {
                        let to = match to.map_err(|e| e.to_string())? {
                            rusqlite::types::Value::Text(t) => t,
                            rusqlite::types::Value::Integer(n) => n.to_string(),
                            rusqlite::types::Value::Real(x) => x.to_string(),
                            _ => continue,
                        };
                        edges.push((v, to));
                    }
                }
                hood.out.insert(node.clone(), edges);
            }
            let far: Vec<String> = hood.out[&node].iter().map(|(_, to)| to.clone()).collect();
            for to in far {
                let nd = d + 1;
                match hood.depth.get(&to) {
                    Some(have) if *have <= nd => {}
                    known => {
                        if known.is_none() {
                            self.by_node.entry(to.clone()).or_default().push(id);
                        }
                        hood.depth.insert(to.clone(), nd);
                        queue.push_back((to, nd));
                    }
                }
            }
        }
        Ok(())
    }
}

impl Hoods {
    pub fn new(decay: Duration) -> Self {
        Self(Arc::new(Mutex::new(Kept {
            decay,
            ..Kept::default()
        })))
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The hood of `root` over `via` to `hops`: the warm one, or one seeded from the store.
    pub fn open(&self, root: &str, via: &[Via], hops: u32, open: Opener<'_>) -> Result<u64, String> {
        let mut guard = self.lock();
        let kept = &mut *guard;
        kept.sweep();
        let key = format!("{root}\u{0}{via:?}\u{0}{hops}");
        if let Some(id) = kept.by_key.get(&key).copied() {
            if let Some(hood) = kept.hoods.get_mut(&id) {
                hood.used = Instant::now();
            }
            return Ok(id);
        }
        let id = kept.next;
        kept.next += 1;
        kept.seeds += 1;
        let hood = Hood {
            key: key.clone(),
            via: via.to_vec(),
            hops,
            depth: HashMap::from([(root.to_owned(), 0)]),
            out: HashMap::new(),
            used: Instant::now(),
        };
        kept.hoods.insert(id, hood);
        kept.by_key.insert(key, id);
        kept.by_node.entry(root.to_owned()).or_default().push(id);
        for v in via {
            *kept.watched.entry(v.table.clone()).or_default().entry(v.from.clone()).or_default() += 1;
        }
        kept.expand(id, VecDeque::from([(root.to_owned(), 0)]), open)?;
        Ok(id)
    }

    /// The nodes `node` reaches inside hood `id` in at most `hops`, nearest first, each with its
    /// hops from `node`; `None` when the hood is gone or `node` is not in it. Reads no store.
    pub fn reach(&self, id: u64, node: &str, hops: u32) -> Option<Vec<(String, u32)>> {
        let mut kept = self.lock();
        kept.sweep();
        let hood = kept.hoods.get_mut(&id)?;
        hood.used = Instant::now();
        hood.depth.get(node)?;
        let mut seen: HashMap<&str, u32> = HashMap::from([(node, 0)]);
        let mut order = Vec::new();
        let mut queue = VecDeque::from([(node, 0u32)]);
        while let Some((n, d)) = queue.pop_front() {
            if d >= hops {
                continue;
            }
            for (_, to) in hood.out.get(n).into_iter().flatten() {
                if !seen.contains_key(to.as_str()) {
                    seen.insert(to.as_str(), d + 1);
                    order.push((to.clone(), d + 1));
                    queue.push_back((to.as_str(), d + 1));
                }
            }
        }
        Some(order)
    }

    /// Every node of hood `id` with its hop count; `None` when it is gone. Counts as a call.
    pub fn nodes(&self, id: u64) -> Option<BTreeMap<String, u32>> {
        let mut kept = self.lock();
        kept.sweep();
        let hood = kept.hoods.get_mut(&id)?;
        hood.used = Instant::now();
        Some(hood.depth.iter().map(|(n, d)| (n.clone(), *d)).collect())
    }

    /// Whether no hood is warm, releasing the idle ones first.
    pub fn none(&self) -> bool {
        let mut kept = self.lock();
        kept.sweep();
        kept.hoods.is_empty()
    }

    /// Releases the idle hoods; how many.
    pub fn sweep(&self) -> usize {
        self.lock().sweep()
    }

    /// How many hoods were seeded, how many nodes' edges were read from the store, and how many
    /// node index entries are held.
    pub fn counts(&self) -> (u64, u64, usize) {
        let kept = self.lock();
        (kept.seeds, kept.reads, kept.by_node.len())
    }

    /// Folds `rows` into the hoods they touch.
    pub fn fold(&self, rows: &[&StoreRow], open: Opener<'_>) -> Result<Folded, String> {
        let mut guard = self.lock();
        let kept = &mut *guard;
        kept.sweep();
        let mut done = Folded::default();
        if kept.hoods.is_empty() {
            return Ok(done);
        }
        for stored in rows {
            let StoreRow::Store { table, row } = *stored;
            let Some(froms) = kept.watched.get(table) else { continue };
            done.watched += 1;
            let mut touched = false;
            let mut changed = false;
            // Each (hood, via) that walks this table from a node the row names, inside its last
            // hop. Only a column some hood walks from is looked up.
            let mut hits: Vec<(u64, usize, String, String)> = Vec::new();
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
                    if hood.depth.get(node).is_none_or(|d| *d >= hood.hops) {
                        continue;
                    }
                    for (v, via) in hood.via.iter().enumerate() {
                        if via.table == *table && via.from == *column {
                            if let Some(to) = row.get(&via.to) {
                                hits.push((*id, v, node.to_owned(), text(to)));
                            }
                        }
                    }
                }
            }
            for (id, v, node, to) in hits {
                let Some(hood) = kept.hoods.get_mut(&id) else { continue };
                let d = hood.depth[&node];
                if d >= hood.hops {
                    continue;
                }
                let edges = hood.out.entry(node).or_default();
                if edges.iter().any(|(ev, eto)| *ev == v && *eto == to) {
                    continue;
                }
                edges.push((v, to.clone()));
                changed = true;
                let nd = d + 1;
                let known = hood.depth.get(&to).copied();
                if known.is_none_or(|have| have > nd) {
                    hood.depth.insert(to.clone(), nd);
                    if known.is_none() {
                        kept.by_node.entry(to.clone()).or_default().push(id);
                    }
                    kept.expand(id, VecDeque::from([(to, nd)]), open)?;
                }
            }
            done.touched += usize::from(touched);
            done.folded += usize::from(changed);
        }
        Ok(done)
    }

    /// A task that releases idle hoods four times each decay time.
    pub fn keeper(&self) -> tokio::task::JoinHandle<()> {
        let hoods = self.clone();
        let every = self.lock().decay / 4;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                hoods.sweep();
            }
        })
    }
}
