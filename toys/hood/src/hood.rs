//! The hood under test: a root's neighbourhood held in memory as nodes and edges, read by any
//! number of calls, changed by folding in the store rows that touch it, and released when no
//! call has used it for the decay time.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rannoch_core::{Append, Error, Event, Status};
use rannoch_events::{StoreRow, Writes};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::Value;
use tokio::time::Instant;
use uuid::Uuid;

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
    watched: HashMap<String, usize>,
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
                if let Some(n) = self.watched.get_mut(&via.table) {
                    *n -= 1;
                    if *n == 0 {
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
            *kept.watched.entry(v.table.clone()).or_default() += 1;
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

    /// Looks at each item where it lies and returns, parsed, only the rows that will change a
    /// hood: a row into a table a hood walks, from a node inside that hood's last hop. With it,
    /// the id the next hood will get, and how many rows a hood's table took and a hood's node
    /// touched.
    pub fn sift<'v>(&self, items: impl Iterator<Item = &'v Value>) -> (Vec<StoreRow>, u64, Folded) {
        let mut kept = self.lock();
        kept.sweep();
        let (mut rows, mut seen) = (Vec::new(), Folded::default());
        if kept.hoods.is_empty() {
            return (rows, kept.next, seen);
        }
        for item in items {
            let store = &item["store"];
            let Some(table) = store["table"].as_str() else { continue };
            if !kept.watched.contains_key(table) {
                continue;
            }
            seen.watched += 1;
            let Some(row) = store["row"].as_object() else { continue };
            let (mut touched, mut changes) = (false, false);
            for (column, value) in row {
                let owned;
                let node = match value.as_str() {
                    Some(node) => node,
                    None => {
                        owned = value.to_string();
                        owned.as_str()
                    }
                };
                let Some(ids) = kept.by_node.get(node) else { continue };
                for id in ids {
                    let Some(hood) = kept.hoods.get(id) else { continue };
                    let walks = hood.via.iter().any(|v| v.table == table && v.from == *column);
                    if walks {
                        touched = true;
                        changes |= hood.depth.get(node).is_some_and(|d| *d < hood.hops);
                    }
                }
            }
            seen.touched += usize::from(touched);
            if changes && let Ok(parsed) = StoreRow::deserialize(item) {
                rows.push(parsed);
            }
        }
        (rows, kept.next, seen)
    }

    /// Releases every hood seeded since the next id was `mark`; how many.
    pub fn release_since(&self, mark: u64) -> usize {
        let mut kept = self.lock();
        let late: Vec<u64> = kept.hoods.keys().filter(|id| **id >= mark).copied().collect();
        kept.release(&late)
    }

    /// Folds `rows` into the hoods they touch.
    pub fn fold(&self, rows: &[StoreRow], open: Opener<'_>) -> Result<Folded, String> {
        let mut guard = self.lock();
        let kept = &mut *guard;
        kept.sweep();
        let mut done = Folded::default();
        if kept.hoods.is_empty() {
            return Ok(done);
        }
        for StoreRow::Store { table, row } in rows {
            if !kept.watched.contains_key(table) {
                continue;
            }
            done.watched += 1;
            let mut touched = false;
            let mut changed = false;
            // Each (hood, via) that walks this table from a node the row names.
            let mut hits: Vec<(u64, usize, String, String)> = Vec::new();
            for (column, value) in row {
                let node = text(value);
                let Some(ids) = kept.by_node.get(&node) else { continue };
                for id in ids {
                    let Some(hood) = kept.hoods.get(id) else { continue };
                    for (v, via) in hood.via.iter().enumerate() {
                        if via.table == *table && via.from == *column {
                            if let Some(to) = row.get(&via.to) {
                                hits.push((*id, v, node.clone(), text(to)));
                            }
                        }
                    }
                }
            }
            for (id, v, node, to) in hits {
                touched = true;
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

/// Time the wrapper spent outside the inner append, and the 2s it looked at.
pub static NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static ROWS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The app's append, with each batch's store rows folded into the hoods they touch once it
/// commits. With no hood warm it reads nothing of the batch.
#[derive(Debug)]
pub struct Folding<A> {
    append: A,
    writes: Writes,
    hoods: Hoods,
    open: fn() -> Result<Connection, String>,
}

impl<A> Folding<A> {
    pub fn new(append: A, writes: Writes, hoods: Hoods, open: fn() -> Result<Connection, String>) -> Self {
        Self {
            append,
            writes,
            hoods,
            open,
        }
    }
}

impl<T, D, A: Append<T, D>> Append<T, D> for Folding<A> {
    fn append(&self, batch: &[Event<T, D>]) -> Result<Vec<Event<T, D>>, Error> {
        if self.hoods.none() {
            return self.append.append(batch);
        }
        // The rows of each 2, looked at where they lie, before the append takes them.
        let looked = std::time::Instant::now();
        let n = batch.iter().filter(|e| e.status == Status::Processed).count() as u64;
        let (rows, mark, _) = {
            let held = self.writes.lock().unwrap_or_else(PoisonError::into_inner);
            let twos = batch.iter().filter(|e| e.status == Status::Processed);
            let items = twos.filter_map(|e| held.get(&e.source?)).flatten();
            self.hoods.sift(items)
        };
        let mut spent = looked.elapsed();
        let replies = self.append.append(batch)?;
        // A hood seeded since the look may have read the store before these rows were in it.
        let folding = std::time::Instant::now();
        self.hoods.release_since(mark);
        if !rows.is_empty()
            && let Err(e) = self.hoods.fold(&rows, &self.open)
        {
            eprintln!("fold failed: {e}");
        }
        spent += folding.elapsed();
        NANOS.fetch_add(u64::try_from(spent.as_nanos()).unwrap_or(u64::MAX), std::sync::atomic::Ordering::Relaxed);
        ROWS.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        Ok(replies)
    }
}

#[cfg(test)]
mod tests {
    use super::{Hoods, Via};
    use rannoch_events::StoreRow;
    use rusqlite::Connection;
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::advance;

    const DB: &str = "file:hoodtest?mode=memory&cache=shared";

    fn open() -> Result<Connection, String> {
        Connection::open(DB).map_err(|e| e.to_string())
    }

    fn setup() -> Connection {
        let conn = open().unwrap();
        conn.execute_batch(
            "DROP TABLE IF EXISTS cites; CREATE TABLE cites (doc TEXT, cited TEXT);
             INSERT INTO cites VALUES ('a','b'),('b','c'),('c','d');",
        )
        .unwrap();
        conn
    }

    fn via() -> Vec<Via> {
        vec![Via::new("cites", "doc", "cited")]
    }

    fn rows(n: usize) -> Vec<StoreRow> {
        (0..n)
            .map(|i| {
                serde_json::from_value(json!({"store": {"table": "cites",
                    "row": {"doc": format!("x{i}"), "cited": "y"}}}))
                .unwrap()
            })
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn h7_decay() {
        let _conn = setup();
        let hoods = Hoods::new(Duration::from_secs(30));

        // a. Opened, then 31 s with no call: released.
        let id = hoods.open("a", &via(), 2, &open).unwrap();
        assert_eq!(hoods.reach(id, "a", 2).unwrap().len(), 2);
        advance(Duration::from_secs(31)).await;
        assert!(hoods.none(), "a: idle 31 s, still warm");
        assert!(hoods.reach(id, "a", 2).is_none(), "d: a call on a released hood answered");

        // b. A call at 29 s, then another 29 s: still warm. Then 31 s: released.
        let id = hoods.open("a", &via(), 2, &open).unwrap();
        advance(Duration::from_secs(29)).await;
        assert!(hoods.reach(id, "a", 2).is_some());
        advance(Duration::from_secs(29)).await;
        assert!(!hoods.none(), "b: released 29 s after a call");
        assert!(hoods.reach(id, "b", 1).is_some());
        advance(Duration::from_secs(31)).await;
        assert!(hoods.none(), "b: idle 31 s, still warm");

        // c. Nothing of it is indexed, and a batch folds nothing.
        let (seeds, _, indexed) = hoods.counts();
        assert_eq!((seeds, indexed), (2, 0), "c: seeds and index entries");
        let folded = hoods.fold(&rows(100), &open).unwrap();
        assert_eq!((folded.watched, folded.touched, folded.folded), (0, 0, 0));

        // d. Opening it again seeds it again.
        let again = hoods.open("a", &via(), 2, &open).unwrap();
        assert_ne!(again, id);
        assert_eq!(hoods.counts().0, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn h7_keeper_releases_with_no_call() {
        let _conn = setup();
        let hoods = Hoods::new(Duration::from_secs(30));
        let keeper = hoods.keeper();
        hoods.open("a", &via(), 2, &open).unwrap();
        assert_eq!(hoods.counts().2, 3);
        tokio::time::sleep(Duration::from_secs(40)).await;
        // counts() does not sweep: only the keeper can have released it.
        assert_eq!(hoods.counts().2, 0, "the keeper did not release the idle hood");
        keeper.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn r6_a_hood_seeded_in_the_window_is_released() {
        let _conn = setup();
        let hoods = Hoods::new(Duration::from_secs(30));
        let early = hoods.open("a", &via(), 2, &open).unwrap();
        let items = [json!({"store": {"table": "cites", "row": {"doc": "a", "cited": "m"}}}),
            json!({"store": {"table": "cites", "row": {"doc": "zz", "cited": "m"}}}),
            json!({"store": {"table": "nope", "row": {"doc": "a", "cited": "m"}}})];
        let (rows, mark, seen) = hoods.sift(items.iter());
        assert_eq!((rows.len(), seen.watched, seen.touched), (1, 2, 1));
        // A hood opened after the look, before the commit.
        let late = hoods.open("b", &via(), 2, &open).unwrap();
        assert_eq!(hoods.release_since(mark), 1);
        assert!(hoods.reach(late, "b", 1).is_none(), "the late hood was kept");
        assert!(hoods.reach(early, "a", 1).is_some(), "the early hood was released");
    }

    #[tokio::test(start_paused = true)]
    async fn fold_rules() {
        let conn = setup();
        let hoods = Hoods::new(Duration::from_secs(30));
        let id = hoods.open("a", &via(), 2, &open).unwrap();
        let row = |doc: &str, cited: &str| -> StoreRow {
            serde_json::from_value(json!({"store": {"table": "cites",
                "row": {"doc": doc, "cited": cited}}}))
            .unwrap()
        };
        // From a node in no hood: touched nothing.
        let f = hoods.fold(&[row("z", "q")], &open).unwrap();
        assert_eq!((f.watched, f.touched, f.folded), (1, 0, 0));
        // From the last hop (c is at hop 2): touched, not folded.
        let f = hoods.fold(&[row("c", "e")], &open).unwrap();
        assert_eq!((f.watched, f.touched, f.folded), (1, 1, 0));
        assert!(!hoods.nodes(id).unwrap().contains_key("e"));
        // From inside: folded, and the far node's own edges join from the store.
        conn.execute_batch("INSERT INTO cites VALUES ('a','m'),('m','n')").unwrap();
        let f = hoods.fold(&[row("a", "m")], &open).unwrap();
        assert_eq!(f.folded, 1);
        let nodes = hoods.nodes(id).unwrap();
        assert_eq!((nodes.get("m"), nodes.get("n")), (Some(&1), Some(&2)));
        // The same row again changes nothing.
        let f = hoods.fold(&[row("a", "m")], &open).unwrap();
        assert_eq!((f.touched, f.folded), (1, 0));
    }
}
