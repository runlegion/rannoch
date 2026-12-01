//! Toy: kinds at each end of a relation, and one cluster held once under many perspectives.
//! Predictions were emitted to legion's uncertainty engine before this ran (predictions.tsv,
//! prediction-ids.tsv). The graph is generated: three kinds whose keys are the same numbers.
//! It uses no rannoch crate: what is under test is the shape of what is held in memory.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::Connection;

/// Counts live heap bytes, so memory is measured exactly.
struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);

#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const B: usize = 20_000;
const C: usize = 5_000;

/// A declared relation: its table, its columns, and the kind at each end.
#[derive(Debug, Clone)]
struct Rel {
    name: &'static str,
    table: &'static str,
    from: &'static str,
    to: &'static str,
    from_kind: &'static str,
    to_kind: &'static str,
}

fn declared() -> Vec<Rel> {
    vec![
        Rel { name: "holds", table: "holds", from: "a_id", to: "b_id", from_kind: "a", to_kind: "b" },
        Rel { name: "uses", table: "uses", from: "b_id", to: "c_id", from_kind: "b", to_kind: "c" },
        Rel { name: "links", table: "links", from: "src", to: "dst", from_kind: "c", to_kind: "c" },
    ]
}

fn kind_table(kind: &str) -> &'static str {
    match kind {
        "a" => "as_",
        "b" => "bs",
        _ => "cs",
    }
}

fn generate(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE as_ (id TEXT PRIMARY KEY); CREATE TABLE bs (id TEXT PRIMARY KEY);
         CREATE TABLE cs (id TEXT PRIMARY KEY);
         CREATE TABLE holds (a_id TEXT, b_id TEXT, PRIMARY KEY (a_id, b_id));
         CREATE INDEX holds_b ON holds (b_id);
         CREATE TABLE uses (b_id TEXT, c_id TEXT, PRIMARY KEY (b_id, c_id));
         CREATE INDEX uses_c ON uses (c_id);
         CREATE TABLE links (src TEXT, dst TEXT, PRIMARY KEY (src, dst));
         CREATE INDEX links_dst ON links (dst);",
    )?;
    let tx = conn.unchecked_transaction()?;
    for a in 1..=10 {
        tx.execute("INSERT INTO as_ VALUES (?1)", [a.to_string()])?;
    }
    for b in 1..=B {
        tx.execute("INSERT INTO bs VALUES (?1)", [b.to_string()])?;
        tx.execute("INSERT INTO holds VALUES ('1', ?1)", [b.to_string()])?;
        for c in [b % C + 1, (b * 7) % C + 1, (b * 13) % C + 1] {
            tx.execute("INSERT OR IGNORE INTO uses VALUES (?1, ?2)", [b.to_string(), c.to_string()])?;
        }
    }
    for c in 1..=C {
        tx.execute("INSERT INTO cs VALUES (?1)", [c.to_string()])?;
        for d in [(c * 3) % C + 1, (c * 11) % C + 1] {
            tx.execute("INSERT OR IGNORE INTO links VALUES (?1, ?2)", [c.to_string(), d.to_string()])?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn far(conn: &Connection, rel: &Rel, from: &str) -> Result<Vec<String>> {
    let sql = format!("SELECT {} FROM {} WHERE {} = ?1", rel.to, rel.table, rel.from);
    let mut st = conn.prepare_cached(&sql)?;
    let rows = st.query_map([from], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// A hood built on its own. Typed: a node is its kind and its key, and a relation is followed
/// only from a node of the kind it goes from. Untyped: a node is its key, and every relation is
/// followed from every node, as a walk over bare ids does.
fn own_hood(conn: &Connection, rels: &[&Rel], root: (&str, &str), hops: u32, typed: bool) -> Result<HashMap<String, u32>> {
    let name = |kind: &str, id: &str| if typed { format!("{kind}:{id}") } else { id.to_owned() };
    let mut depth = HashMap::from([(name(root.0, root.1), 0u32)]);
    let mut queue = VecDeque::from([(root.0.to_owned(), root.1.to_owned(), 0u32)]);
    while let Some((kind, id, d)) = queue.pop_front() {
        if d >= hops {
            continue;
        }
        for rel in rels {
            if typed && rel.from_kind != kind {
                continue;
            }
            for to in far(conn, rel, &id)? {
                let key = name(rel.to_kind, &to);
                if !depth.contains_key(&key) {
                    depth.insert(key, d + 1);
                    queue.push_back((rel.to_kind.to_owned(), to, d + 1));
                }
            }
        }
    }
    Ok(depth)
}

/// A typed hood built on its own that keeps its edges too, as the hood toys' hoods do: each
/// node with its hop count, and the edges out of every node inside the last hop.
#[allow(clippy::type_complexity)]
fn own_with_edges(conn: &Connection, rels: &[&Rel], root: (&str, &str), hops: u32)
    -> Result<(HashMap<String, u32>, HashMap<String, Vec<(usize, String)>>)> {
    let mut depth = HashMap::from([(format!("{}:{}", root.0, root.1), 0u32)]);
    let mut out: HashMap<String, Vec<(usize, String)>> = HashMap::new();
    let mut queue = VecDeque::from([(root.0.to_owned(), root.1.to_owned(), 0u32)]);
    while let Some((kind, id, d)) = queue.pop_front() {
        if d >= hops {
            continue;
        }
        let mut edges = Vec::new();
        for (r, rel) in rels.iter().enumerate() {
            if rel.from_kind != kind {
                continue;
            }
            for to in far(conn, rel, &id)? {
                let key = format!("{}:{to}", rel.to_kind);
                edges.push((r, key.clone()));
                if !depth.contains_key(&key) {
                    depth.insert(key, d + 1);
                    queue.push_back((rel.to_kind.to_owned(), to, d + 1));
                }
            }
        }
        out.insert(format!("{kind}:{id}"), edges);
    }
    Ok((depth, out))
}

/// The typed truth by straight SQL: one recursive query that carries the kind.
fn straight(conn: &Connection, hops: u32) -> Result<HashMap<String, u32>> {
    let mut st = conn.prepare(
        "WITH RECURSIVE w(kind, id, d) AS (SELECT 'a', '1', 0
           UNION SELECT 'b', b_id, d + 1 FROM w JOIN holds ON a_id = id WHERE kind = 'a' AND d < ?1
           UNION SELECT 'c', c_id, d + 1 FROM w JOIN uses ON b_id = id WHERE kind = 'b' AND d < ?1
           UNION SELECT 'c', dst, d + 1 FROM w JOIN links ON src = id WHERE kind = 'c' AND d < ?1)
         SELECT kind || ':' || id, min(d) FROM w GROUP BY kind, id",
    )?;
    let rows = st.query_map([hops], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn by_kind(nodes: &HashMap<String, u32>) -> BTreeMap<String, usize> {
    let mut by = BTreeMap::new();
    for n in nodes.keys() {
        *by.entry(n.split(':').next().unwrap_or("").to_owned()).or_default() += 1;
    }
    by
}

/// Each relation whose from or to column holds a value that is not a key of the kind declared.
fn check(conn: &Connection, rels: &[Rel]) -> Result<Vec<String>> {
    let mut errors = Vec::new();
    for rel in rels {
        for (column, kind) in [(rel.from, rel.from_kind), (rel.to, rel.to_kind)] {
            let sql = format!(
                "SELECT count(*) FROM {t} WHERE NOT EXISTS (SELECT 1 FROM {k} WHERE {k}.id = {t}.{column})",
                t = rel.table,
                k = kind_table(kind)
            );
            let strays: i64 = conn.query_row(&sql, [], |r| r.get(0))?;
            if strays > 0 {
                errors.push(format!("{}: {strays} rows hold in {column} a value that is no key of kind {kind}", rel.name));
            }
        }
    }
    Ok(errors)
}

/// One cluster held once: each node named once, its edges held once.
#[derive(Default)]
struct Cluster {
    ids: HashMap<String, u32>,
    names: Vec<String>,
    kinds: Vec<&'static str>,
    out: HashMap<u32, Vec<(u8, u32)>>,
    applied: usize,
}

/// A perspective: a root, the relations it follows, a depth, and which nodes it reaches.
struct View {
    rels: Vec<u8>,
    hops: u32,
    depth: HashMap<u32, u32>,
}

impl Cluster {
    fn node(&mut self, kind: &'static str, id: &str) -> u32 {
        let key = format!("{kind}:{id}");
        if let Some(n) = self.ids.get(&key) {
            return *n;
        }
        let n = u32::try_from(self.names.len()).unwrap_or(u32::MAX);
        self.ids.insert(key.clone(), n);
        self.names.push(key);
        self.kinds.push(kind);
        n
    }

    /// The node's edges, read from the store the first time any perspective needs them.
    fn edges(&mut self, conn: &Connection, rels: &[Rel], n: u32) -> Result<Vec<(u8, u32)>> {
        if let Some(edges) = self.out.get(&n) {
            return Ok(edges.clone());
        }
        let (kind, id) = (self.kinds[n as usize], self.names[n as usize].split_once(':').map_or("", |p| p.1).to_owned());
        let mut edges = Vec::new();
        for (r, rel) in rels.iter().enumerate() {
            if rel.from_kind != kind {
                continue;
            }
            for to in far(conn, rel, &id)? {
                let to = self.node(rel.to_kind, &to);
                edges.push((u8::try_from(r).unwrap_or(u8::MAX), to));
            }
        }
        self.out.insert(n, edges.clone());
        Ok(edges)
    }

    fn reach(&mut self, conn: &Connection, rels: &[Rel], view: &mut View, from: Vec<(u32, u32)>) -> Result<()> {
        let mut queue = VecDeque::from(from);
        while let Some((n, d)) = queue.pop_front() {
            if d >= view.hops {
                continue;
            }
            for (r, to) in self.edges(conn, rels, n)? {
                if view.rels.contains(&r) && view.depth.get(&to).is_none_or(|have| *have > d + 1) {
                    view.depth.insert(to, d + 1);
                    queue.push_back((to, d + 1));
                }
            }
        }
        Ok(())
    }

    fn view(&mut self, conn: &Connection, rels: &[Rel], root: (&'static str, &str), follow: &[u8], hops: u32) -> Result<View> {
        let root = self.node(root.0, root.1);
        let mut view = View { rels: follow.to_vec(), hops, depth: HashMap::from([(root, 0)]) };
        self.reach(conn, rels, &mut view, vec![(root, 0)])?;
        Ok(view)
    }

    /// One new row of relation `r`: applied to the cluster once, then each perspective that
    /// holds its from-node inside its depth reaches on from the far node.
    fn fold(&mut self, conn: &Connection, rels: &[Rel], views: &mut [View], r: u8, from: &str, to: &str) -> Result<()> {
        let rel = &rels[r as usize];
        let (from, to) = (self.node(rel.from_kind, from), self.node(rel.to_kind, to));
        if let Some(edges) = self.out.get_mut(&from) {
            if !edges.contains(&(r, to)) {
                edges.push((r, to));
                self.applied += 1;
            }
        }
        for view in views.iter_mut() {
            let Some(d) = view.depth.get(&from).copied() else { continue };
            if d < view.hops && view.rels.contains(&r) && view.depth.get(&to).is_none_or(|have| *have > d + 1) {
                view.depth.insert(to, d + 1);
                self.reach(conn, rels, view, vec![(to, d + 1)])?;
            }
        }
        Ok(())
    }

    fn named(&self, view: &View) -> HashMap<String, u32> {
        view.depth.iter().map(|(n, d)| (self.names[*n as usize].clone(), *d)).collect()
    }
}

/// The 204 perspectives: four from the root, and 200 rooted at b nodes.
fn perspectives() -> Vec<((&'static str, String), Vec<u8>, u32)> {
    let mut all = vec![
        (("a", "1".to_owned()), vec![0, 1, 2], 3),
        (("a", "1".to_owned()), vec![0, 1], 2),
        (("a", "1".to_owned()), vec![0], 1),
        (("a", "1".to_owned()), vec![0, 1, 2], 4),
    ];
    for i in 0..200 {
        all.push((("b", ((i * 97) % B + 1).to_string()), vec![1, 2], 2));
    }
    all
}

fn own_all(conn: &Connection, rels: &[Rel]) -> Result<Vec<HashMap<String, u32>>> {
    perspectives()
        .iter()
        .map(|((kind, id), follow, hops)| {
            let follow: Vec<&Rel> = follow.iter().map(|r| &rels[*r as usize]).collect();
            own_hood(conn, &follow, (kind, id), *hops, true)
        })
        .collect()
}

fn main() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    generate(&conn)?;
    let rels = declared();
    let all: Vec<&Rel> = rels.iter().collect();

    // D1, D2: kinds.
    let (typed, bare, truth) = (own_hood(&conn, &all, ("a", "1"), 3, true)?, own_hood(&conn, &all, ("a", "1"), 3, false)?, straight(&conn, 3)?);
    println!("D1 typed hood: {} nodes, by kind {:?}; straight SQL: {} nodes, by kind {:?}; equal with hop counts {}",
        typed.len(), by_kind(&typed), truth.len(), by_kind(&truth), typed == truth);
    println!("D1 hood of bare ids over the same relations: {} nodes ({} fewer than typed)", bare.len(), typed.len() as i64 - bare.len() as i64);
    let mut of_kind_right = 0;
    for kind in ["a", "b", "c"] {
        let got: BTreeSet<&String> = typed.keys().filter(|n| n.starts_with(&format!("{kind}:"))).collect();
        let want: BTreeSet<&String> = truth.keys().filter(|n| n.starts_with(&format!("{kind}:"))).collect();
        of_kind_right += usize::from(got == want && !got.is_empty());
    }
    println!("D2 nodes of one kind equal straight SQL for {of_kind_right} of 3 kinds");

    // D3: the check.
    let t = std::time::Instant::now();
    let errors = check(&conn, &rels)?;
    println!("D3 check of the true declaration: {} error(s) {errors:?}, in {:?}", errors.len(), t.elapsed());
    let mut wrong = rels.clone();
    wrong[1].to_kind = "a";
    let errors = check(&conn, &wrong)?;
    println!("D3 check with uses declared as going to kind a: {} error(s) {errors:?}", errors.len());

    // C1, C2: one cluster, 204 perspectives, against a hood each.
    let before = LIVE.load(Ordering::Relaxed);
    let own = own_all(&conn, &rels)?;
    let own_bytes = LIVE.load(Ordering::Relaxed) - before;
    let before = LIVE.load(Ordering::Relaxed);
    let mut cluster = Cluster::default();
    let mut views = Vec::new();
    for ((kind, id), follow, hops) in perspectives() {
        views.push(cluster.view(&conn, &rels, (kind, &id), &follow, hops)?);
    }
    let shared_bytes = LIVE.load(Ordering::Relaxed) - before;
    let equal = views.iter().zip(&own).filter(|(v, o)| cluster.named(v) == **o).count();
    println!("C1 perspectives equal to a hood of their own: {equal} of {}", views.len());
    #[allow(clippy::cast_precision_loss)]
    let share = shared_bytes as f64 * 100.0 / own_bytes as f64;
    println!("C2 live heap: a hood each (nodes and hop counts only, no edges kept) {own_bytes} bytes; the shared cluster with its perspectives and its edges {shared_bytes} bytes: {share:.0} percent");
    println!("C2 the cluster holds {} nodes and the edges of {} of them", cluster.names.len(), cluster.out.len());

    // Added after the first run: the first baseline kept no edges, so it was not a hood.
    let before = LIVE.load(Ordering::Relaxed);
    let mut kept = Vec::new();
    for ((kind, id), follow, hops) in perspectives() {
        let follow: Vec<&Rel> = follow.iter().map(|r| &rels[*r as usize]).collect();
        kept.push(own_with_edges(&conn, &follow, (kind, &id), hops)?);
    }
    let full_bytes = LIVE.load(Ordering::Relaxed) - before;
    #[allow(clippy::cast_precision_loss)]
    let share = shared_bytes as f64 * 100.0 / full_bytes as f64;
    println!("C2 (added after the first run) a hood each, keeping its edges: {full_bytes} bytes; the shared cluster is {share:.0} percent of that");
    drop(kept);

    // C3: fold.
    let inside: Vec<String> = (0..100).map(|i| ((i * 199) % B + 1).to_string()).collect();
    for (i, b) in inside.iter().enumerate() {
        let c = (9_000_000 + i).to_string();
        conn.execute("INSERT INTO cs VALUES (?1)", [&c])?;
        conn.execute("INSERT INTO uses VALUES (?1, ?2)", [b, &c])?;
        cluster.fold(&conn, &rels, &mut views, 1, b, &c)?;
    }
    let fresh = own_all(&conn, &rels)?;
    let equal = views.iter().zip(&fresh).filter(|(v, o)| cluster.named(v) == **o).count();
    println!("C3 100 new rows: applied to the cluster {} times; perspectives equal to a hood built fresh on its own: {equal} of {}", cluster.applied, views.len());
    Ok(())
}
