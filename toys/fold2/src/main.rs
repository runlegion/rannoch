//! Toy: a fold that does not trust a row's content. When a committed row's from-node is inside
//! a hood's last hop, the hood reads that node's edges again from the store and takes in what is
//! new, outward. The store is the only authority, so a row the store ignored, or one never
//! written, changes nothing. Every hood is compared with rannoch's own recursive walk query.
//! Predictions were emitted before this ran (predictions.tsv, prediction-ids.tsv).
//! It uses no rannoch crate; the walk SQL is copied from crates/rannoch-graph/src/queries.rs.

use std::collections::{HashMap, VecDeque};

use rusqlite::{Connection, params};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// rannoch's walk: the nodes a node reaches, each at its fewest hops, nearest first, then by id,
/// one more than the cap asked for so a cut shows; over one table, as of `at` when given.
fn store_walk(conn: &Connection, table: &str, timed: bool, root: &str, hops: u32, cap: usize, at: Option<i64>) -> Result<(Vec<(String, u32)>, bool)> {
    let time = if timed { " AND (?2 IS NULL OR e.time <= ?2)" } else { "" };
    let sql = format!(
        "WITH RECURSIVE w(node, depth) AS (SELECT ?1, 0
           UNION SELECT CAST(e.dst AS TEXT), w.depth + 1 FROM w JOIN {table} e ON e.src = w.node WHERE w.depth < ?3{time})
         SELECT node, min(depth) AS d FROM w WHERE node <> ?1 GROUP BY node ORDER BY d, node LIMIT ?4"
    );
    let mut st = conn.prepare_cached(&sql)?;
    let limit = i64::try_from(cap)? + 1;
    let rows = st.query_map(params![root, at, hops, limit], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)))?;
    let mut nodes = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    let cut = nodes.len() > cap;
    nodes.truncate(cap);
    Ok((nodes, cut))
}

/// A hood: each node with its hop count, and the edges out of every node inside its last hop.
struct Hood {
    table: &'static str,
    timed: bool,
    root: String,
    hops: u32,
    cap: usize,
    at: Option<i64>,
    depth: HashMap<String, u32>,
    out: HashMap<String, Vec<String>>,
    cut: bool,
    reads: u64,
}

impl Hood {
    fn edges(&mut self, conn: &Connection, node: &str) -> Result<Vec<String>> {
        // As of the hood's time when it has one; a hood with none passes a null and reads all.
        let time = if self.timed && self.at.is_some() { "time <= ?2" } else { "?2 IS NULL" };
        let sql = format!("SELECT CAST(dst AS TEXT) FROM {} WHERE src = ?1 AND {time} AND dst IS NOT NULL", self.table);
        let mut st = conn.prepare_cached(&sql)?;
        self.reads += 1;
        let rows = st.query_map(params![node, self.at], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Reads the hood whole from the store. A capped hood is rannoch's capped walk.
    fn seed(&mut self, conn: &Connection) -> Result<()> {
        self.depth.clear();
        self.out.clear();
        self.cut = false;
        self.depth.insert(self.root.clone(), 0);
        let root = self.root.clone();
        self.expand(conn, vec![(root, 0)])?;
        // The cap is counted over the nodes besides the root, as the walk gives them.
        if self.depth.len() - 1 > self.cap {
            let (nodes, cut) = store_walk(conn, self.table, self.timed, &self.root, self.hops, self.cap, self.at)?;
            self.cut = cut;
            let keep: HashMap<String, u32> = nodes.into_iter().collect();
            self.depth.retain(|n, _| *n == self.root || keep.contains_key(n));
            for (n, d) in keep {
                self.depth.insert(n, d);
            }
        }
        Ok(())
    }

    /// Takes in the edges of each node given, at its hop count, and goes outward: a far node that
    /// is new, or now nearer, and inside the last hop has its own edges read in turn.
    fn expand(&mut self, conn: &Connection, from: Vec<(String, u32)>) -> Result<()> {
        let mut queue = VecDeque::from(from);
        while let Some((node, d)) = queue.pop_front() {
            if d >= self.hops || self.depth.get(&node).is_some_and(|have| *have < d) {
                continue;
            }
            let edges = self.edges(conn, &node)?;
            for to in &edges {
                if self.depth.get(to).is_none_or(|have| *have > d + 1) {
                    self.depth.insert(to.clone(), d + 1);
                    queue.push_back((to.clone(), d + 1));
                }
            }
            self.out.insert(node, edges);
        }
        Ok(())
    }

    /// The fold for one committed row whose from-node is `node`. The row's own content is not
    /// used: the node's edges are read again from the store.
    fn fold(&mut self, conn: &Connection, node: &str) -> Result<()> {
        let Some(d) = self.depth.get(node).copied() else { return Ok(()) };
        if d >= self.hops {
            return Ok(());
        }
        if self.cut {
            return self.seed(conn);
        }
        self.expand(conn, vec![(node.to_owned(), d)])?;
        if self.depth.len() - 1 > self.cap {
            self.seed(conn)?;
        }
        Ok(())
    }

    /// The fold that trusts the row: it adds the row's own edge. Kept to show where it is wrong.
    fn fold_trusting(&mut self, conn: &Connection, node: &str, to: &str) -> Result<()> {
        let Some(d) = self.depth.get(node).copied() else { return Ok(()) };
        if d >= self.hops {
            return Ok(());
        }
        let edges = self.out.entry(node.to_owned()).or_default();
        if !edges.iter().any(|e| e == to) {
            edges.push(to.to_owned());
        }
        if self.depth.get(to).is_none_or(|have| *have > d + 1) {
            self.depth.insert(to.to_owned(), d + 1);
            self.expand(conn, vec![(to.to_owned(), d + 1)])?;
        }
        Ok(())
    }

    /// The hood's own walk: every node besides the root, nearest first, then by id.
    fn nodes(&self) -> (Vec<(String, u32)>, bool) {
        let mut all: Vec<(String, u32)> = self.depth.iter().filter(|(n, _)| **n != self.root).map(|(n, d)| (n.clone(), *d)).collect();
        all.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
        (all, self.cut)
    }

    /// A walk of a node the hood holds, answered from the hood: hops counted from that node
    /// along the hood's edges; `None` when the hood cannot answer it.
    fn inner(&self, node: &str, hops: u32, cap: usize) -> Option<(Vec<(String, u32)>, bool)> {
        let k = *self.depth.get(node)?;
        if self.cut || self.at.is_some() || hops > self.hops.saturating_sub(k) {
            return None;
        }
        let mut seen: HashMap<&str, u32> = HashMap::from([(node, 0)]);
        let mut queue = VecDeque::from([(node, 0u32)]);
        while let Some((n, d)) = queue.pop_front() {
            if d >= hops {
                continue;
            }
            for to in self.out.get(n).into_iter().flatten() {
                if !seen.contains_key(to.as_str()) {
                    seen.insert(to.as_str(), d + 1);
                    queue.push_back((to.as_str(), d + 1));
                }
            }
        }
        let mut all: Vec<(String, u32)> = seen.into_iter().filter(|(n, _)| *n != node).map(|(n, d)| (n.to_owned(), d)).collect();
        all.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
        let cut = all.len() > cap;
        all.truncate(cap);
        Some((all, cut))
    }
}

fn hood(conn: &Connection, table: &'static str, timed: bool, root: &str, hops: u32, cap: usize, at: Option<i64>) -> Result<Hood> {
    let mut h = Hood { table, timed, root: root.to_owned(), hops, cap, at, depth: HashMap::new(), out: HashMap::new(), cut: false, reads: 0 };
    h.seed(conn)?;
    Ok(h)
}

/// A small generator, so every run makes the same graph.
struct Rng(u64);
impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

fn differs(h: &Hood, conn: &Connection) -> Result<bool> {
    Ok(h.nodes() != store_walk(conn, h.table, h.timed, &h.root, h.hops, h.cap, h.at)?)
}

fn main() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch(
        "CREATE TABLE g (src TEXT, dst TEXT, PRIMARY KEY (src, dst));
         CREATE TABLE one (src TEXT, dst TEXT PRIMARY KEY);
         CREATE TABLE t (src TEXT, dst TEXT, time INTEGER, PRIMARY KEY (src, dst));
         CREATE TABLE chain (src TEXT, dst TEXT, PRIMARY KEY (src, dst));",
    )?;
    let mut rng = Rng(7);
    let n = |r: &mut Rng| format!("n{}", r.next(300));

    // F1 and F4: a random graph, 5 hoods of 3 hops, 2,000 rows, checked after every row.
    for _ in 0..400 {
        conn.execute("INSERT OR IGNORE INTO g VALUES (?1, ?2)", [n(&mut rng), n(&mut rng)])?;
    }
    let roots = ["n1", "n50", "n100", "n150", "n200"];
    let mut hoods: Vec<Hood> = roots.iter().map(|r| hood(&conn, "g", false, r, 3, usize::MAX >> 1, None)).collect::<Result<_>>()?;
    let (mut f1, mut written, mut ignored) = (0u64, 0u64, 0u64);
    let (mut f4_checked, mut f4_diff, mut f4_refused) = (0u64, 0u64, 0u64);
    for step in 0..2000 {
        let (a, b) = (n(&mut rng), n(&mut rng));
        let changed = conn.execute("INSERT INTO g VALUES (?1, ?2) ON CONFLICT DO NOTHING", [&a, &b])?;
        written += changed as u64;
        ignored += 1 - changed as u64;
        for h in &mut hoods {
            h.fold(&conn, &a)?;
            f1 += u64::from(differs(h, &conn)?);
        }
        if step % 100 == 99 {
            for h in &hoods {
                for (node, k) in &h.depth {
                    for hops in 0..=3 {
                        for cap in [3usize, 1000] {
                            match h.inner(node, hops, cap) {
                                Some(got) => {
                                    f4_checked += 1;
                                    f4_diff += u64::from(got != store_walk(&conn, "g", false, node, hops, cap, None)?);
                                }
                                None => f4_refused += u64::from(hops <= 3u32.saturating_sub(*k)),
                            }
                        }
                    }
                }
            }
        }
    }
    println!("F1 2,000 rows into a random graph ({written} written, {ignored} ignored by the store), 5 hoods checked after each: {f1} differences from rannoch's walk of the store");
    println!("F4 walks answered from inside a hood, every held node, every allowed hops, caps 3 and 1000, at 20 checkpoints: {f4_checked} compared, {f4_diff} differences; {f4_refused} that the rule allows were refused");

    // F2: a row the store ignores, and a row never written.
    for i in 0..200 {
        conn.execute("INSERT INTO one VALUES ('r', ?1)", [format!("x{i}")])?;
    }
    let (mut reread, mut trusting) = (hood(&conn, "one", false, "r", 2, usize::MAX >> 1, None)?, hood(&conn, "one", false, "r", 2, usize::MAX >> 1, None)?);
    let (mut d_reread, mut d_trusting, mut d_never) = (0, 0, 0);
    for i in 0..200 {
        // `other` tries to take a dst that `r` already holds: the key is dst, so the store ignores it.
        conn.execute("INSERT INTO one VALUES ('x0', ?1) ON CONFLICT DO NOTHING", [format!("x{}", i + 1)])?;
        reread.fold(&conn, "x0")?;
        trusting.fold_trusting(&conn, "x0", &format!("x{}", i + 1))?;
        d_reread += i32::from(differs(&reread, &conn)?);
        d_trusting += i32::from(differs(&trusting, &conn)?);
        // A row that was never written at all.
        reread.fold(&conn, "r")?;
        d_never += i32::from(differs(&reread, &conn)?);
    }
    println!("F2 200 rows the store ignored: the fold that reads again differs {d_reread} times, the fold that trusts the row {d_trusting} times; 200 rows never written: {d_never} differences");

    // F2b, added after the first run: there the ignored row's far node was already in the hood,
    // so a wrong edge could not show. Here the far node belongs to a node outside the hood.
    conn.execute_batch("CREATE TABLE two (src TEXT, dst TEXT PRIMARY KEY); INSERT INTO two VALUES ('q','a0');")?;
    for i in 0..200 {
        conn.execute("INSERT INTO two VALUES ('elsewhere', ?1)", [format!("far{i}")])?;
    }
    let (mut reread, mut trusting) = (hood(&conn, "two", false, "q", 2, usize::MAX >> 1, None)?, hood(&conn, "two", false, "q", 2, usize::MAX >> 1, None)?);
    let (mut d_reread, mut d_trusting) = (0, 0);
    for i in 0..200 {
        conn.execute("INSERT INTO two VALUES ('a0', ?1) ON CONFLICT DO NOTHING", [format!("far{i}")])?;
        reread.fold(&conn, "a0")?;
        trusting.fold_trusting(&conn, "a0", &format!("far{i}"))?;
        d_reread += i32::from(differs(&reread, &conn)?);
        d_trusting += i32::from(differs(&trusting, &conn)?);
    }
    println!("F2b (added after the first run) 200 ignored rows whose far node is outside the hood: the fold that reads again differs {d_reread} times, the fold that trusts the row {d_trusting} times");

    // F3: a nearer way to nodes already held.
    conn.execute_batch("INSERT INTO chain VALUES ('R','A'),('A','B'),('B','C'),('C','D')")?;
    let mut h = hood(&conn, "chain", false, "R", 3, usize::MAX >> 1, None)?;
    let before = h.nodes().0;
    conn.execute("INSERT INTO chain VALUES ('R','B')", [])?;
    h.fold(&conn, "R")?;
    println!("F3 chain before {before:?}; after a row R to B the hood gives {:?}; equal to the store {}", h.nodes().0, !differs(&h, &conn)?);

    // F5: a cap.
    let mut capped: Vec<Hood> = roots.iter().map(|r| hood(&conn, "g", false, r, 3, 20, None)).collect::<Result<_>>()?;
    let (mut f5, mut cuts) = (0u64, 0u64);
    for _ in 0..500 {
        let (a, b) = (n(&mut rng), n(&mut rng));
        conn.execute("INSERT INTO g VALUES (?1, ?2) ON CONFLICT DO NOTHING", [&a, &b])?;
        for h in &mut capped {
            h.fold(&conn, &a)?;
            f5 += u64::from(differs(h, &conn)?);
            cuts += u64::from(h.cut);
        }
    }
    println!("F5 500 rows, 5 hoods with a cap of 20, checked after each: {f5} differences in nodes, hops, order and cut; the hood was cut in {cuts} of 2,500 checks");

    // F5b, added after the first run: there every hood was cut from the start, so a fold that
    // takes an uncut hood past its cap never happened. Here the hoods start under their cap.
    conn.execute_batch("CREATE TABLE small (src TEXT, dst TEXT, PRIMARY KEY (src, dst));")?;
    let mut rng2 = Rng(11);
    let m = |r: &mut Rng| format!("m{}", r.next(120));
    for _ in 0..60 {
        conn.execute("INSERT OR IGNORE INTO small VALUES (?1, ?2)", [m(&mut rng2), m(&mut rng2)])?;
    }
    let small_roots = ["m1", "m20", "m40", "m60", "m80"];
    let mut under: Vec<Hood> = small_roots.iter().map(|r| hood(&conn, "small", false, r, 3, 15, None)).collect::<Result<_>>()?;
    let start_cut = under.iter().filter(|h| h.cut).count();
    let (mut f5b, mut became) = (0u64, 0u64);
    for _ in 0..500 {
        let (a, b) = (m(&mut rng2), m(&mut rng2));
        conn.execute("INSERT INTO small VALUES (?1, ?2) ON CONFLICT DO NOTHING", [&a, &b])?;
        for h in &mut under {
            let was = h.cut;
            h.fold(&conn, &a)?;
            became += u64::from(!was && h.cut);
            f5b += u64::from(differs(h, &conn)?);
        }
    }
    println!("F5b (added after the first run) 500 rows, 5 hoods with a cap of 15, {start_cut} cut at the start: {became} went from uncut to cut during folds; {f5b} differences in nodes, hops, order and cut");

    // F6: as of a time.
    for _ in 0..300 {
        conn.execute("INSERT OR IGNORE INTO t VALUES (?1, ?2, ?3)", params![n(&mut rng), n(&mut rng), rng.next(2000) as i64])?;
    }
    let mut then: Vec<Hood> = roots.iter().map(|r| hood(&conn, "t", true, r, 3, usize::MAX >> 1, Some(1000))).collect::<Result<_>>()?;
    let (mut f6, mut late) = (0u64, 0u64);
    for _ in 0..500 {
        let (a, b, time) = (n(&mut rng), n(&mut rng), rng.next(2000) as i64);
        conn.execute("INSERT INTO t VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING", params![a, b, time])?;
        late += u64::from(time > 1000);
        for h in &mut then {
            h.fold(&conn, &a)?;
            f6 += u64::from(differs(h, &conn)?);
        }
    }
    println!("F6 500 rows with times on both sides of 1000 ({late} later), 5 hoods as of 1000, checked after each: {f6} differences");
    println!("store reads by the 5 uncapped hoods over F1: {}", hoods.iter().map(|h| h.reads).sum::<u64>());
    Ok(())
}
