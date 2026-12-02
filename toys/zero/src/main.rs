//! Toy: "no longer true" is a link whose rows' weights sum to zero. An app says it by writing
//! one more row; nothing is changed or erased. Today's walk ignores weight and still follows
//! such a link (rannoch issue 213). This toy tries a walk that does not, what it costs, and what
//! a hood must do. Predictions were emitted before this ran (predictions.tsv,
//! prediction-ids.tsv). It uses no rannoch crate: the walk SQL is copied from
//! crates/rannoch-graph/src/queries.rs (`walk`, `walk_step`) and the scorers' row read from
//! `rows` in the same file, on main.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;

use rusqlite::{Connection, params};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Walked = Vec<(String, u32)>;

/// rannoch's walk today, over one table: weight is not read.
fn walk_today(conn: &Connection, table: &str, root: &str, hops: u32, at: Option<i64>) -> Result<Walked> {
    let sql = format!(
        "WITH RECURSIVE w(node, depth) AS (SELECT ?1, 0
           UNION SELECT CAST(e.dst AS TEXT), w.depth + 1 FROM w JOIN {table} e ON e.src = w.node
             WHERE w.depth < ?3 AND (?2 IS NULL OR e.time <= ?2))
         SELECT node, min(depth) AS d FROM w WHERE node <> ?1 GROUP BY node ORDER BY d, node"
    );
    let mut st = conn.prepare_cached(&sql)?;
    let rows = st.query_map(params![root, at, hops], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// The walk tried here: a link is followed only when the weights of its rows, at or before
/// `at`, do not sum to zero. The sum is read for the link the step is about to follow.
fn walk_zero(conn: &Connection, table: &str, root: &str, hops: u32, at: Option<i64>) -> Result<Walked> {
    let sql = format!(
        "WITH RECURSIVE w(node, depth) AS (SELECT ?1, 0
           UNION SELECT CAST(e.dst AS TEXT), w.depth + 1 FROM w JOIN {table} e ON e.src = w.node
             WHERE w.depth < ?3 AND (?2 IS NULL OR e.time <= ?2)
               AND (SELECT sum(s.weight) FROM {table} s
                     WHERE s.src = e.src AND s.dst = e.dst AND (?2 IS NULL OR s.time <= ?2)) <> 0)
         SELECT node, min(depth) AS d FROM w WHERE node <> ?1 GROUP BY node ORDER BY d, node"
    );
    let mut st = conn.prepare_cached(&sql)?;
    let rows = st.query_map(params![root, at, hops], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// The same answer worked out in plain Rust from the rows, for the comparison.
fn walk_plain(rows: &[(String, String, i64, i64)], root: &str, hops: u32, at: Option<i64>) -> Walked {
    let mut sum: HashMap<(&str, &str), i64> = HashMap::new();
    for (src, dst, weight, time) in rows {
        if at.is_none_or(|at| *time <= at) {
            *sum.entry((src, dst)).or_default() += weight;
        }
    }
    let mut out: HashMap<&str, Vec<&str>> = HashMap::new();
    for ((src, dst), total) in &sum {
        if *total != 0 {
            out.entry(src).or_default().push(dst);
        }
    }
    let mut depth: HashMap<&str, u32> = HashMap::from([(root, 0)]);
    let mut queue = VecDeque::from([(root, 0u32)]);
    while let Some((node, d)) = queue.pop_front() {
        if d >= hops {
            continue;
        }
        for to in out.get(node).into_iter().flatten() {
            if !depth.contains_key(to) {
                depth.insert(to, d + 1);
                queue.push_back((to, d + 1));
            }
        }
    }
    let mut all: Walked = depth.into_iter().filter(|(n, _)| *n != root).map(|(n, d)| (n.to_owned(), d)).collect();
    all.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
    all
}

/// A hood over one table: each node's hop count and the links out of every node inside its last
/// hop, a link kept only when it does not sum to zero.
struct Hood {
    root: String,
    hops: u32,
    depth: HashMap<String, u32>,
    out: HashMap<String, Vec<String>>,
    whole: u64,
    /// When false, the hood only takes in what is new, as the hood on main does.
    notices: bool,
}

impl Hood {
    fn edges(conn: &Connection, node: &str) -> Result<Vec<String>> {
        let mut st = conn.prepare_cached(
            "SELECT CAST(dst AS TEXT) FROM g WHERE src = ?1 AND dst IS NOT NULL GROUP BY dst HAVING sum(weight) <> 0",
        )?;
        let rows = st.query_map([node], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn seed(&mut self, conn: &Connection) -> Result<()> {
        self.depth.clear();
        self.out.clear();
        self.depth.insert(self.root.clone(), 0);
        let root = self.root.clone();
        self.expand(conn, vec![(root, 0)])
    }

    fn expand(&mut self, conn: &Connection, from: Vec<(String, u32)>) -> Result<()> {
        let mut queue = VecDeque::from(from);
        while let Some((node, d)) = queue.pop_front() {
            if d >= self.hops || self.depth.get(&node).is_some_and(|have| *have < d) {
                continue;
            }
            let edges = Self::edges(conn, &node)?;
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

    /// The fold for a committed row whose from-node is `node`: its links are read again. When
    /// one it held is gone, the hood is read again whole; otherwise it takes in what is new.
    fn fold(&mut self, conn: &Connection, node: &str) -> Result<()> {
        let Some(d) = self.depth.get(node).copied() else { return Ok(()) };
        if d >= self.hops {
            return Ok(());
        }
        if self.notices {
            let now: HashSet<String> = Self::edges(conn, node)?.into_iter().collect();
            if self.out.get(node).is_some_and(|held| held.iter().any(|to| !now.contains(to))) {
                self.whole += 1;
                return self.seed(conn);
            }
        }
        self.expand(conn, vec![(node.to_owned(), d)])
    }

    fn nodes(&self) -> Walked {
        let mut all: Walked = self.depth.iter().filter(|(n, _)| **n != self.root).map(|(n, d)| (n.clone(), *d)).collect();
        all.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
        all
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

fn median(mut times: Vec<f64>) -> f64 {
    times.sort_by(f64::total_cmp);
    times[times.len() / 2]
}

fn main() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch(
        "CREATE TABLE r (src TEXT, dst TEXT, weight INTEGER, time INTEGER);
         CREATE INDEX r_link ON r (src, dst);
         CREATE TABLE g (src TEXT, dst TEXT, weight INTEGER, time INTEGER);
         CREATE INDEX g_link ON g (src, dst);
         CREATE TABLE tree (src TEXT, dst TEXT, weight INTEGER, time INTEGER);
         CREATE INDEX tree_link ON tree (src, dst);
         CREATE TABLE f (src TEXT, dst TEXT, weight REAL, time INTEGER);
         CREATE INDEX f_link ON f (src, dst);",
    )?;
    let mut rng = Rng(7);
    let n = |r: &mut Rng| format!("n{}", r.next(300));

    // Z1: a random graph of rows that add and take away, at times 0 to 1999.
    let mut rows: Vec<(String, String, i64, i64)> = Vec::new();
    let mut live: Vec<(String, String)> = Vec::new();
    for _ in 0..3000 {
        let time = rng.next(2000) as i64;
        let row = if !live.is_empty() && rng.next(3) == 0 {
            let (src, dst) = live.swap_remove(rng.next(live.len() as u64) as usize);
            (src, dst, -1, time)
        } else {
            let (src, dst) = (n(&mut rng), n(&mut rng));
            live.push((src.clone(), dst.clone()));
            (src, dst, 1, time)
        };
        conn.execute("INSERT INTO r VALUES (?1, ?2, ?3, ?4)", params![row.0, row.1, row.2, row.3])?;
        rows.push(row);
    }
    let roots = ["n1", "n50", "n100", "n150", "n200"];
    let (mut compared, mut differ, mut differ_today, mut nodes) = (0u64, 0u64, 0u64, 0u64);
    for root in roots {
        for hops in 1..=3 {
            for at in [Some(500), Some(1000), Some(1500), None] {
                let plain = walk_plain(&rows, root, hops, at);
                compared += 1;
                nodes += plain.len() as u64;
                differ += u64::from(walk_zero(&conn, "r", root, hops, at)? != plain);
                differ_today += u64::from(walk_today(&conn, "r", root, hops, at)? != plain);
            }
        }
    }
    let minus = rows.iter().filter(|r| r.2 < 0).count();
    println!("Z1 3,000 rows ({minus} of weight -1), {compared} walks compared with plain Rust, {nodes} nodes in all: the zero-sum walk differs {differ} times; today's walk differs {differ_today} times");

    // Z2: what it costs where nothing sums to zero.
    let tx = conn.unchecked_transaction()?;
    let mut count = 1;
    for a in 0..15_390 {
        tx.execute("INSERT INTO tree VALUES ('root', ?1, 1, 0)", [format!("p{a}")])?;
        count += 1;
    }
    for b in 0..2022 {
        tx.execute("INSERT INTO tree VALUES (?1, ?2, 1, 0)", [format!("p{b}"), format!("e{b}")])?;
        count += 1;
    }
    for c in 0..318 {
        tx.execute("INSERT INTO tree VALUES (?1, ?2, 1, 0)", [format!("e{c}"), format!("t{c}")])?;
        count += 1;
    }
    tx.commit()?;
    let (mut today, mut zero) = (Vec::new(), Vec::new());
    let mut same = true;
    for _ in 0..20 {
        let start = Instant::now();
        let a = walk_today(&conn, "tree", "root", 3, None)?;
        today.push(start.elapsed().as_secs_f64() * 1000.0);
        let start = Instant::now();
        let b = walk_zero(&conn, "tree", "root", 3, None)?;
        zero.push(start.elapsed().as_secs_f64() * 1000.0);
        same &= a == b && a.len() == count - 1;
    }
    let (today, zero) = (median(today), median(zero));
    println!("Z2 tree of {count} nodes, root at 3 hops, median of 20: today's walk {today:.2} ms, the zero-sum walk {zero:.2} ms, {:.2} times; same result {same}", zero / today);

    // Z3: a hood, with rows that end links.
    let mut live: Vec<(String, String)> = Vec::new();
    for _ in 0..400 {
        let (src, dst) = (n(&mut rng), n(&mut rng));
        conn.execute("INSERT INTO g VALUES (?1, ?2, 1, 0)", [&src, &dst])?;
        live.push((src, dst));
    }
    let make = |notices: bool| -> Result<Vec<Hood>> {
        roots
            .iter()
            .map(|r| {
                let mut h = Hood { root: (*r).to_owned(), hops: 3, depth: HashMap::new(), out: HashMap::new(), whole: 0, notices };
                h.seed(&conn)?;
                Ok(h)
            })
            .collect()
    };
    let (mut hoods, mut adding) = (make(true)?, make(false)?);
    let (mut d_notices, mut d_adding, mut ended) = (0u64, 0u64, 0u64);
    for _ in 0..2000 {
        let src = if rng.next(3) == 0 && !live.is_empty() {
            let (src, dst) = live.swap_remove(rng.next(live.len() as u64) as usize);
            conn.execute("INSERT INTO g VALUES (?1, ?2, -1, 0)", [&src, &dst])?;
            ended += 1;
            src
        } else {
            let (src, dst) = (n(&mut rng), n(&mut rng));
            conn.execute("INSERT INTO g VALUES (?1, ?2, 1, 0)", [&src, &dst])?;
            live.push((src.clone(), dst));
            src
        };
        for (h, a) in hoods.iter_mut().zip(adding.iter_mut()) {
            h.fold(&conn, &src)?;
            a.fold(&conn, &src)?;
            let store = walk_zero(&conn, "g", &h.root, 3, None)?;
            d_notices += u64::from(h.nodes() != store);
            d_adding += u64::from(a.nodes() != store);
        }
    }
    let whole: u64 = hoods.iter().map(|h| h.whole).sum();
    let size: usize = hoods.iter().map(|h| h.depth.len()).sum();
    println!("Z3 2,000 rows ({ended} ending a link), 5 hoods of 3 hops ({size} nodes held at the end), checked after each: the hood that reads again whole when a held link is gone differs {d_notices} times and was read whole {whole} times; the hood that only takes in what is new differs {d_adding} times");

    // Z4: fractional weights.
    conn.execute_batch(
        "INSERT INTO f VALUES ('a','b',0.1,0),('a','b',0.2,0),('a','b',-0.3,0),('a','c',1,0),('a','c',2,0),('a','c',-3,0);",
    )?;
    let sum: f64 = conn.query_row("SELECT sum(weight) FROM f WHERE src='a' AND dst='b'", [], |r| r.get(0))?;
    let walked = walk_zero(&conn, "f", "a", 1, None)?;
    println!("Z4 SQLite {}: sum(0.1, 0.2, -0.3) = {sum:e}; the walk from a gives {walked:?}", rusqlite::version());

    // Z5: the scorers' row read (queries::rows on main), summed as `learned` sums it.
    conn.execute_batch("INSERT INTO r VALUES ('x','y',1,0),('x','y',-1,0),('x','z',1,0);")?;
    let mut st = conn.prepare(
        "SELECT CAST(dst AS TEXT), weight FROM r WHERE src = ?1 UNION ALL SELECT CAST(src AS TEXT), weight FROM r WHERE dst = ?1",
    )?;
    let mut learned: HashMap<String, f64> = HashMap::new();
    for row in st.query_map(["x"], |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?)))? {
        let (far, w) = row?;
        *learned.entry(far).or_default() += w;
    }
    let mut learned: Vec<_> = learned.into_iter().collect();
    learned.sort_by(|a, b| a.0.cmp(&b.0));
    println!("Z5 x to y by rows 1 and -1, x to z by a row 1: the scorers' rows summed give {learned:?}; today's walk from x gives {:?}", walk_today(&conn, "r", "x", 1, None)?);
    Ok(())
}
