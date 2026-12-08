//! Round 7 (predictions-round7.md): warm hoods kept current under the root, by SQLite's
//! pre-update hook and rannoch-graph's real `Warm`; the query path; a cascade in one commit;
//! and what the hook costs at kessel's load.

use crate::queue::Queue;
use crate::root::{Ctx, Event, Processor};
use rannoch_core::{Append, Error};
use rannoch_graph::{Hoods, Warm};
use rannoch_processor::Action;
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

const SEED: u16 = 700;
const LINK: u16 = 701;
const FAIL_LINK: u16 = 702;
const LINK_Q: u16 = 703;
const WALK_SELF: u16 = 704;
const CHANGE: u16 = 710;
const BULK: u16 = 720;

const FAR: i64 = 1_000_000_000;

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

fn s<'v>(v: &'v Value, k: &str) -> &'v str {
    v.get(k).and_then(Value::as_str).unwrap_or("")
}

fn dir() -> String {
    std::env::var("TOY_DIR").unwrap_or_else(|_| "target/toy-db".into())
}

fn path(name: &str) -> String {
    format!("{}/{name}.db", dir())
}

fn open(name: &str, procs: Vec<(u16, Box<dyn Processor>)>) -> Queue {
    let _ = std::fs::create_dir_all(dir());
    let _ = std::fs::remove_file(path(name));
    Queue::open(&path(name), procs.into_iter().collect()).expect("open")
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).expect(sql)
}

/// A small, fixed random source, so every run is the same.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

// ---------------------------------------------------------------- the append that writes nothing

/// The rows are already committed by the step's transaction; `Warm` only needs to fold them.
#[derive(Debug)]
struct Committed;
impl<T, D> Append<T, D> for Committed {
    fn append(&self, _batch: &[rannoch_core::Event<T, D>]) -> Result<Vec<rannoch_core::Event<T, D>>, Error> {
        Ok(Vec::new())
    }
    fn rows(&self, _rows: &[Value]) -> Result<(), Error> {
        Ok(())
    }
}

// ---------------------------------------------------------------- the graph

const LINKS: &str = "CREATE TABLE links (src TEXT NOT NULL, dst TEXT NOT NULL, at INTEGER NOT NULL,
    weight INTEGER NOT NULL, event INTEGER, PRIMARY KEY (src, dst, at, weight));
    CREATE INDEX links_src ON links (src);";
const INSERT_LINK: &str = "INSERT INTO links VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING";

fn via() -> Value {
    json!({"via": {"links": {"from": "src", "to": "dst", "weight": "weight"}}, "hops": 3, "cap": 100_000})
}

type Steps = Arc<HashMap<String, Arc<dyn Action>>>;

fn steps(hoods: &Hoods) -> Steps {
    Arc::new(rannoch_graph::actions(hoods).into_iter().map(|a| (a.sig().action.clone(), a)).collect())
}

fn walk(steps: &Steps, node: &str) -> Result<Value, String> {
    let Value::Object(input) = json!({"node": node}) else { unreachable!() };
    let out: Map<String, Value> = steps["walk"].run(&via(), &input)?;
    Ok(out.get("walk").cloned().unwrap_or(Value::Null))
}

/// A walk on hoods with none warm: what the store holds now.
fn fresh(node: &str) -> Value {
    walk(&steps(&Hoods::default()), node).expect("fresh walk")
}

fn ids(walked: &Value) -> BTreeSet<String> {
    walked["nodes"].as_array().into_iter().flatten().filter_map(|n| n["id"].as_str().map(str::to_owned)).collect()
}

/// The seed: every starting link, written by one event.
struct Seed;
impl Processor for Seed {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let mut st = ctx.store().prepare_cached(INSERT_LINK).map_err(e)?;
        for l in ev.data["links"].as_array().into_iter().flatten() {
            st.execute(params![s(l, "src"), s(l, "dst"), 0, 1, ev.id]).map_err(e)?;
        }
        Ok(())
    }
}

/// One link row: +1 starts a link, -1 ends it. A query's run answers what it added.
struct Link;
impl Processor for Link {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let d = &ev.data;
        ctx.store()
            .execute(INSERT_LINK, params![s(d, "src"), s(d, "dst"), d["at"].as_i64(), d["weight"].as_i64(), ev.id])
            .map_err(e)?;
        ctx.answer(json!({"added": s(d, "dst")}));
        Ok(())
    }
}

/// Writes a link, then fails.
struct FailLink;
impl Processor for FailLink {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let d = &ev.data;
        ctx.store().execute(INSERT_LINK, params![s(d, "src"), s(d, "dst"), 1, 1, ev.id]).map_err(e)?;
        Err("failed after writing".into())
    }
}

/// Writes a link, then walks from its source with rannoch-graph's walk on cold hoods, as a step
/// calling its ontology crate would, and records what the walk saw.
struct WalkSelf;
impl Processor for WalkSelf {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let d = &ev.data;
        ctx.store().execute(INSERT_LINK, params![s(d, "src"), s(d, "dst"), 2, 1, ev.id]).map_err(e)?;
        let seen = match walk(&steps(&Hoods::default()), s(d, "src")) {
            Ok(w) => if ids(&w).contains(s(d, "dst")) { "saw its own link".to_owned() } else { "did not see its own link".to_owned() },
            Err(err) => format!("failed: {err}"),
        };
        ctx.store().execute("INSERT INTO h5 VALUES (?1)", [seen]).map_err(e)?;
        Ok(())
    }
}

fn graph_procs() -> Vec<(u16, Box<dyn Processor>)> {
    vec![
        (SEED, Box::new(Seed)),
        (LINK, Box::new(Link)),
        (FAIL_LINK, Box::new(FailLink)),
        (LINK_Q, Box::new(Link)),
        (WALK_SELF, Box::new(WalkSelf)),
    ]
}

fn hoods_under_root() {
    let mut q = open("r7-hoods", graph_procs());
    q.conn.execute_batch(LINKS).unwrap();
    q.conn.execute_batch("CREATE TABLE h5 (seen TEXT)").unwrap();
    let _store = rannoch_store::Store::new(path("r7-hoods").into(), rannoch_core::migrator());

    let hoods = Hoods::default();
    let warm = Warm::new(Committed, Default::default(), hoods.clone());
    q.fold_into(
        &["links"],
        Box::new(move |rows| {
            let _ = Append::<String, Value>::rows(&warm, rows);
        }),
    )
    .unwrap();
    let g = steps(&hoods);

    // 300 nodes, 900 starting links, written by one event before any hood is warm.
    let mut rng = Lcg(7);
    let n = 300;
    let links: Vec<Value> = (0..900).map(|_| json!({"src": format!("n{}", rng.below(n)), "dst": format!("n{}", rng.below(n))})).collect();
    q.send(SEED, &json!({"links": links}), 0).unwrap();
    q.run(0).unwrap();

    // H1
    let first = walk(&g, "n0").unwrap();
    println!("H1 warm walk of n0: {} nodes at the start", ids(&first).len());
    let (mut equal, mut changed, mut at) = (0, 0, 10);
    for round in 1..=2000 {
        let held: Vec<String> = walk(&g, "n0").unwrap()["nodes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|n| n["hops"].as_i64().unwrap_or(9) < 3)
            .filter_map(|n| n["id"].as_str().map(str::to_owned))
            .chain(std::iter::once("n0".to_owned()))
            .collect();
        let src = if rng.below(2) == 0 { held[rng.below(held.len())].clone() } else { format!("n{}", rng.below(n)) };
        // End a live link from src half the time, if it has one; else start one.
        let live: Vec<String> = {
            let mut st = q.conn.prepare("SELECT dst FROM links WHERE src = ?1 GROUP BY dst HAVING sum(weight) != 0").unwrap();
            st.query_map([&src], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
        };
        at += 1;
        let data = if rng.below(2) == 0 && !live.is_empty() {
            json!({"src": src, "dst": live[rng.below(live.len())], "at": at, "weight": -1})
        } else {
            json!({"src": src, "dst": format!("n{}", rng.below(n)), "at": at, "weight": 1})
        };
        q.send(LINK, &data, 0).unwrap();
        q.run(0).unwrap();
        if round % 100 == 0 {
            let w = walk(&g, "n0").unwrap();
            if w == fresh("n0") {
                equal += 1;
            }
            if ids(&w) != ids(&first) {
                changed += 1;
            }
        }
    }
    println!("H1 2,000 events through ctx.store(): warm equals fresh at {equal} of 20 checkpoints; {changed} of 20 differ from the start; warm now {} nodes", ids(&walk(&g, "n0").unwrap()).len());

    // H3
    q.retry(FAIL_LINK, 3, 1_000);
    q.send(FAIL_LINK, &json!({"src": "n0", "dst": "ghost"}), 0).unwrap();
    q.run(FAR).unwrap();
    let status = count(&q.conn, &format!("SELECT status FROM _events WHERE ty = {FAIL_LINK}"));
    let attempts = count(&q.conn, &format!("SELECT attempts FROM _events WHERE ty = {FAIL_LINK}"));
    let w = walk(&g, "n0").unwrap();
    println!(
        "H3 a step that writes then fails: status {status} after {attempts} attempts; warm equals fresh: {}; warm holds ghost: {}; fresh holds ghost: {}",
        w == fresh("n0"),
        ids(&w).contains("ghost"),
        ids(&fresh("n0")).contains("ghost")
    );

    // H4
    let before = count(&q.conn, "SELECT count(*) FROM _events");
    let answer = q.query(LINK_Q, json!({"src": "n0", "dst": "queried", "at": 5_000, "weight": 1}));
    let after = count(&q.conn, "SELECT count(*) FROM _events");
    let w = walk(&g, "n0").unwrap();
    println!(
        "H4 a query: answer {answer:?}; _events {before} -> {after}; warm holds queried: {}; warm equals fresh: {}",
        ids(&w).contains("queried"),
        w == fresh("n0")
    );

    // H5
    q.send(WALK_SELF, &json!({"src": "n0", "dst": "self-seen"}), 0).unwrap();
    q.run(0).unwrap();
    let seen: String = q.conn.query_row("SELECT coalesce(group_concat(seen), 'no row') FROM h5", [], |r| r.get(0)).unwrap();
    let status = count(&q.conn, &format!("SELECT status FROM _events WHERE ty = {WALK_SELF}"));
    let w = walk(&g, "n0").unwrap();
    println!(
        "H5 a step that writes, then walks through rannoch-graph: {seen}; event status {status}; after commit warm holds self-seen: {}, equals fresh: {}",
        ids(&w).contains("self-seen"),
        w == fresh("n0")
    );

    // H2, last: it leaves the hood stale on purpose.
    let other = Connection::open(path("r7-hoods")).unwrap();
    other.execute(INSERT_LINK, params!["n0", "outsider", 6_000, 1, rusqlite::types::Null]).unwrap();
    let w = walk(&g, "n0").unwrap();
    println!(
        "H2 a link written on another connection: warm holds outsider: {}; fresh holds outsider: {}",
        ids(&w).contains("outsider"),
        ids(&fresh("n0")).contains("outsider")
    );
}

// ---------------------------------------------------------------- C: a cascade in one commit

const TOKENS: &str = "CREATE TABLE tokens (id TEXT PRIMARY KEY, value INTEGER NOT NULL);
    CREATE TABLE deps (token TEXT NOT NULL, input TEXT NOT NULL);
    CREATE INDEX deps_input ON deps (input);
    CREATE TABLE writes (seq INTEGER PRIMARY KEY, token TEXT NOT NULL);";

/// 40 base tokens; each later token is made from 1 to 4 earlier ones.
fn token_graph() -> Vec<Vec<usize>> {
    let mut rng = Lcg(11);
    (0..200).map(|i| if i < 40 { Vec::new() } else { (0..=rng.below(4)).map(|_| rng.below(i)).collect::<BTreeSet<_>>().into_iter().collect() }).collect()
}

/// Every token's value from the base values: the sum of its inputs plus one.
fn compute(inputs: &[Vec<usize>], base: &HashMap<usize, i64>) -> Vec<i64> {
    let mut v = vec![0; inputs.len()];
    for i in 0..inputs.len() {
        v[i] = if inputs[i].is_empty() { base[&i] } else { inputs[i].iter().map(|j| v[*j]).sum::<i64>() + 1 };
    }
    v
}

/// Sets a base token, then writes every token that depends on it, each once, after all its
/// inputs, in the event's transaction. `fail_at` fails the step at that write.
struct Cascade {
    fail_at: Option<usize>,
}
impl Processor for Cascade {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let db = ctx.store();
        let base = s(&ev.data, "token");
        db.execute("UPDATE tokens SET value = ?2 WHERE id = ?1", params![base, ev.data["value"].as_i64()]).map_err(e)?;
        // What depends on the change, and each one's inputs among them.
        let mut dependents = db.prepare_cached("SELECT token FROM deps WHERE input = ?1").map_err(e)?;
        let mut hit: HashSet<String> = HashSet::new();
        let mut todo = VecDeque::from([base.to_owned()]);
        while let Some(t) = todo.pop_front() {
            for d in dependents.query_map([&t], |r| r.get::<_, String>(0)).map_err(e)? {
                let d = d.map_err(e)?;
                if hit.insert(d.clone()) {
                    todo.push_back(d);
                }
            }
        }
        let mut inputs_of = db.prepare_cached("SELECT input FROM deps WHERE token = ?1").map_err(e)?;
        let mut waiting: HashMap<String, usize> = HashMap::new();
        let mut feeds: HashMap<String, Vec<String>> = HashMap::new();
        for t in &hit {
            let ins: Vec<String> = inputs_of.query_map([t], |r| r.get(0)).map_err(e)?.collect::<Result<_, _>>().map_err(e)?;
            let inside: Vec<String> = ins.into_iter().filter(|i| hit.contains(i)).collect();
            waiting.insert(t.clone(), inside.len());
            for i in inside {
                feeds.entry(i).or_default().push(t.clone());
            }
        }
        // In dependency order: a token is written once all its inputs among them are.
        let mut ready: VecDeque<String> = waiting.iter().filter(|(_, n)| **n == 0).map(|(t, _)| t.clone()).collect();
        let mut ordered: Vec<String> = ready.iter().cloned().collect();
        ordered.sort();
        ready = ordered.into();
        let mut written = 0;
        let mut value = db.prepare_cached("SELECT coalesce(sum(t.value), 0) + 1 FROM deps d JOIN tokens t ON t.id = d.input WHERE d.token = ?1").map_err(e)?;
        while let Some(t) = ready.pop_front() {
            written += 1;
            if self.fail_at == Some(written) {
                return Err(format!("failed at write {written}"));
            }
            let v: i64 = value.query_row([&t], |r| r.get(0)).map_err(e)?;
            db.execute("UPDATE tokens SET value = ?2 WHERE id = ?1", params![t, v]).map_err(e)?;
            db.execute("INSERT INTO writes (token) VALUES (?1)", [&t]).map_err(e)?;
            for next in feeds.get(&t).into_iter().flatten() {
                let n = waiting.get_mut(next).expect("waiting");
                *n -= 1;
                if *n == 0 {
                    ready.push_back(next.clone());
                }
            }
        }
        Ok(())
    }
}

fn cascade(name: &str, fail_at: Option<usize>) -> (Queue, Vec<Vec<usize>>, HashMap<usize, i64>) {
    let mut q = open(name, vec![(CHANGE, Box::new(Cascade { fail_at }))]);
    q.conn.execute_batch(TOKENS).unwrap();
    let inputs = token_graph();
    let base: HashMap<usize, i64> = (0..40).map(|i| (i, i as i64 + 1)).collect();
    let values = compute(&inputs, &base);
    for (i, v) in values.iter().enumerate() {
        q.conn.execute("INSERT INTO tokens VALUES (?1, ?2)", params![format!("t{i}"), v]).unwrap();
        for j in &inputs[i] {
            q.conn.execute("INSERT INTO deps VALUES (?1, ?2)", params![format!("t{i}"), format!("t{j}")]).unwrap();
        }
    }
    q.retry(CHANGE, 3, 1_000);
    q.send(CHANGE, &json!({"token": "t3", "value": 1_000}), 0).unwrap();
    q.run(FAR).unwrap();
    (q, inputs, base)
}

fn tokens(q: &Queue) -> Vec<i64> {
    let mut st = q.conn.prepare("SELECT value FROM tokens ORDER BY CAST(substr(id, 2) AS INTEGER)").unwrap();
    st.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn cascades() {
    let (q, inputs, mut base) = cascade("r7-cascade", None);
    // Which tokens depend on t3, from the graph itself.
    let mut dep = vec![false; inputs.len()];
    for i in 0..inputs.len() {
        dep[i] = inputs[i].iter().any(|j| *j == 3 || dep[*j]);
    }
    let expected: BTreeSet<String> = (0..inputs.len()).filter(|i| dep[*i]).map(|i| format!("t{i}")).collect();
    let mut st = q.conn.prepare("SELECT seq, token FROM writes ORDER BY seq").unwrap();
    let writes: Vec<(i64, String)> = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    let at: HashMap<String, i64> = writes.iter().map(|(s, t)| (t.clone(), *s)).collect();
    let once = at.len() == writes.len();
    let after_inputs = writes.iter().all(|(seq, t)| {
        let i: usize = t[1..].parse().unwrap();
        inputs[i].iter().all(|j| at.get(&format!("t{j}")).is_none_or(|s| s < seq))
    });
    let got: BTreeSet<String> = at.keys().cloned().collect();
    base.insert(3, 1_000);
    let equal = tokens(&q) == compute(&inputs, &base);
    let status = count(&q.conn, "SELECT status FROM _events");
    println!(
        "C1 cascade from t3: {} dependents, {} writes; each once: {once}; each after its inputs: {after_inputs}; the written set is the dependents: {}; values equal a full recompute: {equal}; status {status}",
        expected.len(),
        writes.len(),
        got == expected
    );

    let (q, inputs, base) = cascade("r7-cascade-fail", Some(10));
    let unchanged = tokens(&q) == compute(&inputs, &base);
    let status = count(&q.conn, "SELECT status FROM _events");
    let attempts = count(&q.conn, "SELECT attempts FROM _events");
    let w = count(&q.conn, "SELECT count(*) FROM writes");
    println!("C2 cascade failing at its 10th write: status {status} after {attempts} attempts; writes kept {w}; every token unchanged: {unchanged}");
}

// ---------------------------------------------------------------- K1: the hook's cost

/// 44,754 rows in one event, as kessel's facefx unit writes.
struct Bulk;
impl Processor for Bulk {
    fn process(&self, _ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let mut st = ctx.store().prepare_cached("INSERT INTO bulk VALUES (?1, ?2, ?3, ?4)").map_err(e)?;
        for i in 0..44_754_i64 {
            st.execute(params![i, format!("node-{i:08}"), i as f64 * 0.5, i % 7]).map_err(e)?;
        }
        Ok(())
    }
}

fn bulk_ms(hook: Option<&str>) -> f64 {
    let mut q = open("r7-bulk", vec![(BULK, Box::new(Bulk))]);
    q.conn.execute_batch("CREATE TABLE bulk (a INTEGER, b TEXT, c REAL, d INTEGER); CREATE TABLE other (x INTEGER);").unwrap();
    if let Some(table) = hook {
        let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let n = Arc::clone(&seen);
        q.fold_into(&[table], Box::new(move |rows| {
            n.fetch_add(rows.len(), std::sync::atomic::Ordering::Relaxed);
        }))
        .unwrap();
    }
    q.send(BULK, &json!({}), 0).unwrap();
    let t = Instant::now();
    q.run(0).unwrap();
    t.elapsed().as_secs_f64() * 1000.0
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

fn cost() {
    let mut none = Vec::new();
    let mut unwanted = Vec::new();
    let mut wanted = Vec::new();
    for _ in 0..5 {
        none.push(bulk_ms(None));
        unwanted.push(bulk_ms(Some("other")));
        wanted.push(bulk_ms(Some("bulk")));
    }
    let (a, b, c) = (median(none), median(unwanted), median(wanted));
    println!("K1 44,754 rows in one event, median of 5: no hook {a:.1} ms; hook, table not wanted {b:.1} ms ({:.2}x); hook copying every row {c:.1} ms ({:.2}x)", b / a, c / a);
}

pub fn run() {
    hoods_under_root();
    cascades();
    cost();
}
