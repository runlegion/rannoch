//! Toy for FR-RANNOCH-133: query next to send, and an event sent when the query is done, to
//! log it. Predictions are in `predictions.txt`, written before this ran.
//!
//! An app on rannoch's crates by path, none changed. `query` is app code: it calls
//! rannoch-graph's walk step directly, through `Action::run`, with the hoods the flows use,
//! and then sends one event whose data is the query.
//!
//! Usage: toy-query <dir> <plain|nolog|trim>

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use rannoch_core::{Append, Config, Event, Rannoch, Sender, Status, Storage};
use rannoch_events::Events;
use rannoch_events_log::Log;
use rannoch_events_trim::Trimmed;
use rannoch_graph::{Hoods, SIGNATURES, Warm};
use rannoch_processor::{Action, FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const DOCS: usize = 20_000;
const CITE: u16 = 40;
const READ: u16 = 50;
const WALKED: u16 = 60;
/// The log event of a query; its flow has no steps.
const QUERIED: u16 = 70;
/// A log event of a query that no flow takes.
const UNFLOWED: u16 = 71;

const ONTOLOGY: &str =
    "CREATE TABLE cites (doc TEXT, cited TEXT, written INTEGER, PRIMARY KEY (doc, cited))";

const FLOWS: &str = r#"[
  ["cite.json", {"name": "cite", "ty": 40, "takes": {"doc": "string", "cited": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "cites",
      "row": {"doc": "$doc", "cited": "$cited"}}}}]}],
  ["reach.json", {"name": "reach", "ty": 50, "takes": {"node": "string", "tag": "string"},
    "steps": [{"do": "walk", "with": {"walk": {
      "via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 2, "cap": 50}},
      "next": {"ty": 60, "shape": {"walk": "$walk", "tag": "$tag"}}}]}],
  ["walked.json", {"name": "walked", "ty": 60, "takes": {"walk": "any", "tag": "string"},
    "steps": []}],
  ["queried.json", {"name": "queried", "ty": 70, "takes": {"query": "any"}, "steps": []}]
]"#;

/// The walk's options: what the reach flow's step is given.
fn options() -> Value {
    json!({"via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 2, "cap": 50})
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn event(ty: u16, data: Value) -> Event<u16, Value> {
    Event {
        id: Uuid::nil(),
        source: None,
        ty,
        data,
        run_at: None,
        status: Status::Added,
    }
}

/// query, next to send: the walk step, called directly, and the sender it logs through.
struct Query {
    walk: Arc<dyn Action>,
    sender: Sender<u16, Value>,
}

impl Query {
    /// The walk of `node`, answered at once; then, when `log` names a ty, one event of that ty
    /// whose data is the query.
    fn query(&self, options: &Value, node: &str, log: Option<u16>) -> Result<Value> {
        let mut input = Map::new();
        input.insert("node".to_owned(), json!(node));
        let mut out = self.walk.run(options, &input)?;
        let result = out.remove("walk").unwrap_or(Value::Null);
        if let Some(ty) = log {
            let data = json!({"query": {"do": "walk", "with": options, "node": node}});
            self.sender.send(event(ty, data)).map_err(|e| e.to_string())?;
        }
        Ok(result)
    }
}

fn doc(i: usize) -> String {
    format!("d{}", i % DOCS)
}

/// The greatest id on disk.
fn mark(conn: &Connection) -> Result<String> {
    let id: Option<String> = conn.query_row("SELECT max(id) FROM _events", [], |r| r.get(0))?;
    Ok(id.unwrap_or_default())
}

/// Polls `count` until it reaches `want` or `limit` passes; returns the last count.
fn until(limit: Duration, want: i64, mut count: impl FnMut() -> Result<i64>) -> Result<i64> {
    let start = Instant::now();
    loop {
        let n = count()?;
        if n >= want || start.elapsed() > limit {
            return Ok(n);
        }
        sleep(Duration::from_millis(10));
    }
}

fn pct(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    let i = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[i]
}

fn stats(name: &str, mut times: Vec<Duration>) -> Duration {
    times.sort();
    let (p50, p99) = (pct(&times, 0.5), pct(&times, 0.99));
    println!(
        "{name}: n {} p50 {p50:?} p99 {p99:?} min {:?} max {:?}",
        times.len(),
        times.first().copied().unwrap_or_default(),
        times.last().copied().unwrap_or_default()
    );
    p50
}

/// A walk made straight on `conn`: the docs `node` reaches in two hops, with their hops.
fn bfs(conn: &Connection, node: &str) -> Result<BTreeSet<(String, i64)>> {
    let mut st = conn.prepare_cached("SELECT cited FROM cites WHERE doc = ?1")?;
    let mut cited = |d: &str| -> Result<Vec<String>> {
        let rows = st.query_map([d], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<String>>>()?)
    };
    let mut seen: BTreeMap<String, i64> = BTreeMap::new();
    let first = cited(node)?;
    for d in &first {
        if d != node {
            seen.entry(d.clone()).or_insert(1);
        }
    }
    for d in first {
        for e in cited(&d)? {
            if e != node {
                seen.entry(e).or_insert(2);
            }
        }
    }
    Ok(seen.into_iter().collect())
}

fn reached(walk: &Value) -> BTreeSet<(String, i64)> {
    let nodes = walk["nodes"].as_array().into_iter().flatten();
    nodes
        .filter_map(|n| Some((n["id"].as_str()?.to_owned(), n["hops"].as_i64()?)))
        .collect()
}

/// Sends a read of `node` as an event and waits for the event it returns; the result's walk.
fn event_read(conn: &Connection, sender: &Sender<u16, Value>, node: &str, n: usize) -> Result<(Value, Duration)> {
    let (after, tag) = (mark(conn)?, format!("t{n}"));
    let sql = "SELECT data FROM _events WHERE id > ?1 AND ty = 60 AND status = 0
        AND json_extract(data, '$.tag') = ?2";
    let start = Instant::now();
    sender
        .send(event(READ, json!({"node": node, "tag": tag})))
        .map_err(|e| e.to_string())?;
    loop {
        let mut st = conn.prepare_cached(sql)?;
        let found: Option<String> = st.query_row(params![after, tag], |r| r.get(0)).ok();
        if let Some(data) = found {
            let took = start.elapsed();
            let data: Value = serde_json::from_str(&data)?;
            return Ok((data["walk"].clone(), took));
        }
        if start.elapsed() > Duration::from_secs(30) {
            return Err(format!("read of {node} returned nothing").into());
        }
        sleep(Duration::from_micros(200));
    }
}

#[allow(clippy::too_many_lines)]
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (dir, mode) = (PathBuf::from(&args[1]), args[2].as_str());
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let (path, log_path, settings) = (dir.join("store.db"), dir.join("events.log"), dir.join("rannoch.config.toml"));
    let toml = match mode {
        "plain" => "",
        "nolog" => "[lane.queries]\ntys = [70]\nevents_log = false\n",
        "trim" => "[lane.queries]\ntys = [70]\nevents_trim = true\n",
        other => return Err(format!("no mode {other}").into()),
    };
    fs::write(&settings, toml)?;
    rannoch_settings::load(&settings).map_err(|e| format!("settings: {e:?}"))?;
    println!("mode {mode}; settings: {}", if toml.is_empty() { "(empty)" } else { toml.trim() });

    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending().map_err(|e| e.to_string())? {
        store.apply().map_err(|e| e.to_string())?;
    }
    let conn = ready(&path)?;
    conn.execute_batch(ONTOLOGY)?;

    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let sigs: Vec<Sig> = serde_json::from_str(SIGNATURES)?;
    let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
    let hoods = Hoods::default();
    let actions = rannoch_graph::actions(&hoods);
    let walk = actions
        .iter()
        .find(|a| a.sig().action == "walk")
        .cloned()
        .ok_or("no walk step")?;
    let processor: Processor<u16, Value> = Processor::new(&flows, actions, ready(&path)?)?;
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let writes = processor.writes();
    let events = Events::new(ready(&path)?, signal).with_writes(writes.clone());
    let logged = Log::new(Warm::new(events, writes, hoods), log_path.clone());
    let append: Arc<dyn Append<u16, Value>> = if mode == "trim" {
        Arc::new(Trimmed::new(logged))
    } else {
        Arc::new(logged)
    };
    let rannoch = Rannoch::open(Config {
        store: Some(store),
        append: Some(append),
        settings: None,
    })
    .map_err(|e| format!("open: {e:?}"))?;
    let sender = rannoch.sender();
    let queue = Queue::start(
        ready(&path)?,
        wake,
        rannoch.sender(),
        Arc::new(processor),
        Settings::new(Duration::from_millis(100)),
    );
    let q = Query { walk, sender: sender.clone() };
    let opts = options();

    // Load: doc i cites i+1, 2i and 3i+7.
    let start = Instant::now();
    for i in 0..DOCS {
        for cited in [i + 1, 2 * i, 3 * i + 7] {
            let data = json!({"doc": doc(i), "cited": doc(cited)});
            sender.send(event(CITE, data)).map_err(|e| e.to_string())?;
        }
    }
    let sent = i64::try_from(DOCS * 3)?;
    let twos = "SELECT count(*) FROM _events WHERE status = 2";
    let done = until(Duration::from_secs(120), sent, || Ok(conn.query_row(twos, [], |r| r.get(0))?))?;
    let rows: i64 = conn.query_row("SELECT count(*) FROM cites", [], |r| r.get(0))?;
    println!("load: {sent} cite events sent, {done} at their 2 in {:?}, {rows} rows in cites", start.elapsed());

    // P1: query equals the event read, in both orders.
    let (mut equal, mut after_flow) = (0, Vec::new());
    for n in 0..200 {
        let node = doc(n);
        let (by_query, by_event) = if n % 2 == 0 {
            let a = q.query(&opts, &node, None)?;
            (a, event_read(&conn, &sender, &node, n)?.0)
        } else {
            let b = event_read(&conn, &sender, &node, n)?.0;
            let t = Instant::now();
            let a = q.query(&opts, &node, None)?;
            after_flow.push(t.elapsed());
            (a, b)
        };
        if by_query == by_event && !reached(&by_query).is_empty() {
            equal += 1;
        } else if equal == n {
            println!("P1 first difference at {node}: query {by_query} event {by_event}");
        }
    }
    println!("P1 query equals the event read: {equal} of 200");
    println!("P1 sample, d5: {}", q.query(&opts, "d5", None)?);

    // P2: cold and warm.
    let fresh: Vec<String> = (1000..3000).map(doc).collect();
    let time = |node: &String, log: Option<u16>| -> Result<Duration> {
        let t = Instant::now();
        q.query(&opts, node, log)?;
        Ok(t.elapsed())
    };
    let cold: Vec<Duration> = fresh.iter().map(|n| time(n, None)).collect::<Result<_>>()?;
    let warm: Vec<Duration> = fresh.iter().map(|n| time(n, None)).collect::<Result<_>>()?;
    let (cold, warm) = (stats("P2 query cold", cold), stats("P2 query warm", warm));
    println!("P2 warm is {:.1} times faster than cold", cold.as_secs_f64() / warm.as_secs_f64());
    stats("P2 query of a node the flow read first", after_flow);

    // P3: the event read's round trip.
    let mut trips = Vec::new();
    for n in 0..200 {
        trips.push(event_read(&conn, &sender, &doc(3000 + n), 1000 + n)?.1);
    }
    let trip = stats("P3 event read, send to result on disk", trips);
    println!("P3 a warm query is {:.0} times faster than the event read", trip.as_secs_f64() / warm.as_secs_f64());

    // P5 (baseline) and P4: 10,000 warm queries, without then with logging.
    let plain: Vec<Duration> = (0..5).flat_map(|_| fresh.iter()).map(|n| time(n, None)).collect::<Result<_>>()?;
    let plain = stats("P5 warm query, no log", plain);
    let after = mark(&conn)?;
    let start = Instant::now();
    let with_log: Vec<Duration> = (0..5).flat_map(|_| fresh.iter()).map(|n| time(n, Some(QUERIED))).collect::<Result<_>>()?;
    let (returned, last) = (start.elapsed(), Instant::now());
    let with_log = stats("P5 warm query, logged", with_log);
    println!("P5 logging adds {:?} at p50; 10,000 logged queries returned in {returned:?}",
        with_log.saturating_sub(plain));
    let done_sql = "SELECT count(*) FROM _events WHERE id > ?1 AND ty = 70 AND status = 2";
    let done = until(Duration::from_secs(30), 10_000, || Ok(conn.query_row(done_sql, [&after], |r| r.get(0))?))?;
    println!("P5 2s of the logged queries on disk: {done} after {:?} from the last query", last.elapsed());
    sleep(Duration::from_millis(500));

    let originals: i64 = conn.query_row(
        "SELECT count(*) FROM _events WHERE id > ?1 AND ty = 70 AND status = 0 AND source IS NULL",
        [&after], |r| r.get(0))?;
    let exact: i64 = conn.query_row(
        "SELECT count(*) FROM (SELECT e.id FROM _events e LEFT JOIN _events s ON s.source = e.id
           WHERE e.id > ?1 AND e.ty = 70 AND e.source IS NULL GROUP BY e.id
           HAVING sum(s.status = 1) = 1 AND sum(s.status = 2) = 1 AND sum(s.status = -1) = 0)",
        [&after], |r| r.get(0))?;
    let about: i64 = conn.query_row(
        "SELECT count(*) FROM _events WHERE id > ?1 AND ty = 70 AND source IS NOT NULL",
        [&after], |r| r.get(0))?;
    println!("P4 ty 70 events at 0 with no source: {originals}; with exactly one 1, one 2, no -1: {exact}; rows about them: {about}");
    let mut st = conn.prepare(
        "SELECT json_extract(data, '$.query.node'), count(*), min(data) FROM _events
           WHERE id > ?1 AND ty = 70 AND source IS NULL GROUP BY 1")?;
    let per: Vec<(String, i64, String)> = st
        .query_map([&after], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let nodes: BTreeSet<&String> = fresh.iter().collect();
    let right = per.iter().filter(|(n, c, d)| {
        let want = json!({"query": {"do": "walk", "with": opts, "node": n}});
        *c == 5 && nodes.contains(n) && serde_json::from_str::<Value>(d).is_ok_and(|d| d == want)
    });
    println!("P4 nodes logged: {}, each 5 times with the query as its data: {}", per.len(), right.count());
    if let Some((_, _, d)) = per.first() {
        println!("P4 sample data: {d}");
    }

    // P6: a log event no flow takes.
    let after6 = mark(&conn)?;
    for n in fresh.iter().take(100) {
        q.query(&opts, n, Some(UNFLOWED))?;
    }
    let binned = "SELECT count(*) FROM _events WHERE id > ?1 AND ty = 71 AND status = -1";
    until(Duration::from_secs(10), 100, || Ok(conn.query_row(binned, [&after6], |r| r.get(0))?))?;
    sleep(Duration::from_secs(2));
    let mut st = conn.prepare(
        "SELECT status, source IS NOT NULL, count(*), min(data) FROM _events
           WHERE id > ?1 AND ty = 71 GROUP BY 1, 2 ORDER BY 1, 2")?;
    let rows = st.query_map([&after6], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?, r.get::<_, i64>(2)?, r.get::<_, String>(3)?))
    })?;
    for row in rows {
        let (status, sourced, n, data) = row?;
        let data: String = data.chars().take(90).collect();
        println!("P6 ty 71 rows at status {status}, with a source {sourced}: {n}; data like {data}");
    }

    // P7: a write drops the hood query reads.
    let (mut fresh_ok, mut held_new, mut stale) = (0, 0, 0);
    let check_conn = ready(&path)?;
    for (n, node) in fresh.iter().take(200).enumerate() {
        let before = reached(&q.query(&opts, node, None)?);
        let far = (0..).map(|k| doc(n * 37 + 10_007 + k)).find(|d| d != node && !before.iter().any(|(id, _)| id == d));
        let far = far.ok_or("no far doc")?;
        let after7 = mark(&conn)?;
        sender.send(event(CITE, json!({"doc": node, "cited": far}))).map_err(|e| e.to_string())?;
        let two = "SELECT count(*) FROM _events WHERE id > ?1 AND ty = 40 AND status = 2";
        until(Duration::from_secs(10), 1, || Ok(conn.query_row(two, [&after7], |r| r.get(0))?))?;
        let got = reached(&q.query(&opts, node, None)?);
        let want = bfs(&check_conn, node)?;
        let has = got.iter().any(|(id, _)| *id == far);
        if has {
            held_new += 1;
        }
        if got == want {
            fresh_ok += 1;
        } else if has {
            if fresh_ok + stale == n {
                println!("P7 first difference at {node}: query {got:?} straight {want:?}");
            }
        } else {
            stale += 1;
        }
    }
    println!("P7 after a write: query holds the new doc {held_new} of 200; equals a straight walk {fresh_ok} of 200; stale {stale}");

    // P8, P9: the log file and the lane's settings.
    sleep(Duration::from_secs(1));
    let text = fs::read_to_string(&log_path).unwrap_or_default();
    let (mut lines70, mut with_query, mut total) = (0, 0, 0);
    for line in text.lines() {
        total += 1;
        let Ok(v) = serde_json::from_str::<Value>(line) else { continue };
        if v["ty"] == 70 && v["status"] == 0 && v["source"].is_null() {
            lines70 += 1;
            if v["data"]["query"]["do"] == "walk" && v["data"]["query"]["node"].is_string() {
                with_query += 1;
            }
        }
    }
    let in_events: i64 = conn.query_row("SELECT count(*) FROM _events WHERE ty = 70 AND source IS NULL", [], |r| r.get(0))?;
    let all70: i64 = conn.query_row("SELECT count(*) FROM _events WHERE ty = 70", [], |r| r.get(0))?;
    println!("P8/P9 log file: {total} lines, {lines70} ty 70 events, {with_query} with the query as data");
    println!("P8/P9 _events: {in_events} ty 70 events, {all70} ty 70 rows in all");

    drop(q);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
