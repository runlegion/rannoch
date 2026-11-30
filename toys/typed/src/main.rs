//! Toy: store rows held typed from where the action hands them back, and the fold called by
//! Events with the rows a batch wrote. Predictions are in `predictions.txt`, written before
//! this ran. rannoch-events and rannoch-processor are the copies under `forks/`.
//!
//! Usage: toy-typed <dir> <spice.sqlite>

mod hood;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use hood::{Hoods, Via};
use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage};
use rannoch_events::{Events, Fold};
use rannoch_processor::{FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const AREA: &str = "137438986595";
const ONTOLOGY: &str = "
    CREATE TABLE in_area (area TEXT, placement TEXT, PRIMARY KEY (area, placement));
    CREATE TABLE is_a (placement TEXT PRIMARY KEY, entity TEXT);
    CREATE TABLE triggers (placeable TEXT, target TEXT, kind TEXT,
        PRIMARY KEY (placeable, target, kind));
    CREATE TABLE other (a TEXT, b TEXT, PRIMARY KEY (a, b));";

const FLOWS: &str = r#"[
  ["trigger.json", {"name": "trigger", "ty": 41,
    "takes": {"placeable": "string", "target": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "triggers",
      "row": {"placeable": "$placeable", "target": "$target", "kind": "toy"}}}}]}],
  ["place.json", {"name": "place", "ty": 42, "takes": {"area": "string", "placement": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "in_area",
      "row": {"area": "$area", "placement": "$placement"}}}}]}],
  ["isa.json", {"name": "isa", "ty": 43, "takes": {"placement": "string", "entity": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "is_a",
      "row": {"placement": "$placement", "entity": "$entity"}}}}]}],
  ["other.json", {"name": "other", "ty": 44, "takes": {"a": "string", "b": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other",
      "row": {"a": "$a", "b": "$b"}}}}]}]
]"#;

/// Time spent inside the fold, the rows it was handed, and how often it was called.
static NANOS: AtomicU64 = AtomicU64::new(0);
static ROWS: AtomicU64 = AtomicU64::new(0);
static CALLS: AtomicU64 = AtomicU64::new(0);

fn store_conn() -> std::result::Result<Connection, String> {
    Store::connection().map_err(|e| format!("{e:?}"))
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn via() -> Vec<Via> {
    vec![
        Via::new("in_area", "area", "placement"),
        Via::new("is_a", "placement", "entity"),
        Via::new("triggers", "placeable", "target"),
    ]
}

fn counts(nodes: &BTreeMap<String, u32>) -> [usize; 4] {
    let mut by = [0; 4];
    for d in nodes.values() {
        by[*d as usize] += 1;
    }
    by
}

fn fresh(via: &[Via]) -> Result<BTreeMap<String, u32>> {
    let hoods = Hoods::new(Duration::from_secs(30));
    let id = hoods.open(AREA, via, 3, &store_conn)?;
    Ok(hoods.nodes(id).ok_or("fresh hood gone")?)
}

fn mark(conn: &Connection) -> Result<String> {
    let id: Option<String> = conn.query_row("SELECT max(id) FROM _events", [], |r| r.get(0))?;
    Ok(id.unwrap_or_default())
}

fn wait_twos(conn: &Connection, after: &str, want: i64) -> Result<i64> {
    let sql = "SELECT count(*) FROM _events WHERE id > ?1 AND ty BETWEEN 41 AND 44 AND status = 2";
    let start = Instant::now();
    loop {
        let n: i64 = conn.query_row(sql, [after], |r| r.get(0))?;
        if n >= want || start.elapsed() > Duration::from_secs(120) {
            return Ok(n);
        }
        sleep(Duration::from_millis(50));
    }
}

/// The fold's counters since the last call: ns a row, rows, calls, ns a call.
fn taken() -> (f64, u64, u64, f64) {
    let (nanos, rows, calls) = (
        NANOS.swap(0, Ordering::Relaxed),
        ROWS.swap(0, Ordering::Relaxed),
        CALLS.swap(0, Ordering::Relaxed),
    );
    #[allow(clippy::cast_precision_loss)]
    let per = |n: u64| if n == 0 { 0.0 } else { nanos as f64 / n as f64 };
    (per(rows), rows, calls, per(calls))
}

#[allow(clippy::too_many_lines)]
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (dir, spice) = (PathBuf::from(&args[1]), &args[2]);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let (path, settings) = (dir.join("store.db"), dir.join("rannoch.config.toml"));
    fs::write(&settings, "")?;
    rannoch_settings::load(&settings).map_err(|e| format!("settings: {e:?}"))?;
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending().map_err(|e| format!("{e:?}"))? {
        store.apply().map_err(|e| format!("{e:?}"))?;
    }
    let conn = ready(&path)?;
    conn.execute_batch(ONTOLOGY)?;
    {
        let load = Connection::open(&path)?;
        load.execute("ATTACH DATABASE ?1 AS spice", [format!("file:{spice}?mode=ro")])?;
        load.execute_batch(
            "BEGIN;
             INSERT INTO in_area SELECT CAST(a.log_area_id AS TEXT),
                 'pl:' || p.area_dir_id || ':' || p.instance_id
               FROM spice.area_log_ids a JOIN spice.placements p ON p.area_dir_id = a.area_dir_id
               WHERE p.entity_fqn IS NOT NULL;
             INSERT INTO is_a SELECT 'pl:' || area_dir_id || ':' || instance_id, entity_fqn
               FROM spice.placements WHERE entity_fqn IS NOT NULL
               AND area_dir_id IN (SELECT area_dir_id FROM spice.area_log_ids);
             INSERT OR IGNORE INTO triggers SELECT placeable_fqn, target_fqn, kind
               FROM spice.placeable_triggers WHERE target_fqn <> '';
             COMMIT;",
        )?;
    }

    let hoods = Hoods::new(Duration::from_secs(3600));
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let flows = check(&docs, &Vec::<Sig>::new()).map_err(|e| e.join("\n"))?;
    let processor: Processor<u16, Value> = Processor::new(&flows, Vec::new(), ready(&path)?)?;
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let folded = hoods.clone();
    let fold = Fold(Arc::new(move |rows| {
        let t = Instant::now();
        if let Err(e) = folded.fold(rows, &store_conn) {
            eprintln!("fold failed: {e}");
        }
        let nanos = u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX);
        NANOS.fetch_add(nanos, Ordering::Relaxed);
        ROWS.fetch_add(rows.len() as u64, Ordering::Relaxed);
        CALLS.fetch_add(1, Ordering::Relaxed);
    }));
    let events = Events::new(ready(&path)?, signal).with_writes(processor.writes()).with_fold(fold);
    let append: Arc<dyn Append<u16, Value>> = Arc::new(events);
    let rannoch = Rannoch::open(Config { store: Some(store), append: Some(append), settings: None })
        .map_err(|e| format!("open: {e:?}"))?;
    let sender = rannoch.sender();
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), Arc::new(processor),
        Settings::new(Duration::from_millis(100)));
    let send = |ty: u16, data: Value| -> Result<()> {
        let event = Event { id: Uuid::nil(), source: None, ty, data, run_at: None, status: Status::Added };
        sender.send(event).map_err(|e| format!("{e:?}"))?;
        Ok(())
    };
    // 10,000 events of one kind, each writing one row; the fold's cost for them.
    let case = |name: &str, each: &dyn Fn(usize) -> (u16, Value)| -> Result<()> {
        let after = mark(&conn)?;
        taken();
        let start = Instant::now();
        for i in 0..10_000 {
            let (ty, data) = each(i);
            send(ty, data)?;
        }
        let twos = wait_twos(&conn, &after, 10_000)?;
        let took = start.elapsed();
        sleep(Duration::from_millis(300));
        let (per_row, rows, calls, per_call) = taken();
        println!("{name}: {twos} events at their 2 in {took:?}; the fold was handed {rows} rows in {calls} calls: {per_row:.0} ns a row, {per_call:.0} ns a call");
        Ok(())
    };
    let via = via();

    case("T1 no hood warm, rows into other", &|i| (44, json!({"a": format!("n{i}"), "b": "x"})))?;

    let start = Instant::now();
    let planet = hoods.open(AREA, &via, 3, &store_conn)?;
    let nodes = hoods.nodes(planet).ok_or("planet gone")?;
    println!("planet hood seeded in {:?}: nodes by hop {:?}", start.elapsed(), counts(&nodes));
    let last: Vec<String> = nodes.iter().filter(|(_, d)| **d == 3).map(|(n, _)| n.clone()).collect();
    let inside: Vec<String> = nodes.iter().filter(|(_, d)| **d == 2).map(|(n, _)| n.clone()).collect();

    case("T1a rows into a table no hood walks", &|i| (44, json!({"a": format!("a{i}"), "b": "x"})))?;
    case("T1b rows from nodes in no hood", &|i| {
        (41, json!({"placeable": format!("nohood{i}"), "target": format!("x{i}")}))
    })?;
    println!("T1b hood unchanged {}", hoods.nodes(planet).as_ref() == Some(&nodes));
    case("T1c rows from the last hop", &|i| {
        (41, json!({"placeable": last[i % last.len()], "target": format!("beyond{i}")}))
    })?;
    println!("T1c hood unchanged {}; equals a fresh seed {}",
        hoods.nodes(planet).as_ref() == Some(&nodes), hoods.nodes(planet) == Some(fresh(&via)?));
    case("T1d rows from inside", &|i| {
        (41, json!({"placeable": inside[i % inside.len()], "target": format!("t1d:{i}")}))
    })?;
    let now = hoods.nodes(planet).ok_or("planet gone")?;
    println!("T1d hood grew {} to {}; equals a fresh seed {}; seeds {}",
        nodes.len(), now.len(), now == fresh(&via)?, hoods.counts().0);

    // T4: as H6a and H6b.
    let after = mark(&conn)?;
    for (i, e) in inside.iter().take(200).enumerate() {
        send(41, json!({"placeable": e, "target": format!("t4a:{i}")}))?;
    }
    wait_twos(&conn, &after, 200)?;
    sleep(Duration::from_millis(300));
    let now = hoods.nodes(planet).ok_or("planet gone")?;
    let held = (0..200).filter(|i| now.get(&format!("t4a:{i}")) == Some(&3)).count();
    println!("T4a 200 trigger events: the hood holds {held} of 200 at hop 3; equals a fresh seed {}", now == fresh(&via)?);

    let mut st = conn.prepare("SELECT DISTINCT placeable FROM triggers WHERE kind <> 'toy'")?;
    let outside: Vec<String> = st.query_map([], |r| r.get::<_, String>(0))?
        .filter_map(std::result::Result::ok).filter(|e| !now.contains_key(e)).take(200).collect();
    let after = mark(&conn)?;
    for (i, e) in outside.iter().enumerate() {
        let place = json!({"area": AREA, "placement": format!("t4b:{i}")});
        let isa = json!({"placement": format!("t4b:{i}"), "entity": e});
        if i < 100 {
            send(42, place)?;
            send(43, isa)?;
        } else {
            send(43, isa)?;
            send(42, place)?;
        }
    }
    wait_twos(&conn, &after, 2 * i64::try_from(outside.len())?)?;
    sleep(Duration::from_millis(300));
    let now = hoods.nodes(planet).ok_or("planet gone")?;
    let mut targets = conn.prepare("SELECT DISTINCT target FROM triggers WHERE placeable = ?1")?;
    let (mut first, mut second) = (0, 0);
    for (i, e) in outside.iter().enumerate() {
        let reached: Vec<String> = targets.query_map([e], |r| r.get::<_, String>(0))?
            .filter_map(std::result::Result::ok).collect();
        let whole = now.get(&format!("t4b:{i}")) == Some(&1)
            && now.get(e) == Some(&2)
            && reached.iter().all(|t| now.get(t).is_some_and(|d| *d <= 3));
        if whole && i < 100 {
            first += 1;
        } else if whole {
            second += 1;
        }
    }
    println!("T4b {} new placements of outside entities: whole in the hood, area row first {first} of 100, entity row first {second} of {}; equals a fresh seed {}; seeds {}",
        outside.len(), outside.len().saturating_sub(100), now == fresh(&via)?, hoods.counts().0);

    drop(case);
    drop(send);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
