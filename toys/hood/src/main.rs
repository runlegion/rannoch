//! Toy for FR-RANNOCH-127: a hood that answers many calls in memory, folds only the rows that
//! touch it, and decays. Predictions are in `predictions.txt`, written before this ran. The
//! decay cases (H7) are tests: `cargo test --release -- --test-threads=1`.
//!
//! Usage: toy-hood <dir> <spice.sqlite>

mod hood;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::sleep;
use std::time::{Duration, Instant};

use hood::{Folding, Hoods, Via};
use rannoch_core::{Append, Config, Error, Event, Rannoch, Status, Storage};
use rannoch_events::{Events, Writes};
use rannoch_graph::{SIGNATURES, Warm};
use rannoch_processor::{Action, FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Map, Value, json};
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
      "row": {"placement": "$placement", "entity": "$entity"}}}}]}]
]"#;

static OPENS: AtomicUsize = AtomicUsize::new(0);

/// A connection to the app's store, counted.
fn store_conn() -> std::result::Result<Connection, String> {
    OPENS.fetch_add(1, Ordering::Relaxed);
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

/// The same via, as rannoch-graph's walk step takes it.
fn walk_options(hops: u32, cap: u32) -> Value {
    json!({"via": {"in_area": {"from": "area", "to": "placement"},
        "is_a": {"from": "placement", "to": "entity"},
        "triggers": {"from": "placeable", "to": "target"}}, "hops": hops, "cap": cap})
}

/// An append that writes nothing.
#[derive(Debug)]
struct Noop;

impl Append<u16, Value> for Noop {
    fn append(&self, _: &[Event<u16, Value>]) -> std::result::Result<Vec<Event<u16, Value>>, Error> {
        Ok(Vec::new())
    }
}

/// A batch of 2s, one for each row, with the rows in the writes the wrappers read.
fn batch(rows: &[(String, Value)]) -> (Vec<Event<u16, Value>>, Writes) {
    let mut held = HashMap::new();
    let mut events = Vec::new();
    for (table, row) in rows {
        let id = Uuid::now_v7();
        held.insert(id, vec![json!({"store": {"table": table, "row": row}})]);
        events.push(Event {
            id: Uuid::now_v7(),
            source: Some(id),
            ty: 41,
            data: Value::Null,
            run_at: None,
            status: Status::Processed,
        });
    }
    (events, Arc::new(Mutex::new(held)))
}

fn rss_mb() -> f64 {
    let statm = fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages: f64 = statm.split_whitespace().nth(1).and_then(|p| p.parse().ok()).unwrap_or(0.0);
    pages * 4096.0 / 1_048_576.0
}

fn p50(mut times: Vec<Duration>) -> (Duration, Duration) {
    times.sort();
    let at = |p: f64| {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
        let i = ((times.len() - 1) as f64 * p).round() as usize;
        times[i]
    };
    (at(0.5), at(0.99))
}

/// The planet by straight SQL: every node with its hop count.
fn straight(conn: &Connection) -> Result<BTreeMap<String, u32>> {
    let mut nodes = BTreeMap::from([(AREA.to_owned(), 0)]);
    let mut list = |sql: &str, hop: u32| -> Result<()> {
        let mut st = conn.prepare(sql)?;
        let rows = st.query_map([AREA], |r| r.get::<_, String>(0))?;
        for n in rows {
            nodes.entry(n?).or_insert(hop);
        }
        Ok(())
    };
    list("SELECT placement FROM in_area WHERE area = ?1", 1)?;
    list("SELECT DISTINCT i.entity FROM in_area a JOIN is_a i ON i.placement = a.placement
          WHERE a.area = ?1", 2)?;
    list("SELECT DISTINCT t.target FROM in_area a JOIN is_a i ON i.placement = a.placement
          JOIN triggers t ON t.placeable = i.entity WHERE a.area = ?1", 3)?;
    Ok(nodes)
}

fn counts(nodes: &BTreeMap<String, u32>) -> [usize; 4] {
    let mut by = [0; 4];
    for d in nodes.values() {
        by[*d as usize] += 1;
    }
    by
}

fn fresh(root_via: &[Via]) -> Result<BTreeMap<String, u32>> {
    let hoods = Hoods::new(Duration::from_secs(30));
    let id = hoods.open(AREA, root_via, 3, &store_conn)?;
    Ok(hoods.nodes(id).ok_or("fresh hood gone")?)
}

fn wait_twos(conn: &Connection, after: &str, want: i64) -> Result<i64> {
    let sql = "SELECT count(*) FROM _events WHERE id > ?1 AND ty IN (41, 42, 43) AND status = 2";
    let start = Instant::now();
    loop {
        let n: i64 = conn.query_row(sql, [after], |r| r.get(0))?;
        if n >= want || start.elapsed() > Duration::from_secs(60) {
            return Ok(n);
        }
        sleep(Duration::from_millis(10));
    }
}

fn mark(conn: &Connection) -> Result<String> {
    let id: Option<String> = conn.query_row("SELECT max(id) FROM _events", [], |r| r.get(0))?;
    Ok(id.unwrap_or_default())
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

    // The data, straight from spice by SQL.
    {
        let load = Connection::open(&path)?;
        load.execute("ATTACH DATABASE ?1 AS spice", [format!("file:{spice}?mode=ro")])?;
        let start = Instant::now();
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
        let n = |t: &str| load.query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get::<_, i64>(0));
        println!("data: in_area {}, is_a {}, triggers {} rows, copied in {:?}",
            n("in_area")?, n("is_a")?, n("triggers")?, start.elapsed());
    }

    // The app: its writes folded into the hoods.
    let hoods = Hoods::new(Duration::from_secs(3600));
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let sigs: Vec<Sig> = serde_json::from_str(SIGNATURES)?;
    let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
    let graph_hoods = rannoch_graph::Hoods::default();
    let actions = rannoch_graph::actions(&graph_hoods);
    let walk = actions.iter().find(|a| a.sig().action == "walk").cloned().ok_or("no walk step")?;
    let processor: Processor<u16, Value> = Processor::new(&flows, Vec::new(), ready(&path)?)?;
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let writes = processor.writes();
    let events = Events::new(ready(&path)?, signal).with_writes(writes.clone());
    let append: Arc<dyn Append<u16, Value>> =
        Arc::new(Folding::new(events, writes, hoods.clone(), store_conn));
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
    let via = via();

    // H1, H4: the hood is the planet.
    let (before, opens) = (rss_mb(), OPENS.load(Ordering::Relaxed));
    let start = Instant::now();
    let planet = hoods.open(AREA, &via, 3, &store_conn)?;
    let seeded = start.elapsed();
    let grew = rss_mb() - before;
    let nodes = hoods.nodes(planet).ok_or("planet gone")?;
    let want = straight(&conn)?;
    println!("H1 seeded in {seeded:?}, {} connection opened; nodes by hop {:?}; straight SQL {:?}; equal {}",
        OPENS.load(Ordering::Relaxed) - opens, counts(&nodes), counts(&want), nodes == want);
    println!("H4 the process grew by {grew:.1} MB at the seed");

    // H2: any call stays warm.
    let placements: Vec<String> = nodes.iter().filter(|(_, d)| **d == 1).map(|(n, _)| n.clone()).collect();
    let (opens, reads) = (OPENS.load(Ordering::Relaxed), hoods.counts().1);
    let mut times = Vec::with_capacity(placements.len());
    let mut answers = Vec::with_capacity(placements.len());
    for p in &placements {
        let t = Instant::now();
        let got = hoods.reach(planet, p, 2);
        times.push(t.elapsed());
        answers.push(got.unwrap_or_default());
    }
    let (opened, read) = (OPENS.load(Ordering::Relaxed) - opens, hoods.counts().1 - reads);
    let mut entity = conn.prepare("SELECT entity FROM is_a WHERE placement = ?1")?;
    let mut targets = conn.prepare("SELECT DISTINCT target FROM triggers WHERE placeable = ?1")?;
    let mut equal = 0;
    for (p, got) in placements.iter().zip(&answers) {
        let e: String = entity.query_row([p], |r| r.get(0))?;
        let mut want: BTreeSet<(String, u32)> = BTreeSet::from([(e.clone(), 1)]);
        let rows = targets.query_map([&e], |r| r.get::<_, String>(0))?;
        for t in rows {
            let t = t?;
            if t != *p && t != e {
                want.insert((t, 2));
            }
        }
        let got: BTreeSet<(String, u32)> = got.iter().cloned().collect();
        if got == want {
            equal += 1;
        } else if equal == 0 {
            println!("H2 first difference at {p}: hood {got:?} straight {want:?}");
        }
    }
    let (mid, top) = p50(times);
    println!("H2 reach(placement, 2) equals straight SQL: {equal} of {}; p50 {mid:?} p99 {top:?}; connections opened {opened}, store reads {read}",
        placements.len());
    let hood_call = mid;

    // H3: today's code on the same job.
    let run = |options: &Value, node: &str| -> Result<(Value, Duration)> {
        let mut input = Map::new();
        input.insert("node".to_owned(), json!(node));
        let t = Instant::now();
        let out = walk.run(options, &input)?;
        Ok((out.get("walk").cloned().unwrap_or(Value::Null), t.elapsed()))
    };
    let whole = walk_options(3, 100_000);
    let before = rss_mb();
    let (walked, cold) = run(&whole, AREA)?;
    let grew = rss_mb() - before;
    let warm: Vec<Duration> = (0..50).map(|_| run(&whole, AREA).map(|r| r.1)).collect::<Result<_>>()?;
    let (warm_mid, warm_top) = p50(warm);
    println!("H3a today's planet walk: {} nodes, cut {}; cold {cold:?}; warm call p50 {warm_mid:?} p99 {warm_top:?}; grew {grew:.1} MB",
        walked["nodes"].as_array().map_or(0, Vec::len), walked["cut"]);
    println!("H3a the hood's call is {:.0} times faster than today's warm call",
        warm_mid.as_secs_f64() / hood_call.as_secs_f64());
    let each = walk_options(2, 1000);
    let colds: Vec<Duration> = placements.iter().step_by(placements.len() / 2000).take(2000)
        .map(|p| run(&each, p).map(|r| r.1)).collect::<Result<_>>()?;
    let (cold_mid, cold_top) = p50(colds);
    println!("H3b today's walk per placement, cold: p50 {cold_mid:?} p99 {cold_top:?}; the hood's call is {:.0} times faster",
        cold_mid.as_secs_f64() / hood_call.as_secs_f64());

    // H5: what a batch costs, by case.
    let row = |from: String, to: String| json!({"placeable": from, "target": to, "kind": "toy"});
    let time_mine = |hoods: &Hoods, rows: &[(String, Value)]| -> Result<Duration> {
        let (events, writes) = batch(rows);
        let wrapper = Folding::new(Noop, writes, hoods.clone(), store_conn);
        let t = Instant::now();
        wrapper.append(&events).map_err(|e| format!("{e:?}"))?;
        Ok(t.elapsed())
    };
    let time_today = |hoods: &rannoch_graph::Hoods, rows: &[(String, Value)]| -> Result<Duration> {
        let (events, writes) = batch(rows);
        let wrapper = Warm::new(Noop, writes, hoods.clone());
        let t = Instant::now();
        wrapper.append(&events).map_err(|e| format!("{e:?}"))?;
        Ok(t.elapsed())
    };
    let per = |d: Duration| d.as_secs_f64() * 1e9 / 10_000.0;
    let nowhere: Vec<(String, Value)> = (0..10_000)
        .map(|i| ("triggers".to_owned(), row(format!("nohood{i}"), format!("x{i}")))).collect();
    let unwalked: Vec<(String, Value)> = (0..10_000)
        .map(|i| ("other".to_owned(), json!({"a": format!("a{i}"), "b": format!("b{i}")}))).collect();

    let a_mine = time_mine(&Hoods::new(Duration::from_secs(30)), &nowhere)?;
    let a_today = time_today(&rannoch_graph::Hoods::default(), &nowhere)?;
    println!("H5a no hood warm: this toy {a_mine:?} for the batch; today's Warm {a_today:?} ({:.0} ns a row)", per(a_today));

    let size = hoods.nodes(planet).map_or(0, |n| n.len());
    let b_mine = time_mine(&hoods, &unwalked)?;
    let b_today = time_today(&graph_hoods, &unwalked)?;
    println!("H5b rows into a table no hood walks: this toy {:.0} ns a row; today's Warm {:.0} ns a row", per(b_mine), per(b_today));
    let c_mine = time_mine(&hoods, &nowhere)?;
    let c_today = time_today(&graph_hoods, &nowhere)?;
    let same = hoods.nodes(planet).map_or(0, |n| n.len()) == size;
    println!("H5c rows from nodes in no hood: this toy {:.0} ns a row, hood unchanged {same}; today's Warm {:.0} ns a row", per(c_mine), per(c_today));
    // Added after the first run, to tell the fold's cost from the wrapper's copy and parse.
    let parsed = |rows: &[(String, Value)]| -> Vec<rannoch_events::StoreRow> {
        rows.iter()
            .filter_map(|(t, r)| serde_json::from_value(json!({"store": {"table": t, "row": r}})).ok())
            .collect()
    };
    for (name, rows) in [("b", parsed(&unwalked)), ("c", parsed(&nowhere))] {
        let t = Instant::now();
        let folded = hoods.fold(&rows, &store_conn)?;
        println!("H5{name} the fold alone, rows already parsed: {:.0} ns a row ({folded:?})", per(t.elapsed()));
    }
    let (_, still_warm) = run(&whole, AREA)?;
    println!("H5c today's planet walk after b and c: {still_warm:?} (warm p50 was {warm_mid:?})");

    let last: Vec<String> = nodes.iter().filter(|(_, d)| **d == 3).map(|(n, _)| n.clone()).collect();
    let from_last: Vec<(String, Value)> = (0..10_000)
        .map(|i| ("triggers".to_owned(), row(last[i % last.len()].clone(), format!("beyond{i}")))).collect();
    let seeds = hoods.counts().0;
    let d_mine = time_mine(&hoods, &from_last)?;
    let after = hoods.nodes(planet).ok_or("planet gone")?;
    println!("H5d rows from the last hop: this toy {:.0} ns a row; hood unchanged {}; reseeded {}",
        per(d_mine), after == nodes, hoods.counts().0 != seeds);
    let d_today = time_today(&graph_hoods, &from_last)?;
    let (_, next) = run(&whole, AREA)?;
    println!("H5d today's Warm {:.0} ns a row; its next planet walk took {next:?}, {:.0} times its warm call",
        per(d_today), next.as_secs_f64() / warm_mid.as_secs_f64());

    let inside: Vec<String> = nodes.iter().filter(|(_, d)| **d == 2).map(|(n, _)| n.clone()).collect();
    let from_inside: Vec<(String, Value)> = (0..10_000)
        .map(|i| ("triggers".to_owned(), row(inside[i % inside.len()].clone(), format!("h5e:{i}")))).collect();
    {
        let load = Connection::open(&path)?;
        let tx = load.unchecked_transaction()?;
        for (_, r) in &from_inside {
            tx.execute("INSERT INTO triggers VALUES (?1, ?2, 'toy')",
                [r["placeable"].as_str().unwrap_or(""), r["target"].as_str().unwrap_or("")])?;
        }
        tx.commit()?;
    }
    let (opens, seeds) = (OPENS.load(Ordering::Relaxed), hoods.counts().0);
    let e_mine = time_mine(&hoods, &from_inside)?;
    let opened = OPENS.load(Ordering::Relaxed) - opens;
    let after = hoods.nodes(planet).ok_or("planet gone")?;
    println!("H5e rows from inside: this toy {:.0} ns a row; hood grew {} to {}; equals a fresh seed {}; reseeded {}; connections opened {opened}",
        per(e_mine), size, after.len(), after == fresh(&via)?, hoods.counts().0 != seeds);
    let (_, rewarm) = run(&whole, AREA)?;
    let e_today = time_today(&graph_hoods, &from_inside)?;
    let (_, next) = run(&whole, AREA)?;
    println!("H5e today's Warm {:.0} ns a row; its next planet walk took {next:?} (the rewarm before it {rewarm:?})", per(e_today));

    // H6: the same through real events.
    let seeds = hoods.counts().0;
    let after_id = mark(&conn)?;
    for (i, e) in inside.iter().take(200).enumerate() {
        send(41, json!({"placeable": e, "target": format!("h6a:{i}")}))?;
    }
    let twos = wait_twos(&conn, &after_id, 200)?;
    sleep(Duration::from_millis(300));
    let now = hoods.nodes(planet).ok_or("planet gone")?;
    let held = (0..200).filter(|i| now.get(&format!("h6a:{i}")) == Some(&3)).count();
    println!("H6a 200 trigger events, {twos} at their 2: the hood holds {held} of 200 at hop 3; equals a fresh seed {}; reseeded {}",
        now == fresh(&via)?, hoods.counts().0 != seeds);

    let mut st = conn.prepare("SELECT DISTINCT placeable FROM triggers")?;
    let outside: Vec<String> = st.query_map([], |r| r.get::<_, String>(0))?
        .filter_map(std::result::Result::ok).filter(|e| !now.contains_key(e)).take(200).collect();
    let after_id = mark(&conn)?;
    for (i, e) in outside.iter().enumerate() {
        let place = json!({"area": AREA, "placement": format!("h6b:{i}")});
        let isa = json!({"placement": format!("h6b:{i}"), "entity": e});
        if i < 100 {
            send(42, place)?;
            send(43, isa)?;
        } else {
            send(43, isa)?;
            send(42, place)?;
        }
    }
    let twos = wait_twos(&conn, &after_id, 2 * i64::try_from(outside.len())?)?;
    sleep(Duration::from_millis(300));
    let now = hoods.nodes(planet).ok_or("planet gone")?;
    let mut targets = conn.prepare("SELECT DISTINCT target FROM triggers WHERE placeable = ?1")?;
    let (mut first, mut second) = (0, 0);
    for (i, e) in outside.iter().enumerate() {
        let reached: Vec<String> = targets.query_map([e], |r| r.get::<_, String>(0))?
            .filter_map(std::result::Result::ok).collect();
        let whole = now.get(&format!("h6b:{i}")) == Some(&1)
            && now.get(e) == Some(&2)
            && reached.iter().all(|t| now.get(t).is_some_and(|d| *d <= 3));
        if whole && i < 100 {
            first += 1;
        } else if whole {
            second += 1;
        }
    }
    println!("H6b {} new placements of outside entities, {twos} events at their 2: whole in the hood, area row first {first} of 100, entity row first {second} of {}; equals a fresh seed {}; reseeded {}",
        outside.len(), outside.len().saturating_sub(100), now == fresh(&via)?, hoods.counts().0 != seeds);
    println!("hood at the end: nodes by hop {:?}; seeds {}, store reads {}", counts(&now), hoods.counts().0, hoods.counts().1);

    drop(send);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
