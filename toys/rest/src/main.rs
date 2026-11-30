//! Toy: the open hood questions. Predictions were emitted to legion's uncertainty engine
//! before this ran (ids in predictions.txt). Built on the typed crates applied in place
//! (worktree typed-inplace).
//!
//! Usage: toy-rest <dir> <spice.sqlite>

mod hood;
#[path = "../../typed/src/hood.rs"]
mod mutex_hood;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use hood::{Carry, Declaration, Hoods, Shape};
use rannoch_core::{Append, Config, Event, Rannoch, Sender, Status, Storage};
use rannoch_events::{Events, Fold, StoreRow};
use rannoch_processor::{Action, FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The app's own ty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ty {
    Trigger = 41,
    Place = 42,
    Isa = 43,
    Reach = 50,
    Walked = 60,
    Queried = 70,
}

impl From<Ty> for u16 {
    fn from(ty: Ty) -> Self {
        ty as Self
    }
}

impl TryFrom<u16> for Ty {
    type Error = ();
    fn try_from(n: u16) -> std::result::Result<Self, ()> {
        Ok(match n {
            41 => Self::Trigger,
            42 => Self::Place,
            43 => Self::Isa,
            50 => Self::Reach,
            60 => Self::Walked,
            70 => Self::Queried,
            _ => return Err(()),
        })
    }
}

const AREA: &str = "137438986595";
const ONTOLOGY: &str = "
    CREATE TABLE in_area (area TEXT, placement TEXT, PRIMARY KEY (area, placement));
    CREATE TABLE is_a (placement TEXT PRIMARY KEY, entity TEXT);
    CREATE TABLE triggers (placeable TEXT, target TEXT, kind TEXT, written INTEGER DEFAULT 1000,
        PRIMARY KEY (placeable, target, kind));
    CREATE TABLE placed (placement TEXT PRIMARY KEY, x REAL, y REAL, z REAL);";

const DECLARED: &str = r#"{"relations": {
    "in_area": {"table": "in_area", "from": "area", "to": "placement"},
    "is_a": {"table": "is_a", "from": "placement", "to": "entity", "back": true},
    "triggers": {"table": "triggers", "from": "placeable", "to": "target", "time": "written"}}}"#;

const FLOWS: &str = r#"[
  ["trigger.json", {"name": "trigger", "ty": 41,
    "takes": {"placeable": "string", "target": "string", "written": "number"},
    "steps": [{"do": "store", "with": {"store": {"table": "triggers",
      "row": {"placeable": "$placeable", "target": "$target", "kind": "toy", "written": "$written"}}}}]}],
  ["place.json", {"name": "place", "ty": 42, "takes": {"area": "string", "placement": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "in_area",
      "row": {"area": "$area", "placement": "$placement"}}}}]}],
  ["isa.json", {"name": "isa", "ty": 43, "takes": {"placement": "string", "entity": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "is_a",
      "row": {"placement": "$placement", "entity": "$entity"}}}}]}],
  ["queried.json", {"name": "queried", "ty": 70, "takes": {"query": "any"}, "steps": []}]
]"#;

static FOLDED: AtomicU64 = AtomicU64::new(0);

fn store_conn() -> std::result::Result<Connection, String> {
    Store::connection().map_err(|e| format!("{e:?}"))
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn rss_mb() -> f64 {
    let statm = fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages: f64 = statm.split_whitespace().nth(1).and_then(|p| p.parse().ok()).unwrap_or(0.0);
    pages * 4096.0 / 1_048_576.0
}

fn mid(mut times: Vec<Duration>) -> Duration {
    times.sort();
    times.get(times.len() / 2).copied().unwrap_or_default()
}

fn by_hop(nodes: &BTreeMap<String, u32>) -> [usize; 4] {
    let mut by = [0; 4];
    for d in nodes.values() {
        by[(*d as usize).min(3)] += 1;
    }
    by
}

fn fresh(shape: &Shape) -> Result<(BTreeMap<String, u32>, bool)> {
    let hoods = Hoods::new(Duration::from_secs(3600));
    let id = hoods.open(shape, &store_conn)?;
    Ok(hoods.nodes(id).ok_or("fresh hood gone")?)
}

fn mark(conn: &Connection) -> Result<String> {
    let id: Option<String> = conn.query_row("SELECT max(id) FROM _events", [], |r| r.get(0))?;
    Ok(id.unwrap_or_default())
}

fn wait_twos(conn: &Connection, after: &str, want: i64) -> Result<i64> {
    let sql = "SELECT count(*) FROM _events WHERE id > ?1 AND status = 2";
    let start = Instant::now();
    loop {
        let n: i64 = conn.query_row(sql, [after], |r| r.get(0))?;
        if n >= want || start.elapsed() > Duration::from_secs(180) {
            sleep(Duration::from_millis(300));
            return Ok(n);
        }
        sleep(Duration::from_millis(50));
    }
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
             INSERT INTO placed SELECT 'pl:' || area_dir_id || ':' || instance_id, log_x, log_y, log_z
               FROM spice.placements WHERE entity_fqn IS NOT NULL
               AND area_dir_id IN (SELECT area_dir_id FROM spice.area_log_ids);
             INSERT OR IGNORE INTO triggers (placeable, target, kind) SELECT placeable_fqn, target_fqn, kind
               FROM spice.placeable_triggers WHERE target_fqn <> '';
             COMMIT;",
        )?;
    }
    let declared = Declaration::parse(&serde_json::from_str(DECLARED)?);

    // S1, S2: the declaration, its index check, and what a backwards walk costs without one.
    let errors = declared.check(&conn)?;
    println!("S1 check before the index: {} error(s): {errors:?}", errors.len());
    let mut st = conn.prepare("SELECT DISTINCT entity FROM is_a LIMIT 200")?;
    let some: Vec<String> = st.query_map([], |r| r.get(0))?.filter_map(std::result::Result::ok).collect();
    let back = |label: &str| -> Result<Duration> {
        let hoods = Hoods::new(Duration::from_secs(3600));
        let start = Instant::now();
        let mut reached = 0;
        for e in &some {
            let shape = Shape { root: e.clone(), via: declared.via(&["is_a<-"])?, hops: 1, ..Shape::default() };
            let id = hoods.open(&shape, &store_conn)?;
            reached += hoods.nodes(id).map_or(0, |n| n.0.len() - 1);
        }
        let took = start.elapsed();
        println!("S2 200 hoods over is_a backwards, {label}: {took:?}, {reached} placements reached");
        Ok(took)
    };
    let without = back("no index on is_a(entity)")?;
    conn.execute_batch("CREATE INDEX is_a_entity ON is_a (entity)")?;
    let with = back("with the index")?;
    println!("S2 without the index it takes {:.0} times as long", without.as_secs_f64() / with.as_secs_f64());
    let errors = declared.check(&conn)?;
    println!("S1 check after the index: {} error(s): {errors:?}", errors.len());

    // The app, with the app's own ty.
    let hoods = Hoods::new(Duration::from_secs(3600));
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let sigs: Vec<Sig> = serde_json::from_str(rannoch_graph::SIGNATURES)?;
    let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
    let graph_hoods = rannoch_graph::Hoods::default();
    let actions = rannoch_graph::actions(&graph_hoods);
    let walk = actions.iter().find(|a| a.sig().action == "walk").cloned().ok_or("no walk step")?;
    let processor: Processor<Ty, Value> = Processor::new(&flows, Vec::new(), ready(&path)?)?;
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let folding = hoods.clone();
    let fold = Fold(Arc::new(move |rows| match folding.fold(rows, &store_conn) {
        Ok(done) => {
            FOLDED.fetch_add(done.folded as u64, Ordering::Relaxed);
        }
        Err(e) => eprintln!("fold failed: {e}"),
    }));
    let events = Events::new(ready(&path)?, signal).with_writes(processor.writes()).with_fold(fold);
    let append: Arc<dyn Append<Ty, Value>> = Arc::new(events);
    let rannoch = Rannoch::open(Config { store: Some(store), append: Some(append), settings: None })
        .map_err(|e| format!("open: {e:?}"))?;
    let sender: Sender<Ty, Value> = rannoch.sender();
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), Arc::new(processor),
        Settings::new(Duration::from_millis(100)));
    let send = |ty: Ty, data: Value| -> Result<()> {
        let event = Event { id: Uuid::nil(), source: None, ty, data, run_at: None, status: Status::Added };
        sender.send(event).map_err(|e| format!("{e:?}"))?;
        Ok(())
    };
    let trigger = |from: &str, to: String, written: i64| {
        send(Ty::Trigger, json!({"placeable": from, "target": to, "written": written}))
    };

    // S3: rows carried, and a backwards relation, for warden's match on position.
    let plain = Shape { root: AREA.to_owned(), via: declared.via(&["in_area", "is_a", "triggers"])?, hops: 3, ..Shape::default() };
    let carried = Shape {
        via: declared.via(&["in_area", "is_a", "is_a<-", "triggers"])?,
        carry: vec![Carry { table: "placed".to_owned(), key: "placement".to_owned(),
            columns: vec!["x".to_owned(), "y".to_owned(), "z".to_owned()] }],
        ..plain.clone()
    };
    let before = rss_mb();
    let start = Instant::now();
    let rows_hood = hoods.open(&carried, &store_conn)?;
    let (nodes, _) = hoods.nodes(rows_hood).ok_or("gone")?;
    println!("S3 hood with rows and is_a backwards: seeded in {:?}, grew {:.1} MB, nodes by hop {:?}",
        start.elapsed(), rss_mb() - before, by_hop(&nodes));
    let placements: Vec<&String> = nodes.iter().filter(|(n, d)| **d == 1 && n.starts_with("pl:")).map(|(n, _)| n).collect();
    let sample: Vec<&String> = placements.iter().step_by((placements.len() / 2000).max(1)).take(2000).copied().collect();
    let mut point = conn.prepare("SELECT p.x, p.y, p.z, i.entity FROM placed p JOIN is_a i ON i.placement = p.placement WHERE p.placement = ?1")?;
    let mut others = conn.prepare(
        "SELECT a.placement, p.x, p.y, p.z FROM in_area a JOIN is_a i ON i.placement = a.placement
         JOIN placed p ON p.placement = a.placement WHERE a.area = ?1 AND i.entity = ?2")?;
    let near = |at: [f64; 3], row: &[f64; 3]| -> Option<f64> {
        let d2: f64 = (0..3).map(|k| (at[k] - row[k]).powi(2)).sum();
        (d2 <= 100.0).then_some(d2)
    };
    let (mut equal, mut times) = (0, Vec::new());
    for p in &sample {
        let (x, y, z, entity): (f64, f64, f64, String) = point.query_row([p], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        let at = [x + 1.0, y, z];
        let t = Instant::now();
        let e = hoods.over(rows_hood, p, "is_a", |to, _, _| Some(to.to_owned())).and_then(|v| v.into_iter().next());
        let best = e.as_deref().and_then(|e| hoods.over(rows_hood, e, "is_a<-", |to, depth, row| {
            let row = row?;
            let xyz = [row[0].as_f64()?, row[1].as_f64()?, row[2].as_f64()?];
            (depth == 1).then(|| near(at, &xyz)).flatten().map(|d| (d, to.to_owned()))
        }));
        let got = best.and_then(|c| c.into_iter().min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))).map(|c| c.1);
        times.push(t.elapsed());
        let rows = others.query_map([AREA, entity.as_str()], |r| Ok((r.get::<_, String>(0)?, [r.get(1)?, r.get(2)?, r.get(3)?])))?;
        let want = rows.filter_map(std::result::Result::ok).filter_map(|(id, xyz)| near(at, &xyz).map(|d| (d, id)))
            .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))).map(|c| c.1);
        equal += usize::from(got == want && got.is_some());
    }
    println!("S3 nearest placement of the entity within 10 units: equals straight SQL {equal} of {}; p50 {:?}", sample.len(), mid(times));

    // S8: query next to send with the app's own ty; the caller builds the log event.
    let after = mark(&conn)?;
    let query = |node: &str, log: &dyn Fn(Value) -> Event<Ty, Value>| -> Result<usize> {
        let options = json!({"via": {"is_a": {"from": "placement", "to": "entity"},
            "triggers": {"from": "placeable", "to": "target"}}, "hops": 2, "cap": 100});
        let mut input = Map::new();
        input.insert("node".to_owned(), json!(node));
        let out = walk.run(&options, &input)?;
        let reached = out["walk"]["nodes"].as_array().map_or(0, Vec::len);
        sender.send(log(json!({"query": {"do": "walk", "with": options, "node": node}}))).map_err(|e| format!("{e:?}"))?;
        Ok(reached)
    };
    let mut answered = 0;
    for p in sample.iter().take(100) {
        let reached = query(p, &|data| Event { id: Uuid::nil(), source: None, ty: Ty::Queried, data, run_at: None, status: Status::Added })?;
        answered += usize::from(reached >= 1);
    }
    wait_twos(&conn, &after, 100)?;
    let logged: i64 = conn.query_row(
        "SELECT count(*) FROM _events e WHERE e.id > ?1 AND e.ty = 70 AND e.status = 0 AND e.source IS NULL
         AND EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status = 2)", [&after], |r| r.get(0))?;
    println!("S8 app's own ty enum: {answered} of 100 queries answered; {logged} log events of ty Queried at their 2");

    // S5: a hood as of a time.
    let inside: Vec<String> = hoods.nodes(rows_hood).ok_or("gone")?.0.iter()
        .filter(|(n, d)| **d == 2 && !n.starts_with("pl:")).map(|(n, _)| n.clone()).collect();
    let as_of = Shape { at: Some(2000), ..plain.clone() };
    let (then_hood, now_hood) = (hoods.open(&as_of, &store_conn)?, hoods.open(&plain, &store_conn)?);
    let (then_before, now_before) = (hoods.nodes(then_hood).ok_or("gone")?.0, hoods.nodes(now_hood).ok_or("gone")?.0);
    let after = mark(&conn)?;
    for (i, e) in inside.iter().take(200).enumerate() {
        trigger(e, format!("s5:{i}"), 3000)?;
    }
    wait_twos(&conn, &after, 200)?;
    let (then_after, now_after) = (hoods.nodes(then_hood).ok_or("gone")?.0, hoods.nodes(now_hood).ok_or("gone")?.0);
    println!("S5 as of 2000: unchanged {}; equals a fresh as-of seed {}; holds {} of the 200 later targets. No as-of: gained {} of 200; equals a fresh seed {}",
        then_after == then_before, then_after == fresh(&as_of)?.0,
        (0..200).filter(|i| then_after.contains_key(&format!("s5:{i}"))).count(),
        now_after.len() - now_before.len(), now_after == fresh(&plain)?.0);

    // S4: a cap.
    let capped = Shape { cap: Some(5000), ..plain.clone() };
    let cap_hood = hoods.open(&capped, &store_conn)?;
    let (cap_nodes, cut) = hoods.nodes(cap_hood).ok_or("gone")?;
    let seeds = hoods.seeds();
    let after = mark(&conn)?;
    for i in 0..200 {
        send(Ty::Place, json!({"area": AREA, "placement": format!("s4:{i}")}))?;
    }
    wait_twos(&conn, &after, 200)?;
    let (cap_after, cut_after) = hoods.nodes(cap_hood).ok_or("gone")?;
    let (want, want_cut) = fresh(&capped)?;
    println!("S4 cap 5,000: holds {} nodes besides the root, cut {cut}; after 200 rows from its root: equals a fresh capped seed {}, cut {cut_after} (fresh {want_cut}); seeded again {} times",
        cap_nodes.len() - 1, cap_after == want, hoods.seeds() - seeds);

    // S6: the graph toy's P8, ported.
    let after_all = mark(&conn)?;
    let mut held = 0;
    for step in 0..10 {
        let after = mark(&conn)?;
        for i in 0..500 {
            let n = step * 500 + i;
            trigger(&inside[n % inside.len()], format!("s6:{n}"), 1000)?;
        }
        wait_twos(&conn, &after, 500)?;
        held += usize::from(hoods.nodes(now_hood).ok_or("gone")?.0 == fresh(&plain)?.0);
    }
    let rows_before: i64 = conn.query_row("SELECT count(*) FROM triggers", [], |r| r.get(0))?;
    let folded_before = FOLDED.load(Ordering::Relaxed);
    let after = mark(&conn)?;
    for n in 0..5000 {
        trigger(&inside[n % inside.len()], format!("s6:{n}"), 1000)?;
    }
    let again = wait_twos(&conn, &after, 5000)?;
    let rows_after: i64 = conn.query_row("SELECT count(*) FROM triggers", [], |r| r.get(0))?;
    let _ = after_all;
    println!("S6 5,000 one-event writes: equal to a fresh seed at {held} of 10 checkpoints. Sent again, {again} at their 2: rows added {}, folded {}; equals a fresh seed {}",
        rows_after - rows_before, FOLDED.load(Ordering::Relaxed) - folded_before,
        hoods.nodes(now_hood).ok_or("gone")?.0 == fresh(&plain)?.0);

    // S7: many callers, one lock against a read-write lock.
    let placements: Arc<Vec<String>> = Arc::new(placements.iter().map(|p| (*p).clone()).collect());
    let inside = Arc::new(inside);
    let row_of = |from: &str, n: usize| -> StoreRow {
        serde_json::from_value(json!({"store": {"table": "triggers",
            "row": {"placeable": from, "target": format!("s7:{n}"), "kind": "toy", "written": 1000}}}))
            .unwrap_or_else(|e| panic!("{e}"))
    };
    let one_lock = mutex_hood::Hoods::new(Duration::from_secs(3600));
    let old_via = vec![mutex_hood::Via::new("in_area", "area", "placement"),
        mutex_hood::Via::new("is_a", "placement", "entity"), mutex_hood::Via::new("triggers", "placeable", "target")];
    let one_id = one_lock.open(AREA, &old_via, 3, &store_conn)?;
    let rw = Hoods::new(Duration::from_secs(3600));
    let rw_id = rw.open(&plain, &store_conn)?;
    let mut base = [0u64; 2];
    for threads in [1usize, 2, 4, 8] {
        for (which, label) in [(0usize, "one mutex"), (1, "read-write lock")] {
            let (stop, calls) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(0)));
            let mut handles = Vec::new();
            for t in 0..threads {
                let (stop, calls, placements) = (stop.clone(), calls.clone(), placements.clone());
                let (one_lock, rw) = (one_lock.clone(), rw.clone());
                handles.push(std::thread::spawn(move || {
                    let (mut i, mut n) = (t * 7919, 0u64);
                    while !stop.load(Ordering::Relaxed) {
                        let p = &placements[i % placements.len()];
                        if which == 0 {
                            std::hint::black_box(one_lock.reach(one_id, p, 2));
                        } else {
                            std::hint::black_box(rw.reach(rw_id, p, 2));
                        }
                        i += 1;
                        n += 1;
                    }
                    calls.fetch_add(n, Ordering::Relaxed);
                }));
            }
            let start = Instant::now();
            let mut n = threads * 100_000 + which * 50_000;
            while start.elapsed() < Duration::from_secs(2) {
                let row = row_of(&inside[n % inside.len()], n);
                if which == 0 {
                    one_lock.fold(&[&row], &store_conn)?;
                } else {
                    rw.fold(&[&row], &store_conn)?;
                }
                n += 1;
                sleep(Duration::from_millis(2));
            }
            stop.store(true, Ordering::Relaxed);
            for h in handles {
                let _ = h.join();
            }
            let total = calls.load(Ordering::Relaxed);
            if threads == 1 {
                base[which] = total;
            }
            #[allow(clippy::cast_precision_loss)]
            let ratio = total as f64 / base[which].max(1) as f64;
            println!("S7 {label}, {threads} reader thread(s): {} calls/s, {ratio:.2} times one thread", total / 2);
        }
    }

    drop(query);
    drop(trigger);
    drop(send);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
