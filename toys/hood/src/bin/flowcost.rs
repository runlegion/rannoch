//! The JSON path's cost in the running app, measured as toys/typed measures the typed path:
//! 10,000 events each writing one row through the real store flow, with the planet hood warm;
//! the time the wrapper spends outside the inner append, per row.
//!
//! Usage: flowcost <dir> <spice.sqlite>

#[allow(dead_code)]
#[path = "../hood.rs"]
mod hood;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::sleep;
use std::time::{Duration, Instant};

use hood::{Folding, Hoods, NANOS, ROWS, Via};
use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage};
use rannoch_events::Events;
use rannoch_processor::{FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const AREA: &str = "137438986595";
const FLOWS: &str = r#"[
  ["trigger.json", {"name": "trigger", "ty": 41,
    "takes": {"placeable": "string", "target": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "triggers",
      "row": {"placeable": "$placeable", "target": "$target", "kind": "toy"}}}}]}],
  ["other.json", {"name": "other", "ty": 44, "takes": {"a": "string", "b": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other",
      "row": {"a": "$a", "b": "$b"}}}}]}]
]"#;

fn store_conn() -> std::result::Result<Connection, String> {
    Store::connection().map_err(|e| format!("{e:?}"))
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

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
    conn.execute_batch("
        CREATE TABLE in_area (area TEXT, placement TEXT, PRIMARY KEY (area, placement));
        CREATE TABLE is_a (placement TEXT PRIMARY KEY, entity TEXT);
        CREATE TABLE triggers (placeable TEXT, target TEXT, kind TEXT, PRIMARY KEY (placeable, target, kind));
        CREATE TABLE other (a TEXT, b TEXT, PRIMARY KEY (a, b));")?;
    {
        let load = Connection::open(&path)?;
        load.execute("ATTACH DATABASE ?1 AS spice", [format!("file:{spice}?mode=ro")])?;
        load.execute_batch("BEGIN;
             INSERT INTO in_area SELECT CAST(a.log_area_id AS TEXT), 'pl:' || p.area_dir_id || ':' || p.instance_id
               FROM spice.area_log_ids a JOIN spice.placements p ON p.area_dir_id = a.area_dir_id WHERE p.entity_fqn IS NOT NULL;
             INSERT INTO is_a SELECT 'pl:' || area_dir_id || ':' || instance_id, entity_fqn FROM spice.placements
               WHERE entity_fqn IS NOT NULL AND area_dir_id IN (SELECT area_dir_id FROM spice.area_log_ids);
             INSERT OR IGNORE INTO triggers SELECT placeable_fqn, target_fqn, kind FROM spice.placeable_triggers WHERE target_fqn <> '';
             COMMIT;")?;
    }
    let hoods = Hoods::new(Duration::from_secs(3600));
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let flows = check(&docs, &Vec::<Sig>::new()).map_err(|e| e.join("\n"))?;
    let processor: Processor<u16, Value> = Processor::new(&flows, Vec::new(), ready(&path)?)?;
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let writes = processor.writes();
    let events = Events::new(ready(&path)?, signal).with_writes(writes.clone());
    let append: Arc<dyn Append<u16, Value>> = Arc::new(Folding::new(events, writes, hoods.clone(), store_conn));
    let rannoch = Rannoch::open(Config { store: Some(store), append: Some(append), settings: None })
        .map_err(|e| format!("open: {e:?}"))?;
    let sender = rannoch.sender();
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), Arc::new(processor),
        Settings::new(Duration::from_millis(100)));
    let via = vec![Via::new("in_area", "area", "placement"), Via::new("is_a", "placement", "entity"),
        Via::new("triggers", "placeable", "target")];
    hoods.open(AREA, &via, 3, &store_conn)?;
    let case = |name: &str, each: &dyn Fn(usize) -> (u16, Value)| -> Result<()> {
        let after: String = conn.query_row("SELECT coalesce(max(id), '') FROM _events", [], |r| r.get(0))?;
        NANOS.store(0, Ordering::Relaxed);
        ROWS.store(0, Ordering::Relaxed);
        for i in 0..10_000 {
            let (ty, data) = each(i);
            let event = Event { id: Uuid::nil(), source: None, ty, data, run_at: None, status: Status::Added };
            sender.send(event).map_err(|e| format!("{e:?}"))?;
        }
        let start = Instant::now();
        loop {
            let n: i64 = conn.query_row("SELECT count(*) FROM _events WHERE id > ?1 AND status = 2", [&after], |r| r.get(0))?;
            if n >= 10_000 || start.elapsed() > Duration::from_secs(120) {
                break;
            }
            sleep(Duration::from_millis(50));
        }
        sleep(Duration::from_millis(300));
        let (nanos, rows) = (NANOS.load(Ordering::Relaxed), ROWS.load(Ordering::Relaxed));
        #[allow(clippy::cast_precision_loss)]
        let per = nanos as f64 / rows.max(1) as f64;
        println!("{name}: the wrapper looked at {rows} rows: {per:.0} ns a row");
        Ok(())
    };
    for round in 1..=3 {
        case(&format!("JSON path, round {round}, rows into a table no hood walks"),
            &|i| (44, json!({"a": format!("a{round}:{i}"), "b": "x"})))?;
        case(&format!("JSON path, round {round}, rows from nodes in no hood"),
            &|i| (41, json!({"placeable": format!("nohood{round}:{i}"), "target": format!("x{i}")})))?;
    }
    drop(case);
    drop(sender);
    rannoch.shutdown();
    let _ = queue.join();
    Ok(())
}
