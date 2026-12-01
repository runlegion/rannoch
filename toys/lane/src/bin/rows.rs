//! Toy: a query whose flow stores. A lane that carries no events hands a run's store rows to
//! the append itself, so a flow means the same there as on any lane. Predictions were emitted
//! before this ran (predictions-rows.tsv, prediction-ids-rows.tsv).
//!
//! Usage: rows <dir>

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::{Append, Ask, Config, Rannoch, Storage};
use rannoch_events::Events;
use rannoch_graph::{Hoods, Warm};
use rannoch_processor::{Action, FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Map, Value, json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const SETTINGS: &str = "[lane.queries]\ntys = [90, 91, 92, 93, 94]\nevents = false\n";

const SIGS: &str = r#"[
  {"action": "add", "takes": {"a": "number", "b": "number"}, "gives": {"sum": "number"}},
  {"action": "twice", "takes": {"sum": "number"}, "gives": {"twice": "number"}}
]"#;

const FLOWS: &str = r#"[
  ["keep.json", {"name": "keep", "ty": 90, "takes": {"a": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other", "row": {"a": "$a", "b": "kept"}}}}]}],
  ["sumrow.json", {"name": "sumrow", "ty": 91, "takes": {"a": "number", "b": "number"},
    "steps": [{"do": "add"},
      {"do": "store", "with": {"store": {"table": "sums", "row": {"a": "$a", "b": "$b", "sum": "$sum"}}}},
      {"do": "twice"}]}],
  ["reach.json", {"name": "reach", "ty": 92, "takes": {"node": "string"},
    "steps": [{"do": "walk", "with": {"walk": {"via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 1, "cap": 1000}}}]}],
  ["link.json", {"name": "link", "ty": 93, "takes": {"doc": "string", "cited": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "cites", "row": {"doc": "$doc", "cited": "$cited"}}}}]}],
  ["bad.json", {"name": "bad", "ty": 94, "takes": {"a": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "strict", "row": {"a": "$a"}}}}]}]
]"#;

struct Add(Sig);
struct Twice(Sig);

impl Action for Add {
    fn sig(&self) -> &Sig {
        &self.0
    }
    fn run(&self, _: &Value, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let n = |f: &str| input.get(f).and_then(Value::as_i64).ok_or(format!("{f} is not a number"));
        Ok(Map::from_iter([("sum".to_owned(), json!(n("a")? + n("b")?))]))
    }
}

impl Action for Twice {
    fn sig(&self) -> &Sig {
        &self.0
    }
    fn run(&self, _: &Value, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let sum = input.get("sum").and_then(Value::as_i64).ok_or("sum is not a number")?;
        Ok(Map::from_iter([("twice".to_owned(), json!(sum * 2))]))
    }
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn main() -> Result<()> {
    let dir = PathBuf::from(std::env::args().nth(1).ok_or("usage: rows <dir>")?);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let (path, settings) = (dir.join("store.db"), dir.join("rannoch.config.toml"));
    fs::write(&settings, SETTINGS)?;
    rannoch_settings::load(&settings).map_err(|e| format!("settings: {e:?}"))?;
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending().map_err(|e| format!("{e:?}"))? {
        store.apply().map_err(|e| format!("{e:?}"))?;
    }
    let conn = ready(&path)?;
    conn.execute_batch(
        "CREATE TABLE other (a TEXT, b TEXT, PRIMARY KEY (a, b));
         CREATE TABLE sums (a INTEGER, b INTEGER, sum INTEGER, PRIMARY KEY (a, b));
         CREATE TABLE cites (doc TEXT, cited TEXT, PRIMARY KEY (doc, cited));
         CREATE TABLE strict (a TEXT, b TEXT NOT NULL);",
    )?;
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let mine: Vec<Sig> = serde_json::from_str(SIGS)?;
    let mut sigs = mine.clone();
    sigs.extend(serde_json::from_str::<Vec<Sig>>(rannoch_graph::SIGNATURES)?);
    let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
    let hoods = Hoods::default();
    let mut actions: Vec<Arc<dyn Action>> = vec![Arc::new(Add(mine[0].clone())), Arc::new(Twice(mine[1].clone()))];
    actions.extend(rannoch_graph::actions(&hoods));
    let processor: Arc<Processor<u16, Value>> = Arc::new(Processor::new(&flows, actions, ready(&path)?)?);
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal).with_writes(processor.writes());
    let append: Arc<dyn Append<u16, Value>> = Arc::new(Warm::new(events, processor.writes(), hoods));
    let asks: Arc<dyn Ask<u16, Value>> = processor.clone();
    let rannoch = Rannoch::open(Config { store: Some(store), append: Some(append), asks: Some(asks), settings: None })
        .map_err(|e| format!("open: {e:?}"))?;
    let sender = rannoch.sender();
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), processor, Settings::new(Duration::from_millis(100)));
    let ask = |ty: u16, data: Value| -> std::result::Result<Value, String> {
        let wait = sender.query(ty, data).map_err(|e| format!("refused: {e}"))?;
        wait.blocking_recv().map_err(|e| e.to_string())?
    };
    let events_rows = || -> Result<i64> { Ok(conn.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?) };

    // W1: a query whose own flow stores.
    let before = events_rows()?;
    let (mut returned, mut there) = (0, 0);
    for i in 0..200 {
        let a = format!("k{i}");
        let got = ask(90, json!({"a": a}));
        returned += usize::from(got.is_ok_and(|v| v["a"] == json!(a)));
        let has: bool = conn.query_row("SELECT EXISTS (SELECT 1 FROM other WHERE a = ?1 AND b = 'kept')", [&a], |r| r.get(0))?;
        there += usize::from(has);
    }
    println!("W1 200 queries whose own flow has a store step: {returned} returned their values; the row was in the store when the query returned for {there}; rows in _events before {before}, after {}", events_rows()?);

    // W2: values and the row.
    let mut right = 0;
    for i in 0..100_i64 {
        let got = ask(91, json!({"a": i, "b": 1000}))?;
        let row: Option<i64> = conn.query_row("SELECT sum FROM sums WHERE a = ?1 AND b = 1000", [i], |r| r.get(0)).ok();
        right += usize::from(got["sum"] == json!(i + 1000) && got["twice"] == json!(2 * (i + 1000)) && row == Some(i + 1000));
    }
    println!("W2 100 queries of add, store, twice: {right} returned the right sum and doubled sum with the stored row holding that sum");

    // W3: a warm walk sees a row a query stored.
    let ids = |walk: &Value| -> Vec<String> {
        let nodes = walk["walk"]["nodes"].as_array().into_iter().flatten();
        nodes.filter_map(|n| n["id"].as_str().map(str::to_owned)).collect()
    };
    let (mut seen, mut warm_first) = (0, 0);
    for i in 0..100 {
        let (root, new) = (format!("r{i}"), format!("y{i}"));
        ask(93, json!({"doc": root, "cited": "x0"}))?;
        let first = ids(&ask(92, json!({"node": root}))?);
        ask(92, json!({"node": root}))?;
        warm_first += usize::from(first == vec!["x0".to_owned()]);
        ask(93, json!({"doc": root, "cited": new}))?;
        let after = ids(&ask(92, json!({"node": root}))?);
        seen += usize::from(after.contains(&new) && after.contains(&"x0".to_owned()));
    }
    println!("W3 100 roots: the walk made warm held only the first row for {warm_first}; after a query stored a second row from the root, the next walk held both for {seen}");

    // W5, a control added after the witness asked for it: is the walk warm at all?
    let (mut stale, mut fresh) = (0, 0);
    for i in 0..100 {
        let (root, by_sql, by_query) = (format!("c{i}"), format!("s{i}"), format!("q{i}"));
        ask(93, json!({"doc": root, "cited": "x0"}))?;
        ask(92, json!({"node": root}))?;
        conn.execute("INSERT INTO cites VALUES (?1, ?2)", [&root, &by_sql])?;
        let after_sql = ids(&ask(92, json!({"node": root}))?);
        stale += usize::from(after_sql == vec!["x0".to_owned()]);
        ask(93, json!({"doc": root, "cited": by_query}))?;
        let after_query = ids(&ask(92, json!({"node": root}))?);
        fresh += usize::from(after_query.len() == 3 && after_query.contains(&by_sql) && after_query.contains(&by_query));
    }
    println!("W5 100 roots: after a row inserted by SQL outside the append, the warm walk still held only the first row for {stale}; after a query then stored a row, the next walk held all three for {fresh}");

    // W4: a row the table refuses.
    let outcomes: Vec<std::result::Result<Value, String>> = (0..50).map(|i| ask(94, json!({"a": format!("b{i}")}))).collect();
    let failed = outcomes.iter().filter(|o| o.is_err()).count();
    let written: i64 = conn.query_row("SELECT count(*) FROM strict", [], |r| r.get(0))?;
    println!("W4 50 queries storing a row the table refuses: {failed} failed; rows written {written}; the error: {:?}", outcomes.first());

    drop(ask);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
