//! Toy: a flow step reports back. A run on a lane that carries no events has an id of its own;
//! `later` says its answer comes from another flow, and `answer`, in whatever flow runs it,
//! gives that flow's values to the run. Also what a step can see of a row stored earlier in the
//! same run, and in the event before it. Predictions were emitted before this ran
//! (predictions-report.tsv, prediction-ids-report.tsv).
//!
//! Usage: report <dir>

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::sleep;
use std::time::Duration;

use rannoch_core::{Append, Ask, Config, Rannoch, Storage};
use rannoch_events::Events;
use rannoch_processor::{Action, FlowDoc, Processor, REPORT_SIGNATURES, Sig, check, report_actions};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Map, Value, json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const SETTINGS: &str = "[lane.queries]\ntys = [80, 83, 86, 87]\nevents = false\n";

const SIGS: &str = r#"[
  {"action": "add", "takes": {"a": "number", "b": "number"}, "gives": {"sum": "number"}},
  {"action": "seen", "options": {"b": "string"}, "takes": {"a": "string"}, "gives": {"seen": "number"}}
]"#;

const FLOWS: &str = r#"[
  ["sum.json", {"name": "sum", "ty": 80, "takes": {"a": "number", "b": "number"},
    "steps": [{"do": "add"}]}],
  ["direct.json", {"name": "direct", "ty": 83, "takes": {"a": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other", "row": {"a": "$a", "b": "direct"}}}}]}],
  ["chain.json", {"name": "chain", "ty": 86, "takes": {"a": "string", "query": "string"},
    "steps": [{"do": "later"},
      {"do": "emit", "next": {"ty": 47, "shape": {"a": "$a", "query": "$query"}}}]}],
  ["relay.json", {"name": "relay", "ty": 47, "takes": {"a": "string", "query": "string"},
    "steps": [{"do": "emit", "next": {"ty": 48, "shape": {"a": "$a", "query": "$query"}}}]}],
  ["storer.json", {"name": "storer", "ty": 48, "takes": {"a": "string", "query": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other", "row": {"a": "$a", "b": "chain"}}},
      "next": {"ty": 49, "shape": {"a": "$a", "query": "$query", "by": "last"}}}]}],
  ["last.json", {"name": "last", "ty": 49, "takes": {"a": "string", "query": "string", "by": "string"},
    "steps": [{"do": "seen", "with": {"seen": {"b": "chain"}}}, {"do": "answer"}]}],
  ["same.json", {"name": "same", "ty": 87, "takes": {"a": "string", "query": "string"},
    "steps": [{"do": "later"},
      {"do": "emit", "next": {"ty": 50, "shape": {"a": "$a", "query": "$query"}}}]}],
  ["storeanswer.json", {"name": "storeanswer", "ty": 50, "takes": {"a": "string", "query": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other", "row": {"a": "$a", "b": "same"}}}},
      {"do": "seen", "with": {"seen": {"b": "same"}}}, {"do": "answer"}]}]
]"#;

struct Add(Sig);
struct Seen(Sig);

impl Action for Add {
    fn sig(&self) -> &Sig {
        &self.0
    }
    fn run(&self, _: &Value, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let n = |f: &str| input.get(f).and_then(Value::as_i64).ok_or(format!("{f} is not a number"));
        Ok(Map::from_iter([("sum".to_owned(), json!(n("a")? + n("b")?))]))
    }
}

/// Whether the store holds the row (a, b) at the moment the step runs: 1 or 0.
impl Action for Seen {
    fn sig(&self) -> &Sig {
        &self.0
    }
    fn run(&self, options: &Value, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let (a, b) = (input.get("a").and_then(Value::as_str).unwrap_or_default(), options["b"].as_str().unwrap_or_default());
        let conn = Store::connection().map_err(|e| format!("{e:?}"))?;
        let seen: i64 = conn
            .query_row("SELECT count(*) FROM other WHERE a = ?1 AND b = ?2", [a, b], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        Ok(Map::from_iter([("seen".to_owned(), json!(seen))]))
    }
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn main() -> Result<()> {
    let dir = PathBuf::from(std::env::args().nth(1).ok_or("usage: report <dir>")?);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let (path, settings) = (dir.join("store.db"), dir.join("rannoch.config.toml"));
    fs::write(&settings, SETTINGS)?;
    rannoch_settings::load(&settings).map_err(|e| format!("settings: {e:?}"))?;
    println!("branch toys/query-lane; settings: {}", SETTINGS.trim().replace('\n', "; "));
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending().map_err(|e| format!("{e:?}"))? {
        store.apply().map_err(|e| format!("{e:?}"))?;
    }
    let conn = ready(&path)?;
    conn.execute_batch("CREATE TABLE other (a TEXT, b TEXT, PRIMARY KEY (a, b))")?;
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let mut sigs: Vec<Sig> = serde_json::from_str(SIGS)?;
    let mine = sigs.clone();
    sigs.extend(serde_json::from_str::<Vec<Sig>>(REPORT_SIGNATURES)?);
    let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
    let mut actions: Vec<Arc<dyn Action>> = vec![Arc::new(Add(mine[0].clone())), Arc::new(Seen(mine[1].clone()))];
    actions.extend(report_actions());
    let processor: Arc<Processor<u16, Value>> = Arc::new(Processor::new(&flows, actions, ready(&path)?)?);
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal).with_writes(processor.writes());
    let append: Arc<dyn Append<u16, Value>> = Arc::new(events);
    let asks: Arc<dyn Ask<u16, Value>> = processor.clone();
    let rannoch = Rannoch::open(Config { store: Some(store), append: Some(append), asks: Some(asks), settings: None })
        .map_err(|e| format!("open: {e:?}"))?;
    let sender = rannoch.sender();
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), processor, Settings::new(Duration::from_millis(100)));
    let ask = |ty: u16, data: Value| -> std::result::Result<Value, String> {
        let wait = sender.query(ty, data).map_err(|e| format!("refused: {e}"))?;
        wait.blocking_recv().map_err(|e| e.to_string())?
    };
    let has = |a: &str, b: &str| -> Result<bool> {
        Ok(conn.query_row("SELECT EXISTS (SELECT 1 FROM other WHERE a = ?1 AND b = ?2)", [a, b], |r| r.get(0))?)
    };
    let events_rows = || -> Result<i64> { Ok(conn.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?) };

    // R4: a run that does not use `later` gives its own values.
    let before = events_rows()?;
    let right = (0..1000_i64).filter(|i| ask(80, json!({"a": i, "b": 7})).is_ok_and(|v| v["sum"] == json!(i + 7))).count();
    sleep(Duration::from_millis(200));
    println!("R4 1,000 runs with no `later`: {right} gave their own values with the right sum; rows in _events before {before}, after {}", events_rows()?);

    // R1, R2: a chain of three events, the last flow answers; the flow before it stored a row.
    let (mut answered, mut seen_inside, mut there) = (0, 0, 0);
    for i in 0..100 {
        let a = format!("c{i}");
        let got = ask(86, json!({"a": a}))?;
        answered += usize::from(got["a"] == json!(a) && got["by"] == json!("last"));
        seen_inside += usize::from(got["seen"] == json!(1));
        there += usize::from(has(&a, "chain")?);
    }
    println!("R1 100 runs whose answer comes from the last of three events: {answered} got the last flow's values, with the value asked with");
    println!("R2 the row the flow before it stored: seen by the answering flow when it ran {seen_inside} of 100; in the store when the caller got its answer {there} of 100");

    // R3, R7: the flow that stores is the one that answers, and reads the store after its store step.
    let (mut answered, mut seen_inside, mut there) = (0, 0, 0);
    for i in 0..100 {
        let a = format!("s{i}");
        let got = ask(87, json!({"a": a}))?;
        answered += usize::from(got["a"] == json!(a));
        seen_inside += usize::from(got["seen"] == json!(1));
        there += usize::from(has(&a, "same")?);
    }
    println!("R7 an event flow's step after its own store step saw the stored row {seen_inside} of 100 times ({answered} answered)");
    println!("R3 when the storing flow is the one that answers: the row was in the store when the caller got its answer {there} of 100");
    sleep(Duration::from_millis(300));
    let written: i64 = conn.query_row("SELECT count(*) FROM other WHERE b IN ('chain', 'same')", [], |r| r.get(0))?;
    println!("afterwards the store holds {written} of the 200 rows those flows stored");

    // R6: a store row from a run with no event.
    let outcomes: Vec<std::result::Result<Value, String>> = (0..50).map(|i| ask(83, json!({"a": format!("d{i}")}))).collect();
    let loud = outcomes.iter().filter(|o| o.as_ref().is_err_and(|e| e.contains("store row") && e.contains("no event"))).count();
    sleep(Duration::from_millis(300));
    let direct: i64 = conn.query_row("SELECT count(*) FROM other WHERE b = 'direct'", [], |r| r.get(0))?;
    println!("R6 50 runs with no event whose own flow has a store step: {loud} failed naming the store row and the missing event; rows written {direct}; the error: {:?}", outcomes.first());

    drop(ask);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
