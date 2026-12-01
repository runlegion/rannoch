//! Toy: a flow carries what its steps produced. A later step, an answer and the next event's
//! payload take a value from the flow's values, with no read of the store. Predictions were
//! emitted before this ran (predictions-carry.tsv, prediction-ids-carry.tsv).
//!
//! Usage: carry <dir>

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

const SETTINGS: &str = "[lane.queries]\ntys = [88, 89]\nevents = false\n";

const SIGS: &str = r#"[
  {"action": "add", "takes": {"a": "number", "b": "number"}, "gives": {"sum": "number"}},
  {"action": "twice", "takes": {"sum": "number"}, "gives": {"twice": "number"}}
]"#;

const FLOWS: &str = r#"[
  ["ask.json", {"name": "ask", "ty": 88, "takes": {"a": "number", "b": "number", "query": "string"},
    "steps": [{"do": "later"},
      {"do": "emit", "next": {"ty": 51, "shape": {"a": "$a", "b": "$b", "query": "$query"}}}]}],
  ["work.json", {"name": "work", "ty": 51, "takes": {"a": "number", "b": "number", "query": "string"},
    "steps": [{"do": "add"},
      {"do": "store", "with": {"store": {"table": "sums", "row": {"a": "$a", "b": "$b", "sum": "$sum"}}}},
      {"do": "twice"}, {"do": "answer"}]}],
  ["ask2.json", {"name": "ask2", "ty": 89, "takes": {"a": "number", "b": "number", "query": "string"},
    "steps": [{"do": "later"},
      {"do": "emit", "next": {"ty": 52, "shape": {"a": "$a", "b": "$b", "query": "$query"}}}]}],
  ["first.json", {"name": "first", "ty": 52, "takes": {"a": "number", "b": "number", "query": "string"},
    "steps": [{"do": "add", "next": {"ty": 53, "shape": {"sum": "$sum", "query": "$query"}}}]}],
  ["second.json", {"name": "second", "ty": 53, "takes": {"sum": "number", "query": "string"},
    "steps": [{"do": "twice"}, {"do": "answer"}]}]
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

/// Doubles the sum it is given in its input; it reads nothing else.
impl Action for Seen {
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
    let dir = PathBuf::from(std::env::args().nth(1).ok_or("usage: carry <dir>")?);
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
    conn.execute_batch("CREATE TABLE sums (a INTEGER, b INTEGER, sum INTEGER, PRIMARY KEY (a, b))")?;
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
    // V1: four steps in one event's flow; the answer holds what the steps produced.
    let mut answers = Vec::new();
    let mut right = 0;
    for i in 0..100_i64 {
        let got = ask(88, json!({"a": i, "b": 1000}))?;
        right += usize::from(got["sum"] == json!(i + 1000) && got["twice"] == json!(2 * (i + 1000)));
        answers.push((i, got["sum"].as_i64().unwrap_or(-1)));
    }
    println!("V1 100 runs of add, store, twice, answer in one flow: {right} answers hold the right sum and the right doubled sum; no step reads the store");
    println!("V1 sample answer: {}", ask(88, json!({"a": 5000, "b": 1}))?);

    // V2: the next event's payload carries the value.
    let right = (0..100_i64).filter(|i| ask(89, json!({"a": i, "b": 7})).is_ok_and(|v| v["twice"] == json!(2 * (i + 7)) && v["sum"] == json!(i + 7))).count();
    println!("V2 100 runs where one flow adds and sends the sum on, and the next doubles and answers: {right} answers hold the right doubled sum");

    // V3: the rows landed with their 2s.
    sleep(Duration::from_millis(500));
    let mut st = conn.prepare("SELECT sum FROM sums WHERE a = ?1 AND b = 1000")?;
    let landed = answers.iter().filter(|(a, sum)| st.query_row([a], |r| r.get::<_, i64>(0)).is_ok_and(|s| s == *sum)).count();
    let rows: i64 = conn.query_row("SELECT count(*) FROM sums WHERE b = 1000", [], |r| r.get(0))?;
    println!("V3 afterwards the store holds {rows} rows for those 100 runs; {landed} hold the sum their run answered with");
    drop(st);

    drop(ask);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
