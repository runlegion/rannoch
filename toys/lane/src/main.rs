//! Toy: a lane that carries queries. A query is a flow run with no event behind it, on a lane
//! with `events = false`, and its caller gets what the flow gives when the flow is done.
//! Predictions were emitted to legion's uncertainty engine before this ran (predictions.tsv,
//! prediction-ids.tsv). The crates are branch toys/query-lane, rannoch main at 6467bdb with the
//! lane setting, a query call on the sender, and a flow run that needs no event.
//!
//! Usage: toy-lane <dir>

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use rannoch_core::{Append, Ask, Config, Event, Rannoch, Status, Storage};
use rannoch_events::Events;
use rannoch_processor::{Action, FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const SETTINGS: &str = "[lane.queries]\ntys = [80, 81, 82, 83, 84, 85]\nevents = false\n";

const SIGS: &str = r#"[
  {"action": "add", "takes": {"a": "number", "b": "number"}, "gives": {"sum": "number"}},
  {"action": "nap", "takes": {"ms": "number"}, "gives": {"napped": "number"}}
]"#;

const FLOWS: &str = r#"[
  ["other.json", {"name": "other", "ty": 44, "takes": {"a": "string", "b": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other", "row": {"a": "$a", "b": "$b"}}}}]}],
  ["relay.json", {"name": "relay", "ty": 45, "takes": {"a": "string"},
    "steps": [{"do": "emit", "next": {"ty": 44, "shape": {"a": "$a", "b": "relayed"}}}]}],
  ["sum.json", {"name": "sum", "ty": 80, "takes": {"a": "number", "b": "number"},
    "steps": [{"do": "add"}]}],
  ["writer.json", {"name": "writer", "ty": 81, "takes": {"a": "string"},
    "steps": [{"do": "emit", "next": {"ty": 44, "shape": {"a": "$a", "b": "sent"}}}]}],
  ["chain.json", {"name": "chain", "ty": 82, "takes": {"a": "string"},
    "steps": [{"do": "emit", "next": {"ty": 45, "shape": {"a": "$a"}}}]}],
  ["direct.json", {"name": "direct", "ty": 83, "takes": {"a": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "other", "row": {"a": "$a", "b": "direct"}}}}]}],
  ["waiter.json", {"name": "waiter", "ty": 84, "takes": {"a": "string"},
    "steps": [{"do": "emit", "next": {"wait": {"for": 44, "key": "$a", "within_ms": 500,
      "next": {"ty": 44, "shape": {"a": "$a", "b": "matched"}},
      "timeout": {"ty": 44, "shape": {"a": "$a", "b": "timeout"}}}}}]}],
  ["slow.json", {"name": "slow", "ty": 85, "takes": {"ms": "number"}, "steps": [{"do": "nap"}]}]
]"#;

struct Add(Sig);
struct Nap(Sig);

impl Action for Add {
    fn sig(&self) -> &Sig {
        &self.0
    }
    fn run(&self, _: &Value, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let n = |f: &str| input.get(f).and_then(Value::as_i64).ok_or(format!("{f} is not a number"));
        Ok(Map::from_iter([("sum".to_owned(), json!(n("a")? + n("b")?))]))
    }
}

impl Action for Nap {
    fn sig(&self) -> &Sig {
        &self.0
    }
    fn run(&self, _: &Value, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let ms = input.get("ms").and_then(Value::as_u64).ok_or("ms is not a number")?;
        // The run is a blocking task of rannoch's runtime, so it waits on tokio's time.
        tokio::runtime::Handle::current().block_on(tokio::time::sleep(Duration::from_millis(ms)));
        Ok(Map::from_iter([("napped".to_owned(), json!(ms))]))
    }
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

fn count(conn: &Connection, sql: &str) -> Result<i64> {
    Ok(conn.query_row(sql, [], |r| r.get(0))?)
}

#[allow(clippy::too_many_lines)]
fn main() -> Result<()> {
    let dir = PathBuf::from(std::env::args().nth(1).ok_or("usage: toy-lane <dir>")?);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let (path, settings) = (dir.join("store.db"), dir.join("rannoch.config.toml"));
    fs::write(&settings, SETTINGS)?;
    rannoch_settings::load(&settings).map_err(|e| format!("settings: {e:?}"))?;
    println!("settings: {}", SETTINGS.trim().replace('\n', "; "));
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    if store.pending().map_err(|e| format!("{e:?}"))? {
        store.apply().map_err(|e| format!("{e:?}"))?;
    }
    let conn = ready(&path)?;
    conn.execute_batch("CREATE TABLE other (a TEXT, b TEXT, PRIMARY KEY (a, b))")?;
    let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
    let sigs: Vec<Sig> = serde_json::from_str(SIGS)?;
    let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
    let actions: Vec<Arc<dyn Action>> = vec![Arc::new(Add(sigs[0].clone())), Arc::new(Nap(sigs[1].clone()))];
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
    let rows = |b: &str| count(&conn, &format!("SELECT count(*) FROM other WHERE b = '{b}'"));
    let has = |a: &str, b: &str| -> Result<bool> {
        Ok(conn.query_row("SELECT EXISTS (SELECT 1 FROM other WHERE a = ?1 AND b = ?2)", [a, b], |r| r.get(0))?)
    };

    // A1: a flow run with no event.
    let before = count(&conn, "SELECT count(*) FROM _events")?;
    let start = Instant::now();
    let mut right = 0;
    for i in 0..1000_i64 {
        let got = ask(80, json!({"a": i, "b": 7}))?;
        right += usize::from(got["sum"] == json!(i + 7) && got["a"] == json!(i));
    }
    let took = start.elapsed();
    sleep(Duration::from_millis(200));
    let after = count(&conn, "SELECT count(*) FROM _events")?;
    println!("A1 1,000 queries of the sum flow: {right} gave the flow's values with the right sum, in {took:?}; rows in _events before {before}, after {after}");
    println!("A1 sample answer: {}", ask(80, json!({"a": 2, "b": 3}))?);

    // A2: a query whose flow sends an event.
    let mut there = 0;
    for i in 0..200 {
        ask(81, json!({"a": format!("w{i}")}))?;
        there += usize::from(has(&format!("w{i}"), "sent")?);
    }
    sleep(Duration::from_millis(200));
    let exact = count(&conn, "SELECT count(*) FROM (SELECT e.id FROM _events e LEFT JOIN _events s ON s.source = e.id
        WHERE e.ty = 44 AND e.source IS NULL AND json_extract(e.data, '$.b') = 'sent' GROUP BY e.id
        HAVING sum(s.status = 1) = 1 AND sum(s.status = 2) = 1 AND sum(s.status = -1) = 0)")?;
    let own = count(&conn, "SELECT count(*) FROM _events WHERE ty BETWEEN 80 AND 85")?;
    println!("A2 200 queries whose flow sends an event: the row was in the store when the query returned for {there}; events sent with exactly one 1 and one 2: {exact}; rows of any query ty in _events: {own}");

    // A3: a chain of two.
    let mut there = 0;
    for i in 0..100 {
        ask(82, json!({"a": format!("c{i}")}))?;
        there += usize::from(has(&format!("c{i}"), "relayed")?);
    }
    println!("A3 100 queries whose flow's event sends another: the row was in the store when the query returned for {there}");

    // A4: what each door refuses.
    let event = Event { id: Uuid::nil(), source: None, ty: 80u16, data: json!({"a": 1, "b": 2}), run_at: None, status: Status::Added };
    let sent = sender.send(event);
    let asked = sender.query(44u16, json!({"a": "x", "b": "y"}));
    println!("A4 send of an event whose ty is on the query lane: {:?}; query of a ty that is not: {:?}",
        sent.map_err(|e| e.to_string()), asked.map(|_| "accepted").map_err(|e| e.to_string()));

    // A5: a store step in the query's own flow.
    let mut returned = 0;
    for i in 0..50 {
        returned += usize::from(ask(83, json!({"a": format!("d{i}")})).is_ok());
    }
    sleep(Duration::from_millis(300));
    println!("A5 50 queries whose own flow has a store step: {returned} returned; rows written by them: {}", rows("direct")?);

    // A6: a wait in the query's flow.
    println!("A6 a query whose flow has a wait: {:?}", ask(84, json!({"a": "wq"})));

    // B1, B2: fan-out.
    let done = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let waits: Vec<_> = (0..64).map(|_| sender.query(85u16, json!({"ms": 300}))).collect::<std::result::Result<_, _>>().map_err(|e| e.to_string())?;
    let quick = Instant::now();
    let got = ask(80, json!({"a": 20, "b": 22}))?;
    let quick = quick.elapsed();
    for wait in waits {
        if wait.blocking_recv().is_ok_and(|r| r.is_ok()) {
            done.fetch_add(1, Ordering::Relaxed);
        }
    }
    println!("B1 64 queries of 300 ms each, sent together: {} returned, all within {:?}", done.load(Ordering::Relaxed), start.elapsed());
    println!("B2 a quick query sent while they ran returned {} in {quick:?}", got["sum"]);

    // B3: rate.
    let start = Instant::now();
    let threads: Vec<_> = (0..8).map(|t| {
        let sender = sender.clone();
        std::thread::spawn(move || {
            let mut ok = 0u64;
            for i in 0..1250_i64 {
                let wait = sender.query(80u16, json!({"a": i, "b": t}));
                ok += u64::from(wait.is_ok_and(|w| w.blocking_recv().is_ok_and(|r| r.is_ok())));
            }
            ok
        })
    }).collect();
    let ok: u64 = threads.into_iter().map(|t| t.join().unwrap_or(0)).sum();
    let took = start.elapsed();
    #[allow(clippy::cast_precision_loss)]
    let rate = ok as f64 / took.as_secs_f64();
    println!("B3 10,000 quick queries from 8 threads: {ok} answered in {took:?}: {rate:.0} queries a second");

    drop(ask);
    drop(sender);
    rannoch.shutdown();
    let joined = queue.join();
    println!("stopped: {}", if joined.is_ok() { "clean" } else { "queue error" });
    Ok(())
}
