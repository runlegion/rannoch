//! Round 6 (predictions-round6.md): the wiring. Each event type goes to one step, and each of the
//! step's named outlets goes to an event type, checked at load, listing every error.

use crate::queue::Queue;
use crate::root::{Ctx, Event, Processor};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

struct Accept;
impl Processor for Accept {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let outlet = if ev.data["standing"] == "good" { "accepted" } else { "refused" };
        ctx.out(outlet, ev.data.clone());
        Ok(())
    }
    fn outlets(&self) -> &'static [&'static str] {
        &["accepted", "refused"]
    }
}

struct TakePayment;
impl Processor for TakePayment {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.out("paid", ev.data.clone());
        Ok(())
    }
    fn outlets(&self) -> &'static [&'static str] {
        &["paid"]
    }
}

struct Notify;
impl Processor for Notify {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute("INSERT INTO notices (order_id) VALUES (?1)", [ev.data["order"].as_str()]).map_err(e)?;
        Ok(())
    }
}

struct Ship;
impl Processor for Ship {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute("INSERT INTO shipments (order_id) VALUES (?1)", [ev.data["order"].as_str()]).map_err(e)?;
        Ok(())
    }
}

/// Writes a row, then puts an event on an outlet it never declared.
struct Stray;
impl Processor for Stray {
    fn process(&self, _ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute("INSERT INTO notices (order_id) VALUES ('stray')", []).map_err(e)?;
        ctx.out("sideways", json!({}));
        Ok(())
    }
    fn outlets(&self) -> &'static [&'static str] {
        &["onward"]
    }
}

fn steps() -> HashMap<String, Box<dyn Processor>> {
    let mut m: HashMap<String, Box<dyn Processor>> = HashMap::new();
    m.insert("accept".into(), Box::new(Accept));
    m.insert("take_payment".into(), Box::new(TakePayment));
    m.insert("notify".into(), Box::new(Notify));
    m.insert("ship".into(), Box::new(Ship));
    m.insert("stray".into(), Box::new(Stray));
    m
}

type Wired = (HashMap<u16, Box<dyn Processor>>, HashMap<u16, HashMap<String, u16>>);

/// Checks the wiring against the steps and returns each type's step and outlets, or every error.
fn wire(doc: &Value, mut steps: HashMap<String, Box<dyn Processor>>) -> Result<Wired, Vec<String>> {
    let mut errors = Vec::new();
    let entries = doc.as_array().cloned().unwrap_or_default();
    let taken: BTreeSet<u64> = entries.iter().filter_map(|x| x["on"].as_u64()).collect();
    let mut seen = BTreeSet::new();
    let mut procs = HashMap::new();
    let mut wiring = HashMap::new();
    for x in &entries {
        let on = x["on"].as_u64().unwrap_or(0);
        let name = x["step"].as_str().unwrap_or("");
        if !seen.insert(on) {
            errors.push(format!("ty {on} is wired twice"));
            continue;
        }
        let Some(step) = steps.remove(name) else {
            errors.push(format!("ty {on}: no step named {name}"));
            continue;
        };
        let outs: HashMap<String, u16> = x["out"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.as_u64().unwrap_or(0) as u16))
            .collect();
        for declared in step.outlets() {
            if !outs.contains_key(*declared) {
                errors.push(format!("ty {on} ({name}): outlet {declared} is not wired"));
            }
        }
        let mut names: Vec<&String> = outs.keys().collect();
        names.sort();
        for outlet in names {
            if !step.outlets().contains(&outlet.as_str()) {
                errors.push(format!("ty {on} ({name}): outlet {outlet} is wired but {name} has no such outlet"));
            }
            let to = u64::from(outs[outlet]);
            if !taken.contains(&to) {
                errors.push(format!("ty {on} ({name}): outlet {outlet} goes to ty {to}, which no step takes"));
            }
        }
        procs.insert(on as u16, step);
        wiring.insert(on as u16, outs);
    }
    if errors.is_empty() { Ok((procs, wiring)) } else { Err(errors) }
}

fn open(name: &str, wired: Wired) -> Queue {
    let dir = std::env::var("TOY_DIR").unwrap_or_else(|_| "target/toy-db".into());
    let path = format!("{dir}/{name}.db");
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::remove_file(&path);
    let (procs, wiring) = wired;
    let mut q = Queue::open(&path, procs).expect("open");
    q.wiring = Some(wiring);
    q.conn.execute_batch("CREATE TABLE notices (order_id TEXT); CREATE TABLE shipments (order_id TEXT);").unwrap();
    q
}

fn count(q: &Queue, sql: &str) -> i64 {
    q.conn.query_row(sql, [], |r| r.get(0)).expect(sql)
}

pub fn run() {
    // O1: a wired flow.
    let good = json!([
        {"on": 100, "step": "accept", "out": {"accepted": 101, "refused": 102}},
        {"on": 101, "step": "take_payment", "out": {"paid": 103}},
        {"on": 102, "step": "notify"},
        {"on": 103, "step": "ship"},
    ]);
    match wire(&good, steps()) {
        Ok(wired) => {
            let mut q = open("r6-o1", wired);
            q.send(100, &json!({"order": "stark", "standing": "good"}), 0).unwrap();
            q.send(100, &json!({"order": "frey", "standing": "bad"}), 0).unwrap();
            q.run(i64::MAX).unwrap();
            let path = |order: &str| -> Vec<i64> {
                let mut st = q.conn.prepare("SELECT ty FROM _events WHERE json_extract(data, '$.order') = ?1 ORDER BY id").unwrap();
                st.query_map([order], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
            };
            println!(
                "O1 wired flow: good order ran {:?}, other ran {:?}; status 2: {}, -1: {}; shipments {}, notices {}",
                path("stark"),
                path("frey"),
                count(&q, "SELECT count(*) FROM _events WHERE status = 2"),
                count(&q, "SELECT count(*) FROM _events WHERE status = -1"),
                count(&q, "SELECT count(*) FROM shipments"),
                count(&q, "SELECT count(*) FROM notices"),
            );
        }
        Err(errors) => println!("O1 wired flow: refused at load: {errors:?}"),
    }

    // O2: five mistakes, all listed.
    let bad = json!([
        {"on": 100, "step": "accept", "out": {"accepted": 101, "lost": 103}},
        {"on": 101, "step": "take_payment", "out": {"paid": 199}},
        {"on": 101, "step": "notify"},
        {"on": 103, "step": "shipp"},
    ]);
    match wire(&bad, steps()) {
        Ok(_) => println!("O2 bad wiring: loaded"),
        Err(errors) => {
            println!("O2 bad wiring: refused at load with {} errors:", errors.len());
            for err in errors {
                println!("    {err}");
            }
        }
    }

    // O3: an outlet the step never declared.
    let stray = json!([
        {"on": 300, "step": "stray", "out": {"onward": 301}},
        {"on": 301, "step": "ship"},
    ]);
    match wire(&stray, steps()) {
        Ok(wired) => {
            let mut q = open("r6-o3", wired);
            q.send(300, &json!({}), 0).unwrap();
            q.run(i64::MAX).unwrap();
            let failures: Vec<String> = {
                let mut st = q.conn.prepare("SELECT error FROM _failures ORDER BY attempt").unwrap();
                st.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
            };
            println!(
                "O3 undeclared outlet: status {}, attempts {}, rows kept {}, events emitted {}; failures {failures:?}",
                count(&q, "SELECT status FROM _events WHERE ty = 300"),
                failures.len(),
                count(&q, "SELECT count(*) FROM notices"),
                count(&q, "SELECT count(*) FROM _events WHERE ty != 300"),
            );
        }
        Err(errors) => println!("O3 refused at load: {errors:?}"),
    }
}
