//! Runs the predictions in ../predictions.md and prints what happened.

mod cal;
mod config;
mod pool;
mod round3;
mod round5;
mod round6;
mod round7;
mod bench;
mod facefx;
mod flows;
#[cfg(feature = "kessel")]
mod kessel_unit;
mod queue;
mod root;
mod round2;
mod westwind;

use queue::Queue;
use root::{Ctx, Event, FlowState, Processor};
use rusqlite::Connection;
use serde_json::json;
use std::sync::atomic::{AtomicU32, Ordering};
use std::collections::HashMap;
use std::time::Instant;
use westwind::{ACCEPT_ORDER, DAY, PAYMENT_REQUEST};

/// Test-only: runs the inner processor, then fails its first `fails` calls whose state is
/// `state` (or every call when `state` is empty), so whatever it wrote must roll back.
struct Flaky<P> {
    inner: P,
    state: &'static str,
    fails: u32,
    seen: AtomicU32,
}

impl<P: Processor> Processor for Flaky<P> {
    fn process(&self, event: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        self.inner.process(event, ctx)?;
        if self.state.is_empty() || event.data.state() == self.state {
            let n = self.seen.fetch_add(1, Ordering::SeqCst);
            if n < self.fails {
                return Err(format!("injected failure {}", n + 1));
            }
        }
        Ok(())
    }
}

fn flaky<P>(inner: P, state: &'static str, fails: u32) -> Flaky<P> {
    Flaky { inner, state, fails, seen: AtomicU32::new(0) }
}

fn dir() -> String {
    std::env::var("TOY_DIR").unwrap_or_else(|_| "target/toy-db".into())
}

fn fresh(name: &str, procs: HashMap<u16, Box<dyn Processor>>) -> Queue {
    let path = format!("{}/{name}.db", dir());
    let _ = std::fs::create_dir_all(dir());
    let _ = std::fs::remove_file(&path);
    let q = Queue::open(&path, procs).expect("open");
    q.conn.execute_batch(westwind::SCHEMA).expect("westwind schema");
    q.conn.execute_batch(facefx::SCHEMA).expect("facefx schema");
    q.conn.execute_batch(flows::SCHEMA).expect("flows schema");
    q.conn
        .execute_batch(
            "INSERT INTO products VALUES ('dornish-red', 100), ('dragonglass', 10);
             INSERT INTO customers VALUES ('stark', 'good', 60000), ('greyjoy', 'good', NULL),
               ('bolton', 'good', 345600000), ('baratheon', 'bad', 60000), ('fastpay', 'good', 0);",
        )
        .expect("seed");
    q
}

fn westwind_procs(order: Box<dyn Processor>) -> HashMap<u16, Box<dyn Processor>> {
    let mut m: HashMap<u16, Box<dyn Processor>> = HashMap::new();
    m.insert(ACCEPT_ORDER, order);
    m.insert(PAYMENT_REQUEST, Box::new(westwind::PaymentSide));
    m
}

fn order(customer: &str) -> serde_json::Value {
    json!({"state": "place", "order_id": "o1", "customer_id": customer, "lines": [
        {"product_id": "dornish-red", "quantity": 12, "unit_price": 40},
        {"product_id": "dragonglass", "quantity": 3, "unit_price": 900}]})
}

fn count(c: &Connection, t: &str) -> i64 {
    c.query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get(0)).unwrap_or(-9)
}

fn on_hand(c: &Connection, p: &str) -> i64 {
    c.query_row(
        "SELECT p.units_in_stock - coalesce((SELECT sum(r.quantity) FROM reservations r WHERE r.product_id = p.id
           AND NOT EXISTS (SELECT 1 FROM releases x WHERE x.order_id = r.order_id AND x.product_id = r.product_id)), 0)
         FROM products p WHERE p.id = ?1",
        [p],
        |r| r.get(0),
    )
    .unwrap_or(-9)
}

fn events(c: &Connection) -> String {
    let mut st = c.prepare("SELECT ty, json_extract(data, '$.state'), run_at, status FROM _events ORDER BY run_at, id").unwrap();
    let rows = st
        .query_map([], |r| {
            let ty: i64 = r.get(0)?;
            let state: Option<String> = r.get(1)?;
            let at: i64 = r.get(2)?;
            let status: i64 = r.get(3)?;
            let at = if at >= DAY { format!("+{}d", at / DAY) } else if at > 0 { format!("+{at}ms") } else { String::new() };
            Ok(format!("{ty} {}{at}={status}", state.unwrap_or_default()))
        })
        .unwrap();
    rows.map(Result::unwrap).collect::<Vec<_>>().join(", ")
}

fn tables(c: &Connection) -> String {
    let t = ["orders", "order_details", "reservations", "payments", "shipments", "releases", "refunds", "_failures"];
    let counts: Vec<String> = t.iter().map(|t| format!("{t} {}", count(c, t))).collect();
    format!("{}; on hand dornish-red {}, dragonglass {}", counts.join(", "), on_hand(c, "dornish-red"), on_hand(c, "dragonglass"))
}

fn report(name: &str, q: &Queue) {
    println!("{name}\n  events: {}\n  rows:   {}", events(&q.conn), tables(&q.conn));
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("crash-child") {
        round3::crash_child(&args[2]);
        return;
    }
    if args.get(1).map(String::as_str) == Some("bench") {
        bench::run();
        return;
    }
    if args.get(1).map(String::as_str) == Some("round7") {
        round7::run();
        return;
    }
    if args.get(1).map(String::as_str) == Some("round6") {
        round6::run();
        return;
    }
    if args.get(1).map(String::as_str) == Some("round5") {
        round5::run();
        return;
    }
    if args.get(1).map(String::as_str) == Some("round3") {
        round3::run();
        return;
    }
    let far = 10 * DAY;

    let mut q = fresh("p1", westwind_procs(Box::new(westwind::AcceptOrder)));
    q.send(ACCEPT_ORDER, &order("stark"), 0).unwrap();
    q.run(far).unwrap();
    report("P1 happy path", &q);

    let mut q = fresh("p2", westwind_procs(Box::new(westwind::AcceptOrder)));
    q.send(ACCEPT_ORDER, &order("greyjoy"), 0).unwrap();
    q.run(far).unwrap();
    report("P2 unpaid", &q);

    let mut q = fresh("p3", westwind_procs(Box::new(flaky(westwind::AcceptOrder, "reserve", 2))));
    q.send(ACCEPT_ORDER, &order("stark"), 0).unwrap();
    q.run(far).unwrap();
    report("P3 reserve fails twice after writing", &q);

    let mut q = fresh("p3b", westwind_procs(Box::new(flaky(westwind::AcceptOrder, "reserve", 99))));
    q.send(ACCEPT_ORDER, &order("stark"), 0).unwrap();
    q.run(far).unwrap();
    report("P3b reserve always fails", &q);

    let mut q = fresh("p4", westwind_procs(Box::new(westwind::AcceptOrder)));
    q.send(ACCEPT_ORDER, &order("bolton"), 0).unwrap();
    q.run(far).unwrap();
    report("P4 pays at +4d", &q);

    let mut q = fresh("p5", westwind_procs(Box::new(westwind::AcceptOrder)));
    q.send(ACCEPT_ORDER, &order("stark"), 0).unwrap();
    q.run(0).unwrap();
    let before = events(&q.conn);
    drop(q);
    let mut q = Queue::open(&format!("{}/p5.db", dir()), westwind_procs(Box::new(westwind::AcceptOrder))).unwrap();
    q.run(far).unwrap();
    println!("P5 restart after: {before}");
    report("P5 reopened and run on", &q);

    let mut q = fresh("p8", westwind_procs(Box::new(westwind::AcceptOrder)));
    q.send(ACCEPT_ORDER, &order("baratheon"), 0).unwrap();
    q.run(far).unwrap();
    report("P8 bad standing", &q);

    for scale in [1, 2] {
        let mut m: HashMap<u16, Box<dyn Processor>> = HashMap::new();
        m.insert(facefx::FACEFX, Box::new(facefx::Facefx));
        let mut q = fresh(&format!("p6-{scale}"), m);
        q.send(facefx::FACEFX, &json!({"unit": "4ed202b8", "scale": scale}), 0).unwrap();
        let t = Instant::now();
        q.run(0).unwrap();
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        let rows = count(&q.conn, "spice_node") + count(&q.conn, "spice_fact") + count(&q.conn, "spice_value");
        println!("P6 facefx unit x{scale}: {rows} rows in one event, {ms:.1} ms, status {}", events(&q.conn));
    }

    let mut m: HashMap<u16, Box<dyn Processor>> = HashMap::new();
    m.insert(facefx::FACEFX, Box::new(flaky(facefx::Facefx, "", 1)));
    let mut q = fresh("p7", m);
    q.send(facefx::FACEFX, &json!({"unit": "4ed202b8"}), 0).unwrap();
    q.run(0).unwrap();
    let after_fail = count(&q.conn, "spice_node") + count(&q.conn, "spice_fact") + count(&q.conn, "spice_value");
    q.run(10_000).unwrap();
    let after_retry = count(&q.conn, "spice_node") + count(&q.conn, "spice_fact") + count(&q.conn, "spice_value");
    println!("P7 unit fails after writing: {after_fail} rows after the failure, {after_retry} after the retry; {}", events(&q.conn));

    let root = include_str!("root.rs");
    let crate_uses = root.lines().filter(|l| l.contains("use crate::")).count();
    println!("P9 root.rs: {} lines, {crate_uses} `use crate::` lines", root.lines().count());

    println!("\n== round 2 ==");
    round2::run();
}
