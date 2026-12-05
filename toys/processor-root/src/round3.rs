//! Round 3 (predictions-round3.md): workers, lanes, a crash, typed config, checked queries.

use crate::flows::{self as f};
use crate::pool::{self, Lane, Pool, Procs, Stats, connect, now_ms, send};
use crate::root::{Ctx, Event, Processor};
use crate::westwind::{self, ACCEPT_ORDER, PAYMENT_REQUEST};
use rusqlite::{Connection, params};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS cpu_rows (unit INTEGER, i INTEGER, v INTEGER, PRIMARY KEY (unit, i));
CREATE TABLE IF NOT EXISTS write_rows (unit INTEGER, i INTEGER, v INTEGER, PRIMARY KEY (unit, i));
CREATE TABLE IF NOT EXISTS slow_delivered (id INTEGER PRIMARY KEY, at INTEGER);
CREATE TABLE IF NOT EXISTS sleepy_rows (unit INTEGER, i INTEGER);
";

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

pub const CPU: u16 = 1000;
pub const WRITE: u16 = 1001;
pub const SLOW: u16 = 1002;
pub const SLEEPY: u16 = 1003;

struct CpuUnit;
impl Processor for CpuUnit {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let unit = ev.data["unit"].as_i64().unwrap_or(0);
        let start = Instant::now();
        let mut x = unit as u64 | 1;
        while start.elapsed() < Duration::from_millis(10) {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        }
        let mut ins = ctx.store().prepare_cached("INSERT INTO cpu_rows VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING").map_err(e)?;
        for i in 0..100_i64 {
            ins.execute(params![unit, i, (x >> 8) as i64 ^ i]).map_err(e)?;
        }
        Ok(())
    }
}

struct WriteUnit;
impl Processor for WriteUnit {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let unit = ev.data["unit"].as_i64().unwrap_or(0);
        let mut ins = ctx.store().prepare_cached("INSERT INTO write_rows VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING").map_err(e)?;
        for i in 0..10_000_i64 {
            ins.execute(params![unit, i, i * 7]).map_err(e)?;
        }
        Ok(())
    }
}

struct SlowHook;
impl Processor for SlowHook {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        std::thread::sleep(Duration::from_secs(2));
        let now = ctx.now();
        ctx.store().execute("INSERT INTO slow_delivered VALUES (?1, ?2) ON CONFLICT DO NOTHING", params![ev.data["id"].as_i64(), now_ms().max(now)]).map_err(e)?;
        Ok(())
    }
}

/// Writes its rows, then sleeps 3 s before returning: a crash in that sleep must lose the rows.
pub struct Sleepy;
impl Processor for Sleepy {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let unit = ev.data["unit"].as_i64().unwrap_or(0);
        let mut ins = ctx.store().prepare_cached("INSERT INTO sleepy_rows VALUES (?1, ?2)").map_err(e)?;
        for i in 0..100_i64 {
            ins.execute(params![unit, i]).map_err(e)?;
        }
        drop(ins);
        std::thread::sleep(Duration::from_secs(3));
        Ok(())
    }
}

fn fresh(name: &str) -> String {
    let dir = format!("{}/r3", crate::dir());
    let _ = std::fs::create_dir_all(&dir);
    let path = format!("{dir}/{name}.db");
    for ext in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{path}{ext}"));
    }
    let c = connect(&path).unwrap();
    c.execute_batch(westwind::SCHEMA).unwrap();
    c.execute_batch(f::SCHEMA).unwrap();
    c.execute_batch(SCHEMA).unwrap();
    c.execute_batch(
        "INSERT INTO products VALUES ('dornish-red', 1000000), ('dragonglass', 1000000);
         INSERT INTO customers VALUES ('greyjoy', 'good', NULL), ('fastpay', 'good', 0);",
    )
    .unwrap();
    path
}

fn procs(list: Vec<(u16, Arc<dyn Processor>)>) -> Procs {
    Arc::new(list.into_iter().collect())
}

fn pool(path: &str, procs: Procs, lanes: Vec<Lane>, lease_ms: i64) -> Pool {
    Pool { path: path.to_owned(), procs, lanes, lease_ms, stats: Arc::new(Stats::default()) }
}

fn one(c: &Connection, sql: &str) -> i64 {
    c.query_row(sql, [], |r| r.get(0)).unwrap_or(-9)
}

fn lane(name: &'static str, tys: Vec<u16>, workers: usize) -> Lane {
    Lane { name, tys, workers }
}

fn stats(p: &Pool) -> String {
    format!("ran {}, conflicts {}, failures {}", p.stats.ran.load(Ordering::Relaxed), p.stats.conflicts.load(Ordering::Relaxed), p.stats.failures.load(Ordering::Relaxed))
}

/// The child half of C1: claim the sleepy event and get killed mid-sleep.
pub fn crash_child(path: &str) {
    let p = pool(path, procs(vec![(SLEEPY, Arc::new(Sleepy))]), vec![lane("crash", vec![SLEEPY], 1)], 2_000);
    p.run_until_idle();
}

pub fn run() {
    let only_w6 = std::env::var("TOY_ONLY_W6").is_ok();
    // W1: fan-out with 4 workers, 20 times.
    let mut checks = Vec::new();
    let mut summary = String::new();
    for run in 0..if only_w6 { 0 } else { 20 } {
        let path = fresh("w1");
        let p = pool(&path, procs(vec![(f::ARCHIVE, Arc::new(f::Archive)), (f::UNIT, Arc::new(f::Unit)), (f::CHECK, Arc::new(f::Check))]),
            vec![lane("load", vec![f::ARCHIVE, f::UNIT, f::CHECK], 4)], 30_000);
        let c = connect(&path).unwrap();
        send(&c, f::ARCHIVE, &json!({"archive": "a", "units": 5000}), 0).unwrap();
        let t = Instant::now();
        p.run_until_idle();
        checks.push(one(&c, "SELECT count(*) FROM _events WHERE ty = 202"));
        if run == 0 {
            summary = format!("units done {}, not 2: {}, {} ms, {}", one(&c, "SELECT count(*) FROM unit_done"),
                one(&c, "SELECT count(*) FROM _events WHERE status != 2"), t.elapsed().as_millis(), stats(&p));
        }
    }
    println!("W1 fan-out x20 on 4 workers: check events per run {checks:?}; first run: {summary}");

    // W2: 500 joins, both facts at the same instant, 4 workers.
    let path = fresh("w2");
    let p = pool(&path, procs(vec![(f::PAYMENT_OK, Arc::new(f::Join)), (f::STOCK_OK, Arc::new(f::Join)), (f::SHIP_READY, Arc::new(f::ShipReady))]),
        vec![lane("orders", vec![f::PAYMENT_OK, f::STOCK_OK, f::SHIP_READY], 4)], 30_000);
    let c = connect(&path).unwrap();
    for n in 0..500 {
        let o = json!({"order_id": format!("j{n}")});
        send(&c, f::PAYMENT_OK, &o, 0).unwrap();
        send(&c, f::STOCK_OK, &o, 0).unwrap();
    }
    p.run_until_idle();
    println!("W2 500 joins on 4 workers: release events {}, most for one order {}, orders released {}; {}",
        one(&c, "SELECT count(*) FROM _events WHERE ty = 302"),
        one(&c, "SELECT max(n) FROM (SELECT count(*) n FROM _events WHERE ty = 302 GROUP BY json_extract(data, '$.order_id'))"),
        one(&c, "SELECT count(*) FROM ship_ready"), stats(&p));

    // W3 and W4: speedup, CPU-bound and write-bound.
    for (name, ty, proc_) in [("W3 cpu-bound", CPU, Arc::new(CpuUnit) as Arc<dyn Processor>), ("W4 write-bound", WRITE, Arc::new(WriteUnit) as Arc<dyn Processor>)] {
        let mut times = Vec::new();
        let mut st = String::new();
        for workers in [1, 4] {
            let path = fresh(&format!("{ty}-{workers}"));
            let p = pool(&path, procs(vec![(ty, proc_.clone())]), vec![lane("units", vec![ty], workers)], 30_000);
            let c = connect(&path).unwrap();
            for unit in 0..400 {
                send(&c, ty, &json!({"unit": unit}), 0).unwrap();
            }
            let t = Instant::now();
            p.run_until_idle();
            times.push(t.elapsed().as_secs_f64());
            st = format!("{}; rows {}", stats(&p), one(&c, if ty == CPU { "SELECT count(*) FROM cpu_rows" } else { "SELECT count(*) FROM write_rows" }));
        }
        println!("{name}: 1 worker {:.2} s, 4 workers {:.2} s, speedup {:.2}x; 4-worker {st}", times[0], times[1], times[0] / times[1]);
    }

    // W6: cancel and paid at the same instant, 300 orders, 4 workers.
    let path = fresh("w6");
    let order_procs = procs(vec![(ACCEPT_ORDER, Arc::new(westwind::AcceptOrder)), (PAYMENT_REQUEST, Arc::new(westwind::PaymentSide))]);
    let w6_workers: usize = std::env::var("TOY_W6_WORKERS").ok().and_then(|v| v.parse().ok()).unwrap_or(4);
    let p = pool(&path, order_procs.clone(), vec![lane("orders", vec![ACCEPT_ORDER, PAYMENT_REQUEST], w6_workers)], 30_000);
    let c = connect(&path).unwrap();
    for n in 0..300 {
        let mut o = crate::order("greyjoy");
        o["order_id"] = json!(format!("w{n}"));
        send(&c, ACCEPT_ORDER, &o, 0).unwrap();
    }
    p.run_until_idle();
    let at = now_ms();
    for n in 0..300 {
        let base = json!({"order_id": format!("w{n}"), "customer_id": "greyjoy", "total": 3180, "payment_id": format!("pay-w{n}")});
        let mut paid = base.clone();
        paid["state"] = json!("paid");
        let mut cancel = base;
        cancel["state"] = json!("cancel");
        let (a, b) = if n % 2 == 0 { (paid, cancel) } else { (cancel, paid) };
        send(&c, ACCEPT_ORDER, &a, at).unwrap();
        send(&c, ACCEPT_ORDER, &b, at).unwrap();
    }
    p.run_until_idle();
    let both = one(&c, "SELECT count(*) FROM shipments s WHERE EXISTS (SELECT 1 FROM releases r WHERE r.order_id = s.order_id)");
    println!("W6 cancel and paid together, 300 orders, {w6_workers} workers: shipped and released {both}; shipped {}, released orders {}, refunds {}, too_late {}; {}",
        one(&c, "SELECT count(*) FROM shipments"), one(&c, "SELECT count(DISTINCT order_id) FROM releases"), one(&c, "SELECT count(*) FROM refunds"),
        one(&c, "SELECT count(*) FROM cancellations WHERE outcome = 'too_late'"), stats(&p));

    // L1: a slow webhook lane beside an orders lane.
    let path = fresh("l1");
    let mut list: Vec<(u16, Arc<dyn Processor>)> = vec![(ACCEPT_ORDER, Arc::new(westwind::AcceptOrder)), (PAYMENT_REQUEST, Arc::new(westwind::PaymentSide))];
    list.push((SLOW, Arc::new(SlowHook)));
    let p = pool(&path, procs(list), vec![lane("orders", vec![ACCEPT_ORDER, PAYMENT_REQUEST], 2), lane("webhooks", vec![SLOW], 1)], 30_000);
    let c = connect(&path).unwrap();
    for n in 0..20 {
        send(&c, SLOW, &json!({"id": n}), 0).unwrap();
    }
    for n in 0..100 {
        let mut o = crate::order("fastpay");
        o["order_id"] = json!(format!("l{n}"));
        send(&c, ACCEPT_ORDER, &o, 0).unwrap();
    }
    let start = now_ms();
    let watch = {
        let path = path.clone();
        std::thread::spawn(move || {
            let c = connect(&path).unwrap();
            loop {
                if one(&c, "SELECT count(*) FROM shipments") >= 100 {
                    return (now_ms() - start, one(&c, "SELECT count(*) FROM slow_delivered"));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };
    p.run_until_idle();
    let (orders_ms, hooks_then) = watch.join().unwrap();
    println!("L1 lanes: 100 orders shipped at {orders_ms} ms, when {hooks_then} of 20 webhooks were done; all webhooks done at {} ms",
        now_ms() - start);

    // C1: a crash mid-event.
    let path = fresh("c1");
    let c = connect(&path).unwrap();
    send(&c, SLEEPY, &json!({"unit": 7}), 0).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap()).args(["crash-child", &path]).spawn().unwrap();
    std::thread::sleep(Duration::from_secs(1));
    let claimed = one(&c, "SELECT status FROM _events");
    child.kill().unwrap();
    let _ = child.wait();
    let rows_after_kill = one(&c, "SELECT count(*) FROM sleepy_rows");
    let t = Instant::now();
    let p = pool(&path, procs(vec![(SLEEPY, Arc::new(Sleepy))]), vec![lane("crash", vec![SLEEPY], 1)], 2_000);
    p.run_until_idle();
    println!("C1 crash: status while the child held it {claimed}; rows after kill -9 {rows_after_kill}; reclaimed and done in {:.1} s; rows {} (distinct {}); event status {}",
        t.elapsed().as_secs_f64(), one(&c, "SELECT count(*) FROM sleepy_rows"), one(&c, "SELECT count(*) FROM (SELECT DISTINCT unit, i FROM sleepy_rows)"),
        one(&c, "SELECT status FROM _events"));

    // K1: typed config, 4 injected errors.
    let good = r#"[{"ty":100,"processor":"accept_order","lane":"orders"},{"ty":131,"processor":"payment_side","lane":"orders"},
        {"ty":400,"processor":"deliver","lane":"webhooks","with":{"url":"https://ravens.example/hook","timeout_ms":5000}},
        {"ty":900,"processor":"nightly","lane":"timers","with":{"at_hour":2}}]"#;
    let bad = r#"[{"ty":100,"processor":"acept_order","lane":"orders"},{"ty":131,"processor":"payment_side","lane":"orders"},
        {"ty":400,"processor":"deliver","lane":"webhooks","with":{"timeout_ms":5000}},
        {"ty":900,"processor":"nightly","lane":"timers","with":{"at_hour":"two"}},
        {"ty":131,"processor":"payment_side","lane":"orders"}]"#;
    match crate::config::load(good) {
        Ok(l) => println!("K1 good config: {} processors in lanes {:?}", l.procs.len(), { let mut k: Vec<_> = l.lanes.keys().cloned().collect(); k.sort(); k }),
        Err(errs) => println!("K1 good config FAILED: {errs:?}"),
    }
    match crate::config::load(bad) {
        Ok(_) => println!("K1 bad config: loaded (should not)"),
        Err(errs) => println!("K1 bad config: {} errors at load:\n    {}", errs.len(), errs.join("\n    ")),
    }

    // K2: every query against the schema, then one bad one.
    let c = connect(&fresh("k2")).unwrap();
    c.execute_batch(crate::facefx::SCHEMA).unwrap();
    let lists: Vec<(&str, &[(&str, &str)])> = vec![("accept_order", westwind::queries::QUERIES), ("facefx", crate::facefx::queries::QUERIES), ("flows", f::q::QUERIES)];
    match crate::config::check_queries(&c, &lists) {
        Ok(n) => println!("K2 queries: all {n} prepare against the schema"),
        Err(errs) => println!("K2 queries FAILED: {errs:?}"),
    }
    let mut with_bad = lists.clone();
    let bad_q: &[(&str, &str)] = &[("SHIPPED_BY", "SELECT shipper FROM shipments WHERE order_id = ?1")];
    with_bad.push(("pick_shipper", bad_q));
    match crate::config::check_queries(&c, &with_bad) {
        Ok(n) => println!("K2 with a bad query: {n} passed (should not)"),
        Err(errs) => println!("K2 with a bad query: {}", errs.join("; ")),
    }

    let root = include_str!("root.rs");
    println!("P9 root.rs: {} lines, {} `use crate::` lines", root.lines().count(), root.lines().filter(|l| l.contains("use crate::")).count());
    let _ = pool::work_one;
    let _: Option<HashMap<u16, u16>> = None;
}
