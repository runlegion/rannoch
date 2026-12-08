//! Round 2: twelve different flows (predictions-round2.md).

use crate::cal::{self, DAY};
use crate::flows::{self as f};
use crate::queue::Queue;
use crate::root::Processor;
use crate::westwind::{self, ACCEPT_ORDER};
use crate::{count, events, fresh, order, report, westwind_procs};
use rusqlite::Connection;
use serde_json::json;
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Instant;

type Procs = HashMap<u16, Box<dyn Processor>>;

fn procs(list: Vec<(u16, Box<dyn Processor>)>) -> Procs {
    list.into_iter().collect()
}

/// A hash over every row of every app table (not the queue's), to compare before and after.
fn knowledge(c: &Connection) -> u64 {
    let mut st = c.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '\\_%' ESCAPE '\\' ORDER BY name").unwrap();
    let tables: Vec<String> = st.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    let mut h = DefaultHasher::new();
    for t in tables {
        let mut st = c.prepare(&format!("SELECT * FROM {t}")).unwrap();
        let n = st.column_count();
        let mut rows: Vec<String> = st
            .query_map([], |r| {
                let cells: Vec<String> = (0..n).map(|i| format!("{:?}", r.get_ref(i).unwrap())).collect();
                Ok(cells.join("|"))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows.sort();
        (t, rows).hash(&mut h);
    }
    h.finish()
}

fn replay(name: &str, q: &mut Queue, roots: &[(u16, serde_json::Value)]) {
    let before = knowledge(&q.conn);
    let at = q.now;
    for (ty, data) in roots {
        q.send(*ty, data, at).unwrap();
    }
    q.run(at + 400 * DAY).unwrap();
    let after = knowledge(&q.conn);
    println!("R  {name}: knowledge {} after sending its root again", if before == after { "unchanged" } else { "CHANGED" });
}

fn ran(c: &Connection, ty: u16) -> i64 {
    c.query_row("SELECT count(*) FROM _events WHERE ty = ?1 AND status = 2", [ty], |r| r.get(0)).unwrap()
}

fn statuses(c: &Connection) -> String {
    let mut st = c.prepare("SELECT status, count(*) FROM _events GROUP BY status ORDER BY status").unwrap();
    let v: Vec<String> = st.query_map([], |r| Ok(format!("{}x{}", r.get::<_, i64>(1)?, r.get::<_, i64>(0)?))).unwrap().map(Result::unwrap).collect();
    v.join(" ")
}

pub fn run() {
    let far = 10 * DAY;

    // F1 and its replay.
    let mut q = fresh("f1", westwind_procs(Box::new(westwind::AcceptOrder)));
    q.send(ACCEPT_ORDER, &order("stark"), 0).unwrap();
    q.run(far).unwrap();
    report("F1 accept order (as P1)", &q);
    replay("F1", &mut q, &[(ACCEPT_ORDER, order("stark"))]);

    #[cfg(feature = "kessel")]
    {
    // F2: the real reader on the live unit.
    let bytes = "/home/sean/projects/huttspawn/kessel-wt438/data/bytes";
    match crate::kessel_unit::KesselUnit::new(bytes) {
        Some(unit) => {
            let mut q = fresh("f2", procs(vec![(crate::kessel_unit::UNIT, Box::new(unit))]));
            let hash = "4ed202b8bdd74cb9a08be399c72db57a6d55160e1f3138e7d7fb6731fd7ee82d";
            q.send(crate::kessel_unit::UNIT, &json!({"content": hash, "kind": "facefx", "size": 1_410_547}), 0).unwrap();
            let t = Instant::now();
            q.run(0).unwrap();
            let ms = t.elapsed().as_secs_f64() * 1000.0;
            let n: Vec<String> = ["kx_unit", "kx_spice_node", "kx_spice_fact", "kx_spice_value", "kx_spice_label"].iter().map(|t| format!("{t} {}", count(&q.conn, t))).collect();
            let fail: String = q.conn.query_row("SELECT coalesce(group_concat(error), '') FROM _failures", [], |r| r.get(0)).unwrap();
            println!("F2 kessel unit, real read_facefx: {ms:.1} ms, {}; events {}; failures [{fail}]", n.join(", "), statuses(&q.conn));
        }
        None => println!("F2 kessel unit: read_facefx not found"),
    }

    }
    // F3: fan-out to 5,000 units, then one check.
    let mut q = fresh("f3", procs(vec![(f::ARCHIVE, Box::new(f::Archive)), (f::UNIT, Box::new(f::Unit)), (f::CHECK, Box::new(f::Check))]));
    q.send(f::ARCHIVE, &json!({"archive": "swtor_main_art_fx_1.tor", "units": 5000}), 0).unwrap();
    let t = Instant::now();
    q.run(far).unwrap();
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let last: i64 = q.conn.query_row("SELECT ty FROM _events ORDER BY id DESC LIMIT 1", [], |r| r.get(0)).unwrap();
    let units: i64 = q.conn.query_row("SELECT units FROM checks", [], |r| r.get(0)).unwrap_or(-1);
    println!("F3 fan-out: {} events ({}), units done {}, checks {} (units {units}), last event ty {last}, {ms:.0} ms",
        count(&q.conn, "_events"), statuses(&q.conn), count(&q.conn, "unit_done"), count(&q.conn, "checks"));
    replay("F3", &mut q, &[(f::ARCHIVE, json!({"archive": "swtor_main_art_fx_1.tor", "units": 5000}))]);

    // F4: the join, in three orders.
    let mut q = fresh("f4", procs(vec![(f::PAYMENT_OK, Box::new(f::Join)), (f::STOCK_OK, Box::new(f::Join)), (f::SHIP_READY, Box::new(f::ShipReady))]));
    let roots = [
        (f::PAYMENT_OK, json!({"order_id": "pay-first"}), 0), (f::STOCK_OK, json!({"order_id": "pay-first"}), 10),
        (f::STOCK_OK, json!({"order_id": "stock-first"}), 0), (f::PAYMENT_OK, json!({"order_id": "stock-first"}), 10),
        (f::PAYMENT_OK, json!({"order_id": "same-instant"}), 5), (f::STOCK_OK, json!({"order_id": "same-instant"}), 5),
    ];
    for (ty, d, at) in &roots {
        q.send(*ty, d, *at).unwrap();
    }
    q.run(far).unwrap();
    let per: Vec<String> = ["pay-first", "stock-first", "same-instant"].iter().map(|o| {
        let n: i64 = q.conn.query_row("SELECT count(*) FROM _events WHERE ty = 302 AND json_extract(data, '$.order_id') = ?1", [o], |r| r.get(0)).unwrap();
        format!("{o} {n}")
    }).collect();
    println!("F4 join: ship_ready events per order: {}; ship_ready rows {}", per.join(", "), count(&q.conn, "ship_ready"));
    let again: Vec<(u16, serde_json::Value)> = roots.iter().map(|(t, d, _)| (*t, d.clone())).collect();
    replay("F4", &mut q, &again);

    // F5: cancel in flight.
    let mut q = fresh("f5", westwind_procs(Box::new(westwind::AcceptOrder)));
    let mut bolton = order("bolton");
    q.send(ACCEPT_ORDER, &bolton, 0).unwrap();
    bolton["state"] = json!("cancel");
    q.send(ACCEPT_ORDER, &bolton, DAY).unwrap();
    q.run(far).unwrap();
    let outcome: String = q.conn.query_row("SELECT outcome FROM cancellations", [], |r| r.get(0)).unwrap_or_default();
    report(&format!("F5a bolton cancelled at +1d (outcome {outcome})"), &q);
    let mut q = fresh("f5b", westwind_procs(Box::new(westwind::AcceptOrder)));
    let mut stark = order("stark");
    q.send(ACCEPT_ORDER, &stark, 0).unwrap();
    stark["state"] = json!("cancel");
    q.send(ACCEPT_ORDER, &stark, DAY).unwrap();
    q.run(far).unwrap();
    let outcome: String = q.conn.query_row("SELECT outcome FROM cancellations", [], |r| r.get(0)).unwrap_or_default();
    report(&format!("F5b stark cancelled at +1d after shipping (outcome {outcome})"), &q);

    // F6: the webhook outage, on default and on tuned system settings.
    for tuned in [false, true] {
        let mut q = fresh(&format!("f6-{tuned}"), procs(vec![(f::DELIVER, Box::new(f::Deliver))]));
        if tuned {
            q.retry(f::DELIVER, 8, 60_000);
        }
        q.send(f::DELIVER, &json!({"id": "w1"}), 0).unwrap();
        q.run(far).unwrap();
        let (status, attempts): (i64, i64) = q.conn.query_row("SELECT status, attempts FROM _events", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        let at: i64 = q.conn.query_row("SELECT coalesce(max(at), -1) FROM delivered", [], |r| r.get(0)).unwrap();
        println!("F6 webhook ({}): status {status}, failures {attempts}, delivered at {} s", if tuned { "8 attempts, 60 s doubling" } else { "defaults" }, at / 1000);
    }

    // F7: the pipe.
    let mut q = fresh("f7", procs(vec![(f::TEXT, Box::new(f::Parse)), (f::PARSED, Box::new(f::Classify)), (f::CLASSED, Box::new(f::Index))]));
    let texts: Vec<serde_json::Value> = (0..1000).map(|d| json!({"doc": d, "text": "word ".repeat((d % 11) as usize)})).collect();
    for t in &texts {
        q.send(f::TEXT, t, 0).unwrap();
    }
    q.run(far).unwrap();
    println!("F7 pipe: events {} ({}), parse {} classify {} index {}, index rows {}", count(&q.conn, "_events"), statuses(&q.conn),
        ran(&q.conn, f::TEXT), ran(&q.conn, f::PARSED), ran(&q.conn, f::CLASSED), count(&q.conn, "doc_index"));
    let again: Vec<(u16, serde_json::Value)> = texts.into_iter().map(|t| (f::TEXT, t)).collect();
    replay("F7", &mut q, &again);

    // F8: one message delivered three times.
    let mut q = fresh("f8", procs(vec![(f::INBOUND, Box::new(f::Inbound)), (f::NOTIFY, Box::new(f::Notify))]));
    let msg = json!({"id": "m1", "body": "the north remembers"});
    for at in [0, 1_000, 2_000] {
        q.send(f::INBOUND, &msg, at).unwrap();
    }
    q.run(far).unwrap();
    println!("F8 delivered 3 times: messages {}, notify events {}, notifications {}, events {}", count(&q.conn, "messages"),
        ran(&q.conn, f::NOTIFY), count(&q.conn, "notifications"), statuses(&q.conn));
    replay("F8", &mut q, &[(f::INBOUND, msg)]);

    // F9: the walk.
    let mut q = fresh("f9", procs(vec![(f::VISIT, Box::new(f::Visit))]));
    {
        let mut ins = q.conn.prepare("INSERT INTO edges VALUES (?1, ?2)").unwrap();
        for n in 0..121 {
            for k in 1..=3 {
                ins.execute([n, 3 * n + k]).unwrap();
            }
        }
        ins.execute([13, 0]).unwrap(); // the cycle back to the root
    }
    q.send(f::VISIT, &json!({"root": 0, "node": 0, "depth": 0}), 0).unwrap();
    q.run(far).unwrap();
    println!("F9 walk: visited {}, visit events {}, {}", count(&q.conn, "visited"), count(&q.conn, "_events"), statuses(&q.conn));
    replay("F9", &mut q, &[(f::VISIT, json!({"root": 0, "node": 0, "depth": 0}))]);

    // F10: rate window.
    let mut q = fresh("f10", procs(vec![(f::HIT, Box::new(f::Hit)), (f::SUMMARIZE, Box::new(f::Summarize))]));
    for n in 0..1000_i64 {
        q.send(f::HIT, &json!({"key": "maester", "n": n}), (n * 7919 * 1000) % 1_200_000).unwrap();
    }
    q.run(far).unwrap();
    let mut st = q.conn.prepare("SELECT win, hits FROM summaries ORDER BY win").unwrap();
    let sums: Vec<(i64, i64)> = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    drop(st);
    let total: i64 = sums.iter().map(|s| s.1).sum();
    println!("F10 window: summaries {:?}, total {total}", sums);

    // F11: nightly at 02:00Z, with three nights down.
    let mut q = fresh("f11", procs(vec![(f::NIGHTLY, Box::new(f::Nightly))]));
    q.send(f::NIGHTLY, &json!({}), f::TWO_AM).unwrap();
    q.run(7 * DAY - 1).unwrap();
    q.now = 9 * DAY + 5 * 3_600_000; // back on day 10 at 05:00
    q.run(10 * DAY + f::TWO_AM).unwrap();
    let mut st = q.conn.prepare("SELECT day, ran_at FROM reports ORDER BY ran_at").unwrap();
    let reps: Vec<String> = st.query_map([], |r| {
        let (d, at): (String, i64) = (r.get(0)?, r.get(1)?);
        let ms = at.rem_euclid(DAY);
        Ok(format!("{d} {:02}:{:02}:{:02}.{:03}", ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000))
    }).unwrap().map(Result::unwrap).collect();
    drop(st);
    println!("F11 nightly: {} reports: {}", reps.len(), reps.join(", "));

    // F12: monthly renewals.
    let mut q = fresh("f12", procs(vec![(f::RENEW, Box::new(f::Renew)), (f::CHANGE_DAY, Box::new(f::ChangeDay)), (f::CANCEL_PLAN, Box::new(f::CancelPlan))]));
    q.conn.execute_batch("INSERT INTO anchors VALUES ('A', 31, -1), ('B', 31, -1);").unwrap();
    for who in ["A", "B"] {
        let due = cal::at(2027, 2, 28);
        q.send(f::RENEW, &json!({"customer": who, "due": due}), due).unwrap();
    }
    q.send(f::CANCEL_PLAN, &json!({"customer": "A"}), cal::at(2027, 4, 15)).unwrap();
    q.send(f::CHANGE_DAY, &json!({"customer": "B", "day": 15}), cal::at(2027, 3, 5)).unwrap();
    q.run(cal::at(2027, 5, 1) - 1).unwrap();
    for who in ["A", "B"] {
        let mut st = q.conn.prepare("SELECT date FROM renewals WHERE customer = ?1 ORDER BY date").unwrap();
        let d: Vec<String> = st.query_map([who], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        println!("F12 renewals {who}: {}", d.join(", "));
    }
    let stale: i64 = q.conn.query_row("SELECT count(*) FROM _events WHERE ty = 950 AND json_extract(data, '$.customer') = 'B' AND json_extract(data, '$.due') = ?1", [cal::at(2027, 3, 31)], |r| r.get(0)).unwrap();
    println!("F12 B's 03-31 renewal events: {stale} (ran and did nothing), events {}", statuses(&q.conn));

    let root = include_str!("root.rs");
    println!("P9 root.rs: {} lines, {} `use crate::` lines", root.lines().count(), root.lines().filter(|l| l.contains("use crate::")).count());
    let _ = events;
}
