//! Round 5 (predictions-round5.md): the patterns the docs teach (latest per key, a timer that
//! finds itself stale, a deadline), and Westwind as a graph read through rannoch-graph's steps.
//! Every pattern is a processor's emit plus a read of the store in the event's transaction.

use crate::cal::{DAY, days};
use crate::queue::Queue;
use crate::root::{Ctx, Event, Processor};
use rannoch_processor::Action;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

fn s<'v>(v: &'v Value, k: &str) -> &'v str {
    v.get(k).and_then(Value::as_str).unwrap_or("")
}

fn dir() -> String {
    std::env::var("TOY_DIR").unwrap_or_else(|_| "target/toy-db".into())
}

fn open(name: &str, procs: Vec<(u16, Box<dyn Processor>)>) -> Queue {
    let path = format!("{}/{name}.db", dir());
    let _ = std::fs::create_dir_all(dir());
    let _ = std::fs::remove_file(&path);
    Queue::open(&path, procs.into_iter().collect()).expect("open")
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).expect(sql)
}

// ---------------------------------------------------------------- L1: latest per key

const SYNC_DUE: u16 = 500;

/// Runs only for the newest `sync.due` on its key: an older one finds a newer one still waiting
/// in `_events` and ends, writing nothing.
struct Sync;
impl Processor for Sync {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let key = s(&ev.data, "key");
        let newer: Option<i64> = ctx
            .store()
            .query_row(
                "SELECT 1 FROM _events WHERE ty = ?1 AND status = 0 AND id > ?2
                 AND json_extract(data, '$.key') = ?3 LIMIT 1",
                params![SYNC_DUE, ev.id, key],
                |r| r.get(0),
            )
            .optional()
            .map_err(e)?;
        if newer.is_some() {
            return Ok(());
        }
        let v = ev.data["v"].as_i64().unwrap_or(-1);
        ctx.store().execute("INSERT INTO syncs (key, v) VALUES (?1, ?2)", params![key, v]).map_err(e)?;
        Ok(())
    }
}

fn l1() {
    let mut q = open("r5-l1", vec![(SYNC_DUE, Box::new(Sync))]);
    q.conn.execute_batch("CREATE TABLE syncs (key TEXT, v INTEGER);").unwrap();
    for v in 0..10 {
        for k in 0..5 {
            q.send(SYNC_DUE, &json!({"key": format!("pair-{k}"), "v": v}), 0).unwrap();
        }
    }
    let ran = q.run(i64::MAX).unwrap();
    let writes = count(&q.conn, "SELECT count(*) FROM syncs");
    let all_nine = count(&q.conn, "SELECT count(*) FROM syncs WHERE v = 9");
    let twos = count(&q.conn, "SELECT count(*) FROM _events WHERE status = 2");
    let bins = count(&q.conn, "SELECT count(*) FROM _events WHERE status = -1");
    println!("L1 latest per key: ran {ran}; syncs written {writes}, with v 9: {all_nine}; ended with no write {}; status 2: {twos}, -1: {bins}", ran as i64 - writes);
}

// ---------------------------------------------------------------- T1: a timer that finds itself stale

const CHANGED: u16 = 510;
const DEPLOY_CHECK: u16 = 511;

struct Changed;
impl Processor for Changed {
    fn process(&self, _ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let now = ctx.now();
        ctx.store().execute("INSERT INTO changes (at) VALUES (?1)", [now]).map_err(e)?;
        ctx.emit_after(DEPLOY_CHECK, json!({"since": now}), 10 * MIN);
        Ok(())
    }
}

/// Fires 10 minutes after a change; deploys only if no change came after the one that set it.
struct DeployCheck;
impl Processor for DeployCheck {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let since = ev.data["since"].as_i64().unwrap_or(0);
        let later: i64 = ctx
            .store()
            .query_row("SELECT count(*) FROM changes WHERE at > ?1", [since], |r| r.get(0))
            .map_err(e)?;
        if later > 0 {
            return Ok(());
        }
        ctx.store().execute("INSERT INTO deploys (at) VALUES (?1)", [ctx.now()]).map_err(e)?;
        Ok(())
    }
}

fn t1() {
    let mut q = open("r5-t1", vec![(CHANGED, Box::new(Changed)), (DEPLOY_CHECK, Box::new(DeployCheck))]);
    q.conn.execute_batch("CREATE TABLE changes (at INTEGER); CREATE TABLE deploys (at INTEGER);").unwrap();
    for m in 0..12 {
        q.send(CHANGED, &json!({"post": m}), m * MIN).unwrap();
    }
    q.run(i64::MAX).unwrap();
    let deploys: Vec<i64> = {
        let mut st = q.conn.prepare("SELECT at FROM deploys").unwrap();
        st.query_map([], |r| r.get::<_, i64>(0)).unwrap().map(|x| x.unwrap() / MIN).collect()
    };
    let checks = count(&q.conn, &format!("SELECT count(*) FROM _events WHERE ty = {DEPLOY_CHECK} AND status = 2"));
    println!("T1 settle: deploys {} at minute(s) {deploys:?}; checks run {checks}, ended stale {}", deploys.len(), checks - deploys.len() as i64);
}

// ---------------------------------------------------------------- D1: a deadline

const DISPATCH: u16 = 520;
const DEADLINE: u16 = 521;
const DELIVER: u16 = 522;
const EXPIRED: u16 = 523;

struct Dispatch;
impl Processor for Dispatch {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.emit_after(DEADLINE, json!({"id": s(&ev.data, "id")}), 12 * HOUR);
        Ok(())
    }
}

struct Deliver;
impl Processor for Deliver {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute("INSERT INTO delivered (id) VALUES (?1)", [s(&ev.data, "id")]).map_err(e)?;
        Ok(())
    }
}

struct Deadline;
impl Processor for Deadline {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let id = s(&ev.data, "id").to_owned();
        let done: i64 = ctx
            .store()
            .query_row("SELECT count(*) FROM delivered WHERE id = ?1", [&id], |r| r.get(0))
            .map_err(e)?;
        if done > 0 {
            return Ok(());
        }
        ctx.store().execute("INSERT INTO expired (id, at) VALUES (?1, ?2)", params![id, ctx.now()]).map_err(e)?;
        ctx.emit(EXPIRED, json!({"id": id}));
        Ok(())
    }
}

/// Where an expired dispatch would go: a receipt. Here it only ends.
struct Receipt;
impl Processor for Receipt {
    fn process(&self, _ev: &Event, _ctx: &mut Ctx<'_>) -> Result<(), String> {
        Ok(())
    }
}

fn d1() {
    let mut q = open(
        "r5-d1",
        vec![
            (DISPATCH, Box::new(Dispatch)),
            (DEADLINE, Box::new(Deadline)),
            (DELIVER, Box::new(Deliver)),
            (EXPIRED, Box::new(Receipt)),
        ],
    );
    q.conn.execute_batch("CREATE TABLE delivered (id TEXT); CREATE TABLE expired (id TEXT, at INTEGER);").unwrap();
    q.send(DISPATCH, &json!({"id": "A"}), 0).unwrap();
    q.send(DISPATCH, &json!({"id": "B"}), 0).unwrap();
    q.send(DELIVER, &json!({"id": "A"}), 3 * HOUR).unwrap();
    q.run(i64::MAX).unwrap();
    let expired: Vec<(String, i64)> = {
        let mut st = q.conn.prepare("SELECT id, at FROM expired").unwrap();
        st.query_map([], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? / HOUR))).unwrap().map(Result::unwrap).collect()
    };
    let receipts = count(&q.conn, &format!("SELECT count(*) FROM _events WHERE ty = {EXPIRED} AND status = 2"));
    println!("D1 deadline: expired {expired:?} (id, hour); expiry events ended 2: {receipts}");
}

// ---------------------------------------------------------------- Westwind as a graph

const ROW: u16 = 530;
const PRICE_SET: u16 = 531;
const SUPPLIER_SET: u16 = 532;
const PRICE_RAISED: u16 = 533;

/// Westwind's relational schema, as its migrations make it (RESEARCH 01a1b37a).
const RELATIONAL: &str = "
CREATE TABLE categories (id TEXT PRIMARY KEY, name TEXT, description TEXT, updated_at INTEGER);
CREATE TABLE suppliers (id TEXT PRIMARY KEY, company TEXT, contact TEXT, city TEXT, region TEXT, updated_at INTEGER);
CREATE TABLE products (id TEXT PRIMARY KEY, name TEXT, supplier_id TEXT, category_id TEXT, unit TEXT, unit_price REAL, in_stock INTEGER, discontinued INTEGER, updated_at INTEGER);
CREATE TABLE customers (id TEXT PRIMARY KEY, code TEXT, company TEXT, contact TEXT, title TEXT, city TEXT, region TEXT, updated_at INTEGER);
CREATE TABLE employees (id TEXT PRIMARY KEY, code TEXT, last_name TEXT, first_name TEXT, title TEXT, reports_to TEXT, city TEXT, updated_at INTEGER);
CREATE TABLE shippers (id TEXT PRIMARY KEY, company TEXT, phone TEXT, updated_at INTEGER);
CREATE TABLE orders (id TEXT PRIMARY KEY, customer_id TEXT, employee_id TEXT, shipper_id TEXT, order_date TEXT, required_date TEXT, shipped_date TEXT, freight REAL, ship_city TEXT, ship_region TEXT, updated_at INTEGER);
CREATE TABLE order_details (id TEXT PRIMARY KEY, order_id TEXT, product_id TEXT, unit_price REAL, quantity INTEGER, discount REAL, updated_at INTEGER);
";

/// The ontology: a table per kind of thing, a table per kind of link. Every fact carries its
/// valid time (`at`, ms) and the event that wrote it; its key is the thing and its time.
const GRAPH: &str = "
CREATE TABLE customer (id TEXT, at INTEGER, company TEXT, city TEXT, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE employee (id TEXT, at INTEGER, name TEXT, title TEXT, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE shipper (id TEXT, at INTEGER, company TEXT, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE supplier (id TEXT, at INTEGER, company TEXT, city TEXT, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE category (id TEXT, at INTEGER, name TEXT, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE product (id TEXT, at INTEGER, name TEXT, unit TEXT, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE price (product TEXT, at INTEGER, price REAL, event INTEGER, PRIMARY KEY (product, at));
CREATE TABLE ord (id TEXT, at INTEGER, event INTEGER, PRIMARY KEY (id, at));
CREATE TABLE placed (src TEXT, dst TEXT, at INTEGER, weight INTEGER, event INTEGER, PRIMARY KEY (src, dst, at, weight));
CREATE TABLE took (src TEXT, dst TEXT, at INTEGER, weight INTEGER, event INTEGER, PRIMARY KEY (src, dst, at, weight));
CREATE TABLE shipped_by (src TEXT, dst TEXT, at INTEGER, weight INTEGER, event INTEGER, PRIMARY KEY (src, dst, at, weight));
CREATE TABLE contains (src TEXT, dst TEXT, at INTEGER, weight INTEGER, quantity INTEGER, unit_price REAL, discount REAL, event INTEGER, PRIMARY KEY (src, dst, at, weight));
CREATE TABLE in_category (src TEXT, dst TEXT, at INTEGER, weight INTEGER, event INTEGER, PRIMARY KEY (src, dst, at, weight));
CREATE TABLE supplied_by (src TEXT, dst TEXT, at INTEGER, weight INTEGER, event INTEGER, PRIMARY KEY (src, dst, at, weight));
CREATE TABLE reports_to (src TEXT, dst TEXT, at INTEGER, weight INTEGER, event INTEGER, PRIMARY KEY (src, dst, at, weight));
";

const NODES: &[&str] = &["customer", "employee", "shipper", "supplier", "category", "product", "price", "ord"];
const LINKS: &[&str] = &["placed", "took", "shipped_by", "contains", "in_category", "supplied_by", "reports_to"];
const TABLES: &[&str] = &["categories", "suppliers", "products", "customers", "employees", "shippers", "orders", "order_details"];

fn date_ms(d: &str) -> i64 {
    let mut p = d.split('-').map(|x| x.parse::<i64>().unwrap_or(0));
    let (y, m, dd) = (p.next().unwrap_or(0), p.next().unwrap_or(0), p.next().unwrap_or(0));
    days(y, m, dd) * DAY
}

fn link(ctx: &Ctx<'_>, table: &str, src: &str, dst: &str, at: i64, weight: i64, event: i64) -> Result<(), String> {
    let sql = format!("INSERT INTO {table} (src, dst, at, weight, event) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING");
    ctx.store().prepare_cached(&sql).map_err(e)?.execute(params![src, dst, at, weight, event]).map_err(e)?;
    Ok(())
}

/// One relational row in, its facts and links out, in the event's own transaction.
struct Ingest;
impl Processor for Ingest {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let r = &ev.data["row"];
        let id = s(r, "id");
        let at = r["updated_at"].as_i64().unwrap_or(0) * 1000;
        let x = ev.id;
        let db = ctx.store();
        let run = |sql: &str, p: &[&dyn rusqlite::ToSql]| -> Result<(), String> {
            db.prepare_cached(sql).map_err(e)?.execute(p).map_err(e)?;
            Ok(())
        };
        match s(&ev.data, "table") {
            "categories" => run("INSERT INTO category VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING", &[&id, &at, &s(r, "name"), &x])?,
            "suppliers" => run("INSERT INTO supplier VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING", &[&id, &at, &s(r, "company"), &s(r, "city"), &x])?,
            "customers" => run("INSERT INTO customer VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING", &[&id, &at, &s(r, "company"), &s(r, "city"), &x])?,
            "shippers" => run("INSERT INTO shipper VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING", &[&id, &at, &s(r, "company"), &x])?,
            "products" => {
                run("INSERT INTO product VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING", &[&id, &at, &s(r, "name"), &s(r, "unit"), &x])?;
                run("INSERT INTO price VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING", &[&id, &at, &r["unit_price"].as_f64(), &x])?;
                link(ctx, "in_category", id, s(r, "category_id"), at, 1, x)?;
                link(ctx, "supplied_by", id, s(r, "supplier_id"), at, 1, x)?;
            }
            "employees" => {
                let name = format!("{} {}", s(r, "first_name"), s(r, "last_name"));
                run("INSERT INTO employee VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING", &[&id, &at, &name, &s(r, "title"), &x])?;
                if let Some(boss) = r["reports_to"].as_str() {
                    link(ctx, "reports_to", id, boss, at, 1, x)?;
                }
            }
            "orders" => {
                let on = date_ms(s(r, "order_date"));
                run("INSERT INTO ord VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING", &[&id, &on, &x])?;
                link(ctx, "placed", s(r, "customer_id"), id, on, 1, x)?;
                link(ctx, "took", s(r, "employee_id"), id, on, 1, x)?;
                link(ctx, "shipped_by", id, s(r, "shipper_id"), on, 1, x)?;
            }
            "order_details" => {
                // A read of the store: the line is true from its order's date.
                let order = s(r, "order_id");
                let on: Option<i64> = db
                    .query_row("SELECT min(at) FROM ord WHERE id = ?1", [order], |row| row.get(0))
                    .map_err(e)?;
                let on = on.ok_or_else(|| format!("order {order} is not recorded yet"))?;
                run(
                    "INSERT INTO contains VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7) ON CONFLICT DO NOTHING",
                    &[&order, &s(r, "product_id"), &on, &r["quantity"].as_i64(), &r["unit_price"].as_f64(), &r["discount"].as_f64(), &x],
                )?;
            }
            other => return Err(format!("no such table: {other}")),
        }
        Ok(())
    }
}

/// A supplier raises a price; the price fact follows as its own event.
struct PriceRaised;
impl Processor for PriceRaised {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.emit(PRICE_SET, ev.data.clone());
        Ok(())
    }
}

/// A new price is one more row at its own time. Nothing is updated.
struct PriceSet;
impl Processor for PriceSet {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let d = &ev.data;
        ctx.store()
            .execute(
                "INSERT INTO price VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
                params![s(d, "product"), d["at"].as_i64(), d["price"].as_f64(), ev.id],
            )
            .map_err(e)?;
        Ok(())
    }
}

/// A product changes supplier: a -1 row ends the old link, a +1 row starts the new one.
struct SupplierSet;
impl Processor for SupplierSet {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let d = &ev.data;
        let (p, at) = (s(d, "product"), d["at"].as_i64().unwrap_or(0));
        let old: String = ctx
            .store()
            .query_row(
                "SELECT dst FROM supplied_by WHERE src = ?1 AND at <= ?2 GROUP BY dst HAVING sum(weight) != 0",
                params![p, at],
                |r| r.get(0),
            )
            .map_err(e)?;
        link(ctx, "supplied_by", p, &old, at, -1, ev.id)?;
        link(ctx, "supplied_by", p, s(d, "supplier"), at, 1, ev.id)?;
        Ok(())
    }
}

fn procs() -> Vec<(u16, Box<dyn Processor>)> {
    vec![
        (ROW, Box::new(Ingest)),
        (PRICE_SET, Box::new(PriceSet)),
        (SUPPLIER_SET, Box::new(SupplierSet)),
        (PRICE_RAISED, Box::new(PriceRaised)),
    ]
}

/// The producer: every row of Westwind's tables, in an order where an order comes before its
/// lines, one event each.
fn send_rows(q: &Queue, src: &Connection) -> usize {
    let mut sent = 0;
    for table in TABLES {
        let mut st = src.prepare(&format!("SELECT * FROM {table} ORDER BY id")).unwrap();
        let names: Vec<String> = st.column_names().map(str::to_owned).collect();
        let rows: Vec<Value> = st
            .query_map([], |r| {
                let mut m = Map::new();
                for (i, n) in names.iter().enumerate() {
                    let v: rusqlite::types::Value = r.get(i)?;
                    let v = match v {
                        rusqlite::types::Value::Null => Value::Null,
                        rusqlite::types::Value::Integer(n) => json!(n),
                        rusqlite::types::Value::Real(f) => json!(f),
                        rusqlite::types::Value::Text(t) => json!(t),
                        rusqlite::types::Value::Blob(_) => Value::Null,
                    };
                    m.insert(n.clone(), v);
                }
                Ok(Value::Object(m))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        for row in rows {
            q.send(ROW, &json!({"table": table, "row": row}), q.now).unwrap();
            sent += 1;
        }
    }
    sent
}

fn counts(conn: &Connection) -> Vec<(String, i64)> {
    NODES.iter().chain(LINKS).map(|t| ((*t).to_owned(), count(conn, &format!("SELECT count(*) FROM {t}")))).collect()
}

/// rannoch-graph's steps, by name, as an app's flow would call them.
struct Graph(HashMap<String, Arc<dyn Action>>);
impl Graph {
    fn new() -> Self {
        let hoods = rannoch_graph::Hoods::default();
        Self(rannoch_graph::actions(&hoods).into_iter().map(|a| (a.sig().action.clone(), a)).collect())
    }
    fn call(&self, step: &str, options: Value, input: Value) -> Result<Map<String, Value>, String> {
        let Value::Object(input) = input else { unreachable!() };
        self.0[step].run(&options, &input)
    }
}


/// rannoch's event ids are v7 text; the toy's are integers, which rannoch-graph's `why` cannot
/// read. So `why` runs on a copy of the file whose ids, sources and `event` columns are the same
/// ids as zero-padded text, so they still sort in id order. The store points at the copy for the
/// call and back at the toy's file after it.
fn why_on(q: &Queue, g: &Graph, table: &str, key: &str, node: &str, event: bool) -> Result<Vec<(i64, i64)>, String> {
    let copy = format!("{}/r5-why.db", dir());
    let _ = std::fs::remove_file(&copy);
    let main = format!("{}/r5-westwind.db", dir());
    let ev = if event { "printf('%012d', event) AS event" } else { "NULL AS no_event" };
    let sql = format!(
        "ATTACH '{copy}' AS w;
         CREATE TABLE w._events AS SELECT printf('%012d', id) AS id, ty, CASE WHEN source IS NULL THEN NULL ELSE printf('%012d', source) END AS source FROM _events;
         CREATE TABLE w.{table} AS SELECT {key}, at, {ev} FROM {table};
         DETACH w;"
    );
    q.conn.execute_batch(&sql).map_err(e)?;
    let store = rannoch_store::Store::new(copy.into(), rannoch_core::migrator());
    let out = g.call("why", json!({"table": table, "key": key, "event": "event"}), json!({"node": node}));
    drop(store);
    let _main = rannoch_store::Store::new(main.into(), rannoch_core::migrator());
    let ids = out?["why"].as_array().cloned().unwrap_or_default();
    Ok(ids
        .iter()
        .map(|id| {
            let id: i64 = id.as_str().unwrap_or("0").parse().unwrap_or(0);
            (id, count(&q.conn, &format!("SELECT coalesce((SELECT ty FROM _events WHERE id = {id}), -1)")))
        })
        .collect())
}

fn ids(v: &Value) -> HashSet<String> {
    v["nodes"].as_array().into_iter().flatten().filter_map(|n| n["id"].as_str().map(str::to_owned)).collect()
}

fn westwind() {
    let src = Connection::open_in_memory().unwrap();
    src.execute_batch(RELATIONAL).unwrap();
    src.execute_batch(include_str!("../data/westwind-seed.sql")).unwrap();

    let mut q = open("r5-westwind", procs());
    q.conn.execute_batch(GRAPH).unwrap();
    let path = std::path::PathBuf::from(format!("{}/r5-westwind.db", dir()));
    let _store = rannoch_store::Store::new(path, rannoch_core::migrator());
    let g = Graph::new();

    // G1: the load.
    let sent = send_rows(&q, &src);
    q.run(i64::MAX).unwrap();
    let twos = count(&q.conn, &format!("SELECT count(*) FROM _events WHERE ty = {ROW} AND status = 2"));
    let bins = count(&q.conn, "SELECT count(*) FROM _events WHERE status = -1");
    let before = counts(&q.conn);
    println!("G1 load: sent {sent}, status 2: {twos}, -1: {bins}");
    println!("G1 rows: {}", before.iter().map(|(t, n)| format!("{t} {n}")).collect::<Vec<_>>().join(", "));

    // Choose the raised product: the most-ordered one with lines on both sides of the change.
    let change = date_ms("2025-09-01");
    let raised: String = src
        .query_row(
            "SELECT d.product_id FROM order_details d JOIN orders o ON o.id = d.order_id
             GROUP BY d.product_id
             HAVING sum(o.order_date < '2025-09-01') > 0 AND sum(o.order_date > '2025-09-01') > 0
             ORDER BY count(*) DESC, d.product_id LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let old_price: f64 = src.query_row("SELECT unit_price FROM products WHERE id = ?1", [&raised], |r| r.get(0)).unwrap();
    let new_price = old_price + 6.0;

    // Choose the moved product, the customer and the new supplier so the walk can tell old from
    // new: the customer bought the product before the change, and reaches neither supplier any
    // other way by 2025-09-02.
    let mut pick = None;
    'search: for (m, old) in rows2(&src, "SELECT id, supplier_id FROM products WHERE id != ?1 ORDER BY id", &raised) {
        for c in col(&src, "SELECT DISTINCT o.customer_id FROM orders o JOIN order_details d ON d.order_id = o.id
                          WHERE d.product_id = ?1 AND o.order_date < '2025-09-01' ORDER BY 1", &m) {
            let others: HashSet<String> = col(&src, "SELECT DISTINCT p.supplier_id FROM orders o JOIN order_details d ON d.order_id = o.id
                     JOIN products p ON p.id = d.product_id WHERE o.customer_id = ?1 AND o.order_date <= '2025-09-02'
                     AND d.product_id != ?2", &format!("{c}\u{1f}{m}")).into_iter().collect();
            if others.contains(&old) {
                continue;
            }
            for new in col(&src, "SELECT id FROM suppliers WHERE id != ?1 ORDER BY id", &old) {
                if !others.contains(&new) {
                    pick = Some((m.clone(), c.clone(), old.clone(), new));
                    break 'search;
                }
            }
        }
    }
    let (moved, customer, old_sup, new_sup) = pick.expect("no customer can tell the suppliers apart");

    q.send(PRICE_RAISED, &json!({"product": raised, "price": new_price, "at": change}), q.now).unwrap();
    q.send(SUPPLIER_SET, &json!({"product": moved, "supplier": new_sup, "at": change}), q.now).unwrap();
    q.run(i64::MAX).unwrap();
    let bins = count(&q.conn, "SELECT count(*) FROM _events WHERE status = -1");
    let mid = counts(&q.conn);

    // G2: why an order line holds its price.
    let price = |at: i64| g.call("as_of", json!({"table": "price", "key": "product", "time": "at"}), json!({"node": raised, "at": at}));
    let early = price(date_ms("2025-08-15")).map(|m| m["row"]["price"].clone());
    let late = price(date_ms("2025-09-15")).map(|m| m["row"]["price"].clone());
    let why = why_on(&q, &g, "price", "product", &raised, true);
    println!("G2 price: old {old_price}, new {new_price}; as_of 2025-08-15 {early:?}, 2025-09-15 {late:?}; why (id, ty) {why:?} (price.set {PRICE_SET}, raised {PRICE_RAISED}); bins after changes {bins}");
    let held = count(&q.conn, &format!(
        "SELECT count(*) FROM contains c WHERE c.dst = '{raised}' AND c.unit_price =
           (SELECT p.price FROM price p WHERE p.product = c.dst AND p.at <= c.at ORDER BY p.at DESC LIMIT 1)"));
    let lines = count(&q.conn, &format!("SELECT count(*) FROM contains WHERE dst = '{raised}'"));
    let after_change = count(&q.conn, &format!("SELECT count(*) FROM contains WHERE dst = '{raised}' AND at > {change}"));
    println!("G2 lines of the raised product whose unit_price is the price as of their order: {held} of {lines}; lines dated after the raise: {after_change}");

    // G3: who supplied what the customer bought, as of a date.
    let via = json!({
        "placed": {"from": "src", "to": "dst", "time": "at", "weight": "weight"},
        "contains": {"from": "src", "to": "dst", "time": "at", "weight": "weight"},
        "supplied_by": {"from": "src", "to": "dst", "time": "at", "weight": "weight"},
    });
    let walk = |at: &str| {
        g.call("walk", json!({"via": via, "hops": 3, "cap": 10_000}), json!({"node": customer, "at": date_ms(at)}))
            .map(|m| ids(&m["walk"]))
    };
    for at in ["2025-08-31", "2025-09-02"] {
        match walk(at) {
            Ok(n) => println!("G3 walk as of {at}: {} nodes; old supplier {}, new supplier {}", n.len(), n.contains(&old_sup), n.contains(&new_sup)),
            Err(err) => println!("G3 walk as of {at}: failed: {err}"),
        }
    }

    // G4: the chain of command, two levels up.
    let junior: Option<(String, String, String)> = src
        .query_row(
            "SELECT e.id, m.id, b.id FROM employees e JOIN employees m ON m.id = e.reports_to
             JOIN employees b ON b.id = m.reports_to ORDER BY e.id LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .unwrap();
    match junior {
        Some((j, m, b)) => {
            let w = g.call("walk", json!({"via": {"reports_to": {"from": "src", "to": "dst"}}, "hops": 5, "cap": 100}), json!({"node": j}));
            let hops: Vec<(String, i64)> = w
                .map(|m| m["walk"]["nodes"].as_array().cloned().unwrap_or_default())
                .unwrap_or_default()
                .iter()
                .map(|n| (n["id"].as_str().unwrap_or("").to_owned(), n["hops"].as_i64().unwrap_or(-1)))
                .collect();
            let at = |id: &str| hops.iter().find(|(n, _)| n == id).map(|(_, h)| *h);
            println!("G4 chain: manager at hop {:?}, their manager at hop {:?}; reached {}", at(&m), at(&b), hops.len());
        }
        None => println!("G4 chain: no employee is two levels down"),
    }

    // R1: replay every row.
    let first_why = why_on(&q, &g, "product", "id", &moved, true);
    let resent = send_rows(&q, &src);
    q.run(i64::MAX).unwrap();
    let after = counts(&q.conn);
    let grew: Vec<String> = changed(&mid, &after, &q.conn);
    let replay_why = why_on(&q, &g, "product", "id", &moved, true);
    println!("R1 replay: resent {resent}; tables whose count changed {grew:?}; why before {first_why:?}, after {replay_why:?}");

    // R2: a rebuilt queue. Ids are never reused, as rannoch's v7 ids are not: the toy's integer
    // ids continue above the old ones.
    let top = count(&q.conn, "SELECT max(id) FROM _events");
    q.conn.execute_batch("DELETE FROM _events;").unwrap();
    q.conn.execute("INSERT INTO _events (id, ty, data, run_at, status) VALUES (?1, 0, 'null', 0, 2)", [top + 1]).unwrap();
    let rebuilt = send_rows(&q, &src);
    q.run(i64::MAX).unwrap();
    let after2 = counts(&q.conn);
    let grew2 = changed(&after, &after2, &q.conn);
    let rebuilt_why = why_on(&q, &g, "product", "id", &moved, true);
    println!("R2 rebuilt queue: resent {rebuilt}; tables whose count changed {grew2:?}; why now {rebuilt_why:?}");

    // R3: a fact table that carries only its time.
    let r3 = why_on(&q, &g, "price", "product", &raised, false);
    println!("R3 no event column: {r3:?}");
    let typo = g.call(
        "walk",
        json!({"via": {"supplied_by": {"from": "src", "to": "dst", "weight": "wieght"}}, "hops": 1, "cap": 100}),
        json!({"node": moved}),
    );
    let right = g.call(
        "walk",
        json!({"via": {"supplied_by": {"from": "src", "to": "dst", "weight": "weight"}}, "hops": 1, "cap": 100}),
        json!({"node": moved}),
    );
    let as_typo = g.call("as_of", json!({"table": "price", "key": "product", "time": "tme"}), json!({"node": raised, "at": date_ms("2025-08-15")}));
    println!("R3 an as_of whose time column is misspelt: {:?}", as_typo.map(|m| m["row"].clone()));
    println!("R3 a walk whose weight column is misspelt: {:?}; spelt right: {:?}", typo.map(|m| ids(&m["walk"]).len()), right.map(|m| ids(&m["walk"]).len()));
}

fn changed(a: &[(String, i64)], b: &[(String, i64)], _conn: &Connection) -> Vec<String> {
    a.iter().zip(b).filter(|(x, y)| x.1 != y.1).map(|(x, y)| format!("{} {} -> {}", x.0, x.1, y.1)).collect()
}

fn col(src: &Connection, sql: &str, arg: &str) -> Vec<String> {
    let mut st = src.prepare(sql).unwrap();
    let args: Vec<&str> = arg.split('\u{1f}').collect();
    let params = rusqlite::params_from_iter(args.iter().take(st.parameter_count()));
    st.query_map(params, |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn rows2(src: &Connection, sql: &str, arg: &str) -> Vec<(String, String)> {
    let mut st = src.prepare(sql).unwrap();
    st.query_map([arg], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
}

pub fn run() {
    l1();
    t1();
    d1();
    westwind();
}
