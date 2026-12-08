//! A quick benchmark: the cost of one commit per step at kessel's load, on the toy queue with
//! WAL and synchronous=NORMAL (rannoch's store pragmas). Each GOM-shaped object carries a 2 KB
//! payload and writes 1 node row, 10 field rows and 3 link rows; catalog writes 1 more row.
//! Two shapes: decode and catalog as two steps (2 events per object), and both in one step.
//! The toy queue picks each event with a SELECT, so an index on (status, run_at, id) stands in
//! for rannoch's per-lane cursor.

use crate::queue::Queue;
use crate::root::{Ctx, Event, Processor};
use serde_json::json;
use std::time::Instant;

const OBJECT: u16 = 900;
const DECODED: u16 = 901;
const FIELDS: i64 = 10;
const LINKS: i64 = 3;

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

const SCHEMA: &str = "
CREATE TABLE node (id INTEGER PRIMARY KEY, bytes INTEGER);
CREATE TABLE field (node INTEGER, i INTEGER, v TEXT, PRIMARY KEY (node, i));
CREATE TABLE link (src INTEGER, dst INTEGER, PRIMARY KEY (src, dst));
CREATE TABLE placed (node INTEGER PRIMARY KEY, kind TEXT);
CREATE INDEX events_due ON _events (status, run_at, id);
";

fn decode(ev: &Event, ctx: &Ctx<'_>) -> Result<i64, String> {
    let id = ev.data["id"].as_i64().unwrap_or(0);
    let bytes = ev.data["bytes"].as_str().map_or(0, str::len) as i64;
    let db = ctx.store();
    db.prepare_cached("INSERT INTO node VALUES (?1, ?2) ON CONFLICT DO NOTHING").map_err(e)?.execute([id, bytes]).map_err(e)?;
    let mut f = db.prepare_cached("INSERT INTO field VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING").map_err(e)?;
    for i in 0..FIELDS {
        f.execute(rusqlite::params![id, i, "value of a decoded field"]).map_err(e)?;
    }
    let mut l = db.prepare_cached("INSERT INTO link VALUES (?1, ?2) ON CONFLICT DO NOTHING").map_err(e)?;
    for i in 1..=LINKS {
        l.execute([id, id * 7 + i]).map_err(e)?;
    }
    Ok(id)
}

fn catalog(id: i64, ctx: &Ctx<'_>) -> Result<(), String> {
    ctx.store()
        .prepare_cached("INSERT INTO placed VALUES (?1, 'item') ON CONFLICT DO NOTHING")
        .map_err(e)?
        .execute([id])
        .map_err(e)?;
    Ok(())
}

struct Decode;
impl Processor for Decode {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let id = decode(ev, ctx)?;
        ctx.emit(DECODED, json!({"id": id}));
        Ok(())
    }
}

struct Catalog;
impl Processor for Catalog {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        catalog(ev.data["id"].as_i64().unwrap_or(0), ctx)
    }
}

/// Like main's benchmark: one row per event, a small payload.
struct One;
impl Processor for One {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        catalog(ev.data["id"].as_i64().unwrap_or(0), ctx)
    }
}

struct Both;
impl Processor for Both {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let id = decode(ev, ctx)?;
        catalog(id, ctx)
    }
}

fn once(name: &str, n: i64, shape: u8) {
    let dir = std::env::var("TOY_DIR").unwrap_or_else(|_| "target/toy-db".into());
    let path = format!("{dir}/bench-{shape}.db");
    let _ = std::fs::create_dir_all(&dir);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{path}{suffix}"));
    }
    let procs: Vec<(u16, Box<dyn Processor>)> = match shape {
        2 => vec![(OBJECT, Box::new(Decode)), (DECODED, Box::new(Catalog))],
        1 => vec![(OBJECT, Box::new(Both))],
        _ => vec![(OBJECT, Box::new(One))],
    };
    let mut q = Queue::open(&path, procs.into_iter().collect()).expect("open");
    q.conn.execute_batch(if std::env::var("BENCH_SYNC_OFF").is_ok() { "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;" } else if std::env::var("BENCH_SYNC_FULL").is_ok() { "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;" } else { "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;" }).unwrap();
    if std::env::var("BENCH_NO_AUTOCKPT").is_ok() { q.conn.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap(); }
    q.conn.execute_batch(SCHEMA).unwrap();
    let bytes = if shape == 0 { String::new() } else { "x".repeat(2048) };

    let t = Instant::now();
    q.conn.execute_batch("BEGIN").unwrap();
    for id in 0..n {
        q.send(OBJECT, &json!({"id": id, "bytes": bytes}), 0).unwrap();
    }
    q.conn.execute_batch("COMMIT").unwrap();
    let sent = t.elapsed().as_secs_f64();

    let t = Instant::now();
    let ran = q.run(i64::MAX).unwrap() as f64;
    let secs = t.elapsed().as_secs_f64();
    let objects = n as f64 / secs;
    let rows: i64 = q.conn.query_row("SELECT (SELECT count(*) FROM node) + (SELECT count(*) FROM field) + (SELECT count(*) FROM link) + (SELECT count(*) FROM placed)", [], |r| r.get(0)).unwrap();
    let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0) + std::fs::metadata(format!("{path}-wal")).map(|m| m.len()).unwrap_or(0);
    println!(
        "{name}: {n} objects sent in {sent:.2} s; ran {ran} events in {secs:.2} s: {:.0} events/s, {objects:.0} objects/s, {rows} rows; 726k objects would take {:.1} min; file {:.0} MB",
        ran / secs,
        726_000.0 / objects / 60.0,
        size as f64 / 1e6,
    );
}

pub fn run() {
    let n: i64 = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(50_000);
    once("like-main (1 row, no bytes, 1 step)", n, 0);
    once("kessel one step (15 rows, 2 KB)", n, 1);
    once("kessel two steps (decode, catalog)", n, 2);
}
