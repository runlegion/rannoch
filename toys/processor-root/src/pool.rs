//! Round 3's queue: real time, lanes of worker threads, each worker on its own connection.
//! A worker claims an event (status 1, with a lease and a token) and commits the claim; it then
//! runs the processor in a deferred transaction and commits the writes, the emits and the 2
//! together, only while its token still holds. An expired lease makes the event claimable again.
//! A write conflict puts the event back without spending an attempt.

use crate::root::{Ctx, Event, Processor};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub type Procs = Arc<HashMap<u16, Arc<dyn Processor>>>;

pub fn now_ms() -> i64 {
    i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis())).unwrap_or(0)
}

pub fn connect(path: &str) -> rusqlite::Result<Connection> {
    let c = Connection::open(path)?;
    c.busy_timeout(Duration::from_secs(5))?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
         CREATE TABLE IF NOT EXISTS _events (id INTEGER PRIMARY KEY, ty INTEGER NOT NULL, data TEXT NOT NULL,
           run_at INTEGER NOT NULL, status INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
           lease INTEGER NOT NULL DEFAULT 0, token INTEGER NOT NULL DEFAULT 0);
         CREATE INDEX IF NOT EXISTS _events_due ON _events (status, run_at);
         CREATE TABLE IF NOT EXISTS _failures (event INTEGER, attempt INTEGER, error TEXT);",
    )?;
    Ok(c)
}

pub fn send(c: &Connection, ty: u16, data: &serde_json::Value, run_at: i64) -> rusqlite::Result<()> {
    c.execute("INSERT INTO _events (ty, data, run_at) VALUES (?1, ?2, ?3)", params![ty, data.to_string(), run_at])?;
    Ok(())
}

pub struct Lane {
    pub name: &'static str,
    pub tys: Vec<u16>,
    pub workers: usize,
}

#[derive(Default)]
pub struct Stats {
    pub conflicts: AtomicU64,
    pub failures: AtomicU64,
    pub ran: AtomicU64,
}

pub struct Pool {
    pub path: String,
    pub procs: Procs,
    pub lanes: Vec<Lane>,
    pub lease_ms: i64,
    pub stats: Arc<Stats>,
}

const ATTEMPTS: i64 = 3;
const BACKOFF_MS: i64 = 50;

fn conflict(e: &str) -> bool {
    e.contains("database is locked") || e.contains("busy") || e.contains("BUSY")
}

/// One claim, one run. Returns false when nothing in the lane was claimable.
pub fn work_one(c: &mut Connection, procs: &Procs, tys: &str, lease_ms: i64, stats: &Stats, token: i64) -> rusqlite::Result<bool> {
    let now = now_ms();
    let claim = format!(
        "UPDATE _events SET status = 1, lease = ?1, token = ?2 WHERE id = (SELECT id FROM _events
           WHERE ty IN ({tys}) AND run_at <= ?3 AND (status = 0 OR (status = 1 AND lease < ?3))
           ORDER BY run_at, id LIMIT 1) RETURNING id, ty, data, attempts"
    );
    let got: Option<(i64, u16, String, i64)> =
        c.query_row(&claim, params![now + lease_ms, token, now], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).optional()?;
    let Some((id, ty, data, attempts)) = got else { return Ok(false) };
    let event = Event { id, ty, data: serde_json::from_str(&data).unwrap_or_default() };
    let Some(p) = procs.get(&ty) else {
        c.execute("UPDATE _events SET status = -1 WHERE id = ?1", [id])?;
        return Ok(true);
    };
    let outcome: Result<(), String> = (|| {
        let tx = c.transaction_with_behavior(TransactionBehavior::Deferred).map_err(|e| e.to_string())?;
        let mut ctx = Ctx::new(&tx, now);
        p.process(&event, &mut ctx)?;
        let emits = ctx.into_emits();
        {
            let mut send = tx.prepare_cached("INSERT INTO _events (ty, data, run_at) VALUES (?1, ?2, ?3)").map_err(|e| e.to_string())?;
            for (ty, data, delay) in emits {
                send.execute(params![ty, data.to_string(), now + delay]).map_err(|e| e.to_string())?;
            }
        }
        let mine = tx.execute("UPDATE _events SET status = 2 WHERE id = ?1 AND status = 1 AND token = ?2", params![id, token]).map_err(|e| e.to_string())?;
        if mine == 0 {
            return Err("lease lost".into()); // dropped uncommitted: another worker holds it now
        }
        tx.commit().map_err(|e| e.to_string())
    })();
    match outcome {
        Ok(()) => {
            stats.ran.fetch_add(1, Ordering::Relaxed);
        }
        Err(e) if conflict(&e) || e == "lease lost" => {
            stats.conflicts.fetch_add(1, Ordering::Relaxed);
            c.execute("UPDATE _events SET status = 0 WHERE id = ?1 AND token = ?2 AND status = 1", params![id, token])?;
        }
        Err(e) => {
            stats.failures.fetch_add(1, Ordering::Relaxed);
            let tried = attempts + 1;
            c.execute("INSERT INTO _failures VALUES (?1, ?2, ?3)", params![id, tried, e])?;
            if tried >= ATTEMPTS {
                c.execute("UPDATE _events SET status = -1, attempts = ?2 WHERE id = ?1 AND token = ?3", params![id, tried, token])?;
            } else {
                c.execute("UPDATE _events SET status = 0, attempts = ?2, run_at = ?3 WHERE id = ?1 AND token = ?4",
                    params![id, tried, now_ms() + BACKOFF_MS * (1 << attempts), token])?;
            }
        }
    }
    Ok(true)
}

/// Work still due now or in flight, across every lane.
fn busy(c: &Connection) -> bool {
    c.query_row("SELECT EXISTS (SELECT 1 FROM _events WHERE status = 1 OR (status = 0 AND run_at <= ?1))", [now_ms()], |r| r.get(0)).unwrap_or(true)
}

impl Pool {
    /// Runs every lane's workers until nothing is due or in flight anywhere.
    pub fn run_until_idle(&self) {
        let mut handles = Vec::new();
        let mut seq = 0_i64;
        for lane in &self.lanes {
            let tys = lane.tys.iter().map(u16::to_string).collect::<Vec<_>>().join(",");
            for _ in 0..lane.workers {
                seq += 1;
                let (path, procs, tys, lease, stats, worker) = (self.path.clone(), self.procs.clone(), tys.clone(), self.lease_ms, self.stats.clone(), seq);
                handles.push(std::thread::spawn(move || {
                    let mut c = connect(&path).expect("worker connection");
                    let mut claims = 0_i64;
                    loop {
                        claims += 1;
                        match work_one(&mut c, &procs, &tys, lease, &stats, worker * 1_000_000_000 + claims) {
                            Ok(true) => {}
                            Ok(false) | Err(_) => {
                                if !busy(&c) {
                                    break;
                                }
                                std::thread::sleep(Duration::from_millis(2));
                            }
                        }
                    }
                }));
            }
        }
        for h in handles {
            let _ = h.join();
        }
    }
}
