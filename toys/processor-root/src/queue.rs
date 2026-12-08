//! A minimal queue: picks the next due event, matches its ty to a processor, calls it, and writes
//! the 2 and the emits in the event's transaction, or retries on a failure. Clock is simulated.

use crate::root::{Ctx, Event, Processor};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashMap;

pub const ATTEMPTS: i64 = 3;
pub const BACKOFF_MS: i64 = 1_000;

pub struct Queue {
    pub conn: Connection,
    procs: HashMap<u16, Box<dyn Processor>>,
    /// The system's retry settings per ty: attempts, then the first backoff in ms, doubling.
    settings: HashMap<u16, (i64, i64)>,
    pub now: i64,
    /// For each event type, where each outlet of its step leads (round 6). None: no outlets.
    pub wiring: Option<HashMap<u16, HashMap<String, u16>>>,
}

impl Queue {
    pub fn open(path: &str, procs: HashMap<u16, Box<dyn Processor>>) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        if std::env::var("TOY_WAL").is_ok() {
            conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")?;
        }
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS _events (id INTEGER PRIMARY KEY, ty INTEGER NOT NULL,
               data TEXT NOT NULL, run_at INTEGER NOT NULL, status INTEGER NOT NULL DEFAULT 0,
               attempts INTEGER NOT NULL DEFAULT 0, source INTEGER);
             CREATE TABLE IF NOT EXISTS _failures (event INTEGER, attempt INTEGER, error TEXT);",
        )?;
        let now = conn.query_row("SELECT coalesce(max(run_at), 0) FROM _events WHERE status != 0", [], |r| r.get(0))?;
        Ok(Self { conn, procs, settings: HashMap::new(), now, wiring: None })
    }

    /// The system's retry settings for `ty`; a flow never sets these.
    pub fn retry(&mut self, ty: u16, attempts: i64, backoff_ms: i64) {
        self.settings.insert(ty, (attempts, backoff_ms));
    }

    pub fn send(&self, ty: u16, data: &serde_json::Value, run_at: i64) -> rusqlite::Result<()> {
        self.conn.execute("INSERT INTO _events (ty, data, run_at) VALUES (?1, ?2, ?3)", params![ty, data.to_string(), run_at])?;
        Ok(())
    }

    /// Runs every event due up to `until`, in run_at order. Returns how many it ran.
    pub fn run(&mut self, until: i64) -> rusqlite::Result<usize> {
        let mut ran = 0;
        loop {
            let next: Option<(i64, u16, String, i64, i64)> = self
                .conn
                .query_row(
                    "SELECT id, ty, data, run_at, attempts FROM _events
                     WHERE status = 0 AND run_at <= ?1 ORDER BY run_at, id LIMIT 1",
                    [until],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;
            let Some((id, ty, data, run_at, attempts)) = next else { return Ok(ran) };
            self.now = self.now.max(run_at);
            let event = Event { id, ty, data: serde_json::from_str(&data).unwrap_or_default() };
            self.one(&event, attempts)?;
            ran += 1;
        }
    }

    fn one(&mut self, event: &Event, attempts: i64) -> rusqlite::Result<()> {
        let now = self.now;
        let Some(p) = self.procs.get(&event.ty) else {
            self.conn.execute("UPDATE _events SET status = -1 WHERE id = ?1", [event.id])?;
            return Ok(());
        };
        let tx = self.conn.transaction()?;
        let mut ctx = Ctx::new(&tx, now);
        let wiring = self.wiring.as_ref().and_then(|w| w.get(&event.ty));
        let done = p.process(event, &mut ctx).and_then(|()| {
            let (mut emits, outs) = ctx.split();
            for (outlet, data, delay) in outs {
                let ty = wiring.and_then(|w| w.get(&outlet)).ok_or_else(|| format!("outlet {outlet} is not wired"))?;
                emits.push((*ty, data, delay));
            }
            Ok(emits)
        });
        match done {
            Ok(emits) => {
                {
                    let mut send = tx.prepare_cached("INSERT INTO _events (ty, data, run_at, source) VALUES (?1, ?2, ?3, ?4)")?;
                    for (ty, data, delay) in emits {
                        send.execute(params![ty, data.to_string(), now + delay, event.id])?;
                    }
                }
                tx.execute("UPDATE _events SET status = 2 WHERE id = ?1", [event.id])?;
                tx.commit()
            }
            Err(e) => {
                drop(tx); // rolls back everything the processor wrote
                let tried = attempts + 1;
                let (most, backoff) = self.settings.get(&event.ty).copied().unwrap_or((ATTEMPTS, BACKOFF_MS));
                self.conn.execute("INSERT INTO _failures VALUES (?1, ?2, ?3)", params![event.id, tried, e])?;
                if tried >= most {
                    self.conn.execute("UPDATE _events SET status = -1, attempts = ?2 WHERE id = ?1", params![event.id, tried])?;
                } else {
                    let at = now + backoff * (1 << attempts);
                    self.conn.execute("UPDATE _events SET attempts = ?2, run_at = ?3 WHERE id = ?1", params![event.id, tried, at])?;
                }
                Ok(())
            }
        }
    }
}
