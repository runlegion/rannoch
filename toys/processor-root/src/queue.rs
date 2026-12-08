//! A minimal queue: picks the next due event, matches its ty to a processor, calls it, and writes
//! the 2 and the emits in the event's transaction, or retries on a failure. Clock is simulated.

use crate::root::{Ctx, Event, Processor};
use rusqlite::hooks::PreUpdateCase;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Round 7: the rows a transaction wrote into the tables a listener wants, copied by SQLite's
/// pre-update hook, and the listener they go to when the transaction commits.
pub struct Fold {
    rows: Arc<Mutex<Vec<Value>>>,
    on_commit: Box<dyn Fn(&[Value])>,
}

fn json(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null | ValueRef::Blob(_) => Value::Null,
        ValueRef::Integer(i) => Value::from(i),
        ValueRef::Real(f) => Value::from(f),
        ValueRef::Text(t) => Value::from(String::from_utf8_lossy(t).into_owned()),
    }
}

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
    /// Round 7: committed rows handed to a listener. None: no hook.
    fold: Option<Fold>,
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
        Ok(Self { conn, procs, settings: HashMap::new(), now, wiring: None, fold: None })
    }

    /// Round 7: copies each row inserted or updated into a table in `wanted`, as
    /// `{"store": {"table", "row"}}`, and hands them to `on_commit` once the transaction that
    /// wrote them commits; a rollback drops them. A row into any other table is not read.
    pub fn fold_into(&mut self, wanted: &[&str], on_commit: Box<dyn Fn(&[Value])>) -> rusqlite::Result<()> {
        let mut columns: HashMap<String, Vec<String>> = HashMap::new();
        for table in wanted {
            let mut st = self.conn.prepare(&format!("SELECT name FROM pragma_table_info('{table}') ORDER BY cid"))?;
            let names = st.query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            columns.insert((*table).to_owned(), names);
        }
        let rows = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&rows);
        self.conn.preupdate_hook(Some(move |_action, _db: &str, table: &str, case: &PreUpdateCase| {
            let Some(names) = columns.get(table) else { return };
            let mut row = Map::new();
            match case {
                PreUpdateCase::Insert(new) => {
                    for (i, name) in names.iter().enumerate() {
                        if let Ok(v) = new.get_new_column_value(i as i32) {
                            row.insert(name.clone(), json(v));
                        }
                    }
                }
                PreUpdateCase::Update { new_value_accessor: new, .. } => {
                    for (i, name) in names.iter().enumerate() {
                        if let Ok(v) = new.get_new_column_value(i as i32) {
                            row.insert(name.clone(), json(v));
                        }
                    }
                }
                _ => return,
            }
            let item = serde_json::json!({"store": {"table": table, "row": row}});
            sink.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(item);
        }))?;
        self.fold = Some(Fold { rows, on_commit });
        Ok(())
    }

    fn taken(&self) -> Vec<Value> {
        self.fold.as_ref().map(|f| std::mem::take(&mut *f.rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner))).unwrap_or_default()
    }

    /// The transaction committed: its copied rows go to the listener.
    fn committed(&self) {
        let rows = self.taken();
        if let (Some(f), false) = (&self.fold, rows.is_empty()) {
            (f.on_commit)(&rows);
        }
    }

    /// The transaction rolled back: its copied rows are dropped.
    fn rolled_back(&self) {
        self.taken();
    }

    /// Round 7: a query. Runs the step wired to `ty` in a transaction of its own, with no row in
    /// `_events`; its writes commit before it returns, and the caller gets its answer.
    pub fn query(&mut self, ty: u16, data: Value) -> Result<Value, String> {
        let now = self.now;
        let p = self.procs.get(&ty).ok_or_else(|| format!("no step for ty {ty}"))?;
        let tx = self.conn.transaction().map_err(|e| e.to_string())?;
        let mut ctx = Ctx::new(&tx, now);
        // The root's Event has an id; a query has none, so it runs as id 0.
        let event = Event { id: 0, ty, data };
        let wiring = self.wiring.as_ref().and_then(|w| w.get(&ty));
        let done = p.process(&event, &mut ctx).and_then(|()| {
            let (outs, answer) = ctx.finish();
            for (outlet, data, delay) in outs {
                let to = wiring.and_then(|w| w.get(&outlet)).ok_or_else(|| format!("outlet {outlet} is not wired"))?;
                tx.execute("INSERT INTO _events (ty, data, run_at) VALUES (?1, ?2, ?3)", params![to, data.to_string(), now + delay])
                    .map_err(|e| e.to_string())?;
            }
            Ok(answer.unwrap_or(Value::Null))
        });
        match done {
            Ok(answer) => {
                tx.commit().map_err(|e| e.to_string())?;
                self.committed();
                Ok(answer)
            }
            Err(e) => {
                drop(tx);
                self.rolled_back();
                Err(e)
            }
        }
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
                tx.commit()?;
                self.committed();
                Ok(())
            }
            Err(e) => {
                drop(tx); // rolls back everything the processor wrote
                self.rolled_back();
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
