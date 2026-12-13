//! A queue that is only its loop: each lane is a tokio task that holds one event at a time, sends
//! its 1, runs its step and sends a retry for a failed run with attempts left, then reads the
//! next; with nothing due it sleeps until the append's signal.
#![allow(clippy::missing_errors_doc)]

use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use chrono::TimeDelta;
use rannoch_core::{Event, Sender, Status, clock};
use rannoch_queue::{Flows, Row, Settings};
use rusqlite::{Connection, OptionalExtension, Params, params_from_iter, types::Type};
use serde_json::Value;
use tokio::sync::{mpsc::UnboundedReceiver, watch};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::{StartError, Ty, added, ready, send, status};

const NEXT: &str = "SELECT * FROM (SELECT e.id, e.source, e.ty, e.data, e.run_at FROM _events e INDEXED BY {i} WHERE e.status = 0 AND e.run_at IS NULL AND e.ty {t} AND e.id > ?1 ORDER BY e.id LIMIT 1)";
const NEWEST: &str = "SELECT * FROM (SELECT e.id, e.source, e.ty, e.data, e.run_at FROM _events s INDEXED BY {i} CROSS JOIN _events e ON e.id = s.source WHERE s.status = 1 AND s.run_at IS NULL AND s.ty {t} AND e.run_at IS NULL ORDER BY s.id DESC LIMIT 1)";
const DUE: &str = "SELECT e.id, e.source, e.ty, e.data, e.run_at FROM _events e INDEXED BY _events_scheduled WHERE e.status = 0 AND e.run_at IS NOT NULL AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status <> 0) ORDER BY e.run_at, e.id LIMIT 1";
const DUE_NEWEST: &str = "SELECT e.id, e.source, e.ty, e.data, e.run_at FROM _events s INDEXED BY _events_status_id CROSS JOIN _events e ON e.id = s.source WHERE s.status = 1 AND e.run_at IS NOT NULL ORDER BY s.id DESC LIMIT 1";
const EVENT: &str = "SELECT id, source, ty, data, run_at FROM _events WHERE id = ?1";
const DONE: &str = "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status IN (2, -1))";
const FAILED: &str = "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status = -1)";

/// Lane `name`'s reads: its next event after `?1`, and the event its newest 1 is about.
#[must_use]
pub fn reads(name: &str, tys: &[u16], listed: &[u16]) -> [String; 2] {
    let listed: Vec<String> = listed.iter().map(u16::to_string).collect();
    let (index, ranges): (&str, Vec<String>) = match name {
        "scheduled" => return [DUE, DUE_NEWEST].map(str::to_owned),
        "default" => (
            "_events_status_id",
            vec![format!("NOT IN ({})", listed.join(","))],
        ),
        _ => (
            "_events_ty",
            tys.iter().map(|ty| format!("= {ty}")).collect(),
        ),
    };
    [(NEXT, ""), (NEWEST, " DESC")].map(|(sql, order)| {
        let one = |t: &String| sql.replace("{i}", index).replace("{t}", t);
        let all: Vec<String> = ranges.iter().map(one).collect();
        format!("{} ORDER BY 1{order} LIMIT 1", all.join(" UNION ALL "))
    })
}

/// The row `sql` reads with `p`, if any.
pub fn read(c: &Connection, sql: &str, p: impl Params) -> rusqlite::Result<Option<Row>> {
    c.prepare_cached(sql)?.query_row(p, row_of).optional()
}

/// A lane's cursor, the event its newest 1 is about, with that event when it has no result.
pub fn start(c: &Connection, reads: &[String; 2]) -> rusqlite::Result<(String, Option<Row>)> {
    let Some(row) = read(c, &reads[1], [])? else {
        return Ok((Uuid::nil().to_string(), None));
    };
    let done = exists(c, DONE, row.id)?;
    Ok((row.id.to_string(), (!done).then_some(row)))
}

fn exists(c: &Connection, sql: &str, id: Uuid) -> rusqlite::Result<bool> {
    let id = id.to_string();
    c.prepare_cached(sql)?.query_row([id], |r| r.get(0))
}

fn parse<T: FromStr>(text: Option<String>, i: usize) -> rusqlite::Result<Option<T>> {
    let bad = |_| rusqlite::Error::InvalidColumnType(i, String::new(), Type::Text);
    text.map(|t| t.parse().map_err(bad)).transpose()
}

/// An event at 0 from a row of id, source, ty, data and `run_at`.
fn row_of(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    let id = parse(r.get(0)?, 0)?.unwrap_or_default();
    let (source, run_at) = (parse(r.get(1)?, 1)?, parse(r.get(4)?, 4)?);
    let (ty, data, status) = (r.get(2)?, r.get(3)?, Status::Added);
    Ok(Event {
        id,
        source,
        ty,
        data,
        run_at,
        status,
    })
}

/// The first attempt of `row`'s chain, back through each source with a -1, and how many failed
/// attempts are behind `row`.
fn chain(c: &Connection, row: &Row) -> rusqlite::Result<(Row, u32)> {
    let (mut at, mut before) = (row.clone(), 0);
    while let Some(source) = at.source {
        if !exists(c, FAILED, source)? {
            break;
        }
        let found = read(c, EVENT, [source.to_string()])?;
        at = found.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        before += 1;
    }
    Ok((at, before))
}

struct Lane {
    reads: [String; 2],
    scheduled: bool,
    conn: Connection,
    sender: Sender<Ty, Value>,
    flows: Arc<dyn Flows<Ty, Value>>,
    settings: Settings,
}

impl Lane {
    /// The loop, until the queue closes or rannoch refuses a 1.
    async fn run(mut self, mut open: watch::Receiver<bool>) {
        let (mut cursor, mut held) = match start(&self.conn, &self.reads) {
            Ok(found) => found,
            Err(e) => return log::error!("a lane could not find its start: {e}"),
        };
        loop {
            if let Some(row) = held.take() {
                let id = row.id;
                cursor = id.to_string();
                if !self.take(row).await {
                    return;
                }
                // The scheduled lane has no cursor: it reads again once this result is on disk.
                while self.scheduled && !exists(&self.conn, DONE, id).unwrap_or(false) {
                    let still = *open.borrow();
                    if !still || open.changed().await.is_err() {
                        return;
                    }
                }
            }
            if !*open.borrow_and_update() {
                return;
            }
            let after = params_from_iter((!self.scheduled).then_some(&cursor));
            let wait = match read(&self.conn, &self.reads[0], after) {
                Ok(Some(row)) if row.run_at.is_none_or(|at| at <= clock::now()) => {
                    held = Some(row);
                    continue;
                }
                Ok(row) => row.and_then(|r| (r.run_at? - clock::now()).to_std().ok()),
                Err(e) => Some(self.settings.first_wait)
                    .inspect(|_| log::error!("a lane could not read its next event: {e}")),
            };
            tokio::select! {
                changed = open.changed() => if changed.is_err() { return },
                () = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
            }
        }
    }

    /// Sends `row`'s 1 and runs its step; false once rannoch refuses the 1.
    async fn take(&mut self, row: Row) -> bool {
        let (id, ty) = (row.id, row.ty);
        let mut one = added(id, ty, Value::from("taken"));
        one.status = Status::InProgress;
        if self.sender.send(one).is_err() {
            return false;
        }
        let why = match (chain(&self.conn, &row), self.flows.flow(ty)) {
            (Ok((root, before)), Some(flow)) => {
                let sender = self.sender.clone();
                let run = move || (flow.run)(&row, &root, &sender);
                match tokio::task::spawn_blocking(run).await {
                    Ok(Err(why)) => return self.retry(id, ty, before, why),
                    Ok(Ok(())) => return true,
                    Err(e) => format!("the run panicked: {e}"),
                }
            }
            (Err(e), _) => format!("its chain cannot be read: {e}"),
            (_, None) => "no processor".to_owned(),
        };
        status(&self.sender, id, ty, Value::from(why), Status::Binned);
        true
    }

    /// A failed run's retry while its chain has attempts left, due after the first wait doubled
    /// for each failed attempt `before` it; true.
    fn retry(&self, id: Uuid, ty: u16, before: u32, why: String) -> bool {
        let (attempts, first) = (self.settings.attempts, self.settings.first_wait);
        let wait = first.checked_mul(2_u32.saturating_pow(before));
        let at = wait.and_then(|w| clock::now().checked_add_signed(TimeDelta::from_std(w).ok()?));
        if let (Some(at), true) = (at, before + 1 < attempts) {
            let mut retry = added(id, ty, Value::from(why));
            retry.run_at = Some(at);
            send(&self.sender, retry);
        }
        true
    }
}

/// The running queue: a task for each lane that carries events, and whether the lanes still read.
#[derive(Debug)]
pub struct Loop(Arc<watch::Sender<bool>>, JoinSet<()>);

impl Loop {
    /// Starts each lane on a connection of its own to `db`; the append's `signal` wakes them all.
    pub(crate) fn start(
        db: &Path,
        mut signal: UnboundedReceiver<()>,
        sender: &Sender<Ty, Value>,
        flows: &Arc<dyn Flows<Ty, Value>>,
        settings: Settings,
    ) -> Result<Self, StartError> {
        let (all, open) = (rannoch_core::lane_settings(), watch::channel(true).0);
        let listed: Vec<u16> = all.iter().flat_map(|l| l.tys.clone()).collect();
        let (open, mut lanes) = (Arc::new(open), JoinSet::new());
        for l in all.iter().filter(|l| l.events && !l.bypass) {
            let (reads, scheduled) = (reads(&l.name, &l.tys, &listed), l.name == "scheduled");
            let (conn, sender, flows) = (ready(db)?, sender.clone(), Arc::clone(flows));
            let lane = Lane {
                reads,
                scheduled,
                conn,
                sender,
                flows,
                settings,
            };
            lanes.spawn(lane.run(open.subscribe()));
        }
        let fan = Arc::clone(&open);
        tokio::spawn(async move {
            while signal.recv().await.is_some() {
                fan.send_modify(|_| {});
            }
            fan.send_replace(false);
        });
        Ok(Self(open, lanes))
    }

    /// Each lane finishes the event it holds and reads nothing more.
    pub fn close(&self) {
        self.0.send_replace(false);
    }

    /// Waits for every lane to return.
    pub async fn join(self) {
        self.1.join_all().await;
    }
}
