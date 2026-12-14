//! A lane's loop: with a worker free, it reads its next event at status 0 after its cursor, sends
//! its 1, runs it on a blocking thread and reads the next; with nothing to read it waits for the
//! append's signal. At start its cursor is the newest event any of its 1s is about, and it runs again each event with a 1 and no result. The scheduled lane reads its events in id
//! order after its cursor and keeps each one's id and `run_at` until it is due.

use std::collections::{BTreeSet, VecDeque};
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rannoch_core::{LaneSettings, Sender, Status, clock};
use rusqlite::{Connection, OptionalExtension, params};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinSet;
use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    Flow, Flows, Row, Settings, attempt, lock, not_the_apps, queries, read, root, row_of, send,
};

/// Which of `_events`' rows a lane reads, by the rule the broker puts each event in its lane:
/// an event with a `run_at` is the scheduled lane's; any other is the lane its `ty` is listed
/// in, or the default lane's when no lane lists it. A lane reads each of its `ty`s as one range
/// of `_events_ty`, merged by id: its listed `ty`s, and for the default lane also each `ty` of
/// the store that no lane lists. The scheduled lane also reads its events with a `run_at` as a
/// range of `_events_scheduled`.
#[derive(Debug)]
pub(crate) struct Lane {
    pub(crate) name: String,
    /// The scheduled lane: it runs each event once its `run_at` comes.
    scheduled: bool,
    /// The `ty`s the lane's settings list.
    tys: Vec<u16>,
    /// The default lane: it also reads the `ty`s the store holds that no lane lists.
    default: bool,
    /// Every lane's `tys`.
    listed: Vec<u16>,
    /// How many of its events the lane runs at once.
    workers: usize,
}

/// The lanes' loops, from the lanes the settings give: the default lane, the scheduled lane, then
/// the others.
pub(crate) fn lanes(settings: Vec<LaneSettings>) -> Vec<Lane> {
    let listed: Vec<u16> = settings
        .iter()
        .flat_map(|l| l.tys.iter().copied())
        .collect();
    settings
        .into_iter()
        .map(|lane| Lane {
            scheduled: lane.name == "scheduled",
            default: lane.name == "default",
            listed: listed.clone(),
            tys: lane.tys,
            workers: lane.workers.max(1),
            name: lane.name,
        })
        .collect()
}

/// What every lane's loop shares.
pub(crate) struct Context<T, D> {
    pub(crate) conn: Arc<Mutex<Connection>>,
    pub(crate) sender: Sender<T, D>,
    pub(crate) flows: Arc<dyn Flows<T, D>>,
    pub(crate) settings: Settings,
}

impl<T, D> Clone for Context<T, D> {
    fn clone(&self) -> Self {
        Self {
            conn: Arc::clone(&self.conn),
            sender: self.sender.clone(),
            flows: Arc::clone(&self.flows),
            settings: self.settings,
        }
    }
}

/// An event ready to run: its flow, the event, its root, the failed attempts before it and its
/// `ty`.
struct Ready<T, D> {
    flow: Arc<Flow<T, D>>,
    row: Row,
    /// The event's root, or `None` when the event is its own root, so it is held once.
    root: Option<Row>,
    before: u32,
    ty: T,
}

/// What preparing an event came to.
enum Prepared<T, D> {
    /// Its 1 is sent and it has a flow: it runs.
    Ready(Ready<T, D>),
    /// It is done with: binned or passed over.
    Done,
    /// The store failed a read: the lane reads again after `first_wait`.
    Failed,
    /// Rannoch refused its 1: rannoch is shut down, and the lane stops.
    Refused,
}

/// Prepares `row` to run: the -1 when its `ty` is not the app's, its chain back to its root, its
/// 1, and the -1 when its `ty` has no flow.
fn prepare<T, D>(ctx: &Context<T, D>, row: Row) -> Prepared<T, D>
where
    T: TryFrom<u16> + Copy + PartialEq,
    D: From<String>,
{
    let Ok(ty) = T::try_from(row.ty) else {
        not_the_apps(&lock(&ctx.conn), row.id, row.ty);
        return Prepared::Done;
    };
    let chain = root(&lock(&ctx.conn), row.clone());
    let (root, before) = match chain {
        Ok(Some(found)) => found,
        Ok(None) => return Prepared::Done,
        Err(err) => {
            log::error!("the queue could not read the chain of {}: {err}", row.id);
            return Prepared::Failed;
        }
    };
    if !send(&ctx.sender, row.id, ty, "taken", Status::InProgress) {
        return Prepared::Refused;
    }
    let Some(flow) = ctx.flows.flow(row.ty) else {
        send(&ctx.sender, row.id, ty, "no processor", Status::Binned);
        return Prepared::Done;
    };
    let root = (root.id != row.id).then_some(root);
    Prepared::Ready(Ready {
        flow,
        row,
        root,
        before,
        ty,
    })
}

/// The `ty`s the lane reads: its own, and, for the default lane, each `ty` of an event at
/// status 0 with no `run_at` that no lane lists, found by stepping through `_events_ty` one `ty`
/// at a time.
fn tys_of(conn: &Connection, lane: &Lane) -> rusqlite::Result<Vec<u16>> {
    let mut tys = lane.tys.clone();
    if !lane.default {
        return Ok(tys);
    }
    let mut at = -1_i64;
    let mut next = conn.prepare_cached(queries::NEXT_TY)?;
    while let Some(ty) = next
        .query_row(params![at], |r| r.get::<_, u16>(0))
        .optional()?
    {
        if !lane.listed.contains(&ty) {
            tys.push(ty);
        }
        at = i64::from(ty);
    }
    Ok(tys)
}

/// Runs `ready`: its flow, with a panic outside the flow's own handling logged, not unwound.
fn run_ready<T, D>(ctx: &Context<T, D>, ready: Ready<T, D>)
where
    T: Copy + PartialEq,
    D: From<String>,
{
    let Ready {
        flow,
        row,
        root,
        before,
        ty,
    } = ready;
    let ran = panic::catch_unwind(AssertUnwindSafe(|| {
        let root = root.as_ref().unwrap_or(&row);
        attempt(&flow, &row, root, before, ty, &ctx.sender, ctx.settings);
    }));
    if ran.is_err() {
        log::error!("the run of {} panicked outside its flow", row.id);
    }
}

/// A lane's start, for any lane but the scheduled lane, in one read through its 1s: its cursor,
/// the greatest id of an event a 1 is about, or the nil id when it has none; and the events to run
/// again, in id order, each event of its `ty`s that has a 1 and no 2 and no -1. The rule is the
/// same whatever the lane's workers: the queue keeps no state, so it cannot know how many workers
/// the lane had when those 1s were sent. The 1s of events with a `run_at` are left out.
fn start(conn: &Connection, lane: &Lane) -> rusqlite::Result<(String, VecDeque<Row>)> {
    let mut cursor = Uuid::nil().to_string();
    let mut again: Vec<Row> = Vec::new();
    for ty in tys_of(conn, lane)? {
        let last: Option<String> = conn
            .prepare_cached(&queries::last(ty))?
            .query_row([], |r| r.get(0))?;
        if let Some(id) = last
            && id > cursor
        {
            cursor = id;
        }
        let mut unfinished = conn.prepare_cached(&queries::unfinished(ty))?;
        let mut rows = unfinished.query([])?;
        while let Some(r) = rows.next()? {
            again.extend(row_of(r)?);
        }
    }
    again.sort_by_key(|row| row.id);
    again.dedup_by_key(|row| row.id);
    Ok((cursor, again.into()))
}

/// The lane's next event at status 0 after `cursor`: the first of each of its `ty`s' ranges,
/// merged by id. Its id, and the event, or `None` for a row rannoch never writes.
fn next(
    conn: &Connection,
    lane: &Lane,
    cursor: &str,
) -> rusqlite::Result<Option<(String, Option<Row>)>> {
    let mut first: Option<(String, Option<Row>)> = None;
    for ty in tys_of(conn, lane)? {
        let mut range = conn.prepare_cached(&queries::lane(ty))?;
        let mut rows = range.query(params![cursor])?;
        if let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            if first.as_ref().is_none_or(|(at, _)| id < *at) {
                first = Some((id, row_of(r)?));
            }
        }
    }
    Ok(first)
}

/// The scheduled lane's events after `cursor` that have no 2 and no -1: those with a `run_at`, and
/// each of its `ty`s' with none, merged by id; each one's id and `run_at`.
fn scheduled(
    conn: &Connection,
    lane: &Lane,
    cursor: &str,
) -> rusqlite::Result<Vec<(String, Option<String>)>> {
    let mut ranges = vec![queries::scheduled(None)];
    ranges.extend(
        tys_of(conn, lane)?
            .into_iter()
            .map(|ty| queries::scheduled(Some(ty))),
    );
    let mut found = Vec::new();
    for sql in ranges {
        let mut range = conn.prepare_cached(&sql)?;
        let rows = range.query_map(params![cursor], |r| Ok((r.get(0)?, r.get(1)?)))?;
        for row in rows {
            found.push(row?);
        }
    }
    found.sort();
    Ok(found)
}

/// A lane's loop's state.
struct Loop<T, D> {
    lane: Lane,
    ctx: Context<T, D>,
    /// The id of the last event the lane read; `None` until the lane has started.
    cursor: Option<String>,
    /// The events the lane runs again before it reads, found at start: every event with a 1 and
    /// no 2 and no -1, read once through its 1s.
    again: VecDeque<Row>,
    /// The scheduled lane's events read and not yet run, each its `run_at` and id, in the order
    /// they come due; an event with no `run_at` is due at once.
    due: BTreeSet<(Option<DateTime<Utc>>, Uuid)>,
    /// The runs going.
    running: JoinSet<()>,
}

/// Lane `lane`'s loop. It starts its events while it has a worker free and an event to run, then
/// waits for the next of: a signal on `wake`, a run finishing, the scheduled lane's next `run_at`,
/// or, after a read the store failed, `first_wait`. A run is started with the event's 1. Once
/// `wake` closes, or rannoch refuses a 1, it reads nothing more and returns once its runs have
/// finished.
pub(crate) async fn dispatch<T, D>(lane: Lane, ctx: Context<T, D>, mut wake: UnboundedReceiver<()>)
where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    let mut lane = Loop {
        lane,
        ctx,
        cursor: None,
        again: VecDeque::new(),
        due: BTreeSet::new(),
        running: JoinSet::new(),
    };
    let mut open = true;
    // After a read the store failed, the lane reads nothing until then.
    let mut failed: Option<Instant> = None;
    loop {
        // One reading of the clock for the pass: what is due now, and how long until the rest is.
        let (now, time) = (clock::elapsed(), clock::now());
        if open && failed.is_none_or(|at| at <= now) {
            failed = None;
            match lane.fill(time) {
                // A first wait past what an instant can hold waits as long as tokio's sleep would.
                Some(Prepared::Failed) => {
                    let first = lane.ctx.settings.first_wait;
                    let far = now + Duration::from_hours(24 * 365 * 30);
                    failed = Some(now.checked_add(first).unwrap_or(far));
                }
                Some(Prepared::Refused) => open = false,
                _ => {}
            }
        }
        if !open && lane.running.is_empty() {
            return;
        }
        let failed_wait = failed.map(|at| at.saturating_duration_since(now));
        let wait = match (failed_wait, lane.until_due(time)) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
        .filter(|_| open);
        tokio::select! {
            woken = wake.recv(), if open => {
                if woken.is_none() {
                    open = false;
                }
                while wake.try_recv().is_ok() {}
            }
            Some(_) = lane.running.join_next() => {}
            () = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
        }
    }
}

impl<T, D> Loop<T, D>
where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    /// Starts the lane when it has not started, reads the scheduled lane's new events, then
    /// starts runs while a worker is free and an event is ready, a scheduled event when it is due
    /// at `time`. `Failed` when the store failed a read, `Refused` when rannoch refused a 1, else
    /// `None`.
    fn fill(&mut self, time: DateTime<Utc>) -> Option<Prepared<T, D>> {
        if self.cursor.is_none() && !self.lane.scheduled {
            match start(&lock(&self.ctx.conn), &self.lane) {
                Ok((cursor, again)) => (self.cursor, self.again) = (Some(cursor), again),
                Err(err) => {
                    log::error!("lane {} could not find its start: {err}", self.lane.name);
                    return Some(Prepared::Failed);
                }
            }
        }
        if self.lane.scheduled
            && let Err(err) = self.read_scheduled()
        {
            log::error!("lane {} could not read its events: {err}", self.lane.name);
            return Some(Prepared::Failed);
        }
        while self.running.len() < self.lane.workers {
            match self.take(time)? {
                Prepared::Ready(ready) => {
                    log::debug!("lane {} started {}", self.lane.name, ready.row.id);
                    let ctx = self.ctx.clone();
                    self.running.spawn_blocking(move || run_ready(&ctx, ready));
                }
                Prepared::Done => {}
                stop => return Some(stop),
            }
        }
        None
    }

    /// The lane's next event, prepared, or `None` when it has none to run now: an event to run
    /// again, else the scheduled lane's earliest event due at `time`, read from the store, else
    /// the next event after the cursor. The cursor moves past an event unless the store failed a
    /// read.
    fn take(&mut self, time: DateTime<Utc>) -> Option<Prepared<T, D>> {
        if let Some(row) = self.again.front().cloned() {
            let prepared = prepare(&self.ctx, row);
            if !matches!(prepared, Prepared::Failed) {
                self.again.pop_front();
            }
            return Some(prepared);
        }
        if self.lane.scheduled {
            return self.take_due(time);
        }
        let cursor = self.cursor.clone().unwrap_or_default();
        let found = next(&lock(&self.ctx.conn), &self.lane, &cursor);
        let (id, row) = match found {
            Ok(found) => found?,
            Err(err) => {
                log::error!("lane {} could not read its events: {err}", self.lane.name);
                return Some(Prepared::Failed);
            }
        };
        let prepared = if let Some(row) = row {
            prepare(&self.ctx, row)
        } else {
            log::error!(
                "lane {} passed over {id}: a row it could not read",
                self.lane.name
            );
            Prepared::Done
        };
        if !matches!(prepared, Prepared::Failed) {
            self.cursor = Some(id);
        }
        Some(prepared)
    }

    /// The scheduled lane's earliest event when it is due at `time`, read from the store and
    /// prepared.
    fn take_due(&mut self, time: DateTime<Utc>) -> Option<Prepared<T, D>> {
        let &(at, id) = self.due.first()?;
        if at.is_some_and(|at| at > time) {
            return None;
        }
        let event = read(&lock(&self.ctx.conn), queries::EVENT, [id.to_string()]);
        let prepared = match event {
            Ok(mut rows) => rows
                .pop()
                .map_or(Prepared::Done, |row| prepare(&self.ctx, row)),
            Err(err) => {
                log::error!("lane {} could not read {id}: {err}", self.lane.name);
                Prepared::Failed
            }
        };
        if !matches!(prepared, Prepared::Failed) {
            self.due.pop_first();
        }
        Some(prepared)
    }

    /// Reads the scheduled lane's events after its cursor, from the nil id at start, keeping
    /// each one's id and `run_at`, and moves the cursor to the last. A row rannoch never writes is
    /// passed over with a log line.
    fn read_scheduled(&mut self) -> rusqlite::Result<()> {
        let cursor = self
            .cursor
            .clone()
            .unwrap_or_else(|| Uuid::nil().to_string());
        let found = scheduled(&lock(&self.ctx.conn), &self.lane, &cursor)?;
        self.cursor = Some(cursor);
        for (id, run_at) in found {
            let at = run_at.map(|t| t.parse::<DateTime<Utc>>()).transpose();
            match (id.parse::<Uuid>(), at) {
                (Ok(event), Ok(at)) => {
                    self.due.insert((at, event));
                }
                _ => log::error!(
                    "lane {} passed over {id}: a row it could not read",
                    self.lane.name
                ),
            }
            self.cursor = Some(id);
        }
        Ok(())
    }

    /// How long from `time` until the scheduled lane's earliest event comes due, when it is not
    /// yet due at `time`; `None` for one already due, which runs when a worker is free.
    fn until_due(&self, time: DateTime<Utc>) -> Option<Duration> {
        let at = self.due.first()?.0?;
        let wait = (at - time).to_std().ok()?;
        (!wait.is_zero()).then_some(wait)
    }
}

#[cfg(test)]
mod tests {
    use super::{Lane, lanes, next, scheduled, start};
    use crate::queries;
    use rannoch_core::LaneSettings;
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use rusqlite::{Connection, StatementStatus, params};
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use uuid::Uuid;

    /// A lane of `tys` that is neither the default nor the scheduled lane.
    fn lane_of(tys: Vec<u16>) -> Lane {
        Lane {
            name: "items".to_owned(),
            scheduled: false,
            default: false,
            listed: tys.clone(),
            tys,
            workers: 1,
        }
    }

    /// The id of the event numbered `n` in the tests' stores.
    fn id(n: i64) -> String {
        format!("00000000-0000-7000-8000-{n:012x}")
    }

    /// The plan of `sql` with `keys`, one step to a line.
    fn plan_of(store: &Connection, sql: &str, keys: impl rusqlite::Params) -> Vec<String> {
        let mut select = store.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        select
            .query_map(keys, |r| r.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn a_lanes_read_is_a_range_read_from_its_cursor_in_id_order() {
        let store = rannoch_core::forgr::empty_store();
        let nil = Uuid::nil().to_string();
        // Each read, the index it searches, and the range it searches by.
        let reads = [
            (
                queries::lane(1),
                "_events_ty",
                "id>?",
                plan_of(&store, &queries::lane(1), params![nil]),
            ),
            (
                queries::scheduled(None),
                "_events_scheduled",
                "id>?",
                plan_of(&store, &queries::scheduled(None), params![nil]),
            ),
            (
                queries::scheduled(Some(1)),
                "_events_ty",
                "id>?",
                plan_of(&store, &queries::scheduled(Some(1)), params![nil]),
            ),
            (
                queries::last(1),
                "_events_ty",
                "ty=?",
                plan_of(&store, &queries::last(1), params![]),
            ),
            (
                queries::NEXT_TY.to_owned(),
                "_events_ty",
                "ty>?",
                plan_of(&store, queries::NEXT_TY, params![-1]),
            ),
        ];
        for (sql, index, range, plan) in reads {
            println!("{sql}\n{}", plan.join("\n"));
            // The lane's own rows are read by a range on the index, in its order: no scan of the
            // table and no sort of what it reads.
            assert!(
                plan.first().is_some_and(|step| {
                    step.starts_with("SEARCH ")
                        && step.contains(&format!("INDEX {index} ("))
                        && step.contains(range)
                }),
                "{plan:#?}"
            );
            assert!(
                !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                "{plan:#?}"
            );
            assert!(
                !plan.iter().any(|step| step.starts_with("SCAN ")),
                "{plan:#?}"
            );
        }
    }

    /// Inserts `count` events of `ty` at status 0 (with a `run_at` when `scheduled`) whose ids are
    /// numbered from `base`.
    fn insert(store: &Connection, base: i64, count: i64, ty: u16, scheduled: bool) {
        if count == 0 {
            return;
        }
        let run_at = if scheduled {
            "'2030-01-01T00:00:00Z'"
        } else {
            "NULL"
        };
        store
            .execute(
                &format!(
                    "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < ?2 - 1)
                     INSERT INTO _events (id, source, ty, data, run_at, status)
                     SELECT printf('00000000-0000-7000-8000-%012x', ?1 + n), NULL, ?3,
                     json_quote('x'), {run_at}, 0 FROM c"
                ),
                params![base, count, ty],
            )
            .unwrap();
    }

    /// The VM steps of `sql`, run with `keys` to its last row, and how many rows it gave.
    fn steps(store: &Connection, sql: &str, keys: impl rusqlite::Params) -> (i32, usize) {
        let mut select = store.prepare(sql).unwrap();
        let rows = select
            .query_map(keys, |r| r.get::<_, String>(0))
            .unwrap()
            .count();
        (select.get_status(StatementStatus::VmStep), rows)
    }

    #[tokio::test(start_paused = true)]
    async fn a_lanes_read_does_not_grow_with_other_events() {
        // The lane's own 100 events wait, at `ty` 1; what else the store holds differs.
        let read = |others: i64, scheduled: i64| {
            let store = rannoch_core::forgr::empty_store();
            insert(&store, 0x40_0000, 100, 1, false);
            // One event of another lane's `ty` above the lane's, so the lane's range ends at the
            // same place in each store, whatever else the store holds.
            insert(&store, 0x50_0000, 1, 9, false);
            insert(&store, 0x20_0000, others, 2, false);
            // The scheduled lane's events, of another `ty` and of the lane's own.
            insert(&store, 0x30_0000, scheduled, 3, true);
            insert(&store, 0x38_0000, scheduled, 1, true);
            steps(&store, &queries::lane(1), params![Uuid::nil().to_string()])
        };
        let small = read(1_000, 0);
        println!("1,000 others: {small:?}");
        assert_eq!(small.1, 100);
        for (others, scheduled) in [(100_000, 0), (0, 100_000)] {
            let big = read(others, scheduled);
            println!("{others} others, {scheduled} scheduled: {big:?}");
            assert_eq!(big.1, small.1);
            assert_eq!(big.0, small.0, "{big:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_scheduled_lane_reads_its_listed_tys_and_its_run_at_events_in_id_order() {
        // The scheduled lane lists `ty` 1; a scheduled event lies below its `ty` 1 events, and
        // another lane's event above them.
        let store = rannoch_core::forgr::empty_store();
        insert(&store, 0x10, 1, 3, true);
        insert(&store, 0x20, 2, 1, false);
        insert(&store, 0x30, 1, 2, false);
        let lane = Lane {
            name: "scheduled".to_owned(),
            scheduled: true,
            ..lane_of(vec![1])
        };

        let read = scheduled(&store, &lane, &Uuid::nil().to_string()).unwrap();

        // The lane reads the scheduled event and its `ty` 1 events, in id order, each its id and
        // `run_at`
        let ids: Vec<&str> = read.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, [id(0x10), id(0x20), id(0x21)]);
        assert!(read[0].1.is_some() && read[1].1.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_lane_with_two_workers_runs_again_an_event_older_than_its_newest_ones() {
        // A lane of two workers: the event 0x10 has a 1 and no result, and four newer events
        // each have a 1 and a 2
        let store = rannoch_core::forgr::empty_store();
        let row = "INSERT INTO _events (id, source, ty, data, run_at, status)
            VALUES (?1, ?2, 1, ?3, NULL, ?4)";
        let add = |n: i64, source: Option<i64>, data: &str, status: i64| {
            let source = source.map(id);
            store
                .execute(row, params![id(n), source, data, status])
                .unwrap();
        };
        add(0x10, None, "{}", 0);
        add(0x11, Some(0x10), "\"taken\"", 1);
        for n in (0x20..=0x50).step_by(0x10) {
            add(n, None, "{}", 0);
            add(n + 1, Some(n), "\"taken\"", 1);
            add(n + 2, Some(n), "null", 2);
        }
        let lane = Lane {
            workers: 2,
            ..lane_of(vec![1])
        };

        let (cursor, again) = start(&store, &lane).unwrap();

        // The cursor is the newest event a 1 is about, and the older event runs again
        assert_eq!(cursor, id(0x50));
        let again: Vec<String> = again.iter().map(|row| row.id.to_string()).collect();
        assert_eq!(again, [id(0x10)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lane_with_one_worker_runs_again_an_old_event_and_keeps_its_place_after_a_second_stop()
     {
        // A lane of one worker: the event 0x10 has a 1 and no result, left when the lane had more
        // workers, and four newer events each have a 1 and a 2
        let store = rannoch_core::forgr::empty_store();
        let row = "INSERT INTO _events (id, source, ty, data, run_at, status)
            VALUES (?1, ?2, 1, ?3, NULL, ?4)";
        let add = |n: i64, source: Option<i64>, data: &str, status: i64| {
            let source = source.map(id);
            store
                .execute(row, params![id(n), source, data, status])
                .unwrap();
        };
        add(0x10, None, "{}", 0);
        add(0x11, Some(0x10), "\"taken\"", 1);
        for n in (0x20..=0x50).step_by(0x10) {
            add(n, None, "{}", 0);
            add(n + 1, Some(n), "\"taken\"", 1);
            add(n + 2, Some(n), "null", 2);
        }
        add(0x70, None, "{}", 0);
        let lane = lane_of(vec![1]);
        // The old event runs again, and the lane goes on from its newest finished event
        let (cursor, again) = start(&store, &lane).unwrap();
        assert_eq!(cursor, id(0x50));
        let ids = |again: &std::collections::VecDeque<crate::Row>| -> Vec<String> {
            again.iter().map(|row| row.id.to_string()).collect()
        };
        assert_eq!(ids(&again), [id(0x10)]);
        // The queue ran 0x10 again, so its second 1 is the lane's newest, and stopped once more
        // before that run's result or any new event's 1
        add(0x60, Some(0x10), "\"taken\"", 1);
        let (cursor, again) = start(&store, &lane).unwrap();
        // The cursor has not gone back to 0x10: the next read is the waiting event, at once
        assert_eq!(cursor, id(0x50));
        assert_eq!(ids(&again), [id(0x10)]);
        let found = next(&store, &lane, &cursor).unwrap();
        assert_eq!(found.map(|(id, _)| id), Some(id(0x70)));
    }
    /// A store of `finished` events on a file at `path`, alternating between `ty` 1, which no lane
    /// lists, and `ty` 2, lane `items`'s, each with its 1 and its 2; then five waiting events of
    /// each, the first of `ty` 1.
    fn record(path: &Path, finished: i64) -> Connection {
        let path = path.to_string_lossy();
        let empty = rannoch_core::forgr::empty_store();
        empty.execute("VACUUM INTO ?1", [&path]).unwrap();
        let store = Connection::open(&*path).unwrap();
        let rows =
            "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < ?1 - 1),
            k(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM k WHERE k < 2)
            INSERT INTO _events (id, source, ty, data, run_at, status)
            SELECT printf('00000000-0000-7000-8000-%012x', 3 * n + k),
              CASE k WHEN 0 THEN NULL ELSE printf('00000000-0000-7000-8000-%012x', 3 * n) END,
              1 + n % 2, CASE k WHEN 0 THEN '{}' WHEN 1 THEN '\"taken\"' ELSE 'null' END, NULL, k
            FROM c CROSS JOIN k";
        store.execute(rows, [finished]).unwrap();
        let waiting = "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < 9)
            INSERT INTO _events (id, source, ty, data, run_at, status)
            SELECT printf('00000000-0000-7000-8000-%012x', ?1 + n), NULL, 1 + n % 2, '{}', NULL, 0
            FROM c";
        store.execute(waiting, [3 * finished]).unwrap();
        store
    }

    /// The store's steps `f` takes on a new connection to `path`, counted from every statement
    /// it runs as each finishes, and what `f` gave.
    fn steps_of<R>(path: &Path, f: impl FnOnce(&Connection) -> R) -> (i64, R) {
        let mut conn = Connection::open(path).unwrap();
        // Each statement's steps since it was prepared, by its SQL: the connection caches each.
        let seen: Arc<Mutex<HashMap<String, i32>>> = Arc::default();
        let notes = Arc::clone(&seen);
        let note = move |event: TraceEvent<'_>| {
            if let TraceEvent::Profile(stmt, _) = event {
                let steps = stmt.get_status(StatementStatus::VmStep);
                notes.lock().unwrap().insert(stmt.sql().into_owned(), steps);
            }
        };
        conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(note))
            .unwrap();
        let gave = f(&conn);
        let steps = seen.lock().unwrap().values().map(|n| i64::from(*n)).sum();
        (steps, gave)
    }

    /// Toy: what a lane's start costs in the store's steps when every event behind it is
    /// finished. Run with `--ignored --nocapture`. Timed once on rzr with a real clock, on files
    /// just written: 9 ms for 5,000 of the lane's 1s, 90 ms for 50,000, 0.98 s for 500,000 and
    /// 4.2 s for 2,000,000.
    #[tokio::test(start_paused = true)]
    #[ignore = "a timing toy"]
    async fn toy_what_a_start_through_a_lanes_ones_costs() {
        let dir = std::env::temp_dir().join(rannoch_core::clock::new_id().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        for finished in [10_000_i64, 100_000, 1_000_000, 4_000_000] {
            let path = dir.join(format!("{finished}.db"));
            drop(record(&path, finished));
            for workers in [1_usize, 2] {
                // Lane `items` lists `ty` 2: half the record's events are its own.
                let lane = Lane {
                    workers,
                    ..lane_of(vec![2])
                };
                let (steps, (_, again)) = steps_of(&path, |conn| start(conn, &lane).unwrap());
                println!(
                    "{finished} finished ({} the lane's), workers {workers}: {steps} steps, {} to run again",
                    finished / 2,
                    again.len()
                );
            }
            std::fs::remove_file(&path).unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
    /// FR-RANNOCH-153's "The record's size does not slow a lane", in
    /// `tests/features/fr_rannoch_153.feature`.
    #[tokio::test(start_paused = true)]
    async fn the_records_size_does_not_slow_a_lane() {
        // Given a record of ten thousand finished events and one of a hundred thousand
        let dir = std::env::temp_dir().join(rannoch_core::clock::new_id().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let settings = ["default", "scheduled", "items"].map(|name| LaneSettings {
            name: name.to_owned(),
            tys: if name == "items" { vec![2] } else { Vec::new() },
            ..LaneSettings::default()
        });
        let all = lanes(settings.into());
        let measured: Vec<&Lane> = all.iter().filter(|lane| !lane.scheduled).collect();
        let mut costs = Vec::new();
        for finished in [10_000_i64, 100_000] {
            let path = dir.join(format!("{finished}.db"));
            drop(record(&path, finished));

            // When a lane starts and reads its next event on each
            for (ty, lane) in (1_i64..).zip(&measured) {
                let (start_steps, (cursor, again)) =
                    steps_of(&path, |conn| start(conn, lane).unwrap());
                let (read_steps, found) =
                    steps_of(&path, |conn| next(conn, lane, &cursor).unwrap());
                println!(
                    "{finished} finished, lane {}: start {start_steps} steps, read {read_steps}",
                    lane.name
                );
                // Each lane starts at its last finished event, with none to run again, and reads
                // its first waiting one.
                assert_eq!(cursor, id(3 * (finished - 3 + ty)));
                assert!(again.is_empty());
                assert_eq!(found.map(|(id, _)| id), Some(id(3 * finished + ty - 1)));
                costs.push((finished, lane.name.clone(), start_steps, read_steps));
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();

        // Then neither read takes more than twice the store's steps on the larger record; the start
        // reads once through the lane's 1s, and is printed above
        for lane in &measured {
            let of = |finished| {
                costs
                    .iter()
                    .find(|c| c.0 == finished && c.1 == lane.name)
                    .map(|c| (c.2, c.3))
                    .unwrap()
            };
            let (small, large) = (of(10_000), of(100_000));
            assert!(large.1 <= 2 * small.1, "{}: {small:?} {large:?}", lane.name);
        }
    }
}
