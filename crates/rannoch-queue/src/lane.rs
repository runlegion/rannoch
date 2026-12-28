//! A lane's loop: when it has a worker free and holds no event, it reads its next events at
//! status 0 after its cursor that have no 2 and no -1, as many as its batch, 1 by default, and
//! holds them in memory, with no 1. Each time a worker is free it takes the next it holds, sends
//! its 1 and runs it on a thread of its own; a stop drops what it holds, to be read again at the
//! next start. With nothing to read it waits for the append's signal. Its cursor is in memory
//! and begins at the nil id, so its first read passes its finished events and takes the first
//! that is not; a read that finds nothing left to do moves the cursor to the last event it
//! passed, so the next goes on from there; before it sends the 1 of an event a stop left with a 1
//! and no result, it reads that the event has one, and tells the run it was cut short. The
//! scheduled lane reads its events in id order after its cursor and keeps each one's id and
//! `run_at` until it is due. A retry and its failed attempt's -1 reach disk from different lanes,
//! in either order: the scheduled lane runs a retry once that -1 is on disk, and until then puts
//! it back `first_wait` later, once its pass has gone on to the events due after it. An event
//! with no result whose retry is on disk, whether its 1 is on disk or not, was not cut short: its
//! run failed and its -1 was lost. Its lane sends that -1, with the reason the retry carries, and
//! does not run it.

use std::cell::Cell;
use std::collections::{BTreeSet, VecDeque};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use rannoch_core::{LaneSettings, Sender, Status, clock};
use rusqlite::{Connection, OptionalExtension, Rows, params};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::{
    Chain, Flow, Flows, Row, Settings, attempt, lock, not_the_apps, queries, read, root, row_of,
    send,
};

/// Which of `_events`' rows a lane reads, by the rule the broker puts each event in its lane:
/// an event with a `run_at` is the scheduled lane's; any other is the lane its `ty` is listed
/// in, or the default lane's when no lane lists it. A lane reads each of its `ty`s as one range
/// of `_events_ty`, merged by id: its listed `ty`s, and for the default lane also each `ty` of
/// the store that no lane lists. The scheduled lane also reads its events with a `run_at` as a
/// range of `_events_scheduled`, merged with its `ty`s by id.
#[derive(Debug)]
pub(crate) struct Lane {
    pub(crate) name: String,
    /// The scheduled lane: it runs each event once its `run_at` comes.
    scheduled: bool,
    /// The `ty`s the lane's settings list.
    tys: Vec<u16>,
    /// The default lane: it also reads the `ty`s the store holds that no lane lists.
    default: bool,
    /// The most `ty`s no lane lists that the default lane has found in the store at once, so the
    /// [`room`] it makes for them never shrinks.
    found: Cell<usize>,
    /// Every lane's `tys`.
    listed: Vec<u16>,
    /// How many of its events the lane runs at once.
    workers: usize,
    /// How many of its events the lane picks up in one read; the scheduled lane does not use it.
    batch: usize,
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
            found: Cell::new(0),
            listed: listed.clone(),
            tys: lane.tys,
            workers: lane.workers.max(1),
            batch: lane.batch.max(1),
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
    /// Set once a lane stops reading: its wake closed or rannoch refused a 1.
    pub(crate) stopping: Arc<AtomicBool>,
}

impl<T, D> Clone for Context<T, D> {
    fn clone(&self) -> Self {
        Self {
            conn: Arc::clone(&self.conn),
            sender: self.sender.clone(),
            flows: Arc::clone(&self.flows),
            settings: self.settings,
            stopping: Arc::clone(&self.stopping),
        }
    }
}

/// An event ready to run: its flow, the event, its root, the failed attempts before it, its `ty`,
/// and whether it was cut short.
struct Ready<T, D> {
    flow: Arc<Flow<T, D>>,
    row: Row,
    /// The event's root, or `None` when the event is its own root, so it is held once.
    root: Option<Row>,
    before: u32,
    ty: T,
    /// The event had a 1 on disk before the lane sent this one: a run of it started and rannoch
    /// stopped before its result.
    cut_short: bool,
}

/// What preparing an event came to.
enum Prepared<T, D> {
    /// Its 1 is sent and it has a flow: it runs.
    Ready(Ready<T, D>),
    /// It is done with: binned or passed over.
    Done,
    /// Its -1 is sent and it is not retried: the lane calls [`Flows::ended`] with it on a thread
    /// of its own.
    Ended(Row),
    /// A retry whose failed attempt's 2 or -1 is not on disk yet: the scheduled lane puts it back
    /// `first_wait` later, once its pass ends.
    Waiting,
    /// The store failed a read: the lane reads again after `first_wait`, its cursor where it was.
    Failed,
    /// Rannoch refused its 1: rannoch is shut down, and the lane stops.
    Refused,
}

/// Prepares `row` to run: the -1 when its `ty` is not the app's, whether it waits for its failed
/// attempt's result, the -1 a crash lost when its retry is on disk, its chain back to its root,
/// whether it already has a 1, its 1, and the -1 when its `ty` has no flow. The first and last -1
/// end it.
fn prepare<T, D>(ctx: &Context<T, D>, row: Row) -> Prepared<T, D>
where
    T: TryFrom<u16> + Copy + PartialEq,
    D: From<String>,
{
    let Ok(ty) = T::try_from(row.ty) else {
        not_the_apps(&lock(&ctx.conn), row.id, row.ty);
        return Prepared::Ended(row);
    };
    match waits(&lock(&ctx.conn), &row) {
        Ok(false) => {}
        Ok(true) => return Prepared::Waiting,
        Err(err) => {
            log::error!("the queue could not read the chain of {}: {err}", row.id);
            return Prepared::Failed;
        }
    }
    // A retry on disk is the record of a run that failed, whose -1 was lost with the process.
    let retry = lock(&ctx.conn)
        .query_row(queries::RETRY, params![row.id.to_string(), row.ty], |r| {
            r.get::<_, String>(0)
        })
        .optional();
    match retry {
        Ok(None) => {}
        Ok(Some(reason)) => {
            return if send(&ctx.sender, row.id, ty, &reason, Status::Binned) {
                Prepared::Done
            } else {
                Prepared::Refused
            };
        }
        Err(err) => {
            log::error!(
                "the queue could not read whether {} has a retry: {err}",
                row.id
            );
            return Prepared::Failed;
        }
    }
    let chain = root(&lock(&ctx.conn), row.clone());
    let (root, before) = match chain {
        Ok(Some(found)) => found,
        Ok(None) => return Prepared::Done,
        Err(err) => {
            log::error!("the queue could not read the chain of {}: {err}", row.id);
            return Prepared::Failed;
        }
    };
    // Read before this run's 1 is sent. A 1 that never reached disk cannot be told from none.
    let started = lock(&ctx.conn).query_row(queries::STARTED, [row.id.to_string()], |r| {
        r.get::<_, bool>(0)
    });
    let cut_short = match started {
        Ok(started) => started,
        Err(err) => {
            log::error!("the queue could not read whether {} has a 1: {err}", row.id);
            return Prepared::Failed;
        }
    };
    if !send(&ctx.sender, row.id, ty, "taken", Status::InProgress) {
        return Prepared::Refused;
    }
    let Some(flow) = ctx.flows.flow(row.ty) else {
        send(&ctx.sender, row.id, ty, "no processor", Status::Binned);
        return Prepared::Ended(row);
    };
    let root = (root.id != row.id).then_some(root);
    Prepared::Ready(Ready {
        flow,
        row,
        root,
        before,
        ty,
        cut_short,
    })
}

/// Whether `row` is a retry whose failed attempt's 2 or -1 is not on disk yet: it has a `run_at`,
/// as every retry does, and its source is an event of its own `ty` with no 2 and no -1. A retry
/// is sent after its failed attempt's -1, but each is written with its own lane's batch.
fn waits(conn: &Connection, row: &Row) -> rusqlite::Result<bool> {
    let (Some(source), Some(_)) = (row.source, row.run_at) else {
        return Ok(false);
    };
    let Some(before) = read(conn, queries::EVENT, [source.to_string()])?.pop() else {
        return Ok(false);
    };
    if before.ty != row.ty {
        return Ok(false);
    }
    conn.query_row(queries::UNFINISHED, [source.to_string()], |r| r.get(0))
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

/// The statements a connection caches by rusqlite's default.
const CACHED: usize = 16;

/// Makes room in the statement cache of the queue's connection for every statement the lanes
/// read with `tys` `ty`s among them: each `ty`'s range and the last event it passed, the
/// scheduled lane's `run_at` range and its last, the step through the store's `ty`s and the read
/// of one event; never less than rusqlite's default of 16. The queue calls it as it takes the
/// connection, with the `ty`s the settings list, and again only as the most the default lane has
/// found at once grows, so the room never shrinks while the queue runs. A statement of a lane's
/// read is then prepared again only when the lanes have read more `ty`s, counted once each, than
/// it has room for: a trimmed default lane can read more, one after another, than it ever finds
/// at once. rusqlite gives no way to read a connection's capacity, so this one replaces any the
/// app set.
pub(crate) fn room(conn: &Connection, tys: usize) {
    conn.set_prepared_statement_cache_capacity((2 * (tys + 1) + 2).max(CACHED));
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
        cut_short,
    } = ready;
    let ran = panic::catch_unwind(AssertUnwindSafe(|| {
        let root = root.as_ref().unwrap_or(&row);
        attempt(&flow, &row, root, before, ty, cut_short, ctx);
    }));
    if ran.is_err() {
        log::error!("the run of {} panicked outside its flow", row.id);
    }
}

/// Calls [`Flows::ended`] with `row`, whose -1 the lane sent, with a panic logged, not unwound.
fn ended<T, D>(ctx: &Context<T, D>, row: &Row) {
    let chain = Chain::new(ctx);
    let ran = panic::catch_unwind(AssertUnwindSafe(|| {
        ctx.flows.ended(row, &chain, &ctx.sender);
    }));
    if ran.is_err() {
        log::error!("the end of {} panicked", row.id);
    }
}

/// What a lane makes of a row it reads, or `None` for a row that does not parse, which rannoch
/// never writes.
type Of<R> = fn(&rusqlite::Row<'_>) -> rusqlite::Result<Option<R>>;

/// A row the lane read: its id, and what the lane made of it.
type Read<R> = (String, Option<R>);

/// A range's next row, or `None` at its end.
fn head<R>(rows: &mut Rows<'_>, of: Of<R>) -> rusqlite::Result<Option<Read<R>>> {
    match rows.next()? {
        Some(r) => Ok(Some((r.get(0)?, of(r)?))),
        None => Ok(None),
    }
}

/// A scheduled event's `run_at` and id.
type Due = (Option<Timestamp>, Uuid);

/// The `run_at` and id of a row of the scheduled lane's read.
fn due_of(r: &rusqlite::Row<'_>) -> rusqlite::Result<Option<Due>> {
    let (id, run_at) = (r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?);
    let (Ok(id), Ok(run_at)) = (id.parse(), run_at.map(|t| t.parse()).transpose()) else {
        return Ok(None);
    };
    Ok(Some((run_at, id)))
}

/// What a lane's read found: the rows left to do, and, when it found none, the id of the last of
/// the lane's events it passed, if it passed any.
type Found<R> = (Vec<Read<R>>, Option<String>);

/// The lane's events at status 0 after `cursor` that have no 2 and no -1, in id order, `most` at
/// most, each made by `of`: each `ty` of the lane as one range of the store, and the scheduled
/// lane's events with a `run_at` as one more, the ranges merged by id. The scheduled lane reads
/// each event's id and `run_at`, any other lane the whole event. The read is one read
/// transaction, so the lane's `ty`s and every range are read in one snapshot of the store: a
/// lane's events are written in id order, so an event of one range written before an event
/// another range reads is read too. When it finds nothing left to do, it gives the last of the
/// lane's events it passed, each of them finished. When the default lane finds more `ty`s than
/// it has before, it makes [`room`] for them beside every lane's listed ones.
fn read_lane<R>(
    conn: &Connection,
    lane: &Lane,
    cursor: &str,
    most: usize,
    of: Of<R>,
) -> rusqlite::Result<Found<R>> {
    let snapshot = conn.unchecked_transaction()?;
    let found = read_ranges(&snapshot, lane, cursor, most, of)?;
    snapshot.commit()?;
    Ok(found)
}

/// [`read_lane`]'s read, inside its transaction.
fn read_ranges<R>(
    conn: &Connection,
    lane: &Lane,
    cursor: &str,
    most: usize,
    of: Of<R>,
) -> rusqlite::Result<Found<R>> {
    // Each range: `None` for the scheduled lane's events with a `run_at`, else its `ty`.
    let mut ranges = Vec::new();
    if lane.scheduled {
        ranges.push(None);
    }
    let tys = tys_of(conn, lane)?;
    let found = tys.len() - lane.tys.len();
    if lane.default && found > lane.found.get() {
        lane.found.set(found);
        room(conn, lane.listed.len() + found);
    }
    ranges.extend(tys.into_iter().map(Some));
    let mut selects = Vec::new();
    for &range in &ranges {
        let sql = match range {
            Some(ty) if !lane.scheduled => queries::lane(ty),
            range => queries::scheduled(range),
        };
        selects.push(conn.prepare_cached(&sql)?);
    }
    let mut heads = Vec::new();
    for select in &mut selects {
        let mut rows = select.query(params![cursor])?;
        let first = head(&mut rows, of)?;
        heads.push((rows, first));
    }
    let mut out = Vec::new();
    while out.len() < most {
        let earliest = heads
            .iter_mut()
            .filter(|range| range.1.is_some())
            .min_by(|a, b| a.1.as_ref().map(|r| &r.0).cmp(&b.1.as_ref().map(|r| &r.0)));
        let Some((rows, at)) = earliest else {
            break;
        };
        let Some(found) = at.take() else {
            break;
        };
        out.push(found);
        if out.len() < most {
            *at = head(rows, of)?;
        }
    }
    if !out.is_empty() {
        return Ok((out, None));
    }
    let mut passed = None;
    for range in ranges {
        let mut last = conn.prepare_cached(&queries::last(range))?;
        let id: Option<String> = last.query_row(params![cursor], |r| r.get(0))?;
        passed = passed.max(id);
    }
    Ok((out, passed))
}

/// A lane's loop's state.
struct Loop<T, D> {
    lane: Lane,
    ctx: Context<T, D>,
    /// The id of the last event the lane took to run, not of one it read and still holds; for the
    /// scheduled lane, of the last it read; or, after a read that found nothing left to do, of the
    /// last of the lane's events that read passed. It is the nil id until then. Every event of
    /// the lane at or before it is finished, running on this lane or held in `due`.
    cursor: String,
    /// The scheduled lane's events read and not yet run, each its `run_at` and id, in the order
    /// they come due; an event with no `run_at` is due at once.
    due: BTreeSet<Due>,
    /// The runs going.
    running: JoinSet<()>,
    /// The events the lane's last read picked up and it has not yet taken, in id order. Each is
    /// prepared, and its 1 sent, only when it is taken.
    held: VecDeque<Read<Row>>,
}

/// Lane `lane`'s loop. It starts its events while it has a worker free and an event to run, then
/// waits for the next of: a signal on `wake`, a run finishing, the scheduled lane's next `run_at`,
/// or, after a read the store failed, `first_wait`. It reads the clock once for each pass. A run
/// is started with the event's 1. Once `wake` closes, or rannoch refuses a 1, it reads nothing
/// more and returns once its runs have finished.
pub(crate) async fn dispatch<T, D>(lane: Lane, ctx: Context<T, D>, mut wake: UnboundedReceiver<()>)
where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    let mut lane = Loop {
        lane,
        ctx,
        cursor: Uuid::nil().to_string(),
        due: BTreeSet::new(),
        running: JoinSet::new(),
        held: VecDeque::new(),
    };
    let mut open = true;
    // After a read the store failed, the lane reads nothing until then.
    let mut failed: Option<Timestamp> = None;
    loop {
        // One reading of the clock for the pass: what is due now, and how long until the rest is.
        let now = clock::now();
        if open && failed.is_none_or(|at| at <= now) {
            failed = None;
            match lane.fill(now) {
                Some(Prepared::Failed) => {
                    let first = SignedDuration::try_from(lane.ctx.settings.first_wait).ok();
                    let at = first.and_then(|first| now.checked_add(first).ok());
                    failed = Some(at.unwrap_or(Timestamp::MAX));
                }
                Some(Prepared::Refused) => open = false,
                _ => {}
            }
        }
        if !open {
            lane.ctx.stopping.store(true, Ordering::SeqCst);
        }
        if !open && lane.running.is_empty() {
            return;
        }
        let until_failed = failed.and_then(|at| Duration::try_from(at.duration_since(now)).ok());
        let wait = match (until_failed, lane.until_due(now)) {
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
    /// Reads the scheduled lane's new events, then starts runs while a worker is free and an
    /// event is ready, a scheduled event when it is due at `now`. The retries it puts back are
    /// due again only once the pass ends, so a pass takes each event once. `Failed` when the
    /// store failed a read, `Refused` when rannoch refused a 1, else `None`.
    fn fill(&mut self, now: Timestamp) -> Option<Prepared<T, D>> {
        if self.lane.scheduled
            && let Err(err) = self.read_scheduled()
        {
            log::error!("lane {} could not read its events: {err}", self.lane.name);
            return Some(Prepared::Failed);
        }
        let mut put_back = Vec::new();
        let mut stopped = None;
        while self.running.len() < self.lane.workers {
            let Some(prepared) = self.take(now, &mut put_back) else {
                break;
            };
            match prepared {
                Prepared::Ready(ready) => {
                    log::debug!("lane {} started {}", self.lane.name, ready.row.id);
                    let ctx = self.ctx.clone();
                    self.running.spawn_blocking(move || run_ready(&ctx, ready));
                }
                Prepared::Ended(row) => {
                    let ctx = self.ctx.clone();
                    self.running.spawn_blocking(move || ended(&ctx, &row));
                }
                Prepared::Done => {}
                stop => {
                    stopped = Some(stop);
                    break;
                }
            }
        }
        self.due.extend(put_back);
        stopped
    }

    /// The lane's next event, prepared, or `None` when it has none to run now: the scheduled
    /// lane's earliest event due at `now`, else the next event the lane holds, read with up to
    /// its batch after the cursor when it holds none. The cursor moves past the event unless the
    /// store failed a read, which drops what the lane holds; when the read finds nothing left to
    /// do, it moves to the last of the lane's events the read passed.
    fn take(&mut self, now: Timestamp, put_back: &mut Vec<Due>) -> Option<Prepared<T, D>> {
        if self.lane.scheduled {
            return self.take_due(now, put_back);
        }
        if self.held.is_empty() {
            let most = self.lane.batch;
            let found = read_lane(
                &lock(&self.ctx.conn),
                &self.lane,
                &self.cursor,
                most,
                row_of,
            );
            match found {
                Ok((found, passed)) => {
                    if found.is_empty() {
                        if let Some(passed) = passed {
                            self.cursor = passed;
                        }
                        return None;
                    }
                    self.held.extend(found);
                }
                Err(err) => {
                    log::error!("lane {} could not read its events: {err}", self.lane.name);
                    return Some(Prepared::Failed);
                }
            }
        }
        let (id, row) = self.held.pop_front()?;
        let prepared = if let Some(row) = row {
            log::debug!("lane {} read {}", self.lane.name, row.id);
            prepare(&self.ctx, row)
        } else {
            log::error!(
                "lane {} passed over {id}: a row it could not read",
                self.lane.name
            );
            Prepared::Done
        };
        if matches!(prepared, Prepared::Failed | Prepared::Waiting) {
            self.held.clear();
        } else {
            self.cursor = id;
        }
        Some(prepared)
    }

    /// The scheduled lane's earliest event when it is due at `now`, read from the store and
    /// prepared. A retry that waits leaves `due` for `put_back`, `first_wait` after `now`.
    fn take_due(&mut self, now: Timestamp, put_back: &mut Vec<Due>) -> Option<Prepared<T, D>> {
        let &(at, id) = self.due.first()?;
        if at.is_some_and(|at| at > now) {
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
        match prepared {
            Prepared::Failed => {}
            Prepared::Waiting => {
                self.due.pop_first();
                let first = SignedDuration::try_from(self.ctx.settings.first_wait).ok();
                let later = first.and_then(|first| now.checked_add(first).ok());
                put_back.push((Some(later.unwrap_or(Timestamp::MAX)), id));
                return Some(Prepared::Done);
            }
            _ => {
                self.due.pop_first();
            }
        }
        Some(prepared)
    }

    /// Reads the scheduled lane's events after its cursor, keeping each one's id and `run_at`,
    /// and moves the cursor to the last; when it finds nothing left to do, to the last of the
    /// lane's events it passed. A row rannoch never writes is passed over with a log line.
    fn read_scheduled(&mut self) -> rusqlite::Result<()> {
        let (found, passed) = read_lane(
            &lock(&self.ctx.conn),
            &self.lane,
            &self.cursor,
            usize::MAX,
            due_of,
        )?;
        if let Some(passed) = passed {
            self.cursor = passed;
        }
        for (id, due) in found {
            if let Some(due) = due {
                log::debug!("lane {} read {}", self.lane.name, due.1);
                self.due.insert(due);
            } else {
                log::error!(
                    "lane {} passed over {id}: a row it could not read",
                    self.lane.name
                );
            }
            self.cursor = id;
        }
        Ok(())
    }

    /// How long from `now` until the earliest of the scheduled lane's events not yet due at `now`
    /// comes due. One already due runs when a worker is free, or, put back, when the lane next
    /// wakes.
    fn until_due(&self, now: Timestamp) -> Option<Duration> {
        self.due
            .iter()
            .find_map(|&(at, _)| at.filter(|at| *at > now))
            .and_then(|at| Duration::try_from(at.duration_since(now)).ok())
    }
}

#[cfg(test)]
mod tests {
    use super::{Lane, lanes, read_lane};
    use crate::queries;
    use rannoch_core::LaneSettings;
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use rusqlite::{Connection, StatementStatus, params};
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use uuid::Uuid;

    /// A lane of `tys` that is neither the default nor the scheduled lane.
    fn lane_of(tys: Vec<u16>) -> Lane {
        Lane {
            name: "items".to_owned(),
            scheduled: false,
            default: false,
            found: std::cell::Cell::default(),
            listed: tys.clone(),
            tys,
            workers: 1,
            batch: 1,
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
                queries::NEXT_TY.to_owned(),
                "_events_ty",
                "ty>?",
                plan_of(&store, queries::NEXT_TY, params![-1]),
            ),
            (
                queries::last(None),
                "_events_scheduled",
                "id>?",
                plan_of(&store, &queries::last(None), params![nil]),
            ),
            (
                queries::last(Some(1)),
                "_events_ty",
                "id>?",
                plan_of(&store, &queries::last(Some(1)), params![nil]),
            ),
        ];
        for (sql, index, range, plan) in reads {
            println!("{sql}\n{}", plan.join("\n"));
            // The lane's own rows are read by a range on the index from the cursor, in id order:
            // no scan of the table and no sort of what it reads.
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

        let nil = Uuid::nil().to_string();
        let (read, _) = read_lane(&store, &lane, &nil, usize::MAX, super::due_of).unwrap();

        // The lane reads the scheduled event and its `ty` 1 events, in id order, each its id and
        // `run_at`
        let ids: Vec<&str> = read.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, [id(0x10), id(0x20), id(0x21)]);
        let run_at = |at: usize| read[at].1.unwrap().0;
        assert!(run_at(0).is_some() && run_at(1).is_none());
        // And reads no event's data: each of its selects returns the id and `run_at` alone
        for ty in [None, Some(1)] {
            let select = store.prepare(&queries::scheduled(ty)).unwrap();
            let columns: Vec<&str> = select.column_names().collect();
            assert_eq!(columns, ["id", "run_at"]);
        }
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

    /// Each statement's steps since it was prepared, by its SQL: the connection caches each.
    type Seen = Arc<Mutex<HashMap<String, i32>>>;

    /// A new connection to `path`, and the steps of every statement it runs, noted as each
    /// finishes.
    fn traced(path: &Path) -> (Connection, Seen) {
        let mut conn = Connection::open(path).unwrap();
        let seen: Seen = Arc::default();
        let notes = Arc::clone(&seen);
        let note = move |event: TraceEvent<'_>| {
            if let TraceEvent::Profile(stmt, _) = event {
                let steps = stmt.get_status(StatementStatus::VmStep);
                notes.lock().unwrap().insert(stmt.sql().into_owned(), steps);
            }
        };
        conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(note))
            .unwrap();
        (conn, seen)
    }

    /// The steps `seen` noted, summed.
    fn total(seen: &Seen) -> i64 {
        seen.lock().unwrap().values().map(|n| i64::from(*n)).sum()
    }

    /// The store's steps `f` takes on a new connection to `path`, counted from every statement
    /// it runs as each finishes, and what `f` gave.
    fn steps_of<R>(path: &Path, f: impl FnOnce(&Connection) -> R) -> (i64, R) {
        let (conn, seen) = traced(path);
        let gave = f(&conn);
        (total(&seen), gave)
    }

    /// The id of the lane's next event after `cursor` on `conn`.
    fn next(conn: &Connection, lane: &Lane, cursor: &str) -> Option<String> {
        let (mut read, _) = read_lane(conn, lane, cursor, 1, crate::row_of).unwrap();
        read.pop().map(|(id, _)| id)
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

            // When a lane that has started reads its next event on each: its first read, from
            // the nil id, passes every finished event, and its next goes on from the cursor
            for (ty, lane) in (1_i64..).zip(&measured) {
                let nil = Uuid::nil().to_string();
                let (first_steps, first) = steps_of(&path, |conn| next(conn, lane, &nil));
                let cursor = first.unwrap();
                let (read_steps, found) = steps_of(&path, |conn| next(conn, lane, &cursor));
                println!(
                    "{finished} finished, lane {} of {} worker(s): first read {first_steps} steps, next {read_steps}",
                    lane.name, lane.workers
                );
                // Each lane's first read is its first waiting event, and its next the one after.
                assert_eq!(cursor, id(3 * finished + ty - 1));
                assert_eq!(found, Some(id(3 * finished + ty + 1)));
                costs.push((finished, lane.name.clone(), read_steps));
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();

        // Then neither takes more than twice the store's steps on the larger record
        for lane in &measured {
            let of = |finished| {
                costs
                    .iter()
                    .find(|c| c.0 == finished && c.1 == lane.name)
                    .map(|c| c.2)
                    .unwrap()
            };
            let (small, large) = (of(10_000), of(100_000));
            assert!(large <= 2 * small, "{}: {small} {large}", lane.name);
        }
    }

    /// A store of `finished` events on a file at `path`, each with its 1 and its 2, and nothing
    /// left to do: in turn of `ty` 1, which no lane lists, of `ty` 2, lane `items`'s, and of `ty`
    /// 3 with a `run_at`, the scheduled lane's.
    fn history(path: &Path, finished: i64) {
        let path = path.to_string_lossy();
        let empty = rannoch_core::forgr::empty_store();
        empty.execute("VACUUM INTO ?1", [&path]).unwrap();
        let rows =
            "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < ?1 - 1),
            k(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM k WHERE k < 2)
            INSERT INTO _events (id, source, ty, data, run_at, status)
            SELECT printf('00000000-0000-7000-8000-%012x', 3 * n + k),
              CASE k WHEN 0 THEN NULL ELSE printf('00000000-0000-7000-8000-%012x', 3 * n) END,
              1 + n % 3, CASE k WHEN 0 THEN '{}' WHEN 1 THEN '\"taken\"' ELSE 'null' END,
              CASE WHEN k = 0 AND n % 3 = 2 THEN '2030-01-01T00:00:00Z' END, k
            FROM c CROSS JOIN k";
        Connection::open(&*path)
            .unwrap()
            .execute(rows, [finished])
            .unwrap();
    }

    /// What `lane`'s read after `cursor` on `conn` found: how many events left to do, and the
    /// last of the lane's events it passed.
    fn read_of(conn: &Connection, lane: &Lane, cursor: &str) -> (usize, Option<String>) {
        if lane.scheduled {
            let (found, passed) = read_lane(conn, lane, cursor, usize::MAX, super::due_of).unwrap();
            (found.len(), passed)
        } else {
            let (found, passed) = read_lane(conn, lane, cursor, 1, crate::row_of).unwrap();
            (found.len(), passed)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_empty_read_costs_the_same_store_steps_whatever_the_history() {
        // Given records of ten thousand and a hundred thousand finished events, a third each the
        // default lane's, lane `items`'s and the scheduled lane's, and nothing left to do
        let dir = std::env::temp_dir().join(rannoch_core::clock::new_id().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let settings = ["default", "scheduled", "items"].map(|name| LaneSettings {
            name: name.to_owned(),
            tys: if name == "items" { vec![2] } else { Vec::new() },
            ..LaneSettings::default()
        });
        let all = lanes(settings.into());
        let mut costs = Vec::new();
        for finished in [10_000_i64, 100_000] {
            let path = dir.join(format!("{finished}.db"));
            history(&path, finished);
            // Each lane, and the remainder of its events' numbers by three.
            for (lane, kind) in all.iter().zip([0, 2, 1]) {
                // When the lane reads from the nil id and finds nothing left to do
                let nil = Uuid::nil().to_string();
                let (first_steps, (left, passed)) = steps_of(&path, |c| read_of(c, lane, &nil));
                // Then the read gives the last of the lane's events it passed
                let last = (0..finished).rev().find(|n| n % 3 == kind).unwrap();
                assert_eq!(
                    (left, passed.clone()),
                    (0, Some(id(3 * last))),
                    "{}",
                    lane.name
                );

                // And the next read goes on from there, finds nothing, and passes nothing
                let cursor = passed.unwrap();
                let (again_steps, again) = steps_of(&path, |c| read_of(c, lane, &cursor));
                assert_eq!(again, (0, None), "{}", lane.name);
                println!(
                    "{finished} finished, lane {} of {} worker(s): empty read from the nil id {first_steps} steps, the next {again_steps}",
                    lane.name, lane.workers
                );
                costs.push((finished, lane.name.clone(), again_steps));
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();

        // And the second empty read takes the same store steps on both records
        for lane in &all {
            let of = |finished| {
                costs
                    .iter()
                    .find(|c| c.0 == finished && c.1 == lane.name)
                    .map(|c| c.2)
                    .unwrap()
            };
            assert_eq!(of(10_000), of(100_000), "{}", lane.name);
        }
    }

    /// A store of `finished` events of `ty` 2 on a file at `path`, each with its 1 and, in turn, a
    /// 2 or a -1; then a first attempt with its 1 and its -1, and its retry, due. The retry.
    fn failed_history(path: &Path, finished: i64) -> crate::Row {
        let file = path.to_string_lossy();
        let empty = rannoch_core::forgr::empty_store();
        empty.execute("VACUUM INTO ?1", [&file]).unwrap();
        let store = Connection::open(path).unwrap();
        let rows =
            "WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < ?1 - 1),
            k(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM k WHERE k < 2)
            INSERT INTO _events (id, source, ty, data, run_at, status)
            SELECT printf('00000000-0000-7000-8000-%012x', 3 * n + k),
              CASE k WHEN 0 THEN NULL ELSE printf('00000000-0000-7000-8000-%012x', 3 * n) END,
              2, CASE k WHEN 0 THEN '{}' WHEN 1 THEN '\"taken\"' ELSE 'null' END, NULL,
              CASE k WHEN 2 THEN CASE n % 2 WHEN 0 THEN 2 ELSE -1 END ELSE k END
            FROM c CROSS JOIN k";
        store.execute(rows, [finished]).unwrap();
        let first = 3 * finished;
        let chain = "INSERT INTO _events (id, source, ty, data, run_at, status) VALUES
            (?1, NULL, 2, '{}', NULL, 0), (?2, ?1, 2, '\"taken\"', NULL, 1),
            (?3, ?1, 2, '\"it failed\"', NULL, -1),
            (?4, ?1, 2, '\"it failed\"', '2026-01-01T00:00:00Z', 0)";
        let ids = params![id(first), id(first + 1), id(first + 2), id(first + 3)];
        store.execute(chain, ids).unwrap();
        crate::read(&store, queries::EVENT, [id(first + 3)])
            .unwrap()
            .pop()
            .unwrap()
    }

    /// Rannoch with no store and no append, its settings file an empty one in `dir`.
    fn rannoch_in(dir: &Path) -> rannoch_core::Rannoch<u16, String> {
        let settings = dir.join("settings.toml");
        std::fs::write(&settings, "").unwrap();
        rannoch_core::Rannoch::open(rannoch_core::Config {
            settings: Some(settings),
            ..rannoch_core::Config::default()
        })
        .unwrap()
    }

    /// Flows that run every `ty`, doing nothing.
    struct Every;

    impl crate::Flows<u16, String> for Every {
        fn flow(&self, _: u16) -> Option<Arc<crate::Flow<u16, String>>> {
            let run: crate::Processor<u16, String> = Box::new(|_, _, _, _, _| Ok(()));
            Some(Arc::new(crate::Flow { run }))
        }
    }

    /// FR-RANNOCH-153's "After a lane's first read, what its read costs, counted in the store's
    /// steps, does not grow with the events the record holds", for preparing an event: a retry,
    /// so every statement preparing runs is counted (its first attempt read twice, whether that
    /// has a result, whether the retry has a retry of its own, the chain's -1s, and whether the
    /// retry has a 1).
    #[tokio::test(start_paused = true)]
    async fn preparing_an_event_takes_the_same_store_steps_whatever_the_history() {
        let dir = std::env::temp_dir().join(rannoch_core::clock::new_id().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let rannoch = rannoch_in(&dir);
        let flows: Arc<dyn crate::Flows<u16, String>> = Arc::new(Every);
        let mut costs = Vec::new();
        for finished in [1_000_i64, 10_000] {
            let path = dir.join(format!("{finished}.db"));
            let retry = failed_history(&path, finished);
            let (conn, seen) = traced(&path);
            let ctx = super::Context {
                conn: Arc::new(Mutex::new(conn)),
                sender: rannoch.sender(),
                flows: Arc::clone(&flows),
                settings: crate::Settings::new(Duration::from_millis(100)),
                stopping: Arc::default(),
            };

            let prepared = super::prepare(&ctx, retry);

            assert!(matches!(prepared, super::Prepared::Ready(_)));
            let mut each: Vec<(String, i32)> = seen.lock().unwrap().clone().into_iter().collect();
            each.sort();
            println!("{finished} finished: {} steps, {each:?}", total(&seen));
            costs.push(total(&seen));
        }
        tokio::task::spawn_blocking(move || rannoch.shutdown())
            .await
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(costs[0], costs[1]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_of_0_is_taken_as_1_as_workers_of_0_are() {
        // Given a lane whose settings give it a batch of 0 and 0 workers, and one with a batch of 8
        let settings = [("none", 0), ("eight", 8)].map(|(name, batch)| LaneSettings {
            name: name.to_owned(),
            workers: 0,
            batch,
            ..LaneSettings::default()
        });

        // When the lanes' loops are made from them
        let made = lanes(settings.into());

        // Then the first picks up 1 event in a read and runs 1 at once, the second picks up 8
        let each: Vec<(usize, usize)> = made.iter().map(|l| (l.batch, l.workers)).collect();
        assert_eq!(each, [(1, 1), (8, 1)]);
    }

    /// A first wait too long for a `SignedDuration`, and one that fits it and passes
    /// `Timestamp::MAX` once it is added to now.
    const TOO_LONG: [Duration; 2] = [Duration::MAX, Duration::from_hours(24 * 366 * 10_000)];

    /// A context over `conn` whose first wait is `first_wait` and whose flows run every `ty`.
    fn context(
        conn: Connection,
        rannoch: &rannoch_core::Rannoch<u16, String>,
        first_wait: Duration,
    ) -> super::Context<u16, String> {
        super::Context {
            conn: Arc::new(Mutex::new(conn)),
            sender: rannoch.sender(),
            flows: Arc::new(Every),
            settings: crate::Settings::new(first_wait),
            stopping: Arc::default(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_put_back_for_a_first_wait_too_long_to_add_is_due_at_the_end_of_time() {
        let dir = std::env::temp_dir().join(rannoch_core::clock::new_id().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let rannoch = rannoch_in(&dir);
        for first_wait in TOO_LONG {
            // Given a retry that is due, whose failed attempt has no 2 and no -1 on disk
            let store = rannoch_core::forgr::empty_store();
            let chain = "INSERT INTO _events (id, source, ty, data, run_at, status) VALUES
                (?1, NULL, 2, '{}', NULL, 0),
                (?2, ?1, 2, '\"it failed\"', '2026-01-01T00:00:00.000Z', 0)";
            store.execute(chain, [id(0), id(1)]).unwrap();
            let mut lane = super::Loop {
                lane: Lane {
                    scheduled: true,
                    ..lane_of(Vec::new())
                },
                ctx: context(store, &rannoch, first_wait),
                cursor: Uuid::nil().to_string(),
                due: std::collections::BTreeSet::new(),
                running: tokio::task::JoinSet::new(),
                held: std::collections::VecDeque::new(),
            };

            // When the scheduled lane takes it
            let stopped = lane.fill(rannoch_core::clock::now());

            // Then it is put back, due at the end of time
            assert!(stopped.is_none());
            let retry = id(1).parse().unwrap();
            assert_eq!(
                Vec::from_iter(lane.due),
                [(Some(jiff::Timestamp::MAX), retry)]
            );
        }
        tokio::task::spawn_blocking(move || rannoch.shutdown())
            .await
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_failed_read_a_lane_whose_first_wait_is_too_long_to_add_reads_no_more() {
        let dir = std::env::temp_dir().join(rannoch_core::clock::new_id().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let rannoch = rannoch_in(&dir);
        let short = Duration::from_millis(100);
        for first_wait in [short, TOO_LONG[0], TOO_LONG[1]] {
            // Given a lane whose first read the store failed: it has no `_events`
            let ctx = context(Connection::open_in_memory().unwrap(), &rannoch, first_wait);
            let conn = Arc::clone(&ctx.conn);
            let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
            let lane = tokio::spawn(super::dispatch(lane_of(vec![2]), ctx, wake));
            tokio::time::sleep(Duration::from_millis(10)).await;

            // When the store can be read again and holds an event of the lane's
            let path = dir.join(format!("{}.db", rannoch_core::clock::new_id()));
            failed_history(&path, 1);
            let (store, seen) = traced(&path);
            *conn.lock().unwrap() = store;
            tokio::time::sleep(Duration::from_hours(1)).await;
            signal.send(()).unwrap();
            tokio::time::sleep(Duration::from_hours(1)).await;

            // Then the lane reads it after its first wait, and never when that is too long to add
            assert_eq!(total(&seen) > 0, first_wait == short, "{first_wait:?}");
            drop(signal);
            lane.await.unwrap();
        }
        tokio::task::spawn_blocking(move || rannoch.shutdown())
            .await
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
