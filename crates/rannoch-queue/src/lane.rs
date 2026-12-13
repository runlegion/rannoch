//! A lane's dispatcher: its cursor reads the lane's own events from `_events` after the last id it
//! read, one `ty` at a time (the scheduled lane also by `run_at`), holding at most the lane's
//! memory limit of read events, and it runs them with the lane's workers.

use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rannoch_core::{LaneSettings, Sender, Status};
use rusqlite::{Connection, OptionalExtension, Rows, params};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::report::Board;
use crate::{Flow, Flows, Row, Settings, attempt, lock, not_the_apps, queries, root, row_of, send};

/// Which of `_events`' rows a lane reads, by the rule the broker puts each event in its lane:
/// an event with a `run_at` is the scheduled lane's; any other is the lane its `ty` is listed
/// in, or the default lane's when no lane lists it. A lane reads each of its `ty`s as one range
/// of `_events_ty`, merged by id: its listed `ty`s, and for the default lane also each `ty` of
/// the store that no lane lists. The scheduled lane also reads its events with a `run_at` as a
/// range of `_events_scheduled`, merged with its `ty`s by id.
#[derive(Debug)]
pub(crate) struct Lane {
    pub(crate) name: String,
    /// The scheduled lane: it runs each event once its `run_at` comes, when no other lane has
    /// read an event it has not started.
    scheduled: bool,
    /// The `ty`s the lane's settings list.
    tys: Vec<u16>,
    /// The default lane: it also reads the `ty`s the store holds that no lane lists.
    default: bool,
    /// Every lane's `tys`.
    listed: Vec<u16>,
    /// The most the lane holds of the events it has read and not finished, in bytes.
    limit: usize,
    /// How many of its events the lane runs at once.
    workers: usize,
}

/// The dispatchers' lanes, from the lanes the settings give: the default lane, the scheduled
/// lane, then the others.
pub(crate) fn lanes(settings: Vec<LaneSettings>) -> Vec<Lane> {
    let listed: Vec<u16> = settings
        .iter()
        .flat_map(|l| l.tys.iter().copied())
        .collect();
    settings
        .into_iter()
        .map(|lane| {
            let scheduled = lane.name == "scheduled";
            Lane {
                scheduled,
                default: lane.name == "default",
                listed: listed.clone(),
                tys: lane.tys,
                limit: lane.memory_limit_bytes,
                workers: lane.workers.max(1),
                name: lane.name,
            }
        })
        .collect()
}

/// The most held events a lane other than the scheduled lane runs in one task.
const GROUP: usize = 256;

/// What a run, or a group of runs, came to: the id and size of each event done with, and the
/// events it did not start, to be held again, each with its size.
#[derive(Default)]
struct Finished {
    done: Vec<(Uuid, usize)>,
    again: Vec<(Row, usize)>,
}

/// What every lane's dispatcher shares.
pub(crate) struct Context<T, D> {
    pub(crate) conn: Arc<Mutex<Connection>>,
    pub(crate) sender: Sender<T, D>,
    pub(crate) flows: Arc<dyn Flows<T, D>>,
    pub(crate) settings: Settings,
    /// The events the lanes other than the scheduled lane have read and not yet started.
    pub(crate) waiting: Arc<watch::Sender<usize>>,
    /// Every lane's state, which the report is answered from.
    pub(crate) board: Arc<Board>,
}

impl<T, D> Clone for Context<T, D> {
    fn clone(&self) -> Self {
        Self {
            conn: Arc::clone(&self.conn),
            sender: self.sender.clone(),
            flows: Arc::clone(&self.flows),
            settings: self.settings,
            waiting: Arc::clone(&self.waiting),
            board: Arc::clone(&self.board),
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

/// What preparing a read event came to.
enum Prepared<T, D> {
    /// Its 1 is sent and it has a flow: it runs.
    Ready(Ready<T, D>),
    /// It is done with: binned, passed over, or its 1 refused.
    Done,
    /// The store could not read its chain: it is prepared again after `first_wait`.
    Again(Row),
}

/// Prepares `row` to run: the -1 when its `ty` is not the app's, its chain back to its root, its
/// 1, and the -1 when its `ty` has no flow. A report event, whose `ty` is the settings' `report`,
/// gets its 1 and then its 2, whose data is the report, answered from the lanes' state alone.
fn prepare<T, D>(ctx: &Context<T, D>, row: Row) -> Prepared<T, D>
where
    T: TryFrom<u16> + Copy + PartialEq,
    D: From<String>,
{
    let Ok(ty) = T::try_from(row.ty) else {
        not_the_apps(&lock(&ctx.conn), row.id, row.ty);
        return Prepared::Done;
    };
    if ctx.settings.report == Some(row.ty) {
        ctx.board.done(row.id, false);
        if send(&ctx.sender, row.id, ty, "taken", Status::InProgress) {
            send(
                &ctx.sender,
                row.id,
                ty,
                &ctx.board.answer(),
                Status::Processed,
            );
        }
        return Prepared::Done;
    }
    let chain = root(&lock(&ctx.conn), row.clone());
    let (root, before) = match chain {
        Ok(Some(found)) => found,
        Ok(None) => return Prepared::Done,
        Err(err) => {
            log::error!("the queue could not read the chain of {}: {err}", row.id);
            return Prepared::Again(row);
        }
    };
    // An event whose 1 was not accepted stays at 0 and is not run.
    if !send(&ctx.sender, row.id, ty, "taken", Status::InProgress) {
        return Prepared::Done;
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

/// One range of a lane's read: its rows, and the row it is at, which is not yet taken, with its
/// id and size.
struct Range<'s> {
    rows: Rows<'s>,
    at: Option<(String, usize, Option<Row>)>,
}

impl Range<'_> {
    /// Moves to the range's next row.
    fn advance(&mut self) -> rusqlite::Result<()> {
        self.at = match self.rows.next()? {
            Some(r) => {
                let data = usize::try_from(r.get::<_, i64>(6)?).unwrap_or(usize::MAX);
                let size = size_of::<Row>().saturating_add(data);
                Some((r.get(0)?, size, row_of(r)?))
            }
            None => None,
        };
        Ok(())
    }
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
        // TOY (toys/proofs): a chain with no attempts left is handed to the app's flows.
        if attempt(&flow, &row, root, before, ty, &ctx.sender, ctx.settings) {
            ctx.flows.spent(&row, &ctx.sender);
        }
    }));
    if ran.is_err() {
        log::error!("the run of {} panicked outside its flow", row.id);
    }
}

/// Runs `group`, a lane's held events in id order: each is prepared, given its 1 as its run
/// starts, and run, as the scheduled lane's one event is. An event whose chain the store could
/// not read, and every event after it, are given back to be held again.
fn run_group<T, D>(ctx: &Context<T, D>, name: &str, group: Vec<(Row, usize)>) -> Finished
where
    T: TryFrom<u16> + Copy + PartialEq,
    D: From<String>,
{
    let mut finished = Finished::default();
    let mut rest = group.into_iter();
    while let Some((row, size)) = rest.next() {
        let id = row.id;
        // An event that starts is no longer one a lane has read and not started; one given back
        // still is.
        let started = |ctx: &Context<T, D>| ctx.waiting.send_modify(|n| *n -= 1);
        match prepare(ctx, row) {
            Prepared::Ready(ready) => {
                started(ctx);
                log::debug!("lane {name} started {id}");
                ctx.board.start(id);
                run_ready(ctx, ready);
                ctx.board.done(id, true);
            }
            Prepared::Done => {
                started(ctx);
                ctx.board.done(id, false);
            }
            Prepared::Again(row) => {
                finished.again.push((row, size));
                finished.again.extend(rest);
                return finished;
            }
        }
        finished.done.push((id, size));
    }
    finished
}

/// Reads the lane's events after `cursor`, in id order, while their size fits in `budget`
/// bytes, or the one event after it when `alone` and it does not fit; moves `cursor` to the id of
/// the last event read. Each `ty` of the lane is one range on the store, and the scheduled lane's
/// `run_at` is one more; the ranges are merged by id. Each event comes with its size: the row and
/// its data. A row rannoch never writes, one that does not parse, is passed over with a log line.
/// Whether the store read all it was asked, `false` when a read failed after the events read
/// before it, and whether the read stopped at `budget` with more events after it.
fn read(
    conn: &Connection,
    lane: &Lane,
    cursor: &mut String,
    budget: usize,
    alone: bool,
) -> (Vec<(Row, usize)>, bool, bool) {
    let (mut out, mut stopped) = (Vec::new(), false);
    let mut next = || -> rusqlite::Result<()> {
        // One statement for each range: the `run_at` range, and each `ty`'s.
        let mut selects = Vec::new();
        if lane.scheduled {
            selects.push(conn.prepare_cached(queries::SCHEDULED)?);
        }
        for ty in tys_of(conn, lane)? {
            selects.push(conn.prepare_cached(&queries::lane(ty))?);
        }
        let after = cursor.clone();
        let mut ranges = Vec::new();
        for select in &mut selects {
            let mut range = Range {
                rows: select.query(params![after])?,
                at: None,
            };
            range.advance()?;
            ranges.push(range);
        }
        let mut left = budget;
        while let Some(range) =
            ranges
                .iter_mut()
                .filter(|range| range.at.is_some())
                .min_by(|a, b| {
                    a.at.as_ref()
                        .map(|r| &r.0)
                        .cmp(&b.at.as_ref().map(|r| &r.0))
                })
        {
            let Some((id, size, row)) = range.at.take() else {
                break;
            };
            if size > left && !(alone && out.is_empty()) {
                stopped = true;
                break;
            }
            left = left.saturating_sub(size);
            match row {
                Some(row) => out.push((row, size)),
                None => log::error!(
                    "lane {} passed over {id}: a row it could not read",
                    lane.name
                ),
            }
            cursor.clone_from(&id);
            range.advance()?;
        }
        Ok(())
    };
    let read_all = match next() {
        Ok(()) => true,
        Err(err) => {
            log::error!("lane {} could not read its events: {err}", lane.name);
            false
        }
    };
    (out, read_all, stopped)
}

/// A lane's dispatcher's state.
struct Dispatcher<T, D> {
    lane: Lane,
    ctx: Context<T, D>,
    /// The lane's place on the context's board.
    place: usize,
    /// The id of the last event the lane read.
    cursor: String,
    /// The events read and not yet started, in id order, each with its size.
    held: std::collections::VecDeque<(Row, usize)>,
    /// The size of the events held and running.
    bytes: usize,
    /// The runs going, each giving back what it finished: the scheduled lane's one event, any
    /// other lane's group.
    running: JoinSet<Finished>,
    /// How many of `held` the lane has counted in the context's `waiting`.
    counted: usize,
    /// Whether the last read stopped at the lane's limit, so a finished run reads more.
    more: bool,
}

/// Lane `lane`'s dispatcher. It reads when it starts and each time `wake` signals; while its last
/// read stopped at the lane's limit it reads more as runs finish, the scheduled lane after each
/// run, any other lane once what it holds is at most half the limit. The scheduled lane runs each
/// event once its `run_at` comes and no other lane holds an event it has not started, one at a
/// time; every other lane runs its events in id order, in groups of up to `GROUP` to a worker. Each
/// event's 1 is sent as its run is started.
/// Once `wake` closes it reads nothing more: the scheduled lane starts nothing more, every other
/// lane starts what it holds, and it returns once its runs have finished.
pub(crate) async fn dispatch<T, D>(
    lane: Lane,
    place: usize,
    ctx: Context<T, D>,
    mut wake: UnboundedReceiver<()>,
) where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    let mut busy = ctx.waiting.subscribe();
    let mut lane = Dispatcher {
        lane,
        ctx,
        place,
        cursor: Uuid::nil().to_string(),
        held: std::collections::VecDeque::new(),
        bytes: 0,
        running: JoinSet::new(),
        counted: 0,
        more: false,
    };
    // A dispatcher reads when it starts, on each signal, and, while its last read stopped at the
    // limit, as its runs finish.
    let (mut open, mut wanted) = (true, true);
    // Whether a group gave back an event it could not prepare: the pass after it starts nothing,
    // and waits `first_wait` or any other signal for the next.
    let mut gave_back = false;
    loop {
        let mut again = std::mem::take(&mut gave_back);
        let hold = again;
        if open && (wanted || (lane.more && lane.has_room())) {
            again |= lane.fill();
        }
        wanted = false;
        let now = rannoch_core::clock::now();
        // Once `wake` closes, the scheduled lane starts nothing more.
        let (blocked, failed) = if (open || !lane.lane.scheduled) && !hold {
            lane.start(now, &mut busy)
        } else {
            (false, false)
        };
        again |= failed;
        lane.count();
        if !open && lane.running.is_empty() && (lane.lane.scheduled || lane.held.is_empty()) {
            break;
        }
        let wait = lane.wait(now, again);
        tokio::select! {
            woken = wake.recv(), if open => {
                if woken.is_none() {
                    open = false;
                }
                while wake.try_recv().is_ok() {}
                wanted = true;
            }
            Some(finished) = lane.running.join_next() => {
                gave_back = lane.finish(finished);
            }
            () = tokio::time::sleep(wait.unwrap_or(Duration::ZERO)), if wait.is_some() => {
                wanted |= again;
            }
            _ = busy.changed(), if blocked => {}
        }
    }
    lane.held.clear();
    lane.count();
}

impl<T, D> Dispatcher<T, D>
where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    /// Reads the lane's events after its cursor while what it holds is under its limit; whether
    /// a read failed, to be tried again after `first_wait`.
    fn fill(&mut self) -> bool {
        let budget = self.lane.limit.saturating_sub(self.bytes);
        let alone = self.bytes == 0;
        let (read, read_all, stopped) = read(
            &lock(&self.ctx.conn),
            &self.lane,
            &mut self.cursor,
            budget,
            alone,
        );
        if !read.is_empty() {
            self.bytes += read.iter().map(|(_, size)| size).sum::<usize>();
            log::debug!(
                "lane {} read {} events up to {}, holding {} bytes",
                self.lane.name,
                read.len(),
                self.cursor,
                self.bytes
            );
        }
        let rows = read.iter().map(|(row, _)| row);
        self.ctx.board.read(self.place, &self.cursor, rows);
        for (row, size) in read {
            log::debug!("lane {} read {}", self.lane.name, row.id);
            // A report is answered as it is read, so it never waits behind a run.
            if !self.lane.scheduled && self.ctx.settings.report == Some(row.ty) {
                prepare(&self.ctx, row);
                self.bytes -= size;
                continue;
            }
            self.held.push_back((row, size));
        }
        self.more = stopped;
        !read_all
    }

    /// Starts what the lane's workers have room for, sending each event's 1 as it starts: the
    /// scheduled lane's due events one at a time, while no other lane holds an event it has not
    /// started, and any other lane's events in id order, a group to a worker.
    /// Whether the scheduled lane waits on the other lanes, and whether an event's chain could
    /// not be read, to be tried again after `first_wait`.
    fn start(&mut self, now: DateTime<Utc>, busy: &mut watch::Receiver<usize>) -> (bool, bool) {
        if !self.lane.scheduled {
            return self.start_groups();
        }
        // The scheduled lane starts one due event at a time.
        while self.running.len() < self.lane.workers {
            let due = self
                .held
                .iter()
                .position(|(row, _)| row.run_at.is_none_or(|at| at <= now));
            // The scheduled lane runs at the lowest priority.
            if due.is_some() && *busy.borrow_and_update() > 0 {
                return (true, false);
            }
            let Some(at) = due else { break };
            let Some((row, size)) = self.held.remove(at) else {
                break;
            };
            let ready = match (row.id, prepare(&self.ctx, row)) {
                (_, Prepared::Ready(ready)) => ready,
                (id, Prepared::Done) => {
                    self.ctx.board.done(id, false);
                    self.bytes -= size;
                    continue;
                }
                (_, Prepared::Again(row)) => {
                    self.held.insert(at, (row, size));
                    return (false, true);
                }
            };
            log::debug!("lane {} started {}", self.lane.name, ready.row.id);
            let id = ready.row.id;
            self.ctx.board.start(id);
            let ctx = self.ctx.clone();
            self.running.spawn_blocking(move || {
                run_ready(&ctx, ready);
                ctx.board.done(id, true);
                Finished {
                    done: vec![(id, size)],
                    again: Vec::new(),
                }
            });
        }
        (false, false)
    }

    /// Starts groups for the lane's free workers, which share what the lane holds: each group
    /// takes up to `GROUP` held events, and, while more than one worker is free, no more than its
    /// share. A group's task prepares and runs its events in id order.
    fn start_groups(&mut self) -> (bool, bool) {
        self.count();
        while self.running.len() < self.lane.workers && !self.held.is_empty() {
            let free = self.lane.workers - self.running.len();
            let take = GROUP.min(self.held.len().div_ceil(free));
            let group: Vec<(Row, usize)> = self.held.drain(..take).collect();
            // The group's events stay counted in `waiting` until each starts, so they are no
            // longer counted as held.
            self.counted -= group.len();
            let (ctx, name) = (self.ctx.clone(), self.lane.name.clone());
            self.running
                .spawn_blocking(move || run_group(&ctx, &name, group));
        }
        (false, false)
    }

    /// Takes what a run or a group finished: its events' sizes are no longer held, and the
    /// events it did not start are held again, each at its id place. Whether there were any, to be tried
    /// again after `first_wait`.
    fn finish(&mut self, finished: Result<Finished, tokio::task::JoinError>) -> bool {
        let finished = match finished {
            Ok(finished) => finished,
            // A panic outside a run, in the app's `Flows::flow`, is the dispatcher's.
            Err(err) if err.is_panic() => panic::resume_unwind(err.into_panic()),
            Err(_) => Finished::default(),
        };
        self.bytes -= finished.done.iter().map(|(_, size)| size).sum::<usize>();
        let again = !finished.again.is_empty();
        self.counted += finished.again.len();
        // Back at their id places: what is held stays in id order, whatever came back first.
        for event in finished.again {
            let at = self.held.partition_point(|(row, _)| row.id < event.0.id);
            self.held.insert(at, event);
        }
        again
    }

    /// Whether the lane may read more because a run finished: the scheduled lane always may; any
    /// other lane when what it holds is at most half its limit, or it holds no event to start.
    fn has_room(&self) -> bool {
        self.lane.scheduled || self.bytes * 2 <= self.lane.limit || self.held.is_empty()
    }

    /// Counts what a lane other than the scheduled lane holds in the context's `waiting`.
    fn count(&mut self) {
        if self.lane.scheduled || self.held.len() == self.counted {
            return;
        }
        let (was, now) = (self.counted, self.held.len());
        self.ctx.waiting.send_modify(|n| *n = *n + now - was);
        self.counted = now;
    }

    /// How long until the earliest `run_at` still to come that the scheduled lane holds, or until
    /// a read is tried again after `first_wait` when `again`; `None` when neither.
    fn wait(&self, now: DateTime<Utc>, again: bool) -> Option<Duration> {
        let mut wait = None;
        if self.lane.scheduled {
            wait = self
                .held
                .iter()
                .filter_map(|(row, _)| row.run_at.filter(|at| *at > now))
                .min()
                .map(|at| (at - now).to_std().unwrap_or(Duration::ZERO));
        }
        if again {
            let first = self.ctx.settings.first_wait;
            wait = Some(wait.map_or(first, |w: Duration| w.min(first)));
        }
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::{Lane, read};
    use crate::queries;
    use rusqlite::{Connection, StatementStatus, params};
    use uuid::Uuid;

    /// A lane of `tys` that is neither the default nor the scheduled lane.
    fn lane_of(tys: Vec<u16>) -> Lane {
        Lane {
            name: "items".to_owned(),
            scheduled: false,
            default: false,
            listed: tys.clone(),
            tys,
            limit: usize::MAX,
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
                queries::SCHEDULED.to_owned(),
                "_events_scheduled",
                "id>?",
                plan_of(&store, queries::SCHEDULED, params![nil]),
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

        let mut cursor = Uuid::nil().to_string();
        let (read, read_all, _) = read(&store, &lane, &mut cursor, usize::MAX, false);

        // The lane reads the scheduled event and its `ty` 1 events, in id order
        let ids: Vec<String> = read.iter().map(|(row, _)| row.id.to_string()).collect();
        assert!(read_all);
        assert_eq!(ids, [id(0x10), id(0x20), id(0x21)]);
        assert_eq!(cursor, id(0x21));
    }
}
