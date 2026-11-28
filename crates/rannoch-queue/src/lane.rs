//! A lane's dispatcher: its cursor reads the lane's events from `_events` after the last id it
//! read, holding at most the lane's memory limit of read events, and it runs them with the
//! lane's workers.

use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rannoch_core::{LaneSettings, Sender, Status};
use rusqlite::{Connection, params};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::report::Board;
use crate::{Flow, Flows, Row, Settings, attempt, lock, not_the_apps, queries, root, row_of, send};

/// Which of `_events`' rows a lane reads, by the rule the broker puts each event in its lane:
/// an event with a `run_at` is the scheduled lane's; any other is the lane its `ty` is listed
/// in, or the default lane's when no lane lists it.
#[derive(Debug)]
pub(crate) struct Lane {
    pub(crate) name: String,
    /// The scheduled lane: it reads every event with a `run_at`, and runs each once its `run_at`
    /// comes, when no other lane has read an event it has not started.
    scheduled: bool,
    /// The default lane: it reads every event with no `run_at` whose `ty` no lane lists.
    default: bool,
    /// The lane's own `tys`, as a JSON array.
    tys: String,
    /// Every lane's `tys`, as a JSON array.
    listed: String,
    /// The most the lane holds of the events it has read and not finished, in bytes.
    limit: usize,
    /// How many of its events the lane runs at once.
    workers: usize,
}

/// The dispatchers' lanes, from the lanes the settings give: the default lane, the scheduled
/// lane, then the others.
pub(crate) fn lanes(settings: Vec<LaneSettings>) -> Vec<Lane> {
    let json = |tys: &mut dyn Iterator<Item = u16>| {
        let tys: Vec<String> = tys.map(|ty| ty.to_string()).collect();
        format!("[{}]", tys.join(","))
    };
    let listed = json(&mut settings.iter().flat_map(|l| l.tys.iter().copied()));
    settings
        .into_iter()
        .map(|lane| Lane {
            scheduled: lane.name == "scheduled",
            default: lane.name == "default",
            tys: json(&mut lane.tys.into_iter()),
            listed: listed.clone(),
            limit: lane.memory_limit_bytes,
            workers: lane.workers.max(1),
            name: lane.name,
        })
        .collect()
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

/// An event the lane has read: as read, or ready to run once its 1 is sent.
enum Item<T, D> {
    Read(Row),
    Ready(Ready<T, D>),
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

/// Reads the lane's events after `cursor`, in id order, while their size fits in `budget`
/// bytes, or the one event after it when `alone` and it does not fit; moves `cursor` to the id of
/// the last event read. Each event comes with its size: the row and its data. A row rannoch never
/// writes, one that does not parse, is passed over with a log line. Whether the store read all
/// it was asked, `false` when a read failed after the events read before it, and whether the
/// read stopped at `budget` with more events after it.
fn read(
    conn: &Connection,
    lane: &Lane,
    cursor: &mut String,
    budget: usize,
    alone: bool,
) -> (Vec<(Row, usize)>, bool, bool) {
    let (mut out, mut stopped) = (Vec::new(), false);
    let mut next = || -> rusqlite::Result<()> {
        let mut select = conn.prepare_cached(queries::LANE)?;
        let keys = params![*cursor, lane.scheduled, lane.tys, lane.default, lane.listed];
        let mut rows = select.query(keys)?;
        let mut left = budget;
        while let Some(r) = rows.next()? {
            let data = usize::try_from(r.get::<_, i64>(6)?).unwrap_or(usize::MAX);
            let size = size_of::<Row>().saturating_add(data);
            if size > left && !(alone && out.is_empty()) {
                stopped = true;
                break;
            }
            left = left.saturating_sub(size);
            let id: String = r.get(0)?;
            match row_of(r)? {
                Some(row) => out.push((row, size)),
                None => log::error!(
                    "lane {} passed over {id}: a row it could not read",
                    lane.name
                ),
            }
            *cursor = id;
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
    held: Vec<(Item<T, D>, usize)>,
    /// The size of the events held and running.
    bytes: usize,
    /// The runs going, each giving back its event's id and size.
    running: JoinSet<(Uuid, usize)>,
    /// How many of `held` the lane has counted in the context's `waiting`.
    counted: usize,
    /// Whether the last read stopped at the lane's limit, so a finished run reads more.
    more: bool,
}

/// Lane `lane`'s dispatcher. It reads when it starts and each time `wake` signals; it reads more
/// while what it holds is under the lane's limit, and as each run finishes. The scheduled lane
/// runs each event once its `run_at` comes and no other lane holds an event it has not started;
/// every other lane runs its events in id order. Once `wake` closes it reads nothing more: the
/// scheduled lane starts nothing more, every other lane runs what it holds, whose 1s are sent,
/// and it returns once its runs have finished.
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
        held: Vec::new(),
        bytes: 0,
        running: JoinSet::new(),
        counted: 0,
        more: false,
    };
    // A dispatcher reads when it starts, on each signal, and, while its last read stopped at the
    // limit, as its runs finish.
    let (mut open, mut wanted) = (true, true);
    loop {
        let mut again = false;
        if open && (wanted || lane.more) {
            again |= lane.fill();
        }
        wanted = false;
        if !lane.lane.scheduled {
            again |= ready_all(&lane.ctx, &mut lane.held, &mut lane.bytes);
        }
        let now = rannoch_core::clock::now();
        // Once `wake` closes, the scheduled lane starts nothing more.
        let (blocked, failed) = if open || !lane.lane.scheduled {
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
                let (id, size) = finished.unwrap_or_default();
                lane.ctx.board.done(id, true);
                lane.bytes -= size;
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
            self.held.push((Item::Read(row), size));
        }
        self.more = stopped;
        !read_all
    }

    /// Starts what the lane's workers have room for: the scheduled lane's due events, while no
    /// other lane holds an event it has not started, and any other lane's events in id order.
    /// Whether the scheduled lane waits on the other lanes, and whether an event's chain could
    /// not be read, to be tried again after `first_wait`.
    fn start(&mut self, now: DateTime<Utc>, busy: &mut watch::Receiver<usize>) -> (bool, bool) {
        while self.running.len() < self.lane.workers {
            let next = if self.lane.scheduled {
                let due = self.held.iter().position(|(item, _)| match item {
                    Item::Read(row) => row.run_at.is_none_or(|at| at <= now),
                    Item::Ready(_) => true,
                });
                // The scheduled lane runs at the lowest priority.
                if due.is_some() && *busy.borrow_and_update() > 0 {
                    return (true, false);
                }
                due
            } else {
                let ready = |(item, _): &(Item<T, D>, usize)| matches!(item, Item::Ready(_));
                self.held.iter().position(ready)
            };
            let Some(at) = next else { break };
            let (item, size) = self.held.remove(at);
            let ready = match item {
                Item::Ready(ready) => ready,
                Item::Read(row) => match (row.id, prepare(&self.ctx, row)) {
                    (_, Prepared::Ready(ready)) => ready,
                    (id, Prepared::Done) => {
                        self.ctx.board.done(id, false);
                        self.bytes -= size;
                        continue;
                    }
                    (_, Prepared::Again(row)) => {
                        self.held.insert(at, (Item::Read(row), size));
                        return (false, true);
                    }
                },
            };
            log::debug!("lane {} started {}", self.lane.name, ready.row.id);
            self.ctx.board.start(ready.row.id);
            let (sender, settings) = (self.ctx.sender.clone(), self.ctx.settings);
            self.running.spawn_blocking(move || {
                let Ready {
                    flow,
                    row,
                    root,
                    before,
                    ty,
                } = ready;
                let ran = panic::catch_unwind(AssertUnwindSafe(|| {
                    let root = root.as_ref().unwrap_or(&row);
                    attempt(&flow, &row, root, before, ty, &sender, settings);
                }));
                if ran.is_err() {
                    log::error!("the run of {} panicked outside its flow", row.id);
                }
                (row.id, size)
            });
        }
        (false, false)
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
                .filter_map(|(item, _)| match item {
                    Item::Read(row) => row.run_at.filter(|at| *at > now),
                    Item::Ready(_) => None,
                })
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

/// Prepares each event `held` holds as read, in id order, until one the store could not read
/// the chain of; drops each that is done with. Whether one is to be prepared again.
fn ready_all<T, D>(
    ctx: &Context<T, D>,
    held: &mut Vec<(Item<T, D>, usize)>,
    bytes: &mut usize,
) -> bool
where
    T: TryFrom<u16> + Copy + PartialEq,
    D: From<String>,
{
    let mut kept = Vec::with_capacity(held.len());
    let mut items = std::mem::take(held).into_iter();
    let mut again = false;
    for (item, size) in items.by_ref() {
        let Item::Read(row) = item else {
            kept.push((item, size));
            continue;
        };
        let id = row.id;
        match prepare(ctx, row) {
            Prepared::Ready(ready) => kept.push((Item::Ready(ready), size)),
            Prepared::Done => {
                ctx.board.done(id, false);
                *bytes -= size;
            }
            Prepared::Again(row) => {
                kept.push((Item::Read(row), size));
                again = true;
                break;
            }
        }
    }
    kept.extend(items);
    *held = kept;
    again
}

#[cfg(test)]
mod tests {
    use crate::queries;

    #[tokio::test(start_paused = true)]
    async fn a_lanes_read_is_a_range_read_from_its_cursor_in_id_order() {
        let store = rannoch_core::forgr::empty_store();
        let mut select = store
            .prepare(&format!("EXPLAIN QUERY PLAN {}", queries::LANE))
            .unwrap();
        let keys = rusqlite::params![uuid::Uuid::nil().to_string(), false, "[1]", true, "[1]"];
        let plan: Vec<String> = select
            .query_map(keys, |r| r.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        println!("{}", plan.join("\n"));

        // The lane's own rows are read by a range on the (status, id) index from the cursor, in
        // id order: no scan of the table and no sort of what it reads.
        assert_eq!(
            plan.first().map(String::as_str),
            Some("SEARCH e USING INDEX _events_status_id (status=? AND id>?)"),
            "{plan:#?}"
        );
        assert!(
            !plan.iter().any(|step| step.contains("TEMP B-TREE")),
            "{plan:#?}"
        );
        assert!(
            !plan.iter().any(|step| step.starts_with("SCAN e")),
            "{plan:#?}"
        );
    }
}
