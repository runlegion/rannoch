//! A lane's dispatcher: its cursor resumes from the lane's checkpoint and reads the lane's events
//! from `_events` after the last id it read, holding at most the lane's memory limit of read
//! events, and it runs them with the lane's workers.

use std::collections::{BTreeSet, VecDeque};
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rannoch_core::{LaneSettings, Sender, Status, clock};
use rusqlite::{Connection, OptionalExtension, params};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use uuid::Uuid;

use crate::{Flow, Flows, Row, Settings, attempt, lock, not_the_apps, queries, root, row_of, send};

/// How long after a lane's checkpoint moves the dispatcher writes it.
const CHECKPOINT_EVERY: Duration = Duration::from_secs(1);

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
}

impl<T, D> Clone for Context<T, D> {
    fn clone(&self) -> Self {
        Self {
            conn: Arc::clone(&self.conn),
            sender: self.sender.clone(),
            flows: Arc::clone(&self.flows),
            settings: self.settings,
            waiting: Arc::clone(&self.waiting),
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

/// The id of an event the lane holds.
fn id_of<T, D>(item: &Item<T, D>) -> Uuid {
    match item {
        Item::Read(row) => row.id,
        Item::Ready(ready) => ready.row.id,
    }
}

/// The cursor of the lane `name`'s last checkpoint, or `None` when it has none. A cursor that is
/// not a UUID, which rannoch never writes, is logged and taken as none.
fn resume(conn: &Connection, name: &str) -> rusqlite::Result<Option<Uuid>> {
    let mut select = conn.prepare_cached(queries::CHECKPOINT)?;
    let cursor: Option<Option<String>> = select.query_row([name], |r| r.get(0)).optional()?;
    let Some(cursor) = cursor.flatten() else {
        return Ok(None);
    };
    let parsed = cursor.parse().ok();
    if parsed.is_none() {
        log::error!("lane {name} passed over its checkpoint {cursor}: not a UUID");
    }
    Ok(parsed)
}

/// A lane's dispatcher's state.
struct Dispatcher<T, D> {
    lane: Lane,
    ctx: Context<T, D>,
    /// The id of the last event the lane read.
    cursor: String,
    /// The events read and not yet started, in id order, each with its size.
    held: Vec<(Item<T, D>, usize)>,
    /// The size of the events held and running.
    bytes: usize,
    /// The runs going, each giving back its event's size and id.
    running: JoinSet<(usize, Uuid)>,
    /// The ids of the runs going.
    going: BTreeSet<Uuid>,
    /// The id and `ty` of each event read and not yet behind the checkpoint, in id order.
    read: VecDeque<(Uuid, u16)>,
    /// The lane's checkpoint not yet written: the id and `ty` of the last event read up to which
    /// every event read has finished.
    checkpoint: Option<(Uuid, u16)>,
    /// When the checkpoint not yet written is due to be written.
    due: Option<Instant>,
    /// How many of `held` the lane has counted in the context's `waiting`.
    counted: usize,
    /// Whether the last read stopped at the lane's limit, so a finished run reads more.
    more: bool,
}

/// Lane `lane`'s dispatcher. Its cursor resumes from the lane's last checkpoint, or from before the
/// first event when it has none. It reads when it starts and each time `wake` signals; it reads
/// more while what it holds is under the lane's limit, and as each run finishes. It writes its
/// checkpoint a second after it moves, and once more when it returns. The scheduled lane
/// runs each event once its `run_at` comes and no other lane holds an event it has not started;
/// every other lane runs its events in id order. Once `wake` closes it reads nothing more: the
/// scheduled lane starts nothing more, every other lane runs what it holds, whose 1s are sent,
/// and it returns once its runs have finished.
pub(crate) async fn dispatch<T, D>(lane: Lane, ctx: Context<T, D>, mut wake: UnboundedReceiver<()>)
where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    let mut busy = ctx.waiting.subscribe();
    let cursor = loop {
        match resume(&lock(&ctx.conn), &lane.name) {
            Ok(cursor) => break cursor.unwrap_or(Uuid::nil()),
            Err(err) => log::error!("lane {} could not read its checkpoint: {err}", lane.name),
        }
        tokio::select! {
            () = tokio::time::sleep(ctx.settings.first_wait) => {}
            woken = wake.recv() => if woken.is_none() {
                return;
            },
        }
    };
    log::debug!("lane {} resumes from {cursor}", lane.name);
    let mut lane = Dispatcher {
        lane,
        ctx,
        cursor: cursor.to_string(),
        held: Vec::new(),
        bytes: 0,
        running: JoinSet::new(),
        going: BTreeSet::new(),
        read: VecDeque::new(),
        checkpoint: None,
        due: None,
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
        lane.settle();
        if !open && lane.running.is_empty() && (lane.lane.scheduled || lane.held.is_empty()) {
            break;
        }
        if lane.due.is_some_and(|due| due <= clock::elapsed()) {
            lane.mark();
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
                let (size, id) = finished.unwrap_or_default();
                lane.bytes -= size;
                lane.going.remove(&id);
            }
            () = tokio::time::sleep(wait.unwrap_or(Duration::ZERO)), if wait.is_some() => {
                wanted |= again;
            }
            _ = busy.changed(), if blocked => {}
        }
    }
    lane.mark();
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
        for (row, size) in read {
            log::debug!("lane {} read {}", self.lane.name, row.id);
            self.read.push_back((row.id, row.ty));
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
                Item::Read(row) => match prepare(&self.ctx, row) {
                    Prepared::Ready(ready) => ready,
                    Prepared::Done => {
                        self.bytes -= size;
                        continue;
                    }
                    Prepared::Again(row) => {
                        self.held.insert(at, (Item::Read(row), size));
                        return (false, true);
                    }
                },
            };
            log::debug!("lane {} started {}", self.lane.name, ready.row.id);
            self.going.insert(ready.row.id);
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
                (size, row.id)
            });
        }
        (false, false)
    }

    /// Moves the checkpoint to the last event read before the first one held or running, and
    /// makes it due a second from now when it moved and none was due.
    fn settle(&mut self) {
        let held = self.held.first().map(|(item, _)| id_of(item));
        let open = match (held, self.going.first().copied()) {
            (Some(held), Some(going)) => Some(held.min(going)),
            (held, going) => held.or(going),
        };
        while let Some(&(id, ty)) = self.read.front() {
            if open.is_some_and(|open| id >= open) {
                break;
            }
            self.read.pop_front();
            self.checkpoint = Some((id, ty));
        }
        if self.checkpoint.is_some() && self.due.is_none() {
            self.due = Some(clock::elapsed() + CHECKPOINT_EVERY);
        }
    }

    /// Writes the checkpoint not yet written, when there is one, to `_events`.
    fn mark(&mut self) {
        self.due = None;
        let Some((cursor, ty)) = self.checkpoint.take() else {
            return;
        };
        let name = &self.lane.name;
        let row = params![clock::new_id().to_string(), ty, name, cursor.to_string()];
        match lock(&self.ctx.conn).execute(queries::MARK, row) {
            Ok(_) => log::debug!("lane {name} wrote its checkpoint at {cursor}"),
            Err(err) => {
                log::error!("lane {name} could not write its checkpoint at {cursor}: {err}");
            }
        }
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

    /// How long until the earliest `run_at` still to come that the scheduled lane holds, until
    /// a read is tried again after `first_wait` when `again`, or until the checkpoint is due;
    /// `None` when none of these.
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
        if let Some(due) = self.due {
            let until = due.saturating_duration_since(clock::elapsed());
            wait = Some(wait.map_or(until, |w: Duration| w.min(until)));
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
        match prepare(ctx, row) {
            Prepared::Ready(ready) => kept.push((Item::Ready(ready), size)),
            Prepared::Done => *bytes -= size,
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
