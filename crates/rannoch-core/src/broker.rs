//! The configuration, open, and the broker that puts each event in its lane.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{env, fmt, io, mem};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{mpsc, oneshot};
use uuid::timestamp::context::ContextV7;
use uuid::{Timestamp, Uuid};

use crate::lane::{Lane, run};
use crate::{Error, Event, Status, clock};

/// What core needs from the app's store at start.
pub trait Storage: fmt::Debug + Send + Sync {
    /// Whether migrations are pending.
    ///
    /// # Errors
    ///
    /// `Store` when the store cannot tell.
    fn pending(&self) -> Result<bool, Error>;

    /// Applies the pending migrations.
    ///
    /// # Errors
    ///
    /// `Store` when applying a pending migration fails.
    fn apply(&self) -> Result<(), Error>;
}

/// What core needs from the events crate: the append each lane hands its batch to.
pub trait Append<T, D>: fmt::Debug + Send + Sync {
    /// Appends `batch` as one write, and returns the events it sends in reply, such as a -1 for
    /// an event of the batch it did not write; the lane accepts each onto its own heap and hands
    /// them over in one more batch.
    ///
    /// # Errors
    ///
    /// `Store` when the write fails. The lane then logs the failure, puts the batch back on its
    /// heap ahead of the events sent since, and hands all of them over at its next batch.
    fn append(&self, batch: &[Event<T, D>]) -> Result<Vec<Event<T, D>>, Error>;

    /// Writes `rows`, the store rows of a run that has no event, as one write: all of them or
    /// none. An append that writes no such rows says so, as this default does.
    ///
    /// # Errors
    ///
    /// `Store` when the write fails, a row is refused, or the append writes no such rows.
    fn rows(&self, rows: &[serde_json::Value]) -> Result<(), Error> {
        let _ = rows;
        Err(Error::Store)
    }

    /// Writes `rows` as `rows` does, and on failure gives the reason as text.
    ///
    /// # Errors
    ///
    /// The reason the write failed, as `store: ` and a message.
    fn rows_explained(&self, rows: &[serde_json::Value]) -> Result<(), String> {
        self.rows(rows).map_err(|e| format!("store: {e}"))
    }
}

/// What core needs from the processor to answer a query: the flows, run with no event.
pub trait Ask<T, D>: fmt::Debug + Send + Sync {
    /// Runs the flow for `ty` on `data`, with no event behind the run, and gives the flow's
    /// values when its steps end. `sender` is the run's: what the flow sends and stores goes
    /// through it, and is accepted while rannoch shuts down.
    ///
    /// # Errors
    ///
    /// The reason the run failed.
    fn ask(&self, ty: T, data: D, sender: &Sender<T, D>) -> Result<D, String>;
}

/// The app's configuration: the app's store, the events crate's append, the flows a query runs
/// and the settings file its lanes come from.
#[derive(Debug, Clone)]
pub struct Config<T, D> {
    /// The app's store; with none, open runs no migration check. Rannoch
    /// keeps it for as long as it runs.
    pub store: Option<Arc<dyn Storage>>,
    /// The events crate's append; with none, no lane hands anything over.
    pub append: Option<Arc<dyn Append<T, D>>>,
    /// The flows a query runs, the processor; with none, no query is accepted.
    pub asks: Option<Arc<dyn Ask<T, D>>>,
    /// The app's settings file, which the first open loads when the app has not loaded its
    /// settings itself; with none, `rannoch.config.toml` in the directory of the running binary.
    pub settings: Option<PathBuf>,
}

impl<T, D> Default for Config<T, D> {
    fn default() -> Self {
        Self {
            store: None,
            append: None,
            asks: None,
            settings: None,
        }
    }
}

/// One lane as the app's settings give it: a `[lane.<name>]` section, or the defaults for the
/// default and the scheduled lane when the settings have no section for it.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct LaneSettings {
    /// The lane's name: the `<name>` of its section.
    #[serde(skip)]
    pub name: String,
    /// The `ty` values whose events go to the lane.
    pub tys: Vec<u16>,
    /// The size of the lane's heap, in bytes, at which its batch is written: 8 MB by default.
    pub memory_limit_bytes: usize,
    /// How long the lane waits after a batch before it writes the next: 20 ms by default.
    pub heartbeat_ms: u64,
    /// How many of the lane's events its dispatcher runs at once: 1 by default, a serial lane.
    pub workers: usize,
    /// How many of the lane's events rannoch-queue picks up in one read: 1 by default. The
    /// scheduled lane takes no batch.
    pub batch: usize,
    /// Whether the lane is a query lane: false by default. A lane with `bypass = true` carries
    /// queries, not events, and its other settings do nothing; the default lane and the
    /// scheduled lane are never query lanes.
    pub bypass: bool,
}

impl Default for LaneSettings {
    fn default() -> Self {
        Self {
            name: String::new(),
            tys: Vec::new(),
            memory_limit_bytes: 8 * 1024 * 1024,
            heartbeat_ms: 20,
            workers: 1,
            batch: 1,
            bypass: false,
        }
    }
}

/// The lanes the app's settings give: the default lane, then the scheduled lane, then one for
/// each other `[lane.<name>]` section, in name order. A `[lane.default]` or `[lane.scheduled]`
/// section sets that lane's.
#[must_use]
pub fn lane_settings() -> Vec<LaneSettings> {
    settings_of(rannoch_settings::section("lane"))
}

/// The lanes `sections` give, after the default and the scheduled lane.
fn settings_of(sections: BTreeMap<String, LaneSettings>) -> Vec<LaneSettings> {
    let mut lanes: Vec<LaneSettings> = ["default", "scheduled"]
        .map(|name| LaneSettings {
            name: name.to_owned(),
            ..LaneSettings::default()
        })
        .into();
    for (name, settings) in sections {
        let made = LaneSettings { name, ..settings };
        match lanes.iter().position(|l| l.name == made.name) {
            Some(i) => lanes[i] = made,
            None => lanes.push(made),
        }
    }
    lanes
}

/// The lane for every `ty` no lane lists.
const DEFAULT: usize = 0;
/// The lane for every event with a `run_at`.
const SCHEDULED: usize = 1;

#[derive(Debug)]
pub(crate) struct Broker<T, D> {
    /// The default lane, the scheduled lane, then the other lanes the settings name.
    pub(crate) lanes: Vec<Lane<T, D>>,
    /// Set at shutdown's start: a send or a query the app makes is refused. A running query's
    /// sends and rows are still accepted.
    pub(crate) closed: bool,
    /// Set once the running queries have finished: each lane writes what is left and returns.
    pub(crate) stopping: bool,
    /// The flows a query runs, until shutdown lets go of them.
    pub(crate) asks: Option<Arc<dyn Ask<T, D>>>,
    /// The append, for the rows of a run with no event, until shutdown lets go of it.
    pub(crate) append: Option<Arc<dyn Append<T, D>>>,
    /// The runtime each query's run is spawned on.
    pub(crate) handle: Option<Handle>,
    /// Cloned into each query's task, so its receiver closes once every running query has
    /// finished; taken at shutdown.
    pub(crate) running: Option<mpsc::Sender<()>>,
    /// This rannoch's own id counter, never started over, so its ids strictly increase even
    /// when another rannoch's frozen clock stands later.
    pub(crate) ids: ContextV7,
    /// An event's size in memory, in bytes, which its lane's memory limit counts.
    pub(crate) weigh: fn(&Event<T, D>) -> usize,
}

impl<T, D> Broker<T, D> {
    /// A new id from [`clock::now`]: a `UUIDv7` greater than every id this broker stamped
    /// before, taken under the lock the caller holds.
    pub(crate) fn stamp(&self) -> Uuid {
        let now = clock::now();
        let seconds = u64::try_from(now.as_second()).unwrap_or(0);
        Uuid::new_v7(Timestamp::from_unix(
            &self.ids,
            seconds,
            now.subsec_nanosecond().unsigned_abs(),
        ))
    }

    /// Stamps `event` and accepts it onto lane `index`'s heap. The stamp and the heap's push are
    /// under one lock, so a lane's heap is in id order.
    pub(crate) fn put(&mut self, index: usize, event: Event<T, D>) -> Status {
        let (id, bytes) = (self.stamp(), (self.weigh)(&event));
        self.lanes[index].accept(id, event, bytes)
    }
}

impl<T: PartialEq, D> Broker<T, D> {
    /// Puts `event` in its lane: the scheduled lane when it has a `run_at`, else the lane its
    /// `ty` is listed in, else the default lane. An event of a ty a lane that carries no events
    /// lists is refused. The event of a running query is accepted as rannoch shuts down.
    pub(crate) fn send(&mut self, event: Event<T, D>, running: bool) -> Result<Status, Error> {
        if self.closed && !running {
            return Err(Error::Closed);
        }
        if self.carries_queries(&event.ty) {
            return Err(Error::Config);
        }
        let index = if event.run_at.is_some() {
            SCHEDULED
        } else {
            self.lanes
                .iter()
                .position(|lane| lane.tys.contains(&event.ty))
                .unwrap_or(DEFAULT)
        };
        Ok(self.put(index, event))
    }

    /// Whether a lane that carries no events lists `ty`.
    fn carries_queries(&self, ty: &T) -> bool {
        let lists = |lane: &&Lane<T, D>| lane.tys.contains(ty);
        self.lanes.iter().filter(lists).any(|lane| !lane.events)
    }
}

/// Counts the bytes written to it.
struct Count(usize);

impl io::Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// An event's size: the event itself and its data's JSON. Data that does not serialize weighs
/// what it wrote before it failed.
fn weigh<T, D: Serialize>(event: &Event<T, D>) -> usize {
    let mut count = Count(0);
    let _ = serde_json::to_writer(&mut count, &event.data);
    mem::size_of::<Event<T, D>>() + count.0
}

pub(crate) type Shared<T, D> = Arc<Mutex<Broker<T, D>>>;

pub(crate) fn lock<T, D>(broker: &Shared<T, D>) -> MutexGuard<'_, Broker<T, D>> {
    broker.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The owner's handle: the only value that can shut rannoch down.
#[derive(Debug)]
pub struct Rannoch<T, D> {
    broker: Shared<T, D>,
    /// Closes once every lane's task has returned: each holds a sender until then.
    done: mpsc::Receiver<()>,
    /// Closes once every running query has finished: each holds a sender until then.
    queries: mpsc::Receiver<()>,
    /// The runtime open started when it was called outside one, kept for as long as rannoch
    /// runs.
    runtime: Option<Runtime>,
    /// The app's store, kept for as long as rannoch runs.
    _store: Option<Arc<dyn Storage>>,
}

impl<T: PartialEq + Send + 'static, D: Send + 'static> Rannoch<T, D> {
    /// Opens rannoch with a configuration. Before anything else, loads the settings when the app
    /// has not: the file at `settings`, else `rannoch.config.toml` beside the running binary.
    /// Then applies the store's pending migrations. Its lanes are the default lane, the
    /// scheduled lane and one for each `[lane.<name>]` section of the settings, each with the
    /// `tys` it holds, its `memory_limit_bytes` (8 MB by default) and its `heartbeat_ms` (20 by
    /// default); a `[lane.default]` or `[lane.scheduled]` section sets that lane's. A lane with
    /// `bypass = true` carries queries, not events. With an append, it spawns one task for each
    /// lane on the tokio runtime it is called in, or on one it starts when called outside a
    /// runtime; a query runs on that runtime too.
    ///
    /// # Panics
    ///
    /// When it is called outside a runtime and the runtime it starts cannot be built, as the
    /// operating system refusing it threads.
    ///
    /// # Errors
    ///
    /// `Store` when the store cannot tell what is pending or applying fails;
    /// `Config` when the settings file does not parse, the same `ty` is listed in two lanes, a
    /// listed `ty` is not one of the app's, the default lane or the scheduled lane has
    /// `bypass = true`, or a lane's section still has an `events` key.
    pub fn open(config: Config<T, D>) -> Result<Self, Error>
    where
        T: TryFrom<u16>,
        D: Serialize,
    {
        if !rannoch_settings::loaded() {
            let path = config.settings.clone().or_else(|| {
                let exe = env::current_exe().ok()?;
                Some(exe.parent()?.join("rannoch.config.toml"))
            });
            // A load refused because an open on another thread loaded first is not a failure.
            if let Some(path) = path
                && rannoch_settings::load(&path).is_err()
                && !rannoch_settings::loaded()
            {
                return Err(Error::Config);
            }
        }
        if let Some(store) = &config.store
            && store.pending().map_err(|_| Error::Store)?
        {
            store.apply().map_err(|_| Error::Store)?;
            log::debug!("applied pending migrations");
        }
        // A lane set apart with `events = false` is refused, not run as an event lane unnoticed.
        let sections: BTreeMap<String, serde_json::Map<String, serde_json::Value>> =
            rannoch_settings::section("lane");
        if sections.values().any(|keys| keys.contains_key("events")) {
            return Err(Error::Config);
        }
        let lanes = lanes(rannoch_settings::section("lane"))?;
        log::debug!("opened with {} lanes", lanes.len());
        let tasks: Vec<_> = lanes
            .iter()
            .map(|lane| (lane.heartbeat, Arc::clone(&lane.wake)))
            .collect();
        let mut runtime = None;
        let handle = (config.append.is_some() || config.asks.is_some()).then(|| {
            Handle::try_current().unwrap_or_else(|_| {
                // Building a runtime fails only when the system refuses its threads or its
                // driver, as `std::thread::spawn` panicked on before.
                #[allow(clippy::expect_used)]
                let started = Runtime::new().expect("rannoch could not start a tokio runtime");
                runtime.insert(started).handle().clone()
            })
        });
        let (running, queries) = mpsc::channel::<()>(1);
        let broker = Arc::new(Mutex::new(Broker {
            lanes,
            closed: false,
            stopping: false,
            asks: config.asks,
            append: config.append.clone(),
            handle: handle.clone(),
            running: Some(running),
            ids: ContextV7::new(),
            weigh: weigh::<T, D>,
        }));
        let (finished, done) = mpsc::channel::<()>(1);
        if let (Some(append), Some(handle)) = (config.append, handle) {
            for (index, (heartbeat, wake)) in tasks.into_iter().enumerate() {
                let (broker, append, finished) =
                    (Arc::clone(&broker), Arc::clone(&append), finished.clone());
                handle.spawn(async move {
                    run(broker, index, heartbeat, wake, append).await;
                    drop(finished);
                });
            }
        }
        Ok(Self {
            broker,
            done,
            queries,
            runtime,
            _store: config.store,
        })
    }

    /// A sender for a producer.
    #[must_use]
    pub fn sender(&self) -> Sender<T, D> {
        Sender {
            broker: Arc::clone(&self.broker),
            running: false,
        }
    }

    /// Shuts rannoch down: rannoch stops adding new, and whatever is in process finishes. Once
    /// it has begun, a `send` or a `query` the app makes fails with `Closed`; the rows and the
    /// events of a query already running are still accepted, and this waits for every such query
    /// to finish. Then each lane hands over what is left on its heap, and this blocks until each
    /// lane's task has returned. When that last hand-over fails, the failure is logged and those
    /// events are not written.
    ///
    /// It blocks, so async code calls it through `tokio::task::spawn_blocking`.
    ///
    /// # Panics
    ///
    /// When it is called on a thread that runs async tasks, rather than through
    /// `spawn_blocking`.
    pub fn shutdown(self) {
        {
            let mut held = lock(&self.broker);
            held.closed = true;
            held.running = None;
        }
        // No query sends; the channel closes once the last running query has finished.
        let mut queries = self.queries;
        let _ = queries.blocking_recv();
        {
            let mut held = lock(&self.broker);
            held.stopping = true;
            // The queue keeps a sender, and so the broker, until it is joined: let go of the
            // append and the flows now, or the append's signal never closes and the join waits.
            held.append = None;
            held.asks = None;
            for lane in &held.lanes {
                lane.wake.notify_one();
            }
        }
        let mut done = self.done;
        // No task sends; the channel closes once the last one has returned.
        let _ = done.blocking_recv();
        drop(self.runtime);
    }
}

/// The lanes the `[lane.<name>]` sections give, after the default and the scheduled lane.
fn lanes<T: PartialEq + TryFrom<u16>, D>(
    sections: BTreeMap<String, LaneSettings>,
) -> Result<Vec<Lane<T, D>>, Error> {
    let lane = |settings: LaneSettings| -> Result<Lane<T, D>, Error> {
        let tys = settings.tys.into_iter().map(T::try_from);
        let events = !settings.bypass;
        let mut lane = Lane::new(
            settings.name,
            tys.collect::<Result<_, _>>().map_err(|_| Error::Config)?,
            settings.memory_limit_bytes,
            Duration::from_millis(settings.heartbeat_ms),
        );
        lane.events = events;
        Ok(lane)
    };
    let lanes = settings_of(sections)
        .into_iter()
        .map(lane)
        .collect::<Result<Vec<_>, _>>()?;
    // The default lane and the scheduled lane are the lanes of events.
    if lanes[..=SCHEDULED].iter().any(|lane| !lane.events) {
        return Err(Error::Config);
    }
    for (i, a) in lanes.iter().enumerate() {
        if lanes[i + 1..]
            .iter()
            .any(|b| a.tys.iter().any(|t| b.tys.contains(t)))
        {
            return Err(Error::Config);
        }
    }
    Ok(lanes)
}

/// A producer's handle: it sends events and queries, and hands a run's rows to the append.
#[derive(Debug)]
pub struct Sender<T, D> {
    broker: Shared<T, D>,
    /// Whether this is a running query's sender, whose sends are accepted as rannoch shuts down.
    /// A clone is an ordinary sender.
    running: bool,
}

impl<T, D> Clone for Sender<T, D> {
    fn clone(&self) -> Self {
        Self {
            broker: Arc::clone(&self.broker),
            running: false,
        }
    }
}

impl<T: PartialEq, D> Sender<T, D> {
    /// Sends an event to the broker, which puts it in its lane: the scheduled lane when it has a
    /// `run_at`, else the lane its `ty` is listed in, else the default lane. Returns
    /// `Status::Added` once the event is on that lane's heap; the lane writes it with its next
    /// batch.
    ///
    /// # Errors
    ///
    /// `Closed` when rannoch is shutting down; `Config` when the event's ty is listed in a lane
    /// that carries no events.
    pub fn send(&self, event: Event<T, D>) -> Result<Status, Error> {
        lock(&self.broker).send(event, self.running)
    }

    /// Hands the append the store rows of a run that has no event, as one write; they are in
    /// the store when this returns.
    ///
    /// # Errors
    ///
    /// `Config` when the configuration has no append; `Store` when the append cannot write them.
    pub fn rows(&self, rows: &[serde_json::Value]) -> Result<(), Error> {
        let append = lock(&self.broker).append.clone().ok_or(Error::Config)?;
        append.rows(rows)
    }

    /// Hands the append the store rows as [`Sender::rows`] does, and on failure gives the
    /// reason as text.
    ///
    /// # Errors
    ///
    /// `store: ` and the configuration's message when it has no append; otherwise the append's
    /// reason.
    pub fn rows_explained(&self, rows: &[serde_json::Value]) -> Result<(), String> {
        let append = lock(&self.broker).append.clone();
        let append = append.ok_or_else(|| format!("store: {}", Error::Config))?;
        append.rows_explained(rows)
    }
}

impl<T: PartialEq + Send + 'static, D: Send + 'static> Sender<T, D> {
    /// Sends a query to the lane its `ty` is listed in, a lane that carries no events. The flow
    /// for the ty runs on `data` as one blocking task of the runtime rannoch runs on, each query
    /// in a run of its own, and the receiver gets what the flow gives when its steps end, or the
    /// reason it failed. A query is not an event: it has no id and no status, and is never a
    /// row in `_events`.
    ///
    /// # Errors
    ///
    /// `Closed` when rannoch is shutting down; `Config` when the ty is not listed in a lane that
    /// carries no events, or the configuration has no flows to run.
    pub fn query(&self, ty: T, data: D) -> Result<oneshot::Receiver<Result<D, String>>, Error> {
        let (asks, handle, running) = {
            let held = lock(&self.broker);
            if held.closed {
                return Err(Error::Closed);
            }
            if !held.carries_queries(&ty) {
                return Err(Error::Config);
            }
            let asks = held.asks.clone().ok_or(Error::Config)?;
            let handle = held.handle.clone().ok_or(Error::Config)?;
            (asks, handle, held.running.clone().ok_or(Error::Closed)?)
        };
        let (answer, wait) = oneshot::channel();
        let sender = Self {
            broker: Arc::clone(&self.broker),
            running: true,
        };
        handle.spawn_blocking(move || {
            let _ = answer.send(asks.ask(ty, data, &sender));
            // The task lets go of the flows and its sender before it tells shutdown it is done.
            drop((asks, sender));
            drop(running);
        });
        Ok(wait)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Append, Ask, Config, LaneSettings, Rannoch, Sender, Storage, lanes, lock, settings_of,
    };
    use crate::{Error, Event, Status, clock};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use uuid::Uuid;

    /// A store with a fixed answer to `pending` and to `apply`, counting applies.
    #[derive(Debug)]
    struct FakeStore {
        pending: Result<bool, Error>,
        apply: Result<(), Error>,
        applied: Mutex<usize>,
    }

    impl Storage for FakeStore {
        fn pending(&self) -> Result<bool, Error> {
            self.pending
        }
        fn apply(&self) -> Result<(), Error> {
            *self.applied.lock().unwrap() += 1;
            self.apply
        }
    }

    fn open_with(
        pending: Result<bool, Error>,
        apply: Result<(), Error>,
    ) -> (Result<(), Error>, usize) {
        let store = Arc::new(FakeStore {
            pending,
            apply,
            applied: Mutex::new(0),
        });
        let config = Config::<Ty, &str> {
            store: Some(store.clone()),
            ..Config::default()
        };
        let opened = Rannoch::<Ty, &str>::open(config).map(|_| ());
        let applied = *store.applied.lock().unwrap();
        (opened, applied)
    }

    #[tokio::test(start_paused = true)]
    async fn pending_migrations_are_applied_once_then_open_succeeds() {
        assert_eq!(open_with(Ok(true), Ok(())), (Ok(()), 1));
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_pending_applies_nothing() {
        assert_eq!(open_with(Ok(false), Ok(())), (Ok(()), 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_pending_check_fails_open_with_store_and_applies_nothing() {
        assert_eq!(open_with(Err(Error::Queue), Ok(())), (Err(Error::Store), 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_apply_fails_open_with_store() {
        assert_eq!(
            open_with(Ok(true), Err(Error::Queue)),
            (Err(Error::Store), 1)
        );
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Ty {
        Asset,
        Page,
    }

    impl TryFrom<u16> for Ty {
        type Error = u16;
        fn try_from(ty: u16) -> Result<Self, u16> {
            match ty {
                0 => Ok(Self::Asset),
                1 => Ok(Self::Page),
                other => Err(other),
            }
        }
    }

    fn event(ty: Ty) -> Event<Ty, &'static str> {
        Event {
            id: Uuid::nil(),
            source: None,
            ty,
            data: "data",
            run_at: None,
            status: Status::Processed,
        }
    }

    /// The `[lane.<name>]` sections, each listing the asset ty (0).
    fn assets(names: &[&str]) -> BTreeMap<String, LaneSettings> {
        let section = || LaneSettings {
            tys: vec![0],
            heartbeat_ms: 500,
            ..LaneSettings::default()
        };
        names.iter().map(|n| ((*n).to_owned(), section())).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_003_c1() {
        let rannoch = Rannoch::<Ty, &str>::open(Config::default()).unwrap();
        let broker = lock(&rannoch.broker);
        let names: Vec<&str> = broker.lanes.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["default", "scheduled"]);
        for lane in &broker.lanes {
            assert_eq!(lane.heartbeat, Duration::from_millis(20));
            assert_eq!(lane.limit, 8 * 1024 * 1024);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_003_c2() {
        let rannoch = Rannoch::<Ty, &str>::open(Config::default()).unwrap();
        lock(&rannoch.broker).lanes = lanes(assets(&["assets"])).unwrap();
        let sender = rannoch.sender();
        sender.send(event(Ty::Asset)).unwrap();
        sender.send(event(Ty::Page)).unwrap();
        let later = Some(clock::now() + jiff::SignedDuration::from_hours(1));
        sender
            .send(Event {
                run_at: later,
                ..event(Ty::Asset)
            })
            .unwrap();
        let broker = lock(&rannoch.broker);
        let heap_of = |name: &str| {
            let lane = broker.lanes.iter().find(|l| l.name == name).unwrap();
            lane.heap.iter().map(|e| e.ty).collect::<Vec<_>>()
        };
        assert_eq!(heap_of("assets"), [Ty::Asset]);
        assert_eq!(heap_of("default"), [Ty::Page]);
        assert_eq!(heap_of("scheduled"), [Ty::Asset]);
    }

    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_003_c3() {
        let twice = lanes::<Ty, &str>(assets(&["assets", "large"]));
        assert_eq!(twice.unwrap_err(), Error::Config);
        let mut unknown = assets(&["assets"]);
        unknown.insert(
            "other".to_owned(),
            LaneSettings {
                tys: vec![9],
                ..LaneSettings::default()
            },
        );
        assert_eq!(lanes::<Ty, &str>(unknown).unwrap_err(), Error::Config);
    }

    #[tokio::test(start_paused = true)]
    async fn a_default_or_scheduled_section_sets_that_lane() {
        let made = lanes::<Ty, &str>(assets(&["default", "scheduled"]));
        assert_eq!(made.unwrap_err(), Error::Config, "ty 0 in both");
        let mut sections = assets(&["default"]);
        sections.insert("scheduled".to_owned(), LaneSettings::default());
        let made = lanes::<Ty, &str>(sections).unwrap();
        let names: Vec<&str> = made.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["default", "scheduled"]);
        assert_eq!(made[0].heartbeat, Duration::from_millis(500));
    }

    #[tokio::test(start_paused = true)]
    async fn the_lane_settings_give_each_lanes_workers_one_by_default() {
        let mut sections = assets(&["assets"]);
        sections.insert(
            "long".to_owned(),
            LaneSettings {
                workers: 4,
                ..LaneSettings::default()
            },
        );
        let made = settings_of(sections);
        let lanes: Vec<(&str, usize)> = made.iter().map(|l| (l.name.as_str(), l.workers)).collect();
        assert_eq!(
            lanes,
            [("default", 1), ("scheduled", 1), ("assets", 1), ("long", 4)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_lane_settings_give_each_lanes_batch_one_by_default() {
        let mut sections = assets(&["assets"]);
        sections.insert(
            "short".to_owned(),
            LaneSettings {
                batch: 8,
                ..LaneSettings::default()
            },
        );
        let made = settings_of(sections);
        let lanes: Vec<(&str, usize)> = made.iter().map(|l| (l.name.as_str(), l.batch)).collect();
        assert_eq!(
            lanes,
            [
                ("default", 1),
                ("scheduled", 1),
                ("assets", 1),
                ("short", 8)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_004_c1() {
        let rannoch = Rannoch::open(Config::default()).unwrap();
        let answer = rannoch.sender().send(event(Ty::Page)).unwrap();
        assert_eq!(answer as i8, 0);
        let broker = lock(&rannoch.broker);
        let accepted = &broker.lanes[0].heap[0];
        assert_eq!(accepted.id.get_version_num(), 7);
        assert_eq!(accepted.status, Status::Added);
    }

    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_004_c2() {
        let rannoch = Rannoch::open(Config::default()).unwrap();
        let sender = rannoch.sender().clone();
        tokio::task::spawn_blocking(move || rannoch.shutdown())
            .await
            .unwrap();
        assert_eq!(sender.send(event(Ty::Page)).unwrap_err(), Error::Closed);
    }

    /// An append that fails while `failing` is set, keeping each batch's
    /// `ty`s it received.
    #[derive(Debug, Default)]
    struct Recorder {
        failing: Mutex<bool>,
        batches: Mutex<Vec<Vec<Ty>>>,
    }

    impl Append<Ty, &'static str> for Recorder {
        fn append(
            &self,
            batch: &[Event<Ty, &'static str>],
        ) -> Result<Vec<Event<Ty, &'static str>>, Error> {
            if *self.failing.lock().unwrap() {
                return Err(Error::Store);
            }
            let tys = batch.iter().map(|e| e.ty).collect();
            self.batches.lock().unwrap().push(tys);
            Ok(Vec::new())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_hands_over_what_is_left_on_each_heap() {
        let recorder = Arc::new(Recorder::default());
        let config = Config {
            append: Some(recorder.clone()),
            ..Config::default()
        };
        let rannoch = Rannoch::open(config).unwrap();
        let later = Some(clock::now() + jiff::SignedDuration::from_hours(1));
        rannoch
            .sender()
            .send(Event {
                run_at: later,
                ..event(Ty::Asset)
            })
            .unwrap();
        rannoch.sender().send(event(Ty::Page)).unwrap();

        tokio::task::spawn_blocking(move || rannoch.shutdown())
            .await
            .unwrap();

        let mut batches = recorder.batches.lock().unwrap().clone();
        batches.sort_by_key(|b| b[0] as u8);
        assert_eq!(batches, [vec![Ty::Asset], vec![Ty::Page]]);
    }

    /// The lanes with `names`, each listing ty 0 and carrying no events.
    fn queries(names: &[&str]) -> BTreeMap<String, LaneSettings> {
        let mut sections = assets(names);
        for lane in sections.values_mut() {
            lane.bypass = true;
        }
        sections
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_lane_other_than_the_default_and_the_scheduled_lane_can_carry_no_events() {
        let made = lanes::<Ty, &str>(queries(&["asks"])).unwrap();
        let carries: Vec<(&str, bool)> = made.iter().map(|l| (l.name.as_str(), l.events)).collect();
        assert_eq!(
            carries,
            [("default", true), ("scheduled", true), ("asks", false)]
        );
        for name in ["default", "scheduled"] {
            let sections = BTreeMap::from([(
                name.to_owned(),
                LaneSettings {
                    bypass: true,
                    ..LaneSettings::default()
                },
            )]);
            assert_eq!(lanes::<Ty, &str>(sections).unwrap_err(), Error::Config);
        }
    }

    /// Adds a lane that carries queries of ty `Asset` to `rannoch`. It has no task of its own,
    /// so the tasks open started keep the wakes they hold.
    fn add_query_lane<D>(rannoch: &Rannoch<Ty, D>) {
        let mut made = lanes::<Ty, D>(queries(&["asks"])).unwrap();
        lock(&rannoch.broker).lanes.extend(made.drain(2..));
    }

    #[tokio::test(start_paused = true)]
    async fn an_event_of_a_ty_a_lane_that_carries_no_events_lists_is_refused() {
        let rannoch = Rannoch::<Ty, &str>::open(Config::default()).unwrap();
        add_query_lane(&rannoch);
        let sender = rannoch.sender();
        assert_eq!(sender.send(event(Ty::Asset)).unwrap_err(), Error::Config);
        let later = Some(clock::now() + jiff::SignedDuration::from_hours(1));
        let timed = Event {
            run_at: later,
            ..event(Ty::Asset)
        };
        assert_eq!(sender.send(timed).unwrap_err(), Error::Config);
        assert_eq!(sender.send(event(Ty::Page)), Ok(Status::Added));
        assert!(
            lock(&rannoch.broker)
                .lanes
                .iter()
                .all(|l| l.name == "default" || l.heap.is_empty())
        );
    }

    /// A flow that, once released, hands `rows` to the sender and sends one event of ty
    /// `Page`, as the processor's does; it tells `started` when it begins.
    #[derive(Debug)]
    struct Flow {
        started: Mutex<mpsc::Sender<()>>,
        release: Mutex<mpsc::Receiver<()>>,
        rows: Vec<Value>,
    }

    impl Ask<Ty, &'static str> for Flow {
        fn ask(
            &self,
            _: Ty,
            data: &'static str,
            sender: &Sender<Ty, &'static str>,
        ) -> Result<&'static str, String> {
            self.started.lock().unwrap().send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
            sender.rows(&self.rows).map_err(|e| e.to_string())?;
            sender.send(event(Ty::Page)).map_err(|e| e.to_string())?;
            Ok(data)
        }
    }

    /// An append keeping the rows it is handed and the `ty`s of the events.
    #[derive(Debug, Default)]
    struct Kept {
        rows: Mutex<Vec<Value>>,
        tys: Mutex<Vec<Ty>>,
        refuses: bool,
    }

    impl Append<Ty, &'static str> for Kept {
        fn append(
            &self,
            batch: &[Event<Ty, &'static str>],
        ) -> Result<Vec<Event<Ty, &'static str>>, Error> {
            self.tys.lock().unwrap().extend(batch.iter().map(|e| e.ty));
            Ok(Vec::new())
        }
        fn rows(&self, rows: &[Value]) -> Result<(), Error> {
            if self.refuses {
                return Err(Error::Store);
            }
            self.rows.lock().unwrap().extend_from_slice(rows);
            Ok(())
        }
    }

    /// Rannoch over `append` with a lane that carries queries of ty `Asset`, and `flow` to run
    /// them.
    fn asking(append: &Arc<Kept>, flow: &Arc<Flow>) -> Rannoch<Ty, &'static str> {
        let config = Config {
            append: Some(append.clone()),
            asks: Some(flow.clone()),
            ..Config::default()
        };
        let rannoch = Rannoch::open(config).unwrap();
        add_query_lane(&rannoch);
        rannoch
    }

    fn flow(rows: Vec<Value>) -> (Arc<Flow>, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (started, begun) = mpsc::channel();
        let (release, held) = mpsc::channel();
        let flow = Flow {
            started: Mutex::new(started),
            release: Mutex::new(held),
            rows,
        };
        (Arc::new(flow), begun, release)
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_is_refused_unless_a_lane_that_carries_no_events_lists_its_ty() {
        let (flow, ..) = flow(Vec::new());
        let rannoch = asking(&Arc::new(Kept::default()), &flow);
        let sender = rannoch.sender();
        assert_eq!(sender.query(Ty::Page, "x").unwrap_err(), Error::Config);

        let bare = Rannoch::<Ty, &str>::open(Config::default()).unwrap();
        add_query_lane(&bare);
        assert_eq!(
            bare.sender().query(Ty::Asset, "x").unwrap_err(),
            Error::Config
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rows_with_no_append_are_config_and_an_append_that_cannot_write_them_is_store() {
        let bare = Rannoch::<Ty, &str>::open(Config::default()).unwrap();
        let rows = [json!({ "store": 1 })];
        assert_eq!(bare.sender().rows(&rows).unwrap_err(), Error::Config);

        let recorder = Config::<Ty, &str> {
            append: Some(Arc::new(Recorder::default())),
            ..Config::default()
        };
        let rannoch = Rannoch::open(recorder).unwrap();
        assert_eq!(rannoch.sender().rows(&rows).unwrap_err(), Error::Store);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_lets_a_running_query_hand_over_its_rows_and_events_then_lets_go() {
        // Given a query whose flow is running
        let row = json!({ "store": { "table": "t", "row": { "a": 1 } } });
        let (flow, begun, release) = flow(vec![row.clone()]);
        let kept = Arc::new(Kept::default());
        let rannoch = asking(&kept, &flow);
        let sender = rannoch.sender();
        let answer = sender.query(Ty::Asset, "values").unwrap();
        begun.recv().unwrap();

        // When shutdown begins
        let shutting = tokio::task::spawn_blocking(move || rannoch.shutdown());
        // Before it begins, a send of the query lane's ty is refused as `Config`, and adds nothing.
        while sender.send(event(Ty::Asset)) != Err(Error::Closed) {
            tokio::task::yield_now().await;
        }

        // Then a new query and an app's send are refused, and shutdown waits for the query
        assert_eq!(sender.query(Ty::Asset, "x").unwrap_err(), Error::Closed);
        assert!(!shutting.is_finished());
        release.send(()).unwrap();
        shutting.await.unwrap();

        // And the query's rows were written and its event handed over before shutdown returned
        assert_eq!(answer.await.unwrap(), Ok("values"));
        assert_eq!(*kept.rows.lock().unwrap(), [row]);
        assert_eq!(*kept.tys.lock().unwrap(), [Ty::Page]);

        // And shutdown let go of the append and the flows
        assert_eq!(Arc::strong_count(&kept), 1);
        assert_eq!(Arc::strong_count(&flow), 1);
        assert_eq!(sender.rows(&[]).unwrap_err(), Error::Config);
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_the_append_refuses_fails_the_query_and_none_of_its_events_is_sent() {
        let (flow, begun, release) = flow(vec![json!({ "store": 1 })]);
        let kept = Arc::new(Kept {
            refuses: true,
            ..Kept::default()
        });
        let rannoch = asking(&kept, &flow);
        let answer = rannoch.sender().query(Ty::Asset, "x").unwrap();
        begun.recv().unwrap();
        release.send(()).unwrap();
        assert_eq!(answer.await.unwrap(), Err("the store failed".to_owned()));
        assert!(kept.rows.lock().unwrap().is_empty());
        let shutting = tokio::task::spawn_blocking(move || rannoch.shutdown());
        shutting.await.unwrap();
        assert!(kept.tys.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn rannoch_holding_its_store_is_send_and_sync() {
        fn send_and_sync<S: Send + Sync>() {}
        send_and_sync::<Rannoch<Ty, &str>>();
    }
}
