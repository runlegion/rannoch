#![warn(missing_docs)]
//! The queue: one loop for each lane. A lane has a cursor, the id of the last event it read, or,
//! after a read that found nothing left to do, of the last event that read passed. When it has a
//! worker free and holds no event, it reads its next events at status 0 after the cursor, as many
//! as its `batch`, 1 by default, and runs them in order, sending each event's 1 as its run
//! through its processor starts. Events picked up and not yet run are in memory only, with no 1.
//! With nothing to read it sleeps until the append signals. Processors send their own results; the queue sends
//! only the 1s, a retry when a run fails while its chain has attempts left, and a -1 for each
//! failure it meets about an event, whose data names the reason, such as "no processor" for an
//! event whose `ty` has no flow.
//!
//! # Lanes and their cursors
//!
//! The lanes are rannoch-core's, from the settings file's `[lane.<name>]` sections: the default
//! lane, the scheduled lane and one for each other section. A lane reads the events the broker
//! puts in it: an event with a `run_at` is the scheduled lane's, any other is the lane its `ty`
//! is listed in, or the default lane's when no lane lists it. A lane reads each of its `ty`s as
//! one range of `_events` after its cursor, the ranges merged by id and read in one read
//! transaction, so one snapshot of the store; the default lane's `ty`s are those that no lane
//! lists. Ids are `UUIDv7`, so the cursor is a time.
//!
//! The record says what is left to do: an event is left to do while it has no 2 and no -1. A
//! lane keeps its cursor in memory and starts at the nil id, so its first read passes its
//! finished events and takes the first that is not; a read that finds nothing left to do moves
//! the cursor to the last of the lane's events it passed, so the next read goes on from there. An
//! event a stop left with a 1 and no result is read again in its turn, and gets a second 1.
//! Before it sends that 1 the lane reads whether the event already has one on disk, and hands
//! the run the answer, whether the event was cut short; a 1 that never reached disk cannot be
//! told from none. An event whose retry is on disk was not cut short, whether its 1 reached disk
//! or not: its run failed, and its -1 was lost with the process. Instead of a 1, the lane sends
//! that -1, with the reason the retry carries, and does not run it; its retry then runs as it
//! would have. Such an event can end with a -1 and no 1.
//!
//! The queue runs as a task on the tokio runtime [`Queue::start`] is called in, or on one it
//! starts when called outside a runtime, with each lane's loop a task of its own and each run a
//! blocking thread of its own, so lanes do not wait on each other's runs. The lanes share the
//! queue's one connection to the store, and each holds it only for a read, or to write the one -1
//! below that `Sender::send` cannot take; a run, and a call of [`Flows::ended`], holds it only
//! for a read of its [`Chain`]. The queue keeps the statements of the lanes' reads prepared on
//! that connection: its statement cache has room for each `ty` the settings list and the most
//! the default lane has found in the store at once, never less than rusqlite's default of 16,
//! and the room never shrinks while the queue runs. A statement is then prepared again only when
//! the lanes have read more `ty`s, counted once each, than that: a trimmed default lane can read
//! more, one after another, than it ever finds at once. The room replaces any capacity the app
//! set on the connection, which rusqlite gives no way to read. A lane runs `workers` of its
//! events at once, 1 by default: with one, each event runs to its result before the next
//! starts, in id order; with more, runs start in id order and may finish in any. A larger
//! `batch` holds the connection longer for its read, and holds in memory each event it has
//! picked up and not run.
//!
//! The scheduled lane is the same loop for events with a `run_at`: it reads them in id order
//! after its cursor, whatever their `ty`, and each `ty` its settings list as any lane does, and
//! keeps each one's id and `run_at` in memory until it is due by [`rannoch_core::clock`], an
//! event with no `run_at` at once. It runs the due ones earliest `run_at` first, ties by id, and
//! reads the clock once for each pass of its loop.
//!
//! A lane sends an event's 1, with the data `"taken"`, as it starts the event's run. For each
//! event it asks [`Flows::flow`] for its flow; an event whose `ty` has no flow gets a -1 with the
//! data `"no processor"` and no retry. When rannoch refuses a 1, rannoch is shut down: the event
//! is not run and the lane stops. Every status the queue sends goes through the app's
//! [`rannoch_core::Sender`], so it is written with its lane's next batch, like any other event,
//! save one: the -1 for an event whose `ty` is not the app's `T`, which `Sender::send` cannot
//! take, the queue writes to `_events` itself.
//!
//! # Retries
//!
//! A [`Processor`] is handed the event it runs and that event's root, the chain's first event:
//! the queue walks back from the event through each source that has a -1, counting the failed
//! attempts as it goes. So a processor whose run fails sends a -1 about the event it ran, then
//! returns `Err` with the failure's result; rannoch-flow's does. While the chain has
//! attempts left, the queue then sends a retry: a new event at 0 whose source is the failed one,
//! whose data is the failure's result, and whose `run_at` is the backoff from now. The backoff
//! is [`Settings::first_wait`] for the first retry and doubles for each one after it. A chain
//! gets [`Settings::attempts`] runs in all, the first included; when the last one fails, the
//! queue sends nothing more. The retry, on the scheduled lane, and the failed attempt's -1, on
//! the failed attempt's lane, are written with their own lanes' batches, in either order; a
//! retry whose source, an event of its own `ty`, has no 2 and no -1 on disk yet is put back
//! [`Settings::first_wait`] later, so it always runs with its whole chain behind it.
//!
//! When the last attempt fails, and after each -1 the queue sends with no retry, as below, the
//! queue calls [`Flows::ended`] with the event, on a thread of its own, so the app's flows can
//! take the run back; rannoch-flow's do, as FR-RANNOCH-147 says. A read of the [`Chain`] the
//! store fails is logged at `error` and tried again after [`Settings::first_wait`].
//!
//! # Failures
//!
//! A failure the queue meets about an event becomes a -1 about that event, whose data names the
//! reason:
//!
//! - a due event whose `ty` is not the app's `T`, as when the app's enum changes: `ty <ty> is not the app's`;
//! - a run that panics, with no retry: `the run panicked: <message>`;
//! - a failed run whose retry's `run_at` is past what a time can hold, with no retry: `its retry's
//!   wait overflows`.
//!
//! A row rannoch never writes is passed over with a log line at `error`, and no -1: one whose id,
//! source or `run_at` does not parse, a 1 whose id is not a `UUIDv7`, and a retry whose source is
//! not in `_events`. A read that fails in the store is logged at `error` and read again after
//! [`Settings::first_wait`], never binned, and the lane's cursor does not move: a lane's events
//! and an event's chain.
//!
//! # Settings
//!
//! [`Queue::start`] takes the `[queue]` section of the app's settings file through
//! rannoch-settings. Each of its keys is optional: `attempts` and `first_wait_ms` replace the
//! [`Settings`] passed in. A key absent, or no section, leaves the value
//! passed in; a section that does not read as these keys is taken as none. Each lane's
//! `workers` and `batch` come from its `[lane.<name>]` section, through rannoch-core; the
//! scheduled lane takes no batch.
//!
//! # Stopping
//!
//! The queue stops when every sender on its signal channel has dropped: each lane finishes the
//! events it is running, starts none it has picked up and not run, reads nothing more and
//! returns. The sender in the append
//! drops when rannoch shuts down, so a signal sender the app keeps, or an `Arc` of the append it
//! holds, keeps the queue running and [`Queue::join`] waiting. After
//! [`rannoch_core::Rannoch::shutdown`], every send fails with `Closed`, the queue's and the
//! processors' alike, and the queue logs each of its own; a result sent then is refused, so a
//! run still going then leaves its event with a 1 and no result, to run again at the next start.
//! Shutdown does not wait for the queue's runs: an app that wants its runs to finish closes the
//! queue's signal itself, joins the queue, then shuts rannoch down.
//! [`Queue::join`] returns `Error::Queue` when the queue's task or a lane's loop panicked;
//! the runs that lane started may then still be going. Join blocks, so async code calls it through
//! `tokio::task::spawn_blocking`, as it does [`rannoch_core::Rannoch::shutdown`].
//!
//! # Example
//!
//! Starting rannoch in the order the README gives, against a store in a new directory under the
//! system's temporary directory, then one page sent, run and shut down. In place of
//! rannoch-flow's `Wired`, the `Flows` an app with flow files passes, this app has a `Flows` of
//! its own: one flow, which sends a 2 for each page it runs.
//!
//! ```
//! use std::error::Error;
//! use std::fs;
//! use std::path::Path;
//! use std::sync::Arc;
//! use std::time::Duration;
//!
//! use rannoch_core::clock::{elapsed, new_id};
//! use rannoch_core::{Config, Event, Rannoch, Sender, Status, Storage};
//! use rannoch_events::Events;
//! use rannoch_queue::{Chain, Flow, Flows, Queue, Row, Settings};
//! use rannoch_store::{Opened, Store};
//! use rusqlite::Connection;
//! use uuid::Uuid;
//!
//! /// The app's event types, written to `_events` as their `u16`.
//! #[derive(Debug, Clone, Copy, PartialEq)]
//! enum Ty {
//!     Page = 1,
//! }
//!
//! impl From<Ty> for u16 {
//!     fn from(ty: Ty) -> u16 {
//!         ty as u16
//!     }
//! }
//!
//! impl TryFrom<u16> for Ty {
//!     type Error = u16;
//!     fn try_from(n: u16) -> Result<Self, u16> {
//!         match n {
//!             1 => Ok(Ty::Page),
//!             other => Err(other),
//!         }
//!     }
//! }
//!
//! /// The app's flows: one, for pages.
//! struct Pages(Arc<Flow<Ty, String>>);
//!
//! impl Flows<Ty, String> for Pages {
//!     fn flow(&self, ty: u16) -> Option<Arc<Flow<Ty, String>>> {
//!         (ty == u16::from(Ty::Page)).then(|| Arc::clone(&self.0))
//!     }
//! }
//!
//! /// The page flow: a run that sends a 2 about the page it runs.
//! fn pages() -> Pages {
//!     Pages(Arc::new(Flow {
//!         run: Box::new(|event: &Row, _root: &Row, sender: &Sender<Ty, String>, _cut_short: bool, _chain: &Chain<'_>| {
//!             let done = Event {
//!                 id: Uuid::nil(),
//!                 source: Some(event.id),
//!                 ty: Ty::Page,
//!                 data: "done".to_owned(),
//!                 run_at: None,
//!                 status: Status::Processed,
//!             };
//!             sender.send(done).map(|_| ()).map_err(|e| e.to_string())
//!         }),
//!     }))
//! }
//!
//! /// A connection to the migrated database at `path`.
//! fn ready(path: &Path) -> Result<Connection, Box<dyn Error>> {
//!     match rannoch_store::open(path, &rannoch_core::migrator())? {
//!         Opened::Ready(conn) => Ok(conn),
//!         Opened::Pending(versions) => Err(format!("migrations pending: {versions:?}").into()),
//!     }
//! }
//!
//! // The clock frozen, as in every rannoch-queue test.
//! #[tokio::main(flavor = "current_thread", start_paused = true)]
//! async fn main() -> Result<(), Box<dyn Error>> {
//!     let dir = std::env::temp_dir().join(new_id().to_string());
//!     fs::create_dir_all(&dir)?;
//!     let path = dir.join("app.db");
//!
//!     // 1. The store, with its pending migrations applied.
//!     let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
//!     if store.pending()? {
//!         store.apply()?;
//!     }
//!
//!     // 2. A connection for the append, one for the queue, and one for the app's reads.
//!     let (for_append, for_queue, reads) = (ready(&path)?, ready(&path)?, ready(&path)?);
//!
//!     // 3. The app's flows.
//!     let flows = Arc::new(pages());
//!
//!     // 4. The channel the append signals the queue on.
//!     let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
//!
//!     // 5. The append, holding the only signal sender, so the queue stops once it drops.
//!     let append = Events::new(for_append, signal);
//!
//!     // 6. Rannoch, holding the store and the append.
//!     let rannoch = Rannoch::<Ty, String>::open(Config {
//!         store: Some(store),
//!         append: Some(Arc::new(append)),
//!         ..Config::default()
//!     })?;
//!
//!     // 7. The queue.
//!     let settings = Settings::new(Duration::from_millis(100));
//!     let queue = Queue::start(for_queue, wake, rannoch.sender(), flows, settings);
//!
//!     // A producer sends a page.
//!     let page = Event {
//!         id: Uuid::nil(),
//!         source: None,
//!         ty: Ty::Page,
//!         data: "/about".to_owned(),
//!         run_at: None,
//!         status: Status::Added,
//!     };
//!     rannoch.sender().send(page)?;
//!
//!     // The app reads the record until the page's 2 is in `_events`.
//!     let twos = "SELECT count(*) FROM _events WHERE ty = 1 AND status = 2";
//!     let start = elapsed();
//!     while reads.query_row(twos, [], |r| r.get::<_, i64>(0))? == 0 {
//!         tokio::time::sleep(Duration::from_millis(50)).await;
//!         if start.elapsed() > Duration::from_secs(10) {
//!             return Err("the page was not processed".into());
//!         }
//!     }
//!
//!     // Shutdown drops the append, and with it the signal sender, so the queue stops. Both
//!     // block, so async code runs them through spawn_blocking.
//!     tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
//!     tokio::task::spawn_blocking(move || queue.join()).await??;
//!
//!     drop(reads);
//!     fs::remove_dir_all(&dir)?;
//!     Ok(())
//! }
//! ```

mod lane;
mod queries;

use std::fmt;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rannoch_core::{Error, Event, Sender, Status, clock};
use rusqlite::{Connection, Params, params};
use serde::Deserialize;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::task::JoinHandle;
use uuid::Uuid;

/// An event as `_events` holds it: `ty` as its `u16`, data as its JSON text.
pub type Row = Event<u16, String>;

/// A processor: handed the event it runs, that event's root, a sender, whether the event was cut
/// short and its [`Chain`], it sends its own result about the event it runs, and tells the queue
/// whether the run failed, with the failure's result, so the queue can retry it. A run that fails
/// sends its -1 before it returns `Err`: the queue counts a chain's attempts by its -1s. A run
/// whose -1 is not to be retried returns `Ok`. The event was cut short when it already had a 1
/// on disk as its lane read it: a run of it started and rannoch stopped before its result.
pub type Processor<T, D> =
    Box<dyn Fn(&Row, &Row, &Sender<T, D>, bool, &Chain<'_>) -> Result<(), String> + Send + Sync>;

/// The chain of sources in `_events`, read through the queue's connection: what a flow reads to
/// find the steps of a run it takes back. The queue hands one to each run and to each call of
/// [`Flows::ended`], on a thread of their own.
#[derive(Debug)]
pub struct Chain<'a> {
    conn: &'a Mutex<Connection>,
    first_wait: Duration,
    stopping: &'a AtomicBool,
}

/// The queue is stopping, so a read the store failed is not tried again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopping;

impl fmt::Display for Stopping {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the queue is stopping")
    }
}

impl std::error::Error for Stopping {}

impl<'a> Chain<'a> {
    pub(crate) fn new<T, D>(ctx: &'a lane::Context<T, D>) -> Self {
        Self {
            conn: &ctx.conn,
            first_wait: ctx.settings.first_wait,
            stopping: &ctx.stopping,
        }
    }

    /// The first attempt of the step the event `id` ran: the event, or back from it through each
    /// source that has a -1, as a retry's root is found. `Ok(None)` when `_events` does not hold
    /// the event, as when a lane's trim has deleted it. A read the store fails is logged at
    /// `error` and tried again after `first_wait`, until it succeeds.
    ///
    /// # Errors
    ///
    /// [`Stopping`] once the queue has begun to stop with the store still failing the read, or
    /// when it is called off the threads the queue runs it on.
    pub fn first_attempt(&self, id: Uuid) -> Result<Option<Row>, Stopping> {
        loop {
            let found = {
                let conn = lock(self.conn);
                read(&conn, queries::EVENT, [id.to_string()]).and_then(|mut rows| {
                    rows.pop().map_or(Ok(None), |row| {
                        root(&conn, row).map(|r| r.map(|(first, _)| first))
                    })
                })
            };
            match found {
                Ok(found) => return Ok(found),
                Err(err) => log::error!("the queue could not read the chain of {id}: {err}"),
            }
            if self.stopping.load(Ordering::SeqCst) {
                return Err(Stopping);
            }
            let handle = Handle::try_current().map_err(|_| Stopping)?;
            handle.block_on(tokio::time::sleep(self.first_wait));
        }
    }
}

/// The queue's settings.
#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// How many attempts a chain may have before nothing more is sent; 10 by default.
    pub attempts: u32,
    /// The backoff's first wait; each later wait doubles it.
    pub first_wait: Duration,
}

impl Settings {
    /// The settings with `first_wait`, and the defaults for the rest: 10 attempts.
    #[must_use]
    pub fn new(first_wait: Duration) -> Self {
        Self {
            attempts: 10,
            first_wait,
        }
    }
}

/// The `[queue]` section of the app's settings file: each key, when present, replaces the value
/// it names.
#[derive(Debug, Default, Deserialize)]
struct Section {
    attempts: Option<u32>,
    first_wait_ms: Option<u64>,
}

impl Section {
    /// `settings` with each key present in the section in place of its value.
    fn apply(&self, settings: Settings) -> Settings {
        let ms = |key: Option<u64>, value| key.map_or(value, Duration::from_millis);
        Settings {
            attempts: self.attempts.unwrap_or(settings.attempts),
            first_wait: ms(self.first_wait_ms, settings.first_wait),
        }
    }
}

/// What runs an event: the processor.
pub struct Flow<T, D> {
    /// The processor.
    pub run: Processor<T, D>,
}

impl<T, D> std::fmt::Debug for Flow<T, D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Flow").finish_non_exhaustive()
    }
}

/// The app's flows: the flow for an event's `ty`, or none.
pub trait Flows<T, D>: Send + Sync {
    /// The flow that runs events of `ty`, or `None` when there is none.
    fn flow(&self, ty: u16) -> Option<Arc<Flow<T, D>>>;

    /// Called once the step `event` ran has ended for good, after its -1: its chain has used its
    /// attempts, or the queue gave it a -1 it does not retry. Nothing by default.
    fn ended(&self, event: &Row, chain: &Chain<'_>, sender: &Sender<T, D>) {
        let _ = (event, chain, sender);
    }
}

/// The running queue; [`Queue::join`] waits for it to stop, which it does when the events
/// crate's signal closes.
#[derive(Debug)]
pub struct Queue {
    /// Whether every lane's loop returned without panicking.
    task: JoinHandle<bool>,
    handle: Handle,
    /// The runtime start started when it was called outside one, kept until the queue is joined.
    runtime: Option<Runtime>,
}

impl Queue {
    /// Starts the queue over `conn`, woken by `signal`, sending through `sender`, as a task on the
    /// tokio runtime it is called in, or on one it starts when called outside a runtime. `T` is
    /// the app's `ty`, read back from its `u16` in `_events`; `D` is the app's data, made from
    /// text: the queue's own, such as `"taken"`, and a failed run's result for a retry. Each key
    /// the `[queue]` section of the app's settings file holds replaces its value in `settings`.
    ///
    /// # Panics
    ///
    /// When it is called outside a runtime and the runtime it starts cannot be built, as the
    /// operating system refusing it threads.
    #[must_use]
    pub fn start<T, D>(
        conn: Connection,
        signal: UnboundedReceiver<()>,
        sender: Sender<T, D>,
        flows: Arc<dyn Flows<T, D>>,
        settings: Settings,
    ) -> Self
    where
        T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
        D: From<String> + Send + 'static,
    {
        let section = rannoch_settings::section::<Section>("queue");
        let settings = section.apply(settings);
        let mut runtime = None;
        let handle = Handle::try_current().unwrap_or_else(|_| {
            // Building a runtime fails only when the system refuses its threads or its driver,
            // as `std::thread::spawn` panicked on before.
            #[allow(clippy::expect_used)]
            let started = Runtime::new().expect("the queue could not start a tokio runtime");
            runtime.insert(started).handle().clone()
        });
        let task = handle.spawn(run(conn, signal, sender, flows, settings));
        Self {
            task,
            handle,
            runtime,
        }
    }

    /// Waits until the queue has stopped and every run it started has finished. The
    /// queue stops only once every sender on its signal channel has dropped, so a sender still
    /// alive keeps this waiting.
    ///
    /// # Errors
    ///
    /// `Error::Queue` when the queue's task or a lane's loop panicked, as a panic in the
    /// app's [`Flows::flow`] makes it. It then has not waited for the runs that lane started,
    /// which may still be going.
    ///
    /// # Panics
    ///
    /// When it is called on a thread that runs async tasks, rather than through
    /// `tokio::task::spawn_blocking`.
    pub fn join(self) -> Result<(), Error> {
        let joined = self.handle.block_on(self.task);
        drop(self.runtime);
        match joined {
            Ok(true) => Ok(()),
            _ => Err(Error::Queue),
        }
    }
}

/// The queue's task: one loop for each lane the settings give, each woken by every signal, over
/// `conn` with room in its statement cache for the `ty`s the settings list. Once the signal
/// closes, it closes each loop's wake and waits for them; whether none panicked.
async fn run<T, D>(
    conn: Connection,
    mut signal: UnboundedReceiver<()>,
    sender: Sender<T, D>,
    flows: Arc<dyn Flows<T, D>>,
    settings: Settings,
) -> bool
where
    T: TryFrom<u16> + Copy + PartialEq + Send + 'static,
    D: From<String> + Send + 'static,
{
    let lanes = rannoch_core::lane_settings();
    lane::room(&conn, lanes.iter().map(|lane| lane.tys.len()).sum());
    let ctx = lane::Context {
        conn: Arc::new(Mutex::new(conn)),
        sender,
        flows,
        settings,
        stopping: Arc::new(AtomicBool::new(false)),
    };
    let (mut wakes, mut dispatchers) = (Vec::new(), Vec::new());
    for lane in lane::lanes(lanes) {
        let (wake, woken) = mpsc::unbounded_channel();
        wakes.push(wake);
        dispatchers.push(tokio::spawn(lane::dispatch(lane, ctx.clone(), woken)));
    }
    drop(ctx);
    while signal.recv().await.is_some() {
        for wake in &wakes {
            let _ = wake.send(());
        }
    }
    drop(wakes);
    let mut returned = true;
    for dispatcher in dispatchers {
        returned &= dispatcher.await.is_ok();
    }
    returned
}

/// The queue's connection, held by one lane at a time.
fn lock(conn: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    conn.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs `event`, whose `ty` is the app's `ty`, through its processor, handed `cut_short` and its
/// chain. When the run fails and its chain, with `before` failed attempts behind it, has attempts
/// left, sends a retry: status 0, the failed attempt as its source, the failure's result as its
/// data, and a `run_at` after the backoff, which doubles the first wait for each attempt before.
/// A run that panics, and a retry whose `run_at` the backoff puts past what a time can hold, get
/// a -1 saying so, and no retry. When the run fails with no retry, [`Flows::ended`] is called.
fn attempt<T, D>(
    flow: &Flow<T, D>,
    event: &Row,
    root: &Row,
    before: u32,
    ty: T,
    cut_short: bool,
    ctx: &lane::Context<T, D>,
) where
    T: PartialEq,
    D: From<String>,
{
    let (sender, settings) = (&ctx.sender, ctx.settings);
    let chain = Chain::new(ctx);
    let ended = || ctx.flows.ended(event, &chain, sender);
    let run = || (flow.run)(event, root, sender, cut_short, &chain);
    let failure = match panic::catch_unwind(AssertUnwindSafe(run)) {
        Ok(Ok(())) => return,
        Ok(Err(failure)) => failure,
        Err(panicked) => {
            let what = panicked.downcast_ref::<String>().map(String::as_str);
            let what = what.or_else(|| panicked.downcast_ref::<&str>().copied());
            let why = format!("the run panicked: {}", what.unwrap_or_default());
            send(sender, event.id, ty, &why, Status::Binned);
            ended();
            return;
        }
    };
    let Some(wait) = backoff(settings, before) else {
        ended();
        return;
    };
    let run_at = jiff::SignedDuration::try_from(wait)
        .ok()
        .and_then(|delay| clock::now().checked_add(delay).ok());
    let Some(run_at) = run_at else {
        let why = "its retry's wait overflows";
        send(sender, event.id, ty, why, Status::Binned);
        ended();
        return;
    };
    let retry = Event {
        id: Uuid::nil(),
        source: Some(event.id),
        ty,
        data: D::from(failure),
        run_at: Some(run_at),
        status: Status::Added,
    };
    if sender.send(retry).is_err() {
        log::error!(
            "the queue could not send a retry for {}: rannoch is closed",
            event.id
        );
    }
}

/// The wait before retrying a run that failed with `before` failed attempts behind it: the first
/// wait doubled once for each of them, or `None` when the chain has reached the attempts setting.
fn backoff(settings: Settings, before: u32) -> Option<Duration> {
    if before.saturating_add(1) >= settings.attempts {
        return None;
    }
    Some(
        settings
            .first_wait
            .checked_mul(2_u32.saturating_pow(before))
            .unwrap_or(Duration::MAX),
    )
}

/// Sends a status event about `source`, with `message` as its data; whether it was accepted.
fn send<T: PartialEq, D: From<String>>(
    sender: &Sender<T, D>,
    source: Uuid,
    ty: T,
    message: &str,
    status: Status,
) -> bool {
    let event = Event {
        id: Uuid::nil(),
        source: Some(source),
        ty,
        data: D::from(message.to_owned()),
        run_at: None,
        status,
    };
    let sent = sender.send(event).is_ok();
    if !sent {
        log::error!("the queue could not send a status for {source}: rannoch is closed");
    }
    sent
}

/// Writes a -1 about the event `source`, whose `ty` is not the app's, saying so. `Sender::send`
/// takes the app's `T`, so this one -1 cannot go through it: the queue writes it to `_events`
/// itself, as the append writes one.
fn not_the_apps(conn: &Connection, source: Uuid, ty: u16) {
    let why = format!("ty {ty} is not the app's");
    let row = params![clock::new_id().to_string(), source.to_string(), ty, why];
    if let Err(err) = conn.execute(queries::BIN, row) {
        log::error!("the queue could not write a -1 for {source}: {err}");
    }
}

/// The root whose data every flow uses, and how many failed attempts are behind `row` in its
/// chain: back from `row` through each source that has a -1, one failed attempt each. `None`, logged, when the walk reaches a source not
/// in `_events`, which rannoch never writes.
fn root(conn: &Connection, row: Row) -> rusqlite::Result<Option<(Row, u32)>> {
    let id = row.id;
    let mut at = row;
    let mut before = 0_u32;
    while let Some(source) = at.source {
        let failed: bool = conn.query_row(queries::FAILED, [source.to_string()], |r| r.get(0))?;
        if !failed {
            break;
        }
        let Some(earlier) = read(conn, queries::EVENT, [source.to_string()])?.pop() else {
            log::error!("the queue passed over {id}: {source} in its chain cannot be found");
            return Ok(None);
        };
        at = earlier;
        before = before.saturating_add(u32::from(failed));
    }
    Ok(Some((at, before)))
}

/// The rows `sql` selects, as id, source, ty, data, `run_at` and status.
fn read(conn: &Connection, sql: &str, params: impl Params) -> rusqlite::Result<Vec<Row>> {
    let mut select = conn.prepare_cached(sql)?;
    let mut rows = select.query(params)?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        match row_of(r)? {
            Some(row) => out.push(row),
            None => log::error!("the queue skipped a row it could not read"),
        }
    }
    Ok(out)
}

/// The event a row holds as id, source, ty, data, `run_at` and status, or `None` when it does not
/// parse, which rannoch never writes.
fn row_of(r: &rusqlite::Row<'_>) -> rusqlite::Result<Option<Row>> {
    let (id, source, ty, data, run_at, status) = (
        r.get::<_, String>(0)?,
        r.get::<_, Option<String>>(1)?,
        r.get::<_, u16>(2)?,
        r.get::<_, String>(3)?,
        r.get::<_, Option<String>>(4)?,
        r.get::<_, i64>(5)?,
    );
    let (Ok(id), Ok(source), Ok(run_at), Some(status)) = (
        id.parse(),
        source.map(|s| s.parse()).transpose(),
        run_at.map(|t| t.parse()).transpose(),
        status_of(status),
    ) else {
        return Ok(None);
    };
    Ok(Some(Event {
        id,
        source,
        ty,
        data,
        run_at,
        status,
    }))
}

fn status_of(stored: i64) -> Option<Status> {
    match stored {
        -1 => Some(Status::Binned),
        0 => Some(Status::Added),
        1 => Some(Status::InProgress),
        2 => Some(Status::Processed),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{queries, read, root};
    use rannoch_core::forgr::_events;

    /// A row from the app's forgr factory.
    fn put(conn: &rusqlite::Connection, source: Option<&str>, data: &str, status: i64) -> String {
        let id = rannoch_core::clock::new_id().to_string();
        let row = _events::factory()
            .id(id.clone())
            .ty(1)
            .data(data)
            .status(status);
        match source {
            Some(s) => row.source(s.to_owned()),
            None => row,
        }
        .insert(conn)
        .unwrap();
        id
    }

    fn event(conn: &rusqlite::Connection, id: &str) -> super::Row {
        read(conn, queries::EVENT, [id]).unwrap().pop().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn the_backoff_doubles_and_stops_at_the_attempts_setting() {
        let settings = super::Settings {
            attempts: 3,
            ..super::Settings::new(std::time::Duration::from_millis(100))
        };
        let ms = |n| Some(std::time::Duration::from_millis(n));

        assert_eq!(super::backoff(settings, 0), ms(100));
        assert_eq!(super::backoff(settings, 1), ms(200));
        assert_eq!(super::backoff(settings, 2), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_key_in_the_section_replaces_its_value_and_an_absent_one_leaves_it() {
        use std::time::Duration;
        let given = super::Settings::new(Duration::from_millis(100));
        let section = super::Section {
            attempts: Some(2),
            ..super::Section::default()
        };

        let settings = section.apply(given);

        assert_eq!(settings.attempts, 2);
        assert_eq!(settings.first_wait, given.first_wait);

        let settings = super::Section::default().apply(given);
        assert_eq!(settings.attempts, given.attempts);
    }

    /// The text is what chrono's `to_rfc3339_opts(SecondsFormat::Millis, true)` wrote for these
    /// milliseconds, which rannoch stored up to 0.4.
    #[tokio::test(start_paused = true)]
    async fn a_run_at_chrono_wrote_reads_as_the_same_millisecond() {
        let store = rannoch_core::forgr::empty_store();
        for (text, millis) in [
            ("2025-11-14T06:00:00.000Z", 1_763_100_000_000),
            ("2025-11-14T06:00:00.120Z", 1_763_100_000_120),
            ("2025-11-14T06:00:00.123Z", 1_763_100_000_123),
        ] {
            let id = put(&store, None, "{}", 0);
            let update = "UPDATE _events SET run_at = ?1 WHERE id = ?2";
            store.execute(update, [text, &id]).unwrap();

            let run_at = event(&store, &id).run_at.unwrap();

            assert_eq!(run_at.as_millisecond(), millis);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_event_that_is_not_a_retry_is_its_own_root() {
        let store = rannoch_core::forgr::empty_store();
        let first = put(&store, None, "{\"in\":1}", 0);
        let done = put(&store, Some(&first), "\"made\"", 2);
        let output = put(&store, Some(&first), "{\"out\":1}", 0);

        assert_eq!(
            root(&store, event(&store, &first))
                .unwrap()
                .unwrap()
                .0
                .id
                .to_string(),
            first
        );
        assert_eq!(
            root(&store, event(&store, &output))
                .unwrap()
                .unwrap()
                .0
                .id
                .to_string(),
            output
        );
        let _ = done;
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_of_a_retry_walks_back_to_the_original() {
        let store = rannoch_core::forgr::empty_store();
        let original = put(&store, None, "{\"in\":1}", 0);
        put(&store, Some(&original), "\"failed\"", -1);
        let first = put(&store, Some(&original), "\"failed\"", 0);
        put(&store, Some(&first), "\"failed again\"", -1);
        let second = put(&store, Some(&first), "\"failed again\"", 0);

        let (found, before) = root(&store, event(&store, &second)).unwrap().unwrap();

        assert_eq!(found.id.to_string(), original);
        assert_eq!(found.data, "{\"in\":1}");
        assert_eq!(before, 2);
    }
}
