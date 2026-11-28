#![warn(missing_docs)]
//! A step, `trim`, that deletes the processed events in `_events` older than its options say. An
//! app calls it from a flow it sets up; its options are `{"older_than_ms": n}`, the app's
//! choice, and it deletes each event whose v7 id was made more than n milliseconds before the
//! step runs and that has a 2, together with its status rows: the rows whose source is the
//! event and whose status is not 0. It leaves every event with no 2, and its status rows:
//!
//! ```json
//! {"do": "trim", "with": {"trim": {"older_than_ms": 86400000}}}
//! ```
//!
//! The app adds [`SIGNATURES`] to the signatures its `build.rs` hands `compile`, and
//! [`actions`] to the actions it hands `Processor::new`; neither takes an argument. The step
//! reaches the one store through [`Store::connection`]. It gives nothing.
//!
//! The step fails, with `trim: ` and the reason, when `older_than_ms` is not a whole number of
//! milliseconds, or when the store cannot be reached or the delete fails.
//!
//! # Trimmed lanes
//!
//! Each lane turns trim on with `events_trim = true` in its `[lane.<name>]` section; a lane with
//! no setting has trim off. An app opts in by wrapping its append in a [`Trimmed`] and putting
//! that in rannoch's `Config` as its append, as in `Trimmed::new(Events::new(conn, signal))`.
//! After the append it wraps commits a batch, so each 2 of the batch and its rows are durable,
//! the `Trimmed` deletes from `_events` the event of each 2 whose lane has trim on, together with
//! its status rows: the rows whose source is the event and whose status is not 0. A 2 the append
//! did not write deletes nothing. An event's lane is the one the broker puts it in: the
//! scheduled lane when it has a `run_at`, else the lane its `ty` is listed in, else the default
//! lane. A delete that fails is logged, and the batch stays committed. The `Trimmed` reads the
//! lane sections when it is built, so an app loads its settings first, with
//! `rannoch_settings::load`.

mod queries;

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use rannoch_core::{Append, Error, Event, Status, clock};
use rannoch_processor::{Action, Sig};
use rannoch_store::Store;
use serde::Deserialize;
use serde_json::{Map, Value};
use uuid::Builder;

/// The step's signature; the app's build gathers it.
pub const SIGNATURES: &str = include_str!("../signatures.json");

/// The `Sig` in [`SIGNATURES`].
static SIG: LazyLock<Sig> = LazyLock::new(|| {
    let sigs: Vec<Sig> = serde_json::from_str(SIGNATURES).unwrap_or_default();
    sigs.into_iter().next().unwrap_or_default()
});

/// The step.
struct Trim;

impl Action for Trim {
    fn sig(&self) -> &Sig {
        &SIG
    }

    fn run(&self, options: &Value, _: &Map<String, Value>) -> Result<Map<String, Value>, String> {
        let fail = |e: &dyn std::fmt::Display| format!("trim: {e}");
        let n = &options["older_than_ms"];
        let n = n
            .as_u64()
            .ok_or_else(|| fail(&format!("{n} is not a whole number of ms")))?;
        let now = u64::try_from(clock::now().timestamp_millis()).map_err(|e| fail(&e))?;
        let at = now.saturating_sub(n);
        // The least v7 id of that millisecond: every id below it was made before it.
        let cutoff = Builder::from_unix_timestamp_millis(at, &[0; 10]).into_uuid();
        let conn = Store::connection().map_err(|e| fail(&e))?;
        conn.execute(queries::TRIM, [cutoff.to_string()])
            .map_err(|e| fail(&e))?;
        Ok(Map::new())
    }
}

/// The crate's one action, `trim`.
#[must_use]
pub fn actions() -> Vec<Arc<dyn Action>> {
    vec![Arc::new(Trim)]
}

/// What trim reads of one `[lane.<name>]` section of the app's settings.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Lane {
    /// The `ty` values whose events go to the lane.
    tys: Vec<u16>,
    /// Whether the lane's events are deleted once their rows are durable: off by default.
    events_trim: bool,
}

/// The app's append, with the events of each lane that has trim on deleted from `_events` once
/// the batch holding their 2 commits.
#[derive(Debug)]
pub struct Trimmed<A> {
    append: A,
    /// The `[lane.<name>]` sections, by name.
    lanes: BTreeMap<String, Lane>,
}

impl<A> Trimmed<A> {
    /// `append`, with the event of each 2 it commits deleted, with its status rows, when the 2's
    /// lane sets `events_trim = true`.
    #[must_use]
    pub fn new(append: A) -> Self {
        let lanes = rannoch_settings::section("lane");
        Self { append, lanes }
    }

    /// Whether `event`'s lane has trim on.
    fn trims<T: Copy + Into<u16>, D>(&self, event: &Event<T, D>) -> bool {
        let ty: u16 = event.ty.into();
        let lane = if event.run_at.is_some() {
            self.lanes.get("scheduled")
        } else {
            let listed = self.lanes.values().find(|lane| lane.tys.contains(&ty));
            listed.or_else(|| self.lanes.get("default"))
        };
        lane.is_some_and(|lane| lane.events_trim)
    }

    /// Deletes each event in `done` that has a 2, with its status rows, in one write.
    fn trim(done: &[String]) -> Result<(), Box<dyn std::error::Error>> {
        let mut conn = Store::connection()?;
        let tx = conn.transaction()?;
        for id in done {
            tx.execute(queries::TRIM_DONE, [id])?;
        }
        tx.commit()?;
        Ok(())
    }
}

impl<T: Copy + Into<u16>, D, A: Append<T, D>> Append<T, D> for Trimmed<A> {
    fn append(&self, batch: &[Event<T, D>]) -> Result<Vec<Event<T, D>>, Error> {
        let replies = self.append.append(batch)?;
        let twos = batch.iter().filter(|e| e.status == Status::Processed);
        let done: Vec<String> = twos
            .filter(|e| self.trims(e))
            .filter_map(|e| e.source.map(|s| s.to_string()))
            .collect();
        if !done.is_empty()
            && let Err(e) = Self::trim(&done)
        {
            log::error!("trim could not delete {} trimmed events: {e}", done.len());
        }
        Ok(replies)
    }
}
