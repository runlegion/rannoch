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
//! the `Trimmed` deletes from `_events` the event of each 2, together with its status rows: the
//! rows whose source is the event and whose status is not 0. With it go the earlier attempts in
//! the event's source chain, each with its status rows: back from the event through each source
//! that has a -1, as each retry's source is the attempt before it. Each attempt is deleted when
//! its own lane has trim on. A 2 the append did not write deletes nothing, and a chain that ends
//! in a -1 has no 2 and is kept. An attempt's lane is the one the broker put it in, read from its
//! row: the scheduled lane when it has a `run_at`, else the lane its `ty` is listed in, else the
//! default lane. A delete that fails is logged, and the batch stays committed. The `Trimmed`
//! reads the lane sections when it is built, so an app loads its settings first, with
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
    /// `append`, with the event of each 2 it commits deleted, with its status rows, when the
    /// event's own lane sets `events_trim = true`.
    #[must_use]
    pub fn new(append: A) -> Self {
        let lanes = rannoch_settings::section("lane");
        Self { append, lanes }
    }

    /// Whether the lane of an event of ty `ty`, with or without a `run_at`, has trim on.
    fn trims(&self, ty: u16, run_at: bool) -> bool {
        let lane = if run_at {
            self.lanes.get("scheduled")
        } else {
            let listed = self.lanes.values().find(|lane| lane.tys.contains(&ty));
            listed.or_else(|| self.lanes.get("default"))
        };
        lane.is_some_and(|lane| lane.events_trim)
    }

    /// Deletes each event in `done` that has a 2, and the earlier attempts in its source chain,
    /// each with its status rows when its own lane has trim on, in one write.
    fn trim(&self, done: &[String]) -> Result<(), Box<dyn std::error::Error>> {
        let mut conn = Store::connection()?;
        let tx = conn.transaction()?;
        let has = |id: &str, status: i64| -> Result<bool, Box<dyn std::error::Error>> {
            Ok(tx.query_row(queries::HAS, (id, status), |r| r.get(0))?)
        };
        for id in done {
            if !has(id, 2)? {
                continue;
            }
            let mut at = Some(id.clone());
            while let Some(id) = at.take() {
                let attempt = {
                    let mut select = tx.prepare_cached(queries::ATTEMPT)?;
                    let mut rows = select.query([&id])?;
                    match rows.next()? {
                        Some(row) => Some((
                            row.get::<_, u16>(0)?,
                            row.get::<_, Option<String>>(1)?.is_some(),
                            row.get::<_, Option<String>>(2)?,
                        )),
                        None => None,
                    }
                };
                let Some((ty, run_at, source)) = attempt else {
                    break;
                };
                if self.trims(ty, run_at) {
                    tx.execute(queries::DELETE, [&id])?;
                }
                // The attempt before it is its source, when that source failed.
                at = match source {
                    Some(source) if has(&source, -1)? => Some(source),
                    _ => None,
                };
            }
        }
        tx.commit()?;
        Ok(())
    }
}

impl<T: Copy + Into<u16>, D, A: Append<T, D>> Append<T, D> for Trimmed<A> {
    fn append(&self, batch: &[Event<T, D>]) -> Result<Vec<Event<T, D>>, Error> {
        let replies = self.append.append(batch)?;
        if !self.lanes.values().any(|lane| lane.events_trim) {
            return Ok(replies);
        }
        let twos = batch.iter().filter(|e| e.status == Status::Processed);
        let done: Vec<String> = twos
            .filter_map(|e| e.source.map(|s| s.to_string()))
            .collect();
        if !done.is_empty()
            && let Err(e) = self.trim(&done)
        {
            log::error!("trim could not delete {} trimmed events: {e}", done.len());
        }
        Ok(replies)
    }
}
