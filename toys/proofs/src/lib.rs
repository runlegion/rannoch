//! A toy, never for main: the processor base `docs/flow.md` and `docs/queue.md` describe, built on
//! the real rannoch-core, rannoch-queue, rannoch-events, rannoch-store and rannoch-settings.
//!
//! - A processor has an input struct and an output struct, an `up` and a `down`, and says whether
//!   it is a query. The app registers each under a name and a number, its `ty`.
//! - Flows are JSON documents, one per file, read at start from the folder `[flow] dir` names.
//! - The queue calls a step through [`Flows::flow`]: the step's up runs on the event's payload
//!   (on the first attempt's payload for a retry, after the step's down); its result is the next
//!   event's payload, or the last step's 2.
//! - Once a chain has used all its attempts, the queue hands it to [`Flows::spent`]: the downs run
//!   back to the first step, one event each, found from `_events` alone.
//! - An up and a down are handed, beside the payload, the id of their step's first attempt: the
//!   event's own on a first attempt, the chain's root the queue found on a retry, and on the walk
//!   back the first attempt of the step the down event's source ran. The payload does not carry it.
//! - A lane with `bypass = true` is answered through [`Ask`]: no event, no row.
//! - [`App::start_loop`] runs the same base under [`queue::Loop`], a queue that is only its loop,
//!   in place of rannoch-queue.
//! - TOY: [`App::start_warm`] keeps rannoch-graph's warm hoods current from the ontology's own
//!   writes: the ontology says what it wrote ([`wrote`]), and once each up and each down returns
//!   the base folds that into the hoods through [`Warm`]'s `rows`, over an append that writes
//!   nothing, before it sends the step's 2 or -1.

pub mod queue;

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use rannoch_core::{Append, Ask, Config, Event, LaneSettings, Rannoch, Sender, Status, Storage};
use rannoch_events::{Events, Writes};
use rannoch_graph::{Hoods, Warm};
use rannoch_queue::{Flow, Flows, Queue, Row};
use rannoch_store::{Opened, Store};
use rusqlite::{Connection, OptionalExtension};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

/// The app's `ty`. Processors are registered at run time, so any number is the app's; one with
/// no processor gets the queue's "no processor".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ty(pub u16);

impl From<Ty> for u16 {
    fn from(ty: Ty) -> u16 {
        ty.0
    }
}

impl TryFrom<u16> for Ty {
    type Error = u16;
    fn try_from(n: u16) -> Result<Self, u16> {
        Ok(Ty(n))
    }
}

/// A processor: one thing done to data, and taken back.
pub trait Processor: Send + Sync + 'static {
    /// What the payload is read into with serde before the up or the down runs.
    type Input: DeserializeOwned;
    /// What the up gives: the next event's payload, or the last step's 2.
    type Output: Serialize;

    /// Whether this processor is a query; false unless it says so.
    fn query(&self) -> bool {
        false
    }

    /// Does the step's one thing. `first` is the id of the step's first attempt: the same on the
    /// first attempt and on every retry.
    ///
    /// # Errors
    ///
    /// The reason the step failed.
    fn up(&self, input: Self::Input, first: Uuid) -> Result<Self::Output, String>;

    /// Takes back whatever of `input` the up left, whether it did nothing, half, or was already
    /// taken back. `first` is the id its up was given, before a retry and on the walk back.
    ///
    /// # Errors
    ///
    /// The reason the down failed.
    fn down(&self, input: Self::Input, first: Uuid) -> Result<(), String>;
}

/// A processor with its structs read from and written to JSON.
trait Step: Send + Sync {
    fn up(&self, payload: &Value, first: Uuid) -> Result<Value, String>;
    fn down(&self, payload: &Value, first: Uuid) -> Result<(), String>;
    fn query(&self) -> bool;
}

impl<P: Processor> Step for P {
    fn up(&self, payload: &Value, first: Uuid) -> Result<Value, String> {
        let input =
            serde_json::from_value::<P::Input>(payload.clone()).map_err(|e| e.to_string())?;
        let output = Processor::up(self, input, first)?;
        serde_json::to_value(output).map_err(|e| e.to_string())
    }

    fn down(&self, payload: &Value, first: Uuid) -> Result<(), String> {
        let input =
            serde_json::from_value::<P::Input>(payload.clone()).map_err(|e| e.to_string())?;
        Processor::down(self, input, first)
    }

    fn query(&self) -> bool {
        Processor::query(self)
    }
}

/// One registered processor.
struct Registered {
    name: String,
    ty: u16,
    step: Arc<dyn Step>,
}

/// The one list of name, number and processor.
#[derive(Default)]
pub struct Registry {
    list: Vec<Registered>,
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<(&str, u16)> = self.list.iter().map(|r| (r.name.as_str(), r.ty)).collect();
        f.debug_struct("Registry").field("list", &names).finish()
    }
}

/// Why a registration was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The name was given before.
    Name(String),
    /// The number was given before.
    Number(u16),
}

impl Registry {
    /// Registers `processor` under `name` and `ty`.
    ///
    /// # Errors
    ///
    /// A name or a number given before.
    pub fn register<P: Processor>(
        &mut self,
        name: &str,
        ty: u16,
        processor: P,
    ) -> Result<(), Refused> {
        if self.list.iter().any(|r| r.name == name) {
            return Err(Refused::Name(name.to_owned()));
        }
        if self.list.iter().any(|r| r.ty == ty) {
            return Err(Refused::Number(ty));
        }
        self.list.push(Registered {
            name: name.to_owned(),
            ty,
            step: Arc::new(processor),
        });
        Ok(())
    }

    fn by_name(&self, name: &str) -> Option<&Registered> {
        self.list.iter().find(|r| r.name == name)
    }

    fn by_ty(&self, ty: u16) -> Option<&Registered> {
        self.list.iter().find(|r| r.ty == ty)
    }
}

/// A flow document.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FlowDoc {
    name: String,
    steps: Vec<StepDoc>,
}

/// One step of a flow document.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StepDoc {
    #[serde(rename = "do")]
    processor: String,
    next: Option<Next>,
}

/// What follows a step: a processor's name, or a list of `if` entries whose last has no `if`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum Next {
    Name(String),
    Branches(Vec<Branch>),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Branch {
    #[serde(rename = "if")]
    when: Option<Map<String, Value>>,
    next: String,
}

/// The `[flow]` section of the settings.
#[derive(Debug, Deserialize)]
#[serde(default)]
struct FlowSection {
    dir: PathBuf,
}

impl Default for FlowSection {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("flows"),
        }
    }
}

/// Every flow's wiring: what follows each processor's step.
#[derive(Debug, Default)]
struct Wiring {
    after: HashMap<String, Option<Next>>,
}

impl Wiring {
    /// The name of the processor that follows `name`'s step, given its result.
    fn next(&self, name: &str, result: &Value) -> Option<&str> {
        match self.after.get(name)?.as_ref()? {
            Next::Name(next) => Some(next),
            Next::Branches(branches) => branches
                .iter()
                .find(|b| {
                    b.when
                        .as_ref()
                        .is_none_or(|when| when.iter().all(|(k, v)| result.get(k) == Some(v)))
                })
                .map(|b| b.next.as_str()),
        }
    }
}

/// Reads every `*.json` file in `dir` as one flow and checks it against `registry`.
fn read_flows(dir: &Path, registry: &Registry) -> Result<Wiring, Vec<String>> {
    let entries = fs::read_dir(dir).map_err(|e| vec![format!("{}: {e}", dir.display())])?;
    let mut files: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    let (mut wiring, mut errors) = (Wiring::default(), Vec::new());
    for file in files {
        let doc = fs::read_to_string(&file)
            .map_err(|e| e.to_string())
            .and_then(|text| serde_json::from_str::<FlowDoc>(&text).map_err(|e| e.to_string()));
        let doc = match doc {
            Ok(doc) => doc,
            Err(e) => {
                errors.push(format!("{}: {e}", file.display()));
                continue;
            }
        };
        for step in doc.steps {
            let flow = &doc.name;
            if registry.by_name(&step.processor).is_none() {
                errors.push(format!(
                    "flow {flow}: no processor named {}",
                    step.processor
                ));
            }
            if wiring.after.contains_key(&step.processor) {
                errors.push(format!(
                    "flow {flow}: {} has a place already",
                    step.processor
                ));
            }
            let names: Vec<&str> = match &step.next {
                None => Vec::new(),
                Some(Next::Name(n)) => vec![n],
                Some(Next::Branches(bs)) => {
                    let last = bs.len().saturating_sub(1);
                    for (i, b) in bs.iter().enumerate() {
                        let ok = match &b.when {
                            None => i == last,
                            Some(when) => i != last && when.len() == 1,
                        };
                        if !ok {
                            errors.push(format!(
                                "flow {flow}: {}'s entry {i} must have one if, the last none",
                                step.processor
                            ));
                        }
                    }
                    bs.iter().map(|b| b.next.as_str()).collect()
                }
            };
            for name in names {
                if registry.by_name(name).is_none() {
                    errors.push(format!("flow {flow}: no processor named {name}"));
                }
            }
            wiring.after.insert(step.processor, step.next);
        }
    }
    if errors.is_empty() {
        Ok(wiring)
    } else {
        Err(errors)
    }
}

/// Every lane with `bypass = true` lists only `ty`s of query processors.
fn check_lanes(registry: &Registry, lanes: &[LaneSettings]) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();
    for lane in lanes.iter().filter(|l| l.bypass) {
        for ty in &lane.tys {
            match registry.by_ty(*ty) {
                None => errors.push(format!(
                    "lane {} has bypass = true and lists ty {ty}, which has no processor",
                    lane.name
                )),
                Some(r) if !r.step.query() => errors.push(format!(
                    "lane {} has bypass = true and lists ty {ty}, whose processor {} is not a query",
                    lane.name, r.name
                )),
                Some(_) => {}
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// An `_events` row, as the record holds it.
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    /// Its id.
    pub id: Uuid,
    /// The event it names.
    pub source: Option<Uuid>,
    /// Its `ty`.
    pub ty: u16,
    /// Its data, parsed from its JSON text.
    pub data: Value,
    /// Its status.
    pub status: i64,
}

/// One step of a run, found in the record: its processor's `ty` and the payload its up was given.
#[derive(Debug, Clone, PartialEq)]
pub struct Ran {
    /// The processor's `ty`.
    pub ty: u16,
    /// The payload the step's up was given: its first attempt's.
    pub payload: Value,
}

/// The row `id`, if `_events` holds it.
fn record(conn: &Connection, id: Uuid) -> Result<Option<Record>, String> {
    let sql = "SELECT id, source, ty, data, status FROM _events WHERE id = ?1";
    let row = conn
        .query_row(sql, [id.to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, u16>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .optional()
        .map_err(|e| e.to_string())?;
    let Some((id, source, ty, data, status)) = row else {
        return Ok(None);
    };
    Ok(Some(Record {
        id: id.parse().map_err(|e: uuid::Error| e.to_string())?,
        source: source
            .map(|s| s.parse())
            .transpose()
            .map_err(|e: uuid::Error| e.to_string())?,
        ty,
        data: serde_json::from_str(&data).map_err(|e| e.to_string())?,
        status,
    }))
}

/// Whether the event `id` has a -1.
fn failed(conn: &Connection, id: Uuid) -> Result<bool, String> {
    let sql = "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status = -1)";
    conn.query_row(sql, [id.to_string()], |r| r.get(0))
        .map_err(|e| e.to_string())
}

/// The first attempt of the step the event `id` ran: back through each source that has a -1.
fn first_attempt(conn: &Connection, id: Uuid) -> Result<Record, String> {
    let mut at = record(conn, id)?.ok_or_else(|| format!("{id} is not in _events"))?;
    while let Some(source) = at.source {
        if !failed(conn, source)? {
            break;
        }
        at = record(conn, source)?.ok_or_else(|| format!("{source} is not in _events"))?;
    }
    Ok(at)
}

/// The step before the one the event `at` ran: the event that sent its first attempt, and the
/// payload that step's up was given; `None` at the first step.
fn step_before(conn: &Connection, at: Uuid) -> Result<Option<(Record, Value)>, String> {
    before_first(conn, &first_attempt(conn, at)?)
}

/// As [`step_before`], from the step's first attempt, already found.
fn before_first(conn: &Connection, first: &Record) -> Result<Option<(Record, Value)>, String> {
    let Some(source) = first.source else {
        return Ok(None);
    };
    let before = record(conn, source)?.ok_or_else(|| format!("{source} is not in _events"))?;
    let payload = first_attempt(conn, before.id)?.data;
    Ok(Some((before, payload)))
}

/// Every step a run ran, from the step whose -1 is `minus_one` back to the first, each with the
/// payload its up was given, found by walking `_events`' sources and reading nothing else.
///
/// # Errors
///
/// A row the walk needs that `_events` does not hold, or `minus_one` not a -1.
pub fn walk(conn: &Connection, minus_one: Uuid) -> Result<Vec<Ran>, String> {
    let bin = record(conn, minus_one)?.ok_or_else(|| format!("{minus_one} is not in _events"))?;
    let (Some(at), -1) = (bin.source, bin.status) else {
        return Err(format!("{minus_one} is not a -1"));
    };
    let first = first_attempt(conn, at)?;
    let mut ran = vec![Ran {
        ty: first.ty,
        payload: first.data,
    }];
    let mut at = at;
    while let Some((before, payload)) = step_before(conn, at)? {
        ran.push(Ran {
            ty: before.ty,
            payload,
        });
        at = before.id;
    }
    Ok(ran)
}

/// The payload a down event holds: an object whose one field is `down`.
fn down_of(data: &Value) -> Option<&Value> {
    data.as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("down"))
}

fn send(sender: &Sender<Ty, Value>, event: Event<Ty, Value>) {
    if let Err(e) = sender.send(event) {
        log::error!("the base could not send: {e}");
    }
}

/// An event at status 0 of `ty`, with `source`.
fn added(source: Uuid, ty: u16, data: Value) -> Event<Ty, Value> {
    Event {
        id: Uuid::nil(),
        source: Some(source),
        ty: Ty(ty),
        data,
        run_at: None,
        status: Status::Added,
    }
}

/// A status about `about`.
fn status(sender: &Sender<Ty, Value>, about: Uuid, ty: u16, data: Value, status: Status) {
    send(
        sender,
        Event {
            status,
            ..added(about, ty, data)
        },
    );
}

thread_local! {
    /// TOY: the rows the ontology said it wrote during the up or the down running on this thread.
    static WROTE: RefCell<Vec<Value>> = const { RefCell::new(Vec::new()) };
}

/// TOY, not in the design, which does not say how the base learns what an up or a down wrote:
/// the ontology calls this once it has committed a row into `table` whose `column`, a column a
/// walk goes from, holds `node`. Once the up or the down that wrote it returns, the base folds
/// it into its warm hoods, when it has some ([`App::start_warm`]), and drops it when not. It is
/// said on the thread the up or the down runs on, which is the one the base reads it from.
pub fn wrote(table: &str, column: &str, node: &str) {
    let mut row = Map::new();
    row.insert(column.to_owned(), Value::from(node));
    let row = json!({ "store": { "table": table, "row": row } });
    WROTE.with(|w| w.borrow_mut().push(row));
}

/// TOY: an append that writes nothing. [`Warm`]'s `rows` writes the rows through its append, then
/// folds them into its hoods; over this one it only folds them, for the ontology has written them.
#[derive(Debug)]
struct Written;

impl Append<Ty, Value> for Written {
    /// Never handed a batch: the app's append is not this one.
    fn append(&self, _: &[Event<Ty, Value>]) -> Result<Vec<Event<Ty, Value>>, rannoch_core::Error> {
        Err(rannoch_core::Error::Store)
    }

    fn rows(&self, _: &[Value]) -> Result<(), rannoch_core::Error> {
        Ok(())
    }
}

/// What the base keeps for the queue's runs.
struct Inner {
    registry: Registry,
    wiring: Wiring,
    /// A connection to the store, to read the record.
    conn: Mutex<Connection>,
    /// The down runs before a retry's up; off only for the control.
    down_before_retry: bool,
    /// TOY: the warm hoods the base keeps current from what the ontology says it wrote.
    warm: Option<Warm<Written>>,
}

impl Inner {
    fn conn(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// TOY: runs `call`, an up or a down, then folds what the ontology said it wrote during it into
    /// the warm hoods, whether the call worked, failed or panicked, for its writes are committed
    /// either way. The base sends the step's 2 or -1 only after this returns; a panic goes on to
    /// the queue, which sends its -1, once the fold is done.
    fn folding<R>(&self, call: impl FnOnce() -> R) -> R {
        WROTE.with(|w| w.borrow_mut().clear());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(call));
        let wrote = WROTE.with(|w| std::mem::take(&mut *w.borrow_mut()));
        if let Some(warm) = self.warm.as_ref().filter(|_| !wrote.is_empty())
            && let Err(e) = Append::<Ty, Value>::rows(warm, &wrote)
        {
            log::error!("the fold of what an up or a down wrote failed: {e}");
        }
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    /// Sends the -1 about `event` with `why`, and gives `why` back for the queue.
    fn fail(sender: &Sender<Ty, Value>, event: &Row, why: String) -> Result<(), String> {
        status(
            sender,
            event.id,
            event.ty,
            Value::from(why.clone()),
            Status::Binned,
        );
        Err(why)
    }

    /// Runs the step for `event`, whose processor is `ty`'s.
    fn run(
        &self,
        ty: u16,
        event: &Row,
        root: &Row,
        sender: &Sender<Ty, Value>,
    ) -> Result<(), String> {
        let Some(step) = self.registry.by_ty(ty) else {
            return Self::fail(sender, event, "no processor".to_owned());
        };
        let data: Value = match serde_json::from_str(&event.data) {
            Ok(data) => data,
            Err(e) => return Self::fail(sender, event, e.to_string()),
        };
        if let Some(given) = down_of(&data) {
            self.run_down(step, event, given, sender);
            return Ok(());
        }
        // The step's first attempt: the chain's root the queue found, which is the event itself
        // when it is not a retry.
        let first = root.id;
        let retry = root.id != event.id;
        // A retry runs on its first attempt's payload.
        let payload = if retry {
            match serde_json::from_str(&root.data) {
                Ok(payload) => payload,
                Err(e) => return Self::fail(sender, event, e.to_string()),
            }
        } else {
            data
        };
        if retry
            && self.down_before_retry
            && let Err(why) = self.folding(|| step.step.down(&payload, first))
        {
            log::error!("the down before the retry {} failed: {why}", event.id);
            return Self::fail(
                sender,
                event,
                format!("the down before this retry failed: {why}"),
            );
        }
        let result = match self.folding(|| step.step.up(&payload, first)) {
            Ok(result) => result,
            Err(why) => return Self::fail(sender, event, why),
        };
        match self.wiring.next(&step.name, &result) {
            Some(next) => {
                let Some(after) = self.registry.by_name(next) else {
                    return Self::fail(sender, event, format!("no processor named {next}"));
                };
                status(sender, event.id, ty, Value::Null, Status::Processed);
                send(sender, added(event.id, after.ty, result));
            }
            None => status(sender, event.id, ty, result, Status::Processed),
        }
        Ok(())
    }

    /// Runs a down event: the step's down on the payload it holds, handed the id of the first
    /// attempt of the step its source ran, then the down for the step before, found in the
    /// record. A failed down gets a -1, is logged, and is not retried.
    fn run_down(&self, step: &Registered, event: &Row, given: &Value, sender: &Sender<Ty, Value>) {
        // The first attempt of the step this down takes back: back from the source through each
        // source with a -1. The walk back reads it anyway, to find the step before.
        let first = match event.source {
            Some(source) => {
                let found = first_attempt(&self.conn(), source);
                match found {
                    Ok(first) => Some(first),
                    Err(e) => {
                        // TOY: not in the design; the down cannot be handed its step's id.
                        let why = format!("its step's first attempt cannot be found: {e}");
                        log::error!("the down {} failed: {why}", event.id);
                        status(sender, event.id, step.ty, Value::from(why), Status::Binned);
                        return;
                    }
                }
            }
            None => None,
        };
        // TOY: a down event with no source, which the app sent itself, takes back no step the
        // record holds; the design does not say what it is handed. It gets its own id, as the
        // queue's root of an event with no source is the event.
        let id = first.as_ref().map_or(event.id, |f| f.id);
        match self.folding(|| step.step.down(given, id)) {
            Ok(()) => status(sender, event.id, step.ty, Value::Null, Status::Processed),
            Err(why) => {
                log::error!("the down of {} for {} failed: {why}", step.name, event.id);
                status(sender, event.id, step.ty, Value::from(why), Status::Binned);
            }
        }
        let Some(first) = first else {
            return;
        };
        let before = before_first(&self.conn(), &first);
        match before {
            Ok(Some((before, payload))) => {
                send(sender, event_down(before.id, before.ty, &payload));
            }
            Ok(None) => {}
            Err(e) => log::error!("the walk back from {} failed: {e}", event.id),
        }
    }

    /// The chain of `event` has used all its attempts: the down for its step, whose source is
    /// the last attempt; each down sends the next.
    fn spent(&self, event: &Row, sender: &Sender<Ty, Value>) {
        let first = first_attempt(&self.conn(), event.id);
        match first {
            Ok(first) => send(sender, event_down(event.id, event.ty, &first.data)),
            Err(e) => log::error!("the walk back from {} failed: {e}", event.id),
        }
    }
}

/// A down event for the step `source` ran, whose up was given `payload`.
fn event_down(source: Uuid, ty: u16, payload: &Value) -> Event<Ty, Value> {
    added(source, ty, json!({ "down": payload }))
}

/// The base: the app's flows for the queue, and its answers for a bypass lane.
pub struct Base {
    inner: Arc<Inner>,
    flows: HashMap<u16, Arc<Flow<Ty, Value>>>,
}

impl fmt::Debug for Base {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Base")
            .field("registry", &self.inner.registry)
            .finish_non_exhaustive()
    }
}

impl Base {
    fn new(inner: Arc<Inner>) -> Self {
        let flows = inner
            .registry
            .list
            .iter()
            .map(|r| {
                let (inner, ty) = (Arc::clone(&inner), r.ty);
                let run = move |event: &Row, root: &Row, sender: &Sender<Ty, Value>| {
                    inner.run(ty, event, root, sender)
                };
                (ty, Arc::new(Flow { run: Box::new(run) }))
            })
            .collect();
        Self { inner, flows }
    }
}

impl Flows<Ty, Value> for Base {
    fn flow(&self, ty: u16) -> Option<Arc<Flow<Ty, Value>>> {
        self.flows.get(&ty).cloned()
    }

    fn spent(&self, event: &Row, sender: &Sender<Ty, Value>) {
        self.inner.spent(event, sender);
    }
}

impl Ask<Ty, Value> for Base {
    fn ask(&self, ty: Ty, data: Value, _sender: &Sender<Ty, Value>) -> Result<Value, String> {
        let step = self
            .inner
            .registry
            .by_ty(ty.0)
            .ok_or_else(|| "no processor".to_owned())?;
        if !step.step.query() {
            return Err(format!("{} is not a query", step.name));
        }
        // TOY: an ask is no event, so no step's attempt; the design gives it no id, and the toy
        // hands the nil id.
        self.inner.folding(|| step.step.up(&data, Uuid::nil()))
    }
}

/// How the app starts the base.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// The queue's settings.
    pub queue: rannoch_queue::Settings,
    /// Whether a step's down runs before its retry's up: true, save for the control.
    pub down_before_retry: bool,
}

impl Options {
    /// The options with the down before each retry.
    #[must_use]
    pub fn new(queue: rannoch_queue::Settings) -> Self {
        Self {
            queue,
            down_before_retry: true,
        }
    }
}

/// Why the app did not start.
#[derive(Debug)]
pub enum StartError {
    /// A lane the settings give does not fit the registered processors.
    Lanes(Vec<String>),
    /// A flow document does not read, or does not fit the registered processors.
    Flows(Vec<String>),
    /// The store.
    Store(String),
    /// `Rannoch::open` refused.
    Open(rannoch_core::Error),
}

/// A connection to the migrated store at `path`.
fn ready(path: &Path) -> Result<Connection, StartError> {
    match rannoch_store::open(path, &rannoch_core::migrator()) {
        Ok(Opened::Ready(conn)) => Ok(conn),
        Ok(Opened::Pending(p)) => Err(StartError::Store(format!("pending: {p:?}"))),
        Err(e) => Err(StartError::Store(e.to_string())),
    }
}

/// The events crate's append, as rannoch is given it.
fn plain(events: Events) -> Arc<dyn Append<Ty, Value>> {
    Arc::new(events)
}

/// The queue the app runs: the built rannoch-queue, or the toy's loop.
#[derive(Debug)]
enum Running {
    Built(Queue),
    Loop(queue::Loop),
}

/// The app: rannoch over its store, the queue, and the base.
#[derive(Debug)]
pub struct App {
    rannoch: Rannoch<Ty, Value>,
    queue: Running,
}

impl App {
    /// Starts the app over the store at `db`: checks the bypass lanes against `registry`, reads
    /// the flows folder the settings name, opens rannoch and starts the queue. Called in a tokio
    /// runtime, with the settings loaded.
    ///
    /// # Errors
    ///
    /// The lanes, the flows, the store or the open.
    pub fn start(db: &Path, registry: Registry, options: Options) -> Result<Self, StartError> {
        Self::open(db, registry, options, false, None, plain)
    }

    /// TOY: as [`App::start`], with `hoods`, when given, kept current by the base: once each up
    /// and each down returns, what the ontology said it wrote during it ([`wrote`]) is folded into
    /// them by rannoch-graph's own fold, [`Warm`]'s `rows` over an append that writes nothing,
    /// before the base sends the step's 2 or -1. The app's append is the events crate's, made
    /// into the one rannoch is given by `append`, so a test can look at each batch it commits.
    ///
    /// # Errors
    ///
    /// The lanes, the flows, the store or the open.
    pub fn start_warm(
        db: &Path,
        registry: Registry,
        options: Options,
        hoods: Option<Hoods>,
        append: impl FnOnce(Events) -> Arc<dyn Append<Ty, Value>>,
    ) -> Result<Self, StartError> {
        Self::open(db, registry, options, false, hoods, append)
    }

    /// As [`App::start`], with [`queue::Loop`] in place of rannoch-queue: the same base runs each
    /// step.
    ///
    /// # Errors
    ///
    /// The lanes, the flows, the store or the open.
    pub fn start_loop(db: &Path, registry: Registry, options: Options) -> Result<Self, StartError> {
        Self::open(db, registry, options, true, None, plain)
    }

    fn open(
        db: &Path,
        registry: Registry,
        options: Options,
        lean: bool,
        hoods: Option<Hoods>,
        append: impl FnOnce(Events) -> Arc<dyn Append<Ty, Value>>,
    ) -> Result<Self, StartError> {
        check_lanes(&registry, &rannoch_core::lane_settings()).map_err(StartError::Lanes)?;
        let section: FlowSection = rannoch_settings::section("flow");
        let wiring = read_flows(&section.dir, &registry).map_err(StartError::Flows)?;
        let store = Arc::new(Store::new(db.to_owned(), rannoch_core::migrator()));
        if store
            .pending()
            .map_err(|e| StartError::Store(e.to_string()))?
        {
            store
                .apply()
                .map_err(|e| StartError::Store(e.to_string()))?;
        }
        let inner = Arc::new(Inner {
            registry,
            wiring,
            conn: Mutex::new(ready(db)?),
            down_before_retry: options.down_before_retry,
            warm: hoods.map(|hoods| Warm::new(Written, Writes::default(), hoods)),
        });
        let base = Arc::new(Base::new(inner));
        let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
        let events = Events::new(ready(db)?, signal);
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(append(events)),
            asks: Some(Arc::clone(&base) as Arc<dyn Ask<Ty, Value>>),
            settings: None,
        })
        .map_err(StartError::Open)?;
        let queue = if lean {
            let flows: Arc<dyn Flows<Ty, Value>> = base;
            let sender = rannoch.sender();
            Running::Loop(queue::Loop::start(
                db,
                wake,
                &sender,
                &flows,
                options.queue,
            )?)
        } else {
            let sender = rannoch.sender();
            Running::Built(Queue::start(ready(db)?, wake, sender, base, options.queue))
        };
        Ok(Self { rannoch, queue })
    }

    /// The toy's loop reads nothing more: each lane finishes the event it holds. Nothing for
    /// rannoch-queue.
    pub fn close(&self) {
        if let Running::Loop(lanes) = &self.queue {
            lanes.close();
        }
    }

    /// A sender for the app.
    #[must_use]
    pub fn sender(&self) -> Sender<Ty, Value> {
        self.rannoch.sender()
    }

    /// Shuts rannoch down and joins the queue: every event sent is then on disk. The toy's loop
    /// is closed and joined first, so each lane's last result is sent before rannoch shuts down.
    ///
    /// # Errors
    ///
    /// The join's.
    pub async fn stop(self) -> Result<(), String> {
        let Self { rannoch, queue } = self;
        match queue {
            Running::Built(queue) => tokio::task::spawn_blocking(move || {
                rannoch.shutdown();
                queue.join()
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string()),
            Running::Loop(lanes) => {
                lanes.close();
                lanes.join().await;
                tokio::task::spawn_blocking(move || rannoch.shutdown())
                    .await
                    .map_err(|e| e.to_string())
            }
        }
    }

    /// Shuts rannoch down under the toy's loop, as a stop in the middle of a run leaves it: what
    /// was sent is on disk, and every send from now on is refused, a step's result included.
    /// The loop, for the caller to join.
    ///
    /// # Errors
    ///
    /// The shutdown's, or an app on rannoch-queue.
    pub async fn kill(self) -> Result<queue::Loop, String> {
        let Self { rannoch, queue } = self;
        let Running::Loop(lanes) = queue else {
            return Err("kill is for the toy's loop".to_owned());
        };
        tokio::task::spawn_blocking(move || rannoch.shutdown())
            .await
            .map_err(|e| e.to_string())?;
        Ok(lanes)
    }
}
