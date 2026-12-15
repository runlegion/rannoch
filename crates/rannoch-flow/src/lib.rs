#![warn(missing_docs)]
//! Flow files: how the app wires the processors it registered with rannoch-processor, read at
//! start, so the wiring changes with a restart and no build.
//!
//! # A flow file
//!
//! Each file in the folder the settings' `[flow] dir` names holds one flow; the folder is `flows`
//! by default, and a path that is not absolute is taken from the folder the app runs in:
//!
//! ```json
//! { "name": "intake",
//!   "steps": [
//!     { "do": "read", "next": "check" },
//!     { "do": "check", "next": [
//!       { "if": { "ok": true }, "next": "accept" },
//!       { "next": "reject" }
//!     ] },
//!     { "do": "accept" },
//!     { "do": "reject" }
//!   ] }
//! ```
//!
//! A step's `do` names a registered processor. Its `next`, absent, makes the step the end; a name
//! is the processor that follows; a list holds `if` entries, the last with no `if`. An entry's
//! `if` names one top-level field of the step's result and a value; it matches when the field
//! equals the value, and the first match wins. A flow file names no `ty` and no time, no path
//! into a nested field and no operator.
//!
//! [`Wired::read`] refuses the files at start, with every reason, when the folder or a file does
//! not read; when a `do` or a `next` names a processor that is not registered; when a processor
//! is named in two steps, in one file or in two, for a processor has one place; and when a `next`
//! list is empty, or an entry but the last has no `if`, or the last has one, so a step's result
//! always matches an entry. A query's flow has no `next` and no `if`, so it refuses a flow with a
//! `next` that names a query processor, in a `do` or a `next`; and it refuses a query lane, a
//! `[lane.<name>]` section with `bypass = true`, that lists a `ty` whose processor is not a query.
//!
//! # A query
//!
//! [`Wired`] is also rannoch-core's [`Ask`]: a query of a `ty` a query lane lists runs that
//! processor's up on the query's data, handed the nil id, for a query has none, and the app gets
//! its result. Data that does not read into the processor's input gets serde's message, and the up
//! is not run; an up that fails gives its failure, and one that panics `the run panicked: ` and
//! its message. A query sends no event and stores nothing.
//!
//! # A run
//!
//! The queue calls a step, which is a processor; nothing runs a flow. [`Wired`] is the queue's
//! [`Flows`]: an event whose `ty` is a registered processor's runs that processor's up on the
//! payload of the step's first attempt, handed that attempt's id: the event's own on a first
//! attempt, the root the queue found on a retry. When a `next` follows the step, the step's 2
//! carries nothing, and an event for the processor that follows is sent with the step's result
//! as its payload and nothing else, and the step's event as its source; it goes on the lane that
//! lists its `ty`. When nothing follows, the step's 2 carries its result. A payload that does not
//! read into the processor's input, and an up that fails, give the event a -1 whose data is the
//! reason, and nothing follows; the queue retries it while its chain has attempts left.
//!
//! The 2 is sent before the event that follows. That event is lost as any event on a heap is when
//! the process dies before its batch commits: the step keeps its 2, nothing follows it, and the
//! record shows where the run stopped.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rannoch_core::{Ask, Event, LaneSettings, Sender, Status};
use rannoch_processor::Registry;
use rannoch_queue::{Flow, Flows, Row};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

/// The `[flow]` section of the app's settings.
#[derive(Debug, Deserialize)]
#[serde(default)]
struct Section {
    /// The folder of the flow files.
    dir: PathBuf,
}

impl Default for Section {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("flows"),
        }
    }
}

/// A flow file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    name: String,
    steps: Vec<Step>,
}

/// One step of a flow file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    #[serde(rename = "do")]
    processor: String,
    #[serde(default)]
    next: Option<Next>,
}

/// What follows a step: a processor's name, or a list of entries.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Next {
    Name(String),
    List(Vec<Entry>),
}

/// One entry of a `next` list.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    #[serde(rename = "if", default)]
    when: Option<Map<String, Value>>,
    next: String,
}

/// What follows one step: each entry's test, a top-level field of the result and its value, or
/// none for the last entry; with the `ty` of the processor that follows. Empty at the end.
type Route<T> = Vec<(Option<(String, Value)>, T)>;

/// The registry and the route after each step, by its processor's number, which every flow and
/// every query share.
type Shared<T> = Arc<(Registry<T>, HashMap<u16, Route<T>>)>;

/// Why the flow files were refused at start: every reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused(pub Vec<String>);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join("\n"))
    }
}

impl std::error::Error for Refused {}

/// The `ty` of the processor registered as `name` in the flow `flow`; when there is none, the
/// reason goes on `errors`.
fn named<T: Copy + Into<u16>>(
    registry: &Registry<T>,
    flow: &str,
    name: &str,
    errors: &mut Vec<String>,
) -> Option<T> {
    let ty = registry.ty(name);
    if ty.is_none() {
        errors.push(format!("flow {flow}: no processor named {name}"));
    }
    ty
}

/// The route after `step` of the flow `flow`; each reason it cannot be followed goes on `errors`.
fn route<T: Copy + Into<u16>>(
    registry: &Registry<T>,
    flow: &str,
    step: &Step,
    errors: &mut Vec<String>,
) -> Route<T> {
    let entries: Vec<(Option<(String, Value)>, &str)> = match &step.next {
        None => Vec::new(),
        Some(Next::Name(name)) => vec![(None, name.as_str())],
        Some(Next::List(list)) => {
            let at = &step.processor;
            if list.is_empty() {
                errors.push(format!("flow {flow}: {at}'s next list is empty"));
            }
            let end = list.len().saturating_sub(1);
            let mut entries = Vec::new();
            for (i, entry) in list.iter().enumerate() {
                let fits = match &entry.when {
                    None => i == end,
                    Some(when) => i != end && when.len() == 1,
                };
                if !fits {
                    errors.push(format!(
                        "flow {flow}: {at}'s entry {i} must have one if, the last none"
                    ));
                }
                let test = entry.when.iter().flatten().next();
                let test = test.map(|(field, value)| (field.clone(), value.clone()));
                entries.push((test, entry.next.as_str()));
            }
            entries
        }
    };
    let mut route = Vec::new();
    for (test, name) in entries {
        if let Some(ty) = named(registry, flow, name, errors) {
            route.push((test, ty));
        }
    }
    route
}

/// Each reason a query lane of `lanes`, one with `bypass = true`, lists a `ty` whose processor in
/// `registry` is not a query.
fn query_lanes<T: Copy + Into<u16>>(registry: &Registry<T>, lanes: &[LaneSettings]) -> Vec<String> {
    let mut errors = Vec::new();
    for lane in lanes.iter().filter(|lane| lane.bypass) {
        for &ty in &lane.tys {
            if registry.query(ty) == Some(false) {
                errors.push(format!(
                    "lane {} has bypass = true and lists ty {ty}, whose processor is not a query",
                    lane.name
                ));
            }
        }
    }
    errors
}

/// A query's flow has no `next` and no `if`: when `doc` has a `next`, each query processor it
/// names, in a `do` or a `next`, puts a reason on `errors`.
fn query_flow<T: Copy + Into<u16>>(
    registry: &Registry<T>,
    doc: &Document,
    errors: &mut Vec<String>,
) {
    if doc.steps.iter().all(|step| step.next.is_none()) {
        return;
    }
    let mut names = BTreeSet::new();
    for step in &doc.steps {
        names.insert(step.processor.as_str());
        match &step.next {
            None => {}
            Some(Next::Name(name)) => {
                names.insert(name.as_str());
            }
            Some(Next::List(list)) => names.extend(list.iter().map(|entry| entry.next.as_str())),
        }
    }
    for name in names {
        let ty = registry.ty(name);
        if ty.is_some_and(|ty| registry.query(ty.into()) == Some(true)) {
            let flow = &doc.name;
            errors.push(format!(
                "flow {flow}: {name} is a query, and a query's flow has no next and no if"
            ));
        }
    }
}

/// Every file in `dir`, each read as one flow and checked against `registry`: the route after
/// each step, by its processor's number; or every reason the files cannot be followed.
fn routes<T: Copy + Into<u16>>(
    dir: &Path,
    registry: &Registry<T>,
) -> Result<HashMap<u16, Route<T>>, Vec<String>> {
    let unread = |e: std::io::Error| vec![format!("{}: {e}", dir.display())];
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(unread)? {
        let path = entry.map_err(unread)?.path();
        if path.is_file() {
            files.push(path);
        }
    }
    files.sort();
    let (mut routes, mut placed, mut errors) = (HashMap::new(), HashSet::new(), Vec::new());
    for file in files {
        let text = fs::read_to_string(&file).map_err(|e| e.to_string());
        let doc =
            text.and_then(|t| serde_json::from_str::<Document>(&t).map_err(|e| e.to_string()));
        let doc = match doc {
            Ok(doc) => doc,
            Err(e) => {
                errors.push(format!("{}: {e}", file.display()));
                continue;
            }
        };
        let flow = &doc.name;
        for step in &doc.steps {
            let at = named(registry, flow, &step.processor, &mut errors);
            if !placed.insert(step.processor.clone()) {
                errors.push(format!(
                    "flow {flow}: {} has a place already",
                    step.processor
                ));
            }
            let route = route(registry, flow, step, &mut errors);
            if let Some(ty) = at {
                routes.insert(ty.into(), route);
            }
        }
        query_flow(registry, &doc, &mut errors);
    }
    if errors.is_empty() {
        Ok(routes)
    } else {
        Err(errors)
    }
}

/// The `ty` of the processor that follows a step whose result is `result`: the first entry whose
/// field equals its value, or the last, which has no test; none at the end.
fn follows<T: Copy>(route: &Route<T>, result: &Value) -> Option<T> {
    let fits = |test: &Option<(String, Value)>| {
        test.as_ref()
            .is_none_or(|(field, value)| result.get(field) == Some(value))
    };
    route.iter().find(|(test, _)| fits(test)).map(|(_, ty)| *ty)
}

/// Sends an event about `source`: at status 0 one that follows it, or one of its statuses.
fn send<T: PartialEq, D: From<Value>>(
    sender: &Sender<T, D>,
    source: Uuid,
    ty: T,
    data: Value,
    status: Status,
) {
    let event = Event {
        id: Uuid::nil(),
        source: Some(source),
        ty,
        data: D::from(data),
        run_at: None,
        status,
    };
    if let Err(e) = sender.send(event) {
        log::error!("a step could not send about {source}: {e}");
    }
}

/// Runs the step for `event`, whose processor's `ty` is `ty`: its up on the payload of `root`, the
/// step's first attempt, handed `root`'s id. Its result is the payload of the event that follows,
/// after a 2 that carries nothing, or else its 2's data.
fn step<T, D>(
    registry: &Registry<T>,
    route: Option<&Route<T>>,
    ty: T,
    (event, root): (&Row, &Row),
    sender: &Sender<T, D>,
) -> Result<(), String>
where
    T: Copy + PartialEq + Into<u16>,
    D: From<Value>,
{
    let result = match registry.up(ty.into(), &root.data, root.id) {
        Ok(result) => result,
        Err(why) => {
            send(
                sender,
                event.id,
                ty,
                Value::from(why.clone()),
                Status::Binned,
            );
            return Err(why);
        }
    };
    match route.and_then(|route| follows(route, &result)) {
        Some(next) => {
            send(sender, event.id, ty, Value::Null, Status::Processed);
            send(sender, event.id, next, result, Status::Added);
        }
        None => send(sender, event.id, ty, result, Status::Processed),
    }
    Ok(())
}

/// The app's registered processors, wired by its flow files: the queue's [`Flows`], and the
/// [`Ask`] that answers the app's queries.
pub struct Wired<T, D> {
    flows: HashMap<u16, Arc<Flow<T, D>>>,
    wired: Shared<T>,
}

impl<T, D> fmt::Debug for Wired<T, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wired").finish_non_exhaustive()
    }
}

impl<T, D> Wired<T, D>
where
    T: Copy + PartialEq + Into<u16> + Send + Sync + 'static,
    D: From<Value> + 'static,
{
    /// Reads every flow file in the folder the settings' `[flow] dir` names and wires
    /// `registry`'s processors by them, so the queue runs each registered processor's events.
    ///
    /// The app loads its settings file with `rannoch_settings::load` before it calls this, for
    /// this reads `[flow] dir` and the lanes: called before the settings are loaded, it sees the
    /// default folder and no query lane, so it checks no lane.
    ///
    /// # Errors
    ///
    /// Every reason the files cannot be followed, and every `ty` a query lane of the settings
    /// lists whose processor is not a query.
    pub fn read(registry: Registry<T>) -> Result<Self, Refused> {
        let section: Section = rannoch_settings::section("flow");
        let mut errors = query_lanes(&registry, &rannoch_core::lane_settings());
        let routes = routes(&section.dir, &registry).unwrap_or_else(|more| {
            errors.extend(more);
            HashMap::new()
        });
        if !errors.is_empty() {
            return Err(Refused(errors));
        }
        let wired = Arc::new((registry, routes));
        let flows = wired.0.tys().map(|ty| {
            let wired = Arc::clone(&wired);
            let run = move |event: &Row, root: &Row, sender: &Sender<T, D>| {
                let (registry, routes) = &*wired;
                step(registry, routes.get(&ty.into()), ty, (event, root), sender)
            };
            let flow: Arc<Flow<T, D>> = Arc::new(Flow { run: Box::new(run) });
            (ty.into(), flow)
        });
        let flows = flows.collect();
        Ok(Self { flows, wired })
    }
}

impl<T: Send + Sync, D> Flows<T, D> for Wired<T, D> {
    fn flow(&self, ty: u16) -> Option<Arc<Flow<T, D>>> {
        self.flows.get(&ty).cloned()
    }
}

impl<T, D> Ask<T, D> for Wired<T, D>
where
    T: Copy + Into<u16> + Send + Sync,
    D: Serialize + From<Value>,
{
    /// Answers the query with the up of the processor numbered `ty` on `data`, handed the nil id,
    /// for a query has none; it sends and stores nothing.
    fn ask(&self, ty: T, data: D, _: &Sender<T, D>) -> Result<D, String> {
        let payload = serde_json::to_string(&data).map_err(|e| e.to_string())?;
        let (registry, _) = &*self.wired;
        let up = || registry.up(ty.into(), &payload, Uuid::nil());
        match panic::catch_unwind(AssertUnwindSafe(up)) {
            Ok(answer) => answer.map(D::from),
            Err(panicked) => {
                let what = panicked.downcast_ref::<String>().map(String::as_str);
                let what = what.or_else(|| panicked.downcast_ref::<&str>().copied());
                Err(format!("the run panicked: {}", what.unwrap_or_default()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::follows;

    #[tokio::test(start_paused = true)]
    async fn the_first_entry_whose_field_equals_its_value_wins_and_the_last_takes_the_rest() {
        let ok = Some(("ok".to_owned(), json!(true)));
        let route = vec![(ok, 12_u16), (None, 13)];

        assert_eq!(
            follows(&route, &json!({ "ok": true, "text": "a" })),
            Some(12)
        );
        assert_eq!(follows(&route, &json!({ "ok": false })), Some(13));
        assert_eq!(follows(&route, &json!({ "ok": "true" })), Some(13));
        assert_eq!(follows(&route, &json!(5)), Some(13));
        assert_eq!(follows::<u16>(&Vec::new(), &json!({})), None);
    }
}
