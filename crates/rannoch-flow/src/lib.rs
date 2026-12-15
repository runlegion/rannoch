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
//! always matches an entry.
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

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rannoch_core::{Event, Sender, Status};
use rannoch_processor::Registry;
use rannoch_queue::{Flow, Flows, Row};
use serde::Deserialize;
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

/// The app's registered processors, wired by its flow files: the queue's [`Flows`].
pub struct Wired<T, D> {
    flows: HashMap<u16, Arc<Flow<T, D>>>,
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
    /// # Errors
    ///
    /// Every reason the files cannot be followed.
    pub fn read(registry: Registry<T>) -> Result<Self, Refused> {
        let section: Section = rannoch_settings::section("flow");
        let routes = routes(&section.dir, &registry).map_err(Refused)?;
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
        Ok(Self { flows })
    }
}

impl<T, D> Flows<T, D> for Wired<T, D> {
    fn flow(&self, ty: u16) -> Option<Arc<Flow<T, D>>> {
        self.flows.get(&ty).cloned()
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
