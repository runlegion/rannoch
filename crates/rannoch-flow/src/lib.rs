#![warn(missing_docs)]
//! A flow is a JSON document the app keeps in its flows directory: the steps an event of one
//! type goes through, and what each step sends on.
//!
//! An app adds a flow by adding a document, and changes one by editing it. [`Flows::load`]
//! reads the directory when the app starts, so a restart is all a new or edited flow needs:
//! nothing is compiled.
//!
//! The directory is named in the app's settings file, which rannoch-settings loads:
//!
//! ```toml
//! [flow]
//! dir = "flows"
//! ```
//!
//! `flows` is the default. A path that is not absolute is taken from the directory the app
//! runs in.
//!
//! # The document
//!
//! ```json
//! {"name": "order", "ty": 1, "takes": {"order": "number"},
//!  "steps": [
//!    {"do": "accept"},
//!    {"do": "pay", "next": {"branch": {"on": "paid",
//!       "cases": [{"when": true, "next": {"ty": 2, "shape": {"order": "$order"}}}],
//!       "else": {"ty": 3}}}}]}
//! ```
//!
//! - `name`: what the app calls the flow.
//! - `ty`: the type of the events it is for. One type has one flow.
//! - `takes`: the fields its first event's data holds, each with its type. Kept, not yet checked.
//! - `steps`: in order. A step's `do` names the processor that runs it, one of those the app
//!   hands [`Flows::load`]. A flow with no steps keeps its events and does nothing more.
//! - `next`: an event the step sends on to another flow, by that flow's `ty`. Its data is the
//!   `shape`, where `"$field"` reads that field of the step's data, or all of the data when
//!   there is no `shape`.
//! - `branch`: a `next` chosen by the value of the field `on`: the `next` of the first case
//!   whose `when` equals it, or else the branch's `else`, when it has one.
//!
//! # A bypass lane
//!
//! A lane with `bypass = true` in the settings file lists the `ty`s that are answered at once:
//!
//! ```toml
//! [lane.reads]
//! tys = [9]
//! bypass = true
//! ```
//!
//! The app asks with [`Flows::query`]. The flow for that `ty` runs right then, its steps one
//! after another, and its data goes back to the caller. Nothing of it is an event: no id, no
//! status and no retry. Every step of such a flow is a query processor, one whose
//! [`Processor::query`] says so, and none has a `next`; the load refuses a flow that breaks
//! either rule.
//!
//! # One event, one step
//!
//! Every event of a flow has the flow's type, and where the flow is rides in the event's
//! payload as its `step`: the step's number, counting from 1. A flow's first event has none
//! and runs the first step. The payload's format is documented on [`rannoch_processor`].
//!
//! For each event the flow runs that one step's processor on the data and adds the result to
//! the data. It then gives the events to send, each with this event as its source: the event
//! for the step that follows, when there is one, and the step's `next`, when it has one. The
//! flow keeps nothing between events; what its steps leave in `_events` is its record.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rannoch_core::{Event, Status};
use rannoch_processor::{Data, Failure, Payload, Processor, emit, state};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

/// The app's processors, each under the name a step's `do` calls it by.
pub type Processors = HashMap<String, Arc<dyn Processor>>;

/// The `[flow]` section of the app's settings file.
#[derive(Debug, Deserialize)]
#[serde(default)]
struct Settings {
    /// The app's flows directory.
    dir: PathBuf,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("flows"),
        }
    }
}

/// One `[lane.<name>]` section of the app's settings file, as far as a flow needs it.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Lane {
    /// The `ty`s whose events go to the lane.
    tys: Vec<u16>,
    /// Whether the lane's `ty`s are answered at once, with no event.
    bypass: bool,
}

/// A flow document.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Doc {
    name: String,
    ty: u16,
    #[serde(default)]
    #[allow(dead_code)] // kept for the check of a first event's data, which is not written
    takes: Data,
    steps: Vec<StepDoc>,
}

/// A step of a flow document.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StepDoc {
    r#do: String,
    next: Option<NextDoc>,
}

/// What a step sends on.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum NextDoc {
    /// A next chosen by a field's value.
    Branch { branch: BranchDoc },
    /// An event to another flow.
    To(ToDoc),
}

/// An event to the flow of one `ty`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ToDoc {
    ty: u16,
    shape: Option<Data>,
}

/// A branch on the value of one field.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BranchDoc {
    on: String,
    cases: Vec<CaseDoc>,
    r#else: Option<Box<NextDoc>>,
}

/// One case of a branch.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CaseDoc {
    when: Value,
    next: NextDoc,
}

impl NextDoc {
    /// Every `ty` this next can send to.
    fn tys(&self) -> Vec<u16> {
        match self {
            Self::To(to) => vec![to.ty],
            Self::Branch { branch } => branch
                .cases
                .iter()
                .map(|case| &case.next)
                .chain(branch.r#else.as_deref())
                .flat_map(Self::tys)
                .collect(),
        }
    }

    /// The event to send for this data, or none when no case of a branch matches.
    fn of(&self, data: &Data) -> Option<&ToDoc> {
        match self {
            Self::To(to) => Some(to),
            Self::Branch { branch } => {
                let value = data.get(&branch.on).unwrap_or(&Value::Null);
                branch
                    .cases
                    .iter()
                    .find(|case| case.when == *value)
                    .map(|case| &case.next)
                    .or(branch.r#else.as_deref())
                    .and_then(|next| next.of(data))
            }
        }
    }
}

/// A step, with the processor its `do` names.
struct Step {
    processor: Arc<dyn Processor>,
    next: Option<NextDoc>,
}

/// One flow, as its document says.
struct Flow {
    name: String,
    steps: Vec<Step>,
    /// Whether the flow's `ty` is in a bypass lane.
    bypass: bool,
}

/// An app's flows, read from its flows directory, each found by the type of its events.
pub struct Flows<T> {
    flows: HashMap<T, Flow>,
}

impl<T> fmt::Debug for Flows<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<&str> = self.flows.values().map(|flow| flow.name.as_str()).collect();
        names.sort_unstable();
        f.debug_struct("Flows").field("flows", &names).finish()
    }
}

impl<T: Copy + Eq + Hash + TryFrom<u16>> Flows<T> {
    /// Reads the app's flows directory, the `dir` of the settings file's `[flow]` section, with
    /// `processors` for the steps.
    ///
    /// The app calls this when it starts, after its settings are loaded. A document added or
    /// edited since the last start is read here like any other.
    ///
    /// # Errors
    ///
    /// As [`Flows::read`].
    pub fn load(processors: &Processors) -> Result<Self, String> {
        let settings: Settings = rannoch_settings::section("flow");
        Self::read(&settings.dir, processors)
    }

    /// Reads every `.json` document in `dir` as a flow, with `processors` for its steps.
    ///
    /// # Errors
    ///
    /// Everything wrong with the directory, one line each, naming the document: it cannot be
    /// read, it is not a flow document, its `ty` or a next's `ty` is not one of the app's, two
    /// documents are for one `ty`, a step's `do` names no processor, or a flow whose `ty` is in
    /// a bypass lane has a step that is not a query or that has a `next`.
    pub fn read(dir: &Path, processors: &Processors) -> Result<Self, String> {
        let mut paths: Vec<_> = std::fs::read_dir(dir)
            .map_err(|error| format!("{}: {error}", dir.display()))?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .collect();
        paths.sort();
        let lanes: HashMap<String, Lane> = rannoch_settings::section("lane");
        let bypassed = |ty: u16| {
            lanes
                .values()
                .any(|lane| lane.bypass && lane.tys.contains(&ty))
        };

        let mut flows = HashMap::new();
        let mut wrong = Vec::new();
        for path in paths {
            let file = path.display();
            let doc = std::fs::read_to_string(&path)
                .map_err(|error| error.to_string())
                .and_then(|text| {
                    serde_json::from_str::<Doc>(&text).map_err(|error| error.to_string())
                });
            let doc = match doc {
                Ok(doc) => doc,
                Err(error) => {
                    wrong.push(format!("{file}: {error}"));
                    continue;
                }
            };
            let Ok(ty) = T::try_from(doc.ty) else {
                wrong.push(format!("{file}: ty {} is not the app's", doc.ty));
                continue;
            };
            let bypass = bypassed(doc.ty);
            let mut steps = Vec::new();
            for step in doc.steps {
                if bypass && step.next.is_some() {
                    wrong.push(format!(
                        "{file}: ty {} is in a bypass lane, and {} has a next",
                        doc.ty, step.r#do
                    ));
                }
                for next in step.next.iter().flat_map(NextDoc::tys) {
                    if T::try_from(next).is_err() {
                        wrong.push(format!("{file}: a next's ty {next} is not the app's"));
                    }
                }
                match processors.get(&step.r#do) {
                    Some(processor) => {
                        if bypass && !processor.query() {
                            wrong.push(format!(
                                "{file}: ty {} is in a bypass lane, and {} is not a query",
                                doc.ty, step.r#do
                            ));
                        }
                        steps.push(Step {
                            processor: Arc::clone(processor),
                            next: step.next,
                        });
                    }
                    None => wrong.push(format!("{file}: no processor is named {}", step.r#do)),
                }
            }
            let flow = Flow {
                name: doc.name,
                steps,
                bypass,
            };
            if flows.insert(ty, flow).is_some() {
                wrong.push(format!(
                    "{file}: another document is for ty {}: one type, one flow",
                    doc.ty
                ));
            }
        }
        if wrong.is_empty() {
            Ok(Self { flows })
        } else {
            Err(wrong.join("\n"))
        }
    }

    /// Runs the step this event is for, in the flow its type names, and gives the events to
    /// send, each with this event as its source.
    ///
    /// The events are, in order: the one for the step that follows in this flow, its payload
    /// holding that step's number and the data with this step's result added; and the step's
    /// `next`, the first event of another flow. A flow's last step with no `next` gives none,
    /// and the flow ends there.
    ///
    /// # Errors
    ///
    /// The [`Failure`] for the event's -1: no flow is for the event's type, the payload is out
    /// of format or names a step the flow does not have, the step's processor failed, or a
    /// `shape` reads a field the data does not hold.
    pub fn run(&self, event: &Event<T, String>) -> Result<Vec<Event<T, String>>, Failure> {
        let fail = |step: &Option<String>, reason: String| Failure {
            step: step.clone(),
            reason,
        };
        let Payload { step: at, data } =
            state(&event.data).map_err(|reason| fail(&None, reason))?;
        let Some(flow) = self.flows.get(&event.ty) else {
            return Err(fail(&at, "no flow is for this event's type".to_owned()));
        };
        if flow.bypass {
            let reason = format!("{} is in a bypass lane: it is asked, not sent", flow.name);
            return Err(fail(&at, reason));
        }
        let number = match &at {
            None => 1,
            Some(text) => text
                .parse::<usize>()
                .ok()
                .filter(|number| (1..=flow.steps.len()).contains(number))
                .ok_or_else(|| fail(&at, format!("{} has no step {text}", flow.name)))?,
        };
        let Some(step) = flow.steps.get(number - 1) else {
            return Ok(Vec::new()); // a flow with no steps keeps its events and does no more
        };
        let at = Some(number.to_string());
        let result = step
            .processor
            .run(&data)
            .map_err(|reason| fail(&at, reason))?;
        let data = emit(data, result);

        let send = |ty, step, data| Event {
            id: Uuid::nil(), // rannoch sets the id at accept
            source: Some(event.id),
            ty,
            data: Payload { step, data }.json(),
            run_at: None,
            status: Status::Added,
        };
        let mut events = Vec::new();
        if number < flow.steps.len() {
            let following = Some((number + 1).to_string());
            events.push(send(event.ty, following, data.clone()));
        }
        if let Some(to) = step.next.as_ref().and_then(|next| next.of(&data)) {
            let ty = T::try_from(to.ty)
                .map_err(|_| fail(&at, format!("ty {} is not the app's", to.ty)))?;
            let shaped = match &to.shape {
                None => data,
                Some(shape) => shaped(shape, &data).map_err(|reason| fail(&at, reason))?,
            };
            events.push(send(ty, None, shaped));
        }
        Ok(events)
    }
}

impl<T: Eq + Hash> Flows<T> {
    /// Answers a query at once: runs every step of the flow for `ty` on `data`, one after
    /// another, each step's result added to the data, and gives the data back.
    ///
    /// Nothing is sent and nothing is kept: a query is not an event.
    ///
    /// # Errors
    ///
    /// The [`Failure`], for the caller: no flow is for `ty`, its `ty` is not in a bypass lane,
    /// or a step failed.
    pub fn query(&self, ty: &T, mut data: Data) -> Result<Data, Failure> {
        let fail = |step: Option<usize>, reason: String| Failure {
            step: step.map(|number| number.to_string()),
            reason,
        };
        let Some(flow) = self.flows.get(ty) else {
            return Err(fail(None, "no flow is for this type".to_owned()));
        };
        if !flow.bypass {
            let reason = format!(
                "{} is not in a bypass lane: it is sent, not asked",
                flow.name
            );
            return Err(fail(None, reason));
        }
        for (at, step) in flow.steps.iter().enumerate() {
            let result = step
                .processor
                .run(&data)
                .map_err(|reason| fail(Some(at + 1), reason))?;
            data = emit(data, result);
        }
        Ok(data)
    }
}

/// The data a `shape` gives: each `"$field"` replaced by that field of `data`.
fn shaped(shape: &Data, data: &Data) -> Result<Data, String> {
    shape
        .iter()
        .map(|(key, value)| {
            let value = match value.as_str().and_then(|text| text.strip_prefix('$')) {
                None => value.clone(),
                Some(field) => data.get(field).cloned().ok_or_else(|| {
                    format!("the shape reads {field}, which the data does not hold")
                })?,
            };
            Ok((key.clone(), value))
        })
        .collect()
}
