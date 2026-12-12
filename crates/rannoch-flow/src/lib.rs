#![warn(missing_docs)]
//! A flow is an app's steps in order: the processor assigned to each, and what is next after
//! each.
//!
//! An event's type names its flow, and every event of a flow has that type. Where the flow is
//! rides in the event's payload, as its `step`; the payload's format is documented on
//! [`rannoch_processor`]. For each event the flow reads the payload, runs the processor
//! assigned to that step on the data, and adds the result to the data. That data goes out as
//! the next event, for the step the flow says is next, with this event as its source.
//!
//! A flow's first event has no step and runs the first one. The last step has no next, so
//! nothing goes out and the flow ends there. The flow keeps nothing between events: no state
//! outside the payload, no record of its own and no done. What its steps leave in `_events`,
//! each event pointing at its source, is the flow's record.
//!
//! What is next after a step is one of three things, or nothing:
//!
//! - `next`: [`Next::to`] names the step that follows.
//! - `if`: [`Next::if_else`] chooses between two nexts by a test of the data.
//! - `when`: [`Next::when`] gives what follows its `run_at`, the one way to schedule.
//!
//! # Example
//!
//! Accept an order, next take payment, next ship. One processor is assigned to all three steps.
//!
//! ```
//! use rannoch_core::{Event, Status, clock};
//! use rannoch_flow::{Flow, Next, Step};
//! use rannoch_processor::{Data, Processor, state};
//! use serde_json::json;
//!
//! #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
//! enum Ty {
//!     Order,
//! }
//!
//! /// Marks the order with what was done to it.
//! struct Mark(&'static str);
//!
//! impl Processor for Mark {
//!     fn run(&self, _: &Data) -> Result<Data, String> {
//!         Ok([(self.0.to_owned(), json!(true))].into_iter().collect())
//!     }
//! }
//!
//! # fn main() -> Result<(), String> {
//! let orders = Flow::new(
//!     Ty::Order,
//!     [
//!         Step::new("accept", Mark("accepted"), Next::to("pay")),
//!         Step::new("pay", Mark("paid"), Next::to("ship")),
//!         Step::new("ship", Mark("shipped"), Next::End),
//!     ],
//! )?;
//!
//! let order = Event {
//!     id: clock::new_id(),
//!     source: None,
//!     ty: Ty::Order,
//!     data: r#"{ "data": { "order": 7 } }"#.to_owned(),
//!     run_at: None,
//!     status: Status::Added,
//! };
//! let pay = orders.run(&order)?.ok_or("accept has a next")?;
//!
//! assert_eq!(pay.ty, Ty::Order);
//! assert_eq!(pay.source, Some(order.id));
//! let payload = state(&pay.data)?;
//! assert_eq!(payload.step.as_deref(), Some("pay"));
//! assert_eq!(payload.data.get("accepted"), Some(&json!(true)));
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

use chrono::{DateTime, Utc};
use rannoch_core::{Event, Status};
use rannoch_processor::{Data, Failure, Payload, Processor, emit, state};
use uuid::Uuid;

/// An `if`'s test of the data, with the step's result added.
pub type Test = Box<dyn Fn(&Data) -> bool + Send + Sync>;

/// A `when`'s time, read from the data, with the step's result added.
pub type Due = Box<dyn Fn(&Data) -> DateTime<Utc> + Send + Sync>;

/// What is next after a step.
pub enum Next {
    /// Nothing: the flow ends with this step.
    End,
    /// `next`: the step of this flow that follows, by its name.
    To(String),
    /// `if`: the first follows when the test holds for the data, otherwise the second.
    If(Test, Box<Next>, Box<Next>),
    /// `when`: what follows comes due at the time read from the data.
    When(Due, Box<Next>),
}

impl Next {
    /// `next`: the step named `step` follows.
    #[must_use]
    pub fn to(step: &str) -> Self {
        Self::To(step.to_owned())
    }

    /// `if`: `then` follows when `test` holds for the data, otherwise `otherwise`.
    #[must_use]
    pub fn if_else(
        test: impl Fn(&Data) -> bool + Send + Sync + 'static,
        then: Self,
        otherwise: Self,
    ) -> Self {
        Self::If(Box::new(test), Box::new(then), Box::new(otherwise))
    }

    /// `when`: `next` follows, due at the time `due` reads from the data.
    #[must_use]
    pub fn when(due: impl Fn(&Data) -> DateTime<Utc> + Send + Sync + 'static, next: Self) -> Self {
        Self::When(Box::new(due), Box::new(next))
    }

    /// The step that follows for this data and when it is due, or `None` at the flow's end.
    fn of(&self, data: &Data) -> Option<(&str, Option<DateTime<Utc>>)> {
        match self {
            Self::End => None,
            Self::To(step) => Some((step, None)),
            Self::If(test, then, otherwise) => {
                if test(data) {
                    then.of(data)
                } else {
                    otherwise.of(data)
                }
            }
            Self::When(due, next) => next.of(data).map(|(step, _)| (step, Some(due(data)))),
        }
    }

    /// Every step this can lead to.
    fn steps(&self) -> Vec<&str> {
        match self {
            Self::End => Vec::new(),
            Self::To(step) => vec![step],
            Self::If(_, then, otherwise) => [then.steps(), otherwise.steps()].concat(),
            Self::When(_, next) => next.steps(),
        }
    }
}

impl fmt::Debug for Next {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::End => f.write_str("End"),
            Self::To(step) => f.debug_tuple("To").field(step).finish(),
            Self::If(_, then, otherwise) => {
                f.debug_tuple("If").field(then).field(otherwise).finish()
            }
            Self::When(_, next) => f.debug_tuple("When").field(next).finish(),
        }
    }
}

/// One step of a flow: its name, the processor the flow assigns it, and what is next.
pub struct Step {
    name: String,
    processor: Box<dyn Processor>,
    next: Next,
}

impl Step {
    /// The step `name`: `processor` does its one thing, and `next` says what follows.
    #[must_use]
    pub fn new(name: &str, processor: impl Processor + 'static, next: Next) -> Self {
        Self {
            name: name.to_owned(),
            processor: Box::new(processor),
            next,
        }
    }
}

impl fmt::Debug for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Step")
            .field("name", &self.name)
            .field("next", &self.next)
            .finish_non_exhaustive()
    }
}

/// One of an app's flows: the type of its events, and its steps in order.
#[derive(Debug)]
pub struct Flow<T> {
    ty: T,
    steps: Vec<Step>,
}

impl<T: Copy> Flow<T> {
    /// The flow for events of type `ty`, with these steps. The first is where the flow starts.
    ///
    /// # Errors
    ///
    /// What is wrong with the steps: there are none, two have one name, or a next names a step
    /// the flow does not have.
    pub fn new(ty: T, steps: impl IntoIterator<Item = Step>) -> Result<Self, String> {
        let steps: Vec<Step> = steps.into_iter().collect();
        if steps.is_empty() {
            return Err("a flow has at least one step".to_owned());
        }
        for (at, step) in steps.iter().enumerate() {
            if steps.iter().take(at).any(|before| before.name == step.name) {
                return Err(format!("two steps are named {}", step.name));
            }
            let has = |name: &str| steps.iter().any(|step| step.name == name);
            if let Some(missing) = step.next.steps().into_iter().find(|next| !has(next)) {
                return Err(format!(
                    "the next of {} names {missing}, which is not a step of the flow",
                    step.name
                ));
            }
        }
        Ok(Self { ty, steps })
    }

    /// The type of this flow's events.
    #[must_use]
    pub fn ty(&self) -> T {
        self.ty
    }

    /// Runs the step this event is for and gives the event that follows, ready to send, or
    /// `None` when the flow ends with this step.
    ///
    /// The event that follows has this event as its source and the flow's type. Its payload
    /// names the next step and holds the data with this step's result added, and a `when` sets
    /// its `run_at`. Nothing of the run is kept.
    ///
    /// # Errors
    ///
    /// The [`Failure`] for the event's -1: the payload is out of format, the flow has no step
    /// of the name the payload gives, or the step's processor failed.
    pub fn run(&self, event: &Event<T, String>) -> Result<Option<Event<T, String>>, Failure> {
        let Payload { step: at, data } =
            state(&event.data).map_err(|reason| Failure { step: None, reason })?;
        let step = match &at {
            None => self.steps.first(),
            Some(name) => self.steps.iter().find(|step| step.name == *name),
        };
        let Some(step) = step else {
            return Err(Failure {
                step: at,
                reason: "the flow has no step of that name".to_owned(),
            });
        };
        let result = step.processor.run(&data).map_err(|reason| Failure {
            step: Some(step.name.clone()),
            reason,
        })?;
        let data = emit(data, result);
        Ok(step.next.of(&data).map(|(next, run_at)| Event {
            id: Uuid::nil(), // rannoch sets the id at accept
            source: Some(event.id),
            ty: self.ty,
            data: Payload {
                step: Some(next.to_owned()),
                data,
            }
            .json(),
            run_at,
            status: Status::Added,
        }))
    }
}

/// An app's flows, each found by the type of its events.
#[derive(Debug)]
pub struct Flows<T> {
    flows: HashMap<T, Flow<T>>,
}

impl<T: Copy + Eq + Hash + fmt::Debug> Flows<T> {
    /// These flows.
    ///
    /// # Errors
    ///
    /// Names the type that two of the flows are for: one type, one flow.
    pub fn new(flows: impl IntoIterator<Item = Flow<T>>) -> Result<Self, String> {
        let mut by_type = HashMap::new();
        for flow in flows {
            let ty = flow.ty;
            if by_type.insert(ty, flow).is_some() {
                return Err(format!("two flows are for {ty:?}: one type, one flow"));
            }
        }
        Ok(Self { flows: by_type })
    }

    /// Runs the event's step in the flow its type names, as [`Flow::run`] does.
    ///
    /// # Errors
    ///
    /// The [`Failure`] for the event's -1: the flow's own, or that no flow is for this event's
    /// type.
    pub fn run(&self, event: &Event<T, String>) -> Result<Option<Event<T, String>>, Failure> {
        match self.flows.get(&event.ty) {
            Some(flow) => flow.run(event),
            None => Err(Failure {
                step: None,
                reason: format!("no flow is for {:?}", event.ty),
            }),
        }
    }
}
