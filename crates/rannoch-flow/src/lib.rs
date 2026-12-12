#![warn(missing_docs)]
//! A flow is an app's steps and what is next after each.
//!
//! An event's type says which step it is for: one type, one step. For each event the flow finds
//! the step and runs it, and the step's result goes out as the next event the flow names, with
//! this event as its source. The last step has no next, so nothing goes out and the flow ends
//! there. The flow keeps nothing between events: no state, no record of its own and no done.
//! What its steps leave in `_events`, each event pointing at its source, is the flow's record.
//!
//! What is next after a step is one of three things, or nothing:
//!
//! - `next`: [`Next::To`] names the type of the event that follows.
//! - `if`: [`Next::if_else`] chooses between two nexts by a test of the step's result.
//! - `when`: [`Next::when`] gives what follows its `run_at`, the one way to schedule.
//!
//! # Example
//!
//! Accept an order, next take payment, next ship.
//!
//! ```
//! use rannoch_core::{Event, Status, clock};
//! use rannoch_flow::{Flow, Next, Step};
//!
//! #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
//! enum Ty {
//!     Accept,
//!     Pay,
//!     Ship,
//! }
//!
//! # fn main() -> Result<(), String> {
//! let flow = Flow::new([
//!     Step::new(Ty::Accept, |order: &String| Ok(format!("{order}, accepted")), Next::To(Ty::Pay)),
//!     Step::new(Ty::Pay, |order: &String| Ok(format!("{order}, paid")), Next::To(Ty::Ship)),
//!     Step::new(Ty::Ship, |order: &String| Ok(format!("{order}, shipped")), Next::End),
//! ])?;
//!
//! let order = Event {
//!     id: clock::new_id(),
//!     source: None,
//!     ty: Ty::Accept,
//!     data: "order 7".to_owned(),
//!     run_at: None,
//!     status: Status::Added,
//! };
//! let pay = flow.run(&order)?.ok_or("accept has a next")?;
//! assert_eq!(pay.ty, Ty::Pay);
//! assert_eq!(pay.source, Some(order.id));
//! assert_eq!(pay.data, "order 7, accepted");
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

use chrono::{DateTime, Utc};
use rannoch_core::{Event, Status};
use uuid::Uuid;

/// A step's one thing: it takes its event's data and gives the data of what follows, or the
/// reason it failed.
pub type Run<D> = Box<dyn Fn(&D) -> Result<D, String> + Send + Sync>;

/// An `if`'s test of a step's result.
pub type Test<D> = Box<dyn Fn(&D) -> bool + Send + Sync>;

/// A `when`'s time, read from a step's result.
pub type Due<D> = Box<dyn Fn(&D) -> DateTime<Utc> + Send + Sync>;

/// What is next after a step.
pub enum Next<T, D> {
    /// Nothing: the flow ends with this step.
    End,
    /// `next`: an event of this type follows.
    To(T),
    /// `if`: the first follows when the test holds for the step's result, otherwise the second.
    If(Test<D>, Box<Next<T, D>>, Box<Next<T, D>>),
    /// `when`: what follows comes due at the time read from the step's result.
    When(Due<D>, Box<Next<T, D>>),
}

impl<T, D> Next<T, D> {
    /// `if`: `then` follows when `test` holds for the step's result, otherwise `otherwise`.
    #[must_use]
    pub fn if_else(
        test: impl Fn(&D) -> bool + Send + Sync + 'static,
        then: Self,
        otherwise: Self,
    ) -> Self {
        Self::If(Box::new(test), Box::new(then), Box::new(otherwise))
    }

    /// `when`: `next` follows, due at the time `due` reads from the step's result.
    #[must_use]
    pub fn when(due: impl Fn(&D) -> DateTime<Utc> + Send + Sync + 'static, next: Self) -> Self {
        Self::When(Box::new(due), Box::new(next))
    }
}

impl<T: Copy, D> Next<T, D> {
    /// The type and due time of what follows this result, or `None` at the flow's end.
    fn of(&self, result: &D) -> Option<(T, Option<DateTime<Utc>>)> {
        match self {
            Self::End => None,
            Self::To(ty) => Some((*ty, None)),
            Self::If(test, then, otherwise) => {
                if test(result) {
                    then.of(result)
                } else {
                    otherwise.of(result)
                }
            }
            Self::When(due, next) => next.of(result).map(|(ty, _)| (ty, Some(due(result)))),
        }
    }
}

impl<T: fmt::Debug, D> fmt::Debug for Next<T, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::End => f.write_str("End"),
            Self::To(ty) => f.debug_tuple("To").field(ty).finish(),
            Self::If(_, then, otherwise) => {
                f.debug_tuple("If").field(then).field(otherwise).finish()
            }
            Self::When(_, next) => f.debug_tuple("When").field(next).finish(),
        }
    }
}

/// One step of a flow: the type of the events it is for, its one thing, and what is next.
pub struct Step<T, D> {
    ty: T,
    run: Run<D>,
    next: Next<T, D>,
}

impl<T, D> Step<T, D> {
    /// The step for events of `ty`: `run` does its one thing, and `next` says what follows.
    #[must_use]
    pub fn new(
        ty: T,
        run: impl Fn(&D) -> Result<D, String> + Send + Sync + 'static,
        next: Next<T, D>,
    ) -> Self {
        Self {
            ty,
            run: Box::new(run),
            next,
        }
    }
}

impl<T: fmt::Debug, D> fmt::Debug for Step<T, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Step")
            .field("ty", &self.ty)
            .field("next", &self.next)
            .finish_non_exhaustive()
    }
}

/// An app's flow: its steps, each found by the type of the events it is for.
pub struct Flow<T, D> {
    steps: HashMap<T, Step<T, D>>,
}

impl<T: Copy + Eq + Hash + fmt::Debug, D> Flow<T, D> {
    /// A flow of these steps.
    ///
    /// # Errors
    ///
    /// Names the type that two of the steps are for: one type, one step.
    pub fn new(steps: impl IntoIterator<Item = Step<T, D>>) -> Result<Self, String> {
        let mut by_type = HashMap::new();
        for step in steps {
            let ty = step.ty;
            if by_type.insert(ty, step).is_some() {
                return Err(format!("two steps are for {ty:?}: one type, one step"));
            }
        }
        Ok(Self { steps: by_type })
    }

    /// Runs the step this event is for and gives the event that follows, ready to send, or
    /// `None` when the flow ends with this step.
    ///
    /// The event that follows has this event as its source and the step's result as its data,
    /// and a `when` sets its `run_at`. Nothing of the run is kept.
    ///
    /// # Errors
    ///
    /// The reason for the event's -1: the step's own when it fails, or that no step is for this
    /// event's type.
    pub fn run(&self, event: &Event<T, D>) -> Result<Option<Event<T, D>>, String> {
        let step = self
            .steps
            .get(&event.ty)
            .ok_or_else(|| format!("no step is for {:?}", event.ty))?;
        let result = (step.run)(&event.data)?;
        Ok(step.next.of(&result).map(|(ty, run_at)| Event {
            id: Uuid::nil(), // rannoch sets the id at accept
            source: Some(event.id),
            ty,
            data: result,
            run_at,
            status: Status::Added,
        }))
    }
}

impl<T: fmt::Debug, D> fmt::Debug for Flow<T, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.steps.iter().map(|(ty, step)| (ty, &step.next)))
            .finish()
    }
}
