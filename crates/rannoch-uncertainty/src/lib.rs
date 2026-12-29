#![warn(missing_docs)]
//! Have we been here before, and how did it go? An optional crate that keeps what an app's agents
//! expected of what they did, and what somebody else saw come of it, and tells the next one.
//!
//! An app describes each kind of thing it does as a [`Kind`], and [`register`]s it. That gives the
//! kind three steps for the app's flows and one query, together:
//!
//! - `<kind>.guess` and `<kind>.ask`: have we been here before, and how did it go? The same
//!   [`Guess`], as a step in a flow, with its lists cut short, and as a query, whole. It predicts
//!   nothing and chooses nothing.
//! - `<kind>.predict`: keeps what is expected before the act, as an open prediction the app
//!   carries to the witness.
//! - `<kind>.witness`: keeps what somebody saw. It is told what happened, and never whether that
//!   was right.
//!
//! [`waiting`] gives an app one more query, `uncertainty.overdue`: every prediction, of every kind,
//! that nobody has looked at in time.
//!
//! The witness is not the predictor: what the predictor says of its own prediction is shown and
//! counts for nothing. Whether an act worked, and whether a prediction came true, are worked out
//! on reading, from what the kind says of what happened. [`claims`] gives each claim that said how
//! sure it was, and whether it came true, and [`misses`] by how much each amount was missed. Six
//! methods say what those are worth: [`Beta`], [`Meaning`] with [`brier`] and [`Drift`], [`steady`],
//! [`quantile_line`], [`promise`] and [`tie`].
//!
//! The crate keeps its rows in the app's one store, in tables its own migration adds. An app that
//! uses it names [`MIGRATIONS_DIR`] in its `build.rs`, beside the other crates with tables; an app
//! that does not has none of them. `docs/uncertainty.md` says how an app writes a kind.
//!
//! ```
//! use std::time::Duration;
//!
//! use rannoch_uncertainty::{Kind, Right, Worked};
//! use serde::{Deserialize, Serialize};
//!
//! /// Trying one layer on a place.
//! #[derive(Serialize, Deserialize)]
//! struct Try {
//!     place: String,
//!     layer: u32,
//! }
//!
//! struct Opening;
//!
//! impl Kind for Opening {
//!     const NAME: &'static str = "opening";
//!     const DUE: Duration = Duration::from_secs(3600);
//!     const SETTLES: &'static str = "whether the place opened";
//!     const LOOKS: &'static str = "the place";
//!     type Case = Try;
//!     type Says = bool;
//!     type Happened = bool;
//!
//!     fn act(case: &Try) -> String {
//!         case.layer.to_string()
//!     }
//!     fn alike(case: &Try) -> Vec<(&'static str, String)> {
//!         vec![("place", case.place.clone())]
//!     }
//!     fn worked(_: &Try, opened: &bool) -> Worked {
//!         if *opened { Worked::Yes } else { Worked::No }
//!     }
//!     fn right(says: &bool, opened: &bool) -> Right {
//!         if says == opened { Right::Yes } else { Right::No }
//!     }
//!     fn known_bad() -> (Try, bool, bool) {
//!         let case = Try { place: "a wall".into(), layer: 1 };
//!         (case, true, false)
//!     }
//! }
//! ```
//!
//! A kind that does not say how its witness works out an answer does not compile.

mod guess;
mod judged;
mod keep;
mod kind;
mod maths;
mod overdue;
mod queries;
mod steps;
#[cfg(test)]
mod takeback;

pub use guess::{Act, Before, Guess, LeftOut, Often, Sighting, State, Way};
pub use judged::{Claim, Judged, Miss, claims, misses};
pub use kind::{Kind, Right, Worked};
pub use maths::{
    Beta, Better, Brier, Drift, FLAT, Meaning, Range, brier, promise, quantile_line, steady, tie,
};
pub use overdue::{Of, Overdue, Waiting, waiting};
pub use steps::{Asked, Open, Predicted, Refusal, Seen, Thought, register};

/// Where this crate's migratr migrations directory is, for the app's `build.rs`.
pub const MIGRATIONS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
