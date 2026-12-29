//! Armature: the arrows, and what answers them. A toy.
//!
//! An app lists its words, says things with them, and asks with them. How it is kept shows nowhere outside `kept.rs`.
mod kept;
mod read;
pub use kept::Armature;
use std::collections::BTreeMap;

/// A word an app uses.
#[derive(Debug, Clone)]
pub enum Word { /** schema.org's, and it means what schema.org says. */ Schema(&'static str), /** The app's own, with what it means. */ Own(&'static str, &'static str) }

/// Why something was not said, or not asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The app does not list this word.
    NoSuchWord(String),
    /// Nobody has ever said anything of this.
    NoSuchThing(String),
    /// It cannot be read as arrows, and why.
    NotUnderstood(String),
    /// The store itself failed. What it said is logged, never handed on.
    Broken,
}
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSuchWord(w) => write!(f, "no such word: {w}. This app does not list it"),
            Self::NoSuchThing(t) => write!(f, "no such thing: {t}. Nobody has said anything of it"),
            Self::NotUnderstood(w) => f.write_str(w),
            Self::Broken => f.write_str("the store failed, and this was not answered"),
        }
    }
}
impl std::error::Error for Refused {}

/// One thing that was said, and all that came with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Telling { pub name: String, /** As it would be written. */ pub said: String, /** None when whoever said it did not know. */ pub since: Option<String>, pub until: Option<String>, pub learned: String, pub says: String, pub from: Vec<String> }

/// What a telling's name opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened { Stands(Telling), /** We were wrong about it, as these say. */ Wrong(Telling, Vec<Telling>), /** Its step was undone, and there is nothing more to say. */ Undone }

/// One way the question holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found { pub names: BTreeMap<String, String>, /** For each line, the tellings behind it. For a line that keeps going, a shortest trail, in order. */ pub behind: Vec<Vec<Telling>> }

/// What was found. Nothing found is an answer, with no `found`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer { pub found: Vec<Found>, /** There was more. */ pub cut: bool, /** Tellings that `as of` left out because nobody said since when. They might have answered. */ pub undated: usize }
