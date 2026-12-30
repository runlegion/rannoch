//! Armature: the arrows, and what answers them. A toy.
//!
//! An app lists its words, says things with them, and asks with them. How it is kept shows nowhere outside `kept.rs`.
mod kept;
mod queries;
mod read;
mod words;
pub use kept::Armature;
pub use words::words;
pub use read::{Given, written};
use std::collections::BTreeMap;

/// A word an app uses.
#[derive(Debug, Clone)]
pub enum Word { /** schema.org's, and it means what schema.org says. */ Schema(String), /** The app's own, with what it means. */ Own(String, String), /** The app's own, made of others: what it means, and the arrows it stands for, from `?from` to `?to`. */ Made(String, String, String) }
impl Word { /** Words are in lower case, however they are written. */ fn lower(&self) -> Self { match self { Self::Schema(n) => Self::Schema(n.to_lowercase()), Self::Own(n, m) => Self::Own(n.to_lowercase(), m.clone()), Self::Made(n, m, a) => Self::Made(n.to_lowercase(), m.clone(), a.clone()) } } /** As it stands in an arrow. */ pub fn name(&self) -> &str { match self { Self::Schema(n) | Self::Own(n, _) | Self::Made(n, ..) => n } } }

/// Why something was not said, or not asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The app does not list this word.
    NoSuchWord(String),
    /// Nobody has ever said anything of this.
    NoSuchThing(String),
    /// This is not the name of a telling, though it may be a thing.
    NoSuchTelling(String),
    /// The name fits more than one thing, and these are the things. Ask again with one of them.
    WhichOne(String, Vec<String>),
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
            Self::NoSuchTelling(t) => write!(f, "{t} is not a telling's name. An answer gives the names of the tellings behind it"),
            Self::WhichOne(n, things) => write!(f, "{n} is the name of {} things: {}. Which one?", things.len(), things.join(", ")),
            Self::NotUnderstood(w) => f.write_str(w),
            Self::Broken => f.write_str("the store failed, and this was not answered"),
        }
    }
}
impl std::error::Error for Refused {}

/// One thing that was said, and all that came with it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Telling { pub name: String, /** As it would be written. */ pub said: String, /** None when whoever said it did not know. */ pub since: Option<String>, pub until: Option<String>, pub learned: String, pub says: String, pub from: Vec<String> }

/// What a telling's name opens.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub enum Opened { Told { telling: Telling, /** We were wrong about it, as these say. */ wrong: Vec<Telling>, /** It stopped, as these say. */ stopped: Vec<Telling> }, /** Its step was undone, and there is nothing more to say. */ Undone }

/// What saying a line did.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Said { /** The names of what was told. */ pub names: Vec<String>, /** With `until`: how many tellings it ended. None ended may be a slip, or the start may not have been heard yet. */ pub ended: Option<usize>, /** What was written as a thing and is also a name. */ pub also: Vec<Also> }

/// One way the question holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Found { pub names: BTreeMap<String, String>, /** For each line, the tellings behind it. For a line that keeps going, a shortest trail, in order. */ pub behind: Vec<Vec<Telling>> }

/// Something written as a thing is also the name of others. The thing itself was meant, unless you say otherwise.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Also { pub written: String, pub names: Vec<String> }
/// What came from a source.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Rests { pub came: Vec<Telling>, pub also: Vec<Also> }

/// What was found. Nothing found is an answer, with no `found`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Answer { pub found: Vec<Found>, /** What was written as a thing and is also a name. */ pub also: Vec<Also>, /** What each thing found is called now, for those that have a name. */ pub called: BTreeMap<String, Vec<String>>, /** There was more. */ pub cut: bool, /** Tellings that `as of` left out because nobody said since when. They might have answered. */ pub undated: usize }

/// Makes the tables of these words, by hand, until migratr makes them.
pub fn make(conn: &rusqlite::Connection, words: &[Word]) -> rusqlite::Result<()> { let words: Vec<Word> = words.iter().map(Word::lower).collect(); let w: std::collections::BTreeSet<&str> = words.iter().filter(|w| !matches!(w, Word::Made(..))).map(Word::name).chain(["name"]).collect(); conn.execute_batch(&queries::tables(&w.into_iter().collect::<Vec<_>>())) }
/// A store with only this in it, at `path` or in memory, for the prompt and the tests.
pub fn alone(path: Option<&str>, words: &[Word]) -> Result<rusqlite::Connection, Box<dyn std::error::Error>> { let conn = path.map_or_else(rusqlite::Connection::open_in_memory, rusqlite::Connection::open)?; make(&conn, words)?; Ok(conn) }
