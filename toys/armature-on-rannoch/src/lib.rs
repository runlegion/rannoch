//! Armature's two processors on rannoch: `Say`, a flow's step, and `Ask`, a query. A toy.
use armature::{Answer, Armature, Given, Refused, Word};
use rannoch_core::clock;
use rannoch_processor::Processor;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::{Mutex, PoisonError}};
use uuid::Uuid;

/// Armature on a connection of its own to the app's one store, on rannoch's clock.
pub fn armature(words: &[Word]) -> Result<Armature, String> {
    let conn = rannoch_store::Store::connection().map_err(|e| e.to_string())?;
    Ok(Armature::new(conn, words).with_clock(|| format!("{:.3}", clock::now())).with_ids(clock::new_id))
}

/// Lines to say, with names beside them for what strangers wrote.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Saying { pub lines: Vec<String>, #[serde(default)] pub names: BTreeMap<String, String>, /** The things themselves, whatever anybody is called. */ #[serde(default)] pub marks: BTreeMap<String, String> }
fn beside(m: &BTreeMap<String, String>) -> Vec<(&str, &str)> { m.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect() }
/// What was told. When a line is refused nothing is told, and it says why: a refusal is an answer, for trying again would only be
/// refused again. A flow's `if` can test `ok`.
#[derive(Debug, Serialize, Deserialize)]
pub struct Told { pub ok: bool, pub told: Vec<String>, pub refused: Option<String> }

pub struct Say(Mutex<Armature>);
impl Say {
    pub fn new(words: &[Word]) -> Result<Self, String> { Ok(Self(Mutex::new(armature(words)?))) }
}
impl Processor for Say {
    type Input = Saying; type Output = Told;
    fn up(&self, s: Saying, step: Uuid) -> Result<Told, String> {
        let a = self.0.lock().unwrap_or_else(PoisonError::into_inner); let (names, marks) = (beside(&s.names), beside(&s.marks)); let lines: Vec<&str> = s.lines.iter().map(String::as_str).collect();
        match a.say_all(step, &lines, Given { names: &names, marks: &marks }) {
            Ok(said) => Ok(Told { ok: true, told: said.into_iter().flat_map(|s| s.names).collect(), refused: None }),
            Err((_, Refused::Broken)) => Err(Refused::Broken.to_string()),
            Err((i, why)) => Ok(Told { ok: false, told: vec![], refused: Some(format!("{}: {why}", lines[i])) }),
        }
    }
    fn down(&self, _: Saying, step: Uuid) -> Result<(), String> { self.0.lock().unwrap_or_else(PoisonError::into_inner).undo(step).map_err(|e| e.to_string()) }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Question { pub ask: String, #[serde(default)] pub names: BTreeMap<String, String>, #[serde(default)] pub marks: BTreeMap<String, String> }
pub struct Ask(Mutex<Armature>);
impl Ask { pub fn new(words: &[Word]) -> Result<Self, String> { Ok(Self(Mutex::new(armature(words)?))) } }
impl Processor for Ask {
    type Input = Question; type Output = Answer;
    fn query(&self) -> bool { true }
    fn up(&self, q: Question, _: Uuid) -> Result<Answer, String> { let (names, marks) = (beside(&q.names), beside(&q.marks)); self.0.lock().unwrap_or_else(PoisonError::into_inner).ask_with(&q.ask, Given { names: &names, marks: &marks }, 1000).map_err(|e| e.to_string()) }
    fn down(&self, _: Question, _: Uuid) -> Result<(), String> { Ok(()) }
}
