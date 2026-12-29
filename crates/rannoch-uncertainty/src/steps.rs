//! A kind's steps for the app's flows, its query, and their registration, all four or none.

use std::fmt;
use std::marker::PhantomData;

use rannoch_processor::{Processor, Refused, Registry};
use rannoch_store::Store;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::guess::{Guess, guess};
use crate::keep;
use crate::kind::{Kind, says_no};

/// A connection to the app's one store.
fn store() -> Result<Connection, String> {
    Store::connection().map_err(|e| e.to_string())
}

/// What `<kind>.guess` and `<kind>.ask` take.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Asked<K: Kind> {
    /// What is about to be done, and to what.
    pub case: K::Case,
}

/// What `<kind>.guess` and `<kind>.ask` give: the case, and what happened before.
#[derive(Debug, Serialize)]
#[serde(bound = "")]
pub(crate) struct Answered<K: Kind> {
    case: K::Case,
    #[serde(flatten)]
    guess: Guess,
}

/// What `<kind>.predict` takes: what somebody expects, before it is done.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Thought<K: Kind> {
    /// What is about to be done, and to what.
    pub case: K::Case,
    /// What is expected.
    pub says: K::Says,
    /// How sure, from 0 to 1, when anyone said.
    pub sure: Option<f64>,
    /// Who expects it: an agent, a model, a rule or a person.
    pub by: String,
}

/// A prediction that is open: the app carries it, in its payload, to the witness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Open(pub(crate) Uuid);

/// What `<kind>.predict` gives.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Predicted<K: Kind> {
    /// The case, as it was given.
    pub case: K::Case,
    /// The open prediction; none when nothing could ever show whether it was right, and then
    /// nothing was kept.
    pub open: Option<Open>,
}

/// What `<kind>.witness` takes, and gives on: what somebody saw.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Seen<K: Kind> {
    /// What was done, and to what.
    pub case: K::Case,
    /// The prediction this answers; none when it stands alone.
    #[serde(default)]
    pub open: Option<Open>,
    /// What happened. Never whether anything was right.
    pub happened: K::Happened,
    /// Who saw it.
    pub source: String,
    /// When they saw it, in milliseconds. It comes from who saw it, and is not when it was told.
    pub at: i64,
    /// A name for something seen that answers no prediction, so that it counts once however often
    /// it is told.
    #[serde(default)]
    pub sighting: Option<String>,
}

struct Guessing<K>(PhantomData<fn() -> K>);
struct Asking<K>(PhantomData<fn() -> K>);
struct Predicting<K>(PhantomData<fn() -> K>);
struct Witnessing<K>(PhantomData<fn() -> K>);

/// What happened before, for whichever of the two asks.
fn answer<K: Kind>(asked: Asked<K>) -> Result<Answered<K>, String> {
    let guess = guess::<K>(&store()?, &asked.case)?;
    let case = asked.case;
    Ok(Answered { case, guess })
}

impl<K: Kind> Processor for Guessing<K> {
    type Input = Asked<K>;
    type Output = Answered<K>;

    /// Its lists are cut short: a step's answer is the next event's payload.
    fn up(&self, asked: Asked<K>, _step: Uuid) -> Result<Answered<K>, String> {
        let Answered { case, guess } = answer(asked)?;
        let guess = guess.short();
        Ok(Answered { case, guess })
    }

    fn down(&self, _asked: Asked<K>, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

impl<K: Kind> Processor for Asking<K> {
    type Input = Asked<K>;
    type Output = Answered<K>;

    fn query(&self) -> bool {
        true
    }

    fn up(&self, asked: Asked<K>, _step: Uuid) -> Result<Answered<K>, String> {
        answer(asked)
    }

    fn down(&self, _asked: Asked<K>, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

impl<K: Kind> Processor for Predicting<K> {
    type Input = Thought<K>;
    type Output = Predicted<K>;

    fn up(&self, thought: Thought<K>, step: Uuid) -> Result<Predicted<K>, String> {
        let open = keep::predict(&store()?, step, &thought)?;
        let case = thought.case;
        Ok(Predicted { case, open })
    }

    fn down(&self, _thought: Thought<K>, step: Uuid) -> Result<(), String> {
        keep::withdraw::<K>(&store()?, step)
    }
}

impl<K: Kind> Processor for Witnessing<K> {
    type Input = Seen<K>;
    type Output = Seen<K>;

    fn up(&self, seen: Seen<K>, step: Uuid) -> Result<Seen<K>, String> {
        keep::witness(&store()?, step, &seen)?;
        Ok(seen)
    }

    fn down(&self, seen: Seen<K>, step: Uuid) -> Result<(), String> {
        keep::unwitness(&store()?, step, &seen)
    }
}

/// Why a kind was not registered. None of its steps is then in the registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// Shown what the app knows to be bad, this kind's witness did not say no.
    CannotSayNo(&'static str),
    /// The app's store is not open, or does not have this crate's tables.
    NoStore(String),
    /// One of its names or numbers is taken.
    Taken(Refused),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CannotSayNo(kind) => write!(
                f,
                "the witness of {kind} does not say no to a case the app knows to be bad"
            ),
            Self::NoStore(why) => write!(f, "the store cannot keep this kind: {why}"),
            Self::Taken(refused) => refused.fmt(f),
        }
    }
}

impl std::error::Error for Refusal {}

/// Registers the kind `K`'s three steps and its query, under `<kind>.guess`, `<kind>.predict`,
/// `<kind>.witness` and `<kind>.ask` and the numbers `tys`, in that order: all four or none, so
/// that nothing can be predicted that has no witness. The query's number goes in a lane with
/// `bypass = true`.
///
/// The app calls it once its store is open and its migrations are applied.
///
/// # Errors
///
/// [`Refusal::CannotSayNo`] when the witness does not say no to [`Kind::known_bad`];
/// [`Refusal::Taken`] when a name or a number is taken; [`Refusal::NoStore`] when the store is not
/// open or does not have this crate's tables.
pub fn register<K: Kind, T: Copy + Into<u16>>(
    registry: &mut Registry<T>,
    tys: [T; 4],
) -> Result<(), Refusal> {
    if !says_no::<K>() {
        return Err(Refusal::CannotSayNo(K::NAME));
    }
    let names = ["guess", "predict", "witness", "ask"].map(|step| format!("{}.{step}", K::NAME));
    for (n, (name, ty)) in names.iter().zip(tys).enumerate() {
        let number = ty.into();
        if registry.ty(name).is_some() {
            return Err(Refusal::Taken(Refused::Name(name.clone())));
        }
        let mut given = registry.tys().chain(tys.into_iter().take(n));
        if given.any(|other| other.into() == number) {
            return Err(Refusal::Taken(Refused::Number(number)));
        }
    }
    let watching = store().and_then(|conn| keep::watch::<K>(&conn));
    watching.map_err(Refusal::NoStore)?;

    let [guess, predict, witness, ask] = tys;
    let [guess_name, predict_name, witness_name, ask_name] = &names;
    registry
        .register(guess_name, guess, Guessing::<K>(PhantomData))
        .and_then(|()| registry.register(predict_name, predict, Predicting::<K>(PhantomData)))
        .and_then(|()| registry.register(witness_name, witness, Witnessing::<K>(PhantomData)))
        .and_then(|()| registry.register(ask_name, ask, Asking::<K>(PhantomData)))
        .map_err(Refusal::Taken)
}
