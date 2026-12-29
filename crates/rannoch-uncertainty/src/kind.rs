//! What an app says of one kind of thing it does.

use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Whether what was done worked, as the app means it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Worked {
    /// It worked.
    Yes,
    /// It did not.
    No,
    /// Somebody looked, and there was nothing to go on.
    CouldNotTell,
}

/// Whether what was predicted came true.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Right {
    /// It did.
    Yes,
    /// It did not.
    No,
    /// An amount was predicted, and missed by this much; 0 when it was met.
    MissedBy(f64),
    /// Somebody looked, and there was nothing to go on.
    CouldNotTell,
}

/// One kind of thing an app does, and all this crate is told about it. The crate does not know
/// what a case is: the app says what makes two alike, what working means, and how what happened
/// settles what was predicted.
///
/// A kind is about an act, and what it is done to, and never about a person.
pub trait Kind: Send + Sync + 'static {
    /// Its name, before the dot in the names of its steps. It is in every row kept, so it never
    /// changes.
    const NAME: &'static str;
    /// How long until an answer is overdue. A prediction is never closed: a later answer counts.
    const DUE: Duration;
    /// What would settle a prediction, in words for whoever must look.
    const SETTLES: &'static str;
    /// Who looks.
    const LOOKS: &'static str;

    /// What is about to be done, and to what.
    type Case: Serialize + DeserializeOwned;
    /// What is predicted.
    type Says: Serialize + DeserializeOwned;
    /// What a witness tells: what happened, never whether it was right.
    type Happened: Serialize + DeserializeOwned;

    /// The act: which of the things that could be done this is. One of a few to choose between.
    fn act(case: &Self::Case) -> String;

    /// Each way another case can be like this one: the way's name, and what must be the same.
    /// What changes by itself, such as a time or a process number, is left out.
    fn alike(case: &Self::Case) -> Vec<(&'static str, String)>;

    /// Whether the act worked, from what happened.
    fn worked(case: &Self::Case, happened: &Self::Happened) -> Worked;

    /// Whether what was predicted came true, from what happened.
    fn right(says: &Self::Says, happened: &Self::Happened) -> Right;

    /// A case that went badly, a prediction it proves wrong, and what happened. The kind is not
    /// registered unless [`Kind::worked`] and [`Kind::right`] both say no to it.
    fn known_bad() -> (Self::Case, Self::Says, Self::Happened);

    /// What this case speaks with one voice with, so that many events count as one witness. By
    /// default each stands alone.
    fn voice(case: &Self::Case) -> Option<String> {
        let _ = case;
        None
    }

    /// The thing as it was: when this differs between two cases, it changed between them. By
    /// default it never does.
    fn as_it_was(case: &Self::Case) -> Option<String> {
        let _ = case;
        None
    }

    /// What was so at the time, shown beside what was seen. By default nothing.
    fn around(case: &Self::Case) -> Value {
        let _ = case;
        Value::Null
    }

    /// Every act there is to choose from here. By default none is named.
    fn could(case: &Self::Case) -> Vec<String> {
        let _ = case;
        Vec::new()
    }

    /// A rule that stands here, to be pointed to and never counted. By default none.
    fn rule(case: &Self::Case) -> Option<String> {
        let _ = case;
        None
    }

    /// Whether anything could ever show how it went. When not, no prediction of it is kept.
    fn can_be_seen(case: &Self::Case) -> bool {
        let _ = case;
        true
    }
}

/// Whether `K`'s witness says no to what the app knows to be bad: that it did not work, and that
/// the prediction was wrong.
pub(crate) fn says_no<K: Kind>() -> bool {
    let (case, says, happened) = K::known_bad();
    let wrong = match K::right(&says, &happened) {
        Right::No => true,
        Right::MissedBy(amount) => amount != 0.0,
        Right::Yes | Right::CouldNotTell => false,
    };
    wrong && K::worked(&case, &happened) == Worked::No
}
