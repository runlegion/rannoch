#![warn(missing_docs)]
//! A processor that queries one of the app's outside sources, through a trait the app
//! implements; the source's answer is read into the processor's output struct.
//!
//! The app implements [`Source`] for each source it reaches, and wraps it in a [`Retrieve`] with
//! the input struct the source is given and the output struct it gives. It registers that as it
//! does any processor, under a name and a number. The input goes to the source as a JSON object,
//! and the answer is read into the output with serde: an answer that does not fit fails the step
//! with serde's message.
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//!
//! use rannoch_processor::Registry;
//! use rannoch_processor_retrieve::{Retrieve, Source};
//! use serde::{Deserialize, Serialize};
//! use serde_json::{Map, Value, json};
//! use uuid::Uuid;
//!
//! /// The app's source; this one makes each user's email from their name.
//! struct Directory;
//!
//! impl Source for Directory {
//!     fn get(&self, input: &Map<String, Value>) -> Result<Map<String, Value>, String> {
//!         let user = input.get("user").and_then(Value::as_str).ok_or("no user")?;
//!         Ok(Map::from_iter([("email".to_owned(), json!(format!("{user}@example.com")))]))
//!     }
//! }
//!
//! #[derive(Serialize, Deserialize)]
//! struct User {
//!     user: String,
//! }
//!
//! #[derive(Serialize, Deserialize)]
//! struct Email {
//!     email: String,
//! }
//!
//! let mut registry = Registry::<u16>::default();
//! registry.register("lookup", 10, Retrieve::<User, Email>::new(Arc::new(Directory)))?;
//!
//! let found = registry.up(10, r#"{"user": "sam"}"#, Uuid::nil());
//! assert_eq!(found, Ok(json!({ "email": "sam@example.com" })));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::marker::PhantomData;
use std::sync::Arc;

use rannoch_processor::Processor;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use uuid::Uuid;

/// What the app implements to reach its outside sources; rannoch reaches none on its own.
pub trait Source: Send + Sync {
    /// Gets from the source for `input`, the step's input; the answer is read into the step's
    /// output.
    /// # Errors
    /// The failure to get, which fails the step.
    fn get(&self, input: &Map<String, Value>) -> Result<Map<String, Value>, String>;
}

/// One source as a processor, given `I` and giving `O`.
#[expect(
    missing_debug_implementations,
    reason = "the issue's shape; a Source is not Debug"
)]
pub struct Retrieve<I, O> {
    source: Arc<dyn Source>,
    io: PhantomData<fn(I) -> O>,
}

impl<I, O> Retrieve<I, O> {
    /// The processor querying `source`.
    #[must_use]
    pub fn new(source: Arc<dyn Source>) -> Self {
        Self {
            source,
            io: PhantomData,
        }
    }
}

impl<I, O> Processor for Retrieve<I, O>
where
    I: Serialize + DeserializeOwned + 'static,
    O: Serialize + DeserializeOwned + 'static,
{
    type Input = I;
    type Output = O;

    /// Gets for `input`, and reads the answer into `O`: serde's message when it does not fit.
    fn up(&self, input: I, _step: Uuid) -> Result<O, String> {
        let input = serde_json::to_value(input).and_then(serde_json::from_value);
        let answer = self.source.get(&input.map_err(|e| e.to_string())?)?;
        serde_json::from_value(Value::Object(answer)).map_err(|e| e.to_string())
    }

    /// Getting from a source writes nothing, so there is nothing to take back.
    fn down(&self, _input: I, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use serde_json::json;

    struct Stub(Value);
    impl Source for Stub {
        fn get(&self, _: &Map<String, Value>) -> Result<Map<String, Value>, String> {
            Ok(self.0.as_object().cloned().unwrap_or_default())
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Nothing {}

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Email {
        email: String,
    }

    fn retrieve(gave: Value) -> Retrieve<Nothing, Email> {
        Retrieve::new(Arc::new(Stub(gave)))
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_of_the_wrong_type_fails_with_serdes_message() {
        let got = retrieve(json!({ "email": 7 })).up(Nothing {}, Uuid::nil());
        let said = "invalid type: integer `7`, expected a string";
        assert_eq!(got, Err(said.to_owned()));
    }

    #[tokio::test(start_paused = true)]
    async fn a_fitting_answer_is_read_into_the_output() {
        let gave = json!({ "email": "a@b.c", "name": "a" });
        let got = retrieve(gave).up(Nothing {}, Uuid::nil());
        let email = "a@b.c".to_owned();
        assert_eq!(got, Ok(Email { email }));
    }
}
