#![warn(missing_docs)]
//! A processor that asks an agent the app reaches through [`Agent`]: the step's input is read
//! into the processor's input struct before the agent is asked, and the agent's answer into its
//! output struct after.
//!
//! The app implements [`Agent`] for each agent it reaches, and wraps it in an
//! [`AgentProcessor`] with the input struct the agent is given and the output struct it gives. It
//! registers that as it does any processor, under a name and a number. A payload that does not
//! fit the input fails the event with serde's message, and the agent is not asked; an answer that
//! does not fit the output fails the step with serde's message.
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//! use std::sync::atomic::{AtomicUsize, Ordering};
//!
//! use rannoch_processor::{Failure, Registry};
//! use rannoch_processor_agent::{Agent, AgentProcessor};
//! use serde::{Deserialize, Serialize};
//! use serde_json::{Map, Value, json};
//! use uuid::Uuid;
//!
//! /// The app's agent; this one rates every text 2, and counts its calls.
//! struct Rater(AtomicUsize);
//!
//! impl Agent for Rater {
//!     fn ask(&self, _input: &Map<String, Value>) -> Result<Map<String, Value>, String> {
//!         self.0.fetch_add(1, Ordering::SeqCst);
//!         Ok(Map::from_iter([("severity".to_owned(), json!(2))]))
//!     }
//! }
//!
//! #[derive(Serialize, Deserialize)]
//! struct Text {
//!     text: String,
//! }
//!
//! #[derive(Serialize, Deserialize)]
//! struct Rated {
//!     severity: u8,
//! }
//!
//! let rater = Arc::new(Rater(AtomicUsize::new(0)));
//! let mut registry = Registry::<u16>::default();
//! registry.register("rate", 10, AgentProcessor::<Text, Rated>::new(rater.clone()))?;
//!
//! // A payload that does not fit the input fails without asking the agent.
//! let failure = "invalid type: integer `5`, expected a string";
//! let unfit = registry.up(10, r#"{"text": 5}"#, Uuid::nil());
//! assert_eq!(unfit, Err(Failure::NotRun(failure.to_owned())));
//! assert_eq!(rater.0.load(Ordering::SeqCst), 0);
//!
//! let rated = registry.up(10, r#"{"text": "it crashed"}"#, Uuid::nil());
//! assert_eq!(rated, Ok(json!({ "severity": 2 })));
//! assert_eq!(rater.0.load(Ordering::SeqCst), 1);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::marker::PhantomData;
use std::sync::Arc;

use rannoch_processor::Processor;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use uuid::Uuid;

/// What the app implements to reach its agents; rannoch reaches none on its own.
pub trait Agent: Send + Sync {
    /// Asks the agent with `input`, the step's input; the answer is read into the step's output.
    /// # Errors
    /// The agent's failure, which fails the step.
    fn ask(&self, input: &Map<String, Value>) -> Result<Map<String, Value>, String>;
}

/// One agent as a processor, given `I` and giving `O`.
#[expect(
    missing_debug_implementations,
    reason = "the agent is the app's and need not be Debug"
)]
pub struct AgentProcessor<I, O> {
    agent: Arc<dyn Agent>,
    io: PhantomData<fn(I) -> O>,
}

impl<I, O> AgentProcessor<I, O> {
    /// The processor asking `agent`.
    #[must_use]
    pub fn new(agent: Arc<dyn Agent>) -> Self {
        Self {
            agent,
            io: PhantomData,
        }
    }
}

impl<I, O> Processor for AgentProcessor<I, O>
where
    I: Serialize + DeserializeOwned + 'static,
    O: Serialize + DeserializeOwned + 'static,
{
    type Input = I;
    type Output = O;

    /// Asks with `input`, and reads the answer into `O`: serde's message when it does not fit.
    fn up(&self, input: I, _step: Uuid) -> Result<O, String> {
        let input = serde_json::to_value(input).and_then(serde_json::from_value);
        let answer = self.agent.ask(&input.map_err(|e| e.to_string())?)?;
        serde_json::from_value(Value::Object(answer)).map_err(|e| e.to_string())
    }

    /// Asking an agent writes nothing, so there is nothing to take back.
    fn down(&self, _input: I, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rannoch_processor::Registry;
    use serde::{Deserialize, Serialize};
    use serde_json::{Map, Value, json};
    use uuid::Uuid;

    use super::{Agent, AgentProcessor};

    /// A stub agent that counts its calls and answers `answer`.
    struct Stub(Value, AtomicUsize);
    impl Agent for Stub {
        fn ask(&self, _: &Map<String, Value>) -> Result<Map<String, Value>, String> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(self.0.as_object().cloned().unwrap_or_default())
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Text {
        text: String,
    }

    #[derive(Serialize, Deserialize)]
    struct Rated {
        severity: u8,
    }

    /// classify, given text as a string and giving severity as a number, over a stub answering
    /// `answer`; returns its up on `payload` and the stub's call count.
    fn classify(answer: &Value, payload: &Value) -> (Result<Value, String>, usize) {
        let stub = Arc::new(Stub(answer.clone(), AtomicUsize::new(0)));
        let mut registry = Registry::<u16>::default();
        let classify = AgentProcessor::<Text, Rated>::new(stub.clone());
        registry.register("classify", 60, classify).unwrap();
        let ran = registry.up(60, &payload.to_string(), Uuid::nil());
        let ran = ran.map_err(|failure| failure.to_string());
        (ran, stub.1.load(Ordering::SeqCst))
    }

    #[tokio::test(start_paused = true)]
    async fn input_of_the_wrong_type_returns_serdes_message_and_does_not_call_the_agent() {
        let (ran, calls) = classify(&json!({ "severity": 2 }), &json!({ "text": 5 }));
        let error = "invalid type: integer `5`, expected a string";
        assert_eq!(ran.unwrap_err(), error);
        assert_eq!(calls, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_given_field_returns_serdes_message() {
        let (ran, calls) = classify(&json!({}), &json!({ "text": "it crashed" }));
        assert_eq!(ran.unwrap_err(), "missing field `severity`");
        assert_eq!(calls, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fitting_answer_passes_through() {
        let (ran, _) = classify(&json!({ "severity": 2 }), &json!({ "text": "it crashed" }));
        assert_eq!(ran.unwrap(), json!({ "severity": 2 }));
    }
}
