#![warn(missing_docs)]
//! The step processor: what every processor implements, and what rannoch gives every one.
//!
//! A processor does one thing to data. It is a step of a flow: it reads what it needs from its
//! event's data and gives its result. It knows nothing of its flow, of the step before it or of
//! what is next, so one processor serves any flow. An app's processors live in its own
//! `processor-*` crates.
//!
//! # The payload
//!
//! Every event's data is one JSON object in one format, the payload:
//!
//! ```json
//! { "step": "pay", "data": { "order": 7, "card": "ok", "accepted": true } }
//! ```
//!
//! | Field | Whose | What it holds |
//! |---|---|---|
//! | `step` | rannoch's | The step this event is for. The flow sets it as it sends the event, and [`state`] reads it. A flow's first event has none. |
//! | `data` | the app's | The working data: one JSON object. A step reads what it needs from it, and [`emit`] adds the step's result to it, at the top level. |
//!
//! A payload has no other field, and [`state`] refuses one that does. Everything else is on the
//! event itself: its id, source, type, `run_at` and status. A payload carries no history: each
//! event points at its source, and that chain is the record.
//!
//! An app starts a flow by sending an event whose payload has only `data`:
//!
//! ```json
//! { "data": { "order": 7, "card": "ok" } }
//! ```
//!
//! An event that failed is recorded by its -1, whose payload holds the reason in place of the
//! data. That is a [`Failure`]:
//!
//! ```json
//! { "step": "pay", "reason": "the card was declined" }
//! ```
//!
//! # What rannoch gives every step
//!
//! - [`state`] reads the payload from an event's data.
//! - [`emit`] adds the step's result to the data, which is then the data of the event that
//!   follows.
//!
//! ```
//! use rannoch_processor::{Data, Processor, emit, state};
//! use serde_json::{Value, json};
//!
//! /// Takes payment for an order.
//! struct Charge;
//!
//! impl Processor for Charge {
//!     fn run(&self, data: &Data) -> Result<Data, String> {
//!         let card = data.get("card").and_then(Value::as_str).ok_or("the order has no card")?;
//!         let mut result = Data::new();
//!         result.insert("paid".to_owned(), json!(card == "ok"));
//!         Ok(result)
//!     }
//! }
//!
//! # fn main() -> Result<(), String> {
//! let payload = state(r#"{ "step": "pay", "data": { "order": 7, "card": "ok" } }"#)?;
//! assert_eq!(payload.step.as_deref(), Some("pay"));
//!
//! let result = Charge.run(&payload.data)?;
//! let data = emit(payload.data, result);
//! assert_eq!(Value::Object(data), json!({ "order": 7, "card": "ok", "paid": true }));
//! # Ok(())
//! # }
//! ```

use std::fmt;

use serde_json::{Map, Value};

/// The app's working data: one JSON object.
pub type Data = Map<String, Value>;

/// A processor does one thing to data.
pub trait Processor: Send + Sync {
    /// Does its one thing: reads what it needs from `data` and gives its result.
    ///
    /// The result is added to the data for the steps that follow. A processor is idempotent: run
    /// again on the same data, it gives the same result and writes nothing new.
    ///
    /// # Errors
    ///
    /// The reason it failed, which the event's -1 carries.
    fn run(&self, data: &Data) -> Result<Data, String>;

    /// Whether this processor is a query: one that answers from what the graph already holds
    /// and writes nothing. A bypass lane takes only queries. No processor is one unless it says
    /// so.
    fn query(&self) -> bool {
        false
    }
}

/// The payload: an event's data, in the one format every event uses.
#[derive(Debug, Clone, PartialEq)]
pub struct Payload {
    /// Rannoch's: the step this event is for. A flow's first event has none.
    pub step: Option<String>,
    /// The app's: the working data.
    pub data: Data,
}

impl Payload {
    /// The payload as the JSON text an event's data holds.
    #[must_use]
    pub fn json(&self) -> String {
        let data = Value::Object(self.data.clone());
        match &self.step {
            Some(step) => format!(r#"{{"step":{},"data":{data}}}"#, Value::from(step.as_str())),
            None => format!(r#"{{"data":{data}}}"#),
        }
    }
}

/// `state`: reads the payload from an event's data.
///
/// # Errors
///
/// What is out of format: the text is not a JSON object, `step` is not a string, `data` is not a
/// JSON object, or there is a field other than those two.
pub fn state(json: &str) -> Result<Payload, String> {
    let Ok(Value::Object(mut fields)) = serde_json::from_str(json) else {
        return Err("the payload is not a JSON object".to_owned());
    };
    let step = match fields.remove("step") {
        None => None,
        Some(Value::String(step)) => Some(step),
        Some(_) => return Err("the payload's step is not a string".to_owned()),
    };
    let Some(Value::Object(data)) = fields.remove("data") else {
        return Err("the payload's data is not a JSON object".to_owned());
    };
    if let Some(field) = fields.keys().next() {
        return Err(format!(
            "the payload has a field other than step and data: {field}"
        ));
    }
    Ok(Payload { step, data })
}

/// `emit`: adds a step's result to the data, at the top level. What it gives is the data of the
/// event that follows.
#[must_use]
pub fn emit(mut data: Data, result: Data) -> Data {
    data.extend(result);
    data
}

/// Why an event failed: the payload of its -1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The step that failed, when the event's payload named one.
    pub step: Option<String>,
    /// The reason.
    pub reason: String,
}

impl Failure {
    /// The failure as the JSON text the -1's data holds.
    #[must_use]
    pub fn json(&self) -> String {
        let reason = Value::from(self.reason.as_str());
        match &self.step {
            Some(step) => format!(
                r#"{{"step":{},"reason":{reason}}}"#,
                Value::from(step.as_str())
            ),
            None => format!(r#"{{"reason":{reason}}}"#),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.step {
            Some(step) => write!(f, "{step}: {}", self.reason),
            None => f.write_str(&self.reason),
        }
    }
}

impl From<Failure> for String {
    fn from(failure: Failure) -> Self {
        failure.to_string()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{Failure, Payload, state};

    #[test]
    fn a_payload_reads_back_as_it_was_written() -> Result<(), String> {
        let json = r#"{"step":"pay","data":{"card":"ok","order":7}}"#;
        let payload = state(json)?;

        assert_eq!(payload.step.as_deref(), Some("pay"));
        assert_eq!(payload.data.get("order"), Some(&json!(7)));
        assert_eq!(payload.json(), json);
        Ok(())
    }

    #[test]
    fn a_first_payload_has_only_data() -> Result<(), String> {
        let payload = state(r#"{"data":{"order":7}}"#)?;

        assert_eq!(payload.step, None);
        assert_eq!(payload.json(), r#"{"data":{"order":7}}"#);
        Ok(())
    }

    #[test]
    fn a_payload_out_of_format_is_refused_with_what_is_wrong() {
        let refused = |json: &str| state(json).err();

        assert_eq!(
            refused("7"),
            Some("the payload is not a JSON object".to_owned())
        );
        assert_eq!(
            refused(r#"{"step":3,"data":{}}"#),
            Some("the payload's step is not a string".to_owned())
        );
        assert_eq!(
            refused(r#"{"step":"pay"}"#),
            Some("the payload's data is not a JSON object".to_owned())
        );
        assert_eq!(
            refused(r#"{"order":7,"data":{}}"#),
            Some("the payload has a field other than step and data: order".to_owned())
        );
    }

    #[test]
    fn a_failure_holds_the_reason_in_place_of_the_data() {
        let failure = Failure {
            step: Some("pay".to_owned()),
            reason: "the card was declined".to_owned(),
        };

        assert_eq!(
            failure.json(),
            r#"{"step":"pay","reason":"the card was declined"}"#
        );
        assert_eq!(
            Payload {
                step: None,
                data: super::Data::new()
            }
            .json(),
            r#"{"data":{}}"#
        );
    }
}
