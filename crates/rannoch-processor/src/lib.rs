#![warn(missing_docs)]
//! The processor base: the [`Processor`] trait every processor implements, and the [`Registry`],
//! the app's one list of name, number and processor.
//!
//! A processor does one thing to data. It has an input struct, which an event's payload is read
//! into with serde before its up runs, and an output struct, its up's result. Its up and its down
//! are handed, beside the input, the id of their step's first attempt: the event's own id on a
//! first attempt, and the same id on every retry of the step. The input does not carry it. A
//! processor sends its data to the app's ontology, which chooses what to do with it; rannoch
//! writes nothing of the app's.
//!
//! The app registers each processor under a name, which a flow file calls it by, and a number,
//! its `ty`, which is in every `_events` row for it and never changes. The registry refuses a
//! name or a number given before, and makes up no number. The same code at two places in the
//! wiring is registered twice, under two names and two numbers.
//!
//! ```
//! use rannoch_processor::{Processor, Refused, Registry};
//! use serde::{Deserialize, Serialize};
//! use serde_json::json;
//! use uuid::Uuid;
//!
//! #[derive(Deserialize)]
//! struct Text {
//!     text: String,
//! }
//!
//! #[derive(Serialize)]
//! struct Measured {
//!     length: usize,
//! }
//!
//! /// Measures a text.
//! struct Measure;
//!
//! impl Processor for Measure {
//!     type Input = Text;
//!     type Output = Measured;
//!     fn up(&self, input: Text, _step: Uuid) -> Result<Measured, String> {
//!         Ok(Measured { length: input.text.chars().count() })
//!     }
//!     fn down(&self, _input: Text, _step: Uuid) -> Result<(), String> {
//!         Ok(())
//!     }
//! }
//!
//! let mut registry = Registry::<u16>::default();
//! registry.register("measure", 10, Measure)?;
//! assert_eq!(registry.register("measure", 11, Measure), Err(Refused::Name("measure".into())));
//! assert_eq!(registry.register("again", 10, Measure), Err(Refused::Number(10)));
//!
//! let step = Uuid::nil();
//! assert_eq!(registry.up(10, r#"{"text": "hello"}"#, step), Ok(json!({ "length": 5 })));
//! assert_eq!(registry.up(10, r#"{"txt": 5}"#, step), Err("missing field `text`".into()));
//! # Ok::<(), Refused>(())
//! ```

use std::fmt;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use uuid::Uuid;

/// A processor: one thing done to data, and taken back.
pub trait Processor: Send + Sync + 'static {
    /// What an event's payload is read into with serde before the up runs.
    type Input: DeserializeOwned;
    /// What the up gives: the step's result.
    type Output: Serialize;

    /// Whether this processor is a query: false unless it says so. A query processor answers a
    /// query at once, and reads and writes nothing.
    fn query(&self) -> bool {
        false
    }

    /// Does the step's one thing to `input`. `step` is the id of the step's first attempt: the
    /// event's own id on a first attempt, and the same id on every retry of the step.
    ///
    /// # Errors
    ///
    /// Why the step failed, which is its event's -1.
    fn up(&self, input: Self::Input, step: Uuid) -> Result<Self::Output, String>;

    /// Takes back what the up did with `input`. `step` is the id the up was given. FR-RANNOCH-147
    /// says when it runs.
    ///
    /// # Errors
    ///
    /// Why the down failed.
    fn down(&self, input: Self::Input, step: Uuid) -> Result<(), String>;
}

/// A processor's up over JSON: the payload read into its input, its output written back.
trait Up: Send + Sync {
    fn up(&self, payload: &str, step: Uuid) -> Result<Value, String>;
    fn query(&self) -> bool;
}

impl<P: Processor> Up for P {
    fn up(&self, payload: &str, step: Uuid) -> Result<Value, String> {
        let payload: Value = serde_json::from_str(payload).map_err(|e| e.to_string())?;
        let input = serde_json::from_value(payload).map_err(|e| e.to_string())?;
        let output = Processor::up(self, input, step)?;
        serde_json::to_value(output).map_err(|e| e.to_string())
    }

    fn query(&self) -> bool {
        Processor::query(self)
    }
}

/// Why a registration was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// A processor is registered under this name already.
    Name(String),
    /// A processor is registered under this number already.
    Number(u16),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Name(name) => write!(f, "a processor is registered as {name} already"),
            Self::Number(number) => write!(f, "a processor is registered under {number} already"),
        }
    }
}

impl std::error::Error for Refused {}

/// One registered processor.
struct Registered<T> {
    name: String,
    ty: T,
    number: u16,
    processor: Box<dyn Up>,
}

/// The app's one list of name, number and processor. `T` is the app's `ty`, whose `u16` is the
/// processor's number.
pub struct Registry<T> {
    list: Vec<Registered<T>>,
}

impl<T> Default for Registry<T> {
    fn default() -> Self {
        Self { list: Vec::new() }
    }
}

impl<T> fmt::Debug for Registry<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list = self.list.iter().map(|r| (r.name.as_str(), r.number));
        f.debug_list().entries(list).finish()
    }
}

impl<T: Copy + Into<u16>> Registry<T> {
    /// Registers `processor` under `name` and `ty`.
    ///
    /// # Errors
    ///
    /// A name or a number given before; the list keeps the first.
    pub fn register<P: Processor>(
        &mut self,
        name: &str,
        ty: T,
        processor: P,
    ) -> Result<(), Refused> {
        let number = ty.into();
        if self.list.iter().any(|r| r.name == name) {
            return Err(Refused::Name(name.to_owned()));
        }
        if self.list.iter().any(|r| r.number == number) {
            return Err(Refused::Number(number));
        }
        self.list.push(Registered {
            name: name.to_owned(),
            ty,
            number,
            processor: Box::new(processor),
        });
        Ok(())
    }

    /// The `ty` of the processor registered as `name`.
    #[must_use]
    pub fn ty(&self, name: &str) -> Option<T> {
        self.list.iter().find(|r| r.name == name).map(|r| r.ty)
    }

    /// The `ty` of every registered processor, in the order registered.
    pub fn tys(&self) -> impl Iterator<Item = T> + '_ {
        self.list.iter().map(|r| r.ty)
    }

    /// Whether the processor numbered `number` says it is a query; `None` when none is.
    #[must_use]
    pub fn query(&self, number: u16) -> Option<bool> {
        let registered = self.list.iter().find(|r| r.number == number);
        registered.map(|r| r.processor.query())
    }

    /// Runs the up of the processor numbered `number` on `payload`, an event's data as JSON text,
    /// handing it `step`; its result as JSON.
    ///
    /// # Errors
    ///
    /// `no processor` when none is numbered `number`; serde's message when the payload does not
    /// read into the processor's input, and its up is not run; the up's failure; or serde's
    /// message when its output does not write as JSON.
    pub fn up(&self, number: u16, payload: &str, step: Uuid) -> Result<Value, String> {
        let registered = self.list.iter().find(|r| r.number == number);
        let registered = registered.ok_or_else(|| "no processor".to_owned())?;
        registered.processor.up(payload, step)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use uuid::Uuid;

    use super::{Processor, Refused, Registry};

    #[derive(Deserialize)]
    struct Text {
        text: String,
    }

    #[derive(Serialize)]
    struct Upper {
        upper: String,
        step: Uuid,
    }

    /// Uppercases a text, giving back the step's id it was handed; counts its ups.
    #[derive(Default)]
    struct Shout(Arc<AtomicUsize>);

    impl Processor for Shout {
        type Input = Text;
        type Output = Upper;
        fn up(&self, input: Text, step: Uuid) -> Result<Upper, String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            if input.text.is_empty() {
                return Err("nothing to shout".to_owned());
            }
            let upper = input.text.to_uppercase();
            Ok(Upper { upper, step })
        }
        fn down(&self, _: Text, _: Uuid) -> Result<(), String> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_name_or_number_is_refused_and_the_first_kept() {
        let mut registry = Registry::<u16>::default();
        assert_eq!(registry.register("shout", 10, Shout::default()), Ok(()));
        assert_eq!(
            registry.register("shout", 11, Shout::default()),
            Err(Refused::Name("shout".to_owned()))
        );
        assert_eq!(
            registry.register("other", 10, Shout::default()),
            Err(Refused::Number(10))
        );
        assert_eq!(registry.ty("shout"), Some(10));
        assert_eq!(registry.ty("other"), None);
        assert_eq!(registry.tys().collect::<Vec<_>>(), [10]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_up_is_handed_the_step_and_its_result_is_its_output_as_json() {
        let mut registry = Registry::<u16>::default();
        registry.register("shout", 10, Shout::default()).unwrap();
        let step = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001);

        let result = registry.up(10, r#"{"text": "hi"}"#, step);

        assert_eq!(result, Ok(json!({ "upper": "HI", "step": step })));
        let failed = registry.up(10, r#"{"text": ""}"#, step);
        assert_eq!(failed, Err("nothing to shout".into()));
        assert_eq!(registry.up(11, "{}", step), Err("no processor".into()));
    }

    #[tokio::test(start_paused = true)]
    async fn a_payload_that_does_not_fit_gets_serdes_message_and_the_up_is_not_run() {
        let ups = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::<u16>::default();
        registry.register("shout", 10, Shout(ups.clone())).unwrap();

        let five = registry.up(10, r#"{"text": 5}"#, Uuid::nil());
        let missing = registry.up(10, r#"{"txt": "hi"}"#, Uuid::nil());

        let five_said = "invalid type: integer `5`, expected a string";
        assert_eq!(five, Err(five_said.into()));
        assert_eq!(missing, Err("missing field `text`".into()));
        assert_eq!(ups.load(Ordering::SeqCst), 0);
    }
}
