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
//! The ontology reports each node it writes to or takes a row back from during an up or a down
//! with [`wrote`]. When the up or the down returns, whether it worked, failed or panicked, the
//! base folds those nodes into the registry's warm hoods, [`Registry::hoods`], before the step's
//! 2 or -1 is sent; a panic goes on once the fold is done. A write not reported is never folded.
//!
//! The app registers each processor under a name, which a flow file calls it by, and a number,
//! its `ty`, which is in every `_events` row for it and never changes. The registry refuses a
//! name or a number given before, and makes up no number. The same code at two places in the
//! wiring is registered twice, under two names and two numbers.
//!
//! ```
//! use rannoch_processor::{Failure, Processor, Refused, Registry};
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
//! let unfit = registry.up(10, r#"{"txt": 5}"#, step);
//! assert_eq!(unfit, Err(Failure::NotRun("missing field `text`".into())));
//! assert_eq!(registry.down(10, r#"{"text": "hello"}"#, step), Ok(()));
//! # Ok::<(), Refused>(())
//! ```

use std::cell::RefCell;
use std::fmt;
use std::panic::{self, AssertUnwindSafe};

use rannoch_graph::Hoods;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use uuid::Uuid;

thread_local! {
    /// What the ontology reported during the up or the down running on this thread; none while
    /// no up or down runs on it.
    static WROTE: RefCell<Option<Vec<(String, String, String)>>> = const { RefCell::new(None) };
}

/// The ontology's report that, during an up or a down, it wrote to or took a row back from the
/// node `node`: a row of its table `table` whose `column`, a column a walk goes from, holds
/// `node`. It must be called on the thread the up or the down runs on, while it runs, once the
/// write is committed; when the up or the down returns, the base folds it into the registry's
/// warm hoods. A report made at any other time, or on any other thread, is not kept: it is
/// logged as an error, for that write will not be folded.
pub fn wrote(table: &str, column: &str, node: &str) {
    let kept = WROTE.with(|wrote| {
        let mut wrote = wrote.borrow_mut();
        let run = wrote.as_mut()?;
        run.push((table.to_owned(), column.to_owned(), node.to_owned()));
        Some(())
    });
    if kept.is_none() {
        log::error!(
            "a write to {table}.{column} at {node} was reported outside an up or a down, or on \
             another thread than its own: it will not be folded into any hood"
        );
    }
}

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

/// Why a processor's up or down gave no result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// Its code was not run: no processor is numbered so, or the payload does not read into its
    /// input.
    NotRun(String),
    /// Its code ran and failed, or the up's output does not write as JSON.
    Ran(String),
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotRun(why) | Self::Ran(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Failure {}

/// A processor's up and down over JSON: the payload read into its input, its output written back.
trait Step: Send + Sync {
    fn up(&self, payload: &str, step: Uuid) -> Result<Value, Failure>;
    fn down(&self, payload: &str, step: Uuid) -> Result<(), Failure>;
    fn query(&self) -> bool;
}

/// `payload` read into `I`, or serde's message.
fn input<I: DeserializeOwned>(payload: &str) -> Result<I, Failure> {
    let unfit = |e: serde_json::Error| Failure::NotRun(e.to_string());
    let payload: Value = serde_json::from_str(payload).map_err(unfit)?;
    serde_json::from_value(payload).map_err(unfit)
}

impl<P: Processor> Step for P {
    fn up(&self, payload: &str, step: Uuid) -> Result<Value, Failure> {
        let output = Processor::up(self, input(payload)?, step).map_err(Failure::Ran)?;
        serde_json::to_value(output).map_err(|e| Failure::Ran(e.to_string()))
    }

    fn down(&self, payload: &str, step: Uuid) -> Result<(), Failure> {
        Processor::down(self, input(payload)?, step).map_err(Failure::Ran)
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
    processor: Box<dyn Step>,
}

/// The app's one list of name, number and processor, and the warm hoods its ups and downs are
/// folded into. `T` is the app's `ty`, whose `u16` is the processor's number.
pub struct Registry<T> {
    list: Vec<Registered<T>>,
    hoods: Hoods,
}

impl<T> Default for Registry<T> {
    /// No processor, and `Hoods::default`, which reads the decay time from the loaded settings.
    fn default() -> Self {
        Self {
            list: Vec::new(),
            hoods: Hoods::default(),
        }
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
    /// handing it `step`; its result as JSON. What the ontology reported during it is folded
    /// into [`Registry::hoods`] when it returns, worked, failed or panicked.
    ///
    /// # Errors
    ///
    /// [`Failure::NotRun`] with `no processor` when none is numbered `number`, or with serde's
    /// message when the payload does not read into the processor's input, and its up is not run;
    /// [`Failure::Ran`] with the up's failure, or with serde's message when its output does not
    /// write as JSON.
    pub fn up(&self, number: u16, payload: &str, step: Uuid) -> Result<Value, Failure> {
        let processor = &self.find(number)?.processor;
        self.folding(|| processor.up(payload, step))
    }

    /// Runs the down of the processor numbered `number` on `payload`, the payload its up was
    /// given as JSON text, handing it `step`, the id its up was given. What the ontology reported
    /// during it is folded as [`Registry::up`] folds.
    ///
    /// # Errors
    ///
    /// [`Failure::NotRun`] as [`Registry::up`] gives it, and the down is not run;
    /// [`Failure::Ran`] with the down's failure.
    pub fn down(&self, number: u16, payload: &str, step: Uuid) -> Result<(), Failure> {
        let processor = &self.find(number)?.processor;
        self.folding(|| processor.down(payload, step))
    }

    /// The warm hoods every up and down is folded into: the app walks through them.
    #[must_use]
    pub fn hoods(&self) -> &Hoods {
        &self.hoods
    }

    /// Runs `call`, an up or a down, then folds what the ontology reported during it into the
    /// hoods, whether it worked, failed or panicked; a panic goes on once the fold is done.
    fn folding<R>(&self, call: impl FnOnce() -> R) -> R {
        let outer = WROTE.with(|wrote| wrote.replace(Some(Vec::new())));
        let ran = panic::catch_unwind(AssertUnwindSafe(call));
        let wrote = WROTE.with(|wrote| wrote.replace(outer)).unwrap_or_default();
        if !wrote.is_empty() {
            self.hoods.fold(&wrote);
        }
        ran.unwrap_or_else(|panicked| panic::resume_unwind(panicked))
    }

    /// The processor numbered `number`, or `no processor`.
    fn find(&self, number: u16) -> Result<&Registered<T>, Failure> {
        let registered = self.list.iter().find(|r| r.number == number);
        registered.ok_or_else(|| Failure::NotRun("no processor".to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use uuid::Uuid;

    use super::{Failure, Processor, Refused, Registry};

    #[derive(Deserialize)]
    struct Text {
        text: String,
    }

    #[derive(Serialize)]
    struct Upper {
        upper: String,
        step: Uuid,
    }

    /// Uppercases a text, giving back the step's id it was handed; counts its ups, and notes each
    /// text and step its down is handed.
    #[derive(Default)]
    struct Shout(Arc<AtomicUsize>, Arc<std::sync::Mutex<Vec<(String, Uuid)>>>);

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
        fn down(&self, input: Text, step: Uuid) -> Result<(), String> {
            if input.text.is_empty() {
                return Err("nothing to take back".to_owned());
            }
            self.1.lock().unwrap().push((input.text, step));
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
        assert_eq!(failed, Err(Failure::Ran("nothing to shout".into())));
        let none = registry.up(11, "{}", step);
        assert_eq!(none, Err(Failure::NotRun("no processor".into())));
    }

    #[tokio::test(start_paused = true)]
    async fn a_payload_that_does_not_fit_gets_serdes_message_and_the_up_is_not_run() {
        let ups = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::<u16>::default();
        let shout = Shout(ups.clone(), Arc::default());
        registry.register("shout", 10, shout).unwrap();

        let five = registry.up(10, r#"{"text": 5}"#, Uuid::nil());
        let missing = registry.up(10, r#"{"txt": "hi"}"#, Uuid::nil());

        let five_said = "invalid type: integer `5`, expected a string";
        assert_eq!(five, Err(Failure::NotRun(five_said.into())));
        assert_eq!(missing, Err(Failure::NotRun("missing field `text`".into())));
        assert_eq!(ups.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_down_is_handed_the_payload_and_the_step_and_does_not_run_on_a_payload_that_does_not_fit()
     {
        let downs = Arc::default();
        let mut registry = Registry::<u16>::default();
        let shout = Shout(Arc::default(), Arc::clone(&downs));
        registry.register("shout", 10, shout).unwrap();
        let step = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0002);

        let done = registry.down(10, r#"{"text": "hi"}"#, step);
        let failed = registry.down(10, r#"{"text": ""}"#, step);
        let unfit = registry.down(10, r#"{"txt": "hi"}"#, step);
        let none = registry.down(11, r#"{"text": "hi"}"#, step);

        assert_eq!(done, Ok(()));
        assert_eq!(failed, Err(Failure::Ran("nothing to take back".into())));
        assert_eq!(unfit, Err(Failure::NotRun("missing field `text`".into())));
        assert_eq!(none, Err(Failure::NotRun("no processor".into())));
        assert_eq!(*downs.lock().unwrap(), [("hi".to_owned(), step)]);
    }

    /// What the tests log, by level and line.
    struct Lines(std::sync::Mutex<Vec<(log::Level, String)>>);

    impl log::Log for Lines {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }
        fn log(&self, record: &log::Record<'_>) {
            let line = (record.level(), record.args().to_string());
            self.0.lock().unwrap().push(line);
        }
        fn flush(&self) {}
    }

    static LINES: Lines = Lines(std::sync::Mutex::new(Vec::new()));

    /// Reports a write to `own` on its up's thread, and one to `other` from a thread of its own.
    struct Elsewhere;

    impl Processor for Elsewhere {
        type Input = serde_json::Value;
        type Output = ();
        fn up(&self, _: serde_json::Value, _: Uuid) -> Result<(), String> {
            super::wrote("links", "from_id", "own");
            std::thread::scope(|scope| {
                scope.spawn(|| super::wrote("links", "from_id", "other"));
            });
            Ok(())
        }
        fn down(&self, _: serde_json::Value, _: Uuid) -> Result<(), String> {
            Ok(())
        }
    }

    /// FR-RANNOCH-154: a report made outside an up or a down, or on a thread that is not the
    /// run's, is not kept, and is logged as an error saying its write will not be folded; the
    /// run's own report is kept and logs nothing.
    #[tokio::test(start_paused = true)]
    async fn a_report_outside_a_run_or_off_its_thread_is_not_kept_and_is_logged() {
        log::set_logger(&LINES).unwrap();
        log::set_max_level(log::LevelFilter::Error);
        for i in 0..1_000 {
            super::wrote("links", "from_id", &format!("n{i}"));
        }
        assert!(super::WROTE.with(|wrote| wrote.borrow().is_none()));

        let mut registry = Registry::<u16>::default();
        registry.register("elsewhere", 1, Elsewhere).unwrap();
        assert_eq!(
            registry.up(1, "null", Uuid::nil()),
            Ok(serde_json::Value::Null)
        );
        let lines = LINES.0.lock().unwrap();
        let lost = |node: &str| {
            let at = format!("links.from_id at {node} ");
            let lost = lines.iter().filter(|(level, line)| {
                *level == log::Level::Error
                    && line.contains(&at)
                    && line.ends_with("it will not be folded into any hood")
            });
            lost.count()
        };
        assert_eq!(lost("n999"), 1);
        assert_eq!(lost("other"), 1);
        assert_eq!(lost("own"), 0);
        assert_eq!(lines.len(), 1_001);
    }
}
