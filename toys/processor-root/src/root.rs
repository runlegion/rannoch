//! The root processor: the contract every processor implements, and the tools common to all of
//! them. It knows nothing of what any implementation does.

use rusqlite::Transaction;
use serde_json::Value;

/// One event as the queue hands it over.
pub struct Event {
    pub id: i64,
    pub ty: u16,
    pub data: Value,
}

/// The one thing every processor is: it takes an event and succeeds or fails. An `Err` is the
/// event's -1; the system retries it by its own settings.
pub trait Processor: Send + Sync {
    fn process(&self, event: &Event, ctx: &mut Ctx<'_>) -> Result<(), String>;

    /// The named outlets this processor may put events on; the wiring maps each to an event type.
    fn outlets(&self) -> &'static [&'static str] {
        &[]
    }
}

/// What the root gives every process call: the event's own transaction, and emit.
pub struct Ctx<'a> {
    tx: &'a Transaction<'a>,
    now: i64,
    emits: Vec<(u16, Value, i64)>,
    outs: Vec<(String, Value, i64)>,
    answer: Option<Value>,
}

impl<'a> Ctx<'a> {
    pub fn new(tx: &'a Transaction<'a>, now: i64) -> Self {
        Self { tx, now, emits: Vec::new(), outs: Vec::new(), answer: None }
    }

    /// The queue's clock, in milliseconds, when this event runs.
    pub fn now(&self) -> i64 {
        self.now
    }

    /// The event's own transaction. Everything written here commits with the event's 2, or
    /// rolls back with its -1.
    pub fn store(&self) -> &Transaction<'a> {
        self.tx
    }

    /// An event sent with this event's 2.
    pub fn emit(&mut self, ty: u16, data: Value) {
        self.emits.push((ty, data, 0));
    }

    /// An event sent with this event's 2, due `delay_ms` later.
    pub fn emit_after(&mut self, ty: u16, data: Value, delay_ms: i64) {
        self.emits.push((ty, data, delay_ms));
    }

    /// An event put on the named outlet, sent with this event's 2 to the type the wiring maps it to.
    pub fn out(&mut self, outlet: &str, data: Value) {
        self.outs.push((outlet.to_owned(), data, 0));
    }

    /// As `out`, due `delay_ms` later.
    pub fn out_after(&mut self, outlet: &str, data: Value, delay_ms: i64) {
        self.outs.push((outlet.to_owned(), data, delay_ms));
    }

    /// A query's answer: what its caller gets back (round 7). An event's step has no caller.
    pub fn answer(&mut self, value: Value) {
        self.answer = Some(value);
    }

    /// The events put on outlets, and the answer: what a query's run needs (round 7).
    pub fn finish(self) -> (Vec<(String, Value, i64)>, Option<Value>) {
        (self.outs, self.answer)
    }

    pub fn into_emits(self) -> Vec<(u16, Value, i64)> {
        self.emits
    }

    /// The events emitted by type, and the events put on outlets.
    pub fn split(self) -> (Vec<(u16, Value, i64)>, Vec<(String, Value, i64)>) {
        (self.emits, self.outs)
    }
}

/// Common to processors that carry a flow in their payload: where the flow is, and the next
/// event with the payload moved on.
pub trait FlowState {
    fn state(&self) -> &str;
    fn at(self, state: &str) -> Value;
}

impl FlowState for Value {
    fn state(&self) -> &str {
        self.get("state").and_then(Value::as_str).unwrap_or("")
    }

    fn at(mut self, state: &str) -> Value {
        self["state"] = Value::from(state);
        self
    }
}
