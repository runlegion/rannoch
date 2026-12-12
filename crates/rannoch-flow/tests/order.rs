//! The flows in `tests/flows`, read from the directory the settings name: an order is
//! accepted, then paid, and what payment gives decides what is sent on.

use std::path::Path;
use std::sync::{Arc, OnceLock};

use rannoch_core::{Event, Status, clock};
use rannoch_flow::{Flows, Processors};
use rannoch_processor::{Data, Processor, state};
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Marks the data with what was done.
struct Mark(&'static str);

impl Processor for Mark {
    fn run(&self, _: &Data) -> std::result::Result<Data, String> {
        Ok([(self.0.to_owned(), json!(true))].into_iter().collect())
    }
}

/// Takes payment: reads the card and says whether it paid.
struct Charge;

impl Processor for Charge {
    fn run(&self, data: &Data) -> std::result::Result<Data, String> {
        let card = data
            .get("card")
            .and_then(Value::as_str)
            .ok_or("the order has no card")?;
        Ok([("paid".to_owned(), json!(card == "ok"))]
            .into_iter()
            .collect())
    }
}

fn processors() -> Processors {
    let mut processors = Processors::new();
    processors.insert("accept".to_owned(), Arc::new(Mark("accepted")));
    processors.insert("pay".to_owned(), Arc::new(Charge));
    processors.insert("ship".to_owned(), Arc::new(Mark("shipped")));
    processors
}

/// The app's flows, by way of its settings file, which the first test to ask loads.
fn flows() -> Result<Flows<u16>> {
    static SETTINGS: OnceLock<bool> = OnceLock::new();
    let loaded = SETTINGS.get_or_init(|| {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/flows");
        let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join("order.toml");
        std::fs::write(&file, format!("[flow]\ndir = \"{dir}\"\n")).is_ok()
            && rannoch_settings::load(&file).is_ok()
    });
    if !loaded {
        return Err("the settings did not load".into());
    }
    Ok(Flows::load(&processors())?)
}

fn event(ty: u16, data: &Value) -> Event<u16, String> {
    Event {
        id: clock::new_id(),
        source: None,
        ty,
        data: data.to_string(),
        run_at: None,
        status: Status::Added,
    }
}

#[tokio::test(start_paused = true)]
async fn a_flows_first_event_runs_its_first_step_and_sends_the_event_for_the_second() -> Result<()>
{
    let order = event(1, &json!({"data": {"order": 7, "card": "ok"}}));
    let sent = flows()?.run(&order).map_err(|failure| failure.reason)?;

    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].ty, 1);
    assert_eq!(sent[0].source, Some(order.id));
    let payload = state(&sent[0].data)?;
    assert_eq!(payload.step.as_deref(), Some("2"));
    assert_eq!(payload.data.get("accepted"), Some(&json!(true)));
    assert_eq!(payload.data.get("order"), Some(&json!(7)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_branch_sends_the_next_of_the_case_its_field_equals_shaped_from_the_data() -> Result<()> {
    let pay = event(1, &json!({"step": "2", "data": {"order": 7, "card": "ok"}}));
    let sent = flows()?.run(&pay).map_err(|failure| failure.reason)?;

    assert_eq!(
        sent.len(),
        1,
        "pay is the last step, so only its next goes on"
    );
    assert_eq!(sent[0].ty, 2);
    assert_eq!(sent[0].source, Some(pay.id));
    assert_eq!(sent[0].run_at, None);
    let payload = state(&sent[0].data)?;
    assert_eq!(payload.step, None, "the first event of the ship flow");
    assert_eq!(
        Value::Object(payload.data),
        json!({"order": 7, "by": "post"})
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_branch_with_no_matching_case_sends_its_else_due_after_its_delay() -> Result<()> {
    let pay = event(
        1,
        &json!({"step": "2", "data": {"order": 7, "card": "declined"}}),
    );
    let sent = flows()?.run(&pay).map_err(|failure| failure.reason)?;

    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].ty, 3);
    assert_eq!(
        sent[0].run_at,
        Some(clock::now() + chrono::Duration::milliseconds(60_000))
    );
    let payload = state(&sent[0].data)?;
    assert_eq!(
        payload.data.get("paid"),
        Some(&json!(false)),
        "no shape: all the data"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_last_step_with_no_next_ends_the_flow_and_a_flow_with_no_steps_sends_nothing()
-> Result<()> {
    let flows = flows()?;
    let ship = event(2, &json!({"data": {"order": 7}}));
    assert!(
        flows
            .run(&ship)
            .map_err(|failure| failure.reason)?
            .is_empty()
    );
    let chase = event(3, &json!({"data": {"order": 7}}));
    assert!(
        flows
            .run(&chase)
            .map_err(|failure| failure.reason)?
            .is_empty()
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failed_step_gives_the_failure_for_the_events_minus_one() -> Result<()> {
    let flows = flows()?;
    let pay = event(1, &json!({"step": "2", "data": {"order": 7}}));
    let failure = flows.run(&pay).err().ok_or("pay ran with no card")?;
    assert_eq!(failure.step.as_deref(), Some("2"));
    assert_eq!(failure.reason, "the order has no card");

    let lost = event(1, &json!({"step": "9", "data": {}}));
    let failure = flows.run(&lost).err().ok_or("step 9 ran")?;
    assert_eq!(failure.reason, "order has no step 9");

    let unknown = event(40, &json!({"data": {}}));
    let failure = flows.run(&unknown).err().ok_or("ty 40 ran")?;
    assert_eq!(failure.reason, "no flow is for this event's type");
    Ok(())
}
