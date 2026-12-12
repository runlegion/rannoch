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

/// A query: says what is near a place, from what is already known.
struct Near;

impl Processor for Near {
    fn run(&self, data: &Data) -> std::result::Result<Data, String> {
        let place = data
            .get("place")
            .and_then(Value::as_str)
            .ok_or("no place was asked about")?;
        Ok([("near".to_owned(), json!([format!("{place} depot")]))]
            .into_iter()
            .collect())
    }

    fn query(&self) -> bool {
        true
    }
}

fn processors() -> Processors {
    let mut processors = Processors::new();
    processors.insert("accept".to_owned(), Arc::new(Mark("accepted")));
    processors.insert("pay".to_owned(), Arc::new(Charge));
    processors.insert("ship".to_owned(), Arc::new(Mark("shipped")));
    processors.insert("near".to_owned(), Arc::new(Near));
    processors
}

/// The app's flows, by way of its settings file, which the first test to ask loads.
fn flows() -> Result<Flows<u16>> {
    static SETTINGS: OnceLock<bool> = OnceLock::new();
    let loaded = SETTINGS.get_or_init(|| {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/flows");
        let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join("order.toml");
        std::fs::write(
            &file,
            format!("[flow]\ndir = \"{dir}\"\n\n[lane.reads]\ntys = [9]\nbypass = true\n"),
        )
        .is_ok()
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
async fn a_branch_with_no_matching_case_sends_its_else() -> Result<()> {
    let pay = event(
        1,
        &json!({"step": "2", "data": {"order": 7, "card": "declined"}}),
    );
    let sent = flows()?.run(&pay).map_err(|failure| failure.reason)?;

    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].ty, 3);
    assert_eq!(sent[0].run_at, None);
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

#[tokio::test(start_paused = true)]
async fn a_query_is_answered_at_once_and_is_not_an_event() -> Result<()> {
    let flows = flows()?;
    let data = [("place".to_owned(), json!("north"))].into_iter().collect();
    let answer = flows.query(&9, data).map_err(|failure| failure.reason)?;
    assert_eq!(
        Value::Object(answer),
        json!({"place": "north", "near": ["north depot"]})
    );

    let sent = event(9, &json!({"data": {"place": "north"}}));
    let failure = flows
        .run(&sent)
        .err()
        .ok_or("a bypass ty ran as an event")?;
    assert_eq!(
        failure.reason,
        "near is in a bypass lane: it is asked, not sent"
    );

    let failure = flows
        .query(&1, Data::new())
        .err()
        .ok_or("an order was asked")?;
    assert_eq!(
        failure.reason,
        "order is not in a bypass lane: it is sent, not asked"
    );
    Ok(())
}

#[test]
fn a_bypass_lane_takes_only_queries_and_no_next() -> Result<()> {
    flows()?; // the settings, with ty 9 in a bypass lane
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("bypass");
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    std::fs::write(
        dir.join("near.json"),
        r#"{"name": "near", "ty": 9, "steps": [{"do": "accept"}, {"do": "near", "next": {"ty": 1}}]}"#,
    )?;

    let wrong = Flows::<u16>::read(&dir, &processors())
        .err()
        .ok_or("the flow was read")?;
    let lines: Vec<&str> = wrong.lines().collect();
    assert_eq!(lines.len(), 2, "{wrong}");
    assert!(lines[0].ends_with("near.json: ty 9 is in a bypass lane, and accept is not a query"));
    assert!(lines[1].ends_with("near.json: ty 9 is in a bypass lane, and near has a next"));
    Ok(())
}
