//! A flow shown on an order: accept, take payment, ship.

use chrono::{DateTime, Utc};
use rannoch_core::{Event, Status, clock};
use rannoch_flow::{Flow, Flows, Next, Step};
use rannoch_processor::{Data, Failure, Processor, state};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Ty {
    Order,
    Signup,
    Refund,
}

const REMIND_AT: i64 = 1_797_120_000;

/// Marks the data with what was done. One processor, assigned to steps of two flows.
struct Mark(&'static str);

impl Processor for Mark {
    fn run(&self, _: &Data) -> Result<Data, String> {
        Ok([(self.0.to_owned(), json!(true))].into_iter().collect())
    }
}

/// Takes payment: reads the card and says whether it paid.
struct Charge;

impl Processor for Charge {
    fn run(&self, data: &Data) -> Result<Data, String> {
        let card = data
            .get("card")
            .and_then(Value::as_str)
            .ok_or("the order has no card")?;
        Ok([("paid".to_owned(), json!(card == "ok"))]
            .into_iter()
            .collect())
    }
}

fn remind_at(data: &Data) -> DateTime<Utc> {
    data.get("remind_at")
        .and_then(Value::as_i64)
        .and_then(|at| DateTime::from_timestamp(at, 0))
        .unwrap_or(DateTime::UNIX_EPOCH)
}

/// The order flow: its steps, the processor assigned to each, and what is next after each.
fn orders() -> Result<Flow<Ty>, String> {
    Flow::new(
        Ty::Order,
        [
            Step::new("accept", Mark("accepted"), Next::to("pay")),
            Step::new(
                "pay",
                Charge,
                Next::if_else(
                    |data| data.get("paid") == Some(&json!(true)),
                    Next::to("ship"),
                    Next::to("refuse"),
                ),
            ),
            Step::new(
                "ship",
                Mark("shipped"),
                Next::when(remind_at, Next::to("remind")),
            ),
            Step::new("refuse", Mark("refused"), Next::End),
            Step::new("remind", Mark("reminded"), Next::End),
        ],
    )
}

fn signups() -> Result<Flow<Ty>, String> {
    Flow::new(
        Ty::Signup,
        [
            Step::new("welcome", Mark("welcomed"), Next::to("verify")),
            Step::new("verify", Mark("verified"), Next::End),
        ],
    )
}

/// An event as an app sends it to start a flow: its payload has only `data`.
fn first(ty: Ty, data: &Value) -> Event<Ty, String> {
    Event {
        id: Uuid::nil(),
        source: None,
        ty,
        data: json!({ "data": data }).to_string(),
        run_at: None,
        status: Status::Added,
    }
}

fn order(card: &str) -> Event<Ty, String> {
    first(
        Ty::Order,
        &json!({ "order": 7, "card": card, "remind_at": REMIND_AT }),
    )
}

/// What rannoch does to an event at accept, as far as a flow can see: it sets the id.
fn accept(mut event: Event<Ty, String>) -> Event<Ty, String> {
    event.id = clock::new_id();
    event
}

/// An accepted event for the step `step`, with this data.
fn at(step: &str, data: &Value) -> Event<Ty, String> {
    let mut event = accept(first(Ty::Order, data));
    event.data = json!({ "step": step, "data": data }).to_string();
    event
}

/// Runs a first event to the end of its flow, one event and one step at a time, and gives every
/// event in order: the flow's record.
fn record(flow: &Flow<Ty>, first: Event<Ty, String>) -> Result<Vec<Event<Ty, String>>, String> {
    let mut events = vec![accept(first)];
    while let Some(next) = events
        .last()
        .map(|event| flow.run(event))
        .transpose()?
        .flatten()
    {
        events.push(accept(next));
    }
    Ok(events)
}

/// The step each event is for, as its payload says.
fn steps(events: &[Event<Ty, String>]) -> Result<Vec<String>, String> {
    events
        .iter()
        .map(|event| state(&event.data).map(|payload| payload.step.unwrap_or_default()))
        .collect()
}

#[test]
fn one_event_runs_one_step_to_the_end_of_the_flow() -> Result<(), String> {
    let events = record(&orders()?, order("ok"))?;

    assert_eq!(steps(&events)?, ["", "pay", "ship", "remind"]);
    assert!(
        events.iter().all(|event| event.ty == Ty::Order),
        "every event has the flow's type"
    );
    assert_eq!(events[0].source, None);
    for pair in events.windows(2) {
        assert_eq!(
            pair[1].source,
            Some(pair[0].id),
            "each event's source is the one before"
        );
    }
    Ok(())
}

#[test]
fn each_steps_result_is_added_to_the_data() -> Result<(), String> {
    let events = record(&orders()?, order("ok"))?;
    let pay = state(&events[1].data)?;
    let remind = state(&events[3].data)?;

    assert_eq!(
        Value::Object(pay.data),
        json!({ "order": 7, "card": "ok", "remind_at": REMIND_AT, "accepted": true })
    );
    assert_eq!(
        Value::Object(remind.data),
        json!({
            "order": 7, "card": "ok", "remind_at": REMIND_AT,
            "accepted": true, "paid": true, "shipped": true
        })
    );
    Ok(())
}

#[test]
fn the_last_step_has_no_next() -> Result<(), String> {
    let remind = at("remind", &json!({ "order": 7 }));

    assert!(orders()?.run(&remind)?.is_none());
    Ok(())
}

#[test]
fn an_if_chooses_what_is_next() -> Result<(), String> {
    let events = record(&orders()?, order("declined"))?;

    assert_eq!(steps(&events)?, ["", "pay", "refuse"]);
    Ok(())
}

#[test]
fn a_when_gives_the_next_its_run_at() -> Result<(), String> {
    let events = record(&orders()?, order("ok"))?;
    let due: Vec<bool> = events.iter().map(|event| event.run_at.is_some()).collect();

    assert_eq!(due, [false, false, false, true]);
    assert_eq!(events[3].run_at, DateTime::from_timestamp(REMIND_AT, 0));
    Ok(())
}

#[test]
fn the_flow_keeps_nothing() -> Result<(), String> {
    let flow = orders()?;
    let event = accept(order("ok"));
    let once = flow.run(&event)?.ok_or("accept has a next")?;
    let again = flow.run(&event)?.ok_or("accept has a next")?;

    assert_eq!((once.source, once.data), (again.source, again.data));
    Ok(())
}

#[test]
fn a_failed_step_gives_its_step_and_its_reason() -> Result<(), String> {
    let pay = at("pay", &json!({ "order": 7 }));
    let failure = orders()?.run(&pay).err().ok_or("pay fails with no card")?;

    assert_eq!(
        failure.json(),
        r#"{"step":"pay","reason":"the order has no card"}"#
    );
    Ok(())
}

#[test]
fn a_payload_out_of_format_fails() -> Result<(), String> {
    let mut event = accept(order("ok"));
    event.data = r#"{ "order": 7 }"#.to_owned();

    assert_eq!(
        orders()?.run(&event).err(),
        Some(Failure {
            step: None,
            reason: "the payload's data is not a JSON object".to_owned()
        })
    );
    Ok(())
}

#[test]
fn a_step_the_flow_does_not_have_fails() -> Result<(), String> {
    let pack = at("pack", &json!({ "order": 7 }));

    assert_eq!(
        orders()?.run(&pack).err(),
        Some(Failure {
            step: Some("pack".to_owned()),
            reason: "the flow has no step of that name".to_owned()
        })
    );
    Ok(())
}

#[test]
fn a_flow_is_checked_when_it_is_made() {
    let made = |steps: Vec<Step>| Flow::new(Ty::Order, steps).err();

    assert_eq!(
        made(Vec::new()),
        Some("a flow has at least one step".to_owned())
    );
    assert_eq!(
        made(vec![
            Step::new("pay", Charge, Next::End),
            Step::new("pay", Mark("paid again"), Next::End),
        ]),
        Some("two steps are named pay".to_owned())
    );
    assert_eq!(
        made(vec![Step::new("pay", Charge, Next::to("ship"))]),
        Some("the next of pay names ship, which is not a step of the flow".to_owned())
    );
}

#[test]
fn an_events_type_names_its_flow() -> Result<(), String> {
    let flows = Flows::new([orders()?, signups()?])?;
    let signup = accept(first(Ty::Signup, &json!({ "name": "ada" })));
    let verify = flows.run(&signup)?.ok_or("welcome has a next")?;
    let payload = state(&verify.data)?;

    assert_eq!(verify.ty, Ty::Signup);
    assert_eq!(payload.step.as_deref(), Some("verify"));
    assert_eq!(
        Value::Object(payload.data),
        json!({ "name": "ada", "welcomed": true })
    );
    Ok(())
}

#[test]
fn one_type_has_one_flow() -> Result<(), String> {
    let twice = Flows::new([orders()?, orders()?]);

    assert_eq!(
        twice.err(),
        Some("two flows are for Order: one type, one flow".to_owned())
    );
    Ok(())
}

#[test]
fn an_event_with_no_flow_gives_the_reason() -> Result<(), String> {
    let flows = Flows::new([orders()?])?;
    let refund = accept(first(Ty::Refund, &json!({ "order": 7 })));

    assert_eq!(
        flows.run(&refund).err(),
        Some(Failure {
            step: None,
            reason: "no flow is for Refund".to_owned()
        })
    );
    Ok(())
}
