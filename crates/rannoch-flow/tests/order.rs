//! The flow's six lines, each shown on an order: accept, take payment, ship.

use chrono::{DateTime, TimeDelta, Utc};
use rannoch_core::{Event, Status, clock};
use rannoch_flow::{Flow, Next, Step};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Ty {
    Accept,
    Pay,
    Ship,
    Refuse,
    Remind,
}

#[derive(Debug, Clone, PartialEq)]
struct Order {
    card_ok: bool,
    remind_at: DateTime<Utc>,
    done: Vec<&'static str>,
}

fn order(card_ok: bool) -> Order {
    Order {
        card_ok,
        remind_at: DateTime::UNIX_EPOCH + TimeDelta::days(20_800),
        done: Vec::new(),
    }
}

/// A step: it does one thing to the data, and says nothing of what is next.
fn did(what: &'static str) -> impl Fn(&Order) -> Result<Order, String> + Send + Sync {
    move |order: &Order| {
        let mut order = order.clone();
        order.done.push(what);
        Ok(order)
    }
}

/// The app's flow: its steps, and what is next after each.
fn orders() -> Result<Flow<Ty, Order>, String> {
    Flow::new([
        Step::new(Ty::Accept, did("accepted"), Next::To(Ty::Pay)),
        Step::new(
            Ty::Pay,
            did("charged"),
            Next::if_else(
                |order: &Order| order.card_ok,
                Next::To(Ty::Ship),
                Next::To(Ty::Refuse),
            ),
        ),
        Step::new(
            Ty::Ship,
            did("shipped"),
            Next::when(|order: &Order| order.remind_at, Next::To(Ty::Remind)),
        ),
        Step::new(Ty::Refuse, did("refused"), Next::End),
        Step::new(Ty::Remind, did("reminded"), Next::End),
    ])
}

fn first(order: Order) -> Event<Ty, Order> {
    Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty::Accept,
        data: order,
        run_at: None,
        status: Status::Added,
    }
}

/// What rannoch does to an event at accept, as far as a flow can see: it sets the id.
fn accept(mut event: Event<Ty, Order>) -> Event<Ty, Order> {
    event.id = clock::new_id();
    event
}

/// Runs a first event to the end of its flow, one event and one step at a time, and gives every
/// event in order: the flow's record.
fn record(
    flow: &Flow<Ty, Order>,
    first: Event<Ty, Order>,
) -> Result<Vec<Event<Ty, Order>>, String> {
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

fn types(events: &[Event<Ty, Order>]) -> Vec<Ty> {
    events.iter().map(|event| event.ty).collect()
}

#[test]
fn one_event_runs_one_step_to_the_end_of_the_flow() -> Result<(), String> {
    let events = record(&orders()?, first(order(true)))?;

    assert_eq!(types(&events), [Ty::Accept, Ty::Pay, Ty::Ship, Ty::Remind]);
    assert_eq!(events[0].source, None);
    for pair in events.windows(2) {
        assert_eq!(
            pair[1].source,
            Some(pair[0].id),
            "each event's source is the one before"
        );
    }
    assert_eq!(events[3].data.done, ["accepted", "charged", "shipped"]);
    Ok(())
}

#[test]
fn the_last_step_has_no_next() -> Result<(), String> {
    let flow = orders()?;
    let remind = Event {
        ty: Ty::Remind,
        ..accept(first(order(true)))
    };

    assert!(flow.run(&remind)?.is_none());
    Ok(())
}

#[test]
fn an_if_chooses_what_is_next() -> Result<(), String> {
    let events = record(&orders()?, first(order(false)))?;

    assert_eq!(types(&events), [Ty::Accept, Ty::Pay, Ty::Refuse]);
    Ok(())
}

#[test]
fn a_when_gives_the_next_its_run_at() -> Result<(), String> {
    let events = record(&orders()?, first(order(true)))?;
    let due: Vec<bool> = events.iter().map(|event| event.run_at.is_some()).collect();

    assert_eq!(due, [false, false, false, true]);
    assert_eq!(events[3].run_at, Some(order(true).remind_at));
    Ok(())
}

#[test]
fn the_flow_keeps_nothing() -> Result<(), String> {
    let flow = orders()?;
    let event = accept(first(order(true)));
    let once = flow.run(&event)?.ok_or("accept has a next")?;
    let again = flow.run(&event)?.ok_or("accept has a next")?;

    assert_eq!(
        (once.ty, once.source, &once.data),
        (again.ty, again.source, &again.data)
    );
    Ok(())
}

#[test]
fn a_failed_step_gives_its_reason() -> Result<(), String> {
    let flow = Flow::new([Step::new(
        Ty::Pay,
        |_: &Order| Err("the card was declined".to_owned()),
        Next::End,
    )])?;
    let pay = Event {
        ty: Ty::Pay,
        ..accept(first(order(true)))
    };

    assert_eq!(
        flow.run(&pay).err(),
        Some("the card was declined".to_owned())
    );
    Ok(())
}

#[test]
fn an_event_with_no_step_gives_the_reason() -> Result<(), String> {
    let flow = Flow::new([Step::new(Ty::Accept, did("accepted"), Next::End)])?;
    let ship = Event {
        ty: Ty::Ship,
        ..accept(first(order(true)))
    };

    assert_eq!(
        flow.run(&ship).err(),
        Some("no step is for Ship".to_owned())
    );
    Ok(())
}

#[test]
fn one_type_has_one_step() {
    let twice = Flow::new([
        Step::new(Ty::Pay, did("charged"), Next::End),
        Step::new(Ty::Pay, did("charged again"), Next::End),
    ]);

    assert_eq!(
        twice.err(),
        Some("two steps are for Pay: one type, one step".to_owned())
    );
}
