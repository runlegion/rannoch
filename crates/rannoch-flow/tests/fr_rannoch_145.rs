//! FR-RANNOCH-145's three scenarios of `tests/features/fr_rannoch_145.feature`, one test each, over
//! the real store and queue: the app's processors registered, wired by the flow files the test
//! writes into the folder its settings name.

mod common;

use common::{
    ACCEPT, BRANCH, CHECK, PIPE, READ, REJECT, Result, World, events, has, one_at_a_time,
    sent_from, settle, show, statuses, write_flow,
};
use serde_json::{Value, json};

#[tokio::test(start_paused = true)]
async fn a_builder_wires_a_flow_in_a_file() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given an app builder who has written a flow file that wires three of the app's processors
    // one after another
    let world = World::new("wires", &[("pipe.json", PIPE)])?;

    // When the app starts and sends an event for the first
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    let rows = settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    show(&rows);

    // Then the three processors run in the order the file gives, and the run ends after the third
    let ran: Vec<&str> = world.script.entered().iter().map(|e| e.0).collect();
    assert_eq!(ran, ["read", "check", "accept"]);
    let events = events(&rows);
    let tys: Vec<u16> = events.iter().map(|e| e.ty).collect();
    assert_eq!(tys, [READ, CHECK, ACCEPT]);
    let last = events[2];
    assert_eq!(sent_from(&rows, last.id), [] as [&common::Record; 0]);
    let ended = statuses(&rows, last.id);
    assert_eq!(ended.last(), Some(&(2, json!({ "accepted": "hello" }))));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_flow_chooses_its_way_by_a_steps_result() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given a flow file in which a checking step is followed by one processor when its result
    // says ok and by another otherwise
    let world = World::new("chooses", &[("intake.json", BRANCH)])?;
    let app = world.start()?;

    // When the app sends one event the check accepts and one it does not
    app.send(READ, json!({ "text": "hello" }))?;
    app.send(READ, json!({ "text": "hi" }))?;
    let rows = settle(&world.db, |rows| {
        has(rows, ACCEPT, 2) && has(rows, REJECT, 2)
    })
    .await?;
    app.stop().await?;
    show(&rows);

    // Then the accepted one goes on to the first processor and the other one to the second
    let ended = |ty| {
        let event = events(&rows).into_iter().find(|e| e.ty == ty);
        event.map(|e| statuses(&rows, e.id).pop().map(|s| s.1))
    };
    assert_eq!(ended(ACCEPT), Some(Some(json!({ "accepted": "hello" }))));
    assert_eq!(ended(REJECT), Some(Some(json!({ "rejected": "hi" }))));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_builder_rewires_a_flow_without_a_build() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given a running app whose flow file sends a step's result to one processor
    let to_accept = r#"{ "name": "rewired", "steps": [ { "do": "read", "next": "accept" }, { "do": "accept" } ] }"#;
    let to_reject = r#"{ "name": "rewired", "steps": [ { "do": "read", "next": "reject" }, { "do": "reject" } ] }"#;
    let world = World::new("rewires", &[("rewired.json", to_accept)])?;
    let app = world.start()?;
    app.send(READ, json!({ "text": "before" }))?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;

    // When the builder edits the file to send it to another of the app's processors, and
    // restarts the app without building it
    write_flow("rewired.json", to_reject)?;
    app.stop().await?;
    let app = world.start()?;

    // Then the next event's run follows the edited file
    app.send(READ, json!({ "text": "after" }))?;
    let rows = settle(&world.db, |rows| has(rows, REJECT, 2)).await?;
    app.stop().await?;
    show(&rows);
    let followed: Vec<(Value, Vec<u16>)> = events(&rows)
        .into_iter()
        .filter(|e| e.ty == READ)
        .map(|e| {
            (
                e.data["text"].clone(),
                sent_from(&rows, e.id).iter().map(|n| n.ty).collect(),
            )
        })
        .collect();
    assert_eq!(
        followed,
        [
            (json!("before"), vec![ACCEPT]),
            (json!("after"), vec![REJECT])
        ]
    );
    Ok(())
}
