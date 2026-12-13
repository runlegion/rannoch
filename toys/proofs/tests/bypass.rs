//! Document 01a26ce9-cd73-7441-b111-acc48171c6df, claims 1 and 4: a lane with bypass = true
//! answers a query processor at once and leaves no trace in `_events`. The settings give the lane
//! `reads`, bypass, listing `near`'s ty, a query.

mod common;

use std::time::Duration;

use common::*;
use rannoch_toy_proofs::Ty;
use serde_json::json;

const LANES: &str = "[lane.reads]\ntys = [30]\nbypass = true\n";

/// Starts the app with an event run first, so the store is shown live; the rows then.
async fn live(name: &str) -> Result<(World, rannoch_toy_proofs::App, usize)> {
    settings(LANES)?;
    let world = World::with(name, &[("one.json", ONE)])?;
    let app = world.start()?;
    send(&app, READ, json!({ "text": "hello" }))?;
    let rows = settle(&world.db, |rows| has(rows, READ, 2)).await?;
    Ok((world, app, rows.len()))
}

#[tokio::test(start_paused = true)]
async fn c3_1_a_query_of_a_ty_on_a_bypass_lane_gets_the_processors_output_and_events_gains_no_row()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (world, app, before) = live("c3_1").await?;

    let answer = app
        .sender()
        .query(Ty(NEAR), json!({ "text": "cat" }))?
        .await?;
    // Past any lane's heartbeat, then shut down: every heap is written by then.
    tokio::time::sleep(Duration::from_secs(1)).await;
    app.stop().await?;
    let after = rows(&world.db)?.len();
    let near: Vec<_> = world
        .script
        .entered()
        .into_iter()
        .filter(|(n, _)| *n == "near")
        .collect();
    println!("answer: {answer:?}; rows before {before}, after {after}; near entered {near:?}");

    assert_eq!(answer, Ok(json!({ "near": ["cats"] })));
    assert_eq!(after, before);
    assert_eq!(near, [("near", "up")]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c3_4_a_query_whose_data_does_not_fit_fails_with_serdes_message_and_events_gains_no_row()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (world, app, before) = live("c3_4").await?;

    let data = json!({ "txt": 1 });
    let answer = app.sender().query(Ty(NEAR), data.clone())?.await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    app.stop().await?;
    let after = rows(&world.db)?.len();
    let serde = match serde_json::from_value::<Text>(data) {
        Ok(_) => return Err("the data fits".into()),
        Err(e) => e.to_string(),
    };
    let near: Vec<_> = world
        .script
        .entered()
        .into_iter()
        .filter(|(n, _)| *n == "near")
        .collect();
    println!(
        "answer: {answer:?}; serde: {serde:?}; rows before {before}, after {after}; near entered {near:?}"
    );

    assert_eq!(answer, Err(serde));
    assert_eq!(after, before);
    assert_eq!(near, [] as [(&str, &str); 0]);
    Ok(())
}
