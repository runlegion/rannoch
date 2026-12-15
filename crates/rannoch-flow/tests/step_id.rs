//! The toy's `weights_through_queue.rs`, case a and the ups of case b, run against the build: the
//! up is handed the id of its step's first attempt beside its input. The toy's links table and
//! its reads through rannoch-graph's steps are left out: those steps are gone with the action
//! layer, and the id the up is handed is the claim. rannoch-flow reads no store for it: it
//! depends on no SQLite crate, and hands the up the id of the root the queue gives the run.

mod common;

use common::{ONE, READ, Record, Result, World, events, has, one_at_a_time, rows, settle, show};
use serde_json::json;
use uuid::Uuid;

/// The ids of the events of `ty`, in id order: its first attempt, then each retry.
fn attempts(rows: &[Record], ty: u16) -> Vec<Uuid> {
    events(rows)
        .iter()
        .filter(|e| e.ty == ty)
        .map(|e| e.id)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_a_step_that_works_first_time_is_handed_its_own_events_id() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("a", &[("one.json", ONE)])?;
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let reads = attempts(&rows, READ);
    println!("attempts: {reads:?}; handed: {:?}", world.script.entered());
    assert_eq!(reads.len(), 1);
    assert_eq!(world.script.entered(), [("read", reads[0])]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn b_a_retrys_up_is_handed_its_first_attempts_id() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("b", &[("one.json", ONE)])?;
    world.script.fail_ups("read", 1);
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let reads = attempts(&rows, READ);
    println!("attempts: {reads:?}; handed: {:?}", world.script.entered());
    assert_eq!(reads.len(), 2);
    let first = reads[0];
    assert_eq!(world.script.entered(), [("read", first), ("read", first)]);
    Ok(())
}
