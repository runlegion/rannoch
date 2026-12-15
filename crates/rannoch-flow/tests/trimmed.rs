//! FR-RANNOCH-147's taking back on a trimmed lane, a case no toy proved: read and check are on a
//! lane with `events_trim = true` (FR-RANNOCH-151), so each one's event is deleted with its
//! status rows once its 2 is durable; accept, on the default lane, never works. The take-back
//! runs accept's down, then stops at check's deleted event. The app's append is wrapped in
//! rannoch-events-trim's `Trimmed`, which reads this binary's lane settings, loaded once for the
//! process. The test runs the real store, rannoch, `Events` and the queue, with the clock frozen.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{
    ACCEPT, CHECK, PIPE, READ, Record, Result, World, events, is_down, one_at_a_time, registry,
    rows, settings, settle, show, statuses,
};
use rannoch_core::Append;
use rannoch_events_trim::Trimmed;
use serde_json::{Value, json};

#[tokio::test(start_paused = true)]
async fn a_take_back_on_a_trimmed_lane_stops_at_the_first_deleted_event() -> Result<()> {
    let _one = one_at_a_time().await;
    settings("[lane.trimmed]\ntys = [10, 11]\nevents_trim = true\n")?;
    let world = World::new("trimmed", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("accept", u32::MAX);
    let trimmed = |events| Arc::new(Trimmed::new(events)) as Arc<dyn Append<_, Value>>;
    let app = common::App::start_with(&world.db, registry(&world.script)?, trimmed)?;
    app.send(READ, json!({ "text": "hello" }))?;
    let accept_down_done = |rows: &[Record]| {
        rows.iter()
            .any(|r| is_down(r) && r.ty == ACCEPT && !statuses(rows, r.id).is_empty())
    };
    settle(&world.db, accept_down_done).await?;
    // Long enough for any further down's event to be sent and run.
    tokio::time::sleep(Duration::from_secs(5)).await;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let left: Vec<u16> = events(&rows)
        .into_iter()
        .filter(|e| !is_down(e))
        .map(|e| e.ty)
        .collect();
    let downs: Vec<(u16, Vec<i64>)> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| {
            let st = statuses(&rows, r.id).into_iter().map(|(s, _)| s).collect();
            (r.ty, st)
        })
        .collect();
    let parts = world.script.parts();
    let take_back: Vec<&str> = parts[parts.len() - 1..].iter().map(|p| p.0).collect();
    println!("events left: {left:?}; down's events: {downs:?}; parts: {parts:?}");

    // read's and check's events were trimmed; accept's three attempts are left.
    assert_eq!(left, [ACCEPT, ACCEPT, ACCEPT]);
    assert!(!rows.iter().any(|r| r.ty == READ || r.ty == CHECK));
    // accept's down ran and the take-back stopped there: no down for check or read.
    assert_eq!(downs, [(ACCEPT, vec![1, 2])]);
    assert_eq!(take_back, ["accept"]);
    assert!(!parts.iter().any(|p| p.1 == "down" && p.0 != "accept"));
    Ok(())
}
