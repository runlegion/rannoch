//! A retry whose failed attempt's -1 reaches disk after it, a case of FR-RANNOCH-147's "a retry":
//! check's lane writes its batches every 500 ms and the queue's first wait is 200 ms, the
//! README's example values, so check's retry, on the scheduled lane, is on disk and due before
//! its first attempt's -1 is. The retry still runs on its first attempt's payload, handed its
//! first attempt's id, and the flow goes on. This binary's settings set the lane and the wait,
//! loaded once for the process. The test runs the real store, rannoch, `Events` and the queue,
//! with the clock frozen.

mod common;

use common::{
    ACCEPT, CHECK, PIPE, READ, Result, World, events, has, is_down, one_at_a_time, rows, settings,
    settle, show, statuses,
};
use serde_json::{Value, json};

#[tokio::test(start_paused = true)]
async fn a_retry_on_disk_before_its_first_attempts_minus_1_runs_on_its_first_attempts_payload()
-> Result<()> {
    let _one = one_at_a_time().await;
    settings("[lane.slow]\ntys = [11]\nheartbeat_ms = 500\n\n[queue]\nfirst_wait_ms = 200\n")?;
    let world = World::new("heartbeat", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("check", 1);
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let checks: Vec<_> = events(&rows)
        .into_iter()
        .filter(|e| e.ty == CHECK && !is_down(e))
        .collect();
    let check_parts: Vec<_> = world
        .script
        .ran()
        .into_iter()
        .filter(|p| p.0 == "check")
        .collect();
    let measured = json!({ "text": "hello", "length": 5 });
    println!(
        "check ran: {check_parts:?}; held: {:?}",
        world.script.held()
    );

    assert_eq!(checks.len(), 2);
    let first = checks[0].id;
    assert_eq!(
        check_parts,
        [
            ("check", "up", first),
            ("check", "down", first),
            ("check", "up", first)
        ]
    );
    let held: Vec<(&str, Value)> = world.script.held();
    let checks_held = held.iter().filter(|(n, _)| *n == "check").count();
    assert_eq!(checks_held, 1);
    assert!(held.contains(&("check", measured)));
    let retry = statuses(&rows, checks[1].id);
    assert_eq!(retry.last().map(|s| s.0), Some(2));
    assert!(!rows.iter().any(is_down), "a down's event was sent");
    Ok(())
}
