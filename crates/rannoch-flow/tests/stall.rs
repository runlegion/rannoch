//! Retries that wait do not hold back the scheduled lane, FR-RANNOCH-153's "An event with a
//! `run_at` does not run before its time, and runs once its time has come": three failed attempts
//! wait behind a long step on a lane of one worker, so their retries, due at once, wait for -1s
//! that do not come while it runs; an unrelated event due 2 s after the start still runs on time,
//! with the tests' first wait of 100 ms and with none. This binary's settings set the lane,
//! loaded once for the process. Each test runs the real
//! store, rannoch, `Events` and the queue, with the clock frozen; while the long step runs,
//! tokio does not move the frozen clock on its own, so the test moves it.

mod common;

use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use common::{
    App, ONE, READ, Result, Script, Ty, World, a_second_later, one_at_a_time, put, queue, ready,
    registry, settings,
};
use rannoch_processor::{Processor, Registry};
use serde_json::{Value, json};
use uuid::Uuid;

/// The long step's `ty`, the only one of lane `slow`.
const LONG: u16 = 20;

/// A step whose up runs until the test drops the other end of its channel.
struct Long(Mutex<mpsc::Receiver<()>>);

impl Processor for Long {
    type Input = Value;
    type Output = Value;
    fn up(&self, _: Value, _: Uuid) -> std::result::Result<Value, String> {
        let gate = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = gate.recv();
        Ok(Value::Null)
    }
    fn down(&self, _: Value, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Gives the event `id` at `db` a `run_at` of `at`, as RFC 3339 text.
fn due_at(world: &World, id: Uuid, at: String) -> Result<()> {
    let due = "UPDATE _events SET run_at = ?1 WHERE id = ?2";
    ready(&world.db)?.execute(due, [at, id.to_string()])?;
    Ok(())
}

/// Runs the case with the queue's first wait `first_wait`: whether read's event ran in its time.
async fn stall(name: &str, first_wait: Duration) -> Result<()> {
    settings("[lane.slow]\ntys = [20]\n")?;
    let long_flow = r#"{ "name": "long", "steps": [ { "do": "long" } ] }"#;
    let world = World::new(name, &[("one.json", ONE), ("long.json", long_flow)])?;
    world.migrate()?;
    // Lane slow's first event is the long step; behind it, three failed attempts with a 1 and no
    // result, each with its retry on disk, due now.
    put(&world.db, None, LONG, &json!("long"), 0)?;
    let now = rannoch_core::clock::now();
    for _ in 0..3 {
        let failed = put(&world.db, None, LONG, &json!("failed"), 0)?;
        put(&world.db, Some(failed), LONG, &json!("taken"), 1)?;
        let retry = put(&world.db, Some(failed), LONG, &json!("it failed"), 0)?;
        due_at(&world, retry, now.to_rfc3339())?;
    }
    // An unrelated event, read's, due 2 s after the start.
    let due = now + Duration::from_secs(3);
    let unrelated = put(&world.db, None, READ, &json!({ "text": "hello" }), 0)?;
    due_at(&world, unrelated, due.to_rfc3339())?;
    a_second_later().await;

    let (open, gate) = mpsc::channel::<()>();
    let script = Arc::new(Script::default());
    let mut registry: Registry<Ty> = registry(&script)?;
    registry.register("long", Ty(LONG), Long(Mutex::new(gate)))?;
    let settings = rannoch_queue::Settings {
        first_wait,
        ..queue()
    };
    let app = App::start_queue(&world.db, registry, |events| Arc::new(events), settings)?;
    let mut ran_at = None;
    for _ in 0..6_000 {
        tokio::time::advance(Duration::from_millis(10)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        if !script.ran().is_empty() {
            ran_at = Some(rannoch_core::clock::now());
            break;
        }
    }
    drop(open);
    app.stop().await?;

    println!("read's event due at {due}, ran at {ran_at:?}");
    let ran_at = ran_at.ok_or("read's event had not run 60 s after the start")?;
    assert!(ran_at >= due, "it ran before its time");
    assert!(ran_at < due + Duration::from_secs(1), "it ran late");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn retries_that_wait_do_not_hold_back_an_event_due_after_them() -> Result<()> {
    let _one = one_at_a_time().await;
    stall("stall", queue().first_wait).await
}

#[tokio::test(start_paused = true)]
async fn with_no_first_wait_retries_that_wait_do_not_hold_back_an_event_due_after_them()
-> Result<()> {
    let _one = one_at_a_time().await;
    stall("stall_no_wait", Duration::ZERO).await
}
