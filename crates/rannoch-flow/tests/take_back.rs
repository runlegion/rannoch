//! FR-RANNOCH-147's taking back, in the cases no toy proved: a step that ends with a -1 that is
//! not retried, one case for each of the three kinds api "taking a flow back" names under "when"
//! (a run that panics, a payload that does not fit its processor's input, a ty with no
//! processor); a retry whose down fails; one down failing while the others still run; and a step
//! whose ty the app no longer has, which cannot be taken back while the steps before it are; and
//! a read of the chain the store fails, which is tried again. The
//! test's processors send each up's input to a stand-in for the app's knowledge, and each down
//! takes back whatever of its input is there. Every test runs the real store, rannoch, `Events`
//! and the queue, with the clock frozen.

mod common;

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::{
    ACCEPT, App, CHECK, NOT_THE_APPS, ONE, PIPE, READ, Record, Result, Ty, World, a_second_later,
    errors_about, events, has, is_down, keep_errors, one_at_a_time, put, ready, rows, settle, show,
    statuses,
};
use rannoch_processor::{Processor, Registry};
use serde_json::{Value, json};
use uuid::Uuid;

/// Read, then accept, then check: accept's result does not fit check's input.
const MISFIT: &str = r#"{
  "name": "misfit",
  "steps": [
    { "do": "read", "next": "accept" },
    { "do": "accept", "next": "check" },
    { "do": "check" }
  ]
}"#;

/// Whether read's down's event has a status: the take-back has reached the first step.
fn walked_back(rows: &[Record]) -> bool {
    rows.iter()
        .any(|r| is_down(r) && r.ty == READ && !statuses(rows, r.id).is_empty())
}

/// Starts the app over `world`, sends read hello, waits until the take-back reaches read and 5 s
/// more of the clock, long enough for any retry's wait, and stops it; the rows.
async fn run_back(world: &World) -> Result<Vec<Record>> {
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, walked_back).await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    Ok(rows)
}

/// The downs entered, in order, by processor name.
fn downs(world: &World) -> Vec<&'static str> {
    let parts = world.script.parts().into_iter();
    parts.filter(|p| p.1 == "down").map(|p| p.0).collect()
}

/// The events of `ty` that are not down's events: its attempts.
fn attempts(rows: &[Record], ty: u16) -> Vec<&Record> {
    let events = events(rows).into_iter();
    events.filter(|e| e.ty == ty && !is_down(e)).collect()
}

#[tokio::test(start_paused = true)]
async fn a_step_whose_run_panics_is_taken_back_from_itself_and_not_retried() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("panics", &[("pipe.json", PIPE)])?;
    world.script.panic_ups("check");

    let rows = run_back(&world).await?;

    let checks = attempts(&rows, CHECK);
    let st = statuses(&rows, checks[0].id);
    println!("check: {st:?}; downs: {:?}", downs(&world));
    println!("held: {:?}", world.script.held());
    assert_eq!(checks.len(), 1);
    assert_eq!(
        st,
        [
            (1, json!("taken")),
            (-1, json!("the run panicked: check panicked"))
        ]
    );
    assert_eq!(downs(&world), ["check", "read"]);
    assert_eq!(world.script.held(), []);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_step_whose_payload_does_not_fit_is_not_retried_and_the_steps_before_it_are_taken_back()
-> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("misfit", &[("misfit.json", MISFIT)])?;

    let rows = run_back(&world).await?;

    let checks = attempts(&rows, CHECK);
    let st = statuses(&rows, checks[0].id);
    println!("check: {st:?}; downs: {:?}", downs(&world));
    println!("held: {:?}", world.script.held());
    assert_eq!(checks.len(), 1);
    assert_eq!(
        st,
        [(1, json!("taken")), (-1, json!("missing field `text`"))]
    );
    let check_ran = world.script.parts().iter().any(|p| p.0 == "check");
    assert!(!check_ran, "check's code ran");
    assert_eq!(downs(&world), ["accept", "read"]);
    assert_eq!(world.script.held(), []);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_step_whose_ty_has_no_processor_is_not_retried_and_the_steps_before_it_are_taken_back()
-> Result<()> {
    let _one = one_at_a_time().await;
    // read and check ran; the event check sent on is of a ty with no processor, as when the app
    // that sent it had one the app now running does not.
    let world = World::new("no_processor", &[("pipe.json", PIPE)])?;
    world.migrate()?;
    let (text, measured) = (
        json!({ "text": "hello" }),
        json!({ "text": "hello", "length": 5 }),
    );
    let read = put(&world.db, None, READ, &text, 0)?;
    put(&world.db, Some(read), READ, &json!("taken"), 1)?;
    put(&world.db, Some(read), READ, &Value::Null, 2)?;
    let check = put(&world.db, Some(read), CHECK, &measured, 0)?;
    put(&world.db, Some(check), CHECK, &json!("taken"), 1)?;
    put(&world.db, Some(check), CHECK, &Value::Null, 2)?;
    let orphan = json!({ "text": "hello", "ok": true });
    let unknown = put(&world.db, Some(check), 99, &orphan, 0)?;
    world.script.sent_before("read", text);
    world.script.sent_before("check", measured);
    a_second_later().await;

    let app = world.start()?;
    settle(&world.db, walked_back).await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let st = statuses(&rows, unknown);
    let ninety_nines = rows.iter().filter(|r| r.ty == 99 && r.status == 0).count();
    println!("the event of ty 99: {st:?}; downs: {:?}", downs(&world));
    println!("held: {:?}", world.script.held());
    assert_eq!(st, [(1, json!("taken")), (-1, json!("no processor"))]);
    assert_eq!(ninety_nines, 1);
    assert_eq!(downs(&world), ["check", "read"]);
    assert_eq!(world.script.held(), []);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_retry_whose_down_fails_gets_a_minus_1_its_up_is_not_run_and_its_attempt_is_spent()
-> Result<()> {
    let _one = one_at_a_time().await;
    // read's first up fails, then its first down: the retry's down.
    let world = World::new("retry_down_fails", &[("one.json", ONE)])?;
    world.script.fail_ups("read", 1);
    world.script.fail_downs("read", 1);
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let reads = attempts(&rows, READ);
    let each: Vec<Vec<(i64, Value)>> = reads.iter().map(|r| statuses(&rows, r.id)).collect();
    let first = reads[0].id;
    println!("attempts: {}; statuses: {each:?}", reads.len());
    println!("parts: {:?}", world.script.ran());
    // The queue's settings give 3 attempts: the retry whose down failed was the second, so one
    // was left after it.
    assert_eq!(reads.len(), 3);
    assert_eq!(
        each[1],
        [(1, json!("taken")), (-1, json!("read's down failed"))]
    );
    assert_eq!(
        world.script.ran(),
        [
            ("read", "up", first),
            ("read", "down", first),
            ("read", "down", first),
            ("read", "up", first),
        ]
    );
    assert_eq!(reads[2].source, Some(reads[1].id));
    assert_eq!(
        each[2],
        [
            (1, json!("taken")),
            (2, json!({ "text": "hello", "length": 5 }))
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn when_one_down_fails_the_downs_of_the_steps_before_it_still_run() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("one_down_fails", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("accept", u32::MAX);
    world.script.fail_downs("check", u32::MAX);

    let rows = run_back(&world).await?;

    let down_events: Vec<(u16, Vec<i64>)> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| {
            let st = statuses(&rows, r.id).into_iter().map(|(s, _)| s).collect();
            (r.ty, st)
        })
        .collect();
    println!("downs: {:?}; their events: {down_events:?}", downs(&world));
    println!("held: {:?}", world.script.held());
    // accept's two retries each ran its down first; then the take-back's three downs.
    let take_back = ["accept", "check", "read"];
    assert_eq!(
        downs(&world),
        [&["accept", "accept"][..], &take_back].concat()
    );
    assert_eq!(
        down_events,
        [
            (ACCEPT, vec![1, 2]),
            (CHECK, vec![1, -1]),
            (READ, vec![1, 2])
        ]
    );
    let measured = json!({ "text": "hello", "length": 5 });
    assert_eq!(world.script.held(), [("check", measured)]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_step_whose_ty_is_not_the_apps_is_logged_and_the_steps_before_it_are_still_taken_back()
-> Result<()> {
    let _one = one_at_a_time().await;
    keep_errors();
    // read, then a step of a ty the app no longer has, then check ran; the event check sent on,
    // accept's, fails every attempt.
    let world = World::new("not_the_apps", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("accept", u32::MAX);
    world.migrate()?;
    let text = json!({ "text": "hello" });
    let measured = json!({ "text": "hello", "length": 5 });
    let read = put(&world.db, None, READ, &text, 0)?;
    put(&world.db, Some(read), READ, &json!("taken"), 1)?;
    put(&world.db, Some(read), READ, &Value::Null, 2)?;
    let gone = put(&world.db, Some(read), NOT_THE_APPS, &text, 0)?;
    put(&world.db, Some(gone), NOT_THE_APPS, &json!("taken"), 1)?;
    put(&world.db, Some(gone), NOT_THE_APPS, &Value::Null, 2)?;
    let check = put(&world.db, Some(gone), CHECK, &measured, 0)?;
    put(&world.db, Some(check), CHECK, &json!("taken"), 1)?;
    put(&world.db, Some(check), CHECK, &Value::Null, 2)?;
    let checked = json!({ "text": "hello", "ok": true });
    put(&world.db, Some(check), ACCEPT, &checked, 0)?;
    world.script.sent_before("read", text);
    world.script.sent_before("check", measured);
    a_second_later().await;

    let app = world.start()?;
    settle(&world.db, walked_back).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let down_events: Vec<u16> = rows.iter().filter(|r| is_down(r)).map(|r| r.ty).collect();
    let logged = errors_about(gone);
    println!("down's events: {down_events:?}; logged about {gone}: {logged:?}");
    println!("held: {:?}", world.script.held());
    assert_eq!(down_events, [ACCEPT, CHECK, READ]);
    assert_eq!(
        logged,
        [format!(
            "the step of {gone}, ty {NOT_THE_APPS}, cannot be taken back"
        )]
    );
    assert_eq!(world.script.held(), []);
    Ok(())
}

/// Moves the frozen clock on 10 ms at a time until `done`, for up to 200 s of it.
async fn advance_until(done: impl Fn() -> bool) -> Result<()> {
    for _ in 0..20_000 {
        if done() {
            return Ok(());
        }
        tokio::time::advance(Duration::from_millis(10)).await;
    }
    Err("nothing came within 200 s of the frozen clock".into())
}

/// `brk`, alone.
const BREAK: &str = r#"{ "name": "brk", "steps": [ { "do": "brk" } ] }"#;

/// Each step id `Break`'s up and down were handed, in order, with `up` or `down`.
type Handed = Arc<Mutex<Vec<(&'static str, Uuid)>>>;

/// A processor whose up moves `_events` out of the store's way, so the store fails every read of
/// it, then fails; its down notes it ran.
struct Break(PathBuf, Handed);

impl Processor for Break {
    type Input = Value;
    type Output = Value;
    fn up(&self, _: Value, step: Uuid) -> std::result::Result<Value, String> {
        let mut handed = self.1.lock().unwrap_or_else(PoisonError::into_inner);
        handed.push(("up", step));
        drop(handed);
        let conn = ready(&self.0).map_err(|e| e.to_string())?;
        let away = "ALTER TABLE _events RENAME TO _events_away";
        conn.execute_batch(away).map_err(|e| e.to_string())?;
        Err("brk broke the store".to_owned())
    }
    fn down(&self, _: Value, step: Uuid) -> std::result::Result<(), String> {
        let mut handed = self.1.lock().unwrap_or_else(PoisonError::into_inner);
        handed.push(("down", step));
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_read_of_the_chain_the_store_fails_is_logged_and_tried_again() -> Result<()> {
    let _one = one_at_a_time().await;
    keep_errors();
    // brk has one attempt; its up fails with `_events` moved away, so the take-back's first read
    // of the chain fails.
    let world = World::new("store_fails", &[("brk.json", BREAK)])?;
    let handed = Handed::default();
    let mut registry = Registry::default();
    registry.register("brk", Ty(20), Break(world.db.clone(), Arc::clone(&handed)))?;
    let settings = rannoch_queue::Settings {
        attempts: 1,
        ..rannoch_queue::Settings::new(Duration::from_millis(100))
    };
    let app = App::start_queue(&world.db, registry, |events| Arc::new(events), settings)?;
    app.send(20, json!({ "text": "hello" }))?;

    // Once the queue has logged that it could not read brk's chain, `_events` comes back. tokio
    // does not move a paused clock on its own while a blocking task runs, as brk's run does while
    // it waits to read again, so the test moves it.
    let ran = || {
        handed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    };
    let step = || ran().first().map(|h| h.1);
    let failed = || step().map(errors_about).unwrap_or_default();
    advance_until(|| !failed().is_empty()).await?;
    let failed_reads = failed();
    let back = "ALTER TABLE _events_away RENAME TO _events";
    ready(&world.db)?.execute_batch(back)?;
    advance_until(|| ran().len() == 2).await?;
    let downed = |rows: &[Record]| {
        rows.iter()
            .any(|r| is_down(r) && statuses(rows, r.id).iter().any(|s| s.0 == 2))
    };
    settle(&world.db, downed).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let step = step().ok_or("brk never ran")?;
    let ran = ran();
    println!("logged before `_events` came back: {failed_reads:?}; brk ran: {ran:?}");
    assert!(
        failed_reads
            .iter()
            .any(|l| l.starts_with(&format!("the queue could not read the chain of {step}"))),
        "{failed_reads:?}"
    );
    assert_eq!(ran, [("up", step), ("down", step)]);
    let downs: Vec<u16> = rows.iter().filter(|r| is_down(r)).map(|r| r.ty).collect();
    assert_eq!(downs, [20]);
    Ok(())
}
