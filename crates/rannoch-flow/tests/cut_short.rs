//! An event cut short: the four cases of toys/queue-loop at a00764a,
//! `crates/rannoch-queue/tests/cut_short.rs`, re-run against the queue and rannoch-flow, and the
//! two FR-RANNOCH-147 cases no toy proved: a cut-short event that is itself a retry, and a down's
//! event that is cut short. An event whose retry is on disk was not cut short: its run failed,
//! and the process died before its -1 reached disk; four tests write that crash, the retry
//! working or always failing, each with the first attempt's 1 on disk and without it. The queue reads whether an event has a 1 on disk before it sends its
//! own, and hands the run that fact; rannoch-flow runs the step's down and then its up when it is
//! told so. A crash is a store whose rows were written by hand before the app starts. The test's
//! processors send each up's input to a stand-in for the app's knowledge, and each down takes
//! back whatever of its input is there. The toy switched its down-first off for its control; the
//! build has no such switch, so the control's processors' downs take nothing back. Every test
//! runs the real store, rannoch, `Events` and the queue, with the clock frozen.

mod common;

use std::path::Path;

use common::{
    ACCEPT, CHECK, ONE, PIPE, READ, Record, Result, World, a_second_later, events, has, is_down,
    one_at_a_time, put, ready, rows, settle, show, statuses,
};
use serde_json::{Value, json};
use uuid::Uuid;

/// The payload of every test's first event.
fn hello() -> Value {
    json!({ "text": "hello" })
}

/// What read's 2 carries for hello: the flow has one step, so its 2 holds its result.
fn measured() -> Value {
    json!({ "text": "hello", "length": 5 })
}

/// Whether `id` has a 2.
fn has_2(rows: &[Record], id: Uuid) -> bool {
    statuses(rows, id).iter().any(|(s, _)| *s == 2)
}

/// A world of `read` alone over a store as a crash leaves it: read's event, of hello, with a 1
/// on disk and no 2 or -1, and knowledge that holds what its up sent before the process died.
async fn after_a_crash(name: &str) -> Result<(World, Uuid)> {
    let world = World::new(name, &[("one.json", ONE)])?;
    world.migrate()?;
    let event = put(&world.db, None, READ, &hello(), 0)?;
    put(&world.db, Some(event), READ, &json!("taken"), 1)?;
    world.script.sent_before("read", hello());
    a_second_later().await;
    Ok((world, event))
}

/// Starts the app over `world`, waits until `id` has a 2, and stops it; the rows.
async fn run_until_2(world: &World, id: Uuid) -> Result<Vec<Record>> {
    let app = world.start()?;
    settle(&world.db, |rows| has_2(rows, id)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    Ok(rows)
}

#[tokio::test(start_paused = true)]
async fn a_cut_short_event_runs_its_down_then_its_up_in_one_run_and_the_knowledge_holds_it_once()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (world, event) = after_a_crash("cut_short_down_first").await?;

    let rows = run_until_2(&world, event).await?;

    let (ran, held) = (world.script.ran(), world.script.held());
    println!("ran: {ran:?}\nheld: {held:?}");
    assert_eq!(ran, [("read", "down", event), ("read", "up", event)]);
    assert_eq!(held, [("read", hello())]);
    let taken = (1, json!("taken"));
    let st = [taken.clone(), taken, (2, measured())];
    assert_eq!(statuses(&rows, event), st);
    assert_eq!(rows.len(), 4);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn control_a_cut_short_event_whose_down_takes_nothing_back_leaves_the_payload_held_twice()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (world, event) = after_a_crash("cut_short_no_down").await?;
    world.script.downs_off();

    let rows = run_until_2(&world, event).await?;

    let (ran, held) = (world.script.ran(), world.script.held());
    println!("ran: {ran:?}\nheld: {held:?}");
    assert_eq!(ran, [("read", "down", event), ("read", "up", event)]);
    assert_eq!(held, [("read", hello()), ("read", hello())]);
    let taken = (1, json!("taken"));
    let st = [taken.clone(), taken, (2, measured())];
    assert_eq!(statuses(&rows, event), st);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_event_that_never_started_runs_its_up_alone() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("never_started", &[("one.json", ONE)])?;
    world.migrate()?;
    let event = put(&world.db, None, READ, &hello(), 0)?;
    a_second_later().await;

    let rows = run_until_2(&world, event).await?;

    let (ran, held) = (world.script.ran(), world.script.held());
    println!("ran: {ran:?}\nheld: {held:?}");
    assert_eq!(ran, [("read", "up", event)]);
    assert_eq!(held, [("read", hello())]);
    let st = [(1, json!("taken")), (2, measured())];
    assert_eq!(statuses(&rows, event), st);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_retry_still_runs_its_down_then_its_up_on_its_first_attempts_payload() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("retry_down_first", &[("one.json", ONE)])?;
    world.script.fail_ups("read", 1);
    let app = world.start()?;
    app.send(READ, hello())?;
    let retried = |rows: &[Record]| events(rows).len() == 2 && has_2(rows, events(rows)[1].id);
    settle(&world.db, retried).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let (first, retry) = (events(&rows)[0].id, events(&rows)[1].id);
    let (ran, held) = (world.script.ran(), world.script.held());
    println!("ran: {ran:?}\nheld: {held:?}");
    let parts = [
        ("read", "up", first),
        ("read", "down", first),
        ("read", "up", first),
    ];
    assert_eq!(ran, parts);
    assert_eq!(held, [("read", hello())]);
    let first_rows: Vec<i64> = rows
        .iter()
        .filter(|r| r.source == Some(first))
        .map(|r| r.status)
        .collect();
    assert_eq!(first_rows, [1, -1, 0]);
    let st = [(1, json!("taken")), (2, measured())];
    assert_eq!(statuses(&rows, retry), st);
    assert_eq!(rows.len(), 6);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_cut_short_retry_runs_its_down_then_its_up_on_its_first_attempts_payload() -> Result<()> {
    let _one = one_at_a_time().await;
    // A crash under a retry: the first attempt failed and the queue sent its retry, whose own
    // data is the failure; the retry had its 1 when the process died.
    let world = World::new("cut_short_retry", &[("one.json", ONE)])?;
    world.migrate()?;
    let first = put(&world.db, None, READ, &hello(), 0)?;
    put(&world.db, Some(first), READ, &json!("taken"), 1)?;
    put(&world.db, Some(first), READ, &json!("read failed"), -1)?;
    let retry = put(&world.db, Some(first), READ, &json!("read failed"), 0)?;
    put(&world.db, Some(retry), READ, &json!("taken"), 1)?;
    world.script.sent_before("read", hello());
    a_second_later().await;

    let rows = run_until_2(&world, retry).await?;

    let (ran, held) = (world.script.ran(), world.script.held());
    let given: Vec<Value> = world
        .script
        .knowledge_log()
        .into_iter()
        .map(|(_, _, data)| data)
        .collect();
    println!("ran: {ran:?}\nthe payload each part was given: {given:?}\nheld: {held:?}");
    assert_eq!(ran, [("read", "down", first), ("read", "up", first)]);
    assert_eq!(given, [hello(), hello()]);
    assert_eq!(held, [("read", hello())]);
    let taken = (1, json!("taken"));
    let st = [taken.clone(), taken, (2, measured())];
    assert_eq!(statuses(&rows, retry), st);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_downs_event_cut_short_runs_its_down_again_and_nothing_else() -> Result<()> {
    let _one = one_at_a_time().await;
    // A crash under a take-back: read's step ran and was being taken back, and the down's event
    // had its 1 when the process died.
    let world = World::new("down_cut_short", &[("one.json", ONE)])?;
    world.migrate()?;
    let step = put(&world.db, None, READ, &hello(), 0)?;
    put(&world.db, Some(step), READ, &json!("taken"), 1)?;
    put(&world.db, Some(step), READ, &measured(), 2)?;
    let down = put(&world.db, Some(step), READ, &json!({ "down": hello() }), 0)?;
    put(&world.db, Some(down), READ, &json!("taken"), 1)?;
    world.script.sent_before("read", hello());
    a_second_later().await;

    let rows = run_until_2(&world, down).await?;

    let (ran, held) = (world.script.ran(), world.script.held());
    println!("ran when read again: {ran:?}\nheld: {held:?}");
    assert_eq!(ran, [("read", "down", step)]);
    assert_eq!(held, []);
    let taken = (1, json!("taken"));
    assert_eq!(
        statuses(&rows, down),
        [taken.clone(), taken, (2, Value::Null)]
    );
    // Nothing was sent from it: read was the first step.
    assert!(!rows.iter().any(|r| r.source == Some(down) && r.status == 0));
    Ok(())
}

/// Gives the event `id` at `db` a `run_at` of now, as the queue gives each retry.
fn due_now(db: &Path, id: Uuid) -> Result<()> {
    let at = rannoch_core::clock::now().to_rfc3339();
    let due = "UPDATE _events SET run_at = ?1 WHERE id = ?2";
    ready(db)?.execute(due, [at, id.to_string()])?;
    Ok(())
}

/// A world of read, check and accept over a store as a crash leaves it: read done; check's first
/// attempt with no result, its retry on disk carrying the failure, its -1 lost, and its 1 on disk
/// when `one` says so; and knowledge that holds what read's and check's ups sent. Check's first
/// attempt and its retry.
async fn after_a_lost_minus_1(name: &str, one: bool) -> Result<(World, Uuid, Uuid)> {
    let world = World::new(name, &[("pipe.json", PIPE)])?;
    world.migrate()?;
    let read = put(&world.db, None, READ, &hello(), 0)?;
    put(&world.db, Some(read), READ, &json!("taken"), 1)?;
    put(&world.db, Some(read), READ, &Value::Null, 2)?;
    let check = put(&world.db, Some(read), CHECK, &measured(), 0)?;
    if one {
        put(&world.db, Some(check), CHECK, &json!("taken"), 1)?;
    }
    let retry = put(&world.db, Some(check), CHECK, &json!("check failed"), 0)?;
    due_now(&world.db, retry)?;
    world.script.sent_before("read", hello());
    world.script.sent_before("check", measured());
    a_second_later().await;
    Ok((world, check, retry))
}

/// The events of check's chain, downs left out, in id order.
fn checks(rows: &[Record]) -> Vec<Uuid> {
    let ids = events(rows)
        .into_iter()
        .filter(|e| e.ty == CHECK && !is_down(e));
    ids.map(|e| e.id).collect()
}

/// The events sent from `id`: rows at 0 whose source it is.
fn sent_from(rows: &[Record], id: Uuid) -> Vec<Uuid> {
    let sent = rows
        .iter()
        .filter(|r| r.source == Some(id) && r.status == 0);
    sent.map(|r| r.id).collect()
}

/// The statuses check's first attempt ends with: its 1 when it was on disk, and the -1 the crash
/// lost, with its retry's reason.
fn first_attempts(one: bool) -> Vec<(i64, Value)> {
    let taken = one.then(|| (1, json!("taken")));
    taken
        .into_iter()
        .chain([(-1, json!("check failed"))])
        .collect()
}

/// The retry works: check's first attempt is not run again, and the flow goes on once.
async fn retry_works(name: &str, one: bool) -> Result<()> {
    let (world, check, retry) = after_a_lost_minus_1(name, one).await?;
    let app = world.start()?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let (ran, held) = (world.script.ran(), world.script.held());
    println!("ran: {ran:?}\nheld: {held:?}");
    // check's first attempt gets the -1 the crash lost, with its retry's reason, and no run.
    assert_eq!(statuses(&rows, check), first_attempts(one));
    assert_eq!(sent_from(&rows, check), [retry]);
    // The retry runs check's down, then its up, both on the first attempt's payload and id.
    let check_ran: Vec<_> = ran.iter().filter(|p| p.0 == "check").copied().collect();
    assert_eq!(
        check_ran,
        [("check", "down", check), ("check", "up", check)]
    );
    assert_eq!(statuses(&rows, retry).last().map(|s| s.0), Some(2));
    // accept runs once, and the knowledge holds each step once.
    assert_eq!(ran.iter().filter(|p| p.0 == "accept").count(), 1);
    for step in ["read", "check", "accept"] {
        assert_eq!(held.iter().filter(|(n, _)| *n == step).count(), 1, "{step}");
    }
    assert!(!rows.iter().any(is_down), "a down's event was sent");
    Ok(())
}

/// The retry always fails: check's first attempt counts, and one take-back runs.
async fn retry_fails(name: &str, one: bool) -> Result<()> {
    let (world, check, retry) = after_a_lost_minus_1(name, one).await?;
    world.script.fail_ups("check", u32::MAX);
    let app = world.start()?;
    let read_taken_back = |rows: &[Record]| {
        let downs = rows.iter().filter(|r| is_down(r) && r.ty == READ);
        downs
            .into_iter()
            .any(|r| statuses(rows, r.id).iter().any(|s| s.0 == 2))
    };
    settle(&world.db, read_taken_back).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let downs: Vec<u16> = rows.iter().filter(|r| is_down(r)).map(|r| r.ty).collect();
    let chain = checks(&rows);
    println!("check's chain: {chain:?}; down's events: {downs:?}");
    // The first attempt counts as the chain's first of its 3 attempts: its retry and one more.
    assert_eq!(statuses(&rows, check), first_attempts(one));
    assert_eq!(chain.len(), 3);
    assert_eq!(chain[..2], [check, retry]);
    assert_eq!(sent_from(&rows, check), [retry]);
    assert_eq!(sent_from(&rows, retry), [chain[2]]);
    // One take-back runs, from check back to read: check's down is handed its first attempt's
    // id, whose up ran, and the knowledge ends empty.
    assert_eq!(downs, [CHECK, READ]);
    let ran = world.script.ran();
    assert_eq!(
        ran.iter().rev().find(|p| p.0 == "check"),
        Some(&("check", "down", check))
    );
    assert_eq!(world.script.held(), []);
    assert!(!ran.iter().any(|p| p.0 == "accept"));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_attempt_whose_minus_1_a_crash_lost_is_not_run_again_and_its_retry_runs_once()
-> Result<()> {
    let _one = one_at_a_time().await;
    retry_works("lost_minus_1_works", true).await
}

#[tokio::test(start_paused = true)]
async fn an_attempt_whose_1_and_minus_1_a_crash_lost_is_not_run_again_and_its_retry_runs_once()
-> Result<()> {
    let _one = one_at_a_time().await;
    retry_works("lost_1_works", false).await
}

#[tokio::test(start_paused = true)]
async fn an_attempt_whose_minus_1_a_crash_lost_counts_and_the_chain_stops_at_its_attempts()
-> Result<()> {
    let _one = one_at_a_time().await;
    retry_fails("lost_minus_1_fails", true).await
}

#[tokio::test(start_paused = true)]
async fn an_attempt_whose_1_and_minus_1_a_crash_lost_counts_and_the_chain_stops_at_its_attempts()
-> Result<()> {
    let _one = one_at_a_time().await;
    retry_fails("lost_1_fails", false).await
}
