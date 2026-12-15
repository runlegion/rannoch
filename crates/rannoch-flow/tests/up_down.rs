//! RESEARCH 01a26ce9-cd1c's cases `c2_1` to `c2_9` (toys/proofs at 817cb3c, `tests/up_down.rs`),
//! re-run against rannoch-flow: a down before each retry gives a clean second run, a step that
//! ends for good is taken back from the record alone, each down an event of its own. The test's
//! processors send each up's input to a stand-in for the app's knowledge, and each down takes
//! back whatever of its input is there. The toy switched the down before a retry off for its
//! control, `c2_2`; the build has no such switch, so the control's processors' downs take nothing
//! back. Every test runs the real store, rannoch, `Events` and the queue, with the clock frozen.

mod common;

use std::fs;
use std::time::Duration;

use common::{
    ACCEPT, BRANCH, CHECK, ONE, PIPE, READ, REJECT, Record, Result, World, clear_flows,
    errors_about, events, flows_dir, has, is_down, keep_errors, one_at_a_time, rows, sent_from,
    settle, show, statuses,
};
use serde_json::{Value, json};

/// `read` alone, its first up failing once: the case of `c2_1` and `c2_2`.
async fn read_fails_once(name: &str, downs_off: bool) -> Result<(Vec<Record>, World)> {
    let world = World::new(name, &[("one.json", ONE)])?;
    world.script.fail_ups("read", 1);
    if downs_off {
        world.script.downs_off();
    }
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    Ok((rows(&world.db)?, world))
}

/// Whether read's down's event has a status: the take-back has reached the first step.
fn walked_back(rows: &[Record]) -> bool {
    rows.iter()
        .any(|r| is_down(r) && r.ty == READ && !statuses(rows, r.id).is_empty())
}

/// PIPE with `text`, `accept` failing every attempt, after `more` sets anything more.
async fn dead_at_accept(
    name: &str,
    text: &str,
    more: impl Fn(&World),
) -> Result<(Vec<Record>, World)> {
    let world = World::new(name, &[("pipe.json", PIPE)])?;
    world.script.fail_ups("accept", u32::MAX);
    more(&world);
    let app = world.start()?;
    app.send(READ, json!({ "text": text }))?;
    settle(&world.db, walked_back).await?;
    // Long enough for any retry's wait to come: a retry would be in the rows.
    tokio::time::sleep(Duration::from_secs(5)).await;
    app.stop().await?;
    Ok((rows(&world.db)?, world))
}

#[tokio::test(start_paused = true)]
async fn c2_1_before_a_retry_the_down_runs_on_the_first_payload_and_the_knowledge_holds_it_once()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, world) = read_fails_once("c2_1", false).await?;
    show(&rows);
    println!("entered: {:?}", world.script.parts());
    println!("knowledge log: {:?}", world.script.knowledge_log());
    println!("held: {:?}", world.script.held());

    let hello = json!({ "text": "hello" });
    assert_eq!(
        world.script.parts(),
        [("read", "up"), ("read", "down"), ("read", "up")]
    );
    assert_eq!(
        world.script.knowledge_log(),
        [
            ("send", "read", hello.clone()),
            ("take back", "read", hello.clone()),
            ("send", "read", hello.clone()),
        ]
    );
    assert_eq!(world.script.held(), [("read", hello)]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_2_control_with_a_down_that_takes_nothing_back_the_knowledge_holds_the_payload_twice()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, world) = read_fails_once("c2_2", true).await?;
    show(&rows);
    println!("entered: {:?}", world.script.parts());
    println!("held: {:?}", world.script.held());

    let hello = json!({ "text": "hello" });
    assert_eq!(
        world.script.parts(),
        [("read", "up"), ("read", "down"), ("read", "up")]
    );
    assert_eq!(
        world.script.held(),
        [("read", hello.clone()), ("read", hello)]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_3_a_failed_step_sends_nothing_on_and_its_retrys_2_sends_the_next() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c2_3", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("read", 1);
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let reads: Vec<&Record> = events(&rows).into_iter().filter(|e| e.ty == READ).collect();
    let (first, retry) = (reads[0], reads[1]);
    let sent = |id| -> Vec<(u16, Value)> {
        sent_from(&rows, id)
            .iter()
            .map(|e| (e.ty, e.data.clone()))
            .collect()
    };
    let (first_statuses, retry_statuses) = (statuses(&rows, first.id), statuses(&rows, retry.id));
    println!(
        "first: {first_statuses:?}, sent from it: {:?}",
        sent(first.id)
    );
    println!(
        "retry: {retry_statuses:?}, sent from it: {:?}",
        sent(retry.id)
    );

    let failed = [(1, json!("taken")), (-1, json!("read failed"))];
    assert_eq!(first_statuses, failed);
    // Sent from the failed attempt: only its retry, of its own ty, holding the reason.
    assert_eq!(sent(first.id), [(READ, json!("read failed"))]);
    assert_eq!(retry.id, sent_from(&rows, first.id)[0].id);
    assert_eq!(retry_statuses, [(1, json!("taken")), (2, Value::Null)]);
    let next = json!({ "text": "hello", "length": 5 });
    assert_eq!(sent(retry.id), [(CHECK, next)]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_4_with_the_flows_folder_emptied_the_take_back_finds_every_step_and_its_payload()
-> Result<()> {
    let _one = one_at_a_time().await;
    // check fails once, so its step holds a retry; accept fails both its attempts. Each retry
    // waits a minute, so the app stops between accept's two attempts.
    let world = World::new("c2_4", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("check", 1);
    world.script.fail_ups("accept", u32::MAX);
    let settings = rannoch_queue::Settings {
        attempts: 2,
        ..rannoch_queue::Settings::new(Duration::from_secs(60))
    };
    let app = world.start_queue(settings)?;
    app.send(READ, json!({ "text": "hello" }))?;
    let first_failed = |rows: &[Record]| has(rows, ACCEPT, -1);
    for _ in 0..4000 {
        if first_failed(&rows(&world.db)?) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    app.stop().await?;
    let before = rows(&world.db)?;
    show(&before);
    assert!(first_failed(&before), "accept's first attempt never failed");
    assert!(!before.iter().any(is_down), "a down ran before the restart");

    // The flows folder emptied, the app starts again: accept's last attempt fails, and the
    // take-back has only the record to go on.
    clear_flows()?;
    assert_eq!(fs::read_dir(flows_dir())?.count(), 0);
    let app = world.start_queue(settings)?;
    settle(&world.db, walked_back).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let ups = |ty| -> Vec<&Record> {
        events(&rows)
            .into_iter()
            .filter(|e| e.ty == ty && !is_down(e))
            .collect()
    };
    let (checks, accepts) = (ups(CHECK), ups(ACCEPT));
    let walk: Vec<(u16, Value)> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| (r.ty, r.data["down"].clone()))
        .collect();
    let sources: Vec<_> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| r.source)
        .collect();
    println!("the take-back: {walk:?}");
    println!(
        "check's attempts: {}, accept's attempts: {}",
        checks.len(),
        accepts.len()
    );

    assert_eq!((checks.len(), accepts.len()), (2, 2));
    assert_eq!(
        walk,
        [
            (ACCEPT, json!({ "text": "hello", "ok": true })),
            (CHECK, json!({ "text": "hello", "length": 5 })),
            (READ, json!({ "text": "hello" })),
        ]
    );
    // check's down names its retry, the attempt that worked, and carries its first attempt's
    // payload: the retry is passed over.
    assert_eq!(sources[1], Some(checks[1].id));
    assert_eq!(walk[1].1, checks[0].data);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_5_the_downs_run_from_the_dead_step_back_to_the_first_and_the_knowledge_ends_empty()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, world) = dead_at_accept("c2_5", "hello", |_| {}).await?;
    show(&rows);
    let log = world.script.knowledge_log();
    for line in &log {
        println!("  knowledge: {line:?}");
    }
    println!("held: {:?}", world.script.held());

    // The payload each step's up was given, as its first send to the knowledge.
    let first_send = |name: &str| {
        log.iter()
            .find(|(op, from, _)| *op == "send" && *from == name)
            .map(|(_, _, data)| data.clone())
    };
    // The take-back's downs: the last three takes back, after accept's last send.
    let walk_back: Vec<(&str, Value)> = log[log.len() - 3..]
        .iter()
        .map(|(op, from, data)| {
            assert_eq!(*op, "take back");
            (*from, data.clone())
        })
        .collect();
    let given: Vec<(&str, Value)> = ["accept", "check", "read"]
        .into_iter()
        .map(|n| (n, first_send(n).unwrap_or(Value::Null)))
        .collect();

    assert_eq!(walk_back, given);
    // And in the record, the down's events in id order: accept, check, read.
    let downs: Vec<u16> = rows.iter().filter(|r| is_down(r)).map(|r| r.ty).collect();
    assert_eq!(downs, [ACCEPT, CHECK, READ]);
    assert_eq!(world.script.held(), []);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_6_a_step_on_a_branch_the_run_did_not_take_gets_no_down() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c2_6", &[("intake.json", BRANCH)])?;
    world.script.fail_ups("accept", u32::MAX);
    world.script.fail_ups("reject", u32::MAX);
    let app = world.start()?;
    // hello takes accept; hi takes reject. Both die there.
    app.send(READ, json!({ "text": "hello" }))?;
    app.send(READ, json!({ "text": "hi" }))?;
    settle(&world.db, |rows| {
        rows.iter()
            .filter(|r| is_down(r) && r.ty == READ && !statuses(rows, r.id).is_empty())
            .count()
            == 2
    })
    .await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let downs_of = |text: &str| -> Vec<u16> {
        rows.iter()
            .filter(|r| is_down(r) && r.data["down"]["text"] == json!(text))
            .map(|r| r.ty)
            .collect()
    };
    let (hello, hi) = (downs_of("hello"), downs_of("hi"));
    println!("downs for hello: {hello:?}; downs for hi: {hi:?}");

    assert_eq!(hello, [ACCEPT, CHECK, READ]);
    assert_eq!(hi, [REJECT, CHECK, READ]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_7_each_down_is_an_event_with_its_own_id_and_statuses_whose_payload_is_one_field_down()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, _world) = dead_at_accept("c2_7", "hello", |_| {}).await?;
    show(&rows);

    let downs: Vec<&Record> = rows.iter().filter(|r| is_down(r)).collect();
    let mut seen = Vec::new();
    for down in &downs {
        // The payload its up was given: the first attempt of the step it takes back.
        let up = events(&rows)
            .into_iter()
            .find(|e| e.ty == down.ty && !is_down(e))
            .ok_or("no up event")?;
        let st = statuses(&rows, down.id);
        println!(
            "down {} ty={} data={} statuses={st:?}; its up's payload {}",
            down.id, down.ty, down.data, up.data
        );
        assert_eq!(down.data, json!({ "down": up.data }));
        assert_eq!(st, [(1, json!("taken")), (2, Value::Null)]);
        assert!(!seen.contains(&down.id));
        seen.push(down.id);
    }
    assert_eq!(downs.len(), 3);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_8_a_down_that_fails_gets_a_minus_1_is_logged_at_error_and_gets_no_retry() -> Result<()>
{
    let _one = one_at_a_time().await;
    keep_errors();
    let (rows, _world) =
        dead_at_accept("c2_8", "hello", |w| w.script.fail_downs("check", u32::MAX)).await?;
    show(&rows);

    let down = rows
        .iter()
        .find(|r| is_down(r) && r.ty == CHECK)
        .ok_or("no down for check")?;
    let st = statuses(&rows, down.id);
    let after = sent_from(&rows, down.id);
    let logged = errors_about(down.id);
    println!(
        "check's down {}: statuses {st:?}; sent from it {after:?}; logged {logged:?}",
        down.id
    );

    assert_eq!(
        st,
        [(1, json!("taken")), (-1, json!("check's down failed"))]
    );
    assert_eq!(
        logged,
        [format!("the down {} failed: check's down failed", down.id)]
    );
    assert_eq!(after, [] as [&Record; 0]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_9_a_down_whose_up_never_ran_and_a_down_run_twice_change_nothing_and_do_not_fail()
-> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c2_9", &[("one.json", ONE)])?;
    let app = world.start()?;
    let twos = |rows: &[Record]| rows.iter().filter(|r| r.status == 2).count();

    // Something the knowledge holds that no down here is about.
    app.send(READ, json!({ "text": "other" }))?;
    settle(&world.db, |rows| twos(rows) == 1).await?;
    let start = world.script.held();

    // A down whose up never ran.
    app.send(READ, json!({ "down": { "text": "never" } }))?;
    settle(&world.db, |rows| twos(rows) == 2).await?;
    let after_never = world.script.held();

    // An up, then its down twice.
    app.send(READ, json!({ "text": "kept" }))?;
    settle(&world.db, |rows| twos(rows) == 3).await?;
    let after_up = world.script.held();
    app.send(READ, json!({ "down": { "text": "kept" } }))?;
    settle(&world.db, |rows| twos(rows) == 4).await?;
    let after_first_down = world.script.held();
    app.send(READ, json!({ "down": { "text": "kept" } }))?;
    settle(&world.db, |rows| twos(rows) == 5).await?;
    let after_second_down = world.script.held();
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let down_statuses: Vec<Vec<i64>> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| statuses(&rows, r.id).into_iter().map(|(s, _)| s).collect())
        .collect();
    println!("held: start {start:?}; after the down never upped {after_never:?}");
    println!(
        "after kept's up {after_up:?}; after its first down {after_first_down:?}; after its second {after_second_down:?}"
    );
    println!("the downs' statuses: {down_statuses:?}");

    assert_eq!(after_never, start);
    assert_eq!(after_first_down, start);
    assert_eq!(after_second_down, after_first_down);
    assert_eq!(down_statuses, [vec![1, 2], vec![1, 2], vec![1, 2]]);
    Ok(())
}
