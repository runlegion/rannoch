//! Document 01a26ce9-cd1c-7263-804c-ee15701442e7: a down before each retry gives a clean second
//! run, and a dead step's flow can be walked back from the record alone. One test per claim, in
//! order; the second claim's test is the control, the first claim's case with the down before
//! the retry switched off.

mod common;

use common::*;
use rannoch_store::Opened;
use rannoch_toy_proofs::{Options, Ran, Record, walk};
use serde_json::{Value, json};

/// `read` alone, its first up failing once: the case of claims 1 and 2.
async fn read_fails_once(name: &str, options: Options) -> Result<(Vec<Record>, World)> {
    let world = World::new(name, &[("one.json", ONE)])?;
    world.script.fail_ups("read", 1);
    let app = world.start_with(options)?;
    send(&app, READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    Ok((rows(&world.db)?, world))
}

/// PIPE with `text`, `accept` failing every attempt, after `script` sets anything more.
async fn dead_at_accept(
    name: &str,
    text: &str,
    more: impl Fn(&Script),
) -> Result<(Vec<Record>, World)> {
    let world = World::new(name, &[("pipe.json", PIPE)])?;
    world.script.fail_ups("accept", u32::MAX);
    more(&world.script);
    let app = world.start()?;
    send(&app, READ, json!({ "text": text }))?;
    // Settled once the read step's down event has a status: the walk back has reached the first.
    settle(&world.db, |rows| {
        rows.iter()
            .any(|r| is_down(r) && r.ty == READ && !statuses(rows, r.id).is_empty())
    })
    .await?;
    // Long enough for any retry's wait to come: a retry would be in the rows.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    app.stop().await?;
    Ok((rows(&world.db)?, world))
}

fn held(world: &World) -> Vec<(String, Value)> {
    world.ontology.held()
}

#[tokio::test(start_paused = true)]
async fn c2_1_before_a_retry_the_down_runs_on_the_first_payload_and_the_ontology_holds_it_once()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, world) = read_fails_once("c2_1", Options::new(queue())).await?;
    show(&rows);
    println!("entered: {:?}", world.script.entered());
    println!("ontology log: {:?}", world.ontology.log());
    println!("held: {:?}", held(&world));

    let hello = json!({ "text": "hello" });
    assert_eq!(
        world.script.entered(),
        [("read", "up"), ("read", "down"), ("read", "up")]
    );
    assert_eq!(
        world.ontology.log(),
        [
            ("send", "read".to_owned(), hello.clone()),
            ("take back", "read".to_owned(), hello.clone()),
            ("send", "read".to_owned(), hello.clone()),
        ]
    );
    assert_eq!(held(&world), [("read".to_owned(), hello)]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_2_control_without_the_down_before_the_retry_the_ontology_holds_the_payload_twice()
-> Result<()> {
    let _one = one_at_a_time().await;
    let options = Options {
        down_before_retry: false,
        ..Options::new(queue())
    };
    let (rows, world) = read_fails_once("c2_2", options).await?;
    show(&rows);
    println!("entered: {:?}", world.script.entered());
    println!("held: {:?}", held(&world));

    let hello = json!({ "text": "hello" });
    assert_eq!(world.script.entered(), [("read", "up"), ("read", "up")]);
    assert_eq!(
        held(&world),
        [
            ("read".to_owned(), hello.clone()),
            ("read".to_owned(), hello)
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_3_a_failed_step_sends_nothing_on_and_its_retrys_2_sends_the_next() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c2_3", &[("pipe.json", PIPE)])?;
    world.script.fail_ups("read", 1);
    let app = world.start()?;
    send(&app, READ, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let reads: Vec<&Record> = events(&rows).into_iter().filter(|e| e.ty == READ).collect();
    let (first, retry) = (reads[0], reads[1]);
    let first_statuses = statuses(&rows, first.id);
    let from_first: Vec<(u16, Value)> = sent_from(&rows, first.id)
        .iter()
        .map(|e| (e.ty, e.data.clone()))
        .collect();
    let retry_statuses = statuses(&rows, retry.id);
    let from_retry: Vec<(u16, Value)> = sent_from(&rows, retry.id)
        .iter()
        .map(|e| (e.ty, e.data.clone()))
        .collect();
    println!("first: {first_statuses:?}, sent from it: {from_first:?}");
    println!("retry: {retry_statuses:?}, sent from it: {from_retry:?}");

    assert_eq!(
        first_statuses,
        [(1, json!("taken")), (-1, json!("read failed"))]
    );
    // Sent from the failed attempt: only its retry, of its own ty, holding the reason.
    assert_eq!(from_first, [(READ, json!("read failed"))]);
    assert_eq!(retry.id, sent_from(&rows, first.id)[0].id);
    assert_eq!(retry_statuses, [(1, json!("taken")), (2, Value::Null)]);
    assert_eq!(
        from_retry,
        [(CHECK, json!({ "text": "hello", "length": 5 }))]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_4_walking_the_source_chain_from_the_last_minus_1_yields_every_step_and_its_payload()
-> Result<()> {
    let _one = one_at_a_time().await;
    // check fails once, so its step holds a retry; accept fails every attempt.
    let (rows, world) = dead_at_accept("c2_4", "hello", |s| s.fail_ups("check", 1)).await?;
    show(&rows);

    // The last -1 about one of accept's attempts (its up events, not its down).
    let attempts: Vec<&Record> = events(&rows)
        .into_iter()
        .filter(|e| e.ty == ACCEPT && !is_down(e))
        .collect();
    let last = rows
        .iter()
        .rfind(|r| r.status == -1 && attempts.iter().any(|a| Some(a.id) == r.source))
        .ok_or("no -1 about accept")?;
    println!(
        "accept's attempts: {}, the last -1: {}",
        attempts.len(),
        last.id
    );

    // Nothing but the store is left: the flows folder is emptied and no registry is in reach.
    clear_flows()?;
    let db = world.db.clone();
    drop(world);
    let Opened::Ready(conn) = rannoch_store::open(&db, &rannoch_core::migrator())? else {
        return Err("pending".into());
    };
    let ran = walk(&conn, last.id)?;
    println!("walk: {ran:?}");

    assert_eq!(attempts.len(), 3);
    assert_eq!(
        ran,
        [
            Ran {
                ty: ACCEPT,
                payload: json!({ "text": "hello", "ok": true })
            },
            Ran {
                ty: CHECK,
                payload: json!({ "text": "hello", "length": 5 })
            },
            Ran {
                ty: READ,
                payload: json!({ "text": "hello" })
            },
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_5_the_downs_run_from_the_dead_step_back_to_the_first_in_reverse_and_the_ontology_ends_empty()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, world) = dead_at_accept("c2_5", "hello", |_| {}).await?;
    show(&rows);
    let log = world.ontology.log();
    for line in &log {
        println!("  ontology: {line:?}");
    }
    println!("held: {:?}", held(&world));

    // The payload each step's up was given, as its first send to the ontology.
    let first_send = |name: &str| {
        log.iter()
            .find(|(op, from, _)| *op == "send" && from == name)
            .map(|(_, _, data)| data.clone())
    };
    // The downs of the walk back: the last three takes back, after accept's last send.
    let walk_back: Vec<(String, Value)> = log[log.len() - 3..]
        .iter()
        .map(|(op, from, data)| {
            assert_eq!(*op, "take back");
            (from.clone(), data.clone())
        })
        .collect();
    let given: Vec<(String, Value)> = ["accept", "check", "read"]
        .iter()
        .map(|n| ((*n).to_owned(), first_send(n).unwrap_or(Value::Null)))
        .collect();

    assert_eq!(walk_back, given);
    // And in the record, the down events in id order: accept, check, read.
    let downs: Vec<u16> = rows.iter().filter(|r| is_down(r)).map(|r| r.ty).collect();
    assert_eq!(downs, [ACCEPT, CHECK, READ]);
    assert_eq!(
        held(&world),
        [] as [(std::string::String, serde_json::Value); 0]
    );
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
    send(&app, READ, json!({ "text": "hello" }))?;
    send(&app, READ, json!({ "text": "hi" }))?;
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
    let entered_downs: Vec<&str> = world
        .script
        .entered()
        .into_iter()
        .filter(|(_, what)| *what == "down")
        .map(|(name, _)| name)
        .collect();
    println!("downs entered: {entered_downs:?}");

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
    let (rows, _world) = dead_at_accept("c2_8", "hello", |s| s.fail_downs("check")).await?;
    show(&rows);

    let down = rows
        .iter()
        .find(|r| is_down(r) && r.ty == CHECK)
        .ok_or("no down for check")?;
    let st = statuses(&rows, down.id);
    let after = sent_from(&rows, down.id);
    let logged: Vec<String> = errors_logged()
        .into_iter()
        .filter(|line| line.contains(&down.id.to_string()))
        .collect();
    println!(
        "check's down {}: statuses {st:?}; sent from it {after:?}; logged {logged:?}",
        down.id
    );
    let read_down = rows.iter().find(|r| is_down(r) && r.ty == READ);
    println!(
        "read's down after it: {:?}",
        read_down.map(|r| (r.data.clone(), statuses(&rows, r.id)))
    );

    assert_eq!(
        st,
        [(1, json!("taken")), (-1, json!("check's down failed"))]
    );
    assert_eq!(
        logged,
        [format!(
            "the down of check for {} failed: check's down failed",
            down.id
        )]
    );
    assert_eq!(after, [] as [&rannoch_toy_proofs::Record; 0]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c2_9_a_down_whose_up_never_ran_and_a_down_run_twice_change_nothing_and_do_not_fail()
-> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c2_9", &[("one.json", ONE)])?;
    let app = world.start()?;
    let twos = |rows: &[Record]| rows.iter().filter(|r| r.status == 2).count();

    // Something the ontology holds that no down here is about.
    send(&app, READ, json!({ "text": "other" }))?;
    settle(&world.db, |rows| twos(rows) == 1).await?;
    let start = held(&world);

    // A down whose up never ran.
    send(&app, READ, json!({ "down": { "text": "never" } }))?;
    settle(&world.db, |rows| twos(rows) == 2).await?;
    let after_never = held(&world);

    // An up, then its down twice.
    send(&app, READ, json!({ "text": "kept" }))?;
    settle(&world.db, |rows| twos(rows) == 3).await?;
    let after_up = held(&world);
    send(&app, READ, json!({ "down": { "text": "kept" } }))?;
    settle(&world.db, |rows| twos(rows) == 4).await?;
    let after_first_down = held(&world);
    send(&app, READ, json!({ "down": { "text": "kept" } }))?;
    settle(&world.db, |rows| twos(rows) == 5).await?;
    let after_second_down = held(&world);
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
