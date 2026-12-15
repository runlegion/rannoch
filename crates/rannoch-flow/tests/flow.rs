//! The toy's `flow.rs`, `c1_1` to `c1_8` of document 01a26ce9-ccb1-7443-bb31-ed84c4df8579, run against
//! the build: a flow file read at start wires registered processors, and each step's result is
//! the next event's payload. Then the refusals at start FR-RANNOCH-145 errors gives. Every flow
//! comes from a file the test writes into the folder the settings name.

mod common;

use common::{
    ACCEPT, BRANCH, CHECK, PIPE, READ, REJECT, Record, Result, Script, Text, Ty, World, events,
    flows, has, one_at_a_time, read_processor, registry, rows, sent_from, settle, show, statuses,
    write_flow,
};
use rannoch_flow::{Refused, Wired};
use rannoch_processor::{Refused as Taken, Registry};
use serde_json::{Value, json};

/// Runs `text` through PIPE in a new store; the settled rows and the world.
async fn pipe(name: &str, text: &str) -> Result<(Vec<Record>, World)> {
    let world = World::new(name, &[("pipe.json", PIPE)])?;
    let app = world.start()?;
    app.send(READ, json!({ "text": text }))?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    Ok((rows(&world.db)?, world))
}

#[tokio::test(start_paused = true)]
async fn c1_1_a_flow_file_in_the_settings_folder_is_read_at_start_and_three_steps_chain_by_source()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, _world) = pipe("c1_1", "hello").await?;
    show(&rows);

    let events = events(&rows);
    let tys: Vec<u16> = events.iter().map(|e| e.ty).collect();
    println!("tys: {tys:?}");
    assert_eq!(tys, [READ, CHECK, ACCEPT]);
    assert_eq!(events[0].source, None);
    assert_eq!(events[1].source, Some(events[0].id));
    assert_eq!(events[2].source, Some(events[1].id));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_2_each_payload_after_the_first_is_exactly_the_result_of_the_step_before() -> Result<()>
{
    let _one = one_at_a_time().await;
    let (rows, world) = pipe("c1_2", "hello").await?;
    let outputs = world.script.outputs();
    let events = events(&rows);
    println!("outputs: {outputs:?}");
    let payloads: Vec<&Value> = events.iter().map(|e| &e.data).collect();
    println!("payloads: {payloads:?}");

    assert_eq!(outputs.len(), 3);
    assert_eq!(outputs[0].0, "read");
    assert_eq!(events[1].data, outputs[0].1);
    assert_eq!(outputs[1].0, "check");
    assert_eq!(events[2].data, outputs[1].1);
    // No field beyond the result's own.
    assert_eq!(events[1].data, json!({ "text": "hello", "length": 5 }));
    assert_eq!(events[2].data, json!({ "text": "hello", "ok": true }));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_3_the_2_of_a_step_with_a_next_carries_no_result_and_the_last_steps_2_carries_it()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, world) = pipe("c1_3", "hello").await?;
    let events = events(&rows);
    let twos: Vec<Value> = events
        .iter()
        .map(|e| {
            let st = statuses(&rows, e.id);
            println!("{} statuses: {st:?}", e.ty);
            st.into_iter()
                .find(|(s, _)| *s == 2)
                .map_or(json!("NO 2"), |(_, d)| d)
        })
        .collect();
    let last = world.script.outputs().pop().map(|(_, v)| v);

    assert_eq!(twos[0], Value::Null);
    assert_eq!(twos[1], Value::Null);
    assert_eq!(Some(twos[2].clone()), last);
    assert_eq!(twos[2], json!({ "accepted": "hello" }));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_4_an_if_list_sends_a_matching_result_to_its_entry_and_any_other_to_the_last()
-> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c1_4", &[("intake.json", BRANCH)])?;
    let app = world.start()?;
    app.send(READ, json!({ "text": "hello" }))?;
    app.send(READ, json!({ "text": "hi" }))?;
    settle(&world.db, |rows| {
        has(rows, ACCEPT, 2) && has(rows, REJECT, 2)
    })
    .await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    // For each check event: its result (the next event's payload) and the ty that follows.
    let mut followed = Vec::new();
    for check in events(&rows).into_iter().filter(|e| e.ty == CHECK) {
        let after = sent_from(&rows, check.id);
        let after: Vec<(u16, Value)> = after.iter().map(|e| (e.ty, e.data.clone())).collect();
        followed.push(after);
    }
    println!("followed: {followed:?}");
    assert_eq!(
        followed,
        [
            vec![(ACCEPT, json!({ "text": "hello", "ok": true }))],
            vec![(REJECT, json!({ "text": "hi", "ok": false }))],
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_5_after_the_flow_file_is_edited_and_the_app_restarted_the_run_follows_the_edit()
-> Result<()> {
    let _one = one_at_a_time().await;
    let before = r#"{ "name": "edited", "steps": [ { "do": "read", "next": "accept" }, { "do": "accept" } ] }"#;
    let after = r#"{ "name": "edited", "steps": [ { "do": "read", "next": "reject" }, { "do": "reject" } ] }"#;
    let world = World::new("c1_5", &[("edited.json", before)])?;

    let app = world.start()?;
    app.send(READ, json!({ "text": "first" }))?;
    settle(&world.db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;

    // The file is edited on disk; the same binary starts the app again over the same store.
    write_flow("edited.json", after)?;
    let app = world.start()?;
    app.send(READ, json!({ "text": "second" }))?;
    settle(&world.db, |rows| has(rows, REJECT, 2)).await?;
    app.stop().await?;

    let rows = rows(&world.db)?;
    show(&rows);
    let mut followed = Vec::new();
    for read in events(&rows).into_iter().filter(|e| e.ty == READ) {
        let after: Vec<u16> = sent_from(&rows, read.id).iter().map(|e| e.ty).collect();
        followed.push((read.data["text"].clone(), after));
    }
    println!("followed: {followed:?}");
    assert_eq!(
        followed,
        [
            (json!("first"), vec![ACCEPT]),
            (json!("second"), vec![REJECT])
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_6_a_second_processor_under_a_name_or_a_number_already_given_is_refused() -> Result<()> {
    let mut registry = Registry::default();
    let first = registry.register("read", Ty(READ), read_processor("read"));
    let same_name = registry.register("read", Ty(99), read_processor("again"));
    let same_number = registry.register("other", Ty(READ), read_processor("other"));
    println!("first: {first:?}, same name: {same_name:?}, same number: {same_number:?}");

    assert_eq!(first, Ok(()));
    assert_eq!(same_name, Err(Taken::Name("read".to_owned())));
    assert_eq!(same_number, Err(Taken::Number(READ)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_7_a_payload_that_does_not_fit_the_input_struct_gets_serdes_message_and_no_code_runs()
-> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c1_7", &[("pipe.json", PIPE)])?;
    let app = world.start()?;
    let payload = json!({ "txt": 5 });
    app.send(READ, payload.clone())?;
    settle(&world.db, |rows| {
        events(rows)
            .iter()
            .any(|e| e.ty == READ && statuses(rows, e.id).iter().any(|(s, _)| *s == -1))
    })
    .await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let serde = match serde_json::from_value::<Text>(payload) {
        Ok(_) => return Err("the payload fits".into()),
        Err(e) => e.to_string(),
    };
    let first = events(&rows)[0];
    let first_statuses = statuses(&rows, first.id);
    println!("serde: {serde:?}; the first event's statuses: {first_statuses:?}");
    println!("code entered: {:?}", world.script.entered());

    assert_eq!(first_statuses, [(1, json!("taken")), (-1, json!(serde))]);
    assert_eq!(world.script.entered(), []);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn c1_8_an_event_whose_ty_has_no_processor_gets_no_processor_and_no_retry() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("c1_8", &[("pipe.json", PIPE)])?;
    let app = world.start()?;
    app.send(99, json!({ "text": "hello" }))?;
    settle(&world.db, |rows| !rows.is_empty()).await?;
    // Long enough for any retry's wait to come.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);

    let event = events(&rows)[0];
    assert_eq!(event.ty, 99);
    assert_eq!(
        statuses(&rows, event.id),
        [(1, json!("taken")), (-1, json!("no processor"))]
    );
    assert_eq!(sent_from(&rows, event.id), [] as [&Record; 0]);
    println!("rows: {}", rows.len());
    assert_eq!(rows.len(), 3);
    Ok(())
}

/// What the app's start says of `files` as its flow files: every reason it refuses them.
fn refused(files: &[(&str, &str)]) -> Result<Vec<String>> {
    flows(files)?;
    let wired = Wired::<Ty, Value>::read(registry(&std::sync::Arc::new(Script::default()))?);
    match wired {
        Ok(_) => Err("the start took them".into()),
        Err(Refused(reasons)) => {
            println!("refused: {reasons:?}");
            Ok(reasons)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_do_or_a_next_naming_a_processor_that_is_not_registered_is_refused_at_start() -> Result<()>
{
    let _one = one_at_a_time().await;
    let by_do = r#"{ "name": "by_do", "steps": [ { "do": "write" } ] }"#;
    let by_next = r#"{ "name": "by_next", "steps": [
        { "do": "read", "next": "file" },
        { "do": "check", "next": [ { "if": { "ok": true }, "next": "accept" }, { "next": "bin" } ] }
    ] }"#;

    let reasons = refused(&[("by_do.json", by_do), ("by_next.json", by_next)])?;

    assert_eq!(
        reasons,
        [
            "flow by_do: no processor named write",
            "flow by_next: no processor named file",
            "flow by_next: no processor named bin",
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_next_list_whose_last_entry_has_an_if_is_refused_at_start() -> Result<()> {
    let _one = one_at_a_time().await;
    let last_if = r#"{ "name": "last_if", "steps": [
        { "do": "check", "next": [
            { "if": { "ok": true }, "next": "accept" },
            { "if": { "ok": false }, "next": "reject" }
        ] }
    ] }"#;

    let reasons = refused(&[("last_if.json", last_if)])?;

    let said = "flow last_if: check's entry 1 must have one if, the last none";
    assert_eq!(reasons, [said]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_processor_named_in_two_steps_in_one_file_or_in_two_is_refused_at_start() -> Result<()> {
    let _one = one_at_a_time().await;
    let twice = r#"{ "name": "twice", "steps": [
        { "do": "read", "next": "accept" }, { "do": "accept" }, { "do": "read" }
    ] }"#;
    let one = r#"{ "name": "one", "steps": [ { "do": "check" } ] }"#;
    let other = r#"{ "name": "other", "steps": [ { "do": "check" } ] }"#;

    let in_one = refused(&[("twice.json", twice)])?;
    let in_two = refused(&[("one.json", one), ("other.json", other)])?;

    assert_eq!(in_one, ["flow twice: read has a place already"]);
    assert_eq!(in_two, ["flow other: check has a place already"]);
    Ok(())
}
