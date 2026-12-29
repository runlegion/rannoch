//! FR-RANNOCH-159's scenarios, `tests/features/fr_rannoch_159.feature`, each through an app on
//! rannoch. A machine is an app over a store of its own; a process runs one at a time.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use common::door::TYS;
use common::{App, Result, World, one_at_a_time, send};
use rannoch_core::clock::now;
use rannoch_core::{Event, Status};
use rannoch_processor::{Processor, Registry};
use rannoch_uncertainty::{Claim, Kind, Right, Worked, claims, register, waiting};
use serde_json::{Value, json};
use uuid::Uuid;

const PREDICT: u16 = TYS[1];
const WITNESS: u16 = TYS[2];
const ASK: u16 = TYS[3];
const OVERDUE: u16 = 5;
const ACT: u16 = 10;
const CHECK: u16 = 11;

/// Pushing a door, told of in words.
struct Door;

const OPENED: &str = "it opened";

impl Kind for Door {
    const NAME: &'static str = "door";
    const DUE: Duration = Duration::from_secs(60);
    const SETTLES: &'static str = "whether it opened";
    const LOOKS: &'static str = "whoever stands there";
    type Case = String;
    type Says = bool;
    type Happened = String;

    fn act(_: &String) -> String {
        "push".to_owned()
    }
    fn alike(door: &String) -> Vec<(&'static str, String)> {
        vec![("door", door.clone())]
    }
    fn worked(_: &String, told: &String) -> Worked {
        if told == OPENED {
            Worked::Yes
        } else {
            Worked::No
        }
    }
    fn right(says: &bool, told: &String) -> Right {
        if *says == (told == OPENED) {
            Right::Yes
        } else {
            Right::No
        }
    }
    fn known_bad() -> (String, bool, String) {
        ("a wall".to_owned(), true, "it is a wall".to_owned())
    }
}

/// Predicts, then acts. What is told is checked, in the witness's own flow.
const FLOWS: [(&str, &str); 2] = [
    (
        "act.json",
        r#"{ "name": "act", "steps": [ { "do": "door.predict", "next": "act" }, { "do": "act" } ] }"#,
    ),
    (
        "told.json",
        r#"{ "name": "told", "steps": [ { "do": "door.witness", "next": "check" }, { "do": "check" } ] }"#,
    ),
];

/// The act: how many stand.
#[derive(Default)]
struct Acting(Arc<AtomicI64>);

impl Processor for Acting {
    type Input = Value;
    type Output = Value;

    fn up(&self, _: Value, _: Uuid) -> std::result::Result<Value, String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({}))
    }
    fn down(&self, _: Value, _: Uuid) -> std::result::Result<(), String> {
        self.0.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Fails, every time, on what is marked to fall over.
struct Checking;

impl Processor for Checking {
    type Input = Value;
    type Output = Value;

    fn up(&self, told: Value, _: Uuid) -> std::result::Result<Value, String> {
        if told["sighting"] == "falls over" {
            return Err("it fell over".to_owned());
        }
        Ok(json!({}))
    }
    fn down(&self, _: Value, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Starts the app over `world`; the app, and how many acts stand.
fn start(world: &World) -> Result<(App, Arc<AtomicI64>)> {
    let acting = Acting::default();
    let acts = Arc::clone(&acting.0);
    let mut registry = Registry::default();
    register::<Door, _>(&mut registry, TYS)?;
    waiting(&mut registry, OVERDUE)?;
    registry.register("act", ACT, acting)?;
    registry.register("check", CHECK, Checking)?;
    Ok((world.start(registry)?, acts))
}

/// The agent predicts that `door` opens, and acts; the open prediction.
async fn predict(world: &World, app: &App, door: &str, sure: f64) -> Result<Value> {
    let thought = json!({ "case": door, "says": true, "sure": sure, "by": "the agent" });
    app.send(PREDICT, thought)?;
    world.settle().await?;
    let events = world.events(ACT)?;
    let last = events.iter().rfind(|(_, status, _)| *status == 0);
    Ok(last.ok_or("nothing was predicted")?.2["open"].clone())
}

/// What the app is told of `door`, and what is overdue, but for when it began watching.
async fn told(app: &App, door: &str) -> Result<(Value, Value, i64)> {
    let mut answer = app.ask(ASK, json!({ "case": door })).await?;
    let since = answer["watching_since"].take();
    let overdue = app.ask(OVERDUE, json!({})).await?;
    Ok((answer, overdue, since.as_i64().ok_or("not watching")?))
}

/// The one act of `answer`.
fn push(answer: &Value) -> &Value {
    &answer["ways"][0]["acts"][0]
}

/// Scenario: One heard, the other did not.
#[tokio::test(start_paused = true)]
async fn one_heard_the_other_did_not() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given two machines that both know of a prediction, now overdue on both
    let first = World::new("first", &FLOWS)?;
    let (app, _) = start(&first)?;
    let open = predict(&first, &app, "front", 0.9).await?;
    app.stop().await?;
    tokio::time::sleep(Duration::from_secs(30)).await;
    let second = World::new("second", &FLOWS)?;
    second.bring(&first)?;
    tokio::time::sleep(Duration::from_secs(60)).await;

    // And that the first hears that it worked, while the second hears nothing
    // And that both hear of another act that failed, the second an hour after the first
    let at = now().as_millisecond();
    let failed = json!({ "case": "back", "happened": "it stuck", "source": "the log", "at": at, "sighting": "line 3" });
    let machine = first.again()?;
    let (app, _) = start(&machine)?;
    assert_eq!(push(&told(&app, "front").await?.0)["overdue"], 1);
    let opened = json!({ "case": "front", "open": open, "happened": OPENED, "source": "the door", "at": at });
    app.send(WITNESS, opened)?;
    app.send(WITNESS, failed.clone())?;
    machine.settle().await?;
    let since_first = told(&app, "front").await?.2;
    app.stop().await?;
    tokio::time::advance(Duration::from_secs(3600)).await;
    let machine = second.again()?;
    let (app, _) = start(&machine)?;
    app.send(WITNESS, failed)?;
    machine.settle().await?;
    let (front, _, since_second) = told(&app, "front").await?;
    assert_eq!(push(&front)["overdue"], 1);
    assert_ne!(since_first, since_second);
    app.stop().await?;

    // When what each has kept is brought to the other, in either order
    let (third, fourth) = (first.copy()?, second.copy()?);
    first.bring(&second)?;
    second.bring(&first)?;
    fourth.bring(&third)?;
    third.bring(&fourth)?;

    // Then both say that the first act worked, that the second failed once, and when it was seen to
    // And neither says that anything is overdue
    // And bringing them together again changes nothing
    // And each still says since when it has itself been watching
    let mut answers = Vec::new();
    for again in [false, true] {
        if again {
            first.bring(&second)?;
            second.bring(&first)?;
        }
        let machines = [
            (&first, since_first),
            (&second, since_second),
            (&third, since_first),
            (&fourth, since_second),
        ];
        for (world, began) in machines {
            let machine = world.again()?;
            let (app, _) = start(&machine)?;
            let (front, overdue, since) = told(&app, "front").await?;
            let (back, _, _) = told(&app, "back").await?;
            app.stop().await?;
            assert_eq!(push(&front)["worked"], 1);
            let failed = push(&back)["failed"].as_array().ok_or("no failures")?;
            assert_eq!(failed.len(), 1);
            assert_eq!(failed[0]["at"], at);
            assert_eq!(overdue, json!({}));
            assert_eq!(push(&front)["not_seen"], 0);
            assert_eq!(since, began);
            answers.push((front, back));
        }
    }
    assert!(answers.iter().all(|answer| *answer == answers[0]));
    Ok(())
}

/// Scenario: It was told, and then taken back.
#[tokio::test(start_paused = true)]
async fn it_was_told_and_then_taken_back() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("taken-back", &FLOWS)?;
    let (app, _) = start(&world)?;
    let conn = world.connection()?;
    // Given a failure told of by two events, and a success told of by one, each after a prediction
    // that is past its time
    let failing = predict(&world, &app, "front", 0.9).await?;
    let predicting = world.events(ACT)?;
    let predicted = predicting.iter().rfind(|e| e.1 == 0).ok_or("no act")?.0;
    let succeeding = predict(&world, &app, "side", 0.6).await?;
    tokio::time::sleep(Duration::from_secs(120)).await;
    let at = now().as_millisecond();
    let tell = |open: &Value, door: &str, words: &str, at: i64, falls_over: bool| {
        let sighting = falls_over.then_some("falls over");
        json!({ "case": door, "open": open, "happened": words, "source": "the door", "at": at, "sighting": sighting })
    };

    // When the flow of one of the two fails for good, and so does the flow that told of the success
    app.send(
        WITNESS,
        tell(&failing, "front", "it creaked", at - 5000, true),
    )?;
    app.send(WITNESS, tell(&failing, "front", "it stuck", at, false))?;
    app.send(WITNESS, tell(&succeeding, "side", OPENED, at, true))?;
    world.settle().await?;

    // Then the failure still counts, once, with the time and the words of the telling that stands
    let (front, overdue, _) = told(&app, "front").await?;
    let failed = push(&front)["failed"]
        .as_array()
        .ok_or("no failures")?
        .clone();
    assert_eq!(failed.len(), 1);
    assert_eq!(
        (&failed[0]["at"], &failed[0]["happened"]),
        (&json!(at), &json!("it stuck"))
    );

    // And the success is gone: its prediction waits to be seen again, and is overdue
    let side = told(&app, "side").await?.0;
    let act = push(&side);
    assert_eq!(
        (&act["worked"], &act["not_seen"], &act["overdue"]),
        (&json!(0), &json!(1), &json!(1))
    );
    let waiting = overdue["door"]["waiting"]
        .as_array()
        .ok_or("nothing overdue")?;
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0]["about"], "side");

    // And what the predictions are worth is judged without it
    let missed = Claim {
        sure: 0.9,
        came_true: false,
    };
    assert_eq!(claims::<Door>(&conn)?.all, [missed]);

    // When the flow that predicted the failure is itself taken back: an event that has its act as
    // its source fails for good
    app.sender().send(Event {
        id: Uuid::nil(),
        source: Some(predicted),
        ty: CHECK,
        data: json!({ "sighting": "falls over" }),
        run_at: None,
        status: Status::Added,
    })?;
    world.settle().await?;

    // Then the failure still counts, since it happened, and nobody's prediction is judged by it,
    // and nothing about it is waiting to be seen
    let (front, overdue, _) = told(&app, "front").await?;
    let act = push(&front);
    assert_eq!(act["failed"], json!(failed));
    assert_eq!(act["not_seen"], 0);
    assert_eq!(claims::<Door>(&conn)?.all, []);
    assert_eq!(overdue["door"]["waiting"].as_array().map(Vec::len), Some(1));
    app.stop().await
}

/// Scenario: The witness falls over.
#[tokio::test(start_paused = true)]
async fn the_witness_falls_over() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("falls-over", &FLOWS)?;
    let (app, acts) = start(&world)?;
    // Given an act that is done, and a witness of it sent as an event of its own
    let open = predict(&world, &app, "front", 0.9).await?;
    assert_eq!(acts.load(Ordering::SeqCst), 1);
    let at = now().as_millisecond();
    let seen = json!({ "case": "front", "open": open, "happened": OPENED, "source": "the door", "at": at, "sighting": "falls over" });
    send(&app.sender(), WITNESS, seen, None)?;

    // When the witness fails for good
    world.settle().await?;
    assert!(
        world
            .events(CHECK)?
            .iter()
            .any(|(_, status, _)| *status == -1)
    );

    // Then the act stands, and its prediction is still waiting to be seen
    assert_eq!(acts.load(Ordering::SeqCst), 1);
    let (front, _, _) = told(&app, "front").await?;
    let act = push(&front);
    assert_eq!((&act["worked"], &act["not_seen"]), (&json!(0), &json!(1)));
    app.stop().await
}
