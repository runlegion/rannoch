//! FR-RANNOCH-160's scenario, `tests/features/fr_rannoch_160.feature`, through an app on rannoch.

mod common;

use std::time::Duration;

use common::door::{Door, TYS};
use common::kept::Alike;
use common::{Result, World, one_at_a_time};
use rannoch_core::clock::now;
use rannoch_processor::Registry;
use rannoch_uncertainty::{Kind, Right, Worked, register, waiting};
use serde_json::json;

/// Ringing a bell, on a day.
struct Bell;

impl Kind for Bell {
    const NAME: &'static str = "bell";
    const DUE: Duration = Duration::from_secs(60);
    const SETTLES: &'static str = "whether anybody came";
    const LOOKS: &'static str = "the porter";
    type Case = String;
    type Says = bool;
    type Happened = bool;

    fn act(_: &String) -> String {
        "ring".to_owned()
    }
    fn alike(bell: &String) -> Vec<(&'static str, String)> {
        vec![("bell", bell.clone())]
    }
    fn worked(_: &String, came: &bool) -> Worked {
        if *came { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, came: &bool) -> Right {
        if says == came { Right::Yes } else { Right::No }
    }
    fn known_bad() -> (String, bool, bool) {
        ("no bell".to_owned(), true, false)
    }
}

/// Scenario: The checks died in the night (01a2c35d-4d50-7bea-9e48-8d1e3499be45).
#[tokio::test(start_paused = true)]
async fn the_checks_died_in_the_night() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given an app whose agent predicts, and whose witness died in the night with 5,000
    // predictions of one kind waiting, and one of another
    let world = World::new("night", &[])?;
    let mut registry = Registry::default();
    register::<Door, _>(&mut registry, TYS)?;
    register::<Bell, _>(&mut registry, [21, 22, 23, 24])?;
    waiting(&mut registry, 5)?;
    let app = world.start(registry)?;
    let mut conn = world.connection()?;
    let evening = now().as_millisecond();
    let kept = |kind, way, by| Alike { kind, way, by };
    let tx = conn.transaction()?;
    let mut longest = Vec::new();
    for n in 0..5000 {
        let front = kept("door", "door", "front");
        let id = front.predicted_due(&tx, &json!("front"), "the agent", evening + 5000 - n)?;
        if n >= 4997 {
            longest.insert(0, json!(id));
        }
    }
    let tomorrow = evening + 86_400_000;
    let gate = kept("bell", "bell", "the gate");
    gate.predicted_due(&tx, &json!("the gate"), "the agent", tomorrow)?;
    tx.commit()?;
    let thought = json!({ "case": "the hall", "says": true, "sure": 0.6, "by": "the agent" });
    app.send(22, thought)?;
    world.settle().await?;
    let due = now().as_millisecond() + 60_000;

    // When somebody asks in the morning what is overdue
    tokio::time::advance(Duration::from_hours(8)).await;
    let overdue = app.ask(5, json!({})).await?;

    // Then they are given the one, and the longest overdue of the 5,000, and told how many more
    // there are
    let of_doors = overdue["door"]["waiting"].as_array().ok_or("no doors")?;
    let doors: Vec<_> = of_doors.iter().map(|w| w["id"].clone()).collect();
    assert_eq!(doors, longest);
    assert_eq!(overdue["door"]["left_out"], 4997);

    // And each says what was claimed and how sure, by whom, about what, what would settle it, who
    // should have looked, and when it was due
    // And one that is not due until tomorrow is not among them
    let bells = overdue["bell"]["waiting"].as_array().ok_or("no bells")?;
    assert_eq!(bells.len(), 1);
    let mut one = bells[0].clone();
    let open = one["id"].take();
    let about = one["due"].take().as_i64().ok_or("no time")?;
    assert!(
        (due - 1000..=due).contains(&about),
        "due {about}, not {due}"
    );
    let known = json!({
        "id": null, "due": null, "kind": "bell", "about": "the hall", "says": true, "sure": 0.6,
        "by": "the agent", "settles": "whether anybody came", "looks": "the porter",
    });
    assert_eq!(one, known);

    // When they look at the one, and tell the app what they saw
    let at = now().as_millisecond();
    let seen =
        json!({ "case": "the hall", "open": open, "happened": false, "source": "Edi", "at": at });
    app.send(23, seen)?;
    world.settle().await?;

    // Then it is no longer overdue, and the next agent to ask is told how it went
    let overdue = app.ask(5, json!({})).await?;
    assert!(overdue["bell"].is_null(), "{overdue}");
    let answer = app.ask(24, json!({ "case": "the hall" })).await?;
    let failed = &answer["ways"][0]["acts"][0]["failed"];
    assert_eq!(
        (&failed[0]["source"], &failed[1]),
        (&json!("Edi"), &json!(null))
    );

    // And when the agent that predicted says of another that it surely came true, that one is still
    // overdue
    let own = json!({ "case": "front", "open": longest[0], "happened": true, "source": "the agent", "at": at });
    app.send(TYS[2], own)?;
    world.settle().await?;
    let doors = app.ask(5, json!({ "kind": "door" })).await?;
    let all = doors["door"]["waiting"].as_array().ok_or("no doors")?;
    assert_eq!((all.len(), &all[0]["id"]), (5000, &longest[0]));
    app.stop().await
}
