//! A unit of FR-RANNOCH-158: which of a list a step's answer keeps: the newest 3 of each different
//! thing that happened, and 10 different ones.

mod common;

use std::time::Duration;

use common::kept::Alike;
use common::{Result, World, one_at_a_time};
use rannoch_core::clock::new_id;
use rannoch_processor::Registry;
use rannoch_uncertainty::{Kind, Right, Worked, register};
use serde_json::{Value, json};

struct Run;

impl Kind for Run {
    const NAME: &'static str = "run";
    const DUE: Duration = Duration::from_secs(60);
    const SETTLES: &'static str = "how it ended";
    const LOOKS: &'static str = "the log";
    type Case = String;
    type Says = bool;
    /// How it went wrong.
    type Happened = String;

    fn act(_: &String) -> String {
        "run".to_owned()
    }
    fn alike(job: &String) -> Vec<(&'static str, String)> {
        vec![("job", job.clone())]
    }
    fn worked(_: &String, _: &String) -> Worked {
        Worked::No
    }
    fn right(_: &bool, _: &String) -> Right {
        Right::No
    }
    fn known_bad() -> (String, bool, String) {
        (String::new(), true, "it broke".to_owned())
    }
}

/// When and how each failure in a list was, oldest first.
fn listed(answer: &Value) -> Result<Vec<(i64, String)>> {
    let failed = answer["ways"][0]["acts"][0]["failed"].as_array();
    let each = failed.ok_or("no list")?.iter().map(|s| {
        let at = s["at"].as_i64()?;
        Some((at, s["happened"].as_str()?.to_owned()))
    });
    Ok(each.collect::<Option<_>>().ok_or("a failure has no time")?)
}

#[tokio::test(start_paused = true)]
async fn a_short_list_keeps_the_newest_few_of_each() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("few", &[])?;
    let mut registry = Registry::<u16>::default();
    register::<Run, _>(&mut registry, [1, 2, 3, 4])?;
    let conn = world.connection()?;
    let keep = |job: &str, at: i64, how: &str| {
        let kept = Alike {
            kind: "run",
            way: "job",
            by: job,
        };
        kept.seen(&conn, (&json!(job), None), &json!(how), ("the log", at))
    };
    // One odd failure, older than forty alike.
    keep("alike", 1, "odd")?;
    for at in 2..42 {
        keep("alike", at, "same")?;
    }
    // Twenty-five that are all different.
    for at in 0..25 {
        keep("different", at, &format!("way {at}"))?;
    }
    let ask = |ty, job: &str| registry.up(ty, &json!({ "case": job }).to_string(), new_id());

    let (short, whole) = (ask(1, "alike")?, ask(4, "alike")?);
    let same = |at| (at, "same".to_owned());
    let newest = [(1, "odd".to_owned()), same(39), same(40), same(41)];
    assert_eq!(listed(&short)?, newest);
    assert_eq!(short["ways"][0]["acts"][0]["left_out"]["failed"], 37);
    assert_eq!(listed(&whole)?.len(), 41);
    assert_eq!(whole["ways"][0]["acts"][0]["left_out"]["failed"], 0);

    let short = ask(1, "different")?;
    let newest: Vec<_> = (15..25).map(|at| (at, format!("way {at}"))).collect();
    assert_eq!(listed(&short)?, newest);
    assert_eq!(short["ways"][0]["acts"][0]["left_out"]["failed"], 15);
    Ok(())
}
