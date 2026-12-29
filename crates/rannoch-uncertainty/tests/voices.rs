//! A unit of FR-RANNOCH-158: over 500 random mixes, how often an act works by what was seen lies
//! inside the range for the unseen.

mod common;

use std::time::Duration;

use common::kept::Alike;
use common::{Result, World, one_at_a_time};
use rannoch_core::clock::new_id;
use rannoch_processor::Registry;
use rannoch_uncertainty::{Kind, Right, Worked, register};
use serde_json::json;

/// A try at a boss, on a night: a night speaks with one voice.
struct Pull;

impl Kind for Pull {
    const NAME: &'static str = "pull";
    const DUE: Duration = Duration::from_secs(60);
    const SETTLES: &'static str = "whether the boss died";
    const LOOKS: &'static str = "the log";
    /// The boss, and the night.
    type Case = (u64, u64);
    type Says = bool;
    type Happened = bool;

    fn act(_: &(u64, u64)) -> String {
        "pull".to_owned()
    }
    fn alike((boss, _): &(u64, u64)) -> Vec<(&'static str, String)> {
        vec![("boss", boss.to_string())]
    }
    fn voice((_, night): &(u64, u64)) -> Option<String> {
        Some(night.to_string())
    }
    fn worked(_: &(u64, u64), won: &bool) -> Worked {
        if *won { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, won: &bool) -> Right {
        if says == won { Right::Yes } else { Right::No }
    }
    fn known_bad() -> ((u64, u64), bool, bool) {
        ((0, 0), true, false)
    }
}

#[tokio::test(start_paused = true)]
async fn what_was_seen_lies_inside_the_range_for_the_unseen() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("voices", &[])?;
    let mut registry = Registry::<u16>::default();
    register::<Pull, _>(&mut registry, [1, 2, 3, 4])?;
    let mut conn = world.connection()?;
    let tx = conn.transaction()?;
    let mut seed = 7_u64;
    let mut below = |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        u32::try_from((seed >> 33) % n)
    };
    // The share of each boss's nights that worked, by what was seen; none when nothing was.
    let mut shares = Vec::new();
    for boss in 0..500_u64 {
        let (mut sum, mut heard) = (0.0, 0.0);
        let name = boss.to_string();
        let boss_kept = Alike {
            kind: "pull",
            way: "boss",
            by: &name,
        };
        for night in 0..=below(4)? {
            let case = json!([boss, night]);
            let (won, lost, unseen) = (below(4)?, below(4)?, below(5)?);
            for n in 0..won + lost {
                boss_kept.seen(&tx, (&case, None), &json!(n < won), ("the log", 0))?;
            }
            for _ in 0..unseen {
                boss_kept.predicted(&tx, &case, "the agent")?;
            }
            if won + lost > 0 {
                sum += f64::from(won) / f64::from(won + lost);
                heard += 1.0;
            }
        }
        shares.push((heard > 0.0).then_some(sum / heard));
    }
    tx.commit()?;

    let mut checked = 0;
    for (boss, share) in shares.into_iter().enumerate() {
        let answer = registry.up(4, &json!({ "case": [boss, 0] }).to_string(), new_id())?;
        let often = &answer["ways"][0]["acts"][0]["often"];
        let Some(share) = share else {
            assert!(often.is_null(), "boss {boss}: {often}");
            continue;
        };
        let low = often["if_unseen_failed"].as_f64().ok_or("no low end")?;
        let high = often["if_unseen_worked"].as_f64().ok_or("no high end")?;
        let inside = low <= share + 1e-9 && share <= high + 1e-9;
        assert!(
            inside && low >= 0.0 && high <= 1.0,
            "boss {boss}: {low} {share} {high}"
        );
        checked += 1;
    }
    assert!(checked > 400, "only {checked} were seen at all");
    Ok(())
}
