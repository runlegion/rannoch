//! FR-RANNOCH-161's scenarios, `tests/features/fr_rannoch_161.feature`: an app reads what its kinds
//! have kept and asks what it is worth. What was kept before is rows; what comes next goes through
//! the kind's own steps.

mod common;

use std::time::Duration;

use common::door::{Door, TYS};
use common::kept::Alike;
use common::{Result, World, one_at_a_time};
use rannoch_core::clock::{new_id, now};
use rannoch_processor::Registry;
use rannoch_uncertainty::{
    Beta, Better, Drift, FLAT, Kind, Meaning, Right, Worked, brier, claims, misses, promise,
    quantile_line, register, steady, tie,
};
use rusqlite::Connection;
use serde_json::{Value, json};

const FRONT: Alike<'_> = Alike {
    kind: "door",
    way: "door",
    by: "front",
};
const AGENT: &str = "the agent";
const DOOR: &str = "the door";

/// The agent says something of the front door, 0.9 sure, and each of `saw` tells what they saw and
/// how long after it was said, in milliseconds.
fn said(conn: &Connection, says: &Value, saw: &[(&str, Value, i64)]) -> Result<()> {
    let (front, at) = (json!("front"), now().as_millisecond());
    let id = FRONT.claimed(conn, &front, (AGENT, at), (says, Some(0.9)))?;
    for (source, happened, after) in saw {
        FRONT.seen(conn, (&front, Some(&id)), happened, (source, at + after))?;
    }
    Ok(())
}

/// Scenario: An agent that becomes too sure (01a2c35d-4e05-7f7d-b429-43e0aca9bddf).
#[tokio::test(start_paused = true)]
async fn an_agent_that_becomes_too_sure() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("too-sure", &[])?;
    let mut registry = Registry::<u16>::default();
    register::<Door, _>(&mut registry, TYS)?;
    let mut conn = world.connection()?;
    // Given an agent that says 0.9 every time, and has been right nine times in ten for 200 answers
    // And some of its oldest claims are in a shape that the app no longer reads
    let tx = conn.transaction()?;
    for _ in 0..3 {
        said(&tx, &json!("it opens"), &[(DOOR, json!(true), 1)])?;
    }
    for n in 0..200 {
        said(&tx, &json!(true), &[(DOOR, json!(n % 10 != 0), 1)])?;
    }
    // None of these can judge it: nobody saw, its own word, seen before it spoke, and two who
    // disagree.
    for _ in 0..20 {
        let wrong = json!(false);
        said(&tx, &json!(true), &[])?;
        said(&tx, &json!(true), &[(AGENT, wrong.clone(), 1)])?;
        said(&tx, &json!(true), &[(DOOR, wrong.clone(), -1)])?;
        let two = [(DOOR, wrong, 1), ("a log", json!(true), 1)];
        said(&tx, &json!(true), &two)?;
    }
    tx.commit()?;

    // When the app asks what its 0.9 has meant
    let judged = claims::<Door>(&conn)?;
    let meant = Meaning::learn(&judged.all).ok_or("no claims")?.of(0.9);
    let mut drift = Drift::default();
    judged.all.iter().for_each(|claim| drift.answer(claim));

    // Then it is told about 0.9, and that nothing says otherwise, and how many claims could not be
    // read
    // And it is judged only by what somebody else saw after it had spoken: not by what nobody has
    // seen, nor by its own word, nor by what had already happened, nor where two witnesses disagree
    assert!((meant - 0.9).abs() < 1e-9, "{meant}");
    assert!(!drift.moved());
    assert_eq!((judged.all.len(), judged.unreadable), (200, 3));

    // When it then comes to be right only six times in ten
    // Then within 200 more answers the app is told that its claims do not mean what they say
    let [_, predict, witness, _] = TYS;
    let mut answers = 0;
    while !drift.moved() && answers < 200 {
        tokio::time::advance(Duration::from_secs(1)).await;
        let thought = json!({ "case": "front", "says": true, "sure": 0.9, "by": AGENT });
        let open = registry.up(predict, &thought.to_string(), new_id())?["open"].clone();
        let seen = json!({
            "case": "front", "open": open, "happened": answers % 10 < 6, "source": DOOR,
            "at": now().as_millisecond(),
        });
        registry.up(witness, &seen.to_string(), new_id())?;
        let last = claims::<Door>(&conn)?.all;
        drift.answer(last.last().ok_or("no claims")?);
        answers += 1;
    }
    assert!(drift.moved(), "not told in 200 answers");

    // And it is told how much of the agent's score is being too sure, how much is telling right
    // from wrong, and how much nobody could have known
    let since = claims::<Door>(&conn)?.all.split_off(200);
    let score = brier(&since).ok_or("no claims")?;
    println!("told after {answers} answers: {score:?}");
    let whole = score.off - score.sorts + score.unavoidable;
    assert!((score.score - whole).abs() < 1e-9);
    assert!(score.off > 0.05, "{score:?}");
    // It says 0.9 every time, so it tells nothing apart.
    assert!(
        score.sorts.abs() < 1e-9 && score.unavoidable > 0.2,
        "{score:?}"
    );
    Ok(())
}

/// How long a piece of work takes, in minutes.
struct Work;

impl Kind for Work {
    const NAME: &'static str = "work";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "the clock";
    const LOOKS: &'static str = "the clock";
    type Case = u64;
    type Says = f64;
    type Happened = f64;

    fn act(_: &u64) -> String {
        "work".to_owned()
    }
    fn alike(_: &u64) -> Vec<(&'static str, String)> {
        vec![("sort", "work".to_owned())]
    }
    fn worked(_: &u64, took: &f64) -> Worked {
        if *took < 480.0 {
            Worked::Yes
        } else {
            Worked::No
        }
    }
    fn right(says: &f64, took: &f64) -> Right {
        Right::MissedBy(took - says)
    }
    /// Work that took more than a day of it.
    fn known_bad() -> (u64, f64, f64) {
        (0, 1.0, 1000.0)
    }
}

/// Finishes the next `more` pieces of work, each said to take 100 minutes and taking from 60 to
/// 140 of them with no pattern.
fn finish(conn: &Connection, done: &mut u64, seed: &mut u64, more: u64) -> Result<()> {
    for _ in 0..more {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        let took = 60.0 + f64::from(u32::try_from((*seed >> 20) % 8001)?) / 100.0;
        timed(conn, *done, &[took])?;
        *done += 1;
    }
    Ok(())
}

/// One piece of work, said to take 100 minutes, and what each clock made of it.
fn timed(conn: &Connection, piece: u64, clocks: &[f64]) -> Result<()> {
    let work = Alike {
        kind: "work",
        way: "sort",
        by: "work",
    };
    // Each piece is its own millisecond, so they are in order.
    let at = now().as_millisecond();
    let case = json!(piece);
    let id = work.claimed(conn, &case, ("the planner", at), (&json!(100.0), None))?;
    for (n, took) in clocks.iter().enumerate() {
        let clock = format!("clock {n}");
        work.seen(conn, (&case, Some(&id)), &json!(took), (&clock, at))?;
    }
    Ok(())
}

/// Scenario: How long will it take (01a2c35d-4e05-70d0-bcc4-6d3a6812ac84).
#[tokio::test(start_paused = true)]
#[allow(clippy::cast_precision_loss, reason = "a few hundred pieces of work")]
async fn how_long_will_it_take() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("how-long", &[])?;
    let conn = world.connection()?;
    let (mut done, mut seed) = (0, 88_172_645_463_325_252_u64);
    // Given an app that predicts how long its work takes, and has seen 8 pieces of work finish
    register::<Work, _>(&mut Registry::<u16>::default(), [21, 22, 23, 24])?;
    let by = |conn: &Connection| -> Result<Vec<f64>> {
        Ok(misses::<Work>(conn)?
            .all
            .iter()
            .map(|miss| miss.by)
            .collect())
    };
    finish(&conn, &mut done, &mut seed, 8)?;

    // When it asks how far off to expect the next one, nine times in ten
    // Then it is told that this is too few, and how many it needs
    assert_eq!(promise(&by(&conn)?, 0.9), Err(9));

    // When 200 more have finished, with times no pattern explains
    tokio::time::advance(Duration::from_secs(1)).await;
    finish(&conn, &mut done, &mut seed, 200)?;
    let missed = by(&conn)?;
    assert_eq!(missed.len(), 208);

    // Then it is given the usual range, and a range to count on, and about nine in ten of the next
    // 200 fall inside that
    let rows = vec![Vec::new(); missed.len()];
    let line = |q| quantile_line(&rows, &missed, q).map(|line| line[0]);
    let (low, high) = (
        line(0.05).ok_or("no low end")?,
        line(0.95).ok_or("no high end")?,
    );
    assert!(
        (-40.0..-30.0).contains(&low) && (30.0..=40.0).contains(&high),
        "{low} to {high}"
    );
    let count_on = promise(&missed, 0.9).map_err(|needs| format!("needs {needs}"))?;
    tokio::time::advance(Duration::from_secs(1)).await;
    finish(&conn, &mut done, &mut seed, 200)?;
    let next = by(&conn)?.split_off(208);
    let inside = next.iter().filter(|miss| miss.abs() <= count_on).count();
    println!("usual {low} to {high}, promised {count_on}, held {inside} of 200");
    assert!(
        (165..=195).contains(&inside),
        "{inside} of 200 inside {count_on}"
    );

    // And a piece of work that two clocks timed a little differently counts once
    tokio::time::advance(Duration::from_secs(1)).await;
    timed(&conn, done, &[103.0, 104.0])?;
    let all = by(&conn)?;
    assert_eq!((all.len(), all.last()), (409, Some(&3.5)));

    // And it is told whether the average would hold up, had the work been a little different
    let cases: Vec<_> = all
        .iter()
        .enumerate()
        .map(|(n, miss)| (n.to_string(), *miss))
        .collect();
    let average = |misses: &[f64]| misses.iter().sum::<f64>() / misses.len() as f64;
    let range = steady(&cases, average, 0.95, 2000).ok_or("no range")?;
    let now = average(&all);
    assert!(range.low < now && now < range.high, "{now} in {range:?}");
    assert!(range.high - range.low < 6.0, "{range:?}");
    Ok(())
}

/// What one of two models says of whether a door opens. Each is a kind of its own, since each has
/// its own record.
struct Says<const MODEL: u8>;

impl<const MODEL: u8> Kind for Says<MODEL> {
    const NAME: &'static str = if MODEL == 1 {
        "the first model"
    } else {
        "the second model"
    };
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "whether it opened";
    const LOOKS: &'static str = "the door";
    type Case = String;
    type Says = bool;
    type Happened = bool;

    fn act(_: &String) -> String {
        "push".to_owned()
    }
    fn alike(door: &String) -> Vec<(&'static str, String)> {
        vec![("door", door.clone())]
    }
    fn worked(_: &String, opened: &bool) -> Worked {
        if *opened { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, opened: &bool) -> Right {
        if says == opened {
            Right::Yes
        } else {
            Right::No
        }
    }
    fn known_bad() -> (String, bool, bool) {
        ("a wall".to_owned(), true, false)
    }
}

/// How often the model has been right, by what has been judged of it.
fn record<const MODEL: u8>(conn: &Connection) -> Result<Beta> {
    let judged = claims::<Says<MODEL>>(conn)?.all;
    let right = judged.iter().filter(|claim| claim.came_true).count();
    let count = |n: usize| u32::try_from(n).map(f64::from);
    Ok(Beta::new(FLAT, count(right)?, count(judged.len())?))
}

/// Scenario: Two say different things (01a2c35d-4e05-7922-8658-70f2a817b4d4).
#[tokio::test(start_paused = true)]
async fn two_say_different_things() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("two", &[])?;
    let conn = world.connection()?;
    // Both say of each of `acts` doors whether it opens: the first is right of so many of them,
    // the second of so many, and one door opens or does not for both.
    let answered = |acts: usize, first_right: usize, second_right: usize| -> Result<()> {
        let at = now().as_millisecond();
        for n in 0..acts {
            let door = format!("door {n}");
            let opened = n < first_right;
            let second = if n < second_right { opened } else { !opened };
            for (kind, says) in [(Says::<1>::NAME, true), (Says::<2>::NAME, second)] {
                let model = Alike {
                    kind,
                    way: "door",
                    by: &door,
                };
                let (case, says) = (json!(door), (&json!(says), Some(0.8)));
                let id = model.claimed(&conn, &case, (kind, at), says)?;
                model.seen(&conn, (&case, Some(&id)), &json!(opened), (DOOR, at))?;
            }
        }
        Ok(())
    };
    // Given two models that say different things about the same act, one right 3 times of 3 and the
    // other 2 of 3
    answered(3, 3, 2)?;

    // When the app asks which to believe
    // Then it is told that nobody can tell yet
    let which = tie(&record::<1>(&conn)?, &record::<2>(&conn)?, 0.95);
    assert!(matches!(which, Better::CannotTell(_)), "{which:?}");

    // When the first has been right 45 times of 50, and the second 30 of 50
    answered(47, 42, 28)?;

    // Then it is told the first, and how sure that is
    let which = tie(&record::<1>(&conn)?, &record::<2>(&conn)?, 0.95);
    assert!(
        matches!(which, Better::First(sure) if sure > 0.99),
        "{which:?}"
    );
    Ok(())
}
