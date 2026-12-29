//! A unit of FR-RANNOCH-158: which state a way has when two fit, and whose sight can make it
//! unreadable. The rows are those an older app kept, some in a shape the kind no longer reads.

mod common;

use std::time::Duration;

use common::kept::Alike;
use common::{Result, World, one_at_a_time};
use rannoch_core::clock::{new_id, now};
use rannoch_processor::Registry;
use rannoch_uncertainty::{Kind, Right, Worked, register};
use rusqlite::Connection;
use serde_json::{Value, json};

struct Door;

impl Kind for Door {
    const NAME: &'static str = "door";
    const DUE: Duration = Duration::ZERO;
    const SETTLES: &'static str = "whether it opened";
    const LOOKS: &'static str = "the door";
    type Case = String;
    type Says = bool;
    type Happened = Option<bool>;

    fn act(_: &String) -> String {
        "push".to_owned()
    }
    fn alike(door: &String) -> Vec<(&'static str, String)> {
        vec![("door", door.trim_end_matches('!').to_owned())]
    }
    fn worked(_: &String, opened: &Option<bool>) -> Worked {
        match opened {
            Some(true) => Worked::Yes,
            Some(false) => Worked::No,
            None => Worked::CouldNotTell,
        }
    }
    fn right(says: &bool, opened: &Option<bool>) -> Right {
        match opened {
            Some(opened) if opened == says => Right::Yes,
            Some(_) => Right::No,
            None => Right::CouldNotTell,
        }
    }
    /// `front!` is the front door, asked of in a way that nothing could ever show.
    fn can_be_seen(door: &String) -> bool {
        !door.ends_with('!')
    }
    fn known_bad() -> (String, bool, Option<bool>) {
        ("a wall".to_owned(), true, Some(false))
    }
}

const FRONT: Alike<'_> = Alike {
    kind: "door",
    way: "door",
    by: "front",
};
const AGENT: &str = "the agent";
const DOOR: &str = "the door";

/// One prediction by the agent, and what each of `saw` told of it. `old` when its case is in a
/// shape the kind no longer reads.
fn done(conn: &Connection, old: bool, saw: &[(&str, Value)]) -> Result<()> {
    let case = if old {
        json!({ "door": 1 })
    } else {
        json!("front")
    };
    let id = FRONT.predicted(conn, &case, AGENT)?;
    for (source, happened) in saw {
        let at = now().as_millisecond();
        FRONT.seen(conn, (&case, Some(&id)), happened, (source, at))?;
    }
    Ok(())
}

fn old_case(conn: &Connection) -> Result<()> {
    done(conn, true, &[(DOOR, json!(true))])
}
fn old_ending(conn: &Connection) -> Result<()> {
    done(conn, false, &[(DOOR, json!("it opened"))])
}
fn could_not_tell(conn: &Connection) -> Result<()> {
    done(conn, false, &[(DOOR, json!(null))])
}
fn worked(conn: &Connection) -> Result<()> {
    done(conn, false, &[(DOOR, json!(true))])
}
fn not_seen(conn: &Connection) -> Result<()> {
    done(conn, false, &[])
}

type Keep = fn(&Connection) -> Result<()>;

/// The state asked of `door` after each of `kept`, how many cases no longer read, and how many
/// things that happened.
fn stands(door: &str, kept: &[Keep]) -> Result<(String, u64, u64)> {
    let world = World::new("order", &[])?;
    let mut registry = Registry::<u16>::default();
    register::<Door, _>(&mut registry, [1, 2, 3, 4])?;
    let conn = world.connection()?;
    for keep in kept {
        keep(&conn)?;
    }
    let answer = registry.up(4, &json!({ "case": door }).to_string(), new_id())?;
    let way = &answer["ways"][0];
    let state = way["state"].as_str().ok_or("no state")?.to_owned();
    let cases = way["unreadable"].as_u64().ok_or("no count")?;
    let acts = way["acts"].as_array().ok_or("no acts")?;
    let endings = acts.iter().filter_map(|a| a["unreadable"].as_u64()).sum();
    Ok((state, cases, endings))
}

#[tokio::test(start_paused = true)]
async fn the_first_state_that_fits_wins() -> Result<()> {
    let _one = one_at_a_time().await;
    let cases: [(&str, &[Keep], &str, u64, u64); 10] = [
        (
            "front!",
            &[worked, old_case, old_ending, could_not_tell],
            "witnessed",
            1,
            1,
        ),
        (
            "front!",
            &[old_case, old_ending, could_not_tell],
            "can_never_be_seen",
            1,
            1,
        ),
        ("front!", &[old_case, old_case], "can_never_be_seen", 2, 0),
        ("front!", &[], "can_never_be_seen", 0, 0),
        (
            "front",
            &[old_case, old_ending, could_not_tell, not_seen],
            "could_not_tell",
            1,
            1,
        ),
        ("front", &[], "never_here", 0, 0),
        ("front", &[old_case, not_seen], "unreadable", 1, 0),
        ("front", &[old_ending, not_seen], "unreadable", 0, 1),
        ("front", &[old_case], "unreadable", 1, 0),
        ("front", &[not_seen], "not_seen_yet", 0, 0),
    ];
    for (n, (door, kept, state, old, endings)) in cases.into_iter().enumerate() {
        assert_eq!(
            stands(door, kept)?,
            (state.to_owned(), old, endings),
            "case {n}"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn only_what_somebody_else_saw_makes_it_unreadable() -> Result<()> {
    let _one = one_at_a_time().await;
    let own_and_old: Keep = |c| {
        done(
            c,
            false,
            &[(AGENT, json!(true)), (DOOR, json!("it opened"))],
        )
    };
    let own: Keep = |c| done(c, false, &[(AGENT, json!(true))]);
    let own_old: Keep = |c| done(c, false, &[(AGENT, json!("it opened"))]);
    let old_and_own: Keep = |c| done(c, true, &[(AGENT, json!(true))]);
    let unreadable = "unreadable".to_owned();
    let not_seen_yet = "not_seen_yet".to_owned();
    assert_eq!(stands("front", &[own_and_old])?, (unreadable, 0, 1));
    assert_eq!(stands("front", &[own])?, (not_seen_yet.clone(), 0, 0));
    assert_eq!(stands("front", &[own_old])?, (not_seen_yet.clone(), 0, 0));
    assert_eq!(
        stands("front", &[old_and_own, not_seen])?,
        (not_seen_yet, 1, 0)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_telling_that_reads_wins_over_an_older_one_that_does_not() -> Result<()> {
    let _one = one_at_a_time().await;
    // Told in an old shape, and again since: the old one alone could not be read.
    let told_again: Keep = |c| {
        for (case, opened) in [(json!({ "door": 1 }), true), (json!("front"), true)] {
            let of = (&case, None, Some("line 7"));
            FRONT.told(c, of, &json!(opened), (DOOR, now().as_millisecond()))?;
        }
        Ok(())
    };
    assert_eq!(
        stands("front", &[told_again])?,
        ("witnessed".to_owned(), 0, 0)
    );
    // One of two who saw it told it in a shape that no longer reads, and that is not hidden.
    let one_of_two: Keep = |c| {
        done(
            c,
            false,
            &[("a log", json!("it opened")), (DOOR, json!(true))],
        )
    };
    assert_eq!(
        stands("front", &[one_of_two])?,
        ("witnessed".to_owned(), 0, 1)
    );
    Ok(())
}
