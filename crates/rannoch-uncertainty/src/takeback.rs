//! A unit of FR-RANNOCH-159: over 500 random histories on two machines, joined, every answer is
//! that of a store told only what still stands. It is inside the crate since a process has one
//! `Store`, and this needs three.

use std::collections::BTreeSet;
use std::time::Duration;

use rannoch_core::clock::{new_id, now};
use rannoch_core::forgr::empty_store;
use rusqlite::Connection;
use rusqlite::types::Value as Cell;
use serde_json::Value;
use uuid::Uuid;

use crate::guess::guess;
use crate::judged::{Claim, claims};
use crate::keep::{predict, unwitness, withdraw, witness};
use crate::kind::{Kind, Right, Worked};
use crate::overdue::{Overdue, overdue};
use crate::steps::{Open, Seen, Thought};

struct Door;

impl Kind for Door {
    const NAME: &'static str = "door";
    const DUE: Duration = Duration::ZERO;
    const SETTLES: &'static str = "whether it opened";
    const LOOKS: &'static str = "whoever stands there";
    type Case = String;
    type Says = bool;
    type Happened = Option<bool>;

    fn act(_: &String) -> String {
        "push".to_owned()
    }
    fn alike(door: &String) -> Vec<(&'static str, String)> {
        vec![("door", door.clone()), ("all", "all".to_owned())]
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
    fn known_bad() -> (String, bool, Option<bool>) {
        ("a wall".to_owned(), true, Some(false))
    }
}

const AGENT: &str = "the agent";
const DOORS: [&str; 2] = ["front", "back"];

/// Brings to `to` each row that `from` has and it has not, as an app that joins machines does.
fn bring(from: &Connection, to: &Connection) {
    for table in [
        "_uncertainty_predicted",
        "_uncertainty_seen",
        "_uncertainty_alike",
    ] {
        let mut select = from.prepare(&format!("SELECT * FROM {table}")).unwrap();
        let marks = vec!["?"; select.column_count()].join(", ");
        let add = format!("INSERT INTO {table} VALUES ({marks}) ON CONFLICT DO NOTHING");
        let columns = select.column_count();
        let rows = select.query_map([], |r| (0..columns).map(|n| r.get(n)).collect());
        for row in rows.unwrap() {
            let row: Vec<Cell> = row.unwrap();
            to.execute(&add, rusqlite::params_from_iter(row)).unwrap();
        }
    }
}

/// `value` with each of its lists in an order of its own.
fn sorted(value: Value) -> Value {
    match value {
        Value::Array(list) => {
            let mut list: Vec<Value> = list.into_iter().map(sorted).collect();
            list.sort_by_key(ToString::to_string);
            Value::Array(list)
        }
        Value::Object(fields) => fields.into_iter().map(|(k, v)| (k, sorted(v))).collect(),
        other => other,
    }
}

/// What guess says of each door.
fn told_of(conn: &Connection) -> Vec<Value> {
    let ask = |door: &&str| guess::<Door>(conn, &(*door).to_owned()).unwrap();
    let answers = DOORS.iter().map(ask);
    answers
        .map(|guess| sorted(serde_json::to_value(guess).unwrap()))
        .collect()
}

/// What there is to judge, and what is overdue.
fn judged(conn: &Connection) -> (Vec<Claim>, Option<Overdue>) {
    let mut late = overdue(conn, Some("door")).unwrap();
    (claims::<Door>(conn).unwrap().all, late.remove("door"))
}

struct Prediction {
    step: Uuid,
    thought: Thought<Door>,
    stands: bool,
}

struct Telling {
    step: Uuid,
    machine: usize,
    of: Option<usize>,
    seen: Seen<Door>,
    stands: bool,
}

/// What a history holds of what it is there to test.
#[derive(Debug, Default)]
struct Held {
    own_word_alone: usize,
    own_word_and_others: usize,
    several_others: usize,
}

/// One history of predictions, tellings, and both taken back; true when the machines agree with
/// each other and with a store told only what still stands.
#[allow(
    clippy::too_many_lines,
    reason = "one history, from its making to its judging"
)]
async fn one(roll: &mut impl FnMut(usize) -> usize, held: &mut Held) -> bool {
    let machines = [empty_store(), empty_store()];
    let at = now().as_millisecond();
    let mut predictions = Vec::new();
    for n in 0..4 {
        let step = new_id();
        let thought = Thought::<Door> {
            case: DOORS[n % 2].to_owned(),
            says: true,
            sure: Some([0.5, 0.6, 0.7, 0.8][n]),
            by: AGENT.to_owned(),
        };
        predict(&machines[0], step, &thought).unwrap();
        predictions.push(Prediction {
            step,
            thought,
            stands: true,
        });
    }
    bring(&machines[0], &machines[1]);

    let mut tellings: Vec<Telling> = Vec::new();
    for _ in 0..16 {
        match roll(10) {
            0 | 1 => {
                let n = roll(4);
                withdraw::<Door>(&machines[n % 2], predictions[n].step).unwrap();
                predictions[n].stands = false;
            }
            2 | 3 if !tellings.is_empty() => {
                let n = roll(tellings.len());
                let telling = &mut tellings[n];
                unwitness(&machines[telling.machine], telling.step, &telling.seen).unwrap();
                telling.stands = false;
            }
            4 if !tellings.is_empty() => {
                let n = roll(tellings.len());
                let telling = &mut tellings[n];
                witness(&machines[telling.machine], telling.step, &telling.seen).unwrap();
                telling.stands = true;
            }
            _ => {
                let n = roll(4);
                let of = (roll(5) > 0).then_some(n);
                let seen = Seen::<Door> {
                    case: DOORS[n % 2].to_owned(),
                    open: of.map(|n| Open(predictions[n].step)),
                    happened: [Some(true), Some(false), None][roll(3)],
                    source: ["the door", "the log", AGENT][roll(3)].to_owned(),
                    at: at + i64::try_from(roll(7)).unwrap() - 3,
                    sighting: None,
                };
                let (step, machine) = (new_id(), roll(2));
                witness(&machines[machine], step, &seen).unwrap();
                tellings.push(Telling {
                    step,
                    machine,
                    of,
                    seen,
                    stands: true,
                });
            }
        }
    }
    bring(&machines[1], &machines[0]);
    bring(&machines[0], &machines[1]);

    // `stood` is told only what still stands: a prediction that was taken back and that somebody
    // else saw is still told, without the predictor's own word. `never` is told of no prediction
    // that was taken back.
    let (stood, never) = (empty_store(), empty_store());
    for (n, prediction) in predictions.iter().enumerate() {
        let of_it = || tellings.iter().filter(|t| t.stands && t.of == Some(n));
        let others: BTreeSet<_> = of_it()
            .filter(|t| t.seen.source != AGENT)
            .map(|t| (&t.seen.source, t.seen.happened))
            .collect();
        let own = of_it().any(|t| t.seen.source == AGENT);
        if !prediction.stands {
            held.own_word_alone += usize::from(own && others.is_empty());
            held.own_word_and_others += usize::from(own && !others.is_empty());
            held.several_others += usize::from(others.len() > 1);
        }
        if prediction.stands || !others.is_empty() {
            predict(&stood, prediction.step, &prediction.thought).unwrap();
        }
        if prediction.stands {
            predict(&never, prediction.step, &prediction.thought).unwrap();
        }
        for telling in of_it() {
            if prediction.stands || telling.seen.source != AGENT {
                witness(&stood, telling.step, &telling.seen).unwrap();
            }
            if prediction.stands {
                witness(&never, telling.step, &telling.seen).unwrap();
            }
        }
    }
    for telling in tellings.iter().filter(|t| t.stands && t.of.is_none()) {
        witness(&stood, telling.step, &telling.seen).unwrap();
    }
    tokio::time::advance(Duration::from_millis(1)).await;

    let [first, second] = &machines;
    let agree = told_of(first) == told_of(second) && judged(first) == judged(second);
    agree && told_of(first) == told_of(&stood) && judged(first) == judged(&never)
}

#[tokio::test(start_paused = true)]
async fn as_if_only_what_stands_had_ever_been_told() {
    let mut seed = 11_u64;
    let mut roll = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        usize::try_from(seed >> 33).unwrap() % n
    };
    let (mut wrong, mut held) = (0, Held::default());
    for _ in 0..500 {
        wrong += usize::from(!one(&mut roll, &mut held).await);
    }
    // A random test finds only what its histories hold.
    println!("{held:?}");
    assert!(held.own_word_alone > 50 && held.own_word_and_others > 50 && held.several_others > 50);
    assert_eq!(wrong, 0, "of 500 histories");
}
