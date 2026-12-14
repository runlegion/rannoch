//! A down over weighted links. A link is the rows of `links` with one `from_id` and one `to_id`;
//! it ends when their weights sum to zero, and no row is ever erased or changed (the table's
//! triggers refuse both). The up is the same in both parts: it adds each link of its payload,
//! each row keyed by its step's id. Part 1's down only adds the weight that cancels the
//! payload's. Part 2's down, for each link of the payload, sums the rows keyed by its step, which
//! is what the step wrote and has not cancelled, and adds the one row, keyed by the step, that
//! cancels that sum, when it is not zero.
//!
//! The ontology is a table in a store of its own. Every sum and every walk is read by
//! rannoch-graph's own steps: `learned`, the sum of the weights of the rows between two nodes,
//! and `walk`, which follows a link while its weights do not sum to zero, as of `at` when given.
// The weights are whole numbers, so `learned`'s sums of them are exact.
#![allow(clippy::float_cmp)]

mod common;

use std::time::Duration;

use common::{Result, db, one_at_a_time};
use rannoch_core::clock::{new_id, now};
use rannoch_graph::Hoods;
use rannoch_store::Store;
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use uuid::Uuid;

/// The app's ontology: weighted links, every row kept and none changed.
const ONTOLOGY: &str = "
    CREATE TABLE links (id INTEGER PRIMARY KEY, from_id TEXT NOT NULL, to_id TEXT NOT NULL,
        weight INTEGER NOT NULL, step TEXT, valid INTEGER NOT NULL);
    CREATE TRIGGER links_kept BEFORE DELETE ON links BEGIN SELECT RAISE(ABORT, 'erased'); END;
    CREATE TRIGGER links_unchanged BEFORE UPDATE ON links
        BEGIN SELECT RAISE(ABORT, 'changed'); END;";

/// `links` as rannoch-graph's steps are told to read it.
fn via() -> Value {
    json!({ "links": { "from": "from_id", "to": "to_id", "weight": "weight", "time": "valid" } })
}

/// One link of a payload, and the weight the up gives it.
#[derive(Debug, Clone, Copy)]
struct Link {
    from: &'static str,
    to: &'static str,
    weight: i64,
}

const AB: Link = Link {
    from: "a",
    to: "b",
    weight: 1,
};
const AC: Link = Link {
    from: "a",
    to: "c",
    weight: 1,
};
const CD: Link = Link {
    from: "c",
    to: "d",
    weight: 1,
};

/// A row of `links`, as stored.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    id: i64,
    from: String,
    to: String,
    weight: i64,
    step: Option<String>,
    valid: i64,
}

/// The ontology: its own store, which rannoch-graph's steps read as the process's one.
struct Ontology {
    conn: Connection,
    _store: Store,
}

impl Ontology {
    fn new(name: &str) -> Result<Self> {
        let store = Store::new(db(name)?, rannoch_core::migrator());
        let conn = Store::connection()?;
        conn.execute_batch(ONTOLOGY)?;
        Ok(Self {
            conn,
            _store: store,
        })
    }

    /// Adds one row for `link`, of `weight`, keyed by `step`, valid now.
    fn add(&self, link: Link, weight: i64, step: Option<Uuid>) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO links (from_id, to_id, weight, step, valid) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                link.from,
                link.to,
                weight,
                step.map(|s| s.to_string()),
                now().timestamp_millis()
            ],
        )?;
        Ok(())
    }

    /// Every row, in the order written.
    fn rows(&self) -> Result<Vec<Row>> {
        let sql = "SELECT id, from_id, to_id, weight, step, valid FROM links ORDER BY id";
        let mut select = self.conn.prepare(sql)?;
        let rows = select.query_map([], |r| {
            Ok(Row {
                id: r.get(0)?,
                from: r.get(1)?,
                to: r.get(2)?,
                weight: r.get(3)?,
                step: r.get(4)?,
                valid: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn show(&self) -> Result<()> {
        for r in self.rows()? {
            let step = r.step.map(|s| s[24..].to_owned());
            println!(
                "  {} {}->{} w={} step={step:?} valid={}",
                r.id, r.from, r.to, r.weight, r.valid
            );
        }
        Ok(())
    }
}

/// The sum of `link`'s weights, as `learned` scores its `to` from its `from`; 0 when the link
/// has no rows. (`learned` reads both ways; no test here writes a link backwards.)
fn sum(link: Link) -> Result<f64> {
    let options = json!({ "via": via(), "cap": 100 });
    let scores = graph("learned", &options, link.from, None)?;
    let nodes = scores["scores"]["nodes"].as_array().ok_or("no scores")?;
    Ok(nodes
        .iter()
        .find(|n| n["id"] == link.to)
        .and_then(|n| n["score"].as_f64())
        .unwrap_or(0.0))
}

/// Whether a walk of one hop from `link`'s `from`, now or as of `at`, follows it.
fn walked(link: Link, at: Option<i64>) -> Result<bool> {
    let options = json!({ "via": via(), "hops": 1, "cap": 100 });
    let walk = graph("walk", &options, link.from, at)?;
    let nodes = walk["walk"]["nodes"].as_array().ok_or("no walk")?;
    Ok(nodes.iter().any(|n| n["id"] == link.to))
}

/// Runs rannoch-graph's step `name` from `node`, as of `at` when given. Its hoods are new each
/// time, so a walk reads the store: rows the ontology writes with its own SQL reach no hood.
/// It reads the process's one store, the last `Ontology::new`'s.
fn graph(name: &str, options: &Value, node: &str, at: Option<i64>) -> Result<Value> {
    let hoods = Hoods::default();
    let step = rannoch_graph::actions(&hoods)
        .into_iter()
        .find(|a| a.sig().action == name)
        .ok_or("no such step")?;
    let mut input = Map::new();
    input.insert("node".to_owned(), json!(node));
    if let Some(at) = at {
        input.insert("at".to_owned(), json!(at));
    }
    Ok(Value::Object(step.run(options, &input)?))
}

/// The up both parts share: adds each link of `payload` at its weight, keyed by `step`; with
/// `fails_after`, fails once it has written that many.
fn up(
    o: &Ontology,
    step: Uuid,
    payload: &[Link],
    fails_after: Option<usize>,
) -> std::result::Result<(), String> {
    for (i, link) in payload.iter().enumerate() {
        o.add(*link, link.weight, Some(step))
            .map_err(|e| e.to_string())?;
        if fails_after == Some(i + 1) {
            return Err(format!(
                "the up failed after {} of {}",
                i + 1,
                payload.len()
            ));
        }
    }
    Ok(())
}

/// Part 1's down: adds, for each link of `payload`, the weight that cancels the up's.
fn naive_down(o: &Ontology, payload: &[Link]) -> rusqlite::Result<()> {
    for link in payload {
        o.add(*link, -link.weight, None)?;
    }
    Ok(())
}

/// Part 2's down: for each link of `payload`, what the rows keyed by `step` still sum to, which
/// is what the step wrote and has not cancelled; when it is not zero, one row keyed by `step`
/// that cancels it.
fn down(o: &Ontology, step: Uuid, payload: &[Link]) -> rusqlite::Result<()> {
    let sql = "SELECT coalesce(sum(weight), 0) FROM links
        WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
    for link in payload {
        let left: i64 =
            o.conn
                .query_row(sql, params![step.to_string(), link.from, link.to], |r| {
                    r.get(0)
                })?;
        if left != 0 {
            o.add(*link, -left, Some(step))?;
        }
    }
    Ok(())
}

// ---- Part 1: the down that only adds the weight that cancels the up's ----

// a. Up, then the naive down once.
// Predicted: a->b sums to 0, and a walk from a does not follow it.
#[tokio::test(start_paused = true)]
async fn a_naive_up_then_down_once_sums_to_zero() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("a")?;
    up(&o, new_id(), &[AB], None)?;
    naive_down(&o, &[AB])?;
    o.show()?;

    assert_eq!(sum(AB)?, 0.0);
    assert!(!walked(AB, None)?);
    Ok(())
}

// b. Up, then the naive down twice.
// Predicted: a->b sums to -1, below zero. Since a walk follows a link whose weights do not sum
// to zero, a walk from a follows it again: the second down brings the link back.
#[tokio::test(start_paused = true)]
async fn b_naive_up_then_down_twice_leaves_the_link_below_zero_and_walked() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("b")?;
    up(&o, new_id(), &[AB], None)?;
    naive_down(&o, &[AB])?;
    let after_one = (sum(AB)?, walked(AB, None)?);
    naive_down(&o, &[AB])?;
    o.show()?;
    println!("after one down {after_one:?}; after two {:?}", sum(AB)?);

    assert_eq!(after_one, (0.0, false));
    assert_eq!(sum(AB)?, -1.0);
    assert!(walked(AB, None)?);
    Ok(())
}

// b2. Not asked for: the naive down twice, where another step's weight is on the same link.
// Predicted: a->b sums to 1 after both ups and 0 after both downs, so nothing is below zero;
// the second down has cancelled the other step's weight, and a walk no longer follows a link
// that step still holds.
#[tokio::test(start_paused = true)]
async fn b2_naive_down_twice_beside_another_steps_weight_ends_its_link_at_zero() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("b2")?;
    up(&o, new_id(), &[AB], None)?;
    up(&o, new_id(), &[AB], None)?;
    naive_down(&o, &[AB])?;
    let after_one = (sum(AB)?, walked(AB, None)?);
    naive_down(&o, &[AB])?;
    o.show()?;

    assert_eq!(after_one, (1.0, true));
    assert_eq!(sum(AB)?, 0.0);
    assert!(!walked(AB, None)?);
    Ok(())
}

// c. The naive down with no up before it.
// Predicted: a->b sums to -1, below zero, and a walk from a follows a link nothing wrote.
#[tokio::test(start_paused = true)]
async fn c_naive_down_with_no_up_leaves_the_link_below_zero_and_walked() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("c")?;
    naive_down(&o, &[AB])?;
    o.show()?;

    assert_eq!(sum(AB)?, -1.0);
    assert!(walked(AB, None)?);
    Ok(())
}

// ---- Part 2: the down that cancels only what its step wrote ----

// d. Up, then the down once.
// Predicted: a->b sums to 0 and is not walked; the down added one row, of -1, keyed by the
// step, and every row before it is still there, unchanged.
#[tokio::test(start_paused = true)]
async fn d_up_then_down_once_sums_to_zero_and_nothing_is_deleted_or_updated() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("d")?;
    let step = new_id();
    up(&o, step, &[AB], None)?;
    let before = o.rows()?;
    down(&o, step, &[AB])?;
    let after = o.rows()?;
    o.show()?;

    assert_eq!(sum(AB)?, 0.0);
    assert!(!walked(AB, None)?);
    assert_eq!(after[..before.len()], before[..]);
    assert_eq!(after.len(), before.len() + 1);
    let added = &after[before.len()];
    assert_eq!(
        (added.weight, added.step.clone()),
        (-1, Some(step.to_string()))
    );
    Ok(())
}

// e. Up, then the down twice.
// Predicted: a->b sums to 0; the second down finds the step's rows summing to 0 and adds nothing.
#[tokio::test(start_paused = true)]
async fn e_up_then_down_twice_sums_to_zero_and_the_second_down_adds_nothing() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("e")?;
    let step = new_id();
    up(&o, step, &[AB], None)?;
    down(&o, step, &[AB])?;
    let after_one = o.rows()?;
    down(&o, step, &[AB])?;
    o.show()?;

    assert_eq!(sum(AB)?, 0.0);
    assert_eq!(o.rows()?, after_one);
    Ok(())
}

// e2. Not asked for: b2's case with this down. Predicted: a->b sums to 1 after both downs, the
// other step's weight, and a walk still follows it.
#[tokio::test(start_paused = true)]
async fn e2_down_twice_beside_another_steps_weight_leaves_that_weight() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("e2")?;
    let step = new_id();
    up(&o, new_id(), &[AB], None)?;
    up(&o, step, &[AB], None)?;
    down(&o, step, &[AB])?;
    down(&o, step, &[AB])?;
    o.show()?;

    assert_eq!(sum(AB)?, 1.0);
    assert!(walked(AB, None)?);
    Ok(())
}

// f. The down with no up before it.
// Predicted: a->b sums to 0, and the table holds no row: the down added nothing.
#[tokio::test(start_paused = true)]
async fn f_down_with_no_up_sums_to_zero_and_adds_nothing() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("f")?;
    down(&o, new_id(), &[AB])?;
    o.show()?;

    assert_eq!(sum(AB)?, 0.0);
    assert_eq!(o.rows()?, []);
    Ok(())
}

// g. An up that wrote half: its payload holds a->b and a->c, and it fails after writing a->b.
// Predicted: the down adds one row, -1 on a->b, and none for a->c; both sum to 0. (The naive
// down here would leave a->c at -1, as in c.)
#[tokio::test(start_paused = true)]
async fn g_after_an_up_that_wrote_half_the_down_cancels_only_the_half_written() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("g")?;
    let step = new_id();
    let failed = up(&o, step, &[AB, AC], Some(1));
    let written = o.rows()?;
    down(&o, step, &[AB, AC])?;
    o.show()?;
    let links: Vec<(String, String, i64)> = o
        .rows()?
        .into_iter()
        .map(|r| (r.from, r.to, r.weight))
        .collect();

    assert_eq!(failed, Err("the up failed after 1 of 2".to_owned()));
    assert_eq!(written.len(), 1);
    assert_eq!(
        links,
        [
            ("a".to_owned(), "b".to_owned(), 1),
            ("a".to_owned(), "b".to_owned(), -1)
        ]
    );
    assert_eq!((sum(AB)?, sum(AC)?), (0.0, 0.0));
    Ok(())
}

// h. A retry's clean second run: the up writes a->b at weight 2 and fails, the down runs, and
// the up runs again and succeeds.
// Predicted: a->b sums to 2, the up's weight once, and is walked. And should that run fail
// too, a down after it takes the link to 0: the second up's row is the step's as well.
#[tokio::test(start_paused = true)]
async fn h_down_then_up_again_sums_to_the_ups_weight_once() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("h")?;
    let step = new_id();
    let ab2 = Link { weight: 2, ..AB };
    let failed = up(&o, step, &[ab2], Some(1));
    down(&o, step, &[ab2])?;
    up(&o, step, &[ab2], None)?;
    let after_retry = (sum(ab2)?, walked(ab2, None)?);
    down(&o, step, &[ab2])?;
    o.show()?;

    assert!(failed.is_err());
    assert_eq!(after_retry, (2.0, true));
    assert_eq!(sum(ab2)?, 0.0);
    Ok(())
}

// i. A walk as of a time before the down. The up writes at t0; the clock moves 1 s; the down
// writes at t1.
// Predicted: a walk as of t0 follows a->b; a walk now, and one as of t1, do not.
#[tokio::test(start_paused = true)]
async fn i_a_walk_as_of_before_the_down_still_follows_the_link() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("i")?;
    let step = new_id();
    let t0 = now().timestamp_millis();
    up(&o, step, &[AB], None)?;
    tokio::time::advance(Duration::from_secs(1)).await;
    let t1 = now().timestamp_millis();
    down(&o, step, &[AB])?;
    o.show()?;
    println!("t0 {t0}, t1 {t1}");

    assert!(t1 > t0);
    assert!(walked(AB, Some(t0))?);
    assert!(!walked(AB, None)?);
    assert!(!walked(AB, Some(t1))?);
    Ok(())
}

// j. Which id the rows are keyed by. A step's first attempt, event A, writes its link and
// fails; its retry, event R, runs the down, then the up, which writes and fails too; the chain
// is spent, and the walk back runs the step's down as event D. Each event has its own id.
// a->b is keyed by the id of the event each up and down runs under; c->d by A's, the first
// attempt's, which the retry finds as its chain's root and the walk back as its first attempt.
// Predicted: keyed by each event's own id, R's down and D's down find no row keyed by theirs,
// and a->b ends at 2, held twice with nothing left to take it back. Keyed by A's, c->d ends at 0.
#[tokio::test(start_paused = true)]
async fn j_the_rows_must_be_keyed_by_the_first_attempts_id() -> Result<()> {
    let _one = one_at_a_time().await;
    let o = Ontology::new("j")?;
    let (first, retry, walk_back) = (new_id(), new_id(), new_id());

    // Keyed by the event each runs under.
    assert!(up(&o, first, &[AB], Some(1)).is_err());
    down(&o, retry, &[AB])?;
    assert!(up(&o, retry, &[AB], Some(1)).is_err());
    down(&o, walk_back, &[AB])?;

    // Keyed by the first attempt's id.
    assert!(up(&o, first, &[CD], Some(1)).is_err());
    down(&o, first, &[CD])?;
    assert!(up(&o, first, &[CD], Some(1)).is_err());
    down(&o, first, &[CD])?;
    o.show()?;

    assert_eq!(sum(AB)?, 2.0);
    assert!(walked(AB, None)?);
    assert_eq!(sum(CD)?, 0.0);
    assert!(!walked(CD, None)?);
    Ok(())
}
