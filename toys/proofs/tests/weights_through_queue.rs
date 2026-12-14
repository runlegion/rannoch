//! The weighted links of weights.rs, run through the real queue. A processor's up adds each link
//! the payload gives its step, each row keyed by the id the base hands it beside the payload: the
//! id of its step's first attempt. Its down, for each of those links, sums the rows keyed by that
//! id and, when the sum is not zero, adds the one row, keyed by it, that cancels it. The control
//! keys every up and every down by a fresh id instead; the base hands the same ids either way.
//!
//! The payload is bare data: the links each step writes, by the step's name. `links` is a table
//! in the app's own store, beside `_events`, made once the app has started. rannoch-graph's steps
//! read the process's one store, which each app's start makes its own, so the tests take turns.
// The weights are whole numbers, so `learned`'s sums of them are exact.
#![allow(clippy::float_cmp)]

mod common;

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::{
    ACCEPT, CHECK, ONE, PIPE, READ, Result, World, events, has, is_down, one_at_a_time, queue,
    rows, send, settle, show, statuses,
};
use rannoch_core::clock::{new_id, now};
use rannoch_graph::Hoods;
use rannoch_store::Opened;
use rannoch_toy_proofs::{App, Options, Processor, Record, Registry};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

const KEEP: u16 = 14;

/// `keep`, alone.
const KEEP_ALONE: &str = r#"{ "name": "keep", "steps": [ { "do": "keep" } ] }"#;

/// The app's ontology, as in weights.rs: weighted links, every row kept and none changed.
const ONTOLOGY: &str = "
    CREATE TABLE links (id INTEGER PRIMARY KEY, from_id TEXT NOT NULL, to_id TEXT NOT NULL,
        weight INTEGER NOT NULL, step TEXT, valid INTEGER NOT NULL);
    CREATE TRIGGER links_kept BEFORE DELETE ON links BEGIN SELECT RAISE(ABORT, 'erased'); END;
    CREATE TRIGGER links_unchanged BEFORE UPDATE ON links
        BEGIN SELECT RAISE(ABORT, 'changed'); END;";

const AB: (&str, &str) = ("a", "b");
const BC: (&str, &str) = ("b", "c");
const CD: (&str, &str) = ("c", "d");

/// One link a step writes: from, to and the weight its up gives it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Link(String, String, i64);

/// A run's payload: the links each step writes, by the step's name.
type Payload = BTreeMap<String, Vec<Link>>;

/// A row of `links`: from, to, weight and the id it is keyed by.
type Written = (String, String, i64, Uuid);

fn w(link: (&str, &str), weight: i64, step: Uuid) -> Written {
    (link.0.to_owned(), link.1.to_owned(), weight, step)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The ontology: `links` in the app's store, and each id the base handed an up or a down.
struct Ontology {
    db: PathBuf,
    conn: Mutex<Option<Connection>>,
    handed: Mutex<Vec<(&'static str, &'static str, Uuid)>>,
}

impl Ontology {
    fn new(db: PathBuf) -> Self {
        Self {
            db,
            conn: Mutex::new(None),
            handed: Mutex::new(Vec::new()),
        }
    }

    /// Makes `links` in the app's store, which the app's start has migrated.
    fn open(&self) -> Result<()> {
        let Opened::Ready(conn) = rannoch_store::open(&self.db, &rannoch_core::migrator())? else {
            return Err("the store has pending migrations".into());
        };
        conn.execute_batch(ONTOLOGY)?;
        *lock(&self.conn) = Some(conn);
        Ok(())
    }

    fn with<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> std::result::Result<T, String> {
        let held = lock(&self.conn);
        let conn = held.as_ref().ok_or("the ontology is not open")?;
        f(conn).map_err(|e| e.to_string())
    }

    /// Adds one row for `link`, of `weight`, keyed by `step`, valid now.
    fn add(&self, link: &Link, weight: i64, step: Uuid) -> std::result::Result<(), String> {
        let sql =
            "INSERT INTO links (from_id, to_id, weight, step, valid) VALUES (?1, ?2, ?3, ?4, ?5)";
        let row = params![
            link.0,
            link.1,
            weight,
            step.to_string(),
            now().timestamp_millis()
        ];
        self.with(|c| c.execute(sql, row).map(|_| ()))
    }

    /// What the rows of `link` keyed by `step` sum to.
    fn left(&self, link: &Link, step: Uuid) -> std::result::Result<i64, String> {
        let sql = "SELECT coalesce(sum(weight), 0) FROM links
            WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
        self.with(|c| c.query_row(sql, params![step.to_string(), link.0, link.1], |r| r.get(0)))
    }

    /// Every row, in the order written, with the time it is valid from.
    fn rows(&self) -> Result<Vec<(Written, i64)>> {
        let sql = "SELECT from_id, to_id, weight, step, valid FROM links ORDER BY id";
        let raw = self.with(|c| {
            let mut select = c.prepare(sql)?;
            let rows = select.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut out = Vec::new();
        for (from, to, weight, step, valid) in raw {
            out.push(((from, to, weight, step.parse()?), valid));
        }
        Ok(out)
    }

    /// Every row, in the order written.
    fn written(&self) -> Result<Vec<Written>> {
        Ok(self.rows()?.into_iter().map(|(row, _)| row).collect())
    }

    fn handed(&self) -> Vec<(&'static str, &'static str, Uuid)> {
        lock(&self.handed).clone()
    }

    fn show(&self) -> Result<()> {
        for ((from, to, weight, step), valid) in self.rows()? {
            let step = &step.to_string()[24..];
            println!("  {from}->{to} w={weight} step={step} valid={valid}");
        }
        for (name, what, id) in self.handed() {
            println!("  handed {name} {what} {}", &id.to_string()[24..]);
        }
        Ok(())
    }
}

/// How many of each processor's next ups fail, after writing.
#[derive(Default)]
struct Fails(Mutex<HashMap<&'static str, u32>>);

impl Fails {
    fn fail(&self, name: &'static str) -> std::result::Result<(), String> {
        let mut fails = lock(&self.0);
        match fails.get_mut(name) {
            Some(times) if *times > 0 => {
                *times -= 1;
                Err(format!("{name} failed"))
            }
            _ => Ok(()),
        }
    }
}

/// What the rows are keyed by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    /// The id the base hands: the step's first attempt's.
    Handed,
    /// The control: a fresh id for each up and each down.
    Fresh,
}

/// A processor over the weighted links: its up adds the links of its step, then fails when told
/// to; its down cancels what the rows keyed by its id still sum to.
struct Weigh {
    name: &'static str,
    key: Key,
    ontology: Arc<Ontology>,
    fails: Arc<Fails>,
}

impl Weigh {
    /// Notes the id handed, and gives the one the rows are keyed by.
    fn step(&self, what: &'static str, first: Uuid) -> Uuid {
        lock(&self.ontology.handed).push((self.name, what, first));
        match self.key {
            Key::Handed => first,
            Key::Fresh => new_id(),
        }
    }
}

impl Processor for Weigh {
    type Input = Payload;
    type Output = Payload;

    fn up(&self, input: Payload, first: Uuid) -> std::result::Result<Payload, String> {
        let step = self.step("up", first);
        for link in input.get(self.name).into_iter().flatten() {
            self.ontology.add(link, link.2, step)?;
        }
        self.fails.fail(self.name)?;
        Ok(input)
    }

    fn down(&self, input: Payload, first: Uuid) -> std::result::Result<(), String> {
        let step = self.step("down", first);
        for link in input.get(self.name).into_iter().flatten() {
            let left = self.ontology.left(link, step)?;
            if left != 0 {
                self.ontology.add(link, -left, step)?;
            }
        }
        Ok(())
    }
}

/// A test's app over its store, `links` made in it.
struct Run {
    world: World,
    ontology: Arc<Ontology>,
    app: App,
}

/// Puts `flows` in the flows folder, registers read, check, accept and keep, keying by `key`,
/// with `fails`, starts the app on a new store, and makes `links` in it.
fn start(
    name: &str,
    flows: &[(&str, &str)],
    key: Key,
    fails: &[(&'static str, u32)],
) -> Result<Run> {
    let world = World::new(name, flows)?;
    let ontology = Arc::new(Ontology::new(world.db.clone()));
    let failing = Arc::new(Fails::default());
    lock(&failing.0).extend(fails.iter().copied());
    let mut registry = Registry::default();
    for (name, ty) in [
        ("read", READ),
        ("check", CHECK),
        ("accept", ACCEPT),
        ("keep", KEEP),
    ] {
        let weigh = Weigh {
            name,
            key,
            ontology: Arc::clone(&ontology),
            fails: Arc::clone(&failing),
        };
        registry
            .register(name, ty, weigh)
            .map_err(|e| format!("{e:?}"))?;
    }
    let app =
        App::start(&world.db, registry, Options::new(queue())).map_err(|e| format!("{e:?}"))?;
    ontology.open()?;
    Ok(Run {
        world,
        ontology,
        app,
    })
}

/// The ids of the up events of `ty`, not its down events, in id order: its first attempt, then
/// each retry.
fn ups(rows: &[Record], ty: u16) -> Vec<Uuid> {
    events(rows)
        .into_iter()
        .filter(|e| e.ty == ty && !is_down(e))
        .map(|e| e.id)
        .collect()
}

/// Settled once read's down event has a status, the walk back at its end, and 5 s more of the
/// frozen clock, so any retry would be in the rows.
async fn walked_back(db: &std::path::Path) -> Result<()> {
    settle(db, |rows| {
        rows.iter()
            .any(|r| is_down(r) && r.ty == READ && !statuses(rows, r.id).is_empty())
    })
    .await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    Ok(())
}

/// c's run: read -> check -> accept, read writing a->b, check b->c and accept c->d, each at 1;
/// check's first up fails, accept's every up. The rows of `_events`, and the ontology.
async fn dead_at_accept(name: &str, key: Key) -> Result<(Vec<Record>, Arc<Ontology>)> {
    let fails = [("check", 1), ("accept", u32::MAX)];
    let Run {
        world,
        ontology,
        app,
    } = start(name, &[("pipe.json", PIPE)], key, &fails)?;
    let payload = json!({
        "read": [["a", "b", 1]],
        "check": [["b", "c", 1]],
        "accept": [["c", "d", 1]],
    });
    send(&app, READ, payload)?;
    walked_back(&world.db).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;
    Ok((rows, ontology))
}

// ---- rannoch-graph's reads, as in weights.rs ----

/// `links` as rannoch-graph's steps are told to read it.
fn via() -> Value {
    json!({ "links": { "from": "from_id", "to": "to_id", "weight": "weight", "time": "valid" } })
}

/// The sum of `link`'s weights, as `learned` scores its `to` from its `from`; 0 when it has none.
fn sum(link: (&str, &str)) -> Result<f64> {
    let options = json!({ "via": via(), "cap": 100 });
    let scores = graph("learned", &options, link.0, None)?;
    let nodes = scores["scores"]["nodes"].as_array().ok_or("no scores")?;
    Ok(nodes
        .iter()
        .find(|n| n["id"] == link.1)
        .and_then(|n| n["score"].as_f64())
        .unwrap_or(0.0))
}

/// Whether a walk of one hop from `link`'s `from`, now or as of `at`, follows it.
fn walked(link: (&str, &str), at: Option<i64>) -> Result<bool> {
    let options = json!({ "via": via(), "hops": 1, "cap": 100 });
    let walk = graph("walk", &options, link.0, at)?;
    let nodes = walk["walk"]["nodes"].as_array().ok_or("no walk")?;
    Ok(nodes.iter().any(|n| n["id"] == link.1))
}

/// Runs rannoch-graph's step `name` from `node`, as of `at` when given, on new hoods, over the
/// process's one store: the last app's.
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

// a. A step that works first time: `read` alone, writing a->b at 1.
// Predicted: the base hands read's up the id of read's one event, its own first attempt; a->b
// holds one row, +1, keyed by that id; it sums to 1 and is walked.
#[tokio::test(start_paused = true)]
async fn a_a_step_that_works_first_time_keys_its_row_by_its_own_events_id() -> Result<()> {
    let _one = one_at_a_time().await;
    let Run {
        world,
        ontology,
        app,
    } = start("a", &[("one.json", ONE)], Key::Handed, &[])?;
    send(&app, READ, json!({ "read": [["a", "b", 1]] }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;

    let reads = ups(&rows, READ);
    assert_eq!(reads.len(), 1);
    let own = reads[0];
    assert_eq!(ontology.handed(), [("read", "up", own)]);
    assert_eq!(ontology.written()?, [w(AB, 1, own)]);
    assert_eq!(sum(AB)?, 1.0);
    assert!(walked(AB, None)?);
    Ok(())
}

// b. `read` alone, writing a->b at 1: its first attempt writes, then fails; its retry works.
// Predicted: the base hands the first attempt's up, the retry's down and the retry's up one id,
// the first attempt's; the retry's down finds the first attempt's +1 by it and adds -1, and its
// up adds +1 again. a->b holds +1, -1, +1, every row keyed by the first attempt's id; it sums
// to 1, the weight once, and is walked.
#[tokio::test(start_paused = true)]
async fn b_a_retry_takes_back_what_its_first_attempt_wrote_and_the_link_holds_it_once() -> Result<()>
{
    let _one = one_at_a_time().await;
    let Run {
        world,
        ontology,
        app,
    } = start("b", &[("one.json", ONE)], Key::Handed, &[("read", 1)])?;
    send(&app, READ, json!({ "read": [["a", "b", 1]] }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;

    let reads = ups(&rows, READ);
    assert_eq!(reads.len(), 2);
    let first = reads[0];
    assert_eq!(
        ontology.handed(),
        [
            ("read", "up", first),
            ("read", "down", first),
            ("read", "up", first)
        ]
    );
    assert_eq!(
        ontology.written()?,
        [w(AB, 1, first), w(AB, -1, first), w(AB, 1, first)]
    );
    assert_eq!(sum(AB)?, 1.0);
    assert!(walked(AB, None)?);
    Ok(())
}

// c. read -> check -> accept; read writes a->b, check b->c, accept c->d, each at 1. check's first
// attempt fails and its retry works; accept fails all three attempts, and the walk back runs
// accept's down, check's, then read's, each an event of its own.
// Predicted: every id handed is the first attempt's of the step: R1 for read, C1 for check, A1
// for accept, before each retry and on the walk back too, where check's down event names C2,
// the retry that worked, as its source and is still handed C1. Each walk-back down finds its
// step's rows by that id and cancels what they sum to. a->b holds +1 -1; b->c +1 -1 +1 -1; c->d
// +1 -1 +1 -1 +1 -1, every row keyed by its step's first attempt. All three sum to 0 and none is
// walked. Every row was added: the triggers refuse an update or a delete, and every down event
// ends at 2.
#[tokio::test(start_paused = true)]
async fn c_after_the_walk_back_every_link_sums_to_zero_each_down_finding_its_rows_by_the_handed_id()
-> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, ontology) = dead_at_accept("c", Key::Handed).await?;

    let (reads, checks, accepts) = (ups(&rows, READ), ups(&rows, CHECK), ups(&rows, ACCEPT));
    assert_eq!((reads.len(), checks.len(), accepts.len()), (1, 2, 3));
    let (r1, c1, a1) = (reads[0], checks[0], accepts[0]);
    assert_eq!(
        ontology.handed(),
        [
            ("read", "up", r1),
            ("check", "up", c1),
            ("check", "down", c1),
            ("check", "up", c1),
            ("accept", "up", a1),
            ("accept", "down", a1),
            ("accept", "up", a1),
            ("accept", "down", a1),
            ("accept", "up", a1),
            // The walk back.
            ("accept", "down", a1),
            ("check", "down", c1),
            ("read", "down", r1),
        ]
    );
    // The walk back's down events: each one's ty and source, and its statuses.
    let downs: Vec<_> = rows
        .iter()
        .filter(|r| is_down(r))
        .map(|r| (r.ty, r.source, statuses(&rows, r.id)))
        .collect();
    let done = vec![(1, json!("taken")), (2, Value::Null)];
    assert_eq!(
        downs,
        [
            (ACCEPT, Some(accepts[2]), done.clone()),
            (CHECK, Some(checks[1]), done.clone()),
            (READ, Some(r1), done),
        ]
    );
    assert_eq!(
        ontology.written()?,
        [
            w(AB, 1, r1),
            w(BC, 1, c1),
            w(BC, -1, c1),
            w(BC, 1, c1),
            w(CD, 1, a1),
            w(CD, -1, a1),
            w(CD, 1, a1),
            w(CD, -1, a1),
            w(CD, 1, a1),
            // The walk back.
            w(CD, -1, a1),
            w(BC, -1, c1),
            w(AB, -1, r1),
        ]
    );
    assert_eq!((sum(AB)?, sum(BC)?, sum(CD)?), (0.0, 0.0, 0.0));
    assert!(!walked(AB, None)? && !walked(BC, None)? && !walked(CD, None)?);
    Ok(())
}

// d. keep, alone, writes a->b at 1 and works. Then read -> check -> accept: read writes a->b,
// check b->c, and accept a->b again; accept never works, so accept, check and read are walked
// back. keep's step and the pipe's write to the same link, and only the pipe's are walked back.
// Predicted: keep's row is still the first row and the only one keyed by its id; the rows keyed
// by read's id sum to 0, as do accept's; a->b sums to 1, keep's weight, and is walked; b->c sums
// to 0.
#[tokio::test(start_paused = true)]
async fn d_walking_back_one_step_leaves_another_steps_weight_on_the_same_link() -> Result<()> {
    let _one = one_at_a_time().await;
    let flows = [("keep.json", KEEP_ALONE), ("pipe.json", PIPE)];
    let Run {
        world,
        ontology,
        app,
    } = start("d", &flows, Key::Handed, &[("accept", u32::MAX)])?;
    send(&app, KEEP, json!({ "keep": [["a", "b", 1]] }))?;
    settle(&world.db, |rows| has(rows, KEEP, 2)).await?;
    let kept = ontology.rows()?;
    let payload = json!({
        "read": [["a", "b", 1]],
        "check": [["b", "c", 1]],
        "accept": [["a", "b", 1]],
    });
    send(&app, READ, payload)?;
    walked_back(&world.db).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;

    let keep = ups(&rows, KEEP)[0];
    let (read, accept) = (ups(&rows, READ)[0], ups(&rows, ACCEPT)[0]);
    let after = ontology.rows()?;
    let keyed = |id: Uuid| -> Vec<i64> {
        after
            .iter()
            .filter(|((_, _, _, step), _)| *step == id)
            .map(|((_, _, weight, _), _)| *weight)
            .collect()
    };
    println!(
        "keyed by keep {:?}, by read {:?}, by accept {:?}",
        keyed(keep),
        keyed(read),
        keyed(accept)
    );

    assert_eq!(kept, after[..1]);
    assert_eq!(keyed(keep), [1]);
    assert_eq!(keyed(read).iter().sum::<i64>(), 0);
    assert_eq!(keyed(accept).iter().sum::<i64>(), 0);
    assert_eq!(keyed(read), [1, -1]);
    assert_eq!(keyed(accept), [1, -1, 1, -1, 1, -1]);
    assert_eq!((sum(AB)?, sum(BC)?), (1.0, 0.0));
    assert!(walked(AB, None)?);
    Ok(())
}

// e1. The control for b: b's run, every up and down keying its rows by a fresh id in place of
// the one handed.
// Predicted: the base hands the same ids as in b; the retry's down finds no row keyed by its
// fresh id and adds nothing; a->b holds +1, +1 and ends at 2, the weight twice, and is walked.
#[tokio::test(start_paused = true)]
async fn e1_control_keyed_by_a_fresh_id_a_retry_leaves_the_link_at_twice_its_weight() -> Result<()>
{
    let _one = one_at_a_time().await;
    let Run {
        world,
        ontology,
        app,
    } = start("e1", &[("one.json", ONE)], Key::Fresh, &[("read", 1)])?;
    send(&app, READ, json!({ "read": [["a", "b", 1]] }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;

    let first = ups(&rows, READ)[0];
    assert_eq!(
        ontology.handed(),
        [
            ("read", "up", first),
            ("read", "down", first),
            ("read", "up", first)
        ]
    );
    let weights: Vec<i64> = ontology.written()?.into_iter().map(|r| r.2).collect();
    assert_eq!(weights, [1, 1]);
    assert_eq!(sum(AB)?, 2.0);
    assert!(walked(AB, None)?);
    Ok(())
}

// e2. The control for c: c's run, keyed by fresh ids.
// Predicted: the base hands the same ids as in c; no down finds a row by its fresh id, so none
// adds one; after the walk back a->b sums to 1, b->c to 2 and c->d to 3, one weight for each up
// that ran, and all three are walked.
#[tokio::test(start_paused = true)]
async fn e2_control_keyed_by_a_fresh_id_the_walk_back_leaves_every_link_held() -> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, ontology) = dead_at_accept("e2", Key::Fresh).await?;

    let (r1, c1, a1) = (
        ups(&rows, READ)[0],
        ups(&rows, CHECK)[0],
        ups(&rows, ACCEPT)[0],
    );
    let handed: Vec<Uuid> = ontology.handed().into_iter().map(|h| h.2).collect();
    assert_eq!(handed, [r1, c1, c1, c1, a1, a1, a1, a1, a1, a1, c1, r1]);
    let weights: Vec<i64> = ontology.written()?.into_iter().map(|r| r.2).collect();
    assert_eq!(weights, [1, 1, 1, 1, 1, 1]);
    assert_eq!((sum(AB)?, sum(BC)?, sum(CD)?), (1.0, 2.0, 3.0));
    assert!(walked(AB, None)? && walked(BC, None)? && walked(CD, None)?);
    Ok(())
}

// f. c's run, read as of T, a millisecond before the first row the walk back wrote. The walk
// back's rows are the last three: accept's, check's and read's -1.
// Predicted: as of T, every up row of read and check is in and the link of each step sums to 1,
// so a walk as of T follows a->b, b->c and c->d; a walk now, and one as of the walk back's last
// row, follow none.
#[tokio::test(start_paused = true)]
async fn f_a_walk_as_of_before_the_walk_back_still_follows_the_links() -> Result<()> {
    let _one = one_at_a_time().await;
    let (rows, ontology) = dead_at_accept("f", Key::Handed).await?;

    let (r1, c1, a1) = (
        ups(&rows, READ)[0],
        ups(&rows, CHECK)[0],
        ups(&rows, ACCEPT)[0],
    );
    let all = ontology.rows()?;
    let back = &all[all.len() - 3..];
    let back_rows: Vec<Written> = back.iter().map(|(row, _)| row.clone()).collect();
    assert_eq!(back_rows, [w(CD, -1, a1), w(BC, -1, c1), w(AB, -1, r1)]);
    let t = back[0].1 - 1;
    let last = back[2].1;
    let ups_before = all[..all.len() - 3]
        .iter()
        .filter(|((_, _, weight, _), _)| *weight > 0)
        .map(|(_, valid)| *valid);
    println!(
        "the walk back wrote from {} to {last}; T {t}; the ups wrote at {:?}",
        back[0].1,
        ups_before.clone().collect::<Vec<_>>()
    );

    assert!(walked(AB, Some(t))? && walked(BC, Some(t))? && walked(CD, Some(t))?);
    assert!(!walked(AB, None)? && !walked(BC, None)? && !walked(CD, None)?);
    assert!(!walked(AB, Some(last))? && !walked(BC, Some(last))? && !walked(CD, Some(last))?);
    Ok(())
}
