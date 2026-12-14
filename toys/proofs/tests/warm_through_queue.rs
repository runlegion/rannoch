//! Warm hoods through the real queue: one long-lived `Hoods`, shared by every read, while
//! processors write through the ontology's own SQL during their up and their down. The ontology
//! is `weights_through_queue.rs`'s: `links`, weighted rows keyed by the id of their step's first
//! attempt, made in the app's store once the app has started.
//!
//! Each test warms a hood from `a` over `links` to 3 hops, seeded by the test's own writes, a->b
//! and a->q. Then it writes q->z itself, telling no one: a canary. q is held at 1 hop, inside the
//! last hop, so a hood that is still the one warmed, and only folded at the nodes a step wrote
//! from, does not hold z; a hood read again whole, or a cold walk, does.
//!
//! The join under test (`App::start_warm`): the ontology says what it wrote
//! (`rannoch_toy_proofs::wrote`), and once each up and each down returns the base folds it into
//! the hoods through rannoch-graph's `Warm::rows`, over an append that writes nothing. The app's
//! append is the events crate's inside a probe: once a batch holding a 2 of keep has committed,
//! and before the append returns, the probe walks from a through the shared hoods. No reader
//! that sees that 2 on disk can read before the probe does.
//!
//! rannoch-graph's steps read the process's one store, which each app's start makes its own, so
//! the tests take turns.
// The weights are whole numbers, so `learned`'s sums of them are exact.
#![allow(clippy::float_cmp)]

mod common;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::{
    ACCEPT, CHECK, ONE, PIPE, READ, Result, World, has, is_down, one_at_a_time, rows, send,
    settings, settle, show, statuses,
};
use rannoch_core::clock::now;
use rannoch_core::{Append, Event, Status};
use rannoch_events::Events;
use rannoch_graph::Hoods;
use rannoch_store::Opened;
use rannoch_toy_proofs::{App, Options, Processor, Record, Registry, Ty};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

const KEEP: u16 = 14;

const PEEK: u16 = 15;

/// `keep`, alone.
const KEEP_ALONE: &str = r#"{ "name": "keep", "steps": [ { "do": "keep" } ] }"#;

/// `peek`, alone.
const PEEK_ALONE: &str = r#"{ "name": "peek", "steps": [ { "do": "peek" } ] }"#;

/// The settings of this binary: a hood is kept for an hour unused, so no hood is released by
/// decay while a test runs, and a walk that is warm stays so.
const GRAPH: &str = "[graph]\nhood_decay_ms = 3600000\n";

/// The app's ontology, as in `weights_through_queue.rs`: weighted links, every row kept and none
/// changed.
const ONTOLOGY: &str = "
    CREATE TABLE links (id INTEGER PRIMARY KEY, from_id TEXT NOT NULL, to_id TEXT NOT NULL,
        weight INTEGER NOT NULL, step TEXT, valid INTEGER NOT NULL);
    CREATE TRIGGER links_kept BEFORE DELETE ON links BEGIN SELECT RAISE(ABORT, 'erased'); END;
    CREATE TRIGGER links_unchanged BEFORE UPDATE ON links
        BEGIN SELECT RAISE(ABORT, 'changed'); END;";

/// One link a step writes: from, to and the weight its up gives it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Link(String, String, i64);

/// A run's payload: the links each step writes, by the step's name.
type Payload = BTreeMap<String, Vec<Link>>;

/// A walk's nodes: each id with its hops.
type Nodes = Vec<(String, i64)>;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The nodes `(id, hops)`, as text.
fn nodes(list: &[(&str, i64)]) -> Nodes {
    list.iter().map(|(id, h)| ((*id).to_owned(), *h)).collect()
}

/// Whether `walked` reaches `node`.
fn reaches(walked: &Nodes, node: &str) -> bool {
    walked.iter().any(|(id, _)| id == node)
}

/// The ontology: `links` in the app's store.
struct Ontology {
    db: PathBuf,
    conn: Mutex<Option<Connection>>,
}

impl Ontology {
    fn new(db: PathBuf) -> Self {
        Self {
            db,
            conn: Mutex::new(None),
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

    /// A processor's write: one row for `link`, of `weight`, keyed by `step`, valid now; once it
    /// is committed, the ontology says so to the base.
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
        self.with(|c| c.execute(sql, row).map(|_| ()))?;
        rannoch_toy_proofs::wrote("links", "from_id", &link.0);
        Ok(())
    }

    /// The test's own write, keyed by no step and said to no one: from -> to at 1, valid from
    /// `valid`.
    fn put(&self, from: &str, to: &str, valid: i64) -> Result<()> {
        let sql = "INSERT INTO links (from_id, to_id, weight, valid) VALUES (?1, ?2, 1, ?3)";
        self.with(|c| c.execute(sql, params![from, to, valid]).map(|_| ()))?;
        Ok(())
    }

    /// What the rows of `link` keyed by `step` sum to.
    fn left(&self, link: &Link, step: Uuid) -> std::result::Result<i64, String> {
        let sql = "SELECT coalesce(sum(weight), 0) FROM links
            WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
        self.with(|c| c.query_row(sql, params![step.to_string(), link.0, link.1], |r| r.get(0)))
    }

    /// The weights of the rows from -> to, in the order written.
    fn weights(&self, from: &str, to: &str) -> Result<Vec<i64>> {
        let sql = "SELECT weight FROM links WHERE from_id = ?1 AND to_id = ?2 ORDER BY id";
        Ok(self.with(|c| {
            let mut select = c.prepare(sql)?;
            let rows = select.query_map(params![from, to], |r| r.get(0))?;
            rows.collect::<rusqlite::Result<Vec<i64>>>()
        })?)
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

/// `weights_through_queue.rs`'s processor, keyed by the id the base hands: its up adds the links
/// of its step, then fails when told to; its down cancels what the rows keyed by its id still sum
/// to.
struct Weigh {
    name: &'static str,
    ontology: Arc<Ontology>,
    fails: Arc<Fails>,
}

impl Processor for Weigh {
    type Input = Payload;
    type Output = Payload;

    fn up(&self, input: Payload, first: Uuid) -> std::result::Result<Payload, String> {
        for link in input.get(self.name).into_iter().flatten() {
            self.ontology.add(link, link.2, first)?;
        }
        self.fails.fail(self.name)?;
        Ok(input)
    }

    fn down(&self, input: Payload, first: Uuid) -> std::result::Result<(), String> {
        for link in input.get(self.name).into_iter().flatten() {
            let left = self.ontology.left(link, first)?;
            if left != 0 {
                self.ontology.add(link, -left, first)?;
            }
        }
        Ok(())
    }
}

/// What a reader's walk from a gave each time it read, in order.
type Seen = Arc<Mutex<Vec<std::result::Result<Nodes, String>>>>;

/// keep's up with a reader inside it: it writes its links through the ontology, and once that
/// write has committed, and before the up returns, walks from a through the shared hoods.
struct Peek {
    ontology: Arc<Ontology>,
    hoods: Hoods,
    inside: Seen,
}

impl Processor for Peek {
    type Input = Payload;
    type Output = Payload;

    fn up(&self, input: Payload, first: Uuid) -> std::result::Result<Payload, String> {
        for link in input.get("peek").into_iter().flatten() {
            self.ontology.add(link, link.2, first)?;
        }
        let walked = walk(&self.hoods, "a", None).map_err(|e| e.to_string());
        lock(&self.inside).push(walked);
        Ok(input)
    }

    fn down(&self, _: Payload, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// The app's append, the events crate's, with a reader in it: once a batch holding a 2 of keep
/// or peek has committed, and before the append returns, the walk from a through the shared
/// hoods.
#[derive(Debug)]
struct Probe {
    events: Events,
    hoods: Hoods,
    seen: Seen,
}

impl Append<Ty, Value> for Probe {
    fn append(
        &self,
        batch: &[Event<Ty, Value>],
    ) -> std::result::Result<Vec<Event<Ty, Value>>, rannoch_core::Error> {
        let replies = Append::<Ty, Value>::append(&self.events, batch)?;
        let kept =
            |e: &Event<Ty, Value>| e.status == Status::Processed && matches!(e.ty, Ty(KEEP | PEEK));
        if batch.iter().any(kept) {
            // The 2 is on disk: the events crate committed it before returning.
            let walked = walk(&self.hoods, "a", None).map_err(|e| e.to_string());
            lock(&self.seen).push(walked);
        }
        Ok(replies)
    }

    fn rows(&self, rows: &[Value]) -> std::result::Result<(), rannoch_core::Error> {
        Append::<Ty, Value>::rows(&self.events, rows)
    }
}

/// A test's app over its store, `links` made in it, the one `Hoods` every read shares, what the
/// probe saw, and what peek saw inside its up.
struct Run {
    world: World,
    ontology: Arc<Ontology>,
    app: App,
    hoods: Hoods,
    seen: Seen,
    inside: Seen,
}

/// The queue for a test that reads between attempts: 3 attempts, the first wait 2 s.
fn slow() -> rannoch_queue::Settings {
    rannoch_queue::Settings {
        attempts: 3,
        ..rannoch_queue::Settings::new(Duration::from_secs(2))
    }
}

/// Loads this binary's settings, puts `flows` in the flows folder, registers read, check,
/// accept and keep with `fails`, and peek, starts the app on a new store under `queue`, with the
/// join when `join`, and makes `links` in it.
fn start(
    name: &str,
    flows: &[(&str, &str)],
    fails: &[(&'static str, u32)],
    queue: rannoch_queue::Settings,
    join: bool,
) -> Result<Run> {
    settings(GRAPH)?;
    let world = World::with(name, flows)?;
    let ontology = Arc::new(Ontology::new(world.db.clone()));
    let failing = Arc::new(Fails::default());
    lock(&failing.0).extend(fails.iter().copied());
    let hoods = Hoods::default();
    let inside = Seen::default();
    let mut registry = Registry::default();
    let peek = Peek {
        ontology: Arc::clone(&ontology),
        hoods: hoods.clone(),
        inside: Arc::clone(&inside),
    };
    registry
        .register("peek", PEEK, peek)
        .map_err(|e| format!("{e:?}"))?;
    for (name, ty) in [
        ("read", READ),
        ("check", CHECK),
        ("accept", ACCEPT),
        ("keep", KEEP),
    ] {
        let weigh = Weigh {
            name,
            ontology: Arc::clone(&ontology),
            fails: Arc::clone(&failing),
        };
        registry
            .register(name, ty, weigh)
            .map_err(|e| format!("{e:?}"))?;
    }
    let seen = Seen::default();
    let probe = {
        let (hoods, seen) = (hoods.clone(), Arc::clone(&seen));
        move |events| {
            Arc::new(Probe {
                events,
                hoods,
                seen,
            }) as Arc<dyn Append<Ty, Value>>
        }
    };
    let joined = join.then(|| hoods.clone());
    let app = App::start_warm(&world.db, registry, Options::new(queue), joined, probe)
        .map_err(|e| format!("{e:?}"))?;
    ontology.open()?;
    Ok(Run {
        world,
        ontology,
        app,
        hoods,
        seen,
        inside,
    })
}

/// Polls `_events` every 50 ms of the frozen clock until `done` holds; the rows then.
async fn until(db: &Path, done: impl Fn(&[Record]) -> bool) -> Result<Vec<Record>> {
    for _ in 0..4000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rows = rows(db)?;
        if done(&rows) {
            return Ok(rows);
        }
    }
    Err("not within 200 s of the frozen clock".into())
}

/// Settled once read's down event has a status, the walk back at its end, and 5 s more of the
/// frozen clock, so any retry would be in the rows.
async fn walked_back(db: &Path) -> Result<()> {
    settle(db, |rows| {
        rows.iter()
            .any(|r| is_down(r) && r.ty == READ && !statuses(rows, r.id).is_empty())
    })
    .await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    Ok(())
}

// ---- rannoch-graph's reads ----

/// `links` as rannoch-graph's steps are told to read it.
fn via() -> Value {
    json!({ "links": { "from": "from_id", "to": "to_id", "weight": "weight", "time": "valid" } })
}

/// Runs rannoch-graph's step `name` from `node`, as of `at` when given, through `hoods`.
fn graph(hoods: &Hoods, name: &str, options: &Value, node: &str, at: Option<i64>) -> Result<Value> {
    let step = rannoch_graph::actions(hoods)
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

/// The walk of 3 hops from `root` over `links`, now or as of `at`, through `hoods`.
fn walk(hoods: &Hoods, root: &str, at: Option<i64>) -> Result<Nodes> {
    let options = json!({ "via": via(), "hops": 3, "cap": 100 });
    let walked = graph(hoods, "walk", &options, root, at)?;
    let list = walked["walk"]["nodes"].as_array().ok_or("no walk")?;
    list.iter()
        .map(|n| {
            let id = n["id"].as_str().ok_or("no id")?.to_owned();
            Ok((id, n["hops"].as_i64().ok_or("no hops")?))
        })
        .collect()
}

/// The same walk on hoods of its own: what the store gives now.
fn cold(root: &str, at: Option<i64>) -> Result<Nodes> {
    walk(&Hoods::default(), root, at)
}

/// `learned`'s score of `to` from `from`, through `hoods`: the sum of the link's weights; 0 when
/// it has none. `learned` reads the store whatever the hoods hold.
fn learned(hoods: &Hoods, from: &str, to: &str) -> Result<f64> {
    let options = json!({ "via": via(), "cap": 100 });
    let scores = graph(hoods, "learned", &options, from, None)?;
    let list = scores["scores"]["nodes"].as_array().ok_or("no scores")?;
    Ok(list
        .iter()
        .find(|n| n["id"] == to)
        .and_then(|n| n["score"].as_f64())
        .unwrap_or(0.0))
}

/// Seeds a->b and a->q, warms the hood from a in the run's hoods, then writes the canary q->z.
fn warmed(run: &Run) -> Result<Nodes> {
    let at = now().timestamp_millis();
    run.ontology.put("a", "b", at)?;
    run.ontology.put("a", "q", at)?;
    let warm = walk(&run.hoods, "a", None)?;
    assert_eq!(warm, nodes(&[("b", 1), ("q", 1)]));
    run.ontology.put("q", "z", at)?;
    Ok(warm)
}

/// What the probe saw.
fn seen(seen: &Seen) -> Vec<std::result::Result<Nodes, String>> {
    lock(seen).clone()
}

// 1. Baseline, the branch as it stands: no join. The app's append is the events crate's in the
// probe, which only reads; nothing folds what the ontology writes.
// Predicted: no. keep's up writes a->c through the ontology's SQL and its 2 commits, but no fold
// runs, so the warm walk from a is the hood as warmed, b and q, at the 2's commit and after it;
// the store has a->c, and a cold walk gives b, c and q at 1 and the canary z at 2.
#[tokio::test(start_paused = true)]
async fn t1_as_the_branch_stands_a_warm_hood_does_not_see_the_link_an_up_wrote() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        "t1",
        &[("keep.json", KEEP_ALONE)],
        &[],
        common::queue(),
        false,
    )?;
    let before = warmed(&run)?;
    send(&run.app, KEEP, json!({ "keep": [["a", "c", 1]] }))?;
    settle(&run.world.db, |rows| has(rows, KEEP, 2)).await?;
    let warm = walk(&run.hoods, "a", None)?;
    let cold = cold("a", None)?;
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    println!(
        "at the 2 {:?}\nwarm {warm:?}\ncold {cold:?}",
        seen(&run.seen)
    );

    assert_eq!(run.ontology.weights("a", "c")?, [1]);
    assert_eq!(seen(&run.seen), [Ok(before.clone())]);
    assert_eq!(warm, before);
    assert_eq!(cold, nodes(&[("b", 1), ("c", 1), ("q", 1), ("z", 2)]));
    Ok(())
}

// 3a and 4. With the join: keep's up writes a->c, and the base folds a before it sends the 2.
// Predicted: the probe, reading the moment the 2 is on disk, already walks b, c and q at 1; after
// it, so does the warm walk, still without the canary z: the hood was folded at a, not read
// again whole. A cold walk gives z too.
#[tokio::test(start_paused = true)]
async fn b1_after_an_up_adds_a_link_a_warm_walk_follows_it_from_the_moment_its_2_commits()
-> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        "b1",
        &[("keep.json", KEEP_ALONE)],
        &[],
        common::queue(),
        true,
    )?;
    warmed(&run)?;
    send(&run.app, KEEP, json!({ "keep": [["a", "c", 1]] }))?;
    settle(&run.world.db, |rows| has(rows, KEEP, 2)).await?;
    let warm = walk(&run.hoods, "a", None)?;
    let cold = cold("a", None)?;
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    println!(
        "at the 2 {:?}\nwarm {warm:?}\ncold {cold:?}",
        seen(&run.seen)
    );

    let current = nodes(&[("b", 1), ("c", 1), ("q", 1)]);
    assert_eq!(run.ontology.weights("a", "c")?, [1]);
    assert_eq!(seen(&run.seen), [Ok(current.clone())]);
    assert_eq!(warm, current);
    assert_eq!(cold, nodes(&[("b", 1), ("c", 1), ("q", 1), ("z", 2)]));
    Ok(())
}

// 3b. `read` alone writes a->c and fails every attempt: each retry's down cancels it and its up
// writes it again, then the walk back's down cancels it for good.
// Predicted: after the first attempt's -1, before any retry, the warm walk follows a->c, the
// failed up's write folded before its -1 was sent, still without z. After the walk back a->c
// sums to 0 and the warm walk does not follow it; it equals a cold walk, z included, for the
// first down that ended the link had the hood read again whole.
#[tokio::test(start_paused = true)]
async fn b2_after_a_down_cancels_a_link_a_warm_walk_no_longer_follows_it() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        "b2",
        &[("one.json", ONE)],
        &[("read", u32::MAX)],
        slow(),
        true,
    )?;
    warmed(&run)?;
    send(&run.app, READ, json!({ "read": [["a", "c", 1]] }))?;
    until(&run.world.db, |rows| has(rows, READ, -1)).await?;
    let failed = walk(&run.hoods, "a", None)?;
    walked_back(&run.world.db).await?;
    let warm = walk(&run.hoods, "a", None)?;
    let cold = cold("a", None)?;
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    println!("after the -1 {failed:?}\nwarm {warm:?}\ncold {cold:?}");

    assert_eq!(failed, nodes(&[("b", 1), ("c", 1), ("q", 1)]));
    assert_eq!(run.ontology.weights("a", "c")?, [1, -1, 1, -1, 1, -1]);
    assert!(!reaches(&warm, "c"));
    assert_eq!(warm, cold);
    assert_eq!(warm, nodes(&[("b", 1), ("q", 1), ("z", 2)]));
    Ok(())
}

// 3c. `read` alone writes a->c; its first attempt fails, and its retry runs the down, then the
// up, in one run, and works.
// Predicted: after the -1, the warm walk follows a->c and `learned` scores it 1. After the
// retry's 2 the rows are +1 -1 +1, the warm walk follows a->c, `learned` scores it 1, the weight
// once, and the warm walk equals a cold walk, z included: the retry's down ended the link and
// had the hood read again whole.
#[tokio::test(start_paused = true)]
async fn b3_after_a_retry_the_warm_walk_and_learned_are_right() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start("b3", &[("one.json", ONE)], &[("read", 1)], slow(), true)?;
    warmed(&run)?;
    send(&run.app, READ, json!({ "read": [["a", "c", 1]] }))?;
    until(&run.world.db, |rows| has(rows, READ, -1)).await?;
    let failed = walk(&run.hoods, "a", None)?;
    let failed_score = learned(&run.hoods, "a", "c")?;
    settle(&run.world.db, |rows| has(rows, READ, 2)).await?;
    let warm = walk(&run.hoods, "a", None)?;
    let score = learned(&run.hoods, "a", "c")?;
    let cold = cold("a", None)?;
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    println!("after the -1 {failed:?} {failed_score}\nwarm {warm:?} {score}\ncold {cold:?}");

    assert_eq!(failed, nodes(&[("b", 1), ("c", 1), ("q", 1)]));
    assert_eq!(failed_score, 1.0);
    assert_eq!(run.ontology.weights("a", "c")?, [1, -1, 1]);
    assert_eq!(score, 1.0);
    assert!(reaches(&warm, "c"));
    assert_eq!(warm, cold);
    assert_eq!(warm, nodes(&[("b", 1), ("c", 1), ("q", 1), ("z", 2)]));
    Ok(())
}

// 3d and 3e. read -> check -> accept: read writes a->c, check c->d, accept d->e; accept fails
// every attempt, and the walk back runs accept's down, check's, then read's. T is a moment after
// accept's first -1, before its first retry. Once T is past, the canary q->y is written, valid
// before T.
// Predicted: at T the warm walk follows all three, b c q at 1, d at 2, e at 3, without z; a walk
// as of T, made then, holds z as well. After the walk back the warm walk follows none of a->c,
// c->d and d->e, and equals a cold walk, both canaries in, for each down that ended a link had
// it read again whole. The walk as of T through the warm hood still follows all three and is
// as it was: its folds read as of T, where no link ended, so it was never read again whole and
// does not hold y, which a cold walk as of T does.
#[tokio::test(start_paused = true)]
async fn b4_after_a_walk_back_warm_walks_follow_none_of_its_links_but_one_as_of_before_does()
-> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        "b4",
        &[("pipe.json", PIPE)],
        &[("accept", u32::MAX)],
        slow(),
        true,
    )?;
    warmed(&run)?;
    let payload = json!({
        "read": [["a", "c", 1]],
        "check": [["c", "d", 1]],
        "accept": [["d", "e", 1]],
    });
    send(&run.app, READ, payload)?;
    until(&run.world.db, |rows| has(rows, ACCEPT, -1)).await?;
    let t = now().timestamp_millis();
    let live = walk(&run.hoods, "a", None)?;
    let then = walk(&run.hoods, "a", Some(t))?;
    run.ontology.put("q", "y", t - 1)?;
    walked_back(&run.world.db).await?;
    let warm = walk(&run.hoods, "a", None)?;
    let cold_now = cold("a", None)?;
    let warm_then = walk(&run.hoods, "a", Some(t))?;
    let cold_then = cold("a", Some(t))?;
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    println!("at T {t}: {live:?}\nas of T {then:?}");
    println!(
        "warm {warm:?}\ncold {cold_now:?}\nwarm as of T {warm_then:?}\ncold as of T {cold_then:?}"
    );

    assert_eq!(
        live,
        nodes(&[("b", 1), ("c", 1), ("q", 1), ("d", 2), ("e", 3)])
    );
    let as_of = nodes(&[("b", 1), ("c", 1), ("q", 1), ("d", 2), ("z", 2), ("e", 3)]);
    assert_eq!(then, as_of);
    for (from, to) in [("a", "c"), ("c", "d"), ("d", "e")] {
        let sum: i64 = run.ontology.weights(from, to)?.iter().sum();
        assert_eq!(sum, 0, "{from}->{to}");
    }
    assert!(!reaches(&warm, "c") && !reaches(&warm, "d") && !reaches(&warm, "e"));
    assert_eq!(warm, cold_now);
    assert_eq!(warm, nodes(&[("b", 1), ("q", 1), ("y", 2), ("z", 2)]));
    assert_eq!(warm_then, as_of);
    assert_eq!(
        cold_then,
        nodes(&[
            ("b", 1),
            ("c", 1),
            ("q", 1),
            ("d", 2),
            ("y", 2),
            ("z", 2),
            ("e", 3)
        ])
    );
    Ok(())
}

// 3f. keep writes x->y: x is in no hood.
// Predicted: the probe at the 2 and the warm walk after it both give the hood as warmed, b and
// q, without z: the fold found no hood that holds x and read nothing. A cold walk from a gives z,
// and one from x gives y.
#[tokio::test(start_paused = true)]
async fn b5_a_write_that_touches_no_warm_hood_changes_none() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        "b5",
        &[("keep.json", KEEP_ALONE)],
        &[],
        common::queue(),
        true,
    )?;
    let before = warmed(&run)?;
    send(&run.app, KEEP, json!({ "keep": [["x", "y", 1]] }))?;
    settle(&run.world.db, |rows| has(rows, KEEP, 2)).await?;
    let warm = walk(&run.hoods, "a", None)?;
    let (cold_a, cold_x) = (cold("a", None)?, cold("x", None)?);
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    println!(
        "at the 2 {:?}\nwarm {warm:?}\ncold {cold_a:?} {cold_x:?}",
        seen(&run.seen)
    );

    assert_eq!(seen(&run.seen), [Ok(before.clone())]);
    assert_eq!(warm, before);
    assert_eq!(cold_a, nodes(&[("b", 1), ("q", 1), ("z", 2)]));
    assert_eq!(cold_x, nodes(&[("y", 1)]));
    Ok(())
}

// 4. When the hood becomes current. peek writes a->c through the ontology and, once that write
// has committed, reads the warm walk from a inside its own up; the probe reads it again the
// moment peek's 2 is on disk.
// Predicted: inside the up the warm walk is the hood as warmed, b and q: from the ontology's
// commit until the up returns and the base's fold has run, the hood is stale. At the 2's commit
// it holds c, as does every read after.
#[tokio::test(start_paused = true)]
async fn w_the_hood_is_stale_from_the_ontologys_commit_until_the_up_returns_and_current_at_the_2()
-> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        "w",
        &[("peek.json", PEEK_ALONE)],
        &[],
        common::queue(),
        true,
    )?;
    let before = warmed(&run)?;
    send(&run.app, PEEK, json!({ "peek": [["a", "c", 1]] }))?;
    settle(&run.world.db, |rows| has(rows, PEEK, 2)).await?;
    let warm = walk(&run.hoods, "a", None)?;
    run.app.stop().await?;
    show(&rows(&run.world.db)?);
    let (inside, at_2) = (seen(&run.inside), seen(&run.seen));
    println!("inside the up {inside:?}\nat the 2 {at_2:?}\nwarm {warm:?}");

    let current = nodes(&[("b", 1), ("c", 1), ("q", 1)]);
    assert_eq!(run.ontology.weights("a", "c")?, [1]);
    assert_eq!(inside, [Ok(before)]);
    assert_eq!(at_2, [Ok(current.clone())]);
    assert_eq!(warm, current);
    Ok(())
}
