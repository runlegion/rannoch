//! Weighted links taken back through the queue and rannoch-flow: cases b, c and d of toys/proofs
//! at 9080a02, `tests/weights_through_queue.rs`, and case j of toys/proofs at 19ec578,
//! `tests/weights.rs`, re-run against the build. A processor's up adds each link the payload
//! gives its step, each row keyed by the id it is handed beside the payload: its step's first
//! attempt's. Its down, for each of those links, sums the rows keyed by that id and, when the sum
//! is not zero, adds the one row, keyed by it, that cancels it; no down adds a cancelling weight
//! without finding its step's rows. `links` is a table in the app's own store, beside `_events`,
//! whose triggers refuse an update or a delete. rannoch-graph's reads the toys summed the links
//! with are not on this branch, so the sums are read with SQL. The build hands a processor only
//! its step's first attempt's id, never the id of the event a run is under; case j's rows keyed
//! by each event's own id are stood in for by a fresh id for each up and each down. Every test
//! runs the real store, rannoch, `Events` and the queue, with the clock frozen.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::{
    ACCEPT, App, CHECK, ONE, PIPE, READ, Record, Result, Ty, World, events, has, is_down,
    one_at_a_time, queue, ready, rows, settle, show, statuses,
};
use rannoch_core::clock::new_id;
use rannoch_processor::{Processor, Registry};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const KEEP: u16 = 14;

/// `keep`, alone.
const KEEP_ALONE: &str = r#"{ "name": "keep", "steps": [ { "do": "keep" } ] }"#;

/// The app's ontology: weighted links, every row kept and none changed.
const ONTOLOGY: &str = "
    CREATE TABLE links (id INTEGER PRIMARY KEY, from_id TEXT NOT NULL, to_id TEXT NOT NULL,
        weight INTEGER NOT NULL, step TEXT NOT NULL);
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

/// The ontology: `links` in the app's store, and each id an up or a down was handed.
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
        let conn = ready(&self.db)?;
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

    /// Adds one row for `link`, of `weight`, keyed by `step`.
    fn add(&self, link: &Link, weight: i64, step: Uuid) -> std::result::Result<(), String> {
        let sql = "INSERT INTO links (from_id, to_id, weight, step) VALUES (?1, ?2, ?3, ?4)";
        let row = params![link.0, link.1, weight, step.to_string()];
        self.with(|c| c.execute(sql, row).map(|_| ()))
    }

    /// What the rows of `link` keyed by `step` sum to.
    fn left(&self, link: &Link, step: Uuid) -> std::result::Result<i64, String> {
        let sql = "SELECT coalesce(sum(weight), 0) FROM links
            WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
        self.with(|c| c.query_row(sql, params![step.to_string(), link.0, link.1], |r| r.get(0)))
    }

    /// Every row, in the order written.
    fn written(&self) -> Result<Vec<Written>> {
        let sql = "SELECT from_id, to_id, weight, step FROM links ORDER BY id";
        let raw = self.with(|c| {
            let mut select = c.prepare(sql)?;
            let rows = select.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut out = Vec::new();
        for (from, to, weight, step) in raw {
            out.push((from, to, weight, step.parse()?));
        }
        Ok(out)
    }

    /// The sum of `link`'s weights; 0 when it has none.
    fn sum(&self, link: (&str, &str)) -> Result<i64> {
        let sql = "SELECT coalesce(sum(weight), 0) FROM links WHERE from_id = ?1 AND to_id = ?2";
        Ok(self.with(|c| c.query_row(sql, params![link.0, link.1], |r| r.get(0)))?)
    }

    /// Whether `links` refuses both an update and a delete.
    fn refuses_change(&self) -> bool {
        let update = self.with(|c| c.execute("UPDATE links SET weight = 0", []));
        let delete = self.with(|c| c.execute("DELETE FROM links", []));
        update.is_err() && delete.is_err()
    }

    fn handed(&self) -> Vec<(&'static str, &'static str, Uuid)> {
        lock(&self.handed).clone()
    }

    fn show(&self) -> Result<()> {
        for (from, to, weight, step) in self.written()? {
            println!("  {from}->{to} w={weight} step={}", &step.to_string()[24..]);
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

/// What a processor's rows are keyed by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    /// The id it is handed: its step's first attempt's.
    Handed,
    /// Case j's stand-in for the id of the event each part runs under: a fresh id for each up
    /// and each down.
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

/// Puts `flows` in the flows folder, registers read, check, accept and keep, each keyed as `keys`
/// says (by the id handed when it does not name one), with `fails`, starts the app on a new store
/// with the queue's `settings`, and makes `links` in it.
fn start(
    name: &str,
    flows: &[(&str, &str)],
    keys: &[(&'static str, Key)],
    fails: &[(&'static str, u32)],
    settings: rannoch_queue::Settings,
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
        let key = keys
            .iter()
            .find(|k| k.0 == name)
            .map_or(Key::Handed, |k| k.1);
        let weigh = Weigh {
            name,
            key,
            ontology: Arc::clone(&ontology),
            fails: Arc::clone(&failing),
        };
        registry.register(name, Ty(ty), weigh)?;
    }
    let app = App::start_queue(&world.db, registry, |events| Arc::new(events), settings)?;
    ontology.open()?;
    Ok(Run {
        world,
        ontology,
        app,
    })
}

/// The ids of the up events of `ty`, not its down's events, in id order: its first attempt, then
/// each retry.
fn ups(rows: &[Record], ty: u16) -> Vec<Uuid> {
    events(rows)
        .into_iter()
        .filter(|e| e.ty == ty && !is_down(e))
        .map(|e| e.id)
        .collect()
}

/// Whether the down's event of `ty` has a status: the take-back has reached that step.
fn downed(rows: &[Record], ty: u16) -> bool {
    rows.iter()
        .any(|r| is_down(r) && r.ty == ty && !statuses(rows, r.id).is_empty())
}

/// Settled once read's down's event has a status, the take-back at its end, and 5 s more of the
/// frozen clock, so any retry would be in the rows.
async fn walked_back(db: &Path) -> Result<()> {
    settle(db, |rows| downed(rows, READ)).await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    Ok(())
}

// b. `read` alone, writing a->b at 1: its first attempt writes, then fails; its retry works.
#[tokio::test(start_paused = true)]
async fn b_a_retry_takes_back_what_its_first_attempt_wrote_and_the_link_holds_it_once() -> Result<()>
{
    let _one = one_at_a_time().await;
    let flows = [("one.json", ONE)];
    let Run {
        world,
        ontology,
        app,
    } = start("b", &flows, &[], &[("read", 1)], queue())?;
    app.send(READ, json!({ "read": [["a", "b", 1]] }))?;
    settle(&world.db, |rows| has(rows, READ, 2)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;
    println!("a->b sums to {}", ontology.sum(AB)?);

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
    assert_eq!(ontology.sum(AB)?, 1);
    assert!(ontology.refuses_change());
    Ok(())
}

// c. read -> check -> accept; read writes a->b, check b->c, accept c->d, each at 1. check's first
// attempt fails and its retry works; accept fails all three attempts, and the take-back runs
// accept's down, check's, then read's, each an event of its own.
#[tokio::test(start_paused = true)]
async fn c_after_the_take_back_every_link_sums_to_zero_each_down_finding_its_rows_by_the_handed_id()
-> Result<()> {
    let _one = one_at_a_time().await;
    let fails = [("check", 1), ("accept", u32::MAX)];
    let Run {
        world,
        ontology,
        app,
    } = start("c", &[("pipe.json", PIPE)], &[], &fails, queue())?;
    let payload = json!({
        "read": [["a", "b", 1]],
        "check": [["b", "c", 1]],
        "accept": [["c", "d", 1]],
    });
    app.send(READ, payload)?;
    walked_back(&world.db).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;
    let sums = (ontology.sum(AB)?, ontology.sum(BC)?, ontology.sum(CD)?);
    println!("a->b, b->c, c->d sum to {sums:?}");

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
            // The take-back.
            ("accept", "down", a1),
            ("check", "down", c1),
            ("read", "down", r1),
        ]
    );
    // The take-back's down's events: each one's ty and source, and its statuses.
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
            // The take-back.
            w(CD, -1, a1),
            w(BC, -1, c1),
            w(AB, -1, r1),
        ]
    );
    assert_eq!(sums, (0, 0, 0));
    assert!(ontology.refuses_change());
    Ok(())
}

// d. keep, alone, writes a->b at 1 and works. Then read -> check -> accept: read writes a->b,
// check b->c, and accept a->b again; accept never works, so accept, check and read are taken
// back. keep's step and the pipe's write to the same link, and only the pipe's are taken back.
#[tokio::test(start_paused = true)]
async fn d_taking_back_one_flow_leaves_another_steps_weight_on_the_same_link() -> Result<()> {
    let _one = one_at_a_time().await;
    let flows = [("keep.json", KEEP_ALONE), ("pipe.json", PIPE)];
    let Run {
        world,
        ontology,
        app,
    } = start("d", &flows, &[], &[("accept", u32::MAX)], queue())?;
    app.send(KEEP, json!({ "keep": [["a", "b", 1]] }))?;
    settle(&world.db, |rows| has(rows, KEEP, 2)).await?;
    let kept = ontology.written()?;
    let payload = json!({
        "read": [["a", "b", 1]],
        "check": [["b", "c", 1]],
        "accept": [["a", "b", 1]],
    });
    app.send(READ, payload)?;
    walked_back(&world.db).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;

    let keep = ups(&rows, KEEP)[0];
    let (read, accept) = (ups(&rows, READ)[0], ups(&rows, ACCEPT)[0]);
    let after = ontology.written()?;
    let keyed = |id: Uuid| -> Vec<i64> {
        after
            .iter()
            .filter(|(_, _, _, step)| *step == id)
            .map(|(_, _, weight, _)| *weight)
            .collect()
    };
    let sums = (ontology.sum(AB)?, ontology.sum(BC)?);
    println!(
        "keyed by keep {:?}, by read {:?}, by accept {:?}; a->b, b->c sum to {sums:?}",
        keyed(keep),
        keyed(read),
        keyed(accept)
    );

    assert_eq!(kept, after[..1]);
    assert_eq!(keyed(keep), [1]);
    assert_eq!(keyed(read), [1, -1]);
    assert_eq!(keyed(accept), [1, -1, 1, -1, 1, -1]);
    assert_eq!(sums, (1, 0));
    assert!(ontology.refuses_change());
    Ok(())
}

// j. Which id the rows are keyed by. A step's first attempt writes its link and fails; its retry
// runs the down, then the up, which writes and fails too; the chain is spent, and the take-back
// runs the step's down as an event of its own. read keys a->b by a fresh id for each part, the
// stand-in for the id of the event each runs under; keep keys c->d by the id it is handed.
#[tokio::test(start_paused = true)]
async fn j_the_rows_must_be_keyed_by_the_first_attempts_id() -> Result<()> {
    let _one = one_at_a_time().await;
    let flows = [("one.json", ONE), ("keep.json", KEEP_ALONE)];
    let keys = [("read", Key::Fresh), ("keep", Key::Handed)];
    let fails = [("read", u32::MAX), ("keep", u32::MAX)];
    let settings = rannoch_queue::Settings {
        attempts: 2,
        ..rannoch_queue::Settings::new(Duration::from_millis(100))
    };
    let Run {
        world,
        ontology,
        app,
    } = start("j", &flows, &keys, &fails, settings)?;
    app.send(READ, json!({ "read": [["a", "b", 1]] }))?;
    app.send(KEEP, json!({ "keep": [["c", "d", 1]] }))?;
    settle(&world.db, |rows| downed(rows, READ) && downed(rows, KEEP)).await?;
    app.stop().await?;
    let rows = rows(&world.db)?;
    show(&rows);
    ontology.show()?;
    let sums = (ontology.sum(AB)?, ontology.sum(CD)?);
    println!("a->b sums to {}, c->d to {}", sums.0, sums.1);

    let parts = |name: &str| -> Vec<&str> {
        let handed = ontology.handed().into_iter();
        handed.filter(|h| h.0 == name).map(|h| h.1).collect()
    };
    assert_eq!(parts("read"), ["up", "down", "up", "down"]);
    assert_eq!(parts("keep"), ["up", "down", "up", "down"]);
    assert_eq!(sums, (2, 0));
    assert!(ontology.refuses_change());
    Ok(())
}
