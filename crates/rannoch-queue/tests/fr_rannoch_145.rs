//! FR-RANNOCH-145's two scenarios of `tests/features/fr_rannoch_145.feature`, one test each: a run
//! of a flow of three steps through the real store, rannoch, `Events` and the queue, its processors
//! registered with rannoch-processor and wired by rannoch-flow from the flow file this binary's
//! settings name. Each test runs over a store of its own and reads the record from `_events`.
//! Every test runs with the clock frozen.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage, clock};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Registry};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The `ty` of each step: count, shout and sign.
const COUNT: u16 = 50;
const SHOUT: u16 = 51;
const SIGN: u16 = 52;

/// The flow: count, then shout, then sign.
const FLOW: &str = r#"{ "name": "note", "steps": [
  { "do": "count", "next": "shout" },
  { "do": "shout", "next": "sign" },
  { "do": "sign" }
] }"#;

/// The app's `ty`.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Ty(u16);
impl From<Ty> for u16 {
    fn from(t: Ty) -> u16 {
        t.0
    }
}
impl TryFrom<u16> for Ty {
    type Error = ();
    fn try_from(v: u16) -> std::result::Result<Self, ()> {
        Ok(Ty(v))
    }
}

#[derive(Serialize, Deserialize)]
struct Note {
    text: String,
}

#[derive(Serialize, Deserialize)]
struct Counted {
    text: String,
    words: usize,
}

#[derive(Serialize, Deserialize)]
struct Signed {
    signed: String,
}

/// What each step was given and what it made, in the order they ran: its name, its input and
/// its result.
type Ran = Arc<Mutex<Vec<(&'static str, Value, Value)>>>;

fn note(ran: &Ran, name: &'static str, given: &impl Serialize, made: &impl Serialize) {
    let (given, made) = (json!(given), json!(made));
    let mut ran = ran.lock().unwrap_or_else(PoisonError::into_inner);
    ran.push((name, given, made));
}

/// Counts a note's words.
struct Count(Ran);
/// Shouts a counted note.
struct Shout(Ran);
/// Signs a shouted note.
struct Sign(Ran);

impl Processor for Count {
    type Input = Note;
    type Output = Counted;
    fn up(&self, input: Note, _: Uuid) -> std::result::Result<Counted, String> {
        let words = input.text.split_whitespace().count();
        let made = Counted {
            text: input.text.clone(),
            words,
        };
        note(&self.0, "count", &input, &made);
        Ok(made)
    }
    fn down(&self, _: Note, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

impl Processor for Shout {
    type Input = Counted;
    type Output = Counted;
    fn up(&self, input: Counted, _: Uuid) -> std::result::Result<Counted, String> {
        let made = Counted {
            text: input.text.to_uppercase(),
            words: input.words,
        };
        note(&self.0, "shout", &input, &made);
        Ok(made)
    }
    fn down(&self, _: Counted, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

impl Processor for Sign {
    type Input = Counted;
    type Output = Signed;
    fn up(&self, input: Counted, _: Uuid) -> std::result::Result<Signed, String> {
        let made = Signed {
            signed: format!("{} ({} words)", input.text, input.words),
        };
        note(&self.0, "sign", &input, &made);
        Ok(made)
    }
    fn down(&self, _: Counted, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Writes the flow file and loads settings naming its folder, once for the process and before
/// rannoch opens.
fn settings() -> std::result::Result<(), String> {
    static DONE: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let write = || -> Result<()> {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("fr-rannoch-145-flows");
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir)?;
        fs::write(dir.join("note.json"), FLOW)?;
        let settings = dir.with_extension("toml");
        fs::write(&settings, format!("[flow]\ndir = '{}'\n", dir.display()))?;
        Ok(rannoch_settings::load(&settings)?)
    };
    DONE.get_or_init(|| write().map_err(|e| e.to_string()))
        .clone()
}

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// A row of `_events`: id, source, ty, data and status.
type Row = (String, Option<String>, u16, Value, i64);

/// Every row of `_events`, in id order.
fn record(path: &Path) -> Result<Vec<Row>> {
    let conn = ready(path)?;
    let sql = "SELECT id, source, ty, data, status FROM _events ORDER BY id";
    let mut select = conn.prepare(sql)?;
    let rows = select.query_map([], |r| {
        let data: String = r.get(3)?;
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, data, r.get(4)?))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (id, source, ty, data, status) = row?;
        out.push((id, source, ty, serde_json::from_str(&data)?, status));
    }
    Ok(out)
}

/// Runs a note through the flow over a fresh store `name`, until its last step's 2 is on disk;
/// the store, and what each step was given and made.
async fn run(name: &str) -> Result<(PathBuf, Vec<(&'static str, Value, Value)>)> {
    settings()?;
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let path = dir.join("store.db");
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    store.apply()?;
    let ran = Ran::default();
    let mut registry = Registry::default();
    registry.register("count", Ty(COUNT), Count(ran.clone()))?;
    registry.register("shout", Ty(SHOUT), Shout(ran.clone()))?;
    registry.register("sign", Ty(SIGN), Sign(ran.clone()))?;
    let wired = Arc::new(Wired::<Ty, Value>::read(registry)?);
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal);
    let rannoch = Rannoch::open(Config {
        store: Some(store),
        append: Some(Arc::new(events) as Arc<dyn Append<Ty, Value>>),
        ..Config::default()
    })?;
    let settings = Settings::new(Duration::from_millis(100));
    let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), wired, settings);

    rannoch.sender().send(Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(COUNT),
        data: json!({ "text": "rannoch keeps every event" }),
        run_at: None,
        status: Status::Added,
    })?;
    let ended = |rows: &[Row]| rows.iter().any(|r| r.2 == SIGN && r.4 == 2);
    let start = clock::elapsed();
    while !ended(&record(&path)?) {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the run did not end"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::task::spawn_blocking(move || {
        rannoch.shutdown();
        queue.join()
    })
    .await??;
    let ran = ran.lock().unwrap_or_else(PoisonError::into_inner).clone();
    Ok((path, ran))
}

#[tokio::test(start_paused = true)]
async fn data_passes_down_a_flow_from_step_to_step() -> Result<()> {
    // Given a flow of several steps
    // When the app sends an event for the first step
    let (path, ran) = run("data_passes_down").await?;
    for (name, given, made) in &ran {
        println!("{name} was given {given} and made {made}");
    }

    // Then each step is given what the step before it made
    let names: Vec<&str> = ran.iter().map(|r| r.0).collect();
    assert_eq!(names, ["count", "shout", "sign"]);
    assert_eq!(ran[1].1, ran[0].2);
    assert_eq!(ran[2].1, ran[1].2);

    // And the app can read the last step's result when the run ends
    let rows = record(&path)?;
    let last = rows.iter().find(|r| r.2 == SIGN && r.4 == 2).map(|r| &r.3);
    println!("the last step's 2 carries {last:?}");
    assert_eq!(last, Some(&ran[2].2));
    assert_eq!(
        ran[2].2,
        json!({ "signed": "RANNOCH KEEPS EVERY EVENT (4 words)" })
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_record_is_the_replay() -> Result<()> {
    // Given a run of a flow that has ended
    let (path, ran) = run("record_is_the_replay").await?;
    let rows = record(&path)?;

    // When someone reads the record of events from the last step back to the first
    let event = |id: &str| rows.iter().find(|r| r.0 == id && r.4 == 0);
    let mut at = rows.iter().find(|r| r.2 == SIGN && r.4 == 0);
    let mut back = Vec::new();
    while let Some(row) = at {
        back.push((row.2, row.3.clone()));
        at = row.1.as_deref().and_then(event);
    }
    back.reverse();
    for (ty, given) in &back {
        println!("ty {ty} was given {given}");
    }

    // Then they find every step that ran, in order, with what each was given
    let given: Vec<(u16, Value)> = [COUNT, SHOUT, SIGN]
        .into_iter()
        .zip(ran.iter().map(|r| r.1.clone()))
        .collect();
    assert_eq!(back, given);
    Ok(())
}
