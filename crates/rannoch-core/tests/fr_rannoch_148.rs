//! FR-RANNOCH-148: the scenario in `tests/features/fr_rannoch_148.feature` and each of the
//! requirement's errors, against the real store, the events crate's append, the queue, and
//! rannoch-flow's `Wired` as the app's `asks`. The settings are loaded once a process, so each
//! case runs alone in a child process of this test binary, over a folder of its own holding its
//! settings file, its flow files and its store. The cases re-run toy
//! 01a26ce9-cd73-7441-b111-acc48171c6df's `c3_1` to `c3_4` against the build.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use std::{env, fs};

use rannoch_core::{Ask, Config, Error, Event, Rannoch, Status, Storage};
use rannoch_events::Events;
use rannoch_flow::{Refused, Wired};
use rannoch_processor::{Processor, Registry};
use rannoch_queue::Queue;
use rannoch_store::{Opened, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Set in the child process a case runs: the case's folder.
const CASE: &str = "RANNOCH_FR_148_CASE";

const READ: u16 = 10;
const NEAR: u16 = 30;
const FAILS: u16 = 31;
const PANICS: u16 = 32;

/// A query lane, `reads`, listing the three queries.
const READS: &str = "[lane.reads]\ntys = [30, 31, 32]\nbypass = true\n";

/// Read, alone.
const ONE: &str = r#"{ "name": "one", "steps": [ { "do": "read" } ] }"#;

/// The app's `ty`: any number.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Ty(u16);

impl From<Ty> for u16 {
    fn from(ty: Ty) -> u16 {
        ty.0
    }
}

impl From<u16> for Ty {
    fn from(n: u16) -> Ty {
        Ty(n)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Text {
    text: String,
}

#[derive(Debug, Serialize)]
struct Measured {
    text: String,
    length: usize,
}

#[derive(Debug, Serialize)]
struct Near {
    near: Vec<String>,
}

/// The name of each query processor whose up was entered, in order.
type Entered = Arc<Mutex<Vec<&'static str>>>;

fn entered(entered: &Entered) -> Vec<&'static str> {
    entered
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Measures a text; not a query.
struct Read;

impl Processor for Read {
    type Input = Text;
    type Output = Measured;
    fn up(&self, input: Text, _: Uuid) -> std::result::Result<Measured, String> {
        let length = input.text.chars().count();
        Ok(Measured {
            text: input.text,
            length,
        })
    }
    fn down(&self, _: Text, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// A query processor: `near` answers with a text's plural, `fails` fails and `panics` panics.
struct Query(&'static str, Entered);

impl Processor for Query {
    type Input = Text;
    type Output = Near;
    fn query(&self) -> bool {
        true
    }
    fn up(&self, input: Text, _: Uuid) -> std::result::Result<Near, String> {
        self.1
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(self.0);
        match self.0 {
            "fails" => Err("nothing is near".to_owned()),
            "panics" => panic!("boom"),
            _ => Ok(Near {
                near: vec![format!("{}s", input.text)],
            }),
        }
    }
    fn down(&self, _: Text, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Every processor the app has, registered.
fn registry(entered: &Entered) -> Result<Registry<Ty>> {
    let mut registry = Registry::default();
    registry.register("read", Ty(READ), Read)?;
    for (name, ty) in [("near", NEAR), ("fails", FAILS), ("panics", PANICS)] {
        registry.register(name, Ty(ty), Query(name, Arc::clone(entered)))?;
    }
    Ok(registry)
}

/// In the parent: makes a fresh folder for `test` holding a settings file, `[flow] dir` and then
/// `lanes`, and the flow files `flows`; runs `test` alone in a child process of this binary over
/// it, prints what the child printed and checks it passed; then gives `None`. In the child: loads
/// that settings file, once for the life of the process, and gives the folder.
fn child(test: &str, lanes: &str, flows: &[(&str, &str)]) -> Result<Option<PathBuf>> {
    if let Ok(dir) = env::var(CASE) {
        let dir = PathBuf::from(dir);
        rannoch_settings::load(&dir.join("app.toml"))?;
        return Ok(Some(dir));
    }
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("fr_rannoch_148")
        .join(test);
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(dir.join("flows"))?;
    for (file, json) in flows {
        fs::write(dir.join("flows").join(file), json)?;
    }
    let settings = format!("[flow]\ndir = '{}'\n\n{lanes}", dir.join("flows").display());
    fs::write(dir.join("app.toml"), settings)?;
    let output = Command::new(env::current_exe()?)
        .args([test, "--exact", "--nocapture"])
        .env(CASE, &dir)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    println!("{stdout}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}");
    Ok(None)
}

/// A connection to the migrated store at `db`.
fn ready(db: &Path) -> Result<rusqlite::Connection> {
    match rannoch_store::open(db, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// The rows `_events` holds in the store in `dir`.
fn rows(dir: &Path) -> Result<i64> {
    let sql = "SELECT count(*) FROM _events";
    Ok(ready(&dir.join("store.db"))?.query_row(sql, [], |r| r.get(0))?)
}

/// The app: rannoch over its store, with its wired processors as its `asks`, and the queue.
struct App {
    rannoch: Rannoch<Ty, Value>,
    queue: Queue,
}

impl App {
    /// Starts the app over the store in `dir` as an app does: wires `registry` by its flow files,
    /// opens rannoch with the events crate's append and the wiring as its `asks`, and starts the
    /// queue on the wiring.
    fn start(dir: &Path, registry: Registry<Ty>) -> Result<Self> {
        let wired = Arc::new(Wired::<Ty, Value>::read(registry)?);
        let db = dir.join("store.db");
        let store = Arc::new(Store::new(db.clone(), rannoch_core::migrator()));
        if store.pending()? {
            store.apply()?;
        }
        let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(Arc::new(Events::new(ready(&db)?, signal))),
            asks: Some(Arc::clone(&wired) as Arc<dyn Ask<Ty, Value>>),
            settings: None,
        })?;
        let settings = rannoch_queue::Settings::new(Duration::from_millis(100));
        let queue = Queue::start(ready(&db)?, wake, rannoch.sender(), wired, settings);
        Ok(Self { rannoch, queue })
    }

    /// Shuts rannoch down and joins the queue: every event sent is then on disk.
    async fn stop(self) -> Result<()> {
        let Self { rannoch, queue } = self;
        tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        })
        .await??;
        Ok(())
    }
}

/// Starts the app over `dir` and runs an event of `read` first, so the store is shown live; the
/// app, and the rows `_events` holds once that event has its 2.
async fn live(dir: &Path, entered: &Entered) -> Result<(App, i64)> {
    let app = App::start(dir, registry(entered)?)?;
    app.rannoch.sender().send(Event {
        id: Uuid::nil(),
        source: None,
        ty: Ty(READ),
        data: json!({ "text": "hello" }),
        run_at: None,
        status: Status::Added,
    })?;
    let twos = "SELECT count(*) FROM _events WHERE status = 2";
    for _ in 0..400 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if ready(&dir.join("store.db"))?.query_row(twos, [], |r| r.get::<_, i64>(0))? == 1 {
            return Ok((app, rows(dir)?));
        }
    }
    Err("the event was not run within 20 s of the frozen clock".into())
}

/// The app asks a query of `ty` on `data` and waits for the reply; then, past every lane's
/// heartbeat, it stops, so every heap is written. The reply, and the rows `_events` holds then.
async fn ask(
    app: App,
    dir: &Path,
    ty: u16,
    data: Value,
) -> Result<(std::result::Result<Value, String>, i64)> {
    let reply = app.rannoch.sender().query(Ty(ty), data)?.await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    app.stop().await?;
    Ok((reply, rows(dir)?))
}

/// The scenario; it re-runs the toy's case `c3_1`.
#[tokio::test(start_paused = true)]
async fn an_app_reads_by_asking_and_waiting() -> Result<()> {
    let test = "an_app_reads_by_asking_and_waiting";
    let Some(dir) = child(test, READS, &[("one.json", ONE)])? else {
        return Ok(());
    };
    // Given an app with a query processor, and an event run first, so the store is live
    let asked = Entered::default();
    let (app, before) = live(&dir, &asked).await?;

    // When the app asks it a question and waits
    let (reply, after) = ask(app, &dir, NEAR, json!({ "text": "cat" })).await?;
    let entered = entered(&asked);
    println!("reply: {reply:?}; rows before {before}, after {after}; entered {entered:?}");

    // Then the app gets the answer
    assert_eq!(reply, Ok(json!({ "near": ["cats"] })));
    assert_eq!(entered, ["near"]);
    // And the record of events is unchanged
    assert_eq!((before, after), (3, 3));
    Ok(())
}

/// The toy's case `c3_4`.
#[tokio::test(start_paused = true)]
async fn c3_4_a_query_whose_data_does_not_fit_gets_serdes_message_and_its_processor_is_not_run()
-> Result<()> {
    let test =
        "c3_4_a_query_whose_data_does_not_fit_gets_serdes_message_and_its_processor_is_not_run";
    let Some(dir) = child(test, READS, &[("one.json", ONE)])? else {
        return Ok(());
    };
    let asked = Entered::default();
    let (app, before) = live(&dir, &asked).await?;

    let data = json!({ "txt": 1 });
    let serde = serde_json::from_value::<Text>(data.clone()).err();
    let serde = serde.ok_or("the data fits")?.to_string();
    let (reply, after) = ask(app, &dir, NEAR, data).await?;
    let entered = entered(&asked);
    println!(
        "reply: {reply:?}; serde: {serde:?}; rows before {before}, after {after}; entered {entered:?}"
    );

    assert_eq!(reply, Err(serde));
    assert_eq!((before, after), (3, 3));
    assert_eq!(entered, [] as [&str; 0]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_querys_processor_fails_and_the_app_gets_its_failure_as_the_reply() -> Result<()> {
    let test = "the_querys_processor_fails_and_the_app_gets_its_failure_as_the_reply";
    let Some(dir) = child(test, READS, &[("one.json", ONE)])? else {
        return Ok(());
    };
    let asked = Entered::default();
    let (app, before) = live(&dir, &asked).await?;

    let (reply, after) = ask(app, &dir, FAILS, json!({ "text": "cat" })).await?;
    let entered = entered(&asked);
    println!("reply: {reply:?}; rows before {before}, after {after}; entered {entered:?}");

    assert_eq!(reply, Err("nothing is near".to_owned()));
    assert_eq!(entered, ["fails"]);
    assert_eq!((before, after), (3, 3));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_query_processor_that_panics_has_failed_and_the_app_gets_the_panic_as_the_reply()
-> Result<()> {
    let test = "a_query_processor_that_panics_has_failed_and_the_app_gets_the_panic_as_the_reply";
    let Some(dir) = child(test, READS, &[("one.json", ONE)])? else {
        return Ok(());
    };
    let asked = Entered::default();
    let (app, before) = live(&dir, &asked).await?;

    let (reply, after) = ask(app, &dir, PANICS, json!({ "text": "cat" })).await?;
    let entered = entered(&asked);
    println!("reply: {reply:?}; rows before {before}, after {after}; entered {entered:?}");

    assert_eq!(reply, Err("the run panicked: boom".to_owned()));
    assert_eq!(entered, ["panics"]);
    assert_eq!((before, after), (3, 3));
    Ok(())
}

/// The toy's case `c3_2`.
#[tokio::test(start_paused = true)]
async fn c3_2_a_query_lane_listing_a_ty_whose_processor_is_not_a_query_is_refused_at_load()
-> Result<()> {
    let test = "c3_2_a_query_lane_listing_a_ty_whose_processor_is_not_a_query_is_refused_at_load";
    let lanes = "[lane.reads]\ntys = [30, 10]\nbypass = true\n";
    if child(test, lanes, &[("one.json", ONE)])?.is_none() {
        return Ok(());
    }
    let loaded = Wired::<Ty, Value>::read(registry(&Entered::default())?);
    let refused = loaded.err().ok_or("not refused at load")?;
    println!("load: Err({refused:?})");

    let why = "lane reads has bypass = true and lists ty 10, whose processor is not a query";
    assert_eq!(refused, Refused(vec![why.to_owned()]));
    Ok(())
}

/// Whether the settings `lanes` fail open: what open returned.
fn open(lanes: &str) -> std::result::Result<(), Error> {
    let opened = Rannoch::<Ty, Value>::open(Config::default()).map(|_| ());
    println!("{lanes:?}: open returned {opened:?}");
    opened
}

/// The toy's case `c3_3`, the default lane.
#[tokio::test(start_paused = true)]
async fn c3_3_the_default_lane_marked_as_a_query_lane_fails_open() -> Result<()> {
    let test = "c3_3_the_default_lane_marked_as_a_query_lane_fails_open";
    let lanes = "[lane.default]\nbypass = true\n";
    if child(test, lanes, &[("one.json", ONE)])?.is_none() {
        return Ok(());
    }
    assert_eq!(open(lanes), Err(Error::Config));
    Ok(())
}

/// The toy's `bypass_on_the_scheduled_lane.rs`.
#[tokio::test(start_paused = true)]
async fn c3_3_the_scheduled_lane_marked_as_a_query_lane_fails_open() -> Result<()> {
    let test = "c3_3_the_scheduled_lane_marked_as_a_query_lane_fails_open";
    let lanes = "[lane.scheduled]\nbypass = true\n";
    if child(test, lanes, &[("one.json", ONE)])?.is_none() {
        return Ok(());
    }
    assert_eq!(open(lanes), Err(Error::Config));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lane_whose_settings_still_have_an_events_key_fails_open_with_config() -> Result<()> {
    let test = "a_lane_whose_settings_still_have_an_events_key_fails_open_with_config";
    let lanes = "[lane.reads]\ntys = [30]\nevents = false\n";
    if child(test, lanes, &[("one.json", ONE)])?.is_none() {
        return Ok(());
    }
    assert_eq!(open(lanes), Err(Error::Config));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_querys_flow_with_a_next_or_an_if_is_refused_at_start() -> Result<()> {
    let test = "a_querys_flow_with_a_next_or_an_if_is_refused_at_start";
    // A query that follows a step, and a query whose own step has a next list with an if.
    let follows = r#"{ "name": "asks", "steps": [ { "do": "read", "next": "near" } ] }"#;
    let branches = r#"{ "name": "branch", "steps": [ { "do": "fails", "next": [
      { "if": { "ok": true }, "next": "read" },
      { "next": "read" }
    ] } ] }"#;
    let flows = [("asks.json", follows), ("branch.json", branches)];
    if child(test, READS, &flows)?.is_none() {
        return Ok(());
    }
    let loaded = Wired::<Ty, Value>::read(registry(&Entered::default())?);
    let refused = loaded.err().ok_or("not refused at start")?;
    println!("start: Err({refused:?})");

    let why = |flow: &str, name: &str| {
        format!("flow {flow}: {name} is a query, and a query's flow has no next and no if")
    };
    assert_eq!(
        refused,
        Refused(vec![why("asks", "near"), why("branch", "fails")])
    );
    Ok(())
}
