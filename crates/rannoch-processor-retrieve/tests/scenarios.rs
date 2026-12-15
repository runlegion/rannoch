//! FR-RANNOCH-122's scenario from `tests/features/lib.feature` (`@criterion-FR-RANNOCH-122-c1`).
//! The store is the app's database through the real store, events from the app's forgr
//! factory, handed over by the real queue to the processors the app registered and wired with a
//! flow file; the app's source is a stub behind `Source`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::forgr::_events;
use rannoch_core::{Append, Config, Rannoch, clock};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Registry};
use rannoch_processor_retrieve::{Retrieve, Source};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The test app's stub source: answers with the event's `user` as its email.
struct Stub;
impl Source for Stub {
    fn get(&self, input: &Map<String, Value>) -> std::result::Result<Map<String, Value>, String> {
        let email = input.get("user").cloned().unwrap_or_default();
        Ok([("email".to_owned(), email)].into_iter().collect())
    }
}

/// What the source is given: any user.
#[derive(Serialize, Deserialize)]
struct User {
    user: Value,
}

/// What the source gives: an email, as a string.
#[derive(Serialize, Deserialize)]
struct Email {
    email: String,
}

/// The processor that follows the lookup: it gives back the email it is given.
struct Found;
impl Processor for Found {
    type Input = Email;
    type Output = Email;
    fn up(&self, input: Email, _: Uuid) -> std::result::Result<Email, String> {
        Ok(input)
    }
    fn down(&self, _: Email, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// The app's flow file: the lookup, then found.
const FLOW: &str = r#"{ "name": "lookup", "steps": [
  { "do": "lookup", "next": "found" },
  { "do": "found" }
] }"#;

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// Waits up to five seconds of the clock's time for `done`.
async fn until(done: impl Fn() -> bool) -> bool {
    let start = clock::elapsed();
    while start.elapsed() < Duration::from_secs(5) {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    done()
}

/// The app's store, rannoch, and the queue handing events to its processors.
struct App(
    PathBuf,
    tokio::sync::mpsc::UnboundedSender<()>,
    Rannoch<u16, Value>,
    Queue,
);

/// A fresh store for the app, with every migration applied by opening rannoch once; and the
/// app's settings loaded, naming the folder its flow file is in.
async fn migrated() -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("retrieve");
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let flows = dir.join("flows");
    fs::create_dir_all(&flows)?;
    fs::write(flows.join("lookup.json"), FLOW)?;
    let settings = dir.join("app.toml");
    fs::write(&settings, format!("[flow]\ndir = '{}'\n", flows.display()))?;
    rannoch_settings::load(&settings)?;
    let path = dir.join("store.db");
    let store = Some(Arc::new(Store::new(path.clone(), rannoch_core::migrator())) as _);
    let rannoch = Rannoch::<u16, Value>::open(Config {
        store,
        ..Config::default()
    })?;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    Ok(path)
}

impl App {
    fn start(path: PathBuf, wired: Wired<u16, Value>) -> Result<Self> {
        let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
        let config = || Config::<u16, Value> {
            store: Some(store.clone()),
            ..Config::default()
        };
        let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
        let append = Arc::new(Events::new(ready(&path)?, signal.clone()));
        let append = Some(append as Arc<dyn Append<u16, Value>>);
        let rannoch = Rannoch::open(Config { append, ..config() })?;
        let settings = Settings {
            attempts: 1,
            ..Settings::new(Duration::from_millis(100))
        };
        let (conn, sender, flows) = (ready(&path)?, rannoch.sender(), Arc::new(wired));
        let queue = Queue::start(conn, wake, sender, flows, settings);
        Ok(Self(path, signal, rannoch, queue))
    }

    /// An event of ty 10 with `data` from the app's forgr factory, and the queue signalled.
    fn hand(&self, data: &Value) -> Result<Uuid> {
        let id = clock::new_id();
        let row = _events::factory().id(id.to_string()).ty(10);
        row.data(data.to_string())
            .status(0)
            .insert(&ready(&self.0)?)?;
        self.1.send(())?;
        Ok(id)
    }

    /// The (status, data) of the rows whose source is `id`, in order.
    fn about(&self, id: Uuid) -> Vec<(i64, Value)> {
        let sql = "SELECT status, data FROM _events WHERE source = ?1 ORDER BY id";
        let rows = ready(&self.0).ok().map(|c| {
            let row = |r: &rusqlite::Row| Ok((r.get(0)?, r.get::<_, String>(1)?));
            c.prepare(sql)?.query_map([id.to_string()], row)?.collect()
        });
        let rows: Vec<(i64, String)> = rows.and_then(rusqlite::Result::ok).unwrap_or_default();
        let parse = |d: &str| serde_json::from_str(d).unwrap_or(Value::Null);
        rows.into_iter().map(|(s, d)| (s, parse(&d))).collect()
    }

    /// Shuts rannoch down and joins the queue; both block, so they run through `spawn_blocking`.
    async fn stop(self) {
        let Self(_, signal, rannoch, queue) = self;
        drop(signal);
        let joined = tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        });
        assert_eq!(joined.await.ok(), Some(Ok(())));
    }
}

#[tokio::test(start_paused = true)]
async fn a_flow_step_queries_an_outside_source_the_app_reaches_through_the_retrieve_trait() {
    // Given a test app that implements the retrieve trait with a stub source, declaring that
    // it gives email as a string
    let retrieve = Retrieve::<User, Email>::new(Arc::new(Stub));

    // And an app built with a flow whose step queries that source
    let path = migrated().await.unwrap();
    let mut registry = Registry::<u16>::default();
    registry.register("lookup", 10, retrieve).unwrap();
    registry.register("found", 11, Found).unwrap();
    let wired = Wired::read(registry).unwrap();

    let app = App::start(path, wired).unwrap();

    // When the queue hands rannoch-processor an event the stub answers with an email string
    let found = app.hand(&json!({ "user": "sam@example.com" })).unwrap();

    // Then the step's next carries the email on
    assert!(until(|| app.about(found).iter().any(|r| r.0 == 2)).await);
    let sent = app.about(found);
    let nexts: Vec<&(i64, Value)> = sent.iter().filter(|r| r.0 == 0).collect();
    assert_eq!(nexts, [&(0, json!({ "email": "sam@example.com" }))]);

    // When the stub answers an event with email 7
    let wrong = app.hand(&json!({ "user": 7 })).unwrap();

    // Then the step sends a -1 whose data is serde's message, and no next; its one attempt used,
    // the step has ended for good, and its down's event takes it back (FR-RANNOCH-147)
    assert!(until(|| app.about(wrong).iter().any(|r| r.0 == -1)).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sent = app.about(wrong);
    let said = json!("invalid type: integer `7`, expected a string");
    let down = (0, json!({ "down": { "user": 7 } }));
    assert_eq!(sent, [(1, json!("taken")), (-1, said), down]);
    app.stop().await;
}
