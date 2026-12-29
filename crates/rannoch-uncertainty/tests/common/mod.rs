//! What this crate's test binaries share: an app on rannoch that adds this crate, over the real
//! store and queue, its settings and flow files, and reads of `_events`.
#![allow(dead_code, reason = "each test binary uses its own part")]

pub(crate) mod door;
pub(crate) mod kept;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rannoch_core::clock::new_id;
use rannoch_core::{Ask, Config, Event, Rannoch, Sender, Status, Storage};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::Registry;
use rannoch_queue::Queue;
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::Value;
use uuid::Uuid;

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The numbers of the app's queries: each kind's `ask`, 4, 24, 34 and 44, and what is overdue, 5.
const READS: &str = "[lane.reads]\ntys = [4, 5, 24, 34, 44]\nbypass = true\n";

/// The migrations of an app that adds this crate: its `build.rs` gathers them from each crate with
/// tables, as `docs/app-crates.md` says.
pub(crate) fn migrator() -> Result<migratr::Migrator> {
    let mut sources = Vec::new();
    for dir in [
        rannoch_events::MIGRATIONS_DIR,
        rannoch_uncertainty::MIGRATIONS_DIR,
    ] {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let name = path.file_name().ok_or("a migration has no name")?;
            let name = name.to_string_lossy().into_owned();
            sources.push((name, fs::read_to_string(&path)?));
        }
    }
    let sources: Vec<(&str, &str)> = sources
        .iter()
        .map(|(name, body)| (name.as_str(), body.as_str()))
        .collect();
    Ok(migratr::Migrator::from_validated(&sources))
}

/// This test binary's folder.
fn home() -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("rannoch-uncertainty")
        .join(env!("CARGO_CRATE_NAME"))
}

/// Writes this binary's settings file and loads it, once a process: the settings are loaded once
/// for the life of the process.
fn settings() -> Result<()> {
    static LOADED: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let loaded = LOADED.get_or_init(|| {
        let home = home();
        drop(fs::remove_dir_all(&home));
        let flows = home.join("flows");
        fs::create_dir_all(&flows).map_err(|e| e.to_string())?;
        let path = home.join("app.toml");
        let text = format!("[flow]\ndir = '{}'\n\n{READS}", flows.display());
        fs::write(&path, text).map_err(|e| e.to_string())?;
        rannoch_settings::load(&path).map_err(|e| e.to_string())
    });
    Ok(loaded.clone()?)
}

/// One test at a time in a binary: the process has one store and one flows folder.
pub(crate) async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// An app before it starts: its flow files on disk, and its store open with every migration
/// applied, which is when it registers its kinds.
pub(crate) struct World {
    db: PathBuf,
    store: Arc<Store>,
}

impl World {
    /// Loads the settings, puts exactly `flows` in the flows folder, and opens a new store.
    pub(crate) fn new(name: &str, flows: &[(&str, &str)]) -> Result<Self> {
        settings()?;
        let folder = home().join("flows");
        for entry in fs::read_dir(&folder)? {
            fs::remove_file(entry?.path())?;
        }
        for (file, json) in flows {
            fs::write(folder.join(file), json)?;
        }
        let dir = home().join("db").join(format!("{name}-{}", new_id()));
        fs::create_dir_all(&dir)?;
        let db = dir.join("store.db");
        let store = Arc::new(Store::new(db.clone(), migrator()?));
        if store.pending()? {
            store.apply()?;
        }
        Ok(Self { db, store })
    }

    /// The same app, starting again over the store it had: a process has one store at a time.
    pub(crate) fn again(&self) -> Result<Self> {
        let store = Arc::new(Store::new(self.db.clone(), migrator()?));
        let db = self.db.clone();
        Ok(Self { db, store })
    }

    /// A machine that keeps what this one keeps, for now.
    pub(crate) fn copy(&self) -> Result<Self> {
        let db = self.db.with_file_name(format!("{}.db", new_id()));
        let conn = self.connection()?;
        conn.execute("VACUUM INTO ?1", [db.to_string_lossy()])?;
        let store = Arc::new(Store::new(db.clone(), migrator()?));
        Ok(Self { db, store })
    }

    /// Brings to this machine each row of this crate's that `from` has and it has not, but for
    /// what is about one machine, as an app that joins machines does.
    pub(crate) fn bring(&self, from: &Self) -> Result<()> {
        let conn = self.connection()?;
        conn.execute("ATTACH ?1 AS other", [from.db.to_string_lossy()])?;
        for table in [
            "_uncertainty_predicted",
            "_uncertainty_seen",
            "_uncertainty_alike",
        ] {
            let sql = format!(
                "INSERT INTO main.{table} SELECT * FROM other.{table} WHERE true ON CONFLICT DO NOTHING"
            );
            conn.execute(&sql, [])?;
        }
        Ok(())
    }

    /// Waits until every event has run to a result, or has failed for good and been taken back.
    pub(crate) async fn settle(&self) -> Result<()> {
        let sql = "SELECT count(*) FROM _events e WHERE status = 0 AND NOT EXISTS
            (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))";
        let mut quiet = 0;
        for _ in 0..4000 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let left: i64 = self.connection()?.query_row(sql, [], |r| r.get(0))?;
            quiet = if left == 0 { quiet + 1 } else { 0 };
            if quiet == 3 {
                return Ok(());
            }
        }
        Err("the app did not settle within 200 s of the frozen clock".into())
    }

    /// A connection to the app's store.
    pub(crate) fn connection(&self) -> Result<Connection> {
        match rannoch_store::open(&self.db, &migrator()?)? {
            Opened::Ready(conn) => Ok(conn),
            Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
        }
    }

    /// Starts the app: wires `registry` by its flow files, opens rannoch and starts the queue.
    pub(crate) fn start(&self, registry: Registry<u16>) -> Result<App> {
        let wired = Arc::new(Wired::<u16, Value>::read(registry)?);
        let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
        let events = Events::new(self.connection()?, signal);
        let store: Arc<dyn Storage> = Arc::clone(&self.store) as _;
        let rannoch = Rannoch::open(Config {
            store: Some(store),
            append: Some(Arc::new(events)),
            asks: Some(Arc::clone(&wired) as Arc<dyn Ask<u16, Value>>),
            settings: None,
        })?;
        let queue = rannoch_queue::Settings {
            attempts: 3,
            ..rannoch_queue::Settings::new(Duration::from_millis(100))
        };
        let queue = Queue::start(self.connection()?, wake, rannoch.sender(), wired, queue);
        Ok(App { rannoch, queue })
    }

    /// Every row of `_events` whose `ty` is `ty`, in id order: its id, status and data.
    pub(crate) fn events(&self, ty: u16) -> Result<Vec<(Uuid, i64, Value)>> {
        let conn = self.connection()?;
        let sql = "SELECT id, status, data FROM _events WHERE ty = ?1 ORDER BY id";
        let mut select = conn.prepare(sql)?;
        let rows = select.query_map([ty], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        let mut events = Vec::new();
        for row in rows {
            let (id, status, data) = row?;
            events.push((id.parse()?, status, serde_json::from_str(&data)?));
        }
        Ok(events)
    }

    /// Waits until `times` events of `ty` have each run to a result.
    pub(crate) async fn until_done(&self, ty: u16, times: usize) -> Result<()> {
        for _ in 0..4000 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let done = self.events(ty)?.iter().filter(|e| e.1 == 2).count();
            if done >= times {
                return Ok(());
            }
        }
        Err(format!("{ty} was not done {times} times within 200 s of the frozen clock").into())
    }
}

/// The app, running.
pub(crate) struct App {
    rannoch: Rannoch<u16, Value>,
    queue: Queue,
}

impl App {
    /// What the app sends events with.
    pub(crate) fn sender(&self) -> Sender<u16, Value> {
        self.rannoch.sender()
    }

    /// The app sends an event of `ty` with `data`.
    pub(crate) fn send(&self, ty: u16, data: Value) -> Result<()> {
        send(&self.sender(), ty, data, None)
    }

    /// The app asks the query `ty`, and waits for the answer.
    pub(crate) async fn ask(&self, ty: u16, data: Value) -> Result<Value> {
        Ok(self.sender().query(ty, data)?.await??)
    }

    /// Shuts rannoch down and joins the queue.
    pub(crate) async fn stop(self) -> Result<()> {
        let Self { rannoch, queue } = self;
        tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join()
        })
        .await??;
        Ok(())
    }
}

/// Sends an event with no source, to run after `later` when it is given.
pub(crate) fn send(
    sender: &Sender<u16, Value>,
    ty: u16,
    data: Value,
    later: Option<Duration>,
) -> Result<()> {
    let run_at = match later {
        Some(later) => Some(rannoch_core::clock::now().checked_add(later)?),
        None => None,
    };
    sender.send(Event {
        id: Uuid::nil(),
        source: None,
        ty,
        data,
        run_at,
        status: Status::Added,
    })?;
    Ok(())
}
