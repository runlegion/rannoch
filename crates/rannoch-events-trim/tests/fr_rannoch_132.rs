//! The trim half of FR-RANNOCH-132's scenario, from `tests/features/fr_rannoch_132.feature`.
//! Rannoch runs over the app's database through the real store, its append rannoch-events'
//! wrapped in `Trimmed`, with its lanes from a settings file. This binary holds one test, so the
//! settings and the one store, both held for the life of the process, are this test's. It runs
//! with the clock frozen, and calls the blocking shutdown through `tokio::task::spawn_blocking`.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage, clock};
use rannoch_events::{Events, Writes};
use rannoch_events_trim::Trimmed;
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The ty of the events in lane 'private'.
const PRIVATE: u16 = 12;
/// The ty of the events in lane 'open'.
const OPEN: u16 = 13;

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// Waits up to five seconds on the clock for `done`.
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

/// The ids and statuses in `_events` of the events of ty `ty`, in id order.
fn stored(path: &Path, ty: u16) -> Result<Vec<(Uuid, i64)>> {
    let conn = ready(path)?;
    let sql = "SELECT id, status FROM _events WHERE ty = ?1 ORDER BY id";
    let mut select = conn.prepare(sql)?;
    let rows = select.query_map([ty], |r| Ok((r.get::<_, String>(0)?, r.get(1)?)))?;
    let mut stored = Vec::new();
    for row in rows {
        let (id, status) = row?;
        stored.push((id.parse()?, status));
    }
    Ok(stored)
}

/// The number of events of ty `ty` in `_events`.
fn count(path: &Path, ty: u16) -> usize {
    stored(path, ty).map_or(0, |rows| rows.len())
}

#[tokio::test(start_paused = true)]
async fn a_private_lane_keeps_nothing_in_the_log_and_trims_behind_itself() -> Result<()> {
    // Given a lane 'private' with trim on, and a lane 'open' with no trim setting
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("events-trim-lanes");
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let settings = dir.join("app.toml");
    fs::write(
        &settings,
        format!(
            "[lane.private]\ntys = [{PRIVATE}]\nevents_trim = true\n\n\
             [lane.open]\ntys = [{OPEN}]\n"
        ),
    )?;
    rannoch_settings::load(&settings)?;
    let path = dir.join("store.db");
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    store.apply()?;
    ready(&path)?.execute("CREATE TABLE notes (lane TEXT PRIMARY KEY)", [])?;
    let writes = Writes::default();
    let (signal, _wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal).with_writes(Arc::clone(&writes));
    let rannoch = Rannoch::<u16, Value>::open(Config {
        store: Some(store),
        append: Some(Arc::new(Trimmed::new(events)) as Arc<dyn Append<u16, Value>>),
        ..Config::default()
    })?;

    // When events run in both lanes: each its 0, then its 1, then its 2 with a row in notes
    let sender = rannoch.sender();
    let event = |ty, source, status| Event {
        id: clock::new_id(),
        source,
        ty,
        data: json!({}),
        run_at: None,
        status,
    };
    for ty in [PRIVATE, OPEN] {
        sender.send(event(ty, None, Status::Added))?;
    }
    assert!(until(|| count(&path, PRIVATE) == 1 && count(&path, OPEN) == 1).await);
    let (private, open) = (stored(&path, PRIVATE)?[0].0, stored(&path, OPEN)?[0].0);
    for (ty, id) in [(PRIVATE, private), (OPEN, open)] {
        sender.send(event(ty, Some(id), Status::InProgress))?;
    }
    assert!(until(|| count(&path, PRIVATE) == 2 && count(&path, OPEN) == 2).await);

    // Then nothing is gone before its 2
    let statuses =
        |ty| -> Result<Vec<i64>> { Ok(stored(&path, ty)?.into_iter().map(|(_, s)| s).collect()) };
    assert_eq!(statuses(PRIVATE)?, [0, 1]);

    for (ty, id, lane) in [(PRIVATE, private, "private"), (OPEN, open, "open")] {
        let row = json!({ "store": { "table": "notes", "row": { "lane": lane } } });
        writes.lock().map_err(|_| "poisoned")?.insert(id, vec![row.into()]);
        sender.send(event(ty, Some(id), Status::Processed))?;
    }
    let done = || count(&path, PRIVATE) == 0 && count(&path, OPEN) == 3;
    assert!(until(done).await, "private: {:?}", stored(&path, PRIVATE));
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;

    // Then 'private' events are gone from _events once their rows are durable, and 'open'
    // events, trim off, are all kept
    assert_eq!(stored(&path, PRIVATE)?, []);
    assert_eq!(statuses(OPEN)?, [0, 1, 2]);
    let conn = ready(&path)?;
    let mut select = conn.prepare("SELECT lane FROM notes ORDER BY lane")?;
    let notes = select.query_map([], |r| r.get::<_, String>(0))?;
    let notes: Vec<String> = notes.collect::<std::result::Result<_, _>>()?;
    assert_eq!(notes, ["open", "private"]);
    Ok(())
}
