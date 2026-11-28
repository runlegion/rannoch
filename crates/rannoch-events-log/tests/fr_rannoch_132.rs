//! The log half of FR-RANNOCH-132's scenario, from `tests/features/fr_rannoch_132.feature`.
//! Rannoch runs over the app's database through the real store, its append rannoch-events'
//! wrapped in the log, with its lanes from a settings file. This binary holds one test, so the
//! settings, held for the life of the process, are this test's. It runs with the clock frozen,
//! and calls the blocking shutdown through `tokio::task::spawn_blocking`.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage, clock};
use rannoch_events::Events;
use rannoch_events_log::Log;
use rannoch_store::{Opened, Store};
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The ty of the events in lane 'private'.
const PRIVATE: u16 = 12;
/// The ty of the events in lane 'open'.
const OPEN: u16 = 13;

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

/// The ids in `_events` of the events of ty `ty`.
fn stored(path: &Path, ty: u16) -> Result<BTreeSet<String>> {
    let conn = match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => conn,
        Opened::Pending(p) => return Err(format!("pending: {p:?}").into()),
    };
    let mut select = conn.prepare("SELECT id FROM _events WHERE ty = ?1")?;
    let ids = select.query_map([ty], |r| r.get::<_, String>(0))?;
    Ok(ids.collect::<std::result::Result<_, _>>()?)
}

/// The ids of the events in the log file at `path`.
fn logged(path: &Path) -> Result<BTreeSet<String>> {
    let text = fs::read_to_string(path)?;
    let mut ids = BTreeSet::new();
    for line in text.lines() {
        let line: Value = serde_json::from_str(line)?;
        ids.insert(line["id"].as_str().unwrap_or_default().to_owned());
    }
    Ok(ids)
}

#[tokio::test(start_paused = true)]
async fn a_private_lane_keeps_nothing_in_the_log_and_trims_behind_itself() -> Result<()> {
    // Given a lane 'private' with the events log off, and a lane 'open' with the log on
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("events-log-lanes");
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let settings = dir.join("app.toml");
    fs::write(
        &settings,
        format!(
            "[lane.private]\ntys = [{PRIVATE}]\nevents_log = false\n\n\
             [lane.open]\ntys = [{OPEN}]\n"
        ),
    )?;
    rannoch_settings::load(&settings)?;
    let path = dir.join("store.db");
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    store.apply()?;
    let conn = match rannoch_store::open(&path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => conn,
        Opened::Pending(p) => return Err(format!("pending: {p:?}").into()),
    };
    let file = dir.join("events.log");
    let (signal, _wake) = tokio::sync::mpsc::unbounded_channel();
    let log = Log::new(Events::new(conn, signal), file.clone());
    let rannoch = Rannoch::<u16, Value>::open(Config {
        store: Some(store),
        append: Some(Arc::new(log) as Arc<dyn Append<u16, Value>>),
        ..Config::default()
    })?;

    // When events run in both lanes
    let sender = rannoch.sender();
    let event = |ty| Event {
        id: clock::new_id(),
        source: None,
        ty,
        data: json!({}),
        run_at: None,
        status: Status::Added,
    };
    for ty in [PRIVATE, OPEN, PRIVATE, OPEN] {
        sender.send(event(ty))?;
    }
    let written = || {
        let count = |ty| stored(&path, ty).map_or(0, |ids| ids.len());
        count(PRIVATE) == 2 && count(OPEN) == 2
    };
    assert!(until(written).await);
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;

    // Then only 'open' events are in the log file
    let open = stored(&path, OPEN)?;
    assert_eq!(logged(&file)?, open);
    assert!(stored(&path, PRIVATE)?.is_disjoint(&logged(&file)?));
    Ok(())
}
