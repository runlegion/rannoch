//! The second scenario of `fr_rannoch_131.feature`, in a test binary of its own so its frozen
//! clock is the only one in its process: `clock::new_id` never goes back within a process, so
//! another frozen clock standing later would carry its time into the ids this test makes.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::SignedDuration;
use rannoch_core::{Append, Config, Error, Event, Rannoch, Status, clock};
use uuid::Uuid;

/// Shuts `rannoch` down from async code: shutdown blocks, so it runs through `spawn_blocking`.
async fn shutdown<D: Send + 'static>(rannoch: Rannoch<u8, D>) {
    if let Err(e) = tokio::task::spawn_blocking(move || rannoch.shutdown()).await {
        panic!("shutdown did not return: {e}");
    }
}

fn event() -> Event<u8, String> {
    Event {
        id: Uuid::nil(),
        source: None,
        ty: 0,
        data: String::new(),
        run_at: None,
        status: Status::Added,
    }
}

/// An append keeping the `ty` and id of every event handed to it.
#[derive(Debug, Default)]
struct Ids(Mutex<Vec<(u8, Uuid)>>);

impl Append<u8, String> for Ids {
    fn append(
        &self,
        batch: &[Event<u8, String>],
    ) -> std::result::Result<Vec<Event<u8, String>>, Error> {
        let mut kept = self.0.lock().map_err(|_| Error::Store)?;
        kept.extend(batch.iter().map(|e| (e.ty, e.id)));
        Ok(Vec::new())
    }
}

/// The time inside a `UUIDv7`, in milliseconds since the Unix epoch.
fn id_millis(id: Uuid) -> i64 {
    let Some(timestamp) = id.get_timestamp() else {
        panic!("{id} carries no time");
    };
    let (seconds, nanos) = timestamp.to_unix();
    i64::try_from(seconds).unwrap_or(i64::MAX / 1_000) * 1_000 + i64::from(nanos / 1_000_000)
}

#[tokio::test(start_paused = true)]
async fn advancing_the_clock_moves_time_exactly_and_wakes_the_waits_it_passes() {
    // Given a frozen clock, and two waits with deadlines 50 ms and 200 ms from now: a lane at
    // 50 ms for ty 1 and the default lane at 200 ms, each holding one event. This test is the
    // only one in its binary, so its open is the one that loads the settings.
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("clock_advance");
    std::fs::create_dir_all(&dir).unwrap();
    let settings = dir.join("app.toml");
    let lanes = "[lane.default]\nheartbeat_ms = 200\n[lane.short]\ntys = [1]\nheartbeat_ms = 50\n";
    std::fs::write(&settings, lanes).unwrap();
    let ids = Arc::new(Ids::default());
    let rannoch = Rannoch::open(Config {
        append: Some(ids.clone() as Arc<dyn Append<u8, String>>),
        settings: Some(settings),
        ..Config::default()
    })
    .unwrap();
    rannoch.sender().send(Event { ty: 1, ..event() }).unwrap();
    rannoch.sender().send(event()).unwrap();
    // The lanes' tasks start their waits once they first run.
    tokio::task::yield_now().await;
    let (wall, elapsed, id) = (clock::now(), clock::elapsed(), clock::new_id());

    // When the test advances the clock by 100 ms
    tokio::time::advance(Duration::from_millis(100)).await;
    // The wait the advance passed wakes its task; the yield lets that task run.
    tokio::task::yield_now().await;

    // Then the wall time, the elapsed time and a new id's time have each moved by exactly
    // 100 ms, the 50 ms wait has woken and the 200 ms wait has not
    assert_eq!(
        clock::now().duration_since(wall),
        SignedDuration::from_millis(100)
    );
    assert_eq!(clock::elapsed() - elapsed, Duration::from_millis(100));
    assert_eq!(id_millis(clock::new_id()) - id_millis(id), 100);
    let handed: Vec<u8> = ids.0.lock().unwrap().iter().map(|(ty, _)| *ty).collect();
    assert_eq!(handed, [1]);
    shutdown(rannoch).await;
}
