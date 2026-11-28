//! A trimmed event's lane is its own: an event with a `run_at` is in the scheduled lane, so the
//! scheduled lane's trim setting decides it, not its ty's lane's. A trimmed lane deletes every
//! attempt of a chain once its last attempt has its 2, and keeps a chain that ends in a -1. The settings and the one store
//! are held for the life of the process, so each test re-runs this test binary as a child process
//! that loads its settings and runs the test alone; the parent checks that the child ran it and
//! passed. Each runs with the clock frozen, and calls the blocking shutdown through
//! `tokio::task::spawn_blocking`.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use std::{env, fs};

use rannoch_core::{Append, Config, Event, Rannoch, Status, Storage, clock};
use rannoch_events::Events;
use rannoch_events_trim::Trimmed;
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Set in the child process, which runs the test's body.
const CHILD: &str = "RANNOCH_EVENTS_TRIM_CHILD";

/// The ty of the scheduled event.
const TY: u16 = 12;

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

/// The statuses in `_events` of the events of ty [`TY`], in id order.
fn statuses(path: &Path) -> Result<Vec<i64>> {
    let conn = ready(path)?;
    let mut select = conn.prepare("SELECT status FROM _events WHERE ty = ?1 ORDER BY id")?;
    let rows = select.query_map([TY], |r| r.get(0))?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

/// Runs `test` alone in a child process of this test binary, with `DIR` set to a fresh
/// directory holding `settings` as `app.toml`, and checks it passed.
fn child(test: &str, settings: &str) -> Result<()> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("events-trim-trimmed")
        .join(test);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("app.toml"), settings)?;
    let output = Command::new(env::current_exe()?)
        .args([test, "--exact", "--nocapture"])
        .env(CHILD, "1")
        .env("DIR", &dir)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(stdout.contains("1 passed"), "{stdout}");
    Ok(())
}

/// Opens rannoch over a fresh store in `DIR` with its settings and runs a chain of ty [`TY`]
/// attempts: for each, its 0, whose source is the attempt before it and which has a `run_at`
/// when `scheduled` is set and it is the first, then each of its `statuses` in turn. Waits for
/// the statuses in `_events` to be `want`, and returns those left after shutdown.
async fn run(chain: &[&[Status]], scheduled: bool, want: &[i64]) -> Result<Vec<i64>> {
    let dir = PathBuf::from(env::var("DIR")?);
    rannoch_settings::load(&dir.join("app.toml"))?;
    let path = dir.join("store.db");
    let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
    store.apply()?;
    let (signal, _wake) = tokio::sync::mpsc::unbounded_channel();
    let events = Events::new(ready(&path)?, signal);
    let rannoch = Rannoch::<u16, Value>::open(Config {
        store: Some(store),
        append: Some(Arc::new(Trimmed::new(events)) as Arc<dyn Append<u16, Value>>),
        ..Config::default()
    })?;
    let sender = rannoch.sender();
    let event = |source, run_at, status| Event {
        id: clock::new_id(),
        source,
        ty: TY,
        data: json!({}),
        run_at,
        status,
    };
    let (mut source, mut sent) = (None, 0);
    for (n, statuses_of) in chain.iter().enumerate() {
        // The broker puts an event with a run_at in the scheduled lane.
        let run_at = (scheduled && n == 0).then(clock::now);
        sender.send(event(source, run_at, Status::Added))?;
        sent += 1;
        assert!(until(|| statuses(&path).is_ok_and(|s| s.len() == sent)).await);
        let newest = "SELECT id FROM _events WHERE status = 0 ORDER BY id DESC LIMIT 1";
        let id = ready(&path)?.query_row(newest, [], |r| r.get::<_, String>(0))?;
        source = Some(id.parse()?);
        for &status in *statuses_of {
            sender.send(event(source, None, status))?;
            sent += 1;
            if status != Status::Processed {
                assert!(until(|| statuses(&path).is_ok_and(|s| s.len() == sent)).await);
            }
        }
    }
    // Shutdown returns once every lane's hand-over, and the trim after it, has returned.
    until(|| statuses(&path).is_ok_and(|s| s == want)).await;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    statuses(&path)
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_lane_with_trim_on_deletes_its_event_whose_ty_lane_has_trim_off() -> Result<()>
{
    if env::var(CHILD).is_ok() {
        // Given [lane.scheduled] with trim on, and ty 12's lane with no trim setting
        // When a ty 12 event with a run_at runs to its 2
        // Then the event, its 1 and its 2 are gone from _events
        assert_eq!(
            run(&[&[Status::InProgress, Status::Processed]], true, &[]).await?,
            Vec::<i64>::new()
        );
        return Ok(());
    }
    child(
        "a_scheduled_lane_with_trim_on_deletes_its_event_whose_ty_lane_has_trim_off",
        "[lane.scheduled]\nevents_trim = true\n\n[lane.items]\ntys = [12]\n",
    )
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_event_is_kept_when_its_ty_lane_has_trim_on_and_the_scheduled_lane_off()
-> Result<()> {
    if env::var(CHILD).is_ok() {
        // Given ty 12's lane 'private' with trim on, and no trim setting for the scheduled lane
        // When a ty 12 event with a run_at runs to its 2
        // Then the event, its 1 and its 2 are all kept
        assert_eq!(
            run(
                &[&[Status::InProgress, Status::Processed]],
                true,
                &[0, 1, 2]
            )
            .await?,
            [0, 1, 2]
        );
        return Ok(());
    }
    child(
        "a_scheduled_event_is_kept_when_its_ty_lane_has_trim_on_and_the_scheduled_lane_off",
        "[lane.private]\ntys = [12]\nevents_trim = true\n",
    )
}

#[tokio::test(start_paused = true)]
async fn a_trimmed_lane_deletes_every_attempt_of_a_chain_once_its_retry_has_its_2() -> Result<()> {
    if env::var(CHILD).is_ok() {
        // Given ty 12's lane 'private' with trim on
        // When an event fails once, with its 1 and -1, and its retry runs to its 2
        // Then both attempts and all their status rows are gone from _events
        let chain: &[&[Status]] = &[
            &[Status::InProgress, Status::Binned],
            &[Status::InProgress, Status::Processed],
        ];
        assert_eq!(run(chain, false, &[]).await?, Vec::<i64>::new());
        return Ok(());
    }
    child(
        "a_trimmed_lane_deletes_every_attempt_of_a_chain_once_its_retry_has_its_2",
        "[lane.private]\ntys = [12]\nevents_trim = true\n",
    )
}

#[tokio::test(start_paused = true)]
async fn a_trimmed_lane_keeps_a_chain_that_ends_in_a_minus_1() -> Result<()> {
    if env::var(CHILD).is_ok() {
        // Given ty 12's lane 'private' with trim on
        // When an event fails, and its retry fails too, each with its 1 and -1
        // Then both attempts and all their status rows are kept
        let chain: &[&[Status]] = &[
            &[Status::InProgress, Status::Binned],
            &[Status::InProgress, Status::Binned],
        ];
        let kept = [0, 1, -1, 0, 1, -1];
        assert_eq!(run(chain, false, &kept).await?, kept);
        return Ok(());
    }
    child(
        "a_trimmed_lane_keeps_a_chain_that_ends_in_a_minus_1",
        "[lane.private]\ntys = [12]\nevents_trim = true\n",
    )
}
