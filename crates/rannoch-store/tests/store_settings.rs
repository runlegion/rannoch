//! #154's first scenario, `@criterion-154-c1` in `tests/features/store_settings.feature`, and
//! #265's tests of `synchronous` and `wal_autocheckpoint`. The settings are held for the life of
//! the process, and #154's scenario loads its own in this binary's process, so each of #265's
//! tests re-runs this test binary as a child process that loads its settings file and runs the
//! test alone; the parent checks that the child ran it and passed.

use std::path::Path;
use std::process::Command;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use std::{env, fs};

use rannoch_core::Storage;
use rannoch_store::{Opened, Store, open};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Set in the child process to the settings file's path.
const SETTINGS: &str = "RANNOCH_STORE_SETTINGS_FILE";

/// Runs `test` alone in a child process of this test binary, with a settings file holding `toml`,
/// and checks it passed. In the child: loads that file, makes the store, and checks that a
/// connection to it reads `PRAGMA synchronous` and `PRAGMA wal_autocheckpoint` as `expected`.
fn reads(test: &str, toml: &str, expected: (i64, i64)) -> Result<()> {
    if let Ok(settings) = env::var(SETTINGS) {
        let settings = Path::new(&settings);
        rannoch_settings::load(settings)?;
        let _store = Store::new(
            settings.with_file_name("store.db"),
            rannoch_core::migrator(),
        );
        let conn = Store::connection()?;
        let pragma = |name: &str| -> rusqlite::Result<i64> {
            conn.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0))
        };
        assert_eq!(
            (pragma("synchronous")?, pragma("wal_autocheckpoint")?),
            expected
        );
        return Ok(());
    }
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("store_settings")
        .join(test);
    if dir.exists() {
        fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    let file = dir.join("app.toml");
    fs::write(&file, toml)?;
    let output = Command::new(env::current_exe()?)
        .args([test, "--exact", "--nocapture"])
        .env(SETTINGS, &file)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn with_no_store_section_a_connection_reads_normal_and_no_autocheckpoint() -> Result<()> {
    reads(
        "with_no_store_section_a_connection_reads_normal_and_no_autocheckpoint",
        "[app]\nname = \"kessel\"\n",
        (1, 0),
    )
}

#[tokio::test(start_paused = true)]
async fn synchronous_full_reads_2() -> Result<()> {
    reads(
        "synchronous_full_reads_2",
        "[store]\nsynchronous = \"full\"\n",
        (2, 0),
    )
}

#[tokio::test(start_paused = true)]
async fn synchronous_off_reads_0() -> Result<()> {
    reads(
        "synchronous_off_reads_0",
        "[store]\nsynchronous = \"off\"\n",
        (0, 0),
    )
}

#[tokio::test(start_paused = true)]
async fn wal_autocheckpoint_1000_reads_1000() -> Result<()> {
    reads(
        "wal_autocheckpoint_1000_reads_1000",
        "[store]\nwal_autocheckpoint = 1000\n",
        (1, 1000),
    )
}

#[tokio::test(start_paused = true)]
async fn a_synchronous_that_does_not_read_keeps_the_defaults() -> Result<()> {
    // The section does not read as the store's settings, so none of its keys is taken.
    reads(
        "a_synchronous_that_does_not_read_keeps_the_defaults",
        "[store]\nsynchronous = \"fast\"\nwal_autocheckpoint = 1000\n",
        (1, 0),
    )
}

/// The checkpointer's failed opens logged in this test binary.
struct Unopened(Mutex<usize>);

impl log::Log for Unopened {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Error
    }
    fn log(&self, record: &log::Record<'_>) {
        if record
            .args()
            .to_string()
            .starts_with("checkpointer cannot open its connection")
        {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        }
    }
    fn flush(&self) {}
}

static UNOPENED: Unopened = Unopened(Mutex::new(0));

fn unopened() -> usize {
    *UNOPENED.0.lock().unwrap_or_else(PoisonError::into_inner)
}

#[tokio::test(start_paused = true)]
async fn store_settings_c1() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("store_settings_c1");
    if dir.exists() {
        fs::remove_dir_all(&dir).unwrap();
    }
    fs::create_dir_all(&dir).unwrap();
    log::set_logger(&UNOPENED).unwrap();
    log::set_max_level(log::LevelFilter::Error);

    // Given settings loaded before Store::new whose [store] section sets both keys
    let file = dir.join("app.toml");
    fs::write(
        &file,
        "[store]\ncache_size_kib = 2048\ncheckpoint_every_ms = 50\n",
    )
    .unwrap();
    rannoch_settings::load(&file).unwrap();

    // When the store is made and opens its connections
    let db = dir.join("store.db");
    let store = Store::new(db.clone(), rannoch_core::migrator());
    store.apply().unwrap();
    let Opened::Ready(opened) = open(&db, &rannoch_core::migrator()).unwrap() else {
        panic!("a migration is still pending");
    };

    // Then every connection has that cache size
    for conn in [opened, Store::connection().unwrap()] {
        let cache: i64 = conn
            .query_row("PRAGMA cache_size", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cache, -2048);
    }
    drop(store);

    // And the checkpointer runs at that interval: a store whose database cannot open logs each
    // try, and at 50 ms it tries several times before the default's first try at one second.
    let store = Store::new(dir.join("none").join("store.db"), rannoch_core::migrator());
    tokio::time::sleep(Duration::from_millis(900)).await;
    drop(store);
    assert!(unopened() >= 5, "{} tries in 900 ms", unopened());
}
