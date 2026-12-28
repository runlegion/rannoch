//! FR-RANNOCH-125-c1 and FR-RANNOCH-128-c2, which read rannoch-graph's store, manifest and files,
//! and `tests/features/clock.feature`'s two scenarios, which read its code and tests.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rannoch_core::{Config, Rannoch};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde_json::Value;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn ready(path: &Path) -> Result<Connection> {
    match rannoch_store::open(path, &rannoch_core::migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(p) => Err(format!("pending: {p:?}").into()),
    }
}

/// A fresh store `name`, with every migration of rannoch's applied by opening rannoch once.
async fn migrated(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let path = dir.join("store.db");
    let store = Some(Arc::new(Store::new(path.clone(), rannoch_core::migrator())) as _);
    let rannoch = Rannoch::<u16, Value>::open(Config {
        store,
        ..Config::default()
    })?;
    tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
    Ok(path)
}

/// The names of the tables in the store at `conn`.
fn tables(conn: &Connection) -> Vec<String> {
    let sql = "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name";
    let mut st = conn.prepare(sql).unwrap_or_else(|e| panic!("{e}"));
    let names = st
        .query_map([], |r| r.get(0))
        .unwrap_or_else(|e| panic!("{e}"));
    names.collect::<rusqlite::Result<_>>().unwrap_or_default()
}

/// FR-RANNOCH-125-c1: rannoch-graph has no _nodes or _edges tables.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_125_c1() {
    // Given a store with every one of rannoch's migrations applied
    let path = migrated("c1").await.unwrap();

    // Then it holds no _nodes or _edges, and rannoch-graph has no migrations to make them
    let held = tables(&ready(&path).unwrap());
    assert!(
        !held.iter().any(|t| t == "_nodes" || t == "_edges"),
        "{held:?}"
    );
    assert!(held.iter().any(|t| t == "_events"), "{held:?}");
    let own = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    assert!(!own.exists());
}

/// FR-RANNOCH-128-c2: no part of rannoch-graph stores or uses vectors: it has no tables, and it
/// does not depend on rannoch-processor-onnx, rannoch's one maker of vectors.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_128_c2() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let deps = fs::read_to_string(manifest.join("Cargo.toml")).unwrap();
    assert!(!deps.contains("onnx"), "{deps}");
    assert!(!manifest.join("migrations").exists());
}

/// The text of each of rannoch-graph's Rust files, in src/ and tests/ and the directories of
/// tests/, with its path.
fn sources() -> Result<Vec<(PathBuf, String)>> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    let mut dirs = vec![manifest.join("src"), manifest.join("tests")];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() && !path.ends_with("features") {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = fs::read_to_string(&path)?;
                files.push((path, text));
            }
        }
    }
    Ok(files)
}

/// 01a220b8-d5bd-7151-baf4-97a3c4b86d45: rannoch-graph's code and tests call no real-time
/// function; its time and waiting go through rannoch-core's clock and tokio.
#[tokio::test(start_paused = true)]
async fn rannoch_graph_calls_no_real_time_function() {
    // Given rannoch-graph's code and tests
    let files = sources().unwrap();
    assert!(files.len() >= 5, "{}", files.len());

    // Then none calls a real-time function. Each name is joined here, so this file does not
    // hold the call it looks for.
    let calls = [
        ["thread", "sleep"],
        ["thread", "spawn"],
        ["Instant", "now"],
        ["SystemTime", "now"],
        ["Timestamp", "now"],
        ["ZonedDateTime", "now"],
        ["Uuid", "now_v7"],
    ]
    .map(|parts| parts.join("::"));
    let calls = calls.into_iter().chain([["recv", "timeout"].join("_")]);
    let calls: Vec<String> = calls.collect();
    for (path, text) in &files {
        for call in &calls {
            assert!(
                !text.contains(call.as_str()),
                "{} calls {call}",
                path.display()
            );
        }
    }
}

/// 01a220b8-d5bd-7151-baf4-97a3c4b86d45: every rannoch-graph test runs with the clock frozen,
/// and moves time only with `tokio::time::advance` or tokio's auto-advance.
#[tokio::test(start_paused = true)]
async fn every_rannoch_graph_test_runs_with_the_clock_frozen() {
    // Given rannoch-graph's tests
    let files = sources().unwrap();
    let frozen = "#[tokio::test(start_paused = true)]";
    let tests: usize = files
        .iter()
        .map(|(_, text)| text.matches(frozen).count())
        .sum();
    assert!(tests >= 20, "{tests}");

    // Then each runs as a frozen tokio test: none is a plain test, and every tokio test starts
    // paused
    let plain = ["#[", "test]"].concat();
    let any = ["#[tokio", "::test"].concat();
    for (path, text) in &files {
        assert!(
            !text.contains(&plain),
            "{} has a plain test",
            path.display()
        );
        let all = text.matches(&any).count();
        let paused = text.matches(frozen).count();
        assert_eq!(
            all,
            paused,
            "{} has a tokio test not frozen",
            path.display()
        );
    }
}
