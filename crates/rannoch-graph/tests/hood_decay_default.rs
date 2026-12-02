//! 01a23350-de27-7803-a387-e0ab9d514286, the second half: settings that give rannoch-graph no
//! section leave the decay time at 30 seconds. The settings load once in a process, so the half
//! that gives 5 seconds is `hood_decay_settings.rs`, a test binary of its own.

use std::fs;
use std::path::Path;
use std::time::Duration;

use rannoch_graph::{Hoods, actions};
use rannoch_processor::Action;
use rannoch_store::Store;
use rusqlite::Connection;
use serde_json::json;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The walk step's walk of `node` over `cites`, through `actions(&hoods)`: the ids it reached.
fn walked(step: &dyn Action, node: &str) -> Result<Vec<String>> {
    let options =
        json!({ "via": { "cites": { "from": "doc", "to": "cited" } }, "hops": 3, "cap": 10 });
    let input = json!({ "node": node });
    let input = input.as_object().ok_or("node is not an object")?;
    let mut done = step.run(&options, input)?;
    let walk = done.remove("walk").ok_or("no walk")?;
    let nodes = walk["nodes"].as_array().ok_or("no nodes")?;
    let ids = nodes.iter().filter_map(|n| n["id"].as_str());
    Ok(ids.map(str::to_owned).collect())
}

/// Warms two hoods under `settings`, writes a row to each one's table outside the append, and
/// leaves one unwalked: a millisecond short of `decay_ms` it is warm, at `decay_ms` it is
/// released, and the other, walked a millisecond before, is still warm.
async fn released_after(settings: &str, decay_ms: u64) -> Result<()> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("hood_decay_{decay_ms}"));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let file = dir.join("app.toml");
    fs::write(&file, settings)?;
    rannoch_settings::load(&file)?;

    // Given settings, and a store made with `Store::new`
    let db = dir.join("store.db");
    let _store = Store::new(db.clone(), rannoch_core::migrator());
    let conn = Connection::open(&db)?;
    conn.execute_batch("CREATE TABLE cites (doc TEXT, cited TEXT, PRIMARY KEY (doc, cited))")?;
    conn.execute_batch("INSERT INTO cites VALUES ('d1', 'd2'), ('e1', 'e2')")?;

    // When a hood is warmed under each, and left unwalked
    let hoods = Hoods::default();
    let steps = actions(&hoods);
    let step = steps[2].as_ref();
    assert_eq!(walked(step, "d1")?, ["d2"]);
    assert_eq!(walked(step, "e1")?, ["e2"]);
    conn.execute_batch("INSERT INTO cites VALUES ('d1', 'd9'), ('e1', 'e9')")?;

    // Then it is warm a millisecond short of the decay time
    tokio::time::advance(Duration::from_millis(decay_ms - 1)).await;
    assert_eq!(walked(step, "d1")?, ["d2"]);

    // And released at it, and the one walked a millisecond before is not
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(walked(step, "e1")?, ["e2", "e9"]);
    assert_eq!(walked(step, "d1")?, ["d2"]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_decay_time_is_30_seconds_when_the_settings_give_none() -> Result<()> {
    released_after("[store]\ncache_size_kib = 2048\n", 30_000).await
}
