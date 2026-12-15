//! #284: an app's crate calls each of rannoch-graph's utils, `as_of`, `edges`, `why` and `score`
//! with each `Scorer`, on a connection it opened, and checks its answer.

use std::path::Path;

use rannoch_core::Storage;
use rannoch_graph::{Scorer, as_of, edges, score, why};
use rannoch_store::Store;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use uuid::{Builder, Uuid};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The app's ontology: docs with titles, each valid from a time and written by an event, and
/// the docs each one cites, with a weight, from when.
const ONTOLOGY: &str = "
    CREATE TABLE doc_titles (doc TEXT, title TEXT, valid INTEGER, event TEXT);
    CREATE TABLE cites (doc TEXT, cited TEXT, weight INTEGER, written INTEGER)";

/// The one store at a fresh file, migrated, with the app's ontology, and a connection to it
/// opened as an app's processor opens one.
fn opened() -> Result<(Store, Connection)> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("utils");
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir)?;
    let store = Store::new(dir.join("store.db"), rannoch_core::migrator());
    store.apply()?;
    let conn = Store::connection()?;
    conn.execute_batch(ONTOLOGY)?;
    Ok((store, conn))
}

/// An event in `_events` written at `ms`, with `source`.
fn event(conn: &Connection, ms: u64, source: Option<Uuid>) -> Result<Uuid> {
    let id = Builder::from_unix_timestamp_millis(ms, &[0; 10]).into_uuid();
    let sql = "INSERT INTO _events (id, source, ty, data, run_at, status)
        VALUES (?1, ?2, 1, '{}', NULL, 0)";
    let source = source.map(|s| s.to_string());
    conn.execute(sql, params![id.to_string(), source])?;
    Ok(id)
}

/// The ids and scores `score` gives.
fn scores(scored: &Value) -> Vec<(&str, f64)> {
    let nodes = scored["nodes"].as_array().into_iter().flatten();
    nodes
        .filter_map(|n| Some((n["id"].as_str()?, n["score"].as_f64()?)))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn an_app_calls_each_util_on_a_connection_it_opened() -> Result<()> {
    let (_store, conn) = opened()?;
    // d1 is titled "graph notes" by an event at 1,000, valid from 1,000, and retitled "graph
    // store notes" by an event at 2,000 whose source is the first, valid from 1,500.
    let first = event(&conn, 1_000, None)?;
    let fix = event(&conn, 2_000, Some(first))?;
    let title = "INSERT INTO doc_titles VALUES ('d1', ?1, ?2, ?3)";
    conn.execute(title, params!["graph notes", 1_000, first.to_string()])?;
    conn.execute(title, params!["graph store notes", 1_500, fix.to_string()])?;
    // d1 cites d2 at 1,000 and d3 at 2,000, weighing 1 and 2; d2 cites d3 at 1,000.
    conn.execute_batch(
        "INSERT INTO cites VALUES ('d1', 'd2', 1, 1000), ('d1', 'd3', 2, 2000),
        ('d2', 'd3', 1, 1000)",
    )?;

    // As of 1,700, by valid time the retitle, and by recorded time the first title.
    let valid = as_of(&conn, "doc_titles", "doc", "valid", "d1", 1_700)?;
    let recorded = as_of(&conn, "doc_titles", "doc", "event", "d1", 1_700)?;
    assert_eq!(valid["title"], json!("graph store notes"));
    assert_eq!(recorded["title"], json!("graph notes"));

    // d1's cites as of 1,500: the one to d2.
    let rows = edges(&conn, "cites", "doc", "written", "d1", 1_500)?;
    let cited: Vec<&Value> = rows.iter().map(|r| &r["cited"]).collect();
    assert_eq!(cited, [&json!("d2")]);

    // Why d1 has its title: the retitle's event, then its source.
    assert_eq!(
        why(&conn, "doc_titles", "doc", "event", "d1")?,
        [fix.to_string(), first.to_string()]
    );

    // Each scorer from d1 over cites, read both ways.
    let weighed = json!({ "cites": { "from": "doc", "to": "cited", "weight": "weight" } });
    let whole = json!({ "cites": { "from": "doc", "to": "cited" } });
    let cases = [
        (
            Scorer::Katz,
            json!({ "via": weighed, "hops": 2, "beta": 0.5, "cap": 10 }),
            [("d3", 1.25), ("d2", 1.0)],
        ),
        (
            Scorer::PageRank,
            json!({ "via": whole, "hops": 2, "restart": 0.5, "cap": 10 }),
            [("d2", 0.156_25), ("d3", 0.156_25)],
        ),
        (
            Scorer::Shared,
            json!({ "via": whole, "rare": false, "cap": 10 }),
            [("d2", 1.0), ("d3", 1.0)],
        ),
        (
            Scorer::Learned,
            json!({ "via": weighed, "cap": 10 }),
            [("d3", 2.0), ("d2", 1.0)],
        ),
    ];
    for (scorer, options, want) in cases {
        let scored = score(&conn, scorer, &options, "d1")?;
        assert_eq!(scores(&scored), want, "{scorer:?}");
        assert_eq!(scored["cut"], json!(false), "{scorer:?}");
    }
    Ok(())
}
