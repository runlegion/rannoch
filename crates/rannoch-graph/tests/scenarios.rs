//! #134's, #135's and #136's scenarios through the real store, queue and rannoch-processor: an app whose ontology
//! is its own tables, whose flows write them with the built-in `store` step through a `Warm`
//! append, and whose reads are events whose flows call rannoch-graph's steps. Each event is
//! written into `_events` from the app's forgr factory. rannoch-store has one store per
//! process, so the scenarios take turns.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::forgr::_events;
use rannoch_core::{Append, Ask, Config, Rannoch, clock};
use rannoch_events::Events;
use rannoch_graph::{Hoods, SIGNATURES, Warm};
use rannoch_processor::{FlowDoc, Processor, Sig, check};
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// One scenario at a time: the store is the process's one.
static ONE: Mutex<()> = Mutex::const_new(());

/// The app's ontology, as its ontology crate's migrations make it: names rannoch-graph never
/// names.
const ONTOLOGY: &str = "CREATE TABLE doc_titles (doc TEXT, title TEXT, event TEXT,
    written INTEGER, PRIMARY KEY (doc, event));
    CREATE TABLE cites (doc TEXT, cited TEXT, written INTEGER, PRIMARY KEY (doc, cited))";

/// The app's flows: a cite written with `store`; the reads, each returning its result as an
/// event of the app's; and the flows those events go to.
const FLOWS: &str = r#"[
  ["cite.json", {"name": "cite", "ty": 40, "takes": {"doc": "string", "cited": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "cites",
      "row": {"doc": "$doc", "cited": "$cited"}}}}]}],
  ["reach.json", {"name": "reach", "ty": 50, "takes": {"node": "string"},
    "steps": [{"do": "walk", "with": {"walk": {
      "via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 3, "cap": 10}},
      "next": {"ty": 60, "shape": {"walk": "$walk"}}}]}],
  ["reach2.json", {"name": "reach2", "ty": 66, "takes": {"node": "string"},
    "steps": [{"do": "walk", "with": {"walk": {
      "via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 2, "cap": 10}},
      "next": {"ty": 60, "shape": {"walk": "$walk"}}}]}],
  ["citeq.json", {"name": "citeq", "ty": 71, "takes": {"doc": "string", "cited": "string"},
    "steps": [{"do": "store", "with": {"store": {"table": "cites",
      "row": {"doc": "$doc", "cited": "$cited"}}}}]}],
  ["reached.json", {"name": "reached", "ty": 70, "takes": {"node": "string"},
    "steps": [{"do": "walk", "with": {"walk": {
      "via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 3, "cap": 10}}}]}],
  ["nowhere.json", {"name": "nowhere", "ty": 53, "takes": {"node": "string"},
    "steps": [{"do": "walk", "with": {"walk": {
      "via": {"nope": {"from": "doc", "to": "cited"}}, "hops": 3, "cap": 10}},
      "next": {"ty": 60, "shape": {"walk": "$walk"}}}]}],
  ["explain.json", {"name": "explain", "ty": 51, "takes": {"node": "string"},
    "steps": [{"do": "why", "with": {"why": {"table": "doc_titles", "key": "doc",
      "event": "event"}}, "next": {"ty": 61, "shape": {"why": "$why"}}}]}],
  ["then.json", {"name": "then", "ty": 52, "takes": {"node": "string", "at": "number"},
    "steps": [{"do": "as_of", "with": {"as_of": {"table": "doc_titles", "key": "doc",
      "time": "written"}}, "next": {"ty": 62, "shape": {"row": "$row"}}}]}],
  ["known.json", {"name": "known", "ty": 56, "takes": {"node": "string", "at": "number"},
    "steps": [{"do": "as_of", "with": {"as_of": {"table": "doc_titles", "key": "doc",
      "time": "event"}}, "next": {"ty": 62, "shape": {"row": "$row"}}}]}],
  ["since.json", {"name": "since", "ty": 54, "takes": {"node": "string", "at": "number"},
    "steps": [{"do": "walk", "with": {"walk": {
      "via": {"cites": {"from": "doc", "to": "cited", "time": "written"}}, "hops": 3, "cap": 10}},
      "next": {"ty": 60, "shape": {"walk": "$walk"}}}]}],
  ["cited.json", {"name": "cited", "ty": 55, "takes": {"node": "string", "at": "number"},
    "steps": [{"do": "edges", "with": {"edges": {"table": "cites", "from": "doc",
      "time": "written"}}, "next": {"ty": 63, "shape": {"edges": "$edges"}}}]}],
  ["katz.json", {"name": "katz", "ty": 57, "takes": {"node": "string"},
    "steps": [{"do": "katz", "with": {"katz": {"via": {"cites": {"from": "doc", "to": "cited"}},
      "hops": 2, "beta": 0.5, "cap": 10}}, "next": {"ty": 64, "shape": {"scores": "$scores"}}}]}],
  ["pagerank.json", {"name": "pagerank", "ty": 58, "takes": {"node": "string"},
    "steps": [{"do": "pagerank", "with": {"pagerank": {
      "via": {"cites": {"from": "doc", "to": "cited"}}, "hops": 2, "restart": 0.5, "cap": 10}},
      "next": {"ty": 64, "shape": {"scores": "$scores"}}}]}],
  ["shared.json", {"name": "shared", "ty": 59, "takes": {"node": "string"},
    "steps": [{"do": "shared", "with": {"shared": {
      "via": {"cites": {"from": "doc", "to": "cited"}}, "rare": false, "cap": 10}},
      "next": {"ty": 64, "shape": {"scores": "$scores"}}}]}],
  ["learned.json", {"name": "learned", "ty": 65, "takes": {"node": "string"},
    "steps": [{"do": "learned", "with": {"learned": {
      "via": {"cites": {"from": "doc", "to": "cited", "weight": "written"}}, "cap": 10}},
      "next": {"ty": 64, "shape": {"scores": "$scores"}}}]}],
  ["scored.json", {"name": "scored", "ty": 64, "takes": {"scores": "any"}, "steps": []}],
  ["walked.json", {"name": "walked", "ty": 60, "takes": {"walk": "any"}, "steps": []}],
  ["explained.json", {"name": "explained", "ty": 61, "takes": {"why": "list<string>"},
    "steps": []}],
  ["read.json", {"name": "read", "ty": 62, "takes": {"row": "any"}, "steps": []}],
  ["edged.json", {"name": "edged", "ty": 63, "takes": {"edges": "any"}, "steps": []}]
]"#;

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

/// Waits up to thirty seconds for `done`.
async fn until(done: impl Fn() -> bool) -> bool {
    let start = clock::elapsed();
    while start.elapsed() < Duration::from_secs(30) {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    done()
}

/// The app running: rannoch, the queue, a connection and the signal it hands events with.
struct App {
    conn: Connection,
    signal: tokio::sync::mpsc::UnboundedSender<()>,
    rannoch: Rannoch<u16, Value>,
    queue: Queue,
}

impl App {
    /// The app over a fresh store `name` holding its ontology, its flows checked against
    /// rannoch-graph's signatures, and its append `Events` with its writes, in a `Warm`.
    async fn start(name: &str) -> Result<Self> {
        Self::start_with(name, Config::default()).await
    }

    /// As `start`, rannoch's lanes and settings as `config` has them; its flows answer queries.
    async fn start_with(name: &str, config: Config<u16, Value>) -> Result<Self> {
        let path = migrated(name).await?;
        let conn = ready(&path)?;
        conn.execute_batch(ONTOLOGY)?;
        let docs: Vec<(String, FlowDoc)> = serde_json::from_str(FLOWS)?;
        let sigs: Vec<Sig> = serde_json::from_str(SIGNATURES)?;
        let flows = check(&docs, &sigs).map_err(|e| e.join("\n"))?;
        let hoods = Hoods::default();
        let actions = rannoch_graph::actions(&hoods);
        let processor: Processor<u16, Value> = Processor::new(&flows, actions, ready(&path)?)?;
        let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
        let writes = processor.writes();
        let events = Events::new(ready(&path)?, signal.clone()).with_writes(writes.clone());
        let append = Warm::new(events, writes, hoods);
        let processor = Arc::new(processor);
        let rannoch = Rannoch::open(Config {
            store: Some(Arc::new(Store::new(path.clone(), rannoch_core::migrator()))),
            append: Some(Arc::new(append) as Arc<dyn Append<u16, Value>>),
            asks: Some(processor.clone() as Arc<dyn Ask<u16, Value>>),
            ..config
        })?;
        let settings = Settings::new(Duration::from_millis(100));
        let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), processor, settings);
        Ok(Self {
            conn,
            signal,
            rannoch,
            queue,
        })
    }

    /// Hands the queue an event of `ty` with `data`; returns its id.
    fn hand(&self, ty: i64, data: &Value) -> Result<Uuid> {
        let id = clock::new_id();
        let row = _events::factory()
            .id(id.to_string())
            .ty(ty)
            .data(data.to_string());
        row.status(0).insert(&self.conn)?;
        self.signal.send(())?;
        Ok(id)
    }

    /// The data of the row about `id` at `status`, when there is one.
    fn now(&self, id: Uuid, status: i64) -> Option<Value> {
        let sql = "SELECT data FROM _events WHERE source = ?1 AND status = ?2";
        let data = self
            .conn
            .query_row(sql, params![id.to_string(), status], |r| {
                r.get::<_, String>(0)
            });
        data.ok().and_then(|d| serde_json::from_str(&d).ok())
    }

    /// The data of the row about `id` at `status`, once there is one.
    async fn about(&self, id: Uuid, status: i64) -> Option<Value> {
        until(|| self.now(id, status).is_some()).await;
        self.now(id, status)
    }

    /// Hands a read of `ty` with `data`, and returns its result: the data of the event it
    /// returns, whose source it is.
    async fn read(&self, ty: i64, data: &Value) -> Result<Value> {
        let id = self.hand(ty, data)?;
        self.about(id, 0)
            .await
            .ok_or_else(|| format!("read {id} returned nothing").into())
    }

    /// Asks a query of `ty` with `data`, and returns its values.
    async fn ask(&self, ty: u16, data: &Value) -> Result<Value> {
        let answer = self.rannoch.sender().query(ty, data.clone())?;
        Ok(answer.await??)
    }

    /// Writes the cite of `cited` by `doc` through the app's flow, and waits for its 2.
    async fn cite(&self, doc: &str, cited: &str) -> Result<()> {
        let id = self.hand(40, &json!({ "doc": doc, "cited": cited }))?;
        self.about(id, 2)
            .await
            .map(drop)
            .ok_or_else(|| format!("cite {id} has no 2").into())
    }

    async fn stop(self) {
        drop(self.signal);
        let (rannoch, queue) = (self.rannoch, self.queue);
        let stopped = tokio::task::spawn_blocking(move || {
            rannoch.shutdown();
            queue.join().is_ok()
        });
        assert!(matches!(stopped.await, Ok(true)));
    }
}

/// The ids a walk's result reached, in order.
fn ids(result: &Value) -> Vec<&str> {
    let nodes = result["walk"]["nodes"].as_array().into_iter().flatten();
    nodes.filter_map(|n| n["id"].as_str()).collect()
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
    let _one = ONE.lock().await;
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

/// FR-RANNOCH-125-c2 and 01a216a5-c6f6-7051-82f2-2c64fc1703ed: the app's shape is its
/// ontology's tables, and they are what rannoch-graph's steps read.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_125_c2() {
    let _one = ONE.lock().await;
    // Given an app whose ontology holds doc_titles and cites
    let app = App::start("c2").await.unwrap();

    // Then the store's tables beyond rannoch's _events are the ontology's
    let mut held = tables(&app.conn);
    held.retain(|t| t != "_events" && !t.starts_with("_migratr") && !t.starts_with("sqlite"));
    assert_eq!(held, ["cites", "doc_titles"]);

    // When a flow writes cites into the app's table, and a read walks them
    app.cite("d1", "d2").await.unwrap();
    app.cite("d2", "d3").await.unwrap();

    // Then the walk reaches what the app's table holds
    let walked = app.read(50, &json!({ "node": "d1" })).await.unwrap();
    assert_eq!(ids(&walked), ["d2", "d3"]);
    app.stop().await;
}

/// FR-RANNOCH-125-c4: every read is an event, and that event returns its result.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_125_c4() {
    let _one = ONE.lock().await;
    // Given an app whose doc d1 was titled by one event and retitled by the next, at 1,000 and
    // 2,000, and which cites d2 from d1 at 1,000
    let app = App::start("c4").await.unwrap();
    let (first, fix) = (clock::new_id().to_string(), clock::new_id().to_string());
    let row = |id: &String| {
        _events::factory()
            .id(id.clone())
            .ty(99)
            .data("{}")
            .status(2)
    };
    row(&first).insert(&app.conn).unwrap();
    row(&fix).source(first.clone()).insert(&app.conn).unwrap();
    let title = "INSERT INTO doc_titles VALUES ('d1', ?1, ?2, ?3)";
    app.conn
        .execute(title, params!["graph notes", first, 1_000])
        .unwrap();
    app.conn
        .execute(title, params!["graph store notes", fix, 2_000])
        .unwrap();
    let cite = "INSERT INTO cites VALUES ('d1', 'd2', 1000)";
    app.conn.execute(cite, []).unwrap();

    // When the app sends a walk, a why, and as-of reads of a row, a walk and edges, each as an
    // event
    let walked = app.read(50, &json!({ "node": "d1" })).await.unwrap();
    let why = app.read(51, &json!({ "node": "d1" })).await.unwrap();
    let then = app
        .read(52, &json!({ "node": "d1", "at": 1_500 }))
        .await
        .unwrap();
    let before = app
        .read(54, &json!({ "node": "d1", "at": 999 }))
        .await
        .unwrap();
    let since = app
        .read(54, &json!({ "node": "d1", "at": 1_500 }))
        .await
        .unwrap();
    let none = app
        .read(55, &json!({ "node": "d1", "at": 999 }))
        .await
        .unwrap();
    let cited = app
        .read(55, &json!({ "node": "d1", "at": 1_500 }))
        .await
        .unwrap();

    // Then each read event returns its result as an event whose source it is
    assert_eq!(
        walked,
        json!({ "walk": { "nodes": [{ "id": "d2", "hops": 1 }], "cut": false } })
    );
    assert_eq!(why, json!({ "why": [fix, first] }));
    assert_eq!(then["row"]["title"], json!("graph notes"));
    assert_eq!(then["row"]["event"], json!(first));
    assert_eq!(before, json!({ "walk": { "nodes": [], "cut": false } }));
    assert_eq!(since, walked);
    assert_eq!(none, json!({ "edges": { "rows": [] } }));
    let row = json!({ "doc": "d1", "cited": "d2", "written": 1_000 });
    assert_eq!(cited, json!({ "edges": { "rows": [row] } }));
    app.stop().await;
}

/// FR-RANNOCH-126-c1: rannoch-graph is bitemporal: as of one time, a read by recorded time and
/// a read by valid time give each its own row.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_126_c1() {
    let _one = ONE.lock().await;
    // Given d1 titled by an event at 1,000, valid from 1,000, and retitled by an event at 2,000,
    // valid from 1,500
    let app = App::start("bitemporal").await.unwrap();
    let title = "INSERT INTO doc_titles VALUES ('d1', ?1, ?2, ?3)";
    for (name, recorded, valid) in [
        ("graph notes", 1_000, 1_000),
        ("graph store notes", 2_000, 1_500),
    ] {
        let id = uuid::Builder::from_unix_timestamp_millis(recorded, &[0; 10]).into_uuid();
        app.conn
            .execute(title, params![name, id.to_string(), valid])
            .unwrap();
    }

    // When the app reads d1 as of 1,700 by valid time and by recorded time, each as an event
    let at = json!({ "node": "d1", "at": 1_700 });
    let valid = app.read(52, &at).await.unwrap();
    let recorded = app.read(56, &at).await.unwrap();

    // Then valid time gives the retitle, and recorded time the title the store held by then
    assert_eq!(valid["row"]["title"], json!("graph store notes"));
    assert_eq!(recorded["row"]["title"], json!("graph notes"));
    app.stop().await;
}

/// 01a2166f-db5e-76d0-9f75-25c911d0f98c: rannoch-graph reads nothing of its own: a step reads
/// only the table its options name, and one the store does not have fails its read event.
#[tokio::test(start_paused = true)]
async fn criterion_01a2166f_rannoch_graph_reads_nothing_of_its_own() {
    let _one = ONE.lock().await;
    // Given an app with its ontology
    let app = App::start("utils").await.unwrap();

    // When a read's walk names a table the store does not have
    let id = app.hand(53, &json!({ "node": "d1" })).unwrap();

    // Then the read event gets a -1 naming it, and returns nothing
    assert_eq!(
        app.about(id, -1).await,
        Some(json!("walk: no such table: nope"))
    );
    let returned = "SELECT count(*) FROM _events WHERE source = ?1 AND ty = 60";
    let returned = app
        .conn
        .query_row(returned, [id.to_string()], |r| r.get::<_, i64>(0));
    assert_eq!(returned.unwrap(), 0);
    app.stop().await;
}

/// Inserts into `cites`, written at `at`.
const CITE: &str = "INSERT INTO cites VALUES (?1, ?2, ?3)";

/// The ids a walk of `node` through rannoch-graph's `walk` step over `cites`, to three hops, with
/// no hood warm: a fresh `Hoods` reads the one store.
fn walked_cold(node: &str) -> Result<Value> {
    let steps = rannoch_graph::actions(&Hoods::default());
    let options =
        json!({ "via": { "cites": { "from": "doc", "to": "cited" } }, "hops": 3, "cap": 10 });
    let input = json!({ "node": node });
    let input = input.as_object().cloned().unwrap_or_default();
    let mut done = steps[2].run(&options, &input)?;
    Ok(done.remove("walk").unwrap_or_default())
}

/// 01a22c7a-85b6-79a1-a1cd-17765e220d2d: warm hoods are part of rannoch-graph's core: the app
/// asks for no hood, and its walk is kept as one, read without the store.
#[tokio::test(start_paused = true)]
async fn every_walk_is_warm() {
    let _one = ONE.lock().await;
    // Given an app whose tables hold rows, with no hood warm
    let app = App::start("warm").await.unwrap();
    app.conn.execute(CITE, params!["d1", "d2", 1_000]).unwrap();
    app.conn.execute(CITE, params!["d2", "d3", 1_000]).unwrap();

    // When the app walks a node
    let node = json!({ "node": "d1" });
    let first = app.read(50, &node).await.unwrap();
    assert_eq!(ids(&first), ["d2", "d3"]);

    // Then the walk is kept as a hood without the app asking for one: with the table gone, the
    // same walk still gives it
    app.conn.execute_batch("DROP TABLE cites").unwrap();
    assert_eq!(app.read(50, &node).await.unwrap(), first);
    app.stop().await;
}

/// 01a22c7a-85b6-79a1-a1cd-178c5112d72c: a hood returns something on which more walks run in
/// memory: a walk of a node it holds reads the hood.
#[tokio::test(start_paused = true)]
async fn a_walk_from_inside_a_warm_hood_reads_the_hood() {
    let _one = ONE.lock().await;
    // Given a hood warm from a walk of a node to three hops
    let app = App::start("inside").await.unwrap();
    for (doc, cited) in [("d1", "d2"), ("d2", "d3"), ("d3", "d4")] {
        app.conn.execute(CITE, params![doc, cited, 1_000]).unwrap();
    }
    assert_eq!(
        ids(&app.read(50, &json!({ "node": "d1" })).await.unwrap()),
        ["d2", "d3", "d4"]
    );

    // When a row is written to one of its tables outside the append, and the app then walks a
    // node the hood holds at one hop, over the same relations, to two hops
    app.conn.execute(CITE, params!["d2", "d9", 2_000]).unwrap();
    let inner = app.read(66, &json!({ "node": "d2" })).await.unwrap();

    // Then the walk gives what that node reached before the row was written
    assert_eq!(
        inner,
        json!({ "walk": { "nodes": [{ "id": "d3", "hops": 1 }, { "id": "d4", "hops": 2 }],
            "cut": false } })
    );
    app.stop().await;
}

/// Runs the test `name` again in a child process of this binary, with a settings file holding
/// `settings`, since settings load once in a process. The parent returns none once the child
/// passed; the child returns the file's path.
fn in_child(name: &str, settings: &str) -> Result<Option<PathBuf>> {
    if let Ok(file) = std::env::var(LANES) {
        return Ok(Some(file.into()));
    }
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}_settings"));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir)?;
    let file = dir.join("app.toml");
    fs::write(&file, settings)?;
    let output = std::process::Command::new(std::env::current_exe()?)
        .args([name, "--exact", "--nocapture"])
        .env(LANES, &file)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}{stderr}"
    );
    Ok(None)
}

/// 01a2324e-cd96-7632-b600-e54f2802cc94: a row the append commits that touches a warm hood, from
/// an event's flow or a query's, is folded into it, and the hood then equals one read fresh from
/// the store. The query's lane is the process's settings, so the scenario runs in a child
/// process with a settings file that lists ty 71 in a lane with `events = false`.
#[tokio::test(start_paused = true)]
async fn a_committed_row_that_touches_a_warm_hood_is_folded_in() -> Result<()> {
    let name = "a_committed_row_that_touches_a_warm_hood_is_folded_in";
    let Some(settings) = in_child(name, "[lane.asks]\ntys = [71]\nevents = false\n")? else {
        return Ok(());
    };
    let _one = ONE.lock().await;
    let config = Config {
        settings: Some(settings),
        ..Config::default()
    };
    // The first open loads the settings, so this one does, before the store's.
    drop(Rannoch::<u16, Value>::open(config.clone())?);
    let app = App::start_with(name, config).await?;

    // Given a warm hood
    app.conn.execute(CITE, params!["d1", "d2", 1_000])?;
    let node = json!({ "node": "d1" });
    assert_eq!(ids(&app.read(50, &node).await?), ["d2"]);

    // When an event's flow stores a row from a node inside the hood, and a query's flow stores
    // another
    app.cite("d2", "d3").await?;
    app.ask(71, &json!({ "doc": "d1", "cited": "d4" })).await?;

    // Then the next walk of the hood's node holds both far nodes, and equals a walk made with
    // no hood warm. The event's 2 is written as its append commits, a moment before the fold.
    let mut walked = app.read(50, &node).await?;
    for _ in 0..50 {
        if ids(&walked).len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        walked = app.read(50, &node).await?;
    }
    assert_eq!(ids(&walked), ["d2", "d4", "d3"]);
    assert_eq!(walked["walk"], walked_cold("d1")?);
    app.stop().await;
    Ok(())
}

/// 01a2324e-cd96-7632-b600-e55ca5c27566: a row that touches no warm hood changes none.
#[tokio::test(start_paused = true)]
async fn a_row_that_touches_no_hood_changes_none() {
    let _one = ONE.lock().await;
    // Given a warm hood, and a row then written to its table outside the append
    let app = App::start("untouched").await.unwrap();
    app.conn.execute(CITE, params!["d1", "d2", 1_000]).unwrap();
    let node = json!({ "node": "d1" });
    let before = app.read(50, &node).await.unwrap();
    app.conn.execute(CITE, params!["d1", "d9", 2_000]).unwrap();

    // When an event's flow stores a row from a node the hood does not hold
    app.cite("e1", "e2").await.unwrap();

    // Then the next walk of the hood's node gives what it gave before both rows
    assert_eq!(app.read(50, &node).await.unwrap(), before);
    assert_eq!(ids(&before), ["d2"]);
    app.stop().await;
}

/// 01a23350-de27-7803-a387-e09b9125f0e1: the first walk of a node over given relations reads
/// the store and is kept as a hood rooted at that node; a later walk of the same node and
/// relations reads no store.
#[tokio::test(start_paused = true)]
async fn the_first_walk_reads_the_store_and_later_ones_do_not() {
    let _one = ONE.lock().await;
    // Given an app whose tables hold rows, with no hood warm
    let app = App::start("first").await.unwrap();
    app.conn.execute(CITE, params!["d1", "d2", 1_000]).unwrap();
    app.conn.execute(CITE, params!["d2", "d3", 1_000]).unwrap();

    // When the app walks a node, a row is then written to the table outside the append, and the
    // app walks the node again with the same relations
    let node = json!({ "node": "d1" });
    let first = app.read(50, &node).await.unwrap();
    app.conn.execute(CITE, params!["d1", "d9", 2_000]).unwrap();
    let second = app.read(50, &node).await.unwrap();

    // Then the second walk equals the first
    assert_eq!(ids(&first), ["d2", "d3"]);
    assert_eq!(second, first);
    app.stop().await;
}

/// Set in the child process FR-RANNOCH-134's scenario runs: the settings file it opens with.
const LANES: &str = "RANNOCH_GRAPH_LANES";

/// FR-RANNOCH-134: a read gives the same result on a lane that carries events and on one that
/// carries none, and they share what is warm. The lanes are the process's settings, so the
/// scenario runs in a child process of this binary with a settings file that lists ty 70, the
/// query's read, in a lane with `events = false`.
#[tokio::test(start_paused = true)]
async fn a_read_gives_the_same_result_on_either_kind_of_lane_and_they_share_what_is_warm()
-> Result<()> {
    let name = "a_read_gives_the_same_result_on_either_kind_of_lane_and_they_share_what_is_warm";
    let Ok(settings) = std::env::var(LANES) else {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}_settings"));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir)?;
        let settings = dir.join("app.toml");
        fs::write(&settings, "[lane.asks]\ntys = [70]\nevents = false\n")?;
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([name, "--exact", "--nocapture"])
            .env(LANES, &settings)
            .output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{stderr}"
        );
        return Ok(());
    };
    let _one = ONE.lock().await;
    // Given an app whose tables hold rows, with the same walk as a flow on a lane that carries
    // events (ty 50) and as a flow on a lane that carries none (ty 70)
    let config = Config {
        settings: Some(settings.into()),
        ..Config::default()
    };
    // The first open loads the settings, so this one does, before the store's.
    drop(Rannoch::<u16, Value>::open(config.clone())?);
    let app = App::start_with(name, config).await?;
    let cite = "INSERT INTO cites VALUES (?1, ?2, ?3)";
    for (doc, cited) in [("d1", "d2"), ("d2", "d3"), ("e1", "e2")] {
        app.conn.execute(cite, params![doc, cited, 1_000])?;
    }

    // When the app reads one node by an event and by a query
    let (d1, e1) = (json!({ "node": "d1" }), json!({ "node": "e1" }));
    let by_event = app.read(50, &d1).await?;
    let by_query = app.ask(70, &d1).await?;

    // Then both give the same walk
    assert_eq!(ids(&by_event), ["d2", "d3"]);
    assert_eq!(by_event["walk"], by_query["walk"]);

    // And when a row is then written to the table outside the append, a second read of that node
    // by either still gives the first walk: d1's, warmed by the event, and e1's, warmed by the
    // query, are each warm for the other kind of lane
    let by_query_e1 = app.ask(70, &e1).await?;
    app.conn.execute(cite, params!["d1", "d9", 2_000])?;
    app.conn.execute(cite, params!["e1", "e9", 2_000])?;
    assert_eq!(app.ask(70, &d1).await?["walk"], by_event["walk"]);
    assert_eq!(app.read(50, &e1).await?["walk"], by_query_e1["walk"]);
    assert_eq!(app.read(50, &d1).await?["walk"], by_event["walk"]);
    assert_eq!(app.ask(70, &e1).await?["walk"], by_query_e1["walk"]);
    app.stop().await;
    Ok(())
}

/// The ids a scorer's result scored, highest first, with their scores.
fn scored(result: &Value) -> Vec<(&str, f64)> {
    let nodes = result["scores"]["nodes"].as_array().into_iter().flatten();
    let scored = nodes.filter_map(|n| Some((n["id"].as_str()?, n["score"].as_f64()?)));
    scored.collect()
}

/// FR-RANNOCH-128-c1: the scoring tools are part of rannoch-graph by default: the app hands
/// `Processor::new` only rannoch-graph's actions, its flows calling each scorer pass `check`
/// against [`SIGNATURES`], and each scoring read returns its scores as an event.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_128_c1() {
    let _one = ONE.lock().await;
    // Given an app whose d1 cites d2 and d3, and d2 cites d4, each weighing its time
    let app = App::start("scoring").await.unwrap();
    let cite = "INSERT INTO cites VALUES (?1, ?2, ?3)";
    for (doc, cited, at) in [
        ("d1", "d2", 1_000),
        ("d1", "d3", 2_000),
        ("d2", "d4", 1_000),
    ] {
        app.conn.execute(cite, params![doc, cited, at]).unwrap();
    }

    // When the app sends a read by each scorer, each as an event
    let node = json!({ "node": "d1" });
    let mut reads = Vec::new();
    for ty in [57, 58, 59, 65] {
        reads.push(app.read(ty, &node).await.unwrap());
    }
    let [katz, pagerank, shared, learned] = <[Value; 4]>::try_from(reads).unwrap();

    // Then each read returns the scores of the nodes near d1, highest first
    assert_eq!(scored(&katz), [("d2", 0.5), ("d3", 0.5), ("d4", 0.25)]);
    assert_eq!(
        scored(&pagerank),
        [("d2", 0.125), ("d3", 0.125), ("d4", 0.031_25)]
    );
    assert_eq!(scored(&shared), [("d4", 1.0)]);
    assert_eq!(scored(&learned), [("d3", 2_000.0), ("d2", 1_000.0)]);
    assert_eq!(katz["scores"]["cut"], json!(false));
    app.stop().await;
}

/// FR-RANNOCH-128-c2: no part of rannoch-graph stores or uses vectors: it has no tables, none
/// of its steps takes or gives a list of numbers or takes a score from outside the graph, and
/// it does not depend on rannoch-processor-onnx, rannoch's one maker of vectors.
#[tokio::test(start_paused = true)]
async fn fr_rannoch_128_c2() {
    let sigs: Vec<Sig> = serde_json::from_str(SIGNATURES).unwrap();
    assert_eq!(sigs.len(), 8);
    for sig in &sigs {
        let fields = sig.takes.iter().chain(&sig.gives).chain(&sig.options);
        for (field, ty) in fields {
            assert_ne!(ty, "list<number>", "{} {field}", sig.action);
        }
        for field in sig.takes.keys() {
            assert!(
                ["node", "at"].contains(&field.as_str()),
                "{} takes {field}",
                sig.action
            );
        }
    }
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let deps = fs::read_to_string(manifest.join("Cargo.toml")).unwrap();
    assert!(!deps.contains("onnx"), "{deps}");
    assert!(!manifest.join("migrations").exists());
}

/// The text of each of rannoch-graph's Rust files, in src/ and tests/, with its path.
fn sources() -> Result<Vec<(PathBuf, String)>> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    for dir in ["src", "tests"] {
        for entry in fs::read_dir(manifest.join(dir))? {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == "rs") {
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
        ["Utc", "now"],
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
