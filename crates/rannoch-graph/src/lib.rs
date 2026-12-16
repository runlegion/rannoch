#![warn(missing_docs)]
//! Graph utils over the app's own ontology tables. rannoch-graph has no tables and defines no
//! shape: an app's shape is its ontology crate's tables, and every table and column a util reads
//! is one the app names in its arguments. The utils are why, capped walks, as-of reads, warm
//! hoods and the scoring tools.
//!
//! Each util is a function an app's processor or ontology crate calls. [`as_of`], [`edges`],
//! [`why`] and [`score`] read on a connection the app opened, as a processor opens one to the one
//! store with rannoch-store's `Store::connection`, which is only storage. A walk is
//! [`Hoods::walk_from`], which reads the one store itself, through the hoods.
//!
//! # The utils
//!
//! Each takes `node`, a string: the key of the row it starts from.
//!
//! | Util | Arguments | What it gives |
//! |---|---|---|
//! | [`as_of`] | `(conn, T, K, W, node, at)`: a table T, its key column K, its time column W, and `at`, a number | the row of T whose K is `node` with the greatest W at or before `at`, as an object of its columns, or null when it has none. A W holding text is recorded time, the writing event's v7 id, read at or before the greatest v7 id of `at`; a W holding a number is valid time, in ms |
//! | [`why`] | `(conn, T, K, E, node)`: a table T, its key column K and its event column E | the greatest E among T's rows whose K is `node`, then that event's source chain through `_events`: its source, that event's source, and so on; empty when there is none in `_events` |
//! | [`Hoods::walk_from`] | `(options, node)`: `{"via": {T: {"from": F, "to": D, "time": W, "weight": X}, ..}, "hops": n, "cap": m, "at": t}`, `time`, `weight` and `at` optional, `at` a whole number of ms | `{"nodes": [{"id", "hops"}, ..], "cut": bool}`, each node reached from `node` over each T's rows from F to D, a link followed while T names no `weight` or its rows' X do not sum to zero, the root left out, once with its fewest hops: nearest first, then by id, at most m of them, and whether the cap cut the walk |
//! | [`edges`] | `(conn, T, F, W, node, at)`: a table T, its from column F, its time column W, and `at`, a number | the rows of T whose F is `node` and whose W is at or before `at`, read as `as_of` reads it, oldest first, each an object of its columns |
//! | [`score`] with [`Scorer::Katz`] | `(conn, scorer, options, node)`: `{"via": {T: {"from": F, "to": D, "weight": X}, ..}, "hops": n, "beta": b, "cap": m}` | each node's Katz score from `node`, the sum over walks of 1 to n rows of b to the walk's length |
//! | [`score`] with [`Scorer::PageRank`] | options `{"via": .., "hops": n, "restart": a, "cap": m}` | each node's personalized page rank from `node`, a random walk that restarts at `node` with chance a, run n hops |
//! | [`score`] with [`Scorer::Shared`] | options `{"via": .., "rare": r, "cap": m}` | each node's shared neighbours with `node`; with r true, each counts 1 over the log of its degree (Adamic-Adar) |
//! | [`score`] with [`Scorer::Learned`] | options `{"via": .., "cap": m}` | each node's learned weight from `node`, the sum of X over the rows between them |
//!
//! A walk goes at most n hops. To follow a table the other way, swap its `from` and `to`. A walk
//! with `at` is as of `at`: it follows only the rows of a via table that names `time` whose W is
//! at or before `at`, read as `as_of` reads it, a W holding text as recorded time and one holding
//! a number as valid time, and a via table with no `time` whole. Node ids are read as text. A
//! column holding a blob is read as a list of its bytes.
//!
//! A time column's type matters to a reader. Declare valid time INTEGER: a number kept in a TEXT
//! column is stored as text, so it is read as recorded time, compared with an event id, and
//! the read gives no rows or the wrong ones, with no error. Keep one kind of time in a column: each row is read by
//! what it holds, so a column holding both is read by two clocks at once. A row whose time is
//! NULL is in no as-of read, though a walk with no `at` follows it. A via that does not name its
//! `time`, or names it under another key, as `tiem`, is followed whole, whatever the `at`.
//!
//! # Ending a link
//!
//! A link is the rows of one via table with one `from` and one `to`. An app says a link is no
//! longer true by writing one more row, so that the weights of the link's rows sum to zero;
//! nothing is erased, and a walk as of a time before that row still follows the link. A walk
//! whose via table names a `weight` follows a link only while the weights of its rows, at or
//! before `at` when the walk has one, do not sum to zero; a via table that names none follows
//! every row. A NULL weight counts as 0, in a walk and in the scoring tools, so a link whose
//! rows are all NULL is not followed. Weights cancel exactly only when they are whole numbers:
//! an app that may end a link writes whole-number weights, as 1 and then -1, never 0.1 and 0.2
//! and then -0.3, which sum to 2.8e-17. [`edges`] gives rows, not links, and is unchanged.
//!
//! The scoring tools read graph structure alone: no vectors, and no score from outside the
//! graph. Each reads each via table both ways, from F to D and from D to F, and counts a row by
//! its X, or by 1 when the table names no `weight`, and by 0 when X is NULL; page rank passes
//! nothing on from a node whose rows' X sum to zero; the app writes the learned weights into its
//! own table. Each gives `{"nodes": [{"id", "score"}, ..], "cut": bool}`, the nodes it scores,
//! `node` left out, highest first, then by id, at most m of them, and whether the cap cut them.
//!
//! A util fails with the reason when an option does not parse, as `cap is not a whole number`,
//! or the store cannot answer. The store's reason is SQLite's own, and names a table or column
//! the store lacks, as `no such column: t.wieght`.
//!
//! # Warm hoods
//!
//! Hoods are core to rannoch-graph, not an option. A hood is a cluster of an app's facts held
//! in memory: each node a walk reached with its hop count, and the edges out of every node
//! inside its last hop. Any number of reads run on a hood without reading the store, and
//! readers of a hood do not wait on each other. The app's hoods are the ones its processor base,
//! rannoch-processor's `Registry`, holds and folds into.
//!
//! [`Hoods::walk_from`] is the only way to a hood; no call asks for one. The first walk of a node
//! over given tables reads the store and is kept as a hood rooted at that node, and keyed by the
//! walk's node, options and `at`; a walk with the same three reads the hood. So does a walk of any
//! node the hood holds, over the same tables, within the depth the hood has left from that node:
//! the walk has no `at`, the hood has none, its `hops` is at most the hood's less that node's hop
//! count, and the hood's cap did not cut it. It gives the nodes that node reaches along the
//! hood's edges, each at its fewest hops from the walk's node, with the walk's own `cap` and
//! `cut`. A walk that no hood answers reads the store and is kept as a hood of its own. What
//! `walk` gives is the same either way.
//!
//! A hood is kept current from what processors write: once an up or a down returns, worked,
//! failed or panicked, and before its step's 2 or -1 is sent, the processor base folds each node
//! the ontology reported writing to or taking a row back from in it through [`Hoods::fold`]. A
//! write the ontology does not report is never folded. A hood is also kept current from the rows
//! the append commits, from an event's flow or a query's:
//! after the append the `Warm` wraps commits a batch, and after it writes the rows of a query,
//! each row into a table a hood walks, from a node the hood holds inside its last hop, has the
//! hood read that node's edges again from the store, and take in what is new, outward, a node it
//! reaches nearer moved nearer. A hood holds only the links its walk follows; when a row ends a
//! link the hood holds, the hood is read again whole, so it equals the walk read fresh. A row
//! says which node to look at and nothing more: the store may have ignored it, so the hood never
//! takes an edge from a row's content. A row from a node in no hood, or only at a hood's last
//! hop, or into a table no hood walks, changes none; with no hood warm a batch's rows are not
//! read. A hood the cap cut, or a fold takes past its cap, is read again whole. A hood of a walk
//! with `at` reads as of `at` in every fold, and follows a table that names no `time` whole. A
//! fold whose read of the store fails drops the hood, so its next walk reads the store. The fold
//! and [`Hoods::walk_from`] read through `rannoch_store::Store::connection`.
//!
//! A hood is released when it is not read for the decay time: a walk that reads a hood resets it,
//! and a fold does not. `hood_decay_ms` in the `[graph]` section of the app's settings sets it,
//! in milliseconds, 30000 when the settings do not give it; [`Hoods::default`] reads it, so an
//! app that sets it loads its settings before it makes its `Hoods`. An idle hood is not read, and
//! idle hoods are released at each walk and fold and at each append and run of rows, whether or
//! not its rows touch a hood. No task is started, so an app that neither walks, folds nor appends
//! keeps its hoods until it next does.

mod hoods;
mod queries;
mod score;

pub use hoods::{Hoods, Warm};
pub use score::{Scorer, score};

use rusqlite::types::ValueRef;
use rusqlite::{Connection, Result, params};
use serde_json::{Map, Value, json};
use uuid::Builder;

/// A name as an SQL identifier, quoted.
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The greatest v7 id of ms `at`, as text: a recorded time, the writing event's id, is at or
/// before `at` when it is at or before this. Before 1970 no id is at or before it.
fn bound(at: i64) -> String {
    u64::try_from(at).map_or_else(
        |_| String::new(),
        |at| {
            let at = at.min(0xffff_ffff_ffff);
            Builder::from_unix_timestamp_millis(at, &[0xff; 10])
                .into_uuid()
                .to_string()
        },
    )
}

/// The row of `table` whose `key` is `node` with the greatest `time` at or before `at`, as an
/// object of its columns; null when it has none. A text `time` is a v7 id, bound by the
/// greatest v7 id of `at`; any other is `at` itself.
///
/// # Errors
///
/// The store's reason, as a table or column the store lacks.
pub fn as_of(
    conn: &Connection,
    table: &str,
    key: &str,
    time: &str,
    node: &str,
    at: i64,
) -> Result<Value> {
    let (table, key, time) = (quote(table), quote(key), quote(time));
    let sql = queries::as_of(&table, &key, &time);
    let mut st = conn.prepare_cached(&sql)?;
    let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
    let mut rows = st.query(params![node, at, bound(at)])?;
    rows.next()?
        .map_or(Ok(Value::Null), |r| object(&columns, r))
}

/// The rows of `table` whose `from` is `node` and whose `time` is at or before `at`, oldest
/// first, each as an object of its columns. A text `time` is a v7 id, bound by the greatest v7
/// id of `at`; any other is `at` itself.
///
/// # Errors
///
/// The store's reason, as a table or column the store lacks.
pub fn edges(
    conn: &Connection,
    table: &str,
    from: &str,
    time: &str,
    node: &str,
    at: i64,
) -> Result<Vec<Value>> {
    let (table, from, time) = (quote(table), quote(from), quote(time));
    let sql = queries::edges(&table, &from, &time);
    let mut st = conn.prepare_cached(&sql)?;
    let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
    let mut rows = st.query(params![node, at, bound(at)])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(object(&columns, r)?);
    }
    Ok(out)
}

/// A row as an object of its `columns`.
fn object(columns: &[String], r: &rusqlite::Row<'_>) -> Result<Value> {
    let mut row = Map::new();
    for (i, column) in columns.iter().enumerate() {
        let value = match r.get_ref(i)? {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(n) => json!(n),
            ValueRef::Real(x) => json!(x),
            ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
            ValueRef::Blob(b) => json!(b),
        };
        row.insert(column.clone(), value);
    }
    Ok(Value::Object(row))
}

/// The greatest `event` among `table`'s rows whose `key` is `node`, then its source chain
/// through `_events`: its source, that event's source, and so on; empty when there is none in
/// `_events`.
///
/// # Errors
///
/// The store's reason, as a table or column the store lacks.
pub fn why(
    conn: &Connection,
    table: &str,
    key: &str,
    event: &str,
    node: &str,
) -> Result<Vec<String>> {
    let (table, key, event) = (quote(table), quote(key), quote(event));
    let sql = queries::why(&table, &key, &event);
    let mut st = conn.prepare_cached(&sql)?;
    let ids = st.query_map([node], |r| r.get(0))?;
    ids.collect()
}

/// An edge table a walk or a scorer follows: the table, the column it goes from, the one it
/// goes to, and the columns of its rows' time and weight, when it names them.
pub(crate) type Via = (String, String, String, Option<String>, Option<String>);

/// The options' `via` tables, each with its `from` and `to` columns and its `time` and `weight`
/// columns when it names them.
pub(crate) fn vias(options: &Value) -> Result<Vec<Via>, String> {
    let via = options["via"].as_object().ok_or("via is not an object")?;
    let via = via.iter().map(|(table, cols)| {
        let col = |c: &str| cols[c].as_str().map(str::to_owned);
        let not = || format!("via {table} has no from and to");
        Ok((
            table.clone(),
            col("from").ok_or_else(not)?,
            col("to").ok_or_else(not)?,
            col("time"),
            col("weight"),
        ))
    });
    via.collect()
}

/// The options' `hops`.
pub(crate) fn hops(options: &Value) -> Result<i64, String> {
    options["hops"]
        .as_i64()
        .ok_or_else(|| "hops is not a whole number".to_owned())
}

/// The options' `cap`.
pub(crate) fn cap(options: &Value) -> Result<usize, String> {
    let cap = options["cap"].as_u64().ok_or("cap is not a whole number")?;
    Ok(usize::try_from(cap).unwrap_or(usize::MAX))
}

/// The nodes reached from `root` over `via` in at most `hops` hops, as of `at` when given,
/// nearest first as (node, hops), at most `cap`, and whether the cap cut it. A text `time` is a
/// v7 id, bound by the greatest v7 id of `at`; any other is `at` itself.
pub(crate) fn walk(
    conn: &Connection,
    via: &[Via],
    root: &str,
    hops: i64,
    cap: usize,
    at: Option<i64>,
) -> Result<(Vec<(String, i64)>, bool)> {
    let steps = via.iter().map(|(table, from, to, time, weight)| {
        let (table, from, to) = (quote(table), quote(from), quote(to));
        let (time, weight) = (time.as_deref().map(quote), weight.as_deref().map(quote));
        queries::walk_step(&table, &from, &to, time.as_deref(), weight.as_deref())
    });
    let sql = queries::walk(&steps.collect::<String>());
    // One past the cap, so a walk the cap cut tells itself from one that ended at it.
    let limit = i64::try_from(cap).map_or(i64::MAX, |cap| cap.saturating_add(1));
    let mut st = conn.prepare_cached(&sql)?;
    let args = params![root, at, at.map(bound), hops, limit];
    let rows = st.query_map(args, |r| Ok((r.get(0)?, r.get(1)?)))?;
    let mut nodes = rows.collect::<Result<Vec<_>>>()?;
    let cut = nodes.len() > cap;
    nodes.truncate(cap);
    Ok((nodes, cut))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{HashMap, VecDeque};

    use rusqlite::{Connection, params};
    use serde_json::json;

    use super::score::{Scorer, score};
    use super::{Via, as_of, edges, walk, why};

    /// An app's ontology, as its ontology crate's migrations make it, with names the app chose:
    /// docs with titles over time, and the docs each one cites, from when.
    pub(crate) const DOCS: &str = "CREATE TABLE doc_titles (doc TEXT, title TEXT, event TEXT,
        written INTEGER, PRIMARY KEY (doc, event));
        CREATE TABLE cites (doc TEXT, cited TEXT, written INTEGER, PRIMARY KEY (doc, cited));
        CREATE TABLE wrote (author TEXT, doc TEXT, PRIMARY KEY (author, doc))";

    /// The same ontology under another app's names.
    const PAPERS: &str = "CREATE TABLE paper (pid TEXT, name TEXT, by_event TEXT, at_ms INTEGER);
        CREATE TABLE refs (src TEXT, dst TEXT, at_ms INTEGER)";

    /// A store with rannoch's tables and the app's ontology `ddl`.
    pub(crate) fn store(ddl: &str) -> Connection {
        let conn = rannoch_core::forgr::empty_store();
        conn.execute_batch(ddl).unwrap();
        conn
    }

    /// An event in `_events` with `source`; returns its id.
    fn event(conn: &Connection, source: Option<&str>) -> String {
        let id = rannoch_core::clock::new_id().to_string();
        let sql = "INSERT INTO _events (id, source, ty, data, run_at, status)
            VALUES (?1, ?2, 1, '{}', NULL, 0)";
        conn.execute(sql, params![id, source]).unwrap();
        id
    }

    fn via(table: &str, from: &str, to: &str) -> Via {
        (table.to_owned(), from.to_owned(), to.to_owned(), None, None)
    }

    /// d1 cites d2 and d3, d2 cites d4, d4 cites d1, each at 1,000 but d1's cite of d3 at 2,000;
    /// ada wrote d1 and d4. d1 is titled at 1,000 by its first event, and retitled at 2,000 by
    /// an event whose source is the first.
    fn small(conn: &Connection, [titles, cites, wrote]: [&str; 3]) -> [String; 2] {
        let first = event(conn, None);
        let fix = event(conn, Some(&first));
        let title = format!("INSERT INTO {titles} VALUES (?1, ?2, ?3, ?4)");
        conn.execute(&title, params!["d1", "graph notes", first, 1_000])
            .unwrap();
        conn.execute(&title, params!["d1", "graph store notes", fix, 2_000])
            .unwrap();
        let cite = format!("INSERT INTO {cites} VALUES (?1, ?2, ?3)");
        let rows = [("d1", "d2", 1_000), ("d1", "d3", 2_000)];
        for (a, b, at) in rows
            .into_iter()
            .chain([("d2", "d4", 1_000), ("d4", "d1", 1_000)])
        {
            conn.execute(&cite, params![a, b, at]).unwrap();
        }
        if !wrote.is_empty() {
            let wrote = format!("INSERT INTO {wrote} VALUES (?1, ?2)");
            for doc in ["d1", "d4"] {
                conn.execute(&wrote, ["ada", doc]).unwrap();
            }
        }
        [first, fix]
    }

    /// FR-RANNOCH-125-c3: why, a capped walk and as-of reads, of a row, a walk and a node's
    /// edges, over the app's ontology tables.
    #[tokio::test(start_paused = true)]
    async fn fr_rannoch_125_c3() {
        let conn = store(DOCS);
        let [first, fix] = small(&conn, ["doc_titles", "cites", "wrote"]);

        // As of: the row at or before the time, or none before the first.
        let title = |at| as_of(&conn, "doc_titles", "doc", "written", "d1", at).unwrap();
        assert_eq!(title(1_500)["title"], json!("graph notes"));
        assert_eq!(title(9_999)["title"], json!("graph store notes"));
        assert_eq!(title(9_999)["event"], json!(fix));
        assert_eq!(title(999), json!(null));

        // Why: the latest row's event, then its source chain.
        assert_eq!(
            why(&conn, "doc_titles", "doc", "event", "d1").unwrap(),
            [fix, first]
        );
        assert_eq!(
            why(&conn, "doc_titles", "doc", "event", "none").unwrap(),
            Vec::<String>::new()
        );

        // A walk over cites and wrote backwards, each node once at its fewest hops; capped.
        let both = [via("cites", "doc", "cited"), via("wrote", "doc", "author")];
        let (nodes, cut) = walk(&conn, &both, "d1", 2, 10, None).unwrap();
        let hops = |n: &[(String, i64)]| n.iter().map(|(n, h)| (n.clone(), *h)).collect::<Vec<_>>();
        let want = [("ada", 1), ("d2", 1), ("d3", 1), ("d4", 2)].map(|(n, h)| (n.to_owned(), h));
        assert_eq!((hops(&nodes), cut), (want.to_vec(), false));
        assert_eq!(
            walk(&conn, &both, "d1", 2, 2, None).unwrap(),
            (want[..2].to_vec(), true)
        );
        assert!(!walk(&conn, &both, "d1", 2, 4, None).unwrap().1);

        // An as-of walk follows the cites written by then; wrote names no time and is whole.
        let mut timed = both.clone();
        timed[0].3 = Some("written".to_owned());
        let then = walk(&conn, &timed, "d1", 2, 10, Some(1_500)).unwrap().0;
        let want_then = [("ada", 1), ("d2", 1), ("d4", 2)].map(|(n, h)| (n.to_owned(), h));
        assert_eq!(hops(&then), want_then);
        let now = walk(&conn, &timed, "d1", 2, 10, Some(9_999)).unwrap();
        assert_eq!(now, (want.to_vec(), false));
        assert_eq!(walk(&conn, &timed, "d1", 2, 10, None).unwrap(), now);

        // A node's edges as of a time: the rows written by then, oldest first.
        let cited = |at| {
            let rows = edges(&conn, "cites", "doc", "written", "d1", at).unwrap();
            rows.iter().map(|r| r["cited"].clone()).collect::<Vec<_>>()
        };
        assert_eq!(cited(999), Vec::<serde_json::Value>::new());
        assert_eq!(cited(1_500), [json!("d2")]);
        assert_eq!(cited(9_999), [json!("d2"), json!("d3")]);
    }

    /// d1 titled "graph notes" by an event at 1,000, valid from 1,000, and retitled "graph store
    /// notes" by an event at 2,000, valid from 1,500: learned late.
    fn late(conn: &Connection) {
        let title = "INSERT INTO doc_titles VALUES ('d1', ?1, ?2, ?3)";
        for (name, recorded, valid) in [
            ("graph notes", 1_000, 1_000),
            ("graph store notes", 2_000, 1_500),
        ] {
            let id = uuid::Builder::from_unix_timestamp_millis(recorded, &[0; 10]).into_uuid();
            conn.execute(title, params![name, id.to_string(), valid])
                .unwrap();
        }
    }

    /// 01a219a7-4cc4-7d50-b375-8fdf0d724ded: an as-of read on the recorded-time column, the
    /// writing event's v7 id, returns the latest row whose id is at or before t's v7 bound.
    #[tokio::test(start_paused = true)]
    async fn criterion_01a219a7_as_of_by_recorded_time() {
        let conn = store(DOCS);
        late(&conn);
        let title =
            |at| as_of(&conn, "doc_titles", "doc", "event", "d1", at).unwrap()["title"].clone();
        assert_eq!(title(-1), json!(null));
        assert_eq!(title(999), json!(null));
        assert_eq!(title(1_000), json!("graph notes"));
        assert_eq!(title(1_999), json!("graph notes"));
        assert_eq!(title(2_000), json!("graph store notes"));
    }

    /// #285: `edges` on a time column of v7 ids gives the rows recorded at or before `at`, by the
    /// rule `as_of` reads them by.
    #[tokio::test(start_paused = true)]
    async fn edges_by_recorded_time() {
        let conn = store(DOCS);
        late(&conn);
        let titles = |at| {
            let rows = edges(&conn, "doc_titles", "doc", "event", "d1", at).unwrap();
            rows.iter().map(|r| r["title"].clone()).collect::<Vec<_>>()
        };
        let none: [serde_json::Value; 0] = [];
        assert_eq!(titles(-1), none);
        assert_eq!(titles(999), none);
        assert_eq!(titles(1_000), [json!("graph notes")]);
        assert_eq!(titles(1_999), [json!("graph notes")]);
        let both = [json!("graph notes"), json!("graph store notes")];
        assert_eq!(titles(2_000), both);
    }

    /// 01a219a7-4cc4-7d50-b375-8feda7bb8f31: an as-of read on the valid-time column returns
    /// the row valid at t, whenever it was recorded.
    #[tokio::test(start_paused = true)]
    async fn criterion_01a219a7_as_of_by_valid_time() {
        let conn = store(DOCS);
        late(&conn);
        let title =
            |at| as_of(&conn, "doc_titles", "doc", "written", "d1", at).unwrap()["title"].clone();
        assert_eq!(title(999), json!(null));
        assert_eq!(title(1_000), json!("graph notes"));
        assert_eq!(title(1_499), json!("graph notes"));
        assert_eq!(title(1_500), json!("graph store notes"));
    }

    /// 01a216c8-b0d1-76f2-b5b2-b39d928247e3: the same utils on another app's tables and
    /// columns give the same answers.
    #[tokio::test(start_paused = true)]
    async fn criterion_01a216c8_utils_work_on_variable_tables_and_columns() {
        let (docs, papers) = (store(DOCS), store(PAPERS));
        let [_, fix] = small(&docs, ["doc_titles", "cites", "wrote"]);
        let [_, fixed] = small(&papers, ["paper", "refs", ""]);

        let title = as_of(&docs, "doc_titles", "doc", "written", "d1", 1_500).unwrap();
        let name = as_of(&papers, "paper", "pid", "at_ms", "d1", 1_500).unwrap();
        assert_eq!(
            (&title["title"], &name["name"]),
            (&json!("graph notes"), &json!("graph notes"))
        );
        assert_eq!(
            why(&docs, "doc_titles", "doc", "event", "d1").unwrap()[0],
            fix
        );
        assert_eq!(
            why(&papers, "paper", "pid", "by_event", "d1").unwrap()[0],
            fixed
        );
        let reached = |conn, v: Via| walk(conn, &[v], "d1", 3, 10, None).unwrap();
        assert_eq!(
            reached(&docs, via("cites", "doc", "cited")),
            reached(&papers, via("refs", "src", "dst"))
        );
    }

    /// 01a216c8-b138-7ce1-8599-45d05b451b2c: the scoring tools on another app's tables and
    /// columns give the same scores.
    #[tokio::test(start_paused = true)]
    async fn criterion_01a216c8_scoring_tools_work_on_variable_tables_and_columns() {
        let (docs, papers) = (store(DOCS), store(PAPERS));
        small(&docs, ["doc_titles", "cites", "wrote"]);
        small(&papers, ["paper", "refs", ""]);
        let scored = |conn, scorer, options: serde_json::Value| {
            let scores = score(conn, scorer, &options, "d1").unwrap();
            let nodes = scores["nodes"].as_array().unwrap().iter();
            let nodes = nodes.map(|n| (n["id"].as_str().unwrap().to_owned(), n["score"].as_f64()));
            (
                nodes.map(|(id, s)| (id, s.unwrap())).collect::<Vec<_>>(),
                scores["cut"].clone(),
            )
        };
        let ln2 = 2f64.ln().recip();
        // d1 meets d2, d3 and d4, d2 meets d4, read both ways; a weighed case's row weighs its
        // time: d1 to d3 2,000, the rest 1,000.
        let cases = [
            (
                Scorer::Katz,
                false,
                json!({ "hops": 2, "beta": 0.5, "cap": 10 }),
                vec![("d2", 0.75), ("d4", 0.75), ("d3", 0.5)],
            ),
            (
                Scorer::Katz,
                true,
                json!({ "hops": 2, "beta": 0.0005, "cap": 10 }),
                vec![("d3", 1.0), ("d2", 0.75), ("d4", 0.75)],
            ),
            (
                Scorer::PageRank,
                false,
                json!({ "hops": 2, "restart": 0.5, "cap": 10 }),
                vec![("d2", 5.0 / 48.0), ("d4", 5.0 / 48.0), ("d3", 1.0 / 12.0)],
            ),
            (
                Scorer::PageRank,
                true,
                json!({ "hops": 2, "restart": 0.5, "cap": 10 }),
                vec![("d3", 0.125), ("d2", 5.0 / 64.0), ("d4", 5.0 / 64.0)],
            ),
            (
                Scorer::Shared,
                false,
                json!({ "rare": false, "cap": 10 }),
                vec![("d2", 1.0), ("d4", 1.0)],
            ),
            (
                Scorer::Shared,
                false,
                json!({ "rare": true, "cap": 1 }),
                vec![("d2", ln2)],
            ),
            (
                Scorer::Shared,
                true,
                json!({ "rare": true, "cap": 10 }),
                vec![("d2", 1e6 / 2_000f64.ln()), ("d4", 1e6 / 2_000f64.ln())],
            ),
            (
                Scorer::Learned,
                true,
                json!({ "cap": 10 }),
                vec![("d3", 2_000.0), ("d2", 1_000.0), ("d4", 1_000.0)],
            ),
        ];
        for (scorer, weighed, mut options, want) in cases {
            let mut via = |table: &str, from: &str, to: &str, weight: &str| {
                let mut cols = json!({ "from": from, "to": to });
                if weighed {
                    cols["weight"] = json!(weight);
                }
                options["via"] = json!({ table: cols });
                options.clone()
            };
            let mine = scored(&docs, scorer, via("cites", "doc", "cited", "written"));
            let theirs = scored(&papers, scorer, via("refs", "src", "dst", "at_ms"));
            assert_eq!(mine, theirs, "{scorer:?}");
            let got: Vec<(&str, f64)> = mine.0.iter().map(|(id, s)| (id.as_str(), *s)).collect();
            assert_eq!(got.len(), want.len(), "{scorer:?} {got:?}");
            for ((id, s), (want_id, want_s)) in got.iter().zip(&want) {
                assert_eq!(id, want_id, "{scorer:?} {got:?}");
                assert!((s - want_s).abs() < 1e-12, "{scorer:?} {got:?}");
            }
            assert_eq!(mine.1, json!(options["cap"] == json!(1)), "{scorer:?}");
        }
    }

    /// Asserts that `failed` is SQLite's own error naming `column` through the table's alias.
    fn names(failed: &impl ToString, column: &str) {
        let failed = failed.to_string();
        let named = format!("no such column: t.{column} ");
        assert!(failed.starts_with(&named), "{failed}");
    }

    /// #264: `as_of` with a column its table lacks, the key and then the time, fails naming it.
    #[tokio::test(start_paused = true)]
    async fn as_of_with_a_misnamed_column_fails_naming_it() {
        let conn = store(DOCS);
        small(&conn, ["doc_titles", "cites", "wrote"]);
        let key = as_of(&conn, "doc_titles", "dco", "written", "d1", 1_500);
        names(&key.unwrap_err(), "dco");
        let time = as_of(&conn, "doc_titles", "doc", "tme", "d1", 1_500);
        names(&time.unwrap_err(), "tme");
    }

    /// #264: `edges` with a `from` its table lacks fails naming it.
    #[tokio::test(start_paused = true)]
    async fn edges_with_a_misnamed_column_fails_naming_it() {
        let conn = store(DOCS);
        small(&conn, ["doc_titles", "cites", "wrote"]);
        let from = edges(&conn, "cites", "dco", "written", "d1", 1_500);
        names(&from.unwrap_err(), "dco");
    }

    /// #264: `why` with an `event` its table lacks fails naming it.
    #[tokio::test(start_paused = true)]
    async fn why_with_a_misnamed_column_fails_naming_it() {
        let conn = store(DOCS);
        small(&conn, ["doc_titles", "cites", "wrote"]);
        let event = why(&conn, "doc_titles", "doc", "evnt", "d1");
        names(&event.unwrap_err(), "evnt");
    }

    /// #264: `katz` with a `weight` its table lacks fails naming it.
    #[tokio::test(start_paused = true)]
    async fn katz_with_a_misnamed_column_fails_naming_it() {
        let conn = store(DOCS);
        small(&conn, ["doc_titles", "cites", "wrote"]);
        let options = json!({ "via": { "cites": { "from": "doc", "to": "cited",
            "weight": "wieght" } }, "hops": 2, "beta": 0.5, "cap": 10 });
        let weight = score(&conn, Scorer::Katz, &options, "d1");
        names(&weight.unwrap_err(), "wieght");
    }

    /// The toy's xorshift, so the graph below is the toy's.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            usize::try_from(self.0 % u64::try_from(n).unwrap()).unwrap()
        }
    }

    /// The same walk done in Rust, breadth first, one row at a time.
    fn bfs(conn: &Connection, root: &str, via: &[Via], hops: i64) -> Vec<(String, i64)> {
        let mut seen = HashMap::from([(root.to_owned(), 0)]);
        let mut queue = VecDeque::from([(root.to_owned(), 0)]);
        while let Some((node, depth)) = queue.pop_front() {
            if depth == hops {
                continue;
            }
            for (table, from, to, ..) in via {
                let sql = format!("SELECT {to} FROM {table} WHERE {from} = ?1");
                let mut st = conn.prepare(&sql).unwrap();
                let far = st.query_map([&node], |r| r.get::<_, String>(0)).unwrap();
                for far in far.map(Result::unwrap) {
                    seen.entry(far.clone()).or_insert_with(|| {
                        queue.push_back((far, depth + 1));
                        depth + 1
                    });
                }
            }
        }
        let mut out: Vec<_> = seen.into_iter().filter(|(n, _)| n != root).collect();
        out.sort_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
        out
    }

    /// A capped walk equals a breadth-first walk in Rust on 50 roots of a graph of 2,000 people
    /// and 8,000 docs, 2 hops over cites and wrote backwards, and a cap of 10 cuts and says so.
    #[tokio::test(start_paused = true)]
    async fn a_capped_walk_equals_a_breadth_first_walk() {
        let (people, docs) = (2_000, 8_000);
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut conn = store(DOCS);
        let tx = conn.transaction().unwrap();
        for d in 0..docs {
            let doc = format!("d{d}");
            let author = format!("p{}", rng.below(people));
            tx.execute("INSERT INTO wrote VALUES (?1, ?2)", [&author, &doc])
                .unwrap();
            for _ in 0..d.min(5) {
                let cited = format!("d{}", rng.below(d));
                tx.execute(
                    "INSERT OR IGNORE INTO cites (doc, cited) VALUES (?1, ?2)",
                    [&doc, &cited],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();
        let both = [via("cites", "doc", "cited"), via("wrote", "doc", "author")];
        let mut cut_seen = false;
        for r in 0..50 {
            let root = format!("d{}", docs - 1 - r * 7);
            let full = bfs(&conn, &root, &both, 2);

            let whole = walk(&conn, &both, &root, 2, 1_000_000, None).unwrap();
            let (capped, cut) = walk(&conn, &both, &root, 2, 10, None).unwrap();

            assert_eq!(whole, (full.clone(), false), "root {root}");
            assert_eq!(capped, full[..10.min(full.len())], "root {root}");
            assert_eq!(cut, full.len() > 10, "root {root}");
            cut_seen |= cut;
        }
        assert!(cut_seen);
    }

    /// A store with two tables of links that name a weight and a time.
    fn linked() -> Connection {
        store(
            "CREATE TABLE a (src TEXT, dst TEXT, weight REAL, at_ms INTEGER);
            CREATE TABLE b (src TEXT, dst TEXT, weight REAL, at_ms INTEGER)",
        )
    }

    /// `table`'s via, naming a weight and a time.
    fn weighed(table: &str, from: &str, to: &str) -> Via {
        let col = |c: &str| Some(c.to_owned());
        (
            table.to_owned(),
            from.to_owned(),
            to.to_owned(),
            col("at_ms"),
            col("weight"),
        )
    }

    /// The nodes a walk reaches, in order.
    fn reached(walked: &(Vec<(String, i64)>, bool)) -> Vec<&str> {
        walked.0.iter().map(|(n, _)| n.as_str()).collect()
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-774a-b5a4-1205ed5f9cc4: a link whose rows sum to zero is not
    /// followed.
    #[tokio::test(start_paused = true)]
    async fn a_link_whose_rows_sum_to_zero_is_not_followed() {
        let conn = linked();
        let rows = "INSERT INTO a VALUES ('x', 'y', 1, 0), ('x', 'y', -1, 0), ('x', 'z', 1, 0)";
        conn.execute_batch(rows).unwrap();
        let via = [weighed("a", "src", "dst")];
        let walked = walk(&conn, &via, "x", 1, 10, None).unwrap();
        assert_eq!(reached(&walked), ["z"]);
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-7fab-92f4-f0fec8512521: a walk as of a time before the ending
    /// row still follows the link, and both rows are still there.
    #[tokio::test(start_paused = true)]
    async fn a_walk_as_of_a_time_before_the_ending_row_still_follows_the_link() {
        let conn = linked();
        conn.execute_batch("INSERT INTO a VALUES ('x', 'y', 1, 100), ('x', 'y', -1, 200)")
            .unwrap();
        let via = [weighed("a", "src", "dst")];
        let at = |at| walk(&conn, &via, "x", 1, 10, Some(at)).unwrap();
        assert_eq!(reached(&at(150)), ["y"]);
        assert_eq!(reached(&at(250)), [] as [&str; 0]);
        let held: i64 = conn
            .query_row("SELECT count(*) FROM a", [], |r| r.get(0))
            .unwrap();
        assert_eq!(held, 2);
    }

    /// The walk done in plain Rust from `rows` of each table, `(table, src, dst, weight, at)`,
    /// followed from the first column to the second, each link summed within its own table.
    fn plain(
        rows: &[(&str, String, String, i64, i64)],
        swapped: &str,
        root: &str,
        hops: i64,
        cap: usize,
        at: Option<i64>,
    ) -> Vec<(String, i64)> {
        let mut sums: HashMap<(&str, &str, &str), i64> = HashMap::new();
        for (table, src, dst, weight, time) in rows {
            if at.is_none_or(|at| *time <= at) {
                let (from, to) = if table == &swapped {
                    (dst, src)
                } else {
                    (src, dst)
                };
                *sums.entry((table, from, to)).or_default() += weight;
            }
        }
        let mut seen = HashMap::from([(root, 0)]);
        let mut queue = VecDeque::from([(root, 0)]);
        while let Some((node, depth)) = queue.pop_front() {
            if depth == hops {
                continue;
            }
            for ((_, from, to), sum) in &sums {
                if *from == node && *sum != 0 && !seen.contains_key(to) {
                    seen.insert(to, depth + 1);
                    queue.push_back((to, depth + 1));
                }
            }
        }
        let mut out: Vec<_> = seen.into_iter().filter(|(n, _)| *n != root).collect();
        out.sort_by(|a, b| (a.1, a.0).cmp(&(b.1, b.0)));
        out.truncate(cap);
        out.into_iter().map(|(n, d)| (n.to_owned(), d)).collect()
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-711a-88ee-506357340946: a walk over links some of which have
    /// ended equals the plain walk, over two tables, one read backwards, with and without a cap
    /// and a time.
    #[tokio::test(start_paused = true)]
    async fn a_walk_over_links_some_of_which_have_ended_equals_a_plain_calculation() {
        let conn = linked();
        let mut rng = Rng(0x2545_f491_4f6c_dd1d);
        let node = |rng: &mut Rng| format!("n{}", rng.below(30));
        let mut rows = Vec::new();
        for _ in 0..400 {
            let table = ["a", "b"][rng.below(2)];
            let (src, dst) = (node(&mut rng), node(&mut rng));
            let weight = if rng.below(3) == 0 { -1 } else { 1 };
            let at = i64::try_from(rng.below(200)).unwrap();
            let sql = format!("INSERT INTO {table} VALUES (?1, ?2, ?3, ?4)");
            conn.execute(&sql, params![src, dst, weight, at]).unwrap();
            rows.push((table, src, dst, weight, at));
        }
        let via = [weighed("a", "src", "dst"), weighed("b", "dst", "src")];
        let mut ended = 0;
        for root in ["n1", "n2", "n3", "n4", "n5", "n6"] {
            for hops in 1..=3 {
                for cap in [4, 1_000] {
                    for at in [Some(50), Some(100), Some(150), None] {
                        let got = walk(&conn, &via, root, hops, cap, at).unwrap().0;
                        let want = plain(&rows, "b", root, hops, cap, at);
                        assert_eq!(got, want, "{root} {hops} {cap} {at:?}");
                        let every = [via[0].clone(), via[1].clone()]
                            .map(|(table, from, to, time, _)| (table, from, to, time, None));
                        ended += usize::from(
                            walk(&conn, &every, root, hops, cap, at).unwrap().0 != want,
                        );
                    }
                }
            }
        }
        // The rows do end links: walking them as today gives other walks.
        assert!(ended > 0);
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-7800-adea-3a65259a5687: a via table that names no weight is
    /// walked as before.
    #[tokio::test(start_paused = true)]
    async fn a_via_table_with_no_weight_is_walked_as_before() {
        let conn = linked();
        conn.execute_batch("INSERT INTO a VALUES ('x', 'y', 1, 0), ('x', 'y', -1, 0)")
            .unwrap();
        let via = [via("a", "src", "dst")];
        assert_eq!(
            reached(&walk(&conn, &via, "x", 1, 10, None).unwrap()),
            ["y"]
        );
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-76ff-b278-bda2e55d10db: a null weight counts as 0, in a walk
    /// and in the scoring tools.
    #[tokio::test(start_paused = true)]
    async fn a_null_weight_counts_as_0() {
        let conn = linked();
        let rows =
            "INSERT INTO a VALUES ('x', 'y', NULL, 0), ('x', 'z', NULL, 0), ('x', 'z', 1, 0)";
        conn.execute_batch(rows).unwrap();
        let via = [weighed("a", "src", "dst")];
        assert_eq!(
            reached(&walk(&conn, &via, "x", 1, 10, None).unwrap()),
            ["z"]
        );
        let options = json!({ "via": { "a": { "from": "src", "to": "dst", "weight": "weight" } },
            "cap": 10 });
        let scores = score(&conn, Scorer::Learned, &options, "x").unwrap();
        let scores: Vec<(&str, f64)> = scores["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| (n["id"].as_str().unwrap(), n["score"].as_f64().unwrap()))
            .collect();
        assert_eq!(scores, [("z", 1.0), ("y", 0.0)]);
    }

    /// FR-RANNOCH-136, 01a237c6-c32f-7a43-bec2-77077bc19b88: page rank passes nothing from a node
    /// whose weights sum to zero.
    #[tokio::test(start_paused = true)]
    async fn pagerank_passes_nothing_from_a_node_whose_weights_sum_to_zero() {
        let conn = linked();
        let rows = "INSERT INTO a VALUES ('x', 'y', 1, 0), ('x', 'y', -1, 0),
            ('x', 'z', 1, 0), ('x', 'z', -1, 0)";
        conn.execute_batch(rows).unwrap();
        let options = json!({ "via": { "a": { "from": "src", "to": "dst", "weight": "weight" } },
            "hops": 2, "restart": 0.5, "cap": 10 });
        let scores = score(&conn, Scorer::PageRank, &options, "x").unwrap();
        for node in scores["nodes"].as_array().unwrap() {
            assert!(node["score"].as_f64().unwrap().is_finite(), "{node}");
        }
    }
}
