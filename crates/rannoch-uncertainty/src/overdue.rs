//! What nobody has looked at. It needs nothing of the witness, so it can say that the witness has
//! died.

use std::collections::BTreeMap;

use rannoch_core::clock;
use rannoch_processor::{Processor, Refused, Registry};
use rannoch_store::Store;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::keep::sql;
use crate::queries;

/// The name of the query.
const NAME: &str = "uncertainty.overdue";
/// How many of each kind are given when no kind is named.
const EACH: usize = 3;

/// What `uncertainty.overdue` takes.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Of {
    /// The kind to give whole; none for a few of every kind.
    #[serde(default)]
    pub kind: Option<String>,
}

/// What is overdue of one kind.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Overdue {
    /// The longest overdue first.
    pub waiting: Vec<Waiting>,
    /// How many more there are.
    pub left_out: usize,
}

/// A prediction whose time is past and that nobody else has seen the end of, with all that
/// whoever looks needs.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Waiting {
    /// The open prediction, to give to the witness.
    pub id: String,
    /// The kind it is of.
    pub kind: String,
    /// The case.
    pub about: Value,
    /// What was predicted.
    pub says: Value,
    /// How sure, when they said.
    pub sure: Option<f64>,
    /// Who predicted it.
    pub by: String,
    /// What would settle it.
    pub settles: String,
    /// Who looks.
    pub looks: String,
    /// When its answer was due, in milliseconds.
    pub due: i64,
}

/// What is overdue, kind by kind: a few of each, or all of `kind`.
pub(crate) fn overdue(
    conn: &Connection,
    kind: Option<&str>,
) -> Result<BTreeMap<String, Overdue>, String> {
    let now = clock::now().as_millisecond();
    let json = |r: &rusqlite::Row<'_>, n: usize| -> rusqlite::Result<Value> {
        let text: String = r.get(n)?;
        Ok(serde_json::from_str(&text).unwrap_or(Value::String(text)))
    };
    let mut select = conn.prepare_cached(queries::OVERDUE).map_err(sql)?;
    let rows = select.query_map(params![now, kind], |r| {
        Ok(Waiting {
            id: r.get(0)?,
            kind: r.get(1)?,
            about: json(r, 2)?,
            says: json(r, 3)?,
            sure: r.get(4)?,
            by: r.get(5)?,
            settles: r.get(6)?,
            looks: r.get(7)?,
            due: r.get(8)?,
        })
    });
    let mut all = BTreeMap::<String, Overdue>::new();
    for waiting in rows.map_err(sql)? {
        let waiting = waiting.map_err(sql)?;
        let of = all.entry(waiting.kind.clone()).or_default();
        if kind.is_some() || of.waiting.len() < EACH {
            of.waiting.push(waiting);
        } else {
            of.left_out += 1;
        }
    }
    Ok(all)
}

struct Looking;

impl Processor for Looking {
    type Input = Of;
    type Output = BTreeMap<String, Overdue>;

    fn query(&self) -> bool {
        true
    }

    fn up(&self, of: Of, _step: Uuid) -> Result<BTreeMap<String, Overdue>, String> {
        let conn = Store::connection().map_err(|e| e.to_string())?;
        overdue(&conn, of.kind.as_deref())
    }

    fn down(&self, _of: Of, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

/// Registers the query `uncertainty.overdue` under `ty`, once for the app: what is overdue, of
/// every kind. Its number goes in a lane with `bypass = true`.
///
/// # Errors
///
/// Its name or number is taken.
pub fn waiting<T: Copy + Into<u16>>(registry: &mut Registry<T>, ty: T) -> Result<(), Refused> {
    registry.register(NAME, ty, Looking)
}
