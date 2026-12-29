//! What is kept: what was predicted, and what was seen. Rows are only added. Each step keeps its
//! own, and its down takes back only that, as rannoch's `docs/queue.md` asks of a processor.

use rannoch_core::clock;
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde::Serialize;
use uuid::Uuid;

use crate::kind::Kind;
use crate::queries;
use crate::steps::{Open, Seen, Thought};

/// `value` as the JSON text that is kept.
fn json<T: Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string(value).map_err(|e| e.to_string())
}

/// Why the store failed, as a step says it.
#[allow(
    clippy::needless_pass_by_value,
    reason = "`map_err` hands it the error"
)]
pub(crate) fn sql(e: rusqlite::Error) -> String {
    e.to_string()
}

/// Now, in milliseconds.
fn now() -> i64 {
    clock::now().as_millisecond()
}

/// Does all of `write`, or none of it. It takes the write lock before it reads, so another writer
/// is waited for: a transaction that reads first cannot wait, and fails at once when somebody has
/// written since.
fn whole(
    conn: &Connection,
    write: impl FnOnce(&Transaction<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate).map_err(sql)?;
    write(&tx)?;
    tx.commit().map_err(sql)
}

/// What the rows `query` finds weigh, and how many there are: a thing stands while they weigh
/// more than nothing, and the count is the next row's turn.
fn standing(conn: &Connection, query: &str, keys: &[&str]) -> Result<(bool, i64), String> {
    let keys = rusqlite::params_from_iter(keys);
    let (weight, turn): (i64, i64) = conn
        .query_row(query, keys, |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(sql)?;
    Ok((weight > 0, turn))
}

/// Keeps each way in which `case`, kept as `id` by `step`, can be like another.
fn keep_alike<K: Kind>(
    conn: &Connection,
    id: &str,
    step: &str,
    case: &K::Case,
) -> Result<(), String> {
    for (way, alike) in K::alike(case) {
        let row = format!("{id}/{step}/{way}/{alike}");
        conn.execute(queries::ALIKE, params![row, id, step, K::NAME, way, alike])
            .map_err(sql)?;
    }
    Ok(())
}

/// This machine is watching for `K` from now, if it was not already.
pub(crate) fn watch<K: Kind>(conn: &Connection) -> Result<(), String> {
    conn.execute(queries::WATCH, params![K::NAME, now()])
        .map_err(sql)?;
    Ok(())
}

/// Keeps what `step` predicts, once however often the step runs. None, and nothing kept, when
/// nothing could ever show whether it was right.
pub(crate) fn predict<K: Kind>(
    conn: &Connection,
    step: Uuid,
    thought: &Thought<K>,
) -> Result<Option<Open>, String> {
    if thought.sure.is_some_and(|s| !(0.0..=1.0).contains(&s)) {
        return Err("how sure a prediction is must be from 0 to 1".to_owned());
    }
    if !K::can_be_seen(&thought.case) {
        return Ok(None);
    }
    let id = step.to_string();
    let due = i64::try_from(K::DUE.as_millis()).map_err(|e| e.to_string())?;
    let (about, says) = (json(&thought.case)?, json(&thought.says)?);
    whole(conn, |tx| {
        let (stands, turn) = standing(tx, queries::PREDICTION, &[&id])?;
        if stands {
            return Ok(());
        }
        let at = now();
        let row = format!("{id}/{turn}");
        let due = at.saturating_add(due);
        let (sure, by) = (thought.sure, &thought.by);
        let kept = params![
            row,
            id,
            K::NAME,
            about,
            says,
            sure,
            by,
            at,
            due,
            K::SETTLES,
            K::LOOKS
        ];
        tx.execute(queries::PREDICT, kept).map_err(sql)?;
        keep_alike::<K>(tx, &id, &id, &thought.case)
    })?;
    Ok(Some(Open(step)))
}

/// Takes back what `step` predicted, or nothing if it kept nothing.
pub(crate) fn withdraw<K: Kind>(conn: &Connection, step: Uuid) -> Result<(), String> {
    let id = step.to_string();
    whole(conn, |tx| {
        let (stands, turn) = standing(tx, queries::PREDICTION, &[&id])?;
        if stands {
            let row = format!("{id}/{turn}");
            tx.execute(queries::WITHDRAW, params![row, id, K::NAME])
                .map_err(sql)?;
        }
        Ok(())
    })
}

/// The one name of what `seen` tells of, whichever step tells it: the prediction it answers, who
/// saw it and what they saw; or, when it stands alone, who saw it and the name they gave it; or
/// the step itself, when it has no name.
fn sighting<K: Kind>(step: Uuid, seen: &Seen<K>) -> Result<String, String> {
    Ok(match (&seen.open, &seen.sighting) {
        (Some(Open(prediction)), _) => {
            format!("{prediction}|{}|{}", seen.source, json(&seen.happened)?)
        }
        (None, Some(name)) => format!("{}|{name}", seen.source),
        (None, None) => step.to_string(),
    })
}

/// The prediction `seen` answers, as it is kept.
fn answered<K: Kind>(seen: &Seen<K>) -> Option<String> {
    seen.open.as_ref().map(|Open(id)| id.to_string())
}

/// Keeps what `step` tells of what somebody saw, once however often the step runs.
pub(crate) fn witness<K: Kind>(
    conn: &Connection,
    step: Uuid,
    seen: &Seen<K>,
) -> Result<(), String> {
    if seen.open.as_ref() == Some(&Open(step)) {
        return Err("the step that made a prediction cannot witness it".to_owned());
    }
    let (id, step) = (sighting(step, seen)?, step.to_string());
    let (about, happened) = (json(&seen.case)?, json(&seen.happened)?);
    whole(conn, |tx| {
        let (stands, turn) = standing(tx, queries::TELLING, &[&id, &step])?;
        if stands {
            return Ok(());
        }
        let row = format!("{id}/{step}/{turn}");
        let predicted = answered(seen);
        let kept = params![
            row,
            id,
            step,
            K::NAME,
            predicted,
            about,
            happened,
            seen.source,
            seen.at
        ];
        tx.execute(queries::TELL, kept).map_err(sql)?;
        if seen.open.is_none() {
            keep_alike::<K>(tx, &id, &step, &seen.case)?;
        }
        Ok(())
    })
}

/// Takes back what `step` told, and nothing any other step did.
pub(crate) fn unwitness<K: Kind>(
    conn: &Connection,
    step: Uuid,
    seen: &Seen<K>,
) -> Result<(), String> {
    let (id, step) = (sighting(step, seen)?, step.to_string());
    whole(conn, |tx| {
        let (stands, turn) = standing(tx, queries::TELLING, &[&id, &step])?;
        if stands {
            let row = format!("{id}/{step}/{turn}");
            let taken = params![row, id, step, K::NAME, answered(seen)];
            tx.execute(queries::UNTELL, taken).map_err(sql)?;
        }
        Ok(())
    })
}
