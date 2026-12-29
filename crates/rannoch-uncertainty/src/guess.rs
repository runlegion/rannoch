//! Have we been here before, and how did it go? What is kept, read back.

use std::collections::BTreeMap;

use rusqlite::{Connection, params};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::keep::sql;
use crate::kind::{Kind, Right, Worked};
use crate::queries;

/// What happened before, for each way another case can be like the one asked about. The ways are
/// never added together.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Guess {
    /// One for each way the kind names, in its order.
    pub ways: Vec<Way>,
}

/// What happened in the cases that are alike in one way.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Way {
    /// The way's name, as the kind gives it.
    pub way: String,
    /// What is the same in all of them.
    pub alike: String,
    /// Each act that was done, or predicted, by name. None when nobody has been here.
    pub acts: Vec<Act>,
}

/// How one act has gone.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Act {
    /// The act, as the kind names it.
    pub act: String,
    /// How many times it worked.
    pub worked: usize,
    /// Each time it did not, oldest first.
    pub failed: Vec<Sighting>,
    /// How many times somebody looked and could not tell.
    pub could_not_tell: usize,
    /// What was seen where two who saw one thing differ. In no count.
    pub disputed: Vec<Sighting>,
    /// What a predictor said of its own prediction. In no count, and the prediction is still not
    /// seen.
    pub own_word: Vec<Sighting>,
    /// How many predictions nobody else has seen the end of.
    pub not_seen: usize,
}

/// What somebody saw.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Sighting {
    /// What happened, as they told it.
    pub happened: Value,
    /// What was so at the time, as the kind gives it.
    pub around: Value,
    /// Who saw it.
    pub source: String,
    /// When they saw it, in milliseconds.
    pub at: i64,
}

/// A prediction that said how sure it was, and whether it came true.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Claim {
    /// How sure it was, from 0 to 1.
    pub sure: f64,
    /// Whether it came true, by somebody other than who made it.
    pub came_true: bool,
}

/// One thing that was done, or predicted, with everything seen of it.
struct Been<K: Kind> {
    case: K::Case,
    looks: Vec<Look>,
}

/// One sighting as it is kept.
struct Look {
    happened: String,
    source: String,
    at: i64,
    /// Whether who saw it is who predicted it.
    own: bool,
}

fn read<T: DeserializeOwned>(json: &str) -> Result<T, String> {
    serde_json::from_str(json).map_err(|e| e.to_string())
}

/// Everything done, or predicted, that is alike in the way `way`, by `alike`.
fn been<K: Kind>(conn: &Connection, way: &str, alike: &str) -> Result<Vec<Been<K>>, String> {
    let key = params![K::NAME, way, alike];
    let mut all = Vec::new();
    let mut standing = BTreeMap::new();

    let mut select = conn.prepare_cached(queries::PREDICTIONS).map_err(sql)?;
    let mut rows = select.query(key).map_err(sql)?;
    while let Some(row) = rows.next().map_err(sql)? {
        let (id, about): (String, String) = (row.get(0).map_err(sql)?, row.get(1).map_err(sql)?);
        standing.insert(id, all.len());
        let case = read(&about)?;
        let looks = Vec::new();
        all.push(Been { case, looks });
    }

    let mut select = conn.prepare_cached(queries::ANSWERS).map_err(sql)?;
    let mut rows = select.query(key).map_err(sql)?;
    let mut taken_back = BTreeMap::new();
    while let Some(row) = rows.next().map_err(sql)? {
        let id: String = row.get(0).map_err(sql)?;
        let look = look(row, row.get(5).map_err(sql)?).map_err(sql)?;
        if let Some(&n) = standing.get(&id) {
            let been: &mut Been<K> = &mut all[n];
            been.looks.push(look);
        } else if !look.own {
            // The prediction was taken back. What others saw of it happened all the same, and
            // is still one thing; the predictor's own word goes with the prediction.
            if let Some(&n) = taken_back.get(&id) {
                let been: &mut Been<K> = &mut all[n];
                been.looks.push(look);
            } else {
                let about: String = row.get(1).map_err(sql)?;
                taken_back.insert(id, all.len());
                let case = read(&about)?;
                let looks = vec![look];
                all.push(Been { case, looks });
            }
        }
    }

    let mut select = conn.prepare_cached(queries::ALONE).map_err(sql)?;
    let mut rows = select.query(key).map_err(sql)?;
    while let Some(row) = rows.next().map_err(sql)? {
        let about: String = row.get(1).map_err(sql)?;
        let case = read(&about)?;
        let looks = vec![look(row, false).map_err(sql)?];
        all.push(Been { case, looks });
    }
    Ok(all)
}

/// The sighting in `row`: what happened, who saw it and when are its columns 2, 3 and 4.
fn look(row: &rusqlite::Row<'_>, own: bool) -> rusqlite::Result<Look> {
    Ok(Look {
        happened: row.get(2)?,
        source: row.get(3)?,
        at: row.get(4)?,
        own,
    })
}

impl Act {
    /// Adds one thing that was done, or predicted, and what was seen of it.
    fn add<K: Kind>(&mut self, been: &Been<K>) -> Result<(), String> {
        let around = K::around(&been.case);
        let mut looked = false;
        let mut told = Vec::new();
        for look in &been.looks {
            let sighting = Sighting {
                happened: read(&look.happened)?,
                around: around.clone(),
                source: look.source.clone(),
                at: look.at,
            };
            if look.own {
                self.own_word.push(sighting);
                continue;
            }
            looked = true;
            match K::worked(&been.case, &read(&look.happened)?) {
                Worked::Yes => told.push((true, sighting)),
                Worked::No => told.push((false, sighting)),
                Worked::CouldNotTell => {}
            }
        }
        let worked = told.iter().any(|(worked, _)| *worked);
        let failed = told.iter().any(|(worked, _)| !worked);
        match (worked, failed) {
            (true, true) => self.disputed.extend(told.into_iter().map(|(_, s)| s)),
            (true, false) => self.worked += 1,
            // Several who saw it fail saw one failure: the first to see it is shown.
            (false, true) => self.failed.extend(told.into_iter().map(|(_, s)| s).take(1)),
            (false, false) if looked => self.could_not_tell += 1,
            (false, false) => self.not_seen += 1,
        }
        Ok(())
    }
}

/// What happened before in each way another case can be like `case`.
pub(crate) fn guess<K: Kind>(conn: &Connection, case: &K::Case) -> Result<Guess, String> {
    let mut ways = Vec::new();
    for (way, alike) in K::alike(case) {
        let mut acts = BTreeMap::<String, Act>::new();
        for been in been::<K>(conn, way, &alike)? {
            let name = K::act(&been.case);
            let act = acts.entry(name.clone()).or_default();
            act.act = name;
            act.add(&been)?;
        }
        for act in acts.values_mut() {
            act.failed.sort_by_key(|s| s.at);
        }
        ways.push(Way {
            way: way.to_owned(),
            alike,
            acts: acts.into_values().collect(),
        });
    }
    Ok(Guess { ways })
}

/// Each prediction of the kind `K` that said how sure it was, and whether it came true, oldest
/// first. One of an amount is missed by more or less and is left out. One nobody else has seen the end of is left out, as is one whose witnesses differ or
/// could not tell, and anything seen before it was predicted.
///
/// `conn` is a connection to the app's store, as `rannoch_store::Store::connection` opens.
///
/// # Errors
///
/// A read the store fails, or a prediction or a sighting that no longer reads as the kind's types.
pub fn claims<K: Kind>(conn: &Connection) -> Result<Vec<Claim>, String> {
    let mut select = conn.prepare_cached(queries::CLAIMS).map_err(sql)?;
    let mut rows = select.query([K::NAME]).map_err(sql)?;
    // Each claim with what its witnesses make of it: none once two of them differ.
    let mut found: Vec<(String, f64, Option<bool>)> = Vec::new();
    while let Some(row) = rows.next().map_err(sql)? {
        let id: String = row.get(0).map_err(sql)?;
        let sure: f64 = row.get(1).map_err(sql)?;
        let says: String = row.get(2).map_err(sql)?;
        let happened: String = row.get(3).map_err(sql)?;
        let came_true = match K::right(&read(&says)?, &read(&happened)?) {
            Right::Yes => true,
            Right::No => false,
            Right::MissedBy(_) | Right::CouldNotTell => continue,
        };
        match found.last_mut() {
            Some((last, _, so_far)) if *last == id => {
                if *so_far != Some(came_true) {
                    *so_far = None;
                }
            }
            _ => found.push((id, sure, Some(came_true))),
        }
    }
    let claims = found
        .into_iter()
        .filter_map(|(_, sure, came_true)| came_true.map(|came_true| Claim { sure, came_true }));
    Ok(claims.collect())
}
