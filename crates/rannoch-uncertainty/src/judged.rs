//! What there is to judge predictions by: the claims that said how sure they were, and the amounts
//! that were missed. Only what somebody other than the predictor saw, once it was predicted, is in
//! them.

use rusqlite::Connection;

use crate::guess::read;
use crate::keep::sql;
use crate::kind::{Kind, Right};
use crate::queries;

/// What was judged of a kind's predictions, oldest first.
#[derive(Debug, Clone, PartialEq)]
pub struct Judged<T> {
    /// Each that can be judged.
    pub all: Vec<T>,
    /// How many were left out because the case, the prediction, or all that was seen of it no
    /// longer reads as the kind's types.
    pub unreadable: usize,
}

/// A prediction that said how sure it was, and whether it came true.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Claim {
    /// How sure it was, from 0 to 1.
    pub sure: f64,
    /// Whether it came true, by somebody other than who made it.
    pub came_true: bool,
}

/// By how much a prediction of an amount was missed.
#[derive(Debug, Clone, PartialEq)]
pub struct Miss {
    /// By how much. Of several who saw it, the middle one's.
    pub by: f64,
    /// What it speaks with one voice with, as the kind says.
    pub voice: Option<String>,
}

/// One prediction that somebody else has seen the end of.
struct Answered<K: Kind> {
    id: String,
    sure: Option<f64>,
    case: Option<K::Case>,
    says: Option<K::Says>,
    /// What each who saw it makes of it.
    right: Vec<Right>,
    /// Whether something seen of it no longer reads.
    lost: bool,
}

impl<K: Kind> Answered<K> {
    /// Whether nothing can be judged of it because of what no longer reads.
    fn unreadable(&self) -> bool {
        self.case.is_none() || self.says.is_none() || (self.lost && self.right.is_empty())
    }
}

/// Every prediction of the kind that somebody other than the predictor has seen the end of.
fn answered<K: Kind>(conn: &Connection) -> Result<Vec<Answered<K>>, String> {
    let mut select = conn.prepare_cached(queries::JUDGED).map_err(sql)?;
    let mut rows = select.query([K::NAME]).map_err(sql)?;
    let mut all: Vec<Answered<K>> = Vec::new();
    while let Some(row) = rows.next().map_err(sql)? {
        let id: String = row.get(0).map_err(sql)?;
        let known = all.pop_if(|last| last.id == id);
        let mut of = if let Some(known) = known {
            known
        } else {
            let about: String = row.get(2).map_err(sql)?;
            let says: String = row.get(3).map_err(sql)?;
            Answered {
                id,
                sure: row.get(1).map_err(sql)?,
                case: read(&about).ok(),
                says: read(&says).ok(),
                right: Vec::new(),
                lost: false,
            }
        };
        let happened: String = row.get(4).map_err(sql)?;
        match (&of.says, read(&happened)) {
            (Some(says), Ok(happened)) => of.right.push(K::right(says, &happened)),
            _ => of.lost = true,
        }
        all.push(of);
    }
    Ok(all)
}

/// Each prediction of the kind `K` that said how sure it was, and whether it came true, oldest
/// first. One nobody else has seen the end of is left out, as is one whose witnesses differ or
/// could not tell, one of an amount, which is missed by more or less, and anything seen before it
/// was predicted.
///
/// `conn` is a connection to the app's store, as `rannoch_store::Store::connection` opens.
///
/// # Errors
///
/// A read the store fails.
pub fn claims<K: Kind>(conn: &Connection) -> Result<Judged<Claim>, String> {
    let (mut all, mut unreadable) = (Vec::new(), 0);
    for of in answered::<K>(conn)? {
        let Some(sure) = of.sure else { continue };
        if of.unreadable() {
            unreadable += 1;
            continue;
        }
        let came_true = of.right.contains(&Right::Yes);
        if came_true != of.right.contains(&Right::No) {
            all.push(Claim { sure, came_true });
        }
    }
    Ok(Judged { all, unreadable })
}

/// By how much each prediction of an amount of the kind `K` was missed, oldest first: what
/// happened less what was predicted, as [`Kind::right`] gives it. One nobody else has seen the end
/// of is left out, and anything seen before it was predicted. Several who saw it do not dispute
/// it: it has one miss, the middle of theirs, or halfway between the two in the middle.
///
/// # Errors
///
/// A read the store fails.
pub fn misses<K: Kind>(conn: &Connection) -> Result<Judged<Miss>, String> {
    let (mut all, mut unreadable) = (Vec::new(), 0);
    for of in answered::<K>(conn)? {
        if of.unreadable() {
            unreadable += 1;
            continue;
        }
        let amount = |right: &Right| match right {
            Right::MissedBy(by) => Some(*by),
            _ => None,
        };
        let mut by: Vec<f64> = of.right.iter().filter_map(amount).collect();
        by.sort_by(f64::total_cmp);
        if by.is_empty() {
            continue;
        }
        let middle = by.len() / 2;
        let by = if by.len().is_multiple_of(2) {
            f64::midpoint(by[middle - 1], by[middle])
        } else {
            by[middle]
        };
        let voice = of.case.as_ref().and_then(K::voice);
        all.push(Miss { by, voice });
    }
    Ok(Judged { all, unreadable })
}
