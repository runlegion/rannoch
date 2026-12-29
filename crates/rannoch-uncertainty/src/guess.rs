//! Have we been here before, and how did it go? What is kept, read back.

use std::collections::BTreeMap;

use rannoch_core::clock;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::keep::sql;
use crate::kind::{Kind, Right, Worked};
use crate::maths::{Beta, FLAT, Range};
use crate::queries;

/// How many of each different thing that happened a short list keeps, and how many different
/// ones.
const EACH: usize = 3;
const DIFFERENT: usize = 10;

/// What happened before, for each way another case can be like the one asked about. The ways are
/// never added together.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Guess {
    /// `here_<way>` for each way: whether anybody has seen how it went. They are at the top, where
    /// a flow's `if` can test one. There is none for all the ways together: a place is not known
    /// because its act was seen elsewhere.
    #[serde(flatten)]
    pub here: BTreeMap<String, bool>,
    /// One for each way the kind names, in its order.
    pub ways: Vec<Way>,
    /// The rule that stands here, as the kind names it. In no count.
    pub rule: Option<String>,
    /// When this machine first registered the kind, in milliseconds. It was not watching before
    /// that, whatever it has been told of since.
    pub watching_since: Option<i64>,
}

/// Where the cases that are alike in one way stand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Somebody has seen how it went.
    Witnessed,
    /// Nothing could ever show how it goes.
    CanNeverBeSeen,
    /// Somebody looked, and could not tell.
    CouldNotTell,
    /// Nobody has been here.
    NeverHere,
    /// Something is kept, and none of it, or none of what somebody saw, can be read any more.
    Unreadable,
    /// It was predicted, and nobody has seen how it went.
    NotSeenYet,
}

/// What happened in the cases that are alike in one way.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Way {
    /// The way's name, as the kind gives it.
    pub way: String,
    /// What is the same in all of them.
    pub alike: String,
    /// Where they stand: the first that fits, in the order of [`State`].
    pub state: State,
    /// Each act that was done, or predicted, by name.
    pub acts: Vec<Act>,
    /// The acts there are to choose from that nobody has done here.
    pub untried: Vec<String>,
    /// How many cases the kind no longer reads. They are in no act.
    pub unreadable: usize,
}

/// How one act has gone. The counts are from since the thing last changed; what was seen before
/// that is in `before`. `own_word`, `last` and `unreadable` are of both.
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
    /// What was seen where those who saw one thing differ. In no count.
    pub disputed: Vec<Sighting>,
    /// What a predictor said of its own prediction. In no count, and the prediction is still not
    /// seen.
    pub own_word: Vec<Sighting>,
    /// How many predictions nobody else has seen the end of.
    pub not_seen: usize,
    /// How many of those are past their time.
    pub overdue: usize,
    /// How many separate voices the counts come from.
    pub voices: usize,
    /// How often it works. None when nothing has been seen since the thing changed.
    pub often: Option<Often>,
    /// When it was last seen, in milliseconds.
    pub last: Option<i64>,
    /// What was seen before the thing changed. Still true of then, and in no count above.
    pub before: Before,
    /// How many had something seen of them that the kind no longer reads, whatever else was.
    pub unreadable: usize,
    /// How many each list above leaves out.
    pub left_out: LeftOut,
}

/// How an act went before the thing changed.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Before {
    /// How many times it worked.
    pub worked: usize,
    /// Each time it did not, oldest first.
    pub failed: Vec<Sighting>,
    /// How many times somebody looked and could not tell.
    pub could_not_tell: usize,
    /// What was seen where those who saw one thing differ.
    pub disputed: Vec<Sighting>,
    /// How many predictions nobody else has seen the end of.
    pub not_seen: usize,
    /// How many each list leaves out.
    pub left_out: LeftOut,
}

/// How many of each list a short answer leaves out. A whole answer leaves out none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct LeftOut {
    /// Of the failures.
    pub failed: usize,
    /// Of what is disputed.
    pub disputed: usize,
    /// Of the predictors' own words.
    pub own_word: usize,
}

/// How often an act works, by voices: many events that speak with one voice count as one.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Often {
    /// How often, on average, from a start that says nothing.
    pub mean: f64,
    /// The range that holds it nineteen times in twenty.
    #[serde(flatten)]
    pub range: Range,
    /// The share that would have worked if all the unseen had failed.
    pub if_unseen_failed: f64,
    /// The share that would have worked if all the unseen had worked.
    pub if_unseen_worked: f64,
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
    /// None when the kind no longer reads it.
    case: Option<K::Case>,
    /// When its answer is due, when it was predicted.
    due: Option<i64>,
    looks: Vec<Look>,
}

impl<K: Kind> Been<K> {
    /// Adds `look`, once: what one source saw is one sighting, and the earliest time it gave.
    fn see(&mut self, look: Look) {
        let same = |l: &&mut Look| l.source == look.source && l.happened == look.happened;
        if let Some(known) = self.looks.iter_mut().find(same) {
            known.at = known.at.min(look.at);
        } else {
            self.looks.push(look);
        }
    }
}

/// One sighting as it is kept.
struct Look {
    happened: String,
    source: String,
    at: i64,
    /// Whether who saw it is who predicted it.
    own: bool,
}

/// What one voice has said of an act: how many times it worked, how many times it was seen, and
/// how many predictions in that voice nobody has seen the end of.
#[derive(Default)]
struct Voice {
    worked: f64,
    seen: f64,
    unseen: f64,
}

/// An act as it is added up. A case that names no voice has one of its own, by its number.
#[derive(Default)]
struct Tally {
    act: Act,
    voices: BTreeMap<(Option<String>, usize), Voice>,
}

fn read<T: DeserializeOwned>(json: &str) -> Result<T, String> {
    serde_json::from_str(json).map_err(|e| e.to_string())
}

/// Everything done, or predicted, that is alike in the way `way`, by `alike`.
fn been<K: Kind>(conn: &Connection, way: &str, alike: &str) -> Result<Vec<Been<K>>, String> {
    let key = params![K::NAME, way, alike];
    let mut all: Vec<Been<K>> = Vec::new();
    let mut standing = BTreeMap::new();

    let mut select = conn.prepare_cached(queries::PREDICTIONS).map_err(sql)?;
    let mut rows = select.query(key).map_err(sql)?;
    while let Some(row) = rows.next().map_err(sql)? {
        let about: String = row.get(1).map_err(sql)?;
        standing.insert(row.get::<_, String>(0).map_err(sql)?, all.len());
        all.push(Been {
            case: read(&about).ok(),
            due: row.get(2).map_err(sql)?,
            looks: Vec::new(),
        });
    }

    // What others saw of a prediction that was taken back happened all the same, and is still one
    // thing; the predictor's own word goes with the prediction.
    let mut taken_back = BTreeMap::new();
    let mut select = conn.prepare_cached(queries::ANSWERS).map_err(sql)?;
    let mut rows = select.query(key).map_err(sql)?;
    while let Some(row) = rows.next().map_err(sql)? {
        let id: String = row.get(0).map_err(sql)?;
        let look = look(row, row.get(5).map_err(sql)?).map_err(sql)?;
        if let Some(&n) = standing.get(&id) {
            all[n].see(look);
        } else if !look.own {
            seen_of(&mut all, &mut taken_back, id, row, look)?;
        }
    }

    // One thing seen that was told twice, with different endings, is one thing.
    let mut alone = BTreeMap::new();
    let mut select = conn.prepare_cached(queries::ALONE).map_err(sql)?;
    let mut rows = select.query(key).map_err(sql)?;
    while let Some(row) = rows.next().map_err(sql)? {
        let id: String = row.get(0).map_err(sql)?;
        let look = look(row, false).map_err(sql)?;
        seen_of(&mut all, &mut alone, id, row, look)?;
    }
    Ok(all)
}

/// Adds `look` to the thing `id`, which `known` finds in `all`, or makes it with the case in
/// `row`'s column 1.
fn seen_of<K: Kind>(
    all: &mut Vec<Been<K>>,
    known: &mut BTreeMap<String, usize>,
    id: String,
    row: &rusqlite::Row<'_>,
    look: Look,
) -> Result<(), String> {
    let about: String = row.get(1).map_err(sql)?;
    let case = read(&about).ok();
    if let Some(&n) = known.get(&id) {
        // It may have been told again since the kind's types changed: the telling that reads wins.
        all[n].case = all[n].case.take().or(case);
        all[n].see(look);
        return Ok(());
    }
    known.insert(id, all.len());
    all.push(Been {
        case,
        due: None,
        looks: vec![look],
    });
    Ok(())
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

impl Tally {
    /// Adds one thing that was done, or predicted, and what was seen of it: the `n`th, whose
    /// case is `case`. `changed` when the thing has changed since, and `now` in milliseconds.
    fn add<K: Kind>(
        &mut self,
        (n, case, been): (usize, &K::Case, &Been<K>),
        changed: bool,
        now: i64,
    ) -> Result<(), String> {
        let act = &mut self.act;
        let around = K::around(case);
        let (mut looked, mut lost) = (false, false);
        let mut told = Vec::new();
        for look in &been.looks {
            let Ok(happened) = read::<K::Happened>(&look.happened) else {
                lost |= !look.own;
                continue;
            };
            let sighting = Sighting {
                happened: read(&look.happened)?,
                around: around.clone(),
                source: look.source.clone(),
                at: look.at,
            };
            if look.own {
                act.own_word.push(sighting);
                continue;
            }
            looked = true;
            act.last = act.last.max(Some(look.at));
            match K::worked(case, &happened) {
                Worked::Yes => told.push((true, sighting)),
                Worked::No => told.push((false, sighting)),
                Worked::CouldNotTell => {}
            }
        }

        let worked = told.iter().any(|(worked, _)| *worked);
        let failed = told.iter().any(|(worked, _)| !worked);
        let mut told = told.into_iter().map(|(_, sighting)| sighting);
        act.unreadable += usize::from(lost);
        let voice = K::voice(case);
        let voice = if voice.is_some() {
            (voice, 0)
        } else {
            (None, n)
        };
        match (worked, failed) {
            (true, true) if changed => act.before.disputed.extend(told),
            (true, true) => act.disputed.extend(told),
            (true, false) if changed => act.before.worked += 1,
            // Several who saw it fail saw one failure: the first to see it is shown.
            (false, true) if changed => act.before.failed.extend(told.next()),
            (true, false) | (false, true) => {
                let voice = self.voices.entry(voice).or_default();
                voice.seen += 1.0;
                if worked {
                    act.worked += 1;
                    voice.worked += 1.0;
                } else {
                    act.failed.extend(told.next());
                }
            }
            (false, false) if looked && changed => act.before.could_not_tell += 1,
            (false, false) if looked => act.could_not_tell += 1,
            (false, false) if lost => {}
            (false, false) if changed => act.before.not_seen += 1,
            (false, false) => {
                act.not_seen += 1;
                act.overdue += usize::from(been.due.is_some_and(|due| due < now));
                self.voices.entry(voice).or_default().unseen += 1.0;
            }
        }
        Ok(())
    }

    /// The act, with its voices added up.
    fn done(mut self) -> Act {
        let act = &mut self.act;
        let lists = [
            &mut act.failed,
            &mut act.disputed,
            &mut act.own_word,
            &mut act.before.failed,
            &mut act.before.disputed,
        ];
        for list in lists {
            list.sort_by(|a, b| a.at.cmp(&b.at).then_with(|| a.source.cmp(&b.source)));
        }
        let (mut heard, mut worked) = (0.0, 0.0);
        let (mut all, mut low, mut high) = (0.0, 0.0, 0.0);
        for voice in self.voices.values() {
            let of = voice.seen + voice.unseen;
            all += 1.0;
            low += voice.worked / of;
            high += (voice.worked + voice.unseen) / of;
            if voice.seen > 0.0 {
                act.voices += 1;
                heard += 1.0;
                worked += voice.worked / voice.seen;
            }
        }
        if act.voices > 0 {
            let beta = Beta::new(FLAT, worked, heard);
            act.often = Some(Often {
                mean: beta.mean(),
                range: beta.range(0.95),
                if_unseen_failed: low / all,
                if_unseen_worked: high / all,
            });
        }
        self.act
    }
}

/// Keeps the newest few of each different thing that happened, and of only so many different
/// ones, the newest: how many it leaves out. One odd failure is not crowded out by many alike.
fn few(list: &mut Vec<Sighting>) -> usize {
    let whole = list.len();
    let mut kept = BTreeMap::<String, usize>::new();
    let mut newest: Vec<Sighting> = Vec::new();
    for sighting in list.drain(..).rev() {
        let what = sighting.happened.to_string();
        if !kept.contains_key(&what) && kept.len() == DIFFERENT {
            continue;
        }
        let times = kept.entry(what).or_default();
        if *times < EACH {
            *times += 1;
            newest.push(sighting);
        }
    }
    newest.reverse();
    *list = newest;
    whole - list.len()
}

impl Guess {
    /// The same answer with its lists cut short, each saying how many it leaves out. No count,
    /// state, flag or rate moves.
    pub(crate) fn short(mut self) -> Self {
        for act in self.ways.iter_mut().flat_map(|way| &mut way.acts) {
            act.left_out = LeftOut {
                failed: few(&mut act.failed),
                disputed: few(&mut act.disputed),
                own_word: few(&mut act.own_word),
            };
            act.before.left_out = LeftOut {
                failed: few(&mut act.before.failed),
                disputed: few(&mut act.before.disputed),
                own_word: 0,
            };
        }
        self
    }
}

/// Where cases stand: `any` when anything is kept of them, `lost` when none of it reads or
/// somebody saw something that no longer does.
fn state(acts: &[Act], can_be_seen: bool, any: bool, lost: bool) -> State {
    let witnessed = |a: &Act| {
        let before = &a.before;
        let now = a.worked + a.failed.len() + a.disputed.len();
        now + before.worked + before.failed.len() + before.disputed.len() > 0
    };
    if acts.iter().any(witnessed) {
        State::Witnessed
    } else if !can_be_seen {
        State::CanNeverBeSeen
    } else if acts
        .iter()
        .any(|a| a.could_not_tell + a.before.could_not_tell > 0)
    {
        State::CouldNotTell
    } else if !any {
        State::NeverHere
    } else if lost || acts.iter().any(|a| a.unreadable > 0) {
        State::Unreadable
    } else {
        State::NotSeenYet
    }
}

/// What happened before in each way another case can be like `case`.
pub(crate) fn guess<K: Kind>(conn: &Connection, case: &K::Case) -> Result<Guess, String> {
    let now = clock::now().as_millisecond();
    let as_it_is = K::as_it_was(case);
    let (could, can_be_seen) = (K::could(case), K::can_be_seen(case));
    let mut ways = Vec::new();
    for (way, alike) in K::alike(case) {
        let all = been::<K>(conn, way, &alike)?;
        let mut tallies = BTreeMap::<String, Tally>::new();
        let (mut unreadable, mut seen) = (0, false);
        for (n, been) in all.iter().enumerate() {
            let Some(case) = &been.case else {
                unreadable += 1;
                seen |= been.looks.iter().any(|look| !look.own);
                continue;
            };
            let changed = K::as_it_was(case) != as_it_is;
            let tally = tallies.entry(K::act(case)).or_default();
            tally.add((n, case, been), changed, now)?;
        }
        let acts: Vec<Act> = tallies
            .into_iter()
            .map(|(act, tally)| Act {
                act,
                ..tally.done()
            })
            .collect();
        let lost = seen || unreadable == all.len();
        let state = state(&acts, can_be_seen, !all.is_empty(), lost);
        let tried = |name: &String| acts.iter().any(|act| act.act == *name);
        let untried = could.iter().filter(|name| !tried(name)).cloned().collect();
        ways.push(Way {
            way: way.to_owned(),
            alike,
            state,
            acts,
            untried,
            unreadable,
        });
    }
    let watching = conn.query_row(queries::WATCHING, [K::NAME], |r| r.get(0));
    Ok(Guess {
        here: ways
            .iter()
            .map(|w| (format!("here_{}", w.way), w.state == State::Witnessed))
            .collect(),
        ways,
        rule: K::rule(case),
        watching_since: watching.optional().map_err(sql)?,
    })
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
