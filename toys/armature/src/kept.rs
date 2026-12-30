//! How it is kept, and how a question is answered from it. What it asks the store is in `queries.rs`, and nowhere else.
use crate::read::{self, End, Line};
use crate::{Also, Answer, Found, Given, Opened, Refused, Rests, Said, Telling, Word, queries};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params, params_from_iter};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;
use uuid::Uuid;

type R<T> = Result<T, Refused>;
#[allow(clippy::needless_pass_by_value)]
fn broken(e: rusqlite::Error) -> Refused { eprintln!("armature: {e}"); Refused::Broken }

const MOST: usize = 1000;
/// The word that gives a thing its name. What it points to is text, and not a thing.
const NAME: &str = "name";

pub struct Armature { conn: Connection, words: std::collections::HashSet<String>, /** What the made words stand for. */ made: HashMap<String, Vec<Line>>, /** What is asked of each word's table. */ of: HashMap<String, queries::Of>, spoken: String, heard: String, now: Box<dyn Fn() -> String + Send>, id: Box<dyn Fn() -> Uuid + Send> }

/// The last moment of a day, so that a day holds all of itself.
fn whole_day(t: &str) -> String { if t.len() == 10 { format!("{t}T23:59:59.999Z") } else { t.to_owned() } }

/// One telling as it is kept. `said` is the arrow, or the name of the telling that it is about.
struct Kept { kind: String, at: Option<String>, learned: String, says: String, said: String, word: Option<String>, undone: bool }

/// What to do with a telling that has no since.
#[derive(Clone, Copy)]
enum Undated { In = 0, Out = 1, Alone = 2 }
/// Which way an arrow is followed: from its beginning, or from its end.
type Ahead = bool;
/// The other ends of one thing's arrows, each with the tellings that say so.
type Near = Rc<BTreeMap<String, Vec<String>>>;
/// How each thing that can be got to was got to: from what, and by which telling.
type Far = Rc<HashMap<String, (String, Vec<String>)>>;
/// What is behind one line of an answer, looked up only when it is given.
#[derive(Clone)]
enum Behind { Tellings(Vec<String>), Trail { ahead: Ahead, start: String, goal: String }, Nothing }

/// One question being answered: what has been looked up so far, so that nothing is looked up twice.
struct Asking<'a> { arm: &'a Armature, lines: &'a [Line], now: &'a str, near: HashMap<(usize, Ahead, String), Near>, far: HashMap<(usize, Ahead, String), Far>, every: HashMap<usize, Vec<String>> }
impl<'a> Asking<'a> {
    fn new(arm: &'a Armature, lines: &'a [Line], now: &'a str) -> Self { Self { arm, lines, now, near: HashMap::new(), far: HashMap::new(), every: HashMap::new() } }
    fn undated(l: &Line) -> Undated { if l.as_of.is_some() { Undated::Out } else { Undated::In } }
    fn near(&mut self, i: usize, ahead: Ahead, x: &str) -> R<Near> {
        let key = (i, ahead, x.to_owned()); if let Some(n) = self.near.get(&key) { return Ok(n.clone()); }
        // Every arrow has been looked up already: what is not there has none.
        if ahead && self.every.contains_key(&i) { return Ok(Rc::default()); }
        let mut m: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (a, b, name) in self.arm.holds(&self.lines[i], self.now, Self::undated(&self.lines[i]), Some((ahead, x)))? { m.entry(if ahead { b } else { a }).or_default().push(name); }
        for names in m.values_mut() { names.sort(); names.dedup(); }
        let n = Rc::new(m); self.near.insert(key, n.clone()); Ok(n)
    }
    /// Looks up every arrow of the line at once, and gives what they begin at.
    fn every(&mut self, i: usize) -> R<Vec<String>> {
        if !self.every.contains_key(&i) {
            let mut all: BTreeMap<String, BTreeMap<String, Vec<String>>> = BTreeMap::new();
            for (a, b, name) in self.arm.holds(&self.lines[i], self.now, Self::undated(&self.lines[i]), None)? { all.entry(a).or_default().entry(b).or_default().push(name); }
            self.every.insert(i, all.keys().cloned().collect());
            for (a, mut m) in all { for names in m.values_mut() { names.sort(); names.dedup(); } self.near.insert((i, true, a), Rc::new(m)); }
        }
        Ok(self.every[&i].clone())
    }
    fn far(&mut self, i: usize, ahead: Ahead, start: &str) -> R<Far> {
        let key = (i, ahead, start.to_owned()); if let Some(f) = self.far.get(&key) { return Ok(f.clone()); }
        let mut came: HashMap<String, (String, Vec<String>)> = HashMap::new(); let made = self.arm.made.contains_key(&self.lines[i].arrow.word); let mut todo = VecDeque::from([start.to_owned()]);
        while let Some(at) = todo.pop_front() {
            for (n, names) in self.near(i, ahead, &at)?.iter() { if !came.contains_key(n) { came.insert(n.clone(), (at.clone(), if made { names.clone() } else { vec![names[0].clone()] })); if n != start { todo.push_back(n.clone()); } } }
        }
        let f = Rc::new(came); self.far.insert(key, f.clone()); Ok(f)
    }
    /// Where line `i` leads from `x`, or to it, with what is behind each. When the other end is known, only that.
    fn leads(&mut self, i: usize, ahead: Ahead, x: &str, other: Option<&str>) -> R<Vec<(String, Behind)>> {
        if self.lines[i].arrow.keep_going {
            let far = self.far(i, ahead, x)?; let trail = |goal: &str| (goal.to_owned(), Behind::Trail { ahead, start: x.to_owned(), goal: goal.to_owned() });
            return Ok(match other { Some(o) => far.contains_key(o).then(|| trail(o)).into_iter().collect(), None => far.keys().map(|g| trail(g)).collect() });
        }
        let near = self.near(i, ahead, x)?;
        Ok(match other { Some(o) => near.get(o).map(|n| (o.to_owned(), Behind::Tellings(n.clone()))).into_iter().collect(), None => near.iter().map(|(o, n)| (o.clone(), Behind::Tellings(n.clone()))).collect() })
    }
    /// Every way in which all the lines hold.
    fn rows(&mut self) -> R<Vec<(BTreeMap<&'a str, String>, Vec<Behind>)>> {
        let not = |w: &str| Refused::NotUnderstood(w.to_owned()); let lines = self.lines;
        let (nones, mut todo): (Vec<usize>, Vec<usize>) = (0..lines.len()).partition(|i| lines[*i].arrow.from == End::Nothing || lines[*i].arrow.to == End::Nothing);
        let unknowns: BTreeSet<&'a str> = todo.iter().flat_map(|i| [&lines[*i].arrow.from, &lines[*i].arrow.to]).filter_map(|e| if let End::Unknown(n) = e { Some(n.as_str()) } else { None }).collect();
        for i in &nones {
            let a = &lines[*i].arrow; if a.keep_going { return Err(not("nothing is already as far as it goes: leave out the +")); } if a.from == a.to { return Err(not("nothing cannot be at both ends")); }
            for e in [&a.from, &a.to] { if let End::Unknown(n) = e && !unknowns.contains(n.as_str()) { return Err(not("nothing needs to know of what: name the unknown, and say in another line what it is")); } }
        }
        let mut rows: Vec<(BTreeMap<&'a str, String>, Vec<Behind>)> = vec![(BTreeMap::new(), vec![Behind::Nothing; lines.len()])]; let mut bound: BTreeSet<&'a str> = BTreeSet::new();
        while !todo.is_empty() {
            // The line that knows most of its ends goes first, and of those one whose end was given.
            let weight = |i: &usize| { let a = &lines[*i].arrow; [&a.from, &a.to].iter().map(|e| match e { End::Named(_) => 3, End::Unknown(n) if bound.contains(n.as_str()) => 2, _ => 0 }).sum::<i32>() };
            let at = (0..todo.len()).max_by_key(|k| (weight(&todo[*k]), std::cmp::Reverse(*k))).unwrap_or(0); let i = todo.remove(at); let arrow = &lines[i].arrow;
            let mut next = vec![];
            for (names, behind) in rows {
                let is = |e: &End| match e { End::Named(n) => Some(n.clone()), End::Unknown(n) => names.get(n.as_str()).cloned(), End::Nothing => None };
                let pairs: Vec<(String, String, Behind)> = match (is(&arrow.from), is(&arrow.to)) {
                    (Some(a), b) => self.leads(i, true, &a, b.as_deref())?.into_iter().map(|(b, w)| (a.clone(), b, w)).collect(),
                    (None, Some(b)) => self.leads(i, false, &b, None)?.into_iter().map(|(a, w)| (a, b.clone(), w)).collect(),
                    (None, None) => { let mut all = vec![]; for a in self.every(i)? { all.extend(self.leads(i, true, &a, None)?.into_iter().map(|(b, w)| (a.clone(), b, w))); } all }
                };
                for (a, b, why) in pairs {
                    if arrow.from == arrow.to && a != b { continue; }
                    let (mut names, mut behind) = (names.clone(), behind.clone()); behind[i] = why;
                    for (e, x) in [(&arrow.from, a), (&arrow.to, b)] { if let End::Unknown(n) = e { names.insert(n, x); } }
                    next.push((names, behind));
                }
            }
            rows = next; for e in [&arrow.from, &arrow.to] { if let End::Unknown(n) = e { bound.insert(n); } }
        }
        for i in &nones {
            let a = &lines[*i].arrow; let (ahead, end) = if a.to == End::Nothing { (true, &a.from) } else { (false, &a.to) }; let mut kept = vec![];
            for row in rows { let x = match end { End::Named(n) => n, End::Unknown(n) => &row.0[n.as_str()], End::Nothing => continue }; if self.near(*i, ahead, x)?.is_empty() { kept.push(row); } }
            rows = kept;
        }
        Ok(rows)
    }
    fn behind(&mut self, i: usize, b: &Behind) -> R<Vec<Telling>> {
        match b {
            Behind::Nothing => Ok(vec![]), Behind::Tellings(n) => self.arm.all(n),
            Behind::Trail { ahead, start, goal } => {
                let came = self.far(i, *ahead, start)?; let mut names = vec![]; let mut at = goal.clone();
                loop { let (before, name) = came.get(&at).ok_or(Refused::Broken)?; names.push(name.clone()); at.clone_from(before); if at == *start { break; } }
                if *ahead { names.reverse(); }
                self.arm.all(&names.concat())
            }
        }
    }
    /// How many tellings `as of` left out of line `i` for having no since, that might have answered.
    fn left_out(&mut self, i: usize) -> R<usize> {
        let l = &self.lines[i]; if l.as_of.is_none() { return Ok(0); }
        if let Some(parts) = self.arm.parts(l) { let mut n = 0; for p in &parts { n += Asking::new(self.arm, std::slice::from_ref(&Line { arrow: read::Arrow { from: End::Unknown("a".into()), to: End::Unknown("b".into()), ..p.arrow.clone() }, ..p.clone() }), self.now).left_out(0)?; } return Ok(n); }
        let named = |e: &End| if let End::Named(n) = e { Some(n.clone()) } else { None }; let (a, b) = (named(&l.arrow.from), named(&l.arrow.to));
        let (ahead, x, other) = match (a, b) { (Some(a), b) => (true, a, b), (None, Some(b)) => (false, b, None), (None, None) => return Ok(self.arm.held(l, self.now, Undated::Alone, None)?.len()) };
        if !l.arrow.keep_going { return Ok(self.arm.held(l, self.now, Undated::Alone, Some((ahead, &x)))?.iter().filter(|h| other.as_ref().is_none_or(|o| h.1 == *o)).count()); }
        let mut from: BTreeSet<String> = self.far(i, ahead, &x)?.keys().cloned().collect(); from.insert(x); let mut n = 0;
        for x in from { n += self.arm.held(&self.lines[i], self.now, Undated::Alone, Some((ahead, &x)))?.len(); }
        Ok(n)
    }
}

impl Armature {
    /// Armature over the app's own store, in which its migration has been applied, with the words the app uses.
    pub fn new(conn: Connection, words: &[Word]) -> Self {
        let words: Vec<Word> = words.iter().map(Word::lower).collect(); let words = &words[..];
        let made = words; let mut words: std::collections::HashSet<String> = words.iter().map(|w| w.name().to_owned()).collect(); words.insert(NAME.to_owned()); let stands_for = made.iter().filter_map(|w| if let Word::Made(n, _, a) = w { read::lines(a, Given::default()).ok().map(|l| (n.clone(), l)) } else { None }).collect();
        conn.set_prepared_statement_cache_capacity(16 + 4 * words.len());
        let kept: Vec<&str> = made.iter().filter(|w| !matches!(w, Word::Made(..))).map(Word::name).chain([NAME]).collect::<BTreeSet<_>>().into_iter().collect(); let of = kept.iter().map(|w| ((*w).to_owned(), queries::Of::new(w))).collect(); let (spoken, heard) = (queries::spoken(&kept, true), queries::spoken(&kept, false));
        Self { conn, words, made: stands_for, of, spoken, heard, now: Box::new(|| format!("{:.3}", jiff::Timestamp::now())), id: Box::new(Uuid::now_v7) }
    }
    /// The same, with a clock of the caller's.
    pub fn with_clock(mut self, now: impl Fn() -> String + Send + 'static) -> Self { self.now = Box::new(now); self }
    /// The same, with the caller's way to make an id.
    pub fn with_ids(mut self, id: impl Fn() -> Uuid + Send + 'static) -> Self { self.id = Box::new(id); self }

    /// All of what is written until it commits, or none. It waits for another writer before it reads.
    fn whole(&self) -> R<Transaction<'_>> { Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate).map_err(broken) }
    fn word(&self, w: &str) -> R<()> { if w == read::ANY || self.words.contains(w) { Ok(()) } else { Err(Refused::NoSuchWord(w.to_owned())) } }
    fn is(&self, sql: &str, x: &str) -> R<bool> { self.conn.prepare_cached(sql).and_then(|mut q| q.exists([x])).map_err(broken) }
    fn some(&self, sql: &str, v: &[&str]) -> R<Vec<String>> { self.conn.prepare_cached(sql).and_then(|mut q| q.query_map(params_from_iter(v), |r| r.get(0))?.collect()).map_err(broken) }
    fn thing(&self, x: &str) -> R<()> { if self.is(&self.heard, x)? { Ok(()) } else { Err(Refused::NoSuchThing(x.to_owned())) } }
    /// The arrows of `l` that hold, by its times, who says so and from what: from one thing, to one, or all of them.
    fn held(&self, l: &Line, now: &str, undated: Undated, end: Option<(Ahead, &str)>) -> R<Vec<(String, String, String)>> {
        let known = whole_day(l.known.as_deref().unwrap_or(now)); let at = l.as_of.as_deref().map_or_else(|| known.clone(), whole_day);
        let from = serde_json::to_string(&l.sources).map_err(|_| Refused::Broken)?; let read = |r: &Row<'_>| Ok((r.get(0)?, r.get(1)?, r.get(2)?));
        if l.arrow.word == read::ANY {
            let mut all = vec![]; for w in self.of.keys().filter(|w| *w != NAME) { all.extend(self.held(&Line { arrow: read::Arrow { word: w.clone(), ..l.arrow.clone() }, ..l.clone() }, now, undated, end)?); }
            return Ok(all);
        }
        let of = &self.of[&l.arrow.word]; let sql = match end { None => &of.every, Some((true, _)) => &of.ahead, Some((false, _)) => &of.back };
        self.conn.prepare_cached(sql).and_then(|mut q| match end {
            None => q.query_map(params![known, at, undated as i64, l.says, from], read)?.collect(),
            Some((_, x)) => q.query_map(params![known, at, undated as i64, l.says, from, x], read)?.collect(),
        }).map_err(broken)
    }
    /// The arrows that the made word of `l` stands for, each with what `l` says of when, who and from what.
    fn parts(&self, l: &Line) -> Option<Vec<Line>> { Some(self.made.get(&l.arrow.word)?.iter().map(|p| Line { arrow: p.arrow.clone(), ..l.clone() }).collect()) }
    /// `held`, for made words too: one of those holds where all that it is made of does.
    fn holds(&self, l: &Line, now: &str, undated: Undated, end: Option<(Ahead, &str)>) -> R<Vec<(String, String, String)>> {
        let Some(mut parts) = self.parts(l) else { return self.held(l, now, undated, end) };
        if let Some((ahead, x)) = end { let known = End::Unknown(if ahead { "from" } else { "to" }.into()); for p in &mut parts { for e in [&mut p.arrow.from, &mut p.arrow.to] { if *e == known { *e = End::Named(x.to_owned()); } } } }
        let mut asking = Asking::new(self, &parts, now); let mut out = vec![];
        for (names, behind) in asking.rows()? {
            let at = |k: &str, ahead: Ahead| names.get(k).cloned().or_else(|| end.filter(|e| e.0 == ahead).map(|e| e.1.to_owned())).ok_or(Refused::Broken); let (a, b) = (at("from", true)?, at("to", false)?);
            for (i, w) in behind.iter().enumerate() { for t in asking.behind(i, w)? { out.push((a.clone(), b.clone(), t.name)); } }
        }
        Ok(out)
    }
    fn called(&self, name: &str, known: &str) -> R<Vec<String>> { self.some(&queries::called(), &[known, name]) }
    fn itself(&self, x: &str) -> R<bool> { self.is(&self.spoken, x) }
    /// The thing that `x` is, or is the name of. A line with `known` goes in by the names known then, and by today's when there were none.
    fn which(&self, x: &str, known: Option<&str>, also: &mut Vec<Also>) -> R<String> {
        let mut things = self.called(x, &whole_day(known.unwrap_or("9999-12-31")))?; if things.is_empty() && known.is_some() { things = self.called(x, "9999")?; }
        if self.itself(x)? {
            things.retain(|t| t != x); let new = Also { written: x.to_owned(), names: things };
            if !new.names.is_empty() && !also.contains(&new) { also.push(new); }
            return Ok(x.to_owned());
        }
        match things.len() { 0 => Err(Refused::NoSuchThing(x.to_owned())), 1 => Ok(things.remove(0)), _ => Err(Refused::WhichOne(x.to_owned(), things)) }
    }
    /// The thing with the mark `x`, whatever anybody is called.
    fn sure(&self, x: &str, also: &mut Vec<Also>) -> R<()> { let mut names = self.called(x, "9999")?; names.retain(|t| t != x); let new = Also { written: x.to_owned(), names }; if !new.names.is_empty() && !also.contains(&new) { also.push(new); } Ok(()) }
    /// Refuses a name where a thing must be said, so that two things never become one by being called the same.
    fn mark(&self, x: &str, also: &mut Vec<Also>) -> R<()> {
        match self.which(x, None, also) {
            Err(Refused::NoSuchThing(_)) => Ok(()), Ok(t) if t == x => Ok(()), Err(Refused::Broken) => Err(Refused::Broken),
            _ => Err(Refused::NotUnderstood(format!("{x} is a name, of {}. Say which thing you mean, or give it beside the line as a mark", self.called(x, "9999")?.join(", ")))),
        }
    }
    fn marks(&self, says: &str, from: &[String], also: &mut Vec<Also>) -> R<()> { self.mark(says, also)?; for f in from { self.mark(f, also)?; } Ok(()) }

    /// Says one line, for the step `step`: `Ana -knows-> Ben  since 2026-06-01  says Ana  from "a letter"`. With `until`, it says
    /// that it stopped, which ends what the same teller said. The same step saying the same again says it once.
    pub fn say(&self, step: Uuid, text: &str) -> R<Said> { self.say_with(step, text, Given::default()) }
    /// Says one line, with names and marks given beside it: `$who -knows-> Ben  says $who`. For what strangers wrote.
    pub fn say_with(&self, step: Uuid, text: &str, given: Given<'_>) -> R<Said> { Ok(self.say_all(step, &[text], given).map_err(|e| e.1)?.remove(0)) }
    /// Says every line, or none of them: nobody who asks ever sees a part. When one is refused, it gives which, and why.
    pub fn say_all(&self, step: Uuid, lines: &[&str], given: Given<'_>) -> Result<Vec<Said>, (usize, Refused)> { self.say_at(step, lines, given, None) }
    /// Moves in what the app kept before it had Armature: says every line as learned on the day it was learned then.
    pub fn move_in(&self, step: Uuid, lines: &[&str], given: Given<'_>, learned: &str) -> Result<Vec<Said>, (usize, Refused)> { let learned = read::learned(learned, &(self.now)()).map_err(|e| (0, e))?; self.say_at(step, lines, given, Some(learned)) }
    fn say_at(&self, step: Uuid, lines: &[&str], given: Given<'_>, learned: Option<String>) -> Result<Vec<Said>, (usize, Refused)> {
        let tx = self.whole().map_err(|e| (0, e))?;
        // One time for the whole step, taken once no other writer can come between.
        let learned = learned.unwrap_or_else(|| (self.now)());
        let said = lines.iter().enumerate().map(|(i, l)| self.say_one(step, l, given, &learned).map_err(|e| (i, e))).collect::<Result<_, _>>()?;
        tx.commit().map_err(|e| (0, broken(e)))?; Ok(said)
    }
    fn say_one(&self, step: Uuid, text: &str, given: Given<'_>, learned: &str) -> R<Said> {
        let no = |w: &str| Err(Refused::NotUnderstood(w.to_owned()));
        let mut all = read::lines(text, given)?; if all.len() != 1 { return no("say one arrow at a time"); }
        let l = all.remove(0); self.word(&l.arrow.word)?; if l.arrow.word == read::ANY { return no("say it with a word: only a question may leave it out"); } if self.made.contains_key(&l.arrow.word) { return Err(Refused::NotUnderstood(format!("{} is made of other words, and is worked out from them: say it in those", l.arrow.word))); }
        let (End::Named(a), End::Named(b)) = (&l.arrow.from, &l.arrow.to) else { return no("only a question has an unknown in it, or nothing"); };
        if l.arrow.keep_going { return no("+ is for asking: say each arrow by itself"); }
        if l.as_of.is_some() || l.known.is_some() { return no("as of and known are for asking: say it with since, or until"); }
        let Some(says) = &l.says else { return no("who says so? Add: says, and a name"); };
        let mut also = vec![]; let mut stand = |x: &str, sure: bool| if sure { self.sure(x, &mut also) } else { self.mark(x, &mut also) };
        stand(a, l.sure[0])?; if l.arrow.word != NAME { stand(b, l.sure[1])?; }
        if l.arrow.word == NAME && says == b && a != b && !l.sure[2] { return Err(Refused::NotUnderstood(format!("{b} is the name being given here. After says comes the thing itself: {a}, if it is the same one"))); }
        stand(says, l.sure[2])?; for (f, sure) in l.sources.iter().zip(&l.sure_sources) { stand(f, *sure)?; }
        if let (Some(s), Some(u)) = (&l.since, &l.until) && u <= s { return no("it stopped before it began"); }
        let mut told = vec![];
        if l.since.is_some() || l.until.is_none() { told.push(("said", l.since.as_ref())); }
        if l.until.is_some() { told.push(("stopped", l.until.as_ref())); }
        let mut names: Vec<String> = vec![];
        for (kind, at) in told { let (of, span) = if kind == "stopped" { (names.first().cloned(), l.since.as_ref()) } else { (None, None) }; names.push(self.keep(step, kind, Some((a, &l.arrow.word, b)), at, says, of.as_deref(), &l.sources, span, learned, l.gave[usize::from(kind == "stopped")].as_ref())?); }
        let ended = if l.until.is_some() { Some(self.ends(&l.arrow.word, &names[names.len() - 1])?) } else { None };
        Ok(Said { names, ended, also })
    }
    fn ends(&self, word: &str, name: &str) -> R<usize> { let n: i64 = self.conn.query_row(&self.of[word].ends, [name], |r| r.get(0)).map_err(broken)?; Ok(usize::try_from(n).unwrap_or(0)) }
    /// Says that one telling stopped being so, whoever told it.
    pub fn stopped(&self, step: Uuid, name: &str, until: &str, says: &str, from: &[&str]) -> R<Said> {
        let (until, gave) = read::until(until)?;
        let t = self.kept(name)?.map(|k| (k.kind, k.at.and_then(|a| read::until(&a).ok()).map(|a| a.0)));
        match t { None => return Err(Refused::NoSuchTelling(name.to_owned())), Some((k, _)) if k != "said" => return Err(Refused::NotUnderstood("only something said to be so can stop".into())), Some((_, Some(since))) if until <= since => return Err(Refused::NotUnderstood("it stopped before it began".into())), _ => {} }
        let from: Vec<String> = from.iter().map(|f| (*f).to_owned()).collect(); let mut also = vec![]; self.marks(says, &from, &mut also)?; let tx = self.whole()?;
        let n = self.keep(step, "stopped", None, Some(&until), says, Some(name), &from, None, &(self.now)(), Some(&gave))?; tx.commit().map_err(broken)?; Ok(Said { names: vec![n], ended: None, also })
    }
    /// Says that a telling was wrong. It names that one telling; whatever else says the same still stands.
    pub fn wrong(&self, step: Uuid, name: &str, says: &str, from: &[&str]) -> R<Said> {
        let kind = self.kept(name)?.map(|k| k.kind);
        match kind.as_deref() { None => return Err(Refused::NoSuchTelling(name.to_owned())), Some("wrong") => return Err(Refused::NotUnderstood("that already says something was wrong: say the thing itself again instead".into())), _ => {} }
        let from: Vec<String> = from.iter().map(|f| (*f).to_owned()).collect(); let mut also = vec![]; self.marks(says, &from, &mut also)?;
        let tx = self.whole()?;
        let n = self.keep(step, "wrong", None, None, says, Some(name), &from, None, &(self.now)(), None)?;
        tx.commit().map_err(broken)?; Ok(Said { names: vec![n], ended: None, also })
    }
    /// Takes back all that `step` told, as if it had never been told. For a step's down.
    pub fn undo(&self, step: Uuid) -> R<()> { self.conn.execute(queries::UNDO, [step.to_string()]).map_err(broken).map(|_| ()) }

    #[allow(clippy::too_many_arguments)]
    fn keep(&self, step: Uuid, kind: &str, arrow: Option<(&String, &String, &String)>, at: Option<&String>, says: &str, about: Option<&str>, from: &[String], span: Option<&String>, learned: &str, gave: Option<&String>) -> R<String> {
        let (a, w, b) = arrow.map_or((None, None, None), |(a, w, b)| (Some(a), Some(w), Some(b))); let step = step.to_string();
        let ask = |sql: &str, p: &[&dyn rusqlite::ToSql]| -> R<Vec<String>> { self.conn.prepare_cached(sql).and_then(|mut q| q.query_map(p, |r| r.get(0))?.collect()).map_err(broken) };
        let same = match w { Some(w) => ask(&self.of[w.as_str()].same, params![step, w, kind, a, b, at, says, about, span])?, None => ask(&queries::same_after(), params![step, kind, at, says, about])? };
        let mut from: Vec<String> = from.to_vec(); from.sort(); from.dedup();
        for n in same { if self.sources(&n)? == from { return Ok(n); } }
        let name = (self.id)().to_string();
        let put = |sql: &str, p: &[&dyn rusqlite::ToSql]| self.conn.prepare_cached(sql).and_then(|mut q| q.execute(p)).map_err(broken);
        put(queries::SAID, params![name, w, step, says])?;
        match w { Some(w) => put(&self.of[w.as_str()].tell, params![name, kind, a, b, at, learned, says, about, span, gave])?, None => put(queries::AFTER, params![name, kind, at, learned, says, about, gave])? };
        for f in &from { self.conn.prepare_cached(queries::SOURCE).and_then(|mut q| q.execute([&name, f])).map_err(broken)?; }
        Ok(name)
    }
    fn sources(&self, name: &str) -> R<Vec<String>> { self.some(queries::SOURCES, &[name]) }
    /// The telling called `name`, wherever it is.
    fn kept(&self, name: &str) -> R<Option<Kept>> {
        let Some((word, undone)) = self.conn.prepare_cached(queries::WHERE).and_then(|mut q| q.query_row([name], |r| Ok((r.get::<_, Option<String>>(0)?, r.get(1)?))).optional()).map_err(broken)? else { return Ok(None) };
        let (sql, one) = match &word { Some(w) => (self.of.get(w).ok_or_else(|| Refused::NoSuchWord(w.clone()))?.telling.as_str(), true), None => (queries::AFTERWARDS, false) };
        let read = |r: &Row<'_>| { let n = if one { 2 } else { 0 }; let said = if let Some(w) = &word { format!("{} -{w}-> {}", read::written(&r.get::<_, String>(1)?), read::written(&r.get::<_, String>(2)?)) } else { r.get(4)? }; Ok(Kept { kind: r.get(0)?, at: r.get(1 + n)?, learned: r.get(2 + n)?, says: r.get(3 + n)?, said, word: word.clone(), undone }) };
        self.conn.prepare_cached(sql).and_then(|mut q| q.query_row([name], read).optional()).map_err(broken)
    }
    fn telling(&self, name: &str) -> R<Option<(Telling, bool)>> {
        self.kept(name)?.map(|k| {
            let at = k.at; let (since, until) = if k.kind == "stopped" { (None, at) } else { (at, None) };
            let said = if k.word.is_some() { k.said } else { format!("{} {}", k.said, if k.kind == "wrong" { "was wrong" } else { "stopped" }) };
            Ok((Telling { name: name.to_owned(), said, since, until, learned: k.learned, says: k.says, from: self.sources(name)? }, k.undone))
        }).transpose()
    }
    fn all(&self, names: &[String]) -> R<Vec<Telling>> { names.iter().map(|n| self.telling(n)?.map(|t| t.0).ok_or(Refused::Broken)).collect() }
    /// What the telling called `name` said, who says so, from what, and whether it still stands.
    pub fn open(&self, name: &str) -> R<Opened> {
        let (telling, undone) = self.telling(name)?.ok_or_else(|| Refused::NoSuchTelling(name.to_owned()))?; if undone { return Ok(Opened::Undone); }
        let mut stopped = self.all(&self.some(&queries::about(), &[name, "stopped"])?)?; if let Some(w) = self.kept(name)?.and_then(|k| k.word) { let of = &self.of[&w]; stopped.extend(self.all(&self.some(&of.ends_of, &[name])?)?); stopped.extend(self.all(&self.some(&of.stops, &[name])?)?); }
        Ok(Opened::Told { telling, wrong: self.all(&self.some(&queries::about(), &[name, "wrong"])?)?, stopped })
    }
    /// Every telling that came from `name`, a telling or any other source: of whatever word, and whether or not it still holds.
    pub fn rests_on(&self, name: &str) -> R<Rests> { let mut also = vec![]; let name = self.which(name, None, &mut also)?; Ok(Rests { came: self.all(&self.some(&queries::rests(), &[&name])?)?, also }) }

    /// Asks. Each line must hold. At most 1,000 are given, and the answer says when there were more.
    pub fn ask(&self, text: &str) -> R<Answer> { self.ask_with(text, Given::default(), MOST) }
    /// Asks, for at most `most`.
    pub fn ask_most(&self, text: &str, most: usize) -> R<Answer> { self.ask_with(text, Given::default(), most) }
    /// Asks with names given beside the text: `? -knows-> $who`. For names that strangers wrote.
    pub fn ask_with(&self, text: &str, given: Given<'_>, most: usize) -> R<Answer> {
        let not = |w: &str| Refused::NotUnderstood(w.to_owned()); let mut lines = read::lines(text, given)?; let mut also = vec![];
        // All of it is read as it was at one moment, however many lines there are and whoever is saying something meanwhile.
        let _still = Transaction::new_unchecked(&self.conn, TransactionBehavior::Deferred).map_err(broken)?; let now = (self.now)();
        for l in &lines { self.word(&l.arrow.word)?; if l.since.is_some() || l.until.is_some() { return Err(not("since and until are for saying: ask with as of")); } }
        // In by a name: each becomes the thing it names. What `name` points to stays as text.
        for l in &mut lines {
            let known = l.known.clone(); let mut go = |x: &str, sure: bool| if sure { if self.itself(x)? { self.sure(x, &mut also)?; Ok(x.to_owned()) } else { Err(Refused::NoSuchThing(x.to_owned())) } } else { self.which(x, known.as_deref(), &mut also) };
            if let End::Named(n) = &l.arrow.from { l.arrow.from = End::Named(go(n, l.sure[0])?); }
            if let End::Named(n) = &l.arrow.to { if l.arrow.word == NAME { self.thing(n)?; } else { l.arrow.to = End::Named(go(n, l.sure[1])?); } }
            if let Some(w) = &l.says { l.says = Some(go(w, l.sure[2])?); }
            for (f, sure) in l.sources.iter_mut().zip(&l.sure_sources) { *f = go(f, *sure)?; }
        }
        let mut asking = Asking::new(self, &lines, &now);
        let mut rows = asking.rows()?;
        rows.sort_by(|a, b| a.0.cmp(&b.0)); let cut = rows.len() > most; rows.truncate(most);
        let mut found = vec![]; let mut called = BTreeMap::new(); let name = Line { arrow: read::Arrow { from: End::Nothing, word: NAME.to_owned(), to: End::Nothing, keep_going: false }, as_of: None, known: None, since: None, until: None, says: None, gave: [None, None], sources: vec![], sure: [false; 3], sure_sources: vec![] };
        for (names, behind) in rows {
            let behind = behind.iter().enumerate().map(|(i, b)| asking.behind(i, b)).collect::<R<_>>()?;
            // Out with a name.
            for thing in names.values() { if !called.contains_key(thing) { let n: BTreeSet<String> = self.held(&name, &now, Undated::In, Some((true, thing)))?.into_iter().map(|h| h.1).collect(); called.insert(thing.clone(), n.into_iter().collect::<Vec<_>>()); } }
            found.push(Found { names: names.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(), behind });
        }
        called.retain(|_, n| !n.is_empty()); let mut undated = 0; for i in 0..lines.len() { undated += asking.left_out(i)?; }
        Ok(Answer { found, also, called, cut, undated })
    }

    /// Brings over what another store was told. Each telling keeps the time it was learned.
    pub fn bring(&self, other: &Self) -> R<()> {
        let tx = self.whole()?;
        for (from, to) in queries::COPIED.into_iter().map(|(f, t)| (f.to_owned(), t.to_owned())).chain(self.of.iter().filter(|(w, _)| other.of.contains_key(*w)).map(|(_, o)| (o.copied.clone(), o.copy.clone()))) {
            let mut q = other.conn.prepare(&from).map_err(broken)?; let n = q.column_count();
            let rows: Vec<Vec<rusqlite::types::Value>> = q.query_map([], |r| (0..n).map(|i| r.get(i)).collect()).and_then(Iterator::collect).map_err(broken)?;
            for r in rows { self.conn.prepare_cached(&to).and_then(|mut q| q.execute(params_from_iter(r))).map_err(broken)?; }
        }
        tx.commit().map_err(broken)
    }
}
