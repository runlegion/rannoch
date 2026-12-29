//! How it is kept, and the only place that knows.
use crate::read::{self, End, Line};
use crate::{Also, Answer, Found, Given, Opened, Refused, Rests, Said, Telling, Word};
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};
use std::collections::{BTreeMap, HashMap, VecDeque};
use uuid::Uuid;

type R<T> = Result<T, Refused>;
fn broken(e: rusqlite::Error) -> Refused { eprintln!("armature: {e}"); Refused::Broken }

const MOST: usize = 1000;
const KEPT: &str = "
CREATE TABLE IF NOT EXISTS telling(name TEXT PRIMARY KEY, step TEXT NOT NULL, kind TEXT NOT NULL, a TEXT, word TEXT, b TEXT, at TEXT, learned TEXT NOT NULL, says TEXT NOT NULL, about TEXT, span TEXT) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source(telling TEXT NOT NULL, name TEXT NOT NULL, PRIMARY KEY(telling, name)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS undone(telling TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS ahead ON telling(word, a, kind, b);
CREATE INDEX IF NOT EXISTS back ON telling(word, b, kind, a);
CREATE INDEX IF NOT EXISTS by_a ON telling(a); CREATE INDEX IF NOT EXISTS by_b ON telling(b);
CREATE INDEX IF NOT EXISTS about ON telling(about); CREATE INDEX IF NOT EXISTS step ON telling(step); CREATE INDEX IF NOT EXISTS says ON telling(says);
CREATE INDEX IF NOT EXISTS from_name ON source(name);";

pub struct Armature { conn: Connection, words: HashMap<&'static str, Option<&'static str>>, now: Box<dyn Fn() -> String> }

/// The word that gives a thing its name. What it points to is text, and not a thing.
const NAME: &str = "name";
/// `u` is a stop that ends `t`, told by the one who told `t`. A stop told by itself ends what was said before it. "Since, until" is
/// one thing said, with an end of its own: that end is the end of the telling it came with, and of what began inside the span and
/// has no end of its own. `stands` says when a telling `v` counts.
fn own(stands: &str) -> String {
    format!("u.word=t.word AND u.a=t.a AND u.b=t.b AND u.says=t.says AND ((u.span IS NULL AND (t.at IS NOT NULL OR (u.learned,u.name)>(t.learned,t.name))) OR (t.at>=u.span AND NOT EXISTS(SELECT 1 FROM telling v WHERE v.about=t.name AND v.span IS NOT NULL AND {stands})))")
}
const NOT_UNDONE: &str = "NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=v.name)";
/// A question's values, by number.
#[derive(Default)]
struct Vals(Vec<String>);
impl Vals { fn put(&mut self, v: impl Into<String>) -> String { self.0.push(v.into()); format!("?{}", self.0.len()) } }

/// The last moment of a day, so that a day holds all of itself.
fn whole_day(t: &str) -> String { if t.len() == 10 { format!("{t}T23:59:59.999Z") } else { t.to_owned() } }

/// The arrows of `l` that hold, by its times, who says so and from what, as a select of a, b and name. `undated` gives those
/// that `as of` leaves out instead.
fn holding(l: &Line, now: &str, v: &mut Vals, undated: bool) -> String {
    let known = whole_day(l.known.as_deref().unwrap_or(now)); let as_of = l.as_of.as_deref().map_or_else(|| known.clone(), whole_day);
    let (w, k, t) = (v.put(&*l.arrow.word), v.put(known), v.put(as_of));
    let stands = |x: &str| format!("{x}.learned<={k} AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling={x}.name) AND NOT EXISTS(SELECT 1 FROM telling m WHERE m.about={x}.name AND m.kind='wrong' AND m.learned<={k} AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=m.name))");
    let since = if undated { "t.at IS NULL".to_owned() } else if l.as_of.is_some() { format!("t.at<={t}") } else { format!("(t.at IS NULL OR t.at<={t})") };
    // A stop ends what the same teller said, or the one telling it names. A telling with no since outlives a stop told before it.
    let ended = format!("u.kind='stopped' AND u.at<={t} AND (t.at IS NULL OR u.at>t.at) AND {}", stands("u"));
    let mut s = format!("SELECT t.a, t.b, t.name FROM telling t WHERE t.word={w} AND t.kind='said' AND {since} AND {} AND NOT EXISTS(SELECT 1 FROM telling u WHERE {} AND {ended}) AND NOT EXISTS(SELECT 1 FROM telling u WHERE u.about=t.name AND {ended})", stands("t"), own(&stands("v")));
    if let Some(who) = &l.says { s += &format!(" AND t.says={}", v.put(who)); }
    for f in &l.sources { s += &format!(" AND EXISTS(SELECT 1 FROM source s WHERE s.telling=t.name AND s.name={})", v.put(f)); }
    s
}

/// The parts of a question that say, for line `i`, which pairs hold. The last is named `l<i>`.
fn pairs(i: usize, l: &Line, now: &str, v: &mut Vals) -> Vec<String> {
    let held = holding(l, now, v, false);
    if !l.arrow.keep_going { return vec![format!("l{i}(a,b,name) AS NOT MATERIALIZED ({held})")]; }
    let e = format!("e{i}(a,b,name) AS NOT MATERIALIZED ({held})");
    let go = match (&l.arrow.from, &l.arrow.to) {
        (End::Unknown(_), End::Named(b)) => { let b = v.put(b); format!("SELECT a,b FROM e{i} WHERE b={b} UNION SELECT e.a,l.b FROM l{i} l CROSS JOIN e{i} e ON e.b=l.a") }
        (End::Named(a), _) => { let a = v.put(a); format!("SELECT a,b FROM e{i} WHERE a={a} UNION SELECT l.a,e.b FROM l{i} l CROSS JOIN e{i} e ON e.a=l.b") }
        _ => format!("SELECT a,b FROM e{i} UNION SELECT l.a,e.b FROM l{i} l CROSS JOIN e{i} e ON e.a=l.b"),
    };
    vec![e, format!("l{i}(a,b) AS ({go})")]
}

impl Armature {
    /// Armature over the app's own store, with the words the app uses.
    pub fn new(conn: Connection, words: &[Word]) -> R<Self> {
        conn.execute_batch(KEPT).map_err(broken)?;
        let mut words: HashMap<_, _> = words.iter().map(|w| match w { Word::Schema(n) => (*n, None), Word::Own(n, means) => (*n, Some(*means)) }).collect(); words.insert(NAME, None);
        Ok(Self { conn, words, now: Box::new(|| format!("{:.3}", jiff::Timestamp::now())) })
    }
    /// The same, with a clock of the caller's, for tests.
    pub fn with_clock(mut self, now: impl Fn() -> String + 'static) -> Self { self.now = Box::new(now); self }

    fn word(&self, w: &str) -> R<()> { if self.words.contains_key(w) { Ok(()) } else { Err(Refused::NoSuchWord(w.to_owned())) } }
    fn is(&self, sql: &str, x: &str) -> R<bool> { self.conn.prepare_cached(sql).and_then(|mut q| q.exists([x])).map_err(broken) }
    fn thing(&self, x: &str) -> R<()> {
        let heard = self.is("SELECT 1 FROM telling t WHERE (t.a=?1 OR t.b=?1) AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name)", x)?;
        if heard { Ok(()) } else { Err(Refused::NoSuchThing(x.to_owned())) }
    }

    /// The things that have been called `name`, as far as was known by `known`, whether or not they still are.
    fn called(&self, name: &str, known: &str) -> R<Vec<String>> { self.some("SELECT DISTINCT a FROM telling t WHERE word='name' AND b=?1 AND kind='said' AND learned<=?2 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name) AND NOT EXISTS(SELECT 1 FROM telling m WHERE m.about=t.name AND m.kind='wrong' AND m.learned<=?2 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=m.name)) ORDER BY a", &[name, known]) }
    /// Whether `x` is a thing itself: at an end of an arrow, or who said something, or where it came from, or a telling.
    fn itself(&self, x: &str) -> R<bool> { self.is("SELECT 1 FROM telling WHERE name=?1 UNION ALL SELECT 1 FROM telling t WHERE t.a=?1 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name) UNION ALL SELECT 1 FROM telling t WHERE t.b=?1 AND t.word<>'name' AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name) UNION ALL SELECT 1 FROM telling t WHERE t.says=?1 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name) UNION ALL SELECT 1 FROM source s WHERE s.name=?1 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=s.telling)", x) }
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
    /// Refuses a name where a thing must be said, so that two things never become one by being called the same.
    fn mark(&self, x: &str, also: &mut Vec<Also>) -> R<()> {
        match self.which(x, None, also) {
            Err(Refused::NoSuchThing(_)) => Ok(()), Ok(t) if t == x => Ok(()), Err(Refused::Broken) => Err(Refused::Broken),
            _ => Err(Refused::NotUnderstood(format!("{x} is a name, of {}. Say which thing you mean, or a new one", self.called(x, "9999")?.join(", ")))),
        }
    }
    fn marks(&self, says: &str, from: &[String], also: &mut Vec<Also>) -> R<()> { self.mark(says, also)?; for f in from { self.mark(f, also)?; } Ok(()) }

    /// Says one line, for the step `step`: `Ana -knows-> Ben  since 2026-06-01  says Ana  from "a letter"`. With `until`, it says
    /// that it stopped, which ends what the same teller said. The same step saying the same again says it once.
    pub fn say(&self, step: Uuid, text: &str) -> R<Said> { self.say_with(step, text, &[]) }
    /// Says one line, with names given beside it: `$who -knows-> Ben  says $who`. For names that strangers wrote.
    pub fn say_with(&self, step: Uuid, text: &str, given: Given<'_>) -> R<Said> {
        let no = |w: &str| Err(Refused::NotUnderstood(w.to_owned()));
        let mut all = read::lines(text, given)?; if all.len() != 1 { return no("say one line at a time"); }
        let l = all.remove(0); self.word(&l.arrow.word)?;
        let (End::Named(a), End::Named(b)) = (&l.arrow.from, &l.arrow.to) else { return no("only a question has an unknown in it, or nothing"); };
        if l.arrow.keep_going { return no("+ is for asking: say each arrow by itself"); }
        if l.as_of.is_some() || l.known.is_some() { return no("as of and known are for asking: say it with since, or until"); }
        let Some(says) = &l.says else { return no("who says so? Add: says, and a name"); };
        let mut also = vec![]; self.mark(a, &mut also)?; if l.arrow.word != NAME { self.mark(b, &mut also)?; }
        if l.arrow.word == NAME && says == b && a != b { return Err(Refused::NotUnderstood(format!("{b} is the name being given here. After says comes the thing itself: {a}, if it is the same one"))); }
        self.marks(says, &l.sources, &mut also)?;
        if let (Some(s), Some(u)) = (&l.since, &l.until) && u <= s { return no("it stopped before it began"); }
        let mut told = vec![];
        if l.since.is_some() || l.until.is_none() { told.push(("said", l.since.as_ref())); }
        if l.until.is_some() { told.push(("stopped", l.until.as_ref())); }
        let tx = self.conn.unchecked_transaction().map_err(broken)?;
        let mut names: Vec<String> = vec![];
        for (kind, at) in told { let (of, span) = if kind == "stopped" { (names.first().cloned(), l.since.as_ref()) } else { (None, None) }; names.push(self.keep(step, kind, Some((a, &l.arrow.word, b)), at, says, of.as_deref(), &l.sources, span)?); }
        let ended = if l.until.is_some() { Some(self.ends(&names[names.len() - 1])?) } else { None };
        tx.commit().map_err(broken)?; Ok(Said { names, ended, also })
    }
    /// How many tellings the stop `name` is the one to end.
    fn ends(&self, name: &str) -> R<usize> {
        let n: i64 = self.conn.query_row(&format!("SELECT count(*) FROM telling u JOIN telling t ON ({}) OR u.about=t.name WHERE u.name=?1 AND t.kind='said' AND (t.at IS NULL OR u.at>t.at) AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name)", own(NOT_UNDONE)), [name], |r| r.get(0)).map_err(broken)?;
        Ok(usize::try_from(n).unwrap_or(0))
    }
    /// Says that one telling stopped being so, whoever told it.
    pub fn stopped(&self, step: Uuid, name: &str, until: &str, says: &str, from: &[&str]) -> R<Said> {
        let until = read::until(until)?;
        let t: Option<(String, Option<String>)> = self.conn.query_row("SELECT kind,at FROM telling WHERE name=?1", [name], |r| Ok((r.get(0)?, r.get(1)?))).optional().map_err(broken)?;
        match t { None => return Err(Refused::NoSuchTelling(name.to_owned())), Some((k, _)) if k != "said" => return Err(Refused::NotUnderstood("only something said to be so can stop".into())), Some((_, Some(since))) if until <= since => return Err(Refused::NotUnderstood("it stopped before it began".into())), _ => {} }
        let from: Vec<String> = from.iter().map(|f| (*f).to_owned()).collect(); let mut also = vec![]; self.marks(says, &from, &mut also)?; let tx = self.conn.unchecked_transaction().map_err(broken)?;
        let n = self.keep(step, "stopped", None, Some(&until), says, Some(name), &from, None)?; tx.commit().map_err(broken)?; Ok(Said { names: vec![n], ended: None, also })
    }
    /// Says that a telling was wrong. It names that one telling; whatever else says the same still stands.
    pub fn wrong(&self, step: Uuid, name: &str, says: &str, from: &[&str]) -> R<Said> {
        let kind: Option<String> = self.conn.query_row("SELECT kind FROM telling WHERE name=?1", [name], |r| r.get(0)).optional().map_err(broken)?;
        match kind.as_deref() { None => return Err(Refused::NoSuchTelling(name.to_owned())), Some("wrong") => return Err(Refused::NotUnderstood("that already says something was wrong: say the thing itself again instead".into())), _ => {} }
        let from: Vec<String> = from.iter().map(|f| (*f).to_owned()).collect(); let mut also = vec![]; self.marks(says, &from, &mut also)?;
        let tx = self.conn.unchecked_transaction().map_err(broken)?;
        let n = self.keep(step, "wrong", None, None, says, Some(name), &from, None)?;
        tx.commit().map_err(broken)?; Ok(Said { names: vec![n], ended: None, also })
    }
    /// Takes back all that `step` told, as if it had never been told. For a step's down.
    pub fn undo(&self, step: Uuid) -> R<()> { self.conn.execute("INSERT OR IGNORE INTO undone SELECT name FROM telling WHERE step=?1", [step.to_string()]).map_err(broken).map(|_| ()) }

    #[allow(clippy::too_many_arguments)]
    fn keep(&self, step: Uuid, kind: &str, arrow: Option<(&String, &String, &String)>, at: Option<&String>, says: &str, about: Option<&str>, from: &[String], span: Option<&String>) -> R<String> {
        let (a, w, b) = arrow.map_or((None, None, None), |(a, w, b)| (Some(a), Some(w), Some(b))); let step = step.to_string();
        let same: Vec<String> = self.conn.prepare_cached("SELECT name FROM telling t WHERE step=?1 AND kind=?2 AND a IS ?3 AND word IS ?4 AND b IS ?5 AND at IS ?6 AND says=?7 AND about IS ?8 AND span IS ?9 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name)")
            .and_then(|mut q| q.query_map(params![step, kind, a, w, b, at, says, about, span], |r| r.get(0))?.collect()).map_err(broken)?;
        let mut from: Vec<String> = from.to_vec(); from.sort(); from.dedup();
        for n in same { if self.sources(&n)? == from { return Ok(n); } }
        let name = Uuid::now_v7().to_string();
        self.conn.prepare_cached("INSERT INTO telling VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)").and_then(|mut q| q.execute(params![name, step, kind, a, w, b, at, (self.now)(), says, about, span])).map_err(broken)?;
        for f in &from { self.conn.prepare_cached("INSERT INTO source VALUES(?1,?2)").and_then(|mut q| q.execute([&name, f])).map_err(broken)?; }
        Ok(name)
    }
    fn sources(&self, name: &str) -> R<Vec<String>> { self.conn.prepare_cached("SELECT name FROM source WHERE telling=?1 ORDER BY name").and_then(|mut q| q.query_map([name], |r| r.get(0))?.collect()).map_err(broken) }

    fn telling(&self, name: &str) -> R<Option<(Telling, bool)>> {
        let read = |r: &Row<'_>| -> rusqlite::Result<(Telling, bool)> {
            let kind: String = r.get(0)?; let at = r.get::<_, Option<String>>(4)?.map(read::day);
            let q = |s: String| read::written(&s); let about: Option<String> = if r.get::<_, Option<String>>(1)?.is_some() { None } else { r.get(7)? };
            let said = if let Some(n) = about { format!("{n} {}", if kind == "wrong" { "was wrong" } else { "stopped" }) } else { format!("{} -{}-> {}", q(r.get(1)?), r.get::<_, String>(2)?, q(r.get(3)?)) };
            let (since, until) = if kind == "stopped" { (None, at) } else { (at, None) };
            Ok((Telling { name: name.to_owned(), said, since, until, learned: r.get(5)?, says: r.get(6)?, from: vec![] }, r.get(8)?))
        };
        let t = self.conn.prepare_cached("SELECT kind,a,word,b,at,learned,says,about,EXISTS(SELECT 1 FROM undone WHERE telling=?1) FROM telling WHERE name=?1").and_then(|mut q| q.query_row([name], read).optional()).map_err(broken)?;
        t.map(|(mut t, undone)| { t.from = self.sources(name)?; Ok((t, undone)) }).transpose()
    }
    /// What the telling called `name` said, who says so, from what, and whether it still stands.
    pub fn open(&self, name: &str) -> R<Opened> {
        let (telling, undone) = self.telling(name)?.ok_or_else(|| Refused::NoSuchTelling(name.to_owned()))?;
        if undone { return Ok(Opened::Undone); }
        let of = |kind: &str| self.all(&self.some("SELECT name FROM telling t WHERE about=?1 AND kind=?2 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=t.name) ORDER BY name", &[name, kind])?);
        let mut stopped = of("stopped")?;
        stopped.extend(self.all(&self.some(&format!("SELECT u.name FROM telling t JOIN telling u ON {} WHERE t.name=?1 AND u.about IS NOT t.name AND t.kind='said' AND u.kind='stopped' AND (t.at IS NULL OR u.at>t.at) AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=u.name) ORDER BY u.name", own(NOT_UNDONE)), &[name])?)?);
        Ok(Opened::Told { telling, wrong: of("wrong")?, stopped })
    }
    /// Every telling that came from `name`, a telling or any other source: of whatever word, and whether or not it still holds.
    pub fn rests_on(&self, name: &str) -> R<Rests> {
        let mut also = vec![]; let name = self.which(name, None, &mut also)?;
        let came = self.all(&self.some("SELECT s.telling FROM source s WHERE s.name=?1 AND NOT EXISTS(SELECT 1 FROM undone d WHERE d.telling=s.telling) ORDER BY s.telling", &[&name])?)?;
        Ok(Rests { came, also })
    }
    fn some(&self, sql: &str, v: &[&str]) -> R<Vec<String>> { self.conn.prepare_cached(sql).and_then(|mut q| q.query_map(params_from_iter(v), |r| r.get(0))?.collect()).map_err(broken) }
    fn all(&self, names: &[String]) -> R<Vec<Telling>> { names.iter().map(|n| self.telling(n)?.map(|t| t.0).ok_or(Refused::Broken)).collect() }

    /// Asks. Each line must hold. At most 1,000 are given, and the answer says when there were more.
    pub fn ask(&self, text: &str) -> R<Answer> { self.ask_with(text, &[], MOST) }
    /// Asks, for at most `most`.
    pub fn ask_most(&self, text: &str, most: usize) -> R<Answer> { self.ask_with(text, &[], most) }
    /// Asks with names given beside the text: `? -knows-> $who`. For names that strangers wrote.
    pub fn ask_with(&self, text: &str, given: Given<'_>, most: usize) -> R<Answer> {
        let mut lines = read::lines(text, given)?; let now = (self.now)();
        for l in &lines { self.word(&l.arrow.word)?; if l.since.is_some() || l.until.is_some() { return Err(Refused::NotUnderstood("since and until are for saying: ask with as of".into())); } }
        // In by a name: each becomes the thing it names. What `name` points to stays as text.
        let mut also = vec![];
        for l in &mut lines {
            let known = l.known.clone(); let mut go = |x: &str| self.which(x, known.as_deref(), &mut also);
            if let End::Named(n) = &l.arrow.from { l.arrow.from = End::Named(go(n)?); }
            if let End::Named(n) = &l.arrow.to { if l.arrow.word == NAME { self.thing(n)?; } else { l.arrow.to = End::Named(go(n)?); } }
            if let Some(w) = &l.says { l.says = Some(go(w)?); }
            for f in &mut l.sources { *f = go(f)?; }
        }
        let none = |l: &Line| l.arrow.from == End::Nothing || l.arrow.to == End::Nothing;
        let mut v = Vals::default(); let (mut with, mut on) = (vec![], vec![]); let mut names: BTreeMap<&str, String> = BTreeMap::new();
        for (i, l) in lines.iter().enumerate().filter(|(_, l)| !none(l)) {
            with.extend(pairs(i, l, &now, &mut v));
            for (e, col) in [(&l.arrow.from, format!("l{i}.a")), (&l.arrow.to, format!("l{i}.b"))] {
                match e {
                    End::Named(n) => on.push(format!("{col}={}", v.put(n))),
                    End::Unknown(n) => match names.get(n.as_str()) { Some(first) => on.push(format!("{col}={first}")), None => { names.insert(n, col); } },
                    End::Nothing => {}
                }
            }
        }
        for l in lines.iter().filter(|l| none(l)) {
            let (other, side) = if l.arrow.from == End::Nothing { (&l.arrow.to, "b") } else { (&l.arrow.from, "a") };
            if l.arrow.keep_going { return Err(Refused::NotUnderstood("nothing is already as far as it goes: leave out the +".into())); }
            let is = match other {
                End::Named(n) => v.put(n),
                End::Unknown(n) => names.get(n.as_str()).cloned().ok_or_else(|| Refused::NotUnderstood("nothing needs to know of what: name the unknown, and say in another line what it is".into()))?,
                End::Nothing => return Err(Refused::NotUnderstood("nothing cannot be at both ends".into())),
            };
            on.push(format!("NOT EXISTS(SELECT 1 FROM ({}) n WHERE n.{side}={is})", holding(l, &now, &mut v, false)));
        }
        let cols: Vec<&String> = names.values().collect(); let list = cols.iter().map(|c| c.as_str()).collect::<Vec<_>>().join(",");
        let behind = lines.iter().enumerate().map(|(i, l)| if none(l) { "'[]'".to_owned() } else if l.arrow.keep_going { "NULL".to_owned() } else { format!("json_group_array(DISTINCT l{i}.name)") }).collect::<Vec<_>>().join(",");
        let mut from = (0..lines.len()).filter(|i| !none(&lines[*i])).map(|i| format!("l{i}")).collect::<Vec<_>>().join(",");
        if from.is_empty() { with.push("l(x) AS (SELECT 1)".to_owned()); from = "l".to_owned(); }
        let mut sql = format!("WITH RECURSIVE {} SELECT {list}{}{behind},count(*) FROM {from}", with.join(", "), if list.is_empty() { "" } else { "," });
        if !on.is_empty() { sql += &format!(" WHERE {}", on.join(" AND ")); }
        if list.is_empty() { sql += " HAVING count(*)>0"; } else { sql += &format!(" GROUP BY {list} ORDER BY {list}"); }
        sql += &format!(" LIMIT {}", most + 1);
        let keys: Vec<&str> = names.keys().copied().collect();
        let mut rows: Vec<(BTreeMap<String, String>, Vec<Option<String>>)> = self.conn.prepare(&sql).and_then(|mut q| q.query_map(params_from_iter(&v.0), |r| {
            let n = keys.iter().enumerate().map(|(i, k)| Ok(((*k).to_owned(), r.get(i)?))).collect::<rusqlite::Result<_>>()?;
            Ok((n, (0..lines.len()).map(|i| r.get(keys.len() + i)).collect::<rusqlite::Result<_>>()?))
        })?.collect()).map_err(broken)?;
        let cut = rows.len() > most; rows.truncate(most);
        let mut trails: HashMap<(usize, String), HashMap<String, (String, String)>> = HashMap::new();
        let found = rows.into_iter().map(|(n, ids)| {
            let end = |e: &End| match e { End::Named(x) => x.clone(), End::Unknown(x) => n[x].clone(), End::Nothing => String::new() };
            let behind = lines.iter().zip(ids).enumerate().map(|(i, (l, ids))| match ids {
                Some(ids) => { let mut ids: Vec<String> = serde_json::from_str(&ids).map_err(|_| Refused::Broken)?; ids.sort(); self.all(&ids) }
                None => self.trail(i, l, &now, &end(&l.arrow.from), &end(&l.arrow.to), &mut trails),
            }).collect::<R<_>>()?;
            Ok(Found { names: n, behind })
        }).collect::<R<_>>()?;
        // Out with one.
        let found: Vec<Found> = found; let mut called = BTreeMap::new(); let name = Line { arrow: read::Arrow { from: End::Nothing, word: NAME.to_owned(), to: End::Nothing, keep_going: false }, as_of: None, known: None, since: None, until: None, says: None, sources: vec![] };
        let mut v = Vals::default(); let held = holding(&name, &now, &mut v, false); let x = v.put(""); let last = v.0.len() - 1; let mut q = self.conn.prepare(&format!("SELECT DISTINCT b FROM ({held}) WHERE a={x} ORDER BY b")).map_err(broken)?;
        for thing in found.iter().flat_map(|f| f.names.values()) {
            if called.contains_key(thing) { continue; } v.0[last].clone_from(thing);
            let names: Vec<String> = q.query_map(params_from_iter(&v.0), |r| r.get(0)).and_then(Iterator::collect).map_err(broken)?; called.insert(thing.clone(), names);
        }
        called.retain(|_, n: &mut Vec<String>| !n.is_empty());
        Ok(Answer { found, also, called, cut, undated: self.undated(&lines, &now)? })
    }
    /// A shortest trail of tellings from `a` to `b`.
    fn trail(&self, i: usize, l: &Line, now: &str, a: &str, b: &str, trails: &mut HashMap<(usize, String), HashMap<String, (String, String)>>) -> R<Vec<Telling>> {
        // Walked from whichever end the question names, so that one walk serves every answer.
        let back = matches!((&l.arrow.from, &l.arrow.to), (End::Unknown(_), End::Named(_))); let (start, goal) = if back { (b, a) } else { (a, b) };
        if !trails.contains_key(&(i, start.to_owned())) {
            let mut v = Vals::default(); let held = holding(l, now, &mut v, false); let x = v.put(""); let last = v.0.len() - 1;
            let mut q = self.conn.prepare(&if back { format!("SELECT a, min(name) FROM ({held}) WHERE b={x} GROUP BY a") } else { format!("SELECT b, min(name) FROM ({held}) WHERE a={x} GROUP BY b") }).map_err(broken)?;
            let mut came: HashMap<String, (String, String)> = HashMap::new(); let mut todo = VecDeque::from([start.to_owned()]);
            while let Some(at) = todo.pop_front() {
                v.0[last].clone_from(&at);
                let next: Vec<(String, String)> = q.query_map(params_from_iter(&v.0), |r| Ok((r.get(0)?, r.get(1)?))).and_then(Iterator::collect).map_err(broken)?;
                for (n, name) in next { if !came.contains_key(&n) { came.insert(n.clone(), (at.clone(), name)); if n != start { todo.push_back(n); } } }
            }
            trails.insert((i, start.to_owned()), came);
        }
        let came = &trails[&(i, start.to_owned())]; let mut names = vec![]; let mut at = goal.to_owned();
        loop { let (before, name) = came.get(&at).ok_or(Refused::Broken)?; names.push(name.clone()); at.clone_from(before); if at == start { break; } }
        if !back { names.reverse(); }
        self.all(&names)
    }
    fn undated(&self, lines: &[Line], now: &str) -> R<usize> {
        let mut n = 0;
        for l in lines.iter().filter(|l| l.as_of.is_some()) {
            let mut v = Vals::default(); let mut with = if l.arrow.keep_going { pairs(0, l, now, &mut v) } else { vec![] };
            with.push(format!("left(a,b,name) AS ({})", holding(l, now, &mut v, true)));
            let on = match (&l.arrow.from, &l.arrow.to, l.arrow.keep_going) {
                (End::Unknown(_), End::Named(b), true) => { let b = v.put(b); format!("b={b} OR b IN (SELECT a FROM l0)") }
                (End::Named(a), _, true) => { let a = v.put(a); format!("a={a} OR a IN (SELECT b FROM l0)") }
                (End::Unknown(_), End::Unknown(_), _) => "1".to_owned(),
                (a, b, false) => [(a, "a"), (b, "b")].iter().filter_map(|(e, c)| match e { End::Named(x) => Some(format!("{c}={}", v.put(x))), End::Unknown(_) | End::Nothing => None }).collect::<Vec<_>>().join(" AND "),
                _ => unreachable!("nothing with + is refused before this"),
            };
            let on = if on.is_empty() { "1".to_owned() } else { on };
            n += self.conn.query_row(&format!("WITH RECURSIVE {} SELECT count(*) FROM left WHERE {on}", with.join(", ")), params_from_iter(&v.0), |r| r.get::<_, i64>(0)).map_err(broken).map(|x| usize::try_from(x).unwrap_or(0))?;
        }
        Ok(n)
    }
    /// Brings over what another store was told. Each telling keeps the time it was learned.
    pub fn bring(&self, other: &Self) -> R<()> {
        let tx = self.conn.unchecked_transaction().map_err(broken)?;
        for (t, n) in [("telling", 11), ("source", 2), ("undone", 1)] {
            let rows: Vec<Vec<rusqlite::types::Value>> = other.conn.prepare(&format!("SELECT * FROM {t}")).and_then(|mut q| q.query_map([], |r| (0..n).map(|i| r.get(i)).collect())?.collect()).map_err(broken)?;
            let marks = vec!["?"; n].join(",");
            for r in rows { self.conn.prepare_cached(&format!("INSERT OR IGNORE INTO {t} VALUES({marks})")).and_then(|mut q| q.execute(params_from_iter(r))).map_err(broken)?; }
        }
        tx.commit().map_err(broken)
    }
}
