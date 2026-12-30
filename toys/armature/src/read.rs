//! Reading the arrows. Nothing here knows how anything is kept.
use crate::Refused;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum End { Named(String), /** An unknown: `?who`, or `?` alone, which is numbered. */ Unknown(String), /** `nothing`: no such arrow has been told of. */ Nothing }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arrow { pub from: End, pub word: String, pub to: End, pub keep_going: bool }
/// One line: an arrow, and what is said after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line { pub arrow: Arrow, pub as_of: Option<String>, pub known: Option<String>, pub since: Option<String>, pub until: Option<String>, /** Since and until as they were given. What is compared is worked out from them. */ pub gave: [Option<String>; 2], pub says: Option<String>, pub sources: Vec<String>, /** Which of from, to and says were given as marks. */ pub sure: [bool; 3], /** And which of the sources. */ pub sure_sources: Vec<bool> }

fn no(why: impl Into<String>) -> Refused { Refused::NotUnderstood(why.into()) }

/// What is given beside the text, for what strangers wrote: `$who` in the text stands for the value of `who`, whatever is in it.
#[derive(Clone, Copy, Default)]
pub struct Given<'a> {
    /// Read as if written in the text: when saying, it is refused if it is somebody's name.
    pub names: &'a [(&'a str, &'a str)],
    /// The thing itself, by its mark, whatever anybody is called. Never refused for being a name.
    pub marks: &'a [(&'a str, &'a str)],
}
/// The word of an arrow that has none: any word at all.
pub const ANY: &str = "*";
/// How a name was written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum How { Bare, Quoted, Mark }
/// A name as it can be written, and read back.
pub fn written(name: &str) -> String {
    let plain = !name.is_empty() && name != "nothing" && !name.contains(|c: char| c.is_whitespace() || c == '"' || c == '\\') && !name.starts_with(['?', '-', '<', '$']);
    if plain { name.to_owned() } else { format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")) }
}

struct Read<'a> { rest: &'a str, unnamed: &'a mut usize, given: Given<'a> }
impl Read<'_> {
    fn skip(&mut self) { self.rest = self.rest.trim_start(); }
    /// A name: one word, or anything in quotes. The flag says whether it was quoted.
    fn name(&mut self) -> Result<Option<(String, How)>, Refused> {
        self.skip();
        if let Some(inside) = self.rest.strip_prefix('"') {
            let mut name = String::new(); let mut chars = inside.char_indices();
            loop {
                match chars.next() {
                    Some((i, '"')) => { self.rest = &inside[i + 1..]; break; }
                    Some((_, '\\')) => match chars.next() { Some((_, 'n')) => name.push('\n'), Some((_, c)) => name.push(c), None => {} },
                    Some((_, c)) => name.push(c),
                    None => return Err(no(format!("a quote is not closed: \"{inside}"))),
                }
            }
            if name.is_empty() { return Err(no("a name is empty")); }
            return Ok(Some((name, How::Quoted)));
        }
        let mut end = self.rest.find(char::is_whitespace).unwrap_or(self.rest.len());
        // A name ends where an arrow begins, spaces or none. `-?` is short for `-> ?`.
        for arrow in ["->", "<-"] { if let Some(i) = self.rest[..end].find(arrow) && i > 0 { end = i; } }
        if end > 2 && self.rest[..end].ends_with("-?") { end -= 2; }
        if end == 0 { return Ok(None); }
        let name = self.rest[..end].to_owned(); self.rest = &self.rest[end..];
        if let Some(n) = name.strip_prefix('$') {
            let of = |g: &[(&str, &str)]| g.iter().find(|g| g.0 == n).map(|g| g.1.to_owned());
            let (v, how) = match (of(self.given.marks), of(self.given.names)) { (Some(_), Some(_)) => return Err(no(format!("${n} was given both as a mark and as a name"))), (Some(v), None) => (v, How::Mark), (None, Some(v)) => (v, How::Quoted), (None, None) => return Err(no(format!("nothing was given for ${n}"))) };
            return if v.is_empty() { Err(no(format!("what was given for ${n} is empty"))) } else { Ok(Some((v, how))) };
        }
        Ok(Some((name, How::Bare)))
    }
    fn end(&mut self) -> Result<(End, bool), Refused> { let (e, how) = self.one_end()?; Ok((e, how == How::Mark)) }
    fn one_end(&mut self) -> Result<(End, How), Refused> {
        let (name, how) = self.name()?.ok_or_else(|| no("an arrow needs something at both ends"))?;
        if how != How::Bare { return Ok((End::Named(name), how)); }
        if name.starts_with('-') || name.starts_with("<-") { return Err(no(format!("an arrow needs something before it: {name}"))); }
        if name == "nothing" { return Ok((End::Nothing, how)); }
        Ok((match name.strip_prefix('?') {
            Some("") => { *self.unnamed += 1; End::Unknown(format!("?{}", self.unnamed)) }
            Some(n) if n.chars().all(char::is_alphanumeric) && !n.starts_with(|c: char| c.is_ascii_digit()) => End::Unknown(n.to_owned()),
            Some(n) => return Err(no(format!("?{n} is not a name for an unknown: use letters, then letters or digits"))),
            None => End::Named(name),
        }, how))
    }
    /// The word, whether it points back, and whether it keeps going.
    fn link(&mut self, after: &End) -> Result<(String, bool, bool), Refused> {
        self.skip(); let word = |s: &str| s.find(|c: char| !(c.is_alphanumeric() || ":._".contains(c))).unwrap_or(s.len());
        // Ahead: `->`, `-word->`. Back: `<-`, `<-word-`. With no word it is any word.
        let found = if let Some(r) = self.rest.strip_prefix("<-") { let n = word(r); if n > 0 && r[n..].starts_with('-') && !r[n..].starts_with("->") { Some((&r[..n], true, &r[n + 1..])) } else { Some(("", true, r)) } }
            else if let Some(r) = self.rest.strip_prefix('-') { let n = word(r); if r[n..].starts_with("->") { Some((&r[..n], false, &r[n + 2..])) } else if n == 0 && r.starts_with('>') { Some(("", false, &r[1..])) } else { None } }
            else { None };
        let link = &self.rest[..self.rest.find(char::is_whitespace).unwrap_or(self.rest.len())];
        match found {
            Some((w, back, rest)) => { let (rest, keep) = rest.strip_prefix('+').map_or((rest, false), |r| (r, true)); self.rest = rest; Ok((if w.is_empty() { ANY.to_owned() } else { w.to_lowercase() }, back, keep)) }
            _ => {
                let n = match after { End::Named(n) => n.clone(), End::Unknown(n) => format!("?{n}"), End::Nothing => "nothing".to_owned() };
                Err(no(format!("after {n} I expected an arrow, such as -knows-> or <-knows-, and found: {link}. A name of more than one word needs quotes, such as \"the house\"")))
            }
        }
    }
    /// When, to compare by, and as it was given.
    fn when(&mut self, what: &str) -> Result<(String, String), Refused> {
        let (t, _) = self.name()?.ok_or_else(|| no(format!("{what} needs a date")))?;
        let day = t.parse::<jiff::civil::Date>().is_ok() && t.len() == 10;
        if day { return Ok((t.clone(), t)); }
        let at: jiff::Timestamp = t.parse().map_err(|_| no(format!("{what} {t}: write a day as 2026-06-01, or a moment as 2026-06-01T09:30:00Z")))?;
        Ok((format!("{at:.3}"), t))
    }
    fn one(&mut self, what: &str) -> Result<(String, bool), Refused> {
        let (n, how) = self.name()?.ok_or_else(|| no(format!("{what} needs a name")))?;
        if how == How::Bare && n.starts_with('?') { return Err(no(format!("{what} needs a name, and an unknown cannot go there: each answer says who says so, and from what"))); }
        Ok((n, how == How::Mark))
    }
}

/// Every line of `text`.
pub fn lines(text: &str, given: Given<'_>) -> Result<Vec<Line>, Refused> {
    let mut unnamed = 0;
    let all: Vec<Line> = text.lines().filter(|l| !l.trim().is_empty()).map(|l| line(l, &mut unnamed, given)).collect::<Result<Vec<_>, _>>()?.concat();
    if all.is_empty() { return Err(no("there is nothing here")); }
    Ok(all)
}

/// One line, which may be several arrows in a row: each begins where the one before it ends, and what comes after them holds for all.
fn line(text: &str, unnamed: &mut usize, given: Given<'_>) -> Result<Vec<Line>, Refused> {
    let mut r = Read { rest: text, unnamed, given };
    let mut arrows = vec![]; let (mut left, mut ls) = r.end()?;
    loop {
        r.skip(); if r.rest == "-?" { r.rest = "-> ?"; }
        let (word, back, keep_going) = r.link(&left)?; let (right, rs) = r.end()?; let next = (right.clone(), rs);
        let (from, to, fs, ts) = if back { (right, left, rs, ls) } else { (left, right, ls, rs) };
        arrows.push((Arrow { from, word, to, keep_going }, [fs, ts])); (left, ls) = next;
        r.skip(); if !(r.rest.starts_with('-') || r.rest.starts_with("<-")) { break; }
    }
    let (first, [fs, ts]) = arrows[0].clone();
    let mut l = Line { arrow: first, as_of: None, known: None, since: None, until: None, gave: [None, None], says: None, sources: vec![], sure: [fs, ts, false], sure_sources: vec![] };
    while let Some((what, how)) = r.name()? {
        let slot = match what.as_str() {
            _ if how != How::Bare => return Err(no(format!("I do not know what \"{what}\" adds here"))),
            "as" => { let (of, _) = r.name()?.unwrap_or((String::new(), How::Bare)); if of != "of" { return Err(no("write it as: as of 2026-06-01")); } &mut l.as_of }
            "known" => &mut l.known, "since" => &mut l.since, "until" => &mut l.until,
            "says" => { if l.says.is_some() { return Err(no("says is written twice")); } let (w, sure) = r.one("says")?; l.says = Some(w); l.sure[2] = sure; continue; }
            "from" => { let (f, sure) = r.one("from")?; l.sources.push(f); l.sure_sources.push(sure); continue; }
            other => return Err(no(format!("I do not know what {other} adds here. A name of more than one word needs quotes. After an arrow come: as of, known, since, until, says, from"))),
        };
        if slot.is_some() { return Err(no(format!("{what} is written twice"))); }
        let (when, gave) = r.when(&what)?; if what == "since" { l.gave[0] = Some(gave); } else if what == "until" { l.gave[1] = Some(gave); }
        let slot = match what.as_str() { "as" => &mut l.as_of, "known" => &mut l.known, "since" => &mut l.since, _ => &mut l.until }; *slot = Some(if what == "since" || what == "until" { start(when) } else { when });
    }
    Ok(arrows.into_iter().map(|(arrow, [f, t])| Line { arrow, sure: [f, t, l.sure[2]], ..l.clone() }).collect())
}

const MIDNIGHT: &str = "T00:00:00.000Z";
/// What begins or ends on a day does so as the day begins.
fn start(t: String) -> String { if t.len() == 10 { t + MIDNIGHT } else { t } }
/// When something was learned, which has to be before `now`.
pub fn learned(text: &str, now: &str) -> Result<String, Refused> { let t = start(Read { rest: text, unnamed: &mut 0, given: Given::default() }.when("learned")?.0); if t.as_str() > now { Err(no("it cannot have been learned later than now")) } else { Ok(t) } }
/// When something ended, read as `until` is.
pub fn until(text: &str) -> Result<(String, String), Refused> { let (t, gave) = Read { rest: text, unnamed: &mut 0, given: Given::default() }.when("until")?; Ok((start(t), gave)) }
