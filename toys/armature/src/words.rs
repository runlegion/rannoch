//! The app's words, from its ontology: one JSON-LD file, in the shape schema.org publishes its own words in.
use crate::Word;
use serde_json::Value;

/// schema.org's properties at release 30.1, but for those it has replaced.
const SCHEMA_ORG: &str = include_str!("schema_org_30_1.txt");
const SCHEMA: &str = "https://schema.org/"; const PROPERTY: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#Property"; /// What says that a word is made of others. RDF has a way to say "this, then that" and no more; arrows say all that a question can.
const ARROWS: &str = "urn:armature:arrows"; const COMMENT: &str = "http://www.w3.org/2000/01/rdf-schema#comment";

/// The words that `text` lists: schema.org's by their names, and the app's own with what each one means. Every fault there is, when there is any.
pub fn words(text: &str) -> Result<Vec<Word>, Vec<String>> {
    let v: Value = serde_json::from_str(text).map_err(|e| vec![format!("this is not JSON: {e}")])?;
    let Some(context) = v["@context"].as_object() else { return Err(vec!["there is no @context in the file itself. One from elsewhere is not fetched".into()]) };
    let Some(graph) = v["@graph"].as_array() else { return Err(vec!["there is no @graph, the list of words".into()]) };
    let whole = |s: &str| s.split_once(':').and_then(|(p, n)| context.get(p)?.as_str().map(|base| format!("{base}{n}"))).unwrap_or_else(|| s.to_owned());
    let (mut words, mut wrong): (Vec<Word>, Vec<String>) = (vec![], vec![]);
    for w in graph {
        let Some(id) = w["@id"].as_str() else { wrong.push(format!("a word has no @id: {w}")); continue };
        let full = whole(id); let name = id.rsplit([':', '/', '#']).next().unwrap_or(id).to_owned();
        let comment = w.as_object().into_iter().flatten().find(|(k, _)| whole(k) == COMMENT).and_then(|(_, v)| v.as_str()).filter(|s| !s.trim().is_empty());
        let word = if let Some(n) = full.strip_prefix(SCHEMA) {
            if SCHEMA_ORG.lines().all(|l| l != n) { wrong.push(format!("schema.org has no property called {n}")); continue; }
            if comment.is_some() { wrong.push(format!("{n} is schema.org's, and means what schema.org says. Give a word of your own another name")); continue; }
            Word::Schema(name)
        } else {
            if w["@type"].as_str().map(whole).as_deref() != Some(PROPERTY) { wrong.push(format!("{id} is not said to be an rdf:Property")); continue; }
            let Some(c) = comment else { wrong.push(format!("{id} does not say what it means: add an rdfs:comment")); continue };
            if SCHEMA_ORG.lines().any(|l| l == name) { wrong.push(format!("{name} is schema.org's already: use schema:{name}, or another name")); continue; }
            match w.as_object().into_iter().flatten().find(|(k, _)| whole(k) == ARROWS).map(|(_, v)| v.as_str()) { None => Word::Own(name, c.to_owned()), Some(Some(a)) => Word::Made(name, c.to_owned(), a.replace(';', "\n")), Some(None) => { wrong.push(format!("{id}: what it is made of has to be written in arrows")); continue } }
        };
        if let Some(o) = words.iter().find(|o| o.name().eq_ignore_ascii_case(word.name())) { wrong.push(if o.name() == word.name() { format!("{} is listed twice", word.name()) } else { format!("{} and {} differ only in capitals: give one another name", o.name(), word.name()) }); } else { words.push(word); }
    }
    made(&words, &mut wrong);
    if words.is_empty() && wrong.is_empty() { wrong.push("no word is listed".into()); }
    if wrong.is_empty() { Ok(words) } else { Err(wrong) }
}

/// Finds what is wrong with the words that are made of others.
fn made(words: &[Word], wrong: &mut Vec<String>) {
    use crate::read::{End, lines};
    let uses = |w: &Word| if let Word::Made(_, _, a) = w { lines(a, crate::Given::default()).map(|l| l.into_iter().map(|l| l.arrow.word).collect::<Vec<_>>()).unwrap_or_default() } else { vec![] };
    for w in words {
        let Word::Made(name, _, arrows) = w else { continue };
        let l = match lines(arrows, crate::Given::default()) { Ok(l) => l, Err(e) => { wrong.push(format!("{name}: {e}")); continue } };
        for end in ["from", "to"] { if !l.iter().any(|l| [&l.arrow.from, &l.arrow.to].contains(&&End::Unknown(end.into()))) { wrong.push(format!("{name} is made of arrows that have no ?{end}")); } }
        if l.iter().any(|l| l.since.is_some() || l.until.is_some() || l.as_of.is_some() || l.known.is_some() || l.says.is_some() || !l.sources.is_empty()) { wrong.push(format!("{name}: when, who and from what are asked with the word, and not written into it")); }
        for u in uses(w) { if u != "name" && words.iter().all(|w| w.name() != u) { wrong.push(format!("{name} is made of {u}, which is not listed")); } }
        let (mut seen, mut todo) = (std::collections::HashSet::new(), uses(w)); while let Some(u) = todo.pop() { if u == *name { wrong.push(format!("{name} is made of itself. To keep going, use +")); break; } if seen.insert(u.clone()) { todo.extend(words.iter().filter(|w| w.name() == u).flat_map(uses)); } }
    }
}
