//! The app's words, from its ontology: one JSON-LD file, in the shape schema.org publishes its own words in.
use crate::Word;
use serde_json::Value;

/// schema.org's properties at release 30.1, but for those it has replaced.
const SCHEMA_ORG: &str = include_str!("schema_org_30_1.txt");
const SCHEMA: &str = "https://schema.org/"; const PROPERTY: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#Property"; const COMMENT: &str = "http://www.w3.org/2000/01/rdf-schema#comment";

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
            Word::Own(name, c.to_owned())
        };
        if words.iter().any(|o| o.name() == word.name()) { wrong.push(format!("{} is listed twice", word.name())); } else { words.push(word); }
    }
    if words.is_empty() && wrong.is_empty() { wrong.push("no word is listed".into()); }
    if wrong.is_empty() { Ok(words) } else { Err(wrong) }
}
