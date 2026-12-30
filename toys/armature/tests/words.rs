//! The app's words come from one JSON-LD file.
use armature::{Word, words};
#[test] fn the_file_of_this_toy_is_read() { let w = words(include_str!("../words.jsonld")).unwrap(); assert_eq!(w.len(), 8); assert!(matches!(&w[0], Word::Schema(n) if n == "knows")); assert!(matches!(&w[7], Word::Own(n, m) if n == "because" && m.contains("reason"))); }
#[test] fn every_fault_is_told_at_once() {
    let f = |g: &str| words(&format!(r#"{{"@context":{{"schema":"https://schema.org/","rdf":"http://www.w3.org/1999/02/22-rdf-syntax-ns#","rdfs":"http://www.w3.org/2000/01/rdf-schema#","own":"urn:x:"}},"@graph":[{g}]}}"#)).unwrap_err();
    let w = f(r#"{"@id":"schema:hasPrecondition"},{"@id":"own:because"},{"@id":"own:needs","@type":"rdf:Property"},{"@id":"own:knows","@type":"rdf:Property","rdfs:comment":"has met"},{"@id":"schema:about","rdfs:comment":"near"},{"@id":"schema:author"},{"@id":"https://schema.org/author"}"#);
    for (i, has) in ["no property called hasPrecondition", "own:because is not said to be", "own:needs does not say what it means", "knows is schema.org's already", "about is schema.org's, and means", "author is listed twice"].iter().enumerate() { assert!(w[i].contains(has), "{i}: {w:?}"); } assert_eq!(w.len(), 6);
    // smugglr's: a store does not tell capitals apart, and two words would have shared one table.
    assert!(f(r#"{"@id":"schema:knows"},{"@id":"own:Knows","@type":"rdf:Property","rdfs:comment":"has met"}"#)[0].contains("differ only in capitals"));
    assert!(f("")[0].contains("no word")); assert!(words("{}").unwrap_err()[0].contains("@context")); assert!(words(r#"{"@context":"https://schema.org","@graph":[]}"#).unwrap_err()[0].contains("not fetched")); assert!(words("<rdf/>").unwrap_err()[0].contains("not JSON"));
}
