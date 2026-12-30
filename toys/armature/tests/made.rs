//! M1 to M4: words made of arrows.
use armature::{Armature, Refused, Word, words};
use uuid::Uuid;
fn file(own: &str) -> String { format!(r#"{{"@context":{{"schema":"https://schema.org/","rdf":"http://www.w3.org/1999/02/22-rdf-syntax-ns#","rdfs":"http://www.w3.org/2000/01/rdf-schema#","arm":"urn:armature:","own":"urn:x:"}},"@graph":[{{"@id":"schema:parent"}},{{"@id":"schema:sibling"}}{own}]}}"#) }
fn made(n: &str, a: &str) -> String { format!(r#",{{"@id":"own:{n}","@type":"rdf:Property","rdfs:comment":"made for the test","arm:arrows":"{a}"}}"#) }
fn family() -> Armature {
    let w = words(&file(&[made("grandparent", "?from -parent-> ?x ; ?x -parent-> ?to"), made("child", "?to -parent-> ?from"), made("uncle", "?from -parent-> ?p ; ?p -sibling-> ?to"), made("cousin", "?from -uncle-> ?u ; ?u -child-> ?to"), made("ancestor", "?from -parent->+ ?to")].concat())).unwrap();
    let a = Armature::new(armature::alone(None, &w).unwrap(), &w).with_clock(|| "2026-08-01T12:00:00.000Z".into());
    for l in ["Ana -parent-> Ben  since 2000-01-01  says Ana", "Ben -parent-> Cy  since 1970-01-01  says Cy", "Cy -parent-> Di  since 1940-01-01  says Di", "Ben -sibling-> Eve  since 1975-01-01  says Cy", "Flo -parent-> Eve  since 2005-01-01  says Eve"] { a.say(Uuid::now_v7(), l).unwrap(); } a
}
fn got(a: &Armature, q: &str) -> Vec<String> { a.ask(q).unwrap().found.iter().map(|f| f.names.values().cloned().collect::<Vec<_>>().join(" ")).collect() }
#[test] fn a_made_word_is_asked_with_as_any_other() {
    let a = family(); assert_eq!(got(&a, "Ana -grandparent-> ?"), ["Cy"]); assert_eq!(got(&a, "Cy <-grandparent- ?"), ["Ana"]); assert_eq!(got(&a, "?x -grandparent-> ?y"), ["Ana Cy", "Ben Di"]); assert_eq!(got(&a, "Ana -cousin-> ?"), ["Flo"]);
    assert_eq!(got(&a, "Di -child->+ ?"), ["Ana", "Ben", "Cy"]); assert_eq!(got(&a, "Ana -ancestor-> ?"), ["Ben", "Cy", "Di"]); assert_eq!(got(&a, "?x -parent-> ? ; ?x -grandparent-> nothing".replace(';', "\n").as_str()), ["Cy Di", "Flo Eve"].map(|s| s.split(' ').rev().collect::<Vec<_>>().join(" ")));
}
#[test] fn when_and_who_hold_for_all_of_it_and_the_tellings_come_with_it() {
    let a = family(); let f = &a.ask("Ana -cousin-> ?").unwrap().found[0]; let mut b: Vec<&str> = f.behind[0].iter().map(|t| t.said.as_str()).collect(); b.sort_unstable(); assert_eq!(b, ["Ana -parent-> Ben", "Ben -sibling-> Eve", "Flo -parent-> Eve"]);
    assert_eq!(got(&a, "Ana -cousin-> ?  as of 2006-01-01"), ["Flo"]); assert!(got(&a, "Ana -cousin-> ?  as of 2003-01-01").is_empty()); assert!(got(&a, "Ana -cousin-> ?  says Cy").is_empty()); assert_eq!(got(&a, "Ben -uncle-> ?").len(), 0);
    a.say(Uuid::now_v7(), "Ben -sibling-> Eve  until 2010-01-01  says Cy").unwrap(); assert!(got(&a, "Ana -cousin-> ?").is_empty()); assert_eq!(got(&a, "Ana -cousin-> ?  as of 2006-01-01"), ["Flo"]);
    let e = a.say(Uuid::now_v7(), "Ana -cousin-> Gus  says Ana").unwrap_err(); assert!(matches!(e, Refused::NotUnderstood(w) if w.contains("cousin is made of other words")));
}
#[test] fn what_is_wrong_with_a_made_word_is_told() {
    let bad = [made("a", "?from -b-> ?to"), made("b", "?from -a-> ?to"), made("c", "?from -parent-> ?x"), made("d", "?from -likes-> ?to"), made("e", "?from -parent-> ?to  as of 2020-01-01"), made("f", "?from parent ?to")].concat(); let w = words(&file(&bad)).unwrap_err();
    for has in ["a is made of itself", "b is made of itself", "c is made of arrows that have no ?to", "d is made of likes, which is not listed", "e: when, who", "f: after ?from I expected an arrow"] { assert!(w.iter().any(|x| x.contains(has)), "{has}: {w:?}"); } let _: Vec<Word> = words(&file("")).unwrap();
}
