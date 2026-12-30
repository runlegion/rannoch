//! C1 to C3: arrows in a row, and an arrow with no word.
use armature::{Armature, Word};
use std::time::Instant;
use uuid::Uuid;
fn a() -> Armature {
    let w: Vec<Word> = ["knows", "memberOf", "location", "containedInPlace"].map(|n| Word::Schema(n.into())).to_vec(); let a = Armature::new(armature::alone(None, &w).unwrap(), &w).with_clock(|| "2026-08-01T12:00:00.000Z".into());
    for l in ["ana -knows-> sam", "ana -knows-> flo", "sam -knows-> rage", "rage -location-> ossus", "ossus -containedInPlace-> outer-rim", "flo -memberOf-> guild", "dax -location-> ossus"] { a.say(Uuid::now_v7(), &format!("{l}  since 2026-01-01  says z")).unwrap(); } a.say(Uuid::now_v7(), "sam -name-> Sam  says z").unwrap(); a
}
fn got(a: &Armature, q: &str) -> Vec<String> { a.ask(q).unwrap_or_else(|e| panic!("{q}: {e}")).found.iter().map(|f| f.names.values().cloned().collect::<Vec<_>>().join(" ")).collect() }
fn trail(a: &Armature, q: &str) -> Vec<String> { a.ask(q).unwrap().found[0].behind.iter().flatten().map(|t| t.said.clone()).collect() }
#[test] fn as_sean_typed_it() {
    let a = a(); let q = "ana -knows->sam->rage->ossus-?"; assert_eq!(got(&a, q), ["outer-rim"]);
    assert_eq!(trail(&a, q), ["ana -knows-> sam", "sam -knows-> rage", "rage -location-> ossus", "ossus -containedinplace-> outer-rim"]);
    assert_eq!(got(&a, "ana -knows-> sam -> rage -> ossus -> ?"), ["outer-rim"]); assert!(got(&a, "ana -knows->flo->rage-?").is_empty());
}
#[test] fn arrows_in_a_row_with_words_turns_and_unknowns() {
    let a = a(); assert_eq!(got(&a, "ana -knows-> ?x -knows-> ?y -location-> ?where"), ["ossus sam rage"]); assert_eq!(got(&a, "ana -knows->+ ?who -location-> ossus <-location- ?other"), ["dax rage", "rage rage"]);
    assert_eq!(got(&a, "ana -knows-> ?x -location-> ?  as of 2026-06-01").len(), 0); assert_eq!(got(&a, "?x -knows-> ?y -knows-> nothing"), ["ana flo", "sam rage"]);
}
#[test] fn an_arrow_with_no_word_is_any_word() {
    let a = a(); assert_eq!(got(&a, "rage -> ?"), ["ossus"]); assert_eq!(got(&a, "ossus <- ?"), ["dax", "rage"]); assert_eq!(got(&a, "?x -> nothing"  .replace("?x ->", "ana -knows->+ ?x ->").as_str()).len(), 0);
    assert_eq!(trail(&a, "ana ->+ outer-rim"), ["ana -knows-> sam", "sam -knows-> rage", "rage -location-> ossus", "ossus -containedinplace-> outer-rim"]); assert!(got(&a, "ana ->+ outer-rim  as of 2025-06-01").is_empty());
    assert!(a.say(Uuid::now_v7(), "ana -> bo  says z").unwrap_err().to_string().contains("with a word")); assert!(a.say(Uuid::now_v7(), "ana -knows-> bo -knows-> cy  says z").unwrap_err().to_string().contains("one arrow"));
}
#[test] fn how_long_a_hundred_words_take() {
    let w: Vec<Word> = (0..100).map(|i| Word::Own(format!("w{i}"), "made for the test".into())).collect(); let a = Armature::new(armature::alone(None, &w).unwrap(), &w); let step = Uuid::now_v7(); for i in 0..20_000 { a.say(step, &format!("t{i} -w{}-> t{}  says z", i % 100, i / 3)).unwrap(); }
    for q in ["t19999 -> ?", "t19999 -> t6666 -> t2222 -> ?", "t19999 ->+ t0"] { let mut ms: Vec<f64> = (0..9).map(|_| { let t = Instant::now(); assert_eq!(a.ask(q).unwrap().found.len(), 1); t.elapsed().as_secs_f64() * 1000.0 }).collect(); ms.sort_by(f64::total_cmp); println!("100 words, {q}: {:.2} ms", ms[4]); }
}
