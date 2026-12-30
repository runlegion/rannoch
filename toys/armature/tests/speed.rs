//! A7 and A8. Prints; the numbers go to RESULTS.md.
use armature::{Armature, Word};
use std::time::Instant;
use uuid::Uuid;
#[test] fn a7_a8_how_long_it_takes() {
    let a = { let w = &[Word::Schema("knows".into()), Word::Schema("parentItem".into()), Word::Schema("author".into())]; Armature::new(armature::alone(None, w).unwrap(), w) };
    let t = Instant::now(); let step = Uuid::now_v7();
    // 1,000 replies in one tree, 100 friends of Ana, and others up to 100,000.
    for i in 1..=1000 { a.say(step, &format!("r{i} -parentItem-> r{}  says forum", i / 3)).unwrap(); }
    for i in 0..100 { a.say(step, &format!("Ana -knows-> f{i}  since 2026-01-01  says Ana")).unwrap(); }
    for i in 0..49_450 { a.say(step, &format!("r{i} -author-> u{}  says forum", i % 5000)).unwrap(); a.say(step, &format!("u{i} -knows-> u{}  says forum", i * 7 % 49_450)).unwrap(); }
    println!("said 100,000 in {:.1} s", t.elapsed().as_secs_f64());
    for (what, q) in [("100 answers", "Ana -knows-> ?x"), ("100 as of", "Ana -knows-> ?x  as of 2026-06-01"), ("keeps going through 1,000", "?r -parentItem->+ r0"), ("two lines, 1,000", "?r -parentItem->+ r0\n?r -author-> ?w"), ("two lines, one answer", "r9 -author-> ?w\n?w -knows-> ?x"), ("one line, cut at 1,000", "?r -author-> ?w")] {
        let mut ms: Vec<f64> = (0..7).map(|_| { let t = Instant::now(); let n = a.ask(q).unwrap().found.len(); assert!(n > 0); t.elapsed().as_secs_f64() * 1000.0 }).collect(); ms.sort_by(f64::total_cmp);
        println!("{what}: {:.2} ms, {} found", ms[3], a.ask(q).unwrap().found.len());
    }
}
/// T3: 100 words, and a thing that nobody has spoken of.
#[test] fn t3_a_hundred_words() {
    let w: Vec<Word> = (0..100).map(|i| Word::Own(format!("w{i}"), "made for the test".into())).collect(); let a = Armature::new(armature::alone(None, &w).unwrap(), &w); let step = Uuid::now_v7();
    for i in 0..20_000 { a.say(step, &format!("a{i} -w{}-> b{}  says z", i % 100, i % 700)).unwrap(); }
    for (what, q) in [("nobody has spoken of it", "zz -w1-> ?"), ("spoken of", "a5 -w5-> ?")] { let mut ms: Vec<f64> = (0..9).map(|_| { let t = Instant::now(); let _ = a.ask(q); t.elapsed().as_secs_f64() * 1000.0 }).collect(); ms.sort_by(f64::total_cmp); println!("100 words, {what}: {:.2} ms", ms[4]); }
}
