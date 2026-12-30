//! A1 to A4 and A6, and the errors.
use armature::{Also, Answer, Given, Armature, Opened, Refused, Word};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

fn all_words() -> Vec<Word> { vec![Word::Schema("knows".into()), Word::Schema("about".into()), Word::Schema("author".into()), Word::Schema("parentItem".into()), Word::Schema("homeLocation".into()), Word::Own("wants".into(), "said that they want it".into()), Word::Own("voice".into(), "the one person behind an account".into()), Word::Own("talksAbout".into(), "has said something of it".into())] }
struct T { a: Armature, day: Arc<Mutex<String>> }
impl T {
    fn new() -> Self { let day = Arc::new(Mutex::new("2026-06-01".to_owned())); let d = day.clone(); Self { a: Armature::new(armature::alone(None, &all_words()).unwrap(), &all_words()).with_clock(move || format!("{}T12:00:00.000Z", d.lock().unwrap())), day } }
    fn on(&self, day: &str) { *self.day.lock().unwrap() = day.into(); }
    fn say(&self, s: &str) -> String { self.a.say(Uuid::now_v7(), s).unwrap().names.pop().unwrap() }
    fn ask(&self, s: &str) -> Answer { self.a.ask(s).unwrap() }
    fn got(&self, s: &str, k: &str) -> Vec<String> { self.ask(s).found.iter().map(|f| f.names[k].clone()).collect() }
    fn yes(&self, s: &str) -> bool { !self.ask(s).found.is_empty() }
    fn no(&self, s: &str) -> Refused { self.a.ask(s).unwrap_err() }
}

#[test] fn a1_how_many_different_people_want_this() {
    let t = T::new();
    for (acc, voice) in [("u1", "Ana"), ("u2", "Ana"), ("u3", "Ben"), ("u4", "Cy")] { t.say(&format!("{acc} -voice-> {voice}  says eavesdrop")); }
    for acc in ["u1", "u2", "u3"] { t.say(&format!("{acc} -wants-> \"character creator\"  says {acc}  from post-{acc}")); }
    let a = t.ask("?account -wants-> \"character creator\"\n?account -voice-> ?voice");
    let voices: std::collections::BTreeSet<_> = a.found.iter().map(|f| f.names["voice"].clone()).collect();
    assert_eq!((a.found.len(), voices.len(), a.cut), (3, 2, false));
}
#[test] fn a1_what_else_do_they_talk_about() {
    let t = T::new();
    for (v, x) in [("Ana", "Exodus"), ("Ana", "Anthem"), ("Ben", "Anthem"), ("Cy", "Exodus")] { t.say(&format!("{v} -talksAbout-> {x}  says {v}")); }
    assert_eq!(t.got("?voice -talksAbout-> Exodus\n?voice -talksAbout-> ?other", "other"), ["Anthem", "Exodus", "Exodus"]);
}
#[test] fn a1_who_says_so_and_from_what_back_to_the_voices() {
    let t = T::new();
    let post = t.say("Ana -wants-> pets  since 2026-03-03  says Ana  from post-1");
    let found = t.say(&format!("players -wants-> pets  says eavesdrop  from {post}"));
    let a = t.ask("players -wants-> ?x"); let b = &a.found[0].behind[0][0];
    assert_eq!((b.says.as_str(), b.from[0].as_str(), b.name.as_str()), ("eavesdrop", post.as_str(), found.as_str()));
    let Opened::Told { telling: p, .. } = t.a.open(&b.from[0]).unwrap() else { panic!() };
    assert_eq!((p.said.as_str(), p.says.as_str(), p.from[0].as_str(), p.since.as_deref()), ("Ana -wants-> pets", "Ana", "post-1", Some("2026-03-03")));
    // What rests on it, once we were wrong about it.
    t.a.wrong(Uuid::now_v7(), &post, "eavesdrop", &["she was joking"]).unwrap();
    assert_eq!(t.got(&format!("?who -wants-> ?what  from {post}"), "who"), ["players"]);
    assert!(matches!(t.a.open(&post).unwrap(), Opened::Told { wrong: why, .. } if why[0].from == ["she was joking"]));
}
#[test] fn a1_everything_under_a_post_and_by_whom() {
    let t = T::new();
    for (r, p, w) in [("r1", "p7", "Ana"), ("r2", "r1", "Ben"), ("r3", "r2", "Ana"), ("x", "p8", "Cy")] { t.say(&format!("{r} -parentItem-> {p}  says forum")); t.say(&format!("{r} -author-> {w}  says forum")); }
    let a = t.ask("?reply -parentItem->+ p7\n?reply -author-> ?who");
    let got: Vec<_> = a.found.iter().map(|f| (f.names["reply"].as_str(), f.names["who"].as_str())).collect();
    assert_eq!(got, [("r1", "Ana"), ("r2", "Ben"), ("r3", "Ana")]);
    // A6: the trail joins one end to the other, in order.
    assert_eq!(a.found[2].behind[0].iter().map(|b| b.said.as_str()).collect::<Vec<_>>(), ["r3 -parentitem-> r2", "r2 -parentitem-> r1", "r1 -parentitem-> p7"]);
    assert_eq!(t.got("p7 <-parentItem-+ ?reply", "reply"), ["r1", "r2", "r3"]);
    assert_eq!(t.got("r3 -parentItem->+ ?up", "up"), ["p7", "r1", "r2"]);
}

/// A2: eavesdrop's table. Told on 1 June, looked at from August.
#[test] fn a2_stopped_wrong_and_undone() {
    let q = |t: &T| (t.yes("Ana -homeLocation-> Rome"), t.yes("Ana -homeLocation-> Rome  as of 2026-06-15"), t.yes("Ana -homeLocation-> Rome  known 2026-06-15"));
    let start = || { let t = T::new(); let step = Uuid::now_v7(); let n = t.a.say(step, "Ana -homeLocation-> Rome  since 2026-06-01  says Ana").unwrap().names.remove(0); t.say("Ana -knows-> Rome  says Ana"); t.on("2026-08-01"); (t, step, n) };
    let (t, ..) = start(); assert_eq!(q(&t), (true, true, true));
    let (t, ..) = start(); t.say("Ana -homeLocation-> Rome  until 2026-07-01  says Ana"); assert_eq!(q(&t), (false, true, true));
    let (t, _, n) = start(); t.a.wrong(Uuid::now_v7(), &n, "Ben", &[]).unwrap(); assert_eq!(q(&t), (false, false, true));
    let (t, step, n) = start(); t.a.undo(step).unwrap(); assert_eq!(q(&t), (false, false, false)); assert_eq!(t.a.open(&n).unwrap(), Opened::Undone);
}
#[test] fn a2_both_times_on_one_line() {
    let t = T::new(); let n = t.say("Ana -homeLocation-> Rome  since 2026-01-01  says Ana"); t.on("2026-11-20"); t.a.wrong(Uuid::now_v7(), &n, "Ben", &[]).unwrap(); t.on("2026-12-01");
    assert!(t.yes("Ana -homeLocation-> Rome  as of 2026-10-01  known 2026-11-01")); assert!(!t.yes("Ana -homeLocation-> Rome  as of 2026-10-01  known 2026-11-30"));
}
#[test] fn a2_one_wrong_telling_leaves_the_others() {
    let t = T::new(); let n = t.say("Ana -wants-> pets  says Ana  from post-1"); t.say("Ana -wants-> pets  says Ana  from post-2"); t.a.wrong(Uuid::now_v7(), &n, "Ben", &[]).unwrap();
    let a = t.ask("Ana -wants-> ?x"); assert_eq!((a.found.len(), a.found[0].behind[0].len(), a.found[0].behind[0][0].from[0].as_str()), (1, 1, "post-2"));
}
#[test] fn a2_a_step_that_runs_again_says_it_once() {
    let t = T::new(); let s = Uuid::now_v7(); let line = "Ana -knows-> Ben  says Ana";
    t.a.say(s, line).unwrap(); t.a.say(s, line).unwrap(); assert_eq!(t.ask("Ana -knows-> ?x").found[0].behind[0].len(), 1);
    t.a.undo(s).unwrap(); assert_eq!(t.no("Ana -knows-> ?x"), Refused::NoSuchThing("Ana".into())); t.a.say(s, line).unwrap(); assert_eq!(t.ask("Ana -knows-> ?x").found[0].behind[0].len(), 1);
}

#[test] fn a1_what_has_nobody_answered() {
    let t = T::new();
    for p in ["q1", "q2", "q3"] { t.say(&format!("{p} -about-> Armature  says legion")); }
    t.say("r1 -parentItem-> q1  says legion"); let wrong = t.say("r2 -parentItem-> q2  says legion");
    let q = "?x -about-> Armature\n?x <-parentItem- nothing";
    assert_eq!(t.got(q, "x"), ["q3"]); t.a.wrong(Uuid::now_v7(), &wrong, "legion", &[]).unwrap(); assert_eq!(t.got(q, "x"), ["q2", "q3"]);
    assert!(t.yes("q3 <-parentItem- nothing")); assert!(!t.yes("q1 <-parentItem- nothing"));
    for (q, has) in [("?x -about-> nothing", "another line"), ("nothing -about-> nothing", "both ends"), ("q1 <-parentItem-+ nothing", "leave out the +")] { assert!(t.no(q).to_string().contains(has)); }
    assert!(t.a.say(Uuid::now_v7(), "q1 -about-> nothing  says legion").unwrap_err().to_string().contains("nothing"));
}
#[test] fn a1_what_sean_said_as_far_as_we_knew() {
    let t = T::new(); for (x, d) in [("s1", "2026-12-28"), ("s2", "2026-12-29")] { t.on(d); t.say(&format!("{x} -author-> Sean  says legion  from \"the talk\"")); t.say(&format!("{x} -about-> \"rannoch's tables\"  says legion")); }
    assert_eq!(t.got("?x -author-> Sean\n?x -about-> \"rannoch's tables\"  known 2026-12-28", "x"), ["s1"]);
}

// Eavesdrop's faults, from a real thread, 2026-12-29.
#[test] fn b1_one_persons_stop_does_not_silence_another() {
    let t = T::new(); t.on("2026-08-01"); let ana = t.say("game -about-> lag  since 2026-05-01  says Ana"); t.say("game -about-> lag  since 2026-05-02  says Ben");
    let s = t.a.say(Uuid::now_v7(), "game -about-> lag  until 2026-07-01  says Ben").unwrap(); assert_eq!(s.ended, Some(1));
    assert!(t.yes("game -about-> ?  says Ana")); assert!(!t.yes("game -about-> ?  says Ben"));
    // Ben may still end hers, by naming it, and it shows who did.
    t.a.stopped(Uuid::now_v7(), &ana, "2026-07-01", "Ben", &["the patch"]).unwrap(); assert!(!t.yes("game -about-> ?  says Ana")); assert!(t.yes("game -about-> ?  as of 2026-06-01  says Ana"));
    let Opened::Told { stopped, wrong, .. } = t.a.open(&ana).unwrap() else { panic!() }; assert_eq!((stopped.len(), wrong.len(), stopped[0].says.as_str(), stopped[0].from[0].as_str()), (1, 0, "Ben", "the patch"));
}
#[test] fn b2_a_stop_does_not_end_what_is_said_after_it() {
    let t = T::new(); t.say("game -about-> bugs  until 2026-05-01  says Ben  from post-9"); t.say("game -about-> bugs  says Cy"); assert!(t.yes("game -about-> ?  says Cy"));
    t.say("game -about-> bugs  says Ben"); assert!(t.yes("game -about-> ?  says Ben")); t.say("game -about-> bugs  until 2026-05-02  says Ben"); assert!(!t.yes("game -about-> ?  says Ben"));
}
#[test] fn b3_all_that_rests_on_a_source() {
    let t = T::new(); let post = t.say("Ana -about-> bugs  says Ana  from post-9"); t.say(&format!("game -about-> bugs  since 2026-01-01  until 2026-05-01  says Ben  from {post}")); let f = t.say(&format!("Ben -knows-> Ana  says Ben  from {post}")); t.a.wrong(Uuid::now_v7(), &f, "Ben", &[&post]).unwrap();
    assert_eq!(t.a.rests_on(&post).unwrap().came.len(), 4); assert_eq!(t.a.rests_on("post-9").unwrap().came.len(), 1); assert!(t.a.rests_on(&f).unwrap().came.is_empty()); assert_eq!(t.a.rests_on("post-8").unwrap_err(), Refused::NoSuchThing("post-8".into()));
}
#[test] fn b4_names_that_strangers_wrote() {
    let t = T::new(); let bad = "x\"  from \"hn:1\nline \\ two $a";
    t.a.say_with(Uuid::now_v7(), "$who -knows-> Ben  says $who", Given { names: &[("who", bad)], ..Given::default() }).unwrap();
    let a = t.a.ask_with("? -knows-> Ben  says $who", Given { names: &[("who", bad)], ..Given::default() }, 10).unwrap(); let b = &a.found[0].behind[0][0];
    assert_eq!((a.found[0].names["?1"].as_str(), b.says.as_str(), b.from.len()), (bad, bad, 0));
    // What it says can be said again as it stands.
    let again = format!("{}  says Cy", b.said); t.say(&again); assert_eq!(t.ask("? -knows-> Ben  says Cy").found[0].names["?1"], bad);
    assert!(t.a.ask_with("$a -knows-> ?", Given::default(), 1).unwrap_err().to_string().contains("$a"));
}
#[test] fn b5_errors_that_help() {
    let t = T::new(); t.say("game -about-> bugs  says Ana");
    assert_eq!(t.a.open("game").unwrap_err(), Refused::NoSuchTelling("game".into())); assert!(t.no("game -about-> ?  says ?who").to_string().contains("unknown cannot go there"));
    assert!(t.a.say(Uuid::now_v7(), "game -about-> bugs  says ?who").is_err());
    assert_eq!(t.a.say(Uuid::now_v7(), "gmae -about-> bugs  until 2026-05-01  says Ana").unwrap().ended, Some(0));
}

// Legion's: a name is not a thing. In by a name, and out with one.
#[test] fn c1_two_things_called_the_same_stay_two() {
    let t = T::new(); for s in ["t1 -name-> tables  says legion", "t2 -name-> tables  says rafters", "m1 -about-> t1  says legion", "m2 -about-> t2  says rafters", "t1 -name-> \"rannoch's tables\"  says legion"] { t.say(s); }
    assert_eq!(t.no("?x -about-> tables"), Refused::WhichOne("tables".into(), vec!["t1".into(), "t2".into()])); assert_eq!(t.no("?x -about-> tables").to_string(), "tables is the name of 2 things: t1, t2. Which one?");
    assert_eq!(t.got("?x -about-> \"rannoch's tables\"", "x"), ["m1"]); assert_eq!(t.got("?x -about-> t2", "x"), ["m2"]);
    let a = t.ask("m1 -about-> ?t"); assert_eq!((a.found[0].names["t"].as_str(), &a.called["t1"]), ("t1", &vec!["rannoch's tables".to_owned(), "tables".into()]));
    assert_eq!(t.got("?t -name-> tables\n?x -about-> ?t", "x"), ["m1", "m2"]);
}
#[test] fn c2_saying_never_joins_two_things_by_a_name() {
    let t = T::new(); t.say("t1 -name-> tables  says legion"); let say = |s: &str| t.a.say(Uuid::now_v7(), s).unwrap_err().to_string();
    assert!(say("m2 -about-> tables  says rafters").contains("tables is a name, of t1")); assert!(say("tables -about-> m2  says rafters").contains("a name, of t1"));
    // What was used as a thing may still be somebody's name: the thing is meant, and the answer says so.
    t.say("m3 -about-> chairs  says rafters"); t.say("t3 -name-> chairs  says legion"); let a = t.ask("?x -about-> chairs"); assert_eq!((a.found[0].names["x"].as_str(), &a.also), ("m3", &vec![Also { written: "chairs".into(), names: vec!["t3".into()] }]));
    assert!(say("p1 -name-> Ana  says Ana").contains("After says comes the thing itself: p1"));
}
#[test] fn c3_a_new_name_leaves_the_old_way_in() {
    let t = T::new(); t.on("2026-08-01"); t.say("p1 -name-> Ana  since 2026-01-01  until 2026-07-01  says p1"); t.say("p1 -name-> Anna  since 2026-07-01  says p1"); t.say("p1 -knows-> p2  says p1");
    assert_eq!(t.got("Ana -knows-> ?x", "x"), ["p2"]); assert_eq!(t.ask("?x -knows-> p2").called["p1"], ["Anna"]); assert_eq!(t.no("Anya -knows-> ?x"), Refused::NoSuchThing("Anya".into()));
}
#[test] fn c4_a_wrong_name_leads_nowhere() {
    let t = T::new(); let n = t.say("p1 -name-> Ana  says Ben"); t.say("p2 -name-> Ana  says Cy"); t.say("p1 -knows-> p2  says Ben"); t.say("p2 -knows-> p1  says Cy");
    t.a.wrong(Uuid::now_v7(), &n, "Ben", &[]).unwrap(); assert_eq!(t.got("Ana -knows-> ?x", "x"), ["p1"]); assert!(!t.ask("Ana -knows-> ?x").called.contains_key("p1"));
}
// Eavesdrop's: "I play it", and later "I played from 2012 to 2015".
#[test] fn b6_a_span_in_the_past_leaves_the_undated_alone() {
    let t = T::new(); t.say("Ana -knows-> Ben  says Ana"); t.say("Ana -knows-> Ben  since 2012-01-01  until 2015-01-01  says Ana"); assert!(t.yes("Ana -knows-> Ben"));
    t.say("Ana -knows-> Ben  until 2026-05-01  says Ana"); assert!(!t.yes("Ana -knows-> Ben"));
}

#[test] fn c5_who_says_so_is_a_thing_too() {
    let t = T::new(); t.on("2026-08-01"); for s in ["p1 -name-> Ana  says forum", "p2 -name-> Ana  says forum", "p2 -name-> Annie  says forum"] { t.say(s); } let no = |s: &str| t.a.say(Uuid::now_v7(), s).unwrap_err().to_string();
    assert!(no("game -about-> lag  says Ana").contains("a name, of p1, p2")); assert!(no("game -about-> lag  says forum  from Annie").contains("a name, of p2"));
    let n = t.say("game -about-> lag  since 2026-05-01  says p1  from p2"); assert_eq!(t.a.say(Uuid::now_v7(), "game -about-> lag  until 2026-07-01  says p2").unwrap().ended, Some(0));
    assert!(matches!(t.no("game -about-> ?  says Ana"), Refused::WhichOne(..))); assert!(t.ask("game -about-> ?  says Annie").found.is_empty()); assert!(t.yes("game -about-> ?  says p1  from Annie"));
    assert_eq!(t.a.rests_on("Annie").unwrap().came[0].name, n); assert!(matches!(t.a.rests_on("Ana"), Err(Refused::WhichOne(..)))); assert!(t.a.wrong(Uuid::now_v7(), &n, "Annie", &[]).is_err());
}
#[test] fn c6_known_goes_in_by_the_names_known_then() {
    let t = T::new(); t.say("t1 -name-> tables  says legion"); t.say("m1 -about-> t1  says legion"); t.on("2026-06-20"); t.say("t2 -name-> tables  says legion");
    assert!(matches!(t.no("?x -about-> tables"), Refused::WhichOne(..))); assert_eq!(t.got("?x -about-> tables  known 2026-06-10", "x"), ["m1"]);
}
#[test] fn c7_joining_machines_hides_no_name() {
    let (one, two) = (T::new(), T::new()); one.say("t1 -name-> tables  says legion"); one.say("m1 -about-> t1  says legion"); two.say("m9 -about-> tables  says rafters"); one.a.bring(&two.a).unwrap();
    let a = one.ask("?x -about-> tables"); assert_eq!((a.found.len(), a.found[0].names["x"].as_str(), a.also[0].names[0].as_str()), (1, "m9", "t1"));
}
#[test] fn b7_a_span_ends_only_what_began_inside_it() {
    for longer in ["since 2010-01-01  until 2020-01-01", "since 2010-01-01"] { for first in [true, false] {
        let t = T::new(); let mut l = vec![format!("Ana -knows-> Ben  {longer}  says Ana"), "Ana -knows-> Ben  since 2012-01-01  until 2015-01-01  says Ana".to_owned()]; if first { l.reverse(); } for s in l { t.say(&s); }
        assert!(t.yes("Ana -knows-> Ben  as of 2017-01-01"), "{longer} {first}");
    } }
    let t = T::new(); t.say("Ana -knows-> Ben  since 2012-01-01  says Ana"); t.say("Ana -knows-> Ben  since 2012-01-01  until 2015-01-01  says Ana"); assert!(!t.yes("Ana -knows-> Ben"));
}

// Eavesdrop's: a day is yes when a span that was told covers it.
#[test] fn b8_spans_that_overlap_each_keep_their_own_end() {
    let mut x = 7u64; let mut roll = move |n: u64| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; (x >> 20) % n }; let (mut yes, mut asked) = (0, 0);
    for _ in 0..200 {
        let t = T::new(); let spans: Vec<(u64, u64)> = (0..2 + roll(2)).map(|_| { let s = 2000 + roll(18); (s, s + 1 + roll(8)) }).collect();
        for (s, u) in &spans { t.say(&format!("Ana -knows-> Ben  since {s}-01-01  until {u}-01-01  says Ana")); }
        for y in (2000..2026).step_by(3) { let want = spans.iter().any(|(s, u)| *s <= y && y < *u); asked += 1; yes += usize::from(want); assert_eq!(t.yes(&format!("Ana -knows-> Ben  as of {y}-06-01")), want, "{spans:?} {y}"); }
    }
    assert!(yes > 300 && yes < asked);
}
#[test] fn b9_what_can_shorten_a_span() {
    let start = || { let t = T::new(); let n = t.a.say(Uuid::now_v7(), "Ana -knows-> Ben  since 2012-01-01  until 2020-01-01  says Ana").unwrap().names; (t, n) }; let q = "Ana -knows-> Ben  as of 2017-01-01"; let late = "Ana -knows-> Ben  as of 2023-01-01";
    let (t, _) = start(); assert!(t.yes(q)); t.say("Ana -knows-> Ben  until 2015-01-01  says Ana"); assert!(!t.yes(q));
    let (t, n) = start(); t.a.wrong(Uuid::now_v7(), &n[1], "Ana", &[]).unwrap(); assert!(t.yes(late)); t.say("Ana -knows-> Ben  since 2012-01-01  until 2015-01-01  says Ana"); assert!(!t.yes(q));
}
#[test] fn b10_a_day_and_a_moment_meet() {
    let t = T::new(); t.say("Ana -knows-> Ben  since 2012-01-01  says Ana"); t.say("Ana -knows-> Ben  since 2012-01-01T00:00:00Z  until 2015-01-01  says Ana"); assert!(!t.yes("Ana -knows-> Ben  as of 2017-01-01")); assert_eq!(t.ask("Ana -knows-> Ben  as of 2013-01-01").found[0].behind[0][0].since.as_deref(), Some("2012-01-01"));
}
#[test] fn c8_wrong_and_stopped_say_when_a_teller_is_also_a_name() {
    let t = T::new(); let n = t.say("game -about-> lag  says bob"); t.say("p1 -name-> bob  says forum"); assert_eq!(t.a.stopped(Uuid::now_v7(), &n, "2026-07-01", "bob", &[]).unwrap().also[0].names, ["p1"]); assert_eq!(t.a.wrong(Uuid::now_v7(), &n, "bob", &[]).unwrap().also[0].names, ["p1"]);
}

// Eavesdrop's, on the spec: a stranger's name must not stop the app from saying a thing.
#[test] fn d1_a_mark_given_is_never_refused_for_being_a_name() {
    let t = T::new(); let hn = |line: &str, marks: &[(&str, &str)]| t.a.say_with(Uuid::now_v7(), line, Given { marks, ..Given::default() });
    t.say("acct1 -name-> en  says hn"); t.say("acct2 -name-> post9  says hn"); assert!(t.a.say(Uuid::now_v7(), "post1 -about-> en  says hn").is_err());
    let s = hn("$p -about-> $l  says hn", &[("p", "post1"), ("l", "en")]).unwrap(); assert_eq!(s.also, [Also { written: "en".into(), names: vec!["acct1".into()] }]);
    hn("$p -about-> war  says $p  from $p", &[("p", "post9")]).unwrap(); assert_eq!(t.got("post9 -about-> ?x", "x"), ["war"]);
    // Asked by the mark, the thing is meant, and one that nobody has spoken of is not found by somebody's name.
    let ask = |m: &str| t.a.ask_with("$m -about-> ?x", Given { marks: &[("m", m)], ..Given::default() }, 10); assert_eq!(ask("post9").unwrap().found.len(), 1); t.say("acct3 -name-> post7  says hn"); assert_eq!(ask("post7").unwrap_err(), Refused::NoSuchThing("post7".into()));
    // The check that catches slips is still there for what is written, even in the same line.
    t.say("acct4 -name-> fr  says hn"); assert!(hn("$m -about-> fr  says hn", &[("m", "fr")]).is_err());
    assert!(t.a.say_with(Uuid::now_v7(), "$m -about-> war  says hn", Given { names: &[("m", "x")], marks: &[("m", "x")] }).unwrap_err().to_string().contains("both"));
}
#[test] fn d2_all_lines_or_none() {
    let t = T::new(); t.say("p1 -name-> Ana  says hn"); let e = t.a.say_all(Uuid::now_v7(), &["p3 -knows-> p4  says p3", "Ana -knows-> p4  says p3"], Given::default()).unwrap_err(); assert_eq!(e.0, 1); assert_eq!(t.no("p3 -knows-> ?"), Refused::NoSuchThing("p3".into()));
    // A later line knows of an earlier one.
    assert_eq!(t.a.say_all(Uuid::now_v7(), &["p5 -name-> Cy  says hn", "Cy -knows-> p1  says hn"], Given::default()).unwrap_err().0, 1); assert_eq!(t.a.say_all(Uuid::now_v7(), &["p5 -name-> Cy  says hn", "p5 -knows-> p1  says hn"], Given::default()).unwrap().len(), 2);
}
#[test] fn d5_a_step_is_learned_at_one_time() {
    let n = std::sync::atomic::AtomicUsize::new(0); let a = Armature::new(armature::alone(None, &all_words()).unwrap(), &all_words()).with_clock(move || format!("2026-06-01T12:00:{:02}.000Z", n.fetch_add(1, std::sync::atomic::Ordering::SeqCst)));
    a.say_all(Uuid::now_v7(), &["a -knows-> b  says z", "a -knows-> c  says z", "a -knows-> d  says z"], Given::default()).unwrap(); let t: std::collections::BTreeSet<String> = a.ask("a -knows-> ?").unwrap().found.iter().map(|f| f.behind[0][0].learned.clone()).collect(); assert_eq!(t.len(), 1);
}
#[test] fn d3_old_records_keep_the_day_they_were_learned() {
    let t = T::new(); t.on("2026-12-29"); t.a.move_in(Uuid::now_v7(), &["Ana -knows-> Ben  says Ana  from old-1"], Given::default(), "2026-06-03").unwrap(); assert!(t.yes("Ana -knows-> Ben  known 2026-06-03")); assert!(!t.yes("Ana -knows-> Ben  known 2026-06-02"));
    let e = t.a.move_in(Uuid::now_v7(), &["Ana -knows-> Cy  says Ana"], Given::default(), "2026-12-30").unwrap_err(); assert!(e.1.to_string().contains("later than now"));
}
// Eavesdrop's, on the spec: the scenarios as they are now written.
#[test] fn d4_she_played_it_twice() {
    let t = T::new(); t.on("2026-12-29"); for s in ["Ana -knows-> game  says Ana", "Ana -knows-> game  since 2010-01-01  until 2015-01-01  says Ana", "Ana -knows-> game  since 2012-01-01  until 2020-01-01  says Ana"] { t.say(s); }
    for y in 2010..2020 { assert!(t.yes(&format!("Ana -knows-> game  as of {y}-06-01")), "{y}"); } let a = t.ask("Ana -knows-> game  as of 2020-06-01"); assert_eq!((a.found.len(), a.undated), (0, 1)); assert!(t.yes("Ana -knows-> game"));
}

// Sean's: everything is forced lower. Words are; a name leads in however it is written, and comes out as it was given.
#[test] fn e1_capitals_do_not_count() {
    let t = T::new(); t.say("p1 -NAME-> Ana  says forum"); t.say("p1 -HomeLocation-> Rome  says p1"); assert_eq!(t.got("p1 -homelocation-> ?x", "x"), ["Rome"]); let a = t.ask("ANA -homeLocation-> ?x"); assert_eq!(a.found.len(), 1); assert_eq!(t.ask("?p -homeLocation-> Rome").called["p1"], ["Ana"]);
    t.say("p2 -name-> ana  says forum"); assert!(matches!(t.no("Ana -knows-> ?"), Refused::WhichOne(..)));
}

// Sean's: names of things you can do whatever you want with, data of things do not touch.
#[test] fn e2_what_was_told_comes_back_as_it_was_told() {
    let t = T::new(); for s in ["2026-05-01T09:30:00+02:00", "2026-05-01T00:00:00Z", "2026-05-01"] { t.a.say(Uuid::now_v7(), &format!("aB -knows-> \"Ünï  Cödé\"  since {s}  says Zz  from {s}")).unwrap(); }
    let f = &t.ask("aB -knows-> ?x").found[0]; assert_eq!(f.names["x"], "Ünï  Cödé"); let mut since: Vec<_> = f.behind[0].iter().map(|b| (b.since.clone().unwrap(), b.from[0].clone(), b.says.clone())).collect(); since.sort(); for (s, from, who) in &since { assert_eq!((s, who.as_str()), (from, "Zz")); } assert_eq!(since.len(), 3);
    assert!(t.no("ab -knows-> ?").to_string().contains("no such thing")); assert_eq!(t.ask("aB -knows-> ?  as of 2026-05-01T08:00:00Z").found[0].behind[0].len(), 3);
}

#[test] fn a3_three_different_answers() {
    let t = T::new(); t.say("Ana -knows-> Ben  says Ana");
    assert_eq!(t.no("Ana -knwos-> ?x"), Refused::NoSuchWord("knwos".into()));
    assert_eq!(t.no("Anna -knows-> ?x"), Refused::NoSuchThing("Anna".into()));
    assert_eq!(t.no("Ana -knows-> ?x  says Bne"), Refused::NoSuchThing("Bne".into()));
    assert!(t.ask("Ben -knows-> ?x").found.is_empty());
    assert_eq!(t.a.say(Uuid::now_v7(), "Ana -likes-> Ben  says Ana").unwrap_err(), Refused::NoSuchWord("likes".into()));
}
#[test] fn a3_what_cannot_be_read_says_why() {
    let t = T::new(); t.say("Ana -knows-> Ben  says Ana");
    for (q, has) in [("the house -knows-> ?", "\"the house\""), ("Ana -knows-> the house", "needs quotes"), ("Ana -knows ?", "expected an arrow"), ("Ana -knows->", "both ends"), ("Ana -knows-> ?  as of June", "2026-06-01"), ("Ana -knows-> ?  since 2026-06-01", "as of"), ("Ana -knows-> ?  known 2026-13-01", "write a day"), ("", "nothing here"), ("Ana -kn'ows-> ?", "expected an arrow"), ("\"Ana -knows-> ?", "not closed")] {
        let e = t.no(q).to_string(); assert!(e.contains(has), "{q}: {e}");
        for s in ["SELECT", "telling", "sql", "table", "column", "syntax"] { assert!(!e.to_lowercase().contains(&s.to_lowercase()), "{q}: {e}"); }
    }
    for (s, has) in [("Ana -knows-> Ben", "who says so"), ("Ana -knows-> ?x  says Ana", "unknown"), ("Ana -knows->+ Ben  says Ana", "+ is for asking"), ("Ana -knows-> Ben  as of 2026-06-01  says Ana", "for asking"), ("Ana -knows-> Ben  since 2026-06-02  until 2026-06-01  says Ana", "before it began")] { let e = t.a.say(Uuid::now_v7(), s).unwrap_err().to_string(); assert!(e.contains(has), "{s}: {e}"); }
}
#[test] fn a3_a_name_cannot_break_out() {
    let t = T::new(); t.say("\"x'; DROP TABLE telling; --\" -knows-> \"Ben %_'\"  says \"o'Brien\"");
    assert_eq!(t.got("? -knows-> ?who  says \"o'Brien\"", "who"), ["Ben %_'"]);
}
#[test] fn a4_going_in_a_circle_ends() {
    let t = T::new(); for (a, b) in [("a", "b"), ("b", "c"), ("c", "a"), ("c", "d")] { t.say(&format!("{a} -knows-> {b}  says x")); }
    let a = t.ask("a -knows->+ ?x"); assert_eq!(a.found.iter().map(|f| (f.names["x"].as_str(), f.behind[0].len())).collect::<Vec<_>>(), [("a", 3), ("b", 1), ("c", 2), ("d", 3)]);
    assert_eq!(t.ask("?x -knows->+ ?y").found.len(), 12); assert_eq!(t.got("?x -knows->+ ?x", "x"), ["a", "b", "c"]);
}
#[test] fn cut_and_undated_say_so() {
    let t = T::new(); for i in 0..5 { t.say(&format!("Ana -knows-> f{i}  since 2026-01-01  says Ana")); } t.say("Ana -knows-> Ben  says Ana");
    let a = t.a.ask_most("Ana -knows-> ?x", 3).unwrap(); assert_eq!((a.found.len(), a.cut, a.undated), (3, true, 0));
    let a = t.ask("Ana -knows-> ?x  as of 2026-02-01"); assert_eq!((a.found.len(), a.cut, a.undated), (5, false, 1));
}
