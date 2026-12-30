//! W1 to W4: `+` as rannoch-graph's walk over a view of each word, warm.
use armature::{Armature, Given, Word};
use armature_on_rannoch::armature;
use rannoch_core::{Storage, clock::new_id};
use rannoch_graph::Hoods;
use rannoch_processor::{Processor, Registry, wrote};
use rannoch_store::Store;
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, sync::{Mutex, MutexGuard}, time::Instant};
use uuid::Uuid;
const WORDS: [&str; 2] = ["knows", "isPartOf"];
fn words() -> Vec<Word> { WORDS.map(|w| Word::Schema(w.into())).to_vec() }
/// What a word holds, as rannoch-graph follows it: a link holds while its weights do not sum to zero. Each telling is 1 from since,
/// and -1 from its end: its own, the first stop of the same teller, or since itself when it was wrong. Undone is not there at all. The end of
/// what has no since has no time either: as of a day, both are left out.
fn view(w: &str) -> String {
    let t = format!("\"_word_{}\"", w.to_lowercase()); let v = format!("\"holds_{}\"", w.to_lowercase()); let ms = |x: &str| format!("CAST(round(unixepoch({x},'subsec')*1000) AS INTEGER)"); let un = |x: &str| format!("NOT EXISTS(SELECT 1 FROM _armature_undone d WHERE d.telling={x}.name)"); let ok = |x: &str| format!("{} AND NOT EXISTS(SELECT 1 FROM _armature_after m WHERE m.about={x}.name AND m.kind='wrong' AND {})", un(x), un("m"));
    let own = format!("u.kind='stopped' AND u.a=t.a AND u.b=t.b AND u.says=t.says AND (t.at IS NULL OR u.at>t.at) AND ((u.span IS NULL AND (t.at IS NOT NULL OR (u.learned,u.name)>(t.learned,t.name))) OR (t.at>=u.span AND NOT EXISTS(SELECT 1 FROM {t} v WHERE v.about=t.name AND v.span IS NOT NULL AND {}))) AND {}", ok("v"), ok("u"));
    let end = format!("(SELECT min(x) FROM (SELECT u.at x FROM {t} u WHERE {own} UNION ALL SELECT u.at FROM {t} u WHERE u.about=t.name AND {} UNION ALL SELECT u.at FROM _armature_after u WHERE u.about=t.name AND u.kind='stopped' AND (t.at IS NULL OR u.at>t.at) AND {}))", ok("u"), ok("u"));
    format!("CREATE VIEW IF NOT EXISTS {v} AS SELECT t.a a, t.b b, {} ms, 1 w FROM {t} t WHERE t.kind='said' AND {ok} UNION ALL SELECT t.a, t.b, CASE WHEN t.at IS NULL THEN NULL ELSE {} END, -1 FROM {t} t WHERE t.kind='said' AND {ok} AND {end} IS NOT NULL;", ms("t.at"), ms(&end), ok = ok("t"))
}
fn world() -> (MutexGuard<'static, ()>, Store) {
    static ONE: Mutex<()> = Mutex::new(()); let one = ONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner); let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("warm").join(new_id().to_string()); std::fs::create_dir_all(&dir).unwrap();
    let s: Vec<(String, String)> = std::fs::read_dir(rannoch_events::MIGRATIONS_DIR).unwrap().map(|e| { let p = e.unwrap().path(); (p.file_name().unwrap().to_string_lossy().into_owned(), std::fs::read_to_string(&p).unwrap()) }).collect();
    let store = Store::new(dir.join("store.db"), migratr::Migrator::from_validated(&s.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect::<Vec<_>>())); if store.pending().unwrap() { store.apply().unwrap(); }
    let c = Store::connection().unwrap(); armature::make(&c, &words()).unwrap(); for w in WORDS { c.execute_batch(&view(w)).unwrap(); } (one, store)
}
fn via(w: &str, back: bool) -> Value { let (f, t) = if back { ("b", "a") } else { ("a", "b") }; json!({ format!("holds_{}", w.to_lowercase()): { "from": f, "to": t, "time": "ms", "weight": "w" } }) }
fn walk(h: &Hoods, w: &str, x: &str, back: bool, at: Option<i64>) -> BTreeSet<String> { let mut o = json!({ "via": via(w, back), "hops": 64, "cap": 100_000 }); if let Some(at) = at { o["at"] = at.into(); } let r = h.walk_from(&o, x).unwrap(); assert_eq!(r["cut"], false); r["nodes"].as_array().unwrap().iter().map(|n| n["id"].as_str().unwrap().to_owned()).collect() }
fn toy(a: &Armature, w: &str, x: &str, back: bool, clause: &str) -> BTreeSet<String> { match a.ask_most(&if back { format!("{x} <-{w}-+ ?x{clause}") } else { format!("{x} -{w}->+ ?x{clause}") }, 100_000) { Ok(r) => r.found.iter().map(|f| f.names["x"].clone()).filter(|n| n != x).collect(), Err(armature::Refused::NoSuchThing(_)) => BTreeSet::new(), Err(e) => panic!("{e}") } }
/// Says lines, and tells rannoch-graph which things it wrote to. An undo touches what the step said.
struct Say(Mutex<Armature>);
fn touch(lines: &[String]) { for l in lines { let p: Vec<&str> = l.split_whitespace().collect(); let v = format!("holds_{}", p[1].trim_matches(['-', '>']).to_lowercase()); wrote(&v, "a", p[0]); wrote(&v, "b", p[2]); } }
impl Processor for Say {
    type Input = Vec<String>; type Output = usize;
    fn up(&self, l: Vec<String>, step: Uuid) -> Result<usize, String> { let s: Vec<&str> = l.iter().map(String::as_str).collect(); self.0.lock().unwrap().say_all(step, &s, Given::default()).map_err(|e| e.1.to_string())?; touch(&l); Ok(l.len()) }
    fn down(&self, l: Vec<String>, step: Uuid) -> Result<(), String> { self.0.lock().unwrap().undo(step).map_err(|e| e.to_string())?; touch(&l); Ok(()) }
}
#[test] fn w1_reaches_what_the_toy_reaches_and_w3_stays_warm() {
    let (_one, _s) = world(); let mut x = 20_261_230u64; let mut roll = |n: usize| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; ((x >> 20) % n as u64) as usize };
    let mut r = Registry::<u16>::default(); let hoods = r.hoods().clone(); r.register("say", 1, Say(Mutex::new(armature(&words()).unwrap()))).unwrap(); let a = armature(&words()).unwrap(); let (mut asked, mut some, mut wrong) = (0, 0, vec![]); let day = |d: usize| format!("2026-06-{d:02}");
    for h in 0..120 {
        let t = |i: usize| format!("h{h}t{i}"); let mut told: Vec<(Vec<String>, Uuid)> = vec![];
        for n in 0..16 {
            let (p, q, w, who) = (roll(5), roll(5), WORDS[roll(2)], roll(2)); let s = 1 + roll(25);
            if n > 3 && roll(6) == 0 { let (l, step) = &told[roll(told.len())]; r.down(1, &json!(l).to_string(), *step).unwrap(); }
            else { let when = match roll(6) { 0 => String::new(), 1 => format!("  until {}", day(s + 1)), 2 => format!("  since {}  until {}", day(s), day(s + 1 + roll(3))), _ => format!("  since {}", day(s)) }; let l = vec![format!("{} -{w}-> {}{when}  says w{who}", t(p), t(q))]; let step = new_id(); r.up(1, &json!(l).to_string(), step).unwrap(); told.push((l, step)); }
            // Asked after every step, so that all but the first walks of a thing are answered warm.
            for _ in 0..3 { let (i, w, back) = (roll(5), WORDS[roll(2)], roll(2) == 0); asked += 1; let (g, m) = (walk(&hoods, w, &t(i), back, None), toy(&a, w, &t(i), back, "")); some += usize::from(!m.is_empty()); if g != m { wrong.push(format!("{h}/{n} now {w} {i} back {back}: {g:?} toy {m:?}")); } }
        }
        for _ in 0..12 { let (i, w, back, d) = (roll(5), WORDS[roll(2)], roll(2) == 0, 1 + roll(28)); asked += 1; let end = jiff_ms(d); let (g, m) = (walk(&hoods, w, &t(i), back, Some(end)), toy(&a, w, &t(i), back, &format!("  as of {}", day(d)))); some += usize::from(!m.is_empty()); if g != m { wrong.push(format!("{h} as of {d} {w} {i} back {back}: {g:?} toy {m:?}")); } }
    }
    println!("{asked} walks, {some} reached something, {} differ", wrong.len()); for w in wrong.iter().take(6) { println!("{w}"); } assert!(wrong.is_empty() && some > 500);
}
/// The last ms of a day in June 2026.
fn jiff_ms(d: usize) -> i64 { 1_780_272_000_000 + d as i64 * 86_400_000 - 1 }
#[test] fn w2_how_long_cold_and_warm() {
    let (_one, _s) = world(); let a = armature(&words()).unwrap(); let l: Vec<String> = (1..=1000).map(|i| format!("r{i} -isPartOf-> r{}  says z", i / 3)).chain((0..20_000).map(|i| format!("x{i} -isPartOf-> y{}  says z", i % 900))).collect(); a.say_all(new_id(), &l.iter().map(String::as_str).collect::<Vec<_>>(), Given::default()).unwrap();
    let ms = |f: &mut dyn FnMut() -> usize| { let t = Instant::now(); assert_eq!(f(), 1000); t.elapsed().as_secs_f64() * 1000.0 }; let h = Hoods::default();
    println!("rannoch-graph cold: {:.2} ms", ms(&mut || walk(&h, "isPartOf", "r0", true, None).len())); let mut w: Vec<f64> = (0..9).map(|_| ms(&mut || walk(&h, "isPartOf", "r0", true, None).len())).collect(); w.sort_by(f64::total_cmp); println!("rannoch-graph warm: {:.2} ms", w[4]);
    let mut o: Vec<f64> = (0..5).map(|_| ms(&mut || toy(&a, "isPartOf", "r0", true, "").len())).collect(); o.sort_by(f64::total_cmp); println!("the toy's own walk, with who said each: {:.2} ms", o[2]);
}
