//! R3 to R8: an app with flows, a queue and a store on disk. The app is as rannoch-uncertainty's tests start theirs.
use armature::{Given, Word};
use armature_on_rannoch::{Ask, Say, Saying, Told, armature};
use rannoch_core::{Ask as Asks, Config, Event, Rannoch, Status, Storage, clock::new_id};
use rannoch_events::Events; use rannoch_flow::Wired; use rannoch_processor::{Processor, Registry}; use rannoch_queue::Queue; use rannoch_store::{Opened, Store};
use rusqlite::Connection; use serde_json::{Value, json};
use std::{fs, path::{Path, PathBuf}, sync::{Arc, Barrier, OnceLock, atomic::{AtomicUsize, Ordering}}, time::Duration};
use uuid::Uuid;
type R<T> = Result<T, Box<dyn std::error::Error>>;
fn all_words() -> Vec<Word> { vec![Word::Schema("knows".into()), Word::Schema("location".into()), Word::Schema("containedInPlace".into())] }
const SAY: u16 = 1; const ASK: u16 = 2; const BOOM: u16 = 3; const FLAKY: u16 = 4; const DONE: u16 = 5;

/// Always fails.
struct Boom; impl Processor for Boom { type Input = Value; type Output = Value; fn up(&self, _: Value, _: Uuid) -> Result<Value, String> { Err("it broke".into()) } fn down(&self, _: Value, _: Uuid) -> Result<(), String> { Ok(()) } }
/// Gives on what it is given.
struct Done; impl Processor for Done { type Input = Value; type Output = Value; fn up(&self, v: Value, _: Uuid) -> Result<Value, String> { Ok(v) } fn down(&self, _: Value, _: Uuid) -> Result<(), String> { Ok(()) } }
/// Says, and then fails, the first time.
struct Flaky(Say, AtomicUsize);
impl Processor for Flaky { type Input = Saying; type Output = Told; fn up(&self, s: Saying, step: Uuid) -> Result<Told, String> { let t = self.0.up(s, step)?; if self.1.fetch_add(1, Ordering::SeqCst) == 0 { Err("cut short".into()) } else { Ok(t) } } fn down(&self, s: Saying, step: Uuid) -> Result<(), String> { self.0.down(s, step) } }

fn migrator() -> R<migratr::Migrator> {
    let mut s = vec![]; for dir in [rannoch_events::MIGRATIONS_DIR] { for e in fs::read_dir(dir)? { let p = e?.path(); s.push((p.file_name().unwrap().to_string_lossy().into_owned(), fs::read_to_string(&p)?)); } }
    Ok(migratr::Migrator::from_validated(&s.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect::<Vec<_>>()))
}
fn home() -> PathBuf { Path::new(env!("CARGO_TARGET_TMPDIR")).join("armature") }
fn settings() { static ONCE: OnceLock<()> = OnceLock::new(); ONCE.get_or_init(|| { drop(fs::remove_dir_all(home())); let flows = home().join("flows"); fs::create_dir_all(&flows).unwrap(); let p = home().join("app.toml"); fs::write(&p, format!("[flow]\ndir = '{}'\n\n[lane.reads]\ntys = [{ASK}]\nbypass = true\n", flows.display())).unwrap(); rannoch_settings::load(&p).unwrap(); }); }
/// The process has one store and one flows folder, so one test at a time.
async fn alone() -> tokio::sync::MutexGuard<'static, ()> { static L: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(()); L.lock().await }
struct World { db: PathBuf, store: Arc<Store> }
impl World {
    fn new(flows: &[(&str, &str)]) -> R<Self> {
        settings(); let f = home().join("flows"); for e in fs::read_dir(&f)? { fs::remove_file(e?.path())?; } for (n, j) in flows { fs::write(f.join(n), j)?; }
        let dir = home().join("db").join(new_id().to_string()); fs::create_dir_all(&dir)?; let db = dir.join("store.db"); let store = Arc::new(Store::new(db.clone(), migrator()?)); if store.pending()? { store.apply()?; } let w = Self { db, store }; armature::make(&w.conn()?, &all_words())?; Ok(w)
    }
    fn again(&self) -> R<Self> { Ok(Self { db: self.db.clone(), store: Arc::new(Store::new(self.db.clone(), migrator()?)) }) }
    fn conn(&self) -> R<Connection> { match rannoch_store::open(&self.db, &migrator()?)? { Opened::Ready(c) => Ok(c), Opened::Pending(p) => Err(format!("{p:?}").into()) } }
    fn events(&self) -> R<i64> { Ok(self.conn()?.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?) }
    fn start(&self) -> R<App> {
        let mut r = Registry::<u16>::default(); r.register("say", SAY, Say::new(&all_words())?)?; r.register("ask", ASK, Ask::new(&all_words())?)?; r.register("boom", BOOM, Boom)?; r.register("flaky", FLAKY, Flaky(Say::new(&all_words())?, AtomicUsize::new(0)))?; r.register("done", DONE, Done)?;
        let wired = Arc::new(Wired::<u16, Value>::read(r)?); let (signal, wake) = tokio::sync::mpsc::unbounded_channel(); let store: Arc<dyn Storage> = Arc::clone(&self.store) as _;
        let rannoch = Rannoch::open(Config { store: Some(store), append: Some(Arc::new(Events::new(self.conn()?, signal))), asks: Some(Arc::clone(&wired) as Arc<dyn Asks<u16, Value>>), settings: None })?;
        let queue = Queue::start(self.conn()?, wake, rannoch.sender(), wired, rannoch_queue::Settings { attempts: 3, ..rannoch_queue::Settings::new(Duration::from_millis(100)) }); Ok(App { rannoch, queue })
    }
    async fn settle(&self) -> R<()> {
        let mut quiet = 0; for _ in 0..4000 { tokio::time::sleep(Duration::from_millis(50)).await; let left: i64 = self.conn()?.query_row("SELECT count(*) FROM _events e WHERE status = 0 AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))", [], |r| r.get(0))?; quiet = if left == 0 { quiet + 1 } else { 0 }; if quiet == 3 { return Ok(()); } } Err("did not settle".into())
    }
}
struct App { rannoch: Rannoch<u16, Value>, queue: Queue }
impl App {
    fn send(&self, ty: u16, data: Value) -> R<()> { self.rannoch.sender().send(Event { id: Uuid::nil(), ty, data, source: None, run_at: None, status: Status::Added })?; Ok(()) }
    async fn ask(&self, q: &str) -> R<Value> { Ok(self.rannoch.sender().query(ASK, json!({ "ask": q }))?.await??) }
    async fn stop(self) -> R<()> { tokio::task::spawn_blocking(move || { self.rannoch.shutdown(); drop(self.queue.join()); }).await?; Ok(()) }
}
fn found(a: &Value, k: &str) -> Vec<String> { a["found"].as_array().unwrap().iter().map(|f| f["names"][k].as_str().unwrap().to_owned()).collect() }

#[tokio::test(start_paused = true)] async fn r3_a_step_says_and_a_query_answers() -> R<()> {
    let _one = alone().await; let w = World::new(&[("say.json", r#"{"name":"tell","steps":[{"do":"say","next":[{"if":{"ok":true},"next":"done"},{"next":"boom"}]},{"do":"done"},{"do":"boom"}]}"#)])?; let app = w.start()?;
    app.send(SAY, json!({ "lines": ["p1 -name-> Ana  says forum", "p1 -location-> kitchen  since 2026-06-01  says p1", "p1 -name-> $n  says forum"], "names": { "n": "a \"b\"" } }))?; w.settle().await?;
    let before = w.events()?; let a = app.ask("Ana -location-> ?where").await?; assert_eq!((found(&a, "where"), a["found"][0]["behind"][0][0]["says"].as_str()), (vec!["kitchen".to_owned()], Some("p1")));
    let e = app.ask("Anna -location-> ?").await.unwrap_err().to_string(); assert!(e.contains("no such thing: Anna"), "{e}"); assert_eq!(w.events()?, before); app.stop().await
}
#[tokio::test(start_paused = true)] async fn r4_a_flow_that_fails_for_good_never_said_it() -> R<()> {
    let _one = alone().await; let w = World::new(&[("f.json", r#"{"name":"f","steps":[{"do":"say","next":"boom"},{"do":"boom"}]}"#)])?; let app = w.start()?; let other = armature(&all_words())?; other.say(new_id(), "p2 -knows-> p1  says p2")?;
    app.send(SAY, json!({ "lines": ["p1 -knows-> p2  says p1", "p1 -location-> kitchen  says p1"] }))?; w.settle().await?;
    assert!(app.ask("p1 -knows-> ?").await?["found"].as_array().unwrap().is_empty()); let e = app.ask("kitchen <-location- ?").await.unwrap_err().to_string(); assert!(e.contains("no such thing"), "{e}"); assert_eq!(found(&app.ask("p2 -knows-> ?x").await?, "x"), ["p1"]); app.stop().await
}
#[tokio::test(start_paused = true)] async fn r5_a_step_that_runs_again_has_said_it_once() -> R<()> {
    let _one = alone().await; let w = World::new(&[])?; let app = w.start()?; app.send(FLAKY, json!({ "lines": ["p1 -knows-> p2  says p1"] }))?; w.settle().await?;
    let a = app.ask("p1 -knows-> ?x").await?; assert_eq!((found(&a, "x"), a["found"][0]["behind"][0].as_array().unwrap().len()), (vec!["p2".to_owned()], 1));
    // It did run twice: one telling was undone.
    let (told, undone): (i64, i64) = w.conn()?.query_row("SELECT (SELECT count(*) FROM _armature_said), (SELECT count(*) FROM _armature_undone)", [], |r| Ok((r.get(0)?, r.get(1)?)))?; assert_eq!((told, undone), (2, 1)); app.stop().await
}
#[tokio::test(start_paused = true)] async fn r3_a_refused_line_is_an_answer_and_tells_nothing() -> R<()> {
    let _one = alone().await; let w = World::new(&[("say.json", r#"{"name":"tell","steps":[{"do":"say","next":[{"if":{"ok":true},"next":"boom"},{"next":"done"}]},{"do":"done"},{"do":"boom"}]}"#)])?; let app = w.start()?;
    armature(&all_words())?.say(new_id(), "p1 -name-> Ana  says forum")?; app.send(SAY, json!({ "lines": ["p3 -knows-> p4  says p3", "Ana -knows-> p2  says p3"] }))?; w.settle().await?;
    let last: String = w.conn()?.query_row("SELECT data FROM _events WHERE ty = ?1 AND status = 2 ORDER BY id DESC", [DONE], |r| r.get(0))?; assert!(last.contains("Ana is a name, of p1"), "{last}"); assert!(app.ask("p3 -knows-> ?").await.is_err()); app.stop().await
}
#[tokio::test(start_paused = true)] async fn r6_the_same_answers_after_a_restart() -> R<()> {
    let _one = alone().await; let w = World::new(&[])?; let app = w.start()?; app.send(SAY, json!({ "lines": ["kitchen -containedInPlace-> house  says b", "house -containedInPlace-> town  says b", "p1 -location-> kitchen  since 2026-06-01  until 2026-07-01  says p1", "p1 -location-> house  since 2026-07-01  says p1"] }))?; w.settle().await?;
    let qs = ["town <-containedInPlace-+ ?x", "p1 -location-> ?x  as of 2026-06-15", "p1 -location-> ?x ; ?x".split(';').next().unwrap(), "?p -location-> ?x\n?x -containedInPlace->+ town"]; let mut before = vec![]; for q in qs { before.push(app.ask(q).await?); } app.stop().await?;
    let w = w.again()?; let app = w.start()?; for (q, b) in qs.iter().zip(before) { let now = app.ask(q).await?; assert!(!now["found"].as_array().unwrap().is_empty()); assert_eq!(now, b, "{q}"); } app.stop().await
}
#[tokio::test] async fn r7_eight_writers_and_four_askers_at_once() -> R<()> {
    let _one = alone().await; let _w = World::new(&[])?; const EACH: usize = 150; let start = Barrier::new(12); armature(&all_words())?.say(new_id(), "hub -knows-> hub  says z")?;
    let failed: Vec<String> = std::thread::scope(|s| {
        let mut all = vec![];
        for w in 0..8 { let start = &start; all.push(s.spawn(move || { let a = armature(&all_words()).unwrap(); let mut bad = vec![]; start.wait(); for n in 0..EACH { let step = new_id(); for _ in 0..2 { if let Err(e) = a.say(step, &format!("w{w}n{n} -knows-> hub  since 2026-01-01  says w{w}  from s{n}")) { bad.push(e.to_string()); } } if n % 3 == 0 && let Err(e) = a.undo(step) { bad.push(e.to_string()); } } bad })); }
        for _ in 0..4 { let start = &start; all.push(s.spawn(move || { let a = armature(&all_words()).unwrap(); let mut bad = vec![]; let mut most = 0; start.wait(); for _ in 0..60 { match a.ask_most("? -knows-> hub", 5000) { Ok(x) => { if x.found.iter().any(|f| f.behind[0].len() != 1) { bad.push("said twice".into()); } most = most.max(x.found.len()); } Err(e) => bad.push(e.to_string()) } } if most == 0 { bad.push("saw nothing".into()); } bad })); }
        all.into_iter().flat_map(|t| t.join().unwrap()).collect()
    });
    assert_eq!(failed, Vec::<String>::new()); assert_eq!(armature(&all_words())?.ask_most("? -knows-> hub", 5000)?.found.len(), 8 * (EACH - EACH.div_ceil(3)) + 1); Ok(())
}
/// Prints; the numbers go to armature's RESULTS.md.
#[tokio::test] async fn r2_how_long_it_takes_on_disk() -> R<()> {
    let _one = alone().await; let _w = World::new(&[])?; let a = armature(&all_words())?; let ms = |t: std::time::Instant| t.elapsed().as_secs_f64() * 1000.0;
    let t = std::time::Instant::now(); for i in 0..20_000 { a.say(new_id(), &format!("t{i} -containedInPlace-> t{}  since 2026-01-01  says z", i / 20))?; } println!("one say on disk, a transaction each: {:.3} ms", ms(t) / 20_000.0);
    for (what, q) in [("20 answers", "t7 <-containedInPlace- ?x"), ("keeps going through 4,420, given 1,000", "t2 <-containedInPlace-+ ?x"), ("two lines", "?x -containedInPlace-> t7\n?y -containedInPlace-> ?x")] { let mut all: Vec<f64> = (0..7).map(|_| { let t = std::time::Instant::now(); a.ask(q).unwrap(); ms(t) }).collect(); all.sort_by(f64::total_cmp); println!("{what}: {:.2} ms, {} found", all[3], a.ask(q)?.found.len()); }
    Ok(())
}
/// Eavesdrop's, on the spec: nobody who asks ever sees a part of a step, nor a step that was refused.
#[tokio::test] async fn r9_an_asker_never_sees_part_of_a_step() -> R<()> {
    let _one = alone().await; let _w = World::new(&[])?; let start = Barrier::new(8); let left = AtomicUsize::new(4); armature(&all_words())?.say(new_id(), "p1 -name-> Ana  says z")?; armature(&all_words())?.say(new_id(), "x -location-> all  says z")?; armature(&all_words())?.say(new_id(), "x -knows-> x  says z")?;
    let (parts, seen): (Vec<String>, usize) = std::thread::scope(|s| {
        let writers: Vec<_> = (0..4).map(|w| { let (start, left) = (&start, &left); s.spawn(move || { let a = armature(&all_words()).unwrap(); start.wait(); for n in 0..120 { let g = format!("w{w}n{n}"); let mut l: Vec<String> = (0..9).map(|i| format!("{g}i{i} -knows-> {g}  says z")).collect(); l.push(format!("{g} -location-> all  says z")); let bad = n % 2 == 0; if bad { l.push("Ana -knows-> x  says z".into()); } let l: Vec<&str> = l.iter().map(String::as_str).collect(); assert_eq!(a.say_all(new_id(), &l, Given::default()).is_err(), bad); } left.fetch_sub(1, Ordering::SeqCst); }) }).collect();
        let askers: Vec<_> = (0..4).map(|_| { let (start, left) = (&start, &left); s.spawn(move || { let a = armature(&all_words()).unwrap(); let (mut bad, mut most) = (vec![], 0); start.wait(); while left.load(Ordering::SeqCst) > 0 { let f = a.ask_most("?g -location-> all\n?m -knows-> ?g", 100_000).unwrap().found; let mut by: std::collections::BTreeMap<&str, usize> = Default::default(); for x in &f { *by.entry(&x.names["g"]).or_default() += 1; } for (g, n) in &by { if *g != "x" && *n != 9 { bad.push(format!("{g}: {n}")); } } most = most.max(by.len()); } (bad, most) }) }).collect();
        for w in writers { w.join().unwrap(); } let mut bad = vec![]; let mut most = 0; for x in askers { let (b, m) = x.join().unwrap(); bad.extend(b); most = most.max(m); } (bad, most)
    });
    assert_eq!(parts, Vec::<String>::new()); assert!(seen > 20, "{seen}"); assert_eq!(armature(&all_words())?.ask_most("? -location-> all", 5000)?.found.len(), 4 * 60 + 1); Ok(())
}
/// Somebody moves between two rooms, a step at a time. Whoever asks whether they are in both is always told no.
#[tokio::test] async fn r10_a_question_is_read_at_one_moment() -> R<()> {
    let _one = alone().await; let _w = World::new(&[])?; let left = AtomicUsize::new(1); let moment = || format!("{:.3}", rannoch_core::clock::now()); let a = armature(&all_words())?; a.say(new_id(), &format!("p -location-> kitchen  since {}  says p", moment()))?; a.say(new_id(), "p0 -location-> garden  says p0")?;
    let (both, asked) = std::thread::scope(|s| {
        let left = &left; s.spawn(move || { let a = armature(&all_words()).unwrap(); let (mut here, mut there) = ("kitchen", "garden"); for _ in 0..60 { std::thread::sleep(Duration::from_millis(2)); let t = format!("{:.3}", rannoch_core::clock::now()); let mut l = vec![format!("p -location-> {here}  until {t}  says p")]; l.extend((0..200).map(|i| format!("f{i} -knows-> f  says z"))); l.push(format!("p -location-> {there}  since {t}  says p")); let l: Vec<&str> = l.iter().map(String::as_str).collect(); a.say_all(new_id(), &l, Given::default()).unwrap(); std::mem::swap(&mut here, &mut there); } left.store(0, Ordering::SeqCst); });
        let askers: Vec<_> = (0..4).map(|_| s.spawn(move || { let a = armature(&all_words()).unwrap(); let (mut both, mut n) = (0, 0); while left.load(Ordering::SeqCst) > 0 { both += a.ask("?p -location-> kitchen\n?p -location-> garden").unwrap().found.len(); n += 1; } (both, n) })).collect(); askers.into_iter().map(|x| x.join().unwrap()).fold((0, 0), |(a, b), (c, d)| (a + c, b + d))
    });
    println!("asked {asked} times"); assert_eq!(both, 0); assert!(asked > 200); Ok(())
}
