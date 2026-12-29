//! FR-RANNOCH-158's scenarios, `tests/features/fr_rannoch_158.feature`, each through an app on
//! rannoch: its flow files, its store, the queue, and this crate's steps and query.

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use common::kept::Alike;
use common::{App, Result, World, one_at_a_time, send};
use rannoch_core::Sender;
use rannoch_core::clock::now;
use rannoch_processor::{Processor, Registry};
use rannoch_uncertainty::{Kind, Predicted, Right, Seen, Worked, register};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

type Up<T> = std::result::Result<T, String>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The act called `name` in the way `n` of `answer`.
fn act<'a>(answer: &'a Value, n: usize, name: &str) -> &'a Value {
    let acts = answer["ways"][n]["acts"].as_array();
    let found = acts.and_then(|acts| acts.iter().find(|act| act["act"] == name));
    found.unwrap_or(&Value::Null)
}

/// How many are in the list `name` of `act`.
fn count(act: &Value, name: &str) -> Option<usize> {
    act[name].as_array().map(Vec::len)
}

/// Trying one layer on a place, whose lock is of some make.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Try {
    place: String,
    lock: String,
    layer: u32,
}

struct Opening;

impl Kind for Opening {
    const NAME: &'static str = "opening";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "whether the place opened";
    const LOOKS: &'static str = "the place";
    type Case = Try;
    type Says = bool;
    type Happened = bool;

    fn act(case: &Try) -> String {
        case.layer.to_string()
    }
    fn alike(case: &Try) -> Vec<(&'static str, String)> {
        let layer = case.layer.to_string();
        vec![("place", case.place.clone()), ("layer", layer)]
    }
    fn as_it_was(case: &Try) -> Option<String> {
        Some(case.lock.clone())
    }
    fn could(_: &Try) -> Vec<String> {
        (1..=4).map(|layer: u32| layer.to_string()).collect()
    }
    fn worked(_: &Try, opened: &bool) -> Worked {
        if *opened { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, opened: &bool) -> Right {
        if says == opened {
            Right::Yes
        } else {
            Right::No
        }
    }
    fn known_bad() -> (Try, bool, bool) {
        let case = Try {
            place: "a wall".to_owned(),
            lock: "none".to_owned(),
            layer: 1,
        };
        (case, true, false)
    }
}

/// Which way a flow went, the answer it went by, and the layer it chose.
type Went = Arc<Mutex<Vec<(&'static str, Value, u32)>>>;

/// The app's own choice, on one of the flow's two ways: what has worked here, else a layer that
/// has not failed here, by what guess says of the place.
struct Choose {
    way: &'static str,
    went: Went,
}

impl Processor for Choose {
    type Input = Value;
    type Output = Value;

    fn up(&self, answer: Value, _: Uuid) -> Up<Value> {
        let mut case: Try =
            serde_json::from_value(answer["case"].clone()).map_err(|e| e.to_string())?;
        let here = |layer: &u32| act(&answer, 0, &layer.to_string());
        let worked = (1..=4).find(|layer| here(layer)["worked"].as_u64() > Some(0));
        let not_failed = || (1..=4).find(|layer| count(here(layer), "failed").unwrap_or(0) == 0);
        case.layer = worked
            .or_else(not_failed)
            .ok_or("every layer has failed here")?;
        lock(&self.went).push((self.way, answer.clone(), case.layer));
        Ok(json!({ "case": case, "says": true, "sure": null, "by": "an agent" }))
    }

    fn down(&self, _: Value, _: Uuid) -> Up<()> {
        Ok(())
    }
}

/// Tries the layer on the place. The place tells the app what it saw, in an event of its own.
struct Trying {
    opens: Arc<Mutex<BTreeMap<String, u32>>>,
    sender: Arc<OnceLock<Sender<u16, Value>>>,
}

impl Processor for Trying {
    type Input = Predicted<Opening>;
    type Output = Value;

    fn up(&self, tried: Predicted<Opening>, _: Uuid) -> Up<Value> {
        let sender = self.sender.get().ok_or("the app has not started")?;
        let opened = lock(&self.opens).get(&tried.case.place) == Some(&tried.case.layer);
        let seen = Seen::<Opening> {
            case: tried.case,
            open: tried.open,
            happened: opened,
            source: "the place".to_owned(),
            at: now().as_millisecond(),
            sighting: None,
        };
        let data = serde_json::to_value(seen).map_err(|e| e.to_string())?;
        send(sender, 3, data, None).map_err(|e| e.to_string())?;
        Ok(json!({}))
    }

    fn down(&self, _: Predicted<Opening>, _: Uuid) -> Up<()> {
        Ok(())
    }
}

/// Asks whether we have been here, goes one way for places it knows and another for new ones, and
/// then tries a layer.
const VISIT: &str = r#"{ "name": "visit", "steps": [
  { "do": "opening.guess", "next": [
    { "if": { "here_place": true }, "next": "known" },
    { "next": "new" } ] },
  { "do": "known", "next": "opening.predict" },
  { "do": "new", "next": "opening.predict" },
  { "do": "opening.predict", "next": "try" },
  { "do": "try" } ] }"#;

/// The app of the first scenario, and what it did.
struct Places {
    world: World,
    app: App,
    went: Went,
    opens: Arc<Mutex<BTreeMap<String, u32>>>,
}

impl Places {
    fn start() -> Result<Self> {
        let world = World::new("places", &[("visit.json", VISIT)])?;
        let (went, opens, sender) = (Went::default(), Arc::default(), Arc::default());
        let mut registry = Registry::default();
        register::<Opening, _>(&mut registry, [1, 2, 3, 4])?;
        for (way, ty) in [("known", 10), ("new", 11)] {
            let went = Arc::clone(&went);
            registry.register(way, ty, Choose { way, went })?;
        }
        let trying = Trying {
            opens: Arc::clone(&opens),
            sender: Arc::clone(&sender),
        };
        registry.register("try", 12, trying)?;
        let app = world.start(registry)?;
        assert!(sender.set(app.sender()).is_ok());
        Ok(Self {
            world,
            app,
            went,
            opens,
        })
    }

    /// Goes to `place`, whose lock is `make`, until it opens: for each try, which way the flow
    /// went, the answer it went by, and the layer it tried.
    async fn visit(&self, place: &str, make: &str) -> Result<Vec<(&'static str, Value, u32)>> {
        lock(&self.went).clear();
        let opens = lock(&self.opens).get(place).copied();
        let case = json!({ "place": place, "lock": make, "layer": 0 });
        for _ in 0..10 {
            let seen = self.world.events(3)?.iter().filter(|e| e.1 == 2).count();
            self.app.send(1, json!({ "case": case }))?;
            self.world.until_done(3, seen + 1).await?;
            let went = lock(&self.went).clone();
            if went.last().map(|(_, _, layer)| *layer) == opens {
                return Ok(went);
            }
        }
        Err(format!("{place} did not open in 10 tries").into())
    }
}

/// Scenario: Going back to a place (01a2c35d-4bb2-70ed-8395-eb68c12d54c5).
#[tokio::test(start_paused = true)]
async fn going_back_to_a_place() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given an app with a flow that asks have we been here, goes one way for places it knows and
    // another for new ones, and then tries a layer
    let places = Places::start()?;
    lock(&places.opens).insert("the gate".to_owned(), 3);

    // When it goes to a new place whose lock is opened by layer 3
    let first = places.visit("the gate", "old").await?;

    // Then it is told that it was never here and that nothing has been tried, and it tries layers
    // until layer 3 opens it
    let (way, told, _) = &first[0];
    assert_eq!((*way, &told["here_place"]), ("new", &json!(false)));
    assert_eq!(told["ways"][0]["state"], "never_here");
    assert_eq!(told["ways"][0]["untried"], json!(["1", "2", "3", "4"]));
    let layers: Vec<u32> = first.iter().map(|(_, _, layer)| *layer).collect();
    assert_eq!(layers, [1, 2, 3]);

    // When it goes back, then it takes the way for places it knows, is told that layers 1 and 2
    // failed and layer 3 worked, and opens it first time
    let back = places.visit("the gate", "old").await?;
    assert_eq!(back.len(), 1);
    let (way, told, layer) = &back[0];
    assert_eq!((*way, *layer), ("known", 3));
    for failed in ["1", "2"] {
        assert_eq!(count(act(told, 0, failed), "failed"), Some(1));
    }
    assert_eq!(act(told, 0, "3")["worked"], 1);
    assert_eq!(told["ways"][0]["untried"], json!(["4"]));

    // When it goes to another new place, then it takes the way for new places, though layer 3 is
    // known to have worked elsewhere
    lock(&places.opens).insert("the well".to_owned(), 1);
    let other = json!({ "place": "the well", "lock": "old", "layer": 3 });
    let asked = places.app.ask(4, json!({ "case": other })).await?;
    assert_eq!(
        (&asked["here_place"], &asked["here_layer"]),
        (&json!(false), &json!(true))
    );
    let well = places.visit("the well", "old").await?;
    assert_eq!(well[0].0, "new");

    // When the first place has its lock changed and the app is told of it
    lock(&places.opens).insert("the gate".to_owned(), 1);
    let changed = places.visit("the gate", "new").await?;

    // Then all that was seen there is given as from before the change, no rate is given for now,
    // and the app finds its way in again
    let told = &changed[0].1;
    for layer in ["1", "2", "3"] {
        let act = act(told, 0, layer);
        assert_eq!((&act["worked"], count(act, "failed")), (&json!(0), Some(0)));
        assert_eq!(act["often"], Value::Null);
    }
    assert_eq!(act(told, 0, "3")["before"]["worked"], 2);
    assert_eq!(count(&act(told, 0, "1")["before"], "failed"), Some(1));
    assert_eq!(changed.last().map(|(_, _, layer)| *layer), Some(1));

    // And when the old lock is put back, what was known of it is there again
    let old = json!({ "place": "the gate", "lock": "old", "layer": 0 });
    let again = places.app.ask(4, json!({ "case": old })).await?;
    assert_eq!(act(&again, 0, "3")["worked"], 2);
    assert_eq!(count(act(&again, 0, "1"), "failed"), Some(1));
    places.app.stop().await
}

/// A try at a boss, on a night: a night speaks with one voice.
#[derive(Debug, Serialize, Deserialize)]
struct Pull {
    act: String,
    night: String,
}

struct Pulling;

impl Kind for Pulling {
    const NAME: &'static str = "pulling";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "how the fight ended";
    const LOOKS: &'static str = "the log";
    type Case = Pull;
    type Says = bool;
    /// How the fight ended.
    type Happened = String;

    fn act(case: &Pull) -> String {
        case.act.clone()
    }
    fn alike(_: &Pull) -> Vec<(&'static str, String)> {
        vec![("boss", "Soa".to_owned())]
    }
    fn voice(case: &Pull) -> Option<String> {
        Some(case.night.clone())
    }
    fn around(case: &Pull) -> Value {
        json!({ "night": case.night })
    }
    fn could(_: &Pull) -> Vec<String> {
        ["pull", "wait", "leave"].map(str::to_owned).to_vec()
    }
    fn rule(_: &Pull) -> Option<String> {
        Some("Sean: nobody pulls before the healer is back".to_owned())
    }
    fn worked(_: &Pull, ended: &String) -> Worked {
        match ended.as_str() {
            "won" => Worked::Yes,
            "the log stops" => Worked::CouldNotTell,
            _ => Worked::No,
        }
    }
    fn right(says: &bool, ended: &String) -> Right {
        if *says == (ended == "won") {
            Right::Yes
        } else {
            Right::No
        }
    }
    fn known_bad() -> (Pull, bool, String) {
        let case = Pull {
            act: "pull".to_owned(),
            night: "the first".to_owned(),
        };
        (case, true, "wiped".to_owned())
    }
}

/// Notes the answer a flow was given.
struct Note(Arc<Mutex<Option<Value>>>);

impl Processor for Note {
    type Input = Value;
    type Output = Value;

    fn up(&self, answer: Value, _: Uuid) -> Up<Value> {
        *lock(&self.0) = Some(answer);
        Ok(json!({}))
    }

    fn down(&self, _: Value, _: Uuid) -> Up<()> {
        Ok(())
    }
}

/// Predicts a pull on `night`; the open prediction.
async fn predict(world: &World, app: &App, night: &str) -> Result<Value> {
    let done = |world: &World| -> Result<Vec<Value>> {
        let events = world.events(22)?.into_iter();
        Ok(events.filter(|e| e.1 == 2).map(|e| e.2).collect())
    };
    let before = done(world)?.len();
    let case = json!({ "act": "pull", "night": night });
    app.send(
        22,
        json!({ "case": case, "says": true, "sure": null, "by": "the raid lead" }),
    )?;
    world.until_done(22, before + 1).await?;
    Ok(done(world)?[before]["open"].clone())
}

/// Scenario: Reading what happened before deciding (01a2c35d-4bb2-7060-9dd2-a903e0c79582).
#[tokio::test(start_paused = true)]
#[allow(clippy::too_many_lines, reason = "one scenario, told whole")]
async fn reading_what_happened_before_deciding() -> Result<()> {
    let _one = one_at_a_time().await;
    let flow = r#"{ "name": "look", "steps": [ { "do": "pulling.guess", "next": "note" }, { "do": "note" } ] }"#;
    let world = World::new("reading", &[("look.json", flow)])?;
    let noted = Arc::default();
    let mut registry = Registry::default();
    let began = now().as_millisecond();
    register::<Pulling, _>(&mut registry, [21, 22, 23, 24])?;
    registry.register("note", 25, Note(Arc::clone(&noted)))?;
    let app = world.start(registry)?;
    tokio::time::sleep(Duration::from_secs(60)).await;

    // Given an act done many times: it worked on three nights, failed twelve times on one bad
    // night, failed once in a way no other did, was seen to work by one log and to fail by
    // another, was told of twice under one name with different endings, once could not be told by
    // whoever looked, and twice nobody looked
    let at = now().as_millisecond();
    let last_year = at - 365 * 86_400_000;
    let mut told = 0;
    let mut tell = |night: &str, ended: &str, more: Value| -> Result<()> {
        let mut seen = json!({
            "case": { "act": "pull", "night": night }, "happened": ended, "source": "the log", "at": at,
        });
        let fields = more.as_object().cloned().unwrap_or_default();
        seen.as_object_mut().ok_or("not an object")?.extend(fields);
        told += 1;
        app.send(23, seen)
    };
    for night in ["Monday", "Tuesday", "Wednesday"] {
        tell(night, "won", json!({}))?;
    }
    for _ in 0..12 {
        tell("the bad night", "wiped", json!({}))?;
    }
    tell(
        "last year",
        "the floor gave way",
        json!({ "at": last_year }),
    )?;
    let open = predict(&world, &app, "Thursday").await?;
    tell(
        "Thursday",
        "won",
        json!({ "open": open, "source": "one log" }),
    )?;
    tell(
        "Thursday",
        "wiped",
        json!({ "open": open, "source": "another log" }),
    )?;
    tell("Friday", "won", json!({ "sighting": "line 7" }))?;
    tell("Friday", "wiped", json!({ "sighting": "line 7" }))?;
    tell("Saturday", "the log stops", json!({}))?;
    predict(&world, &app, "Sunday").await?;
    predict(&world, &app, "the second Sunday").await?;
    world.until_done(23, told).await?;

    // And a rule of Sean's that stands for it
    // When somebody about to do it again asks, and waits for the answer
    let count_events = || -> Result<i64> {
        let conn = world.connection()?;
        Ok(conn.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?)
    };
    let events = count_events()?;
    let tonight = json!({ "case": { "act": "pull", "night": "tonight" } });
    let answer = app.ask(24, tonight.clone()).await?;
    println!("{answer:#}");
    let pull = act(&answer, 0, "pull");

    // Then they are told how often it works, with the bad night weighing as one voice, and how far
    // the two that nobody saw could move that
    let often = &pull["often"];
    assert_eq!((&pull["worked"], &pull["voices"]), (&json!(3), &json!(5)));
    let near = |field: &str, want: f64| {
        often[field]
            .as_f64()
            .is_some_and(|x| (x - want).abs() < 1e-9)
    };
    assert!(near("mean", 4.0 / 7.0), "{often}");
    assert!(
        near("if_unseen_failed", 3.0 / 7.0) && near("if_unseen_worked", 5.0 / 7.0),
        "{often}"
    );
    assert_eq!(pull["not_seen"], 2);

    // And they are given every failure, the odd one among them, with what was so at the time
    let failed = pull["failed"].as_array().ok_or("no failures")?;
    assert_eq!(failed.len(), 13);
    assert_eq!(failed[0]["happened"], "the floor gave way");
    assert_eq!(failed[0]["around"], json!({ "night": "last year" }));

    // And the two logs that disagree are shown side by side, and so are the two endings told under
    // one name, and none of them is in a count
    let disputed = pull["disputed"].as_array().ok_or("nothing disputed")?;
    let on = |night: &str| -> Vec<(&Value, &Value)> {
        let these = disputed.iter().filter(|s| s["around"]["night"] == night);
        these.map(|s| (&s["source"], &s["happened"])).collect()
    };
    assert_eq!(disputed.len(), 4);
    let (one, another) = (json!("one log"), json!("another log"));
    let (won, wiped, log) = (json!("won"), json!("wiped"), json!("the log"));
    assert_eq!(on("Thursday"), [(&another, &wiped), (&one, &won)]);
    assert_eq!(on("Friday"), [(&log, &wiped), (&log, &won)]);

    // And they are told that once somebody looked and could not tell
    assert_eq!(pull["could_not_tell"], 1);

    // And they are told since when this app has been watching, which a night told of from before
    // that has not moved
    assert_eq!(answer["watching_since"], began);

    // And they are pointed to Sean's rule, which is in no count
    assert_eq!(
        answer["rule"],
        "Sean: nobody pulls before the healer is back"
    );

    // And they are told which acts nobody has tried here, and not which to choose
    assert_eq!(answer["ways"][0]["untried"], json!(["wait", "leave"]));
    let mut fields: Vec<&String> = answer.as_object().ok_or("no answer")?.keys().collect();
    fields.sort();
    assert_eq!(
        fields,
        ["case", "here_boss", "rule", "watching_since", "ways"]
    );

    // And asking has added no event
    assert_eq!(count_events()?, events);

    // And when a flow asks the same thing, it is told the same, with its lists cut short, the odd
    // failure still there, and how many were left out
    app.send(21, tonight)?;
    world.until_done(25, 1).await?;
    let mut short = lock(&noted).take().ok_or("the flow was told nothing")?;
    let cut = &mut short["ways"][0]["acts"][0];
    assert_eq!(count(cut, "failed"), Some(4));
    assert_eq!(cut["failed"][0]["happened"], "the floor gave way");
    assert_eq!(cut["left_out"]["failed"], 9);
    cut["failed"] = pull["failed"].clone();
    cut["left_out"] = pull["left_out"].clone();
    assert_eq!(short, answer);
    app.stop().await
}

/// Saying what a field of the game means, and on what grounds.
#[derive(Debug, Serialize, Deserialize)]
struct Reading {
    field: String,
    grounds: String,
}

struct Meaning;

impl Kind for Meaning {
    const NAME: &'static str = "meaning";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "a log that shows the field at work";
    const LOOKS: &'static str = "whoever reads the logs";
    type Case = Reading;
    type Says = bool;
    type Happened = bool;

    fn act(case: &Reading) -> String {
        format!("by {}", case.grounds)
    }
    fn alike(case: &Reading) -> Vec<(&'static str, String)> {
        let grounds = case.grounds.clone();
        vec![("field", case.field.clone()), ("grounds", grounds)]
    }
    fn around(case: &Reading) -> Value {
        json!({ "field": case.field })
    }
    fn worked(_: &Reading, held: &bool) -> Worked {
        if *held { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, held: &bool) -> Right {
        if says == held { Right::Yes } else { Right::No }
    }
    fn known_bad() -> (Reading, bool, bool) {
        let case = Reading {
            field: "a tag".to_owned(),
            grounds: "equal values".to_owned(),
        };
        (case, true, false)
    }
}

/// Scenario: Two ways of being alike that cross (01a2c35d-4bb3-7e8e-a38e-edee5a01ede2).
#[tokio::test(start_paused = true)]
async fn two_ways_of_being_alike_that_cross() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("cross", &[])?;
    let mut registry = Registry::default();
    register::<Meaning, _>(&mut registry, [31, 32, 33, 34])?;
    let app = world.start(registry)?;

    // Given an agent about to say what a field of the game means, because two values are equal
    let about_to = json!({ "case": { "field": "a rate", "grounds": "equal values" } });

    // And that reading this field from a log worked, and that going by equal values failed for
    // this field and for another
    let before = [
        ("a rate", "a log", true),
        ("a rate", "equal values", false),
        ("a tag", "equal values", false),
    ];
    for (field, grounds, held) in before {
        let case = json!({ "field": field, "grounds": grounds });
        let at = now().as_millisecond();
        app.send(
            33,
            json!({ "case": case, "happened": held, "source": "a log", "at": at }),
        )?;
    }
    world.until_done(33, before.len()).await?;

    // When it asks how that went before
    let answer = app.ask(34, about_to).await?;

    // Then by the field it is told that a log worked here and equal values did not
    let ways = answer["ways"].as_array().ok_or("no ways")?;
    let names: Vec<&Value> = ways.iter().map(|w| &w["way"]).collect();
    assert_eq!(names, ["field", "grounds"]);
    assert_eq!(act(&answer, 0, "by a log")["worked"], 1);
    let equal = act(&answer, 0, "by equal values");
    assert_eq!(
        (&equal["worked"], count(equal, "failed")),
        (&json!(0), Some(1))
    );

    // And by the grounds it is told that equal values have failed twice, and where
    let equal = act(&answer, 1, "by equal values");
    let failed = equal["failed"].as_array().ok_or("no failures")?;
    let mut fields: Vec<&str> = failed
        .iter()
        .filter_map(|s| s["around"]["field"].as_str())
        .collect();
    fields.sort_unstable();
    assert_eq!(fields, ["a rate", "a tag"]);
    assert_eq!(act(&answer, 1, "by a log"), &Value::Null);

    // And no number adds the two together
    let top = answer.as_object().ok_or("no answer")?;
    let numbers: Vec<&String> = top
        .iter()
        .filter(|(_, v)| v.is_number())
        .map(|(k, _)| k)
        .collect();
    assert_eq!(numbers, ["watching_since"]);
    app.stop().await
}

/// A venture, which since this year needs to say who went.
#[derive(Debug, Serialize, Deserialize)]
struct Venture {
    to: String,
    crew: Vec<String>,
}

struct Venturing;

impl Kind for Venturing {
    const NAME: &'static str = "venturing";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "whether they came back";
    const LOOKS: &'static str = "the log";
    type Case = Venture;
    type Says = bool;
    type Happened = bool;

    fn act(_: &Venture) -> String {
        "go".to_owned()
    }
    fn alike(case: &Venture) -> Vec<(&'static str, String)> {
        vec![("to", case.to.clone())]
    }
    fn worked(_: &Venture, back: &bool) -> Worked {
        if *back { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, back: &bool) -> Right {
        if says == back { Right::Yes } else { Right::No }
    }
    fn known_bad() -> (Venture, bool, bool) {
        let case = Venture {
            to: "nowhere".to_owned(),
            crew: Vec::new(),
        };
        (case, true, false)
    }
}

/// Scenario: The app grew a field (01a2c35d-4bb3-7a0b-80af-d54bc21b094f).
#[tokio::test(start_paused = true)]
async fn the_app_grew_a_field() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("grew", &[])?;
    let mut registry = Registry::default();
    register::<Venturing, _>(&mut registry, [41, 42, 43, 44])?;
    let app = world.start(registry)?;

    // Given an app with a year of experience, that now needs a field its oldest cases do not have
    let conn = world.connection()?;
    let to = |place| Alike {
        kind: "venturing",
        way: "to",
        by: place,
    };
    let last_year = now().as_millisecond() - 365 * 86_400_000;
    for (place, back) in [("Hoth", true), ("Hoth", false), ("Ilum", true)] {
        let old = json!({ "to": place });
        to(place).seen(&conn, (&old, None), &json!(back), ("the log", last_year))?;
    }
    for back in [true, true, false] {
        let case = json!({ "to": "Hoth", "crew": ["Blizz"] });
        let at = now().as_millisecond();
        app.send(
            43,
            json!({ "case": case, "happened": back, "source": "the log", "at": at }),
        )?;
    }
    world.until_done(43, 3).await?;

    // When it asks how a thing went before
    let ask = |place: &str| json!({ "case": { "to": place, "crew": ["T7"] } });
    let hoth = app.ask(44, ask("Hoth")).await?;

    // Then it is told what the readable cases say, and how many could not be read
    let go = act(&hoth, 0, "go");
    assert_eq!((&go["worked"], count(go, "failed")), (&json!(2), Some(1)));
    assert_eq!(hoth["ways"][0]["unreadable"], 2);
    assert_eq!(hoth["here_to"], true);

    // And of a thing whose every case is too old to read, it is told just that, and not that it was
    // never here
    let ilum = app.ask(44, ask("Ilum")).await?;
    assert_eq!(ilum["ways"][0]["state"], "unreadable");
    assert_eq!(ilum["ways"][0]["unreadable"], 1);
    let nowhere = app.ask(44, ask("Oricon")).await?;
    assert_eq!(nowhere["ways"][0]["state"], "never_here");
    app.stop().await
}
