//! FR-RANNOCH-157's scenarios, `tests/features/fr_rannoch_157.feature`, each through an app on
//! rannoch: its flow files, its store, the queue, and this crate's steps and query.

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use common::{Result, World, one_at_a_time, send};
use rannoch_core::Sender;
use rannoch_core::clock::now;
use rannoch_core::forgr::Override::Pick;
use rannoch_core::forgr::{_uncertainty_alike, _uncertainty_predicted, _uncertainty_seen};
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Refused, Registry};
use rannoch_uncertainty::{
    Claim, Kind, Predicted, Refusal, Right, Seen, Worked, claims, register, waiting,
};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use uuid::Uuid;

/// Trying one layer on a place.
#[derive(Debug, Serialize, Deserialize)]
struct Try {
    #[serde(serialize_with = "stumbling")]
    place: String,
    layer: u32,
}

/// How many more times a place writes as JSON before it fails once; 0 when it does not fail.
static STUMBLE: AtomicU32 = AtomicU32::new(0);

/// A step whose result does not write as JSON has failed after its up did its work: the way this
/// test makes a step of this crate's own fail once and run again.
fn stumbling<S: Serializer>(place: &str, to: S) -> std::result::Result<S::Ok, S::Error> {
    let left = STUMBLE.load(Ordering::SeqCst);
    if left > 0 {
        STUMBLE.store(left - 1, Ordering::SeqCst);
        if left == 1 {
            return Err(serde::ser::Error::custom("the step stumbled"));
        }
    }
    to.serialize_str(place)
}

#[derive(Debug)]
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
        format!("layer {}", case.layer)
    }
    fn alike(case: &Try) -> Vec<(&'static str, String)> {
        vec![("place", case.place.clone())]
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
            layer: 1,
        };
        (case, true, false)
    }
}

const GUESS: u16 = 1;
const PREDICT: u16 = 2;
const WITNESS: u16 = 3;
const ASK: u16 = 4;
const TRY: u16 = 10;

/// An agent says what it expects, then tries.
const OPEN: &str = r#"{ "name": "open", "steps": [
  { "do": "opening.predict", "next": "try" },
  { "do": "try" } ] }"#;

/// Tries a layer on a place that none opens. The place sees it at once, and tells the app a minute
/// later, in an event of its own.
#[derive(Default)]
struct Trying(Arc<OnceLock<Sender<u16, Value>>>);

impl Processor for Trying {
    type Input = Predicted<Opening>;
    type Output = Value;

    fn up(&self, tried: Predicted<Opening>, _: Uuid) -> std::result::Result<Value, String> {
        let sender = self.0.get().ok_or("the app has not started")?;
        let seen = Seen::<Opening> {
            case: tried.case,
            open: tried.open,
            happened: false,
            source: "the place".to_owned(),
            at: now().as_millisecond(),
            sighting: None,
        };
        let data = serde_json::to_value(seen).map_err(|e| e.to_string())?;
        send(sender, WITNESS, data, Some(Duration::from_secs(60))).map_err(|e| e.to_string())?;
        Ok(json!({ "tried": true }))
    }

    fn down(&self, _: Predicted<Opening>, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Scenario: What one agent learned, the next one knows (01a2c35d-4af5-7eb9-89db-53ea94063719).
#[tokio::test(start_paused = true)]
async fn what_one_agent_learned_the_next_one_knows() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given an app whose agents open places, and an agent about to try layer 2 on a place nobody
    // has been to, in a store that already keeps much of other kinds
    let world = World::new("learned", &[("open.json", OPEN)])?;
    let conn = world.connection()?;
    _uncertainty_predicted::mock(50)
        .with(_uncertainty_predicted::Overrides {
            weight: Pick(vec![-1, 1]),
            ..Default::default()
        })
        .insert(&conn)?;
    _uncertainty_seen::mock(50)
        .with(_uncertainty_seen::Overrides {
            weight: Pick(vec![-1, 1]),
            ..Default::default()
        })
        .insert(&conn)?;
    _uncertainty_alike::mock(50).insert(&conn)?;
    let mut registry = Registry::default();
    register::<Opening, _>(&mut registry, [GUESS, PREDICT, WITNESS, ASK])?;
    let trying = Trying::default();
    let started = Arc::clone(&trying.0);
    registry.register("try", TRY, trying)?;
    let app = world.start(registry)?;
    assert!(started.set(app.sender()).is_ok());
    let case = json!({ "place": "the old gate", "layer": 2 });
    let before = app.ask(ASK, json!({ "case": case })).await?;
    assert_eq!(before["ways"][0]["acts"], json!([]));

    // When the agent says it is 0.9 sure that layer 2 will open it, in a step that fails once and
    // runs again, and tries
    let thought = json!({ "case": case, "says": true, "sure": 0.9, "by": "the first agent" });
    STUMBLE.store(2, Ordering::SeqCst);
    let sent = now().as_millisecond();
    app.send(PREDICT, thought)?;
    world.until_done(TRY, 1).await?;
    let tried = now().as_millisecond();
    let failed: Vec<Value> = world
        .events(PREDICT)?
        .into_iter()
        .filter(|(_, status, _)| *status == -1)
        .map(|(_, _, why)| why)
        .collect();
    assert_eq!(failed, [json!("the step stumbled")]);

    // And the place does not open, and the place itself tells the app so, a minute later and in
    // an event of its own
    world.until_done(WITNESS, 1).await?;
    let told = now().as_millisecond();
    assert!(told >= sent + 60_000, "sent {sent}, told {told}");

    // And another agent is about to try the same place
    let another = json!({ "case": { "place": "the old gate", "layer": 4 } });
    let answer = app.ask(ASK, another.clone()).await?;
    println!("{answer:#}");

    // Then that agent is told that layer 2 was tried there once and failed, when, and who saw it
    let way = &answer["ways"][0];
    assert_eq!(
        (&way["way"], &way["alike"]),
        (&json!("place"), &json!("the old gate"))
    );
    let acts = way["acts"].as_array().ok_or("no acts")?;
    assert_eq!(acts.len(), 1);
    let act = &acts[0];
    assert_eq!(act["act"], "layer 2");
    assert_eq!((&act["worked"], &act["not_seen"]), (&json!(0), &json!(0)));
    let failures = act["failed"].as_array().ok_or("no failures")?;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["source"], "the place");
    let at = failures[0]["at"].as_i64().ok_or("no time")?;
    assert!((sent..=tried).contains(&at), "seen {at}, tried by {tried}");

    // And the app can see that a claim of 0.9 did not come true
    let missed = [Claim {
        sure: 0.9,
        came_true: false,
    }];
    assert_eq!(claims::<Opening>(&conn)?.all, missed);

    // And when the first agent now says that it did open after all, its word is shown as its own,
    // and nothing else changes
    let open = world.events(WITNESS)?[0].2["open"].clone();
    let own = json!({ "case": case, "open": open, "happened": true, "source": "the first agent", "at": told });
    app.send(WITNESS, own)?;
    world.until_done(WITNESS, 2).await?;
    let mut after = app.ask(ASK, another).await?;
    let words = after["ways"][0]["acts"][0]["own_word"].take();
    assert_eq!(words.as_array().map(Vec::len), Some(1));
    assert_eq!(
        (&words[0]["happened"], &words[0]["source"]),
        (&json!(true), &json!("the first agent"))
    );
    after["ways"][0]["acts"][0]["own_word"] = json!([]);
    assert_eq!(after, answer);
    assert_eq!(claims::<Opening>(&conn)?.all, missed);
    app.stop().await
}

/// Asking somebody something, one way or another.
#[derive(Debug, Serialize, Deserialize)]
struct Question {
    through: String,
}

#[derive(Debug)]
struct Asking;

impl Kind for Asking {
    const NAME: &'static str = "asking";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "what came back";
    const LOOKS: &'static str = "whoever was asked";
    type Case = Question;
    type Says = bool;
    /// What was said of it, and whether it went well.
    type Happened = (bool, String);

    fn act(case: &Question) -> String {
        format!("ask through {}", case.through)
    }
    fn alike(case: &Question) -> Vec<(&'static str, String)> {
        vec![("through", case.through.clone())]
    }
    fn worked(_: &Question, (well, _): &(bool, String)) -> Worked {
        if *well { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, (well, _): &(bool, String)) -> Right {
        if says == well { Right::Yes } else { Right::No }
    }
    fn known_bad() -> (Question, bool, (bool, String)) {
        let case = Question {
            through: "a shout".to_owned(),
        };
        (case, true, (false, "never do that".to_owned()))
    }
}

/// Scenario: Sean says never do that (01a2c35d-4af5-7d21-a597-bd4f801b7fad).
#[tokio::test(start_paused = true)]
async fn sean_says_never_do_that() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given an agent that asked Sean something through the dialog, and predicted nothing
    let world = World::new("never", &[])?;
    let mut registry = Registry::default();
    register::<Asking, _>(&mut registry, [21, 22, 23, 24])?;
    let app = world.start(registry)?;
    let case = json!({ "through": "the dialog" });
    // What others predicted of such questions has been judged already.
    let conn = world.connection()?;
    let other = json!({ "through": "a message" });
    let thought = json!({ "case": other, "says": true, "sure": 0.7, "by": "another agent" });
    app.send(22, thought)?;
    world.until_done(22, 1).await?;
    let open = world.events(22)?;
    let open = open.iter().find(|e| e.1 == 2).ok_or("not predicted")?;
    let answered = json!({
        "case": other, "open": open.2["open"], "happened": [true, "thank you"],
        "source": "Sean", "at": now().as_millisecond(),
    });
    app.send(23, answered)?;
    world.until_done(23, 1).await?;
    let judged = claims::<Asking>(&conn)?.all;
    assert_eq!(judged.len(), 1);

    // When Sean says that it went badly, and two events carry the same words to the app
    let words = json!([false, "never use this tool"]);
    let seen = json!({
        "case": case, "happened": words, "source": "Sean", "at": now().as_millisecond(),
        "sighting": "message 7",
    });
    app.send(23, seen.clone())?;
    app.send(23, seen)?;
    world.until_done(23, 3).await?;

    // And another agent is about to ask through the dialog
    let answer = app.ask(24, json!({ "case": case })).await?;
    println!("{answer:#}");

    // Then it is told that this failed once, in what way, and that Sean said so
    let act = &answer["ways"][0]["acts"][0];
    assert_eq!(
        (&act["act"], &act["worked"]),
        (&json!("ask through the dialog"), &json!(0))
    );
    let failures = act["failed"].as_array().ok_or("no failures")?;
    assert_eq!(failures.len(), 1);
    assert_eq!(
        (&failures[0]["happened"], &failures[0]["source"]),
        (&words, &json!("Sean"))
    );

    // And nobody's predictions are judged any better or worse for it
    assert_eq!(act["not_seen"], 0);
    assert_eq!(claims::<Asking>(&conn)?.all, judged);
    app.stop().await
}

/// Writing an answer, judged by its length when `BY_LENGTH`, and by whether it is right when not.
#[derive(Debug)]
struct Writing<const BY_LENGTH: bool>;

impl<const BY_LENGTH: bool> Writing<BY_LENGTH> {
    fn good(text: &str) -> bool {
        if BY_LENGTH {
            text.len() > 40
        } else {
            text.contains("blue")
        }
    }
}

impl<const BY_LENGTH: bool> Kind for Writing<BY_LENGTH> {
    const NAME: &'static str = "writing";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "the answer";
    const LOOKS: &'static str = "whoever reads it";
    type Case = String;
    type Says = bool;
    type Happened = String;

    fn act(_: &String) -> String {
        "write".to_owned()
    }
    fn alike(question: &String) -> Vec<(&'static str, String)> {
        vec![("question", question.clone())]
    }
    fn worked(_: &String, text: &String) -> Worked {
        if Self::good(text) {
            Worked::Yes
        } else {
            Worked::No
        }
    }
    fn right(says: &bool, text: &String) -> Right {
        if *says == Self::good(text) {
            Right::Yes
        } else {
            Right::No
        }
    }
    fn known_bad() -> (String, bool, String) {
        let wrong = "The sky on a clear day is a warm orange, as anyone who has looked will say.";
        ("what color is the sky?".to_owned(), true, wrong.to_owned())
    }
}

/// A processor of the app's own.
struct Other;

impl Processor for Other {
    type Input = Value;
    type Output = Value;

    fn up(&self, input: Value, _: Uuid) -> std::result::Result<Value, String> {
        Ok(input)
    }
    fn down(&self, _: Value, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Scenario: A witness that likes long answers (01a2c35d-4af5-7706-bea3-d626081e4141).
#[tokio::test(start_paused = true)]
async fn a_witness_that_likes_long_answers() -> Result<()> {
    let _one = one_at_a_time().await;
    let flow = r#"{ "name": "write", "steps": [ { "do": "writing.predict", "next": "other" }, { "do": "other" } ] }"#;
    let names = ["guess", "predict", "witness", "ask"].map(|step| format!("writing.{step}"));
    let tys = [31, 32, 33, 34];
    // Given an app that judges its answers by their length, and that knows of a long answer that
    // was wrong
    let _world = World::new("long", &[("write.json", flow)])?;
    let mut registry = Registry::default();
    registry.register("other", 30, Other)?;

    // When the app starts
    let refused = register::<Writing<true>, _>(&mut registry, tys);

    // Then it is told that this witness cannot say no, and which kind it belongs to
    assert_eq!(refused, Err(Refusal::CannotSayNo("writing")));
    let said = refused.unwrap_err().to_string();
    assert!(
        said.contains("writing") && said.contains("does not say no"),
        "{said}"
    );

    // And no flow of the app can predict that kind of thing
    assert!(names.iter().all(|name| registry.ty(name).is_none()));
    let Err(unwired) = Wired::<u16, Value>::read(registry) else {
        return Err("a flow was wired to a kind that was refused".into());
    };
    let why = unwired.to_string();
    assert!(why.contains("writing.predict"), "{why}");

    // When it is given a witness that can say no, but a number that something else already has,
    // whichever of the four it is
    for taken in tys {
        let mut registry = Registry::default();
        registry.register("other", taken, Other)?;
        let refused = register::<Writing<false>, _>(&mut registry, tys);

        // Then it is told so, and still no flow can predict that kind of thing
        assert_eq!(refused, Err(Refusal::Taken(Refused::Number(taken))));
        assert_eq!(registry.tys().collect::<Vec<_>>(), [taken]);
        assert!(Wired::<u16, Value>::read(registry).is_err());
    }

    // The same witness, with its four numbers free, is let in.
    let mut registry = Registry::default();
    registry.register("other", 30, Other)?;
    register::<Writing<false>, _>(&mut registry, tys)?;
    assert!(names.iter().all(|name| registry.ty(name).is_some()));
    assert!(Wired::<u16, Value>::read(registry).is_ok());
    Ok(())
}

/// Crediting a step of a mission from an object that several classes share.
#[derive(Debug)]
struct Crediting;

impl Kind for Crediting {
    const NAME: &'static str = "crediting";
    const DUE: Duration = Duration::from_secs(60);
    const SETTLES: &'static str = "nothing";
    const LOOKS: &'static str = "nobody";
    type Case = String;
    type Says = bool;
    type Happened = bool;

    fn act(_: &String) -> String {
        "credit".to_owned()
    }
    fn alike(step: &String) -> Vec<(&'static str, String)> {
        vec![("step", step.clone())]
    }
    fn can_be_seen(_: &String) -> bool {
        false
    }
    fn worked(_: &String, right: &bool) -> Worked {
        if *right { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, right: &bool) -> Right {
        if says == right { Right::Yes } else { Right::No }
    }
    fn known_bad() -> (String, bool, bool) {
        ("another's step".to_owned(), true, false)
    }
}

/// Counts what it does, and what is taken back.
#[derive(Default)]
struct Doing(Arc<AtomicU32>, Arc<AtomicU32>);

impl Processor for Doing {
    type Input = Value;
    type Output = Value;

    fn up(&self, input: Value, _: Uuid) -> std::result::Result<Value, String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(input)
    }
    fn down(&self, _: Value, _: Uuid) -> std::result::Result<(), String> {
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Scenario: Nobody will ever know (01a2c35d-4af5-7bd6-8e32-166c4f73f2cb).
#[tokio::test(start_paused = true)]
async fn nobody_will_ever_know() -> Result<()> {
    let _one = one_at_a_time().await;
    // Given a flow that predicts and then acts, about something that can never be seen
    let flow = r#"{ "name": "credit", "steps": [ { "do": "crediting.predict", "next": "do" }, { "do": "do" } ] }"#;
    let world = World::new("nobody", &[("credit.json", flow)])?;
    let mut registry = Registry::default();
    register::<Crediting, _>(&mut registry, [41, 42, 43, 44])?;
    waiting(&mut registry, 5)?;
    let doing = Doing::default();
    let (done, taken_back) = (Arc::clone(&doing.0), Arc::clone(&doing.1));
    registry.register("do", 45, doing)?;
    let app = world.start(registry)?;

    // When an event runs through the flow
    let thought = json!({ "case": "step 2", "says": true, "sure": 0.8, "by": "an agent" });
    app.send(42, thought)?;
    world.settle().await?;

    // Then the act is done, and nothing is retried or taken back
    assert_eq!(done.load(Ordering::SeqCst), 1);
    assert_eq!(taken_back.load(Ordering::SeqCst), 0);
    let predicting = world.events(42)?;
    let statuses: Vec<i64> = predicting.iter().map(|(_, status, _)| *status).collect();
    assert_eq!(statuses, [0, 1, 2]);

    // And nothing about it is ever listed as overdue
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(app.ask(5, json!({})).await?, json!({}));

    // And whoever asks about it is told that it can never be seen
    let answer = app.ask(44, json!({ "case": "step 2" })).await?;
    assert_eq!(answer["ways"][0]["state"], "can_never_be_seen");
    app.stop().await
}
