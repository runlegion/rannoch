//! The proposed revision of FR-RANNOCH-127, criterion by criterion, in the design where a
//! processor has an up and a down and writes through the app's ontology with its own SQL, and
//! through the real queue (rannoch-queue, under the toy's base, `App::start_warm`). The join is
//! `warm_through_queue.rs`'s: the ontology reports what it wrote, and once each up and each down
//! returns, worked or failed, the base folds it into the app's one `Hoods` through
//! rannoch-graph's `Warm::rows`, before it sends the step's 2 or -1.
//!
//! "A write the hood must not have learned of" is a write the ontology makes and does not
//! report: `hush`'s up through the queue, or the test's own seed rows, written before any hood.
//! "The app walks" is a query on the bypass lane `reads`, answered by the base's `Ask`; a walk
//! made with no hood warm is rannoch-graph's `walk` step on a new `Hoods`.
//!
//! These settings give rannoch-graph no section, so the decay time is the default, 30 seconds:
//! c3, c4 and the second half of c10 run under it. The first half of c10, settings that give
//! 5 seconds, is `fr127_c10_decay_5s.rs`, a binary of its own, since the settings load once a
//! process. The lane `writers`, four workers, carries soak 2's processors; soak 1's are on the
//! default lane, one worker.
//!
//! rannoch-graph reads the process's one store, which each app's start makes its own, so the
//! tests take turns.
// The weights are whole numbers, so `learned`'s sums of them are exact; and a test reads as one
// story, start to end.
#![allow(clippy::float_cmp, clippy::too_many_lines)]

mod common;
mod fr127;

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::Ordering;

use common::{Result, is_down, one_at_a_time, settle, statuses};
use fr127::{
    BOOM, CAP, CUT, FLOP, KEEP, Link, Mode, Nodes, P1, P2, STUB, Ticker, Work, advance_to, cold,
    connect, count, idle, learned, micros, nodes, ns, reaches, redirect, slow, start, until, work,
};
use serde_json::Value;

/// This binary's settings: no `[graph]` section; the walk query's bypass lane; soak 2's lane.
const SETTINGS: &str = "[lane.reads]\ntys = [90]\nbypass = true\n\n\
    [lane.writers]\ntys = [50, 51, 52, 53, 54, 55]\nworkers = 4\n";

/// p1, then p2.
const PAIR: &str =
    r#"{ "name": "pair", "steps": [ { "do": "p1", "next": "p2" }, { "do": "p2" } ] }"#;

/// A walk and the walk made with no hood warm, at one moment.
async fn both(run: &fr127::Run, node: &str) -> Result<(Value, Value)> {
    Ok((run.walk(node, 3).await?, cold(node, 3)?))
}

/// The longest the walker went without walking `who`, from its first walk of it, in ms.
fn longest_unwalked(run: &fr127::Run, who: &str) -> i64 {
    let at = run.walks_of(who);
    at.windows(2).map(|w| w[1] - w[0]).max().unwrap_or(0) / 1_000
}

// c1. Warm neighbourhoods are part of rannoch-graph's core.
// Scenario: with no hood warm, the app walks a node; the walk is kept as a hood without the app
// asking for one.
// Predicted: the app's walk of a, a query, gives b and c. Then `links` is dropped, so the store
// can answer no walk over it: a walk with no hood warm fails with "no such table". The app's
// walk of a again gives b and c: the first walk was kept as a hood, and the app asked for none,
// for no call asks for one.
#[tokio::test(start_paused = true)]
async fn c1_a_walk_is_kept_as_a_hood_without_the_app_asking_for_one() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(SETTINGS, "c1", &[], &[], common::queue(), &[])?;
    run.shared.ontology.put(&[("a", "b"), ("b", "c")])?;

    let first = run.walk("a", 3).await?;
    run.shared.ontology.drop_links()?;
    let store = cold("a", 3).map_err(|e| e.to_string());
    let second = run.walk("a", 3).await?;
    run.app.stop().await?;
    println!("first {first}\nthe store with no hood: {store:?}\nsecond {second}");

    assert_eq!(nodes(&first)?, ns(&[("b", 1), ("c", 2)]));
    assert!(store.is_err_and(|e| e.contains("no such table")));
    assert_eq!(second, first);
    Ok(())
}

// c2. A hood returns something on which more queries and walks run in memory, without reading
// the store.
// Scenario: a hood warm from a walk of a node to three hops; the ontology writes an unreported
// row to one of its tables; the app walks a node the hood holds at one hop, over the same
// relations, to two hops; the walk gives what that node reached before the row was written.
// Predicted: the hood from a holds b at 1, c at 2, d at 3. hush writes b->x through the queue
// and reports it to no one. The app's walk of b to 2 hops gives c at 1 and d at 2, without x;
// a walk with no hood warm gives x at 1 as well. Beyond the scenario: `learned`, a query run
// through the same hoods, scores x from b at 1: it read the store, not the hood.
#[tokio::test(start_paused = true)]
async fn c2_a_walk_of_a_node_inside_a_warm_hood_runs_on_the_hood() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(SETTINGS, "c2", &[], &[], common::queue(), &[])?;
    run.shared
        .ontology
        .put(&[("a", "b"), ("b", "c"), ("c", "d")])?;
    let warm = run.walk("a", 3).await?;

    run.quietly(&[("b", "x")]).await?;
    let inner = run.walk("b", 2).await?;
    let fresh = fr127::walk_in(&rannoch_graph::Hoods::default(), "b", 2, CAP)?;
    let score = learned(&run.hoods, "b", "x")?;
    run.app.stop().await?;
    println!("warm {warm}\nfrom b, 2 hops: {inner}\nno hood warm: {fresh}\nlearned b->x {score}");

    assert_eq!(nodes(&warm)?, ns(&[("b", 1), ("c", 2), ("d", 3)]));
    assert_eq!(nodes(&inner)?, ns(&[("c", 1), ("d", 2)]));
    assert_eq!(nodes(&fresh)?, ns(&[("c", 1), ("x", 1), ("d", 2)]));
    // Beyond the scenario: what a scoring query gives is the store's, warm hood or not.
    assert_eq!(score, 1.0);
    Ok(())
}

// c3. A hood not accessed for its decay time is released.
// Scenario: warm hood, decay 30 s, an unreported row written; 31 s pass with no walk; the next
// walk of its node holds the unreported row.
// Predicted: the hood from a holds b. hush writes a->z, unreported. 31 s after the walk, with no
// walk between, the app's walk of a gives b and z: the idle hood was not read, and was released,
// and the walk read the store.
#[tokio::test(start_paused = true)]
async fn c3_a_hood_not_walked_for_its_decay_time_is_released() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(SETTINGS, "c3", &[], &[], common::queue(), &[])?;
    run.shared.ontology.put(&[("a", "b")])?;
    let warm = run.walk("a", 3).await?;
    let warmed = run.walks_of("a")[0];

    run.quietly(&[("a", "z")]).await?;
    advance_to(warmed + 31_000_000).await?;
    let after = run.walk("a", 3).await?;
    let walks = run.walks_of("a");
    run.app.stop().await?;
    println!("warm {warm}\n31 s later {after}");

    assert_eq!(nodes(&warm)?, ns(&[("b", 1)]));
    assert_eq!(walks, [warmed, warmed + 31_000_000]);
    assert_eq!(nodes(&after)?, ns(&[("b", 1), ("z", 1)]));
    Ok(())
}

// c4. Each access to a hood resets its decay.
// Scenario: as c3, but the app walks after 29 s and again after 29 more; neither walk holds the
// unreported row.
// Predicted: the hood from a holds b at 1 and c at 2; hush writes b->y, unreported. The walks at
// 29 s and at 58 s give b and c, without y: each walk was read from the hood and reset it.
// Beyond the scenario, on the word "access": 20 s after the last walk, keep writes a->w and
// reports it, so the base folds it into the hood; 30 s after the last walk the app's walk gives
// y as well as w: the fold read the hood and did not reset its decay, so it was released.
#[tokio::test(start_paused = true)]
async fn c4_each_walk_of_a_hood_resets_its_decay() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        SETTINGS,
        "c4",
        &[],
        &[("keep", KEEP, Mode::Works)],
        common::queue(),
        &[],
    )?;
    run.shared.ontology.put(&[("a", "b"), ("b", "c")])?;
    let warm = run.walk("a", 3).await?;
    let warmed = run.walks_of("a")[0];
    run.quietly(&[("b", "y")]).await?;

    advance_to(warmed + 29_000_000).await?;
    let at_29 = run.walk("a", 3).await?;
    advance_to(warmed + 58_000_000).await?;
    let at_58 = run.walk("a", 3).await?;

    // Beyond the scenario: a fold at 78 s, and a walk at 88 s.
    advance_to(warmed + 78_000_000).await?;
    run.send(KEEP, &work("keep", &[("a", "w", 1)]))?;
    settle(&run.world.db, |rows| count(rows, KEEP, 2) == 1).await?;
    let folded = micros();
    advance_to(warmed + 88_000_000).await?;
    let at_88 = run.walk("a", 3).await?;
    let walks = run.walks_of("a");
    run.app.stop().await?;
    println!(
        "warm {warm}\nat 29 s {at_29}\nat 58 s {at_58}\nfolded by {} ms\nat 88 s {at_88}",
        (folded - warmed) / 1_000
    );

    let held = ns(&[("b", 1), ("c", 2)]);
    assert_eq!(nodes(&warm)?, held);
    assert_eq!(
        walks,
        [
            warmed,
            warmed + 29_000_000,
            warmed + 58_000_000,
            warmed + 88_000_000
        ]
    );
    assert_eq!(nodes(&at_29)?, held);
    assert_eq!(nodes(&at_58)?, held);
    // Beyond the scenario: the fold ran before 88 s, and did not keep the hood.
    assert!(folded < warmed + 88_000_000);
    assert_eq!(
        nodes(&at_88)?,
        ns(&[("b", 1), ("w", 1), ("c", 2), ("y", 2)])
    );
    Ok(())
}

// c5. A write that a processor's up or down makes through the ontology, and that touches a warm
// hood, is folded into it when the up or the down returns, whether it worked or failed; the hood
// then equals one read fresh from the store.
// Scenario: a warm hood; one step's up writes a link from a node inside the hood, another step's
// down takes a link inside the hood back, and a third step's up writes a link and then fails;
// the next walk of the hood's node equals a walk made with no hood warm, at each of those three
// points.
// Predicted, the hood from a holding b and q at 1, every write reported:
// 1. keep's up writes a->c: after its 2 the warm walk equals the cold one, b c q at 1.
// 2. pair: p1's up writes c->d (after p1's 2 both give d at 2), p2 fails every attempt, and the
//    walk back's p1 down takes c->d back: after that down's 2 both give b c q, no d.
// 3. flop's up writes b->e and fails its first attempt: after that -1, before its retry, both
//    give e at 2.
// Beyond the scenario, a down that fails: stub's up writes q->f and fails; its retry's down
// takes q->f back and fails. After the first -1 both give f; after the second, neither does.
// Beyond the scenario, on "then equals one read fresh": hush writes q->z, unreported, then keep
// writes a->w and reports it. After keep's 2 the warm walk holds w and not z, and the cold one
// holds both: the hood holds every reported write, and equals the store only while every write
// to its tables is reported.
#[tokio::test(start_paused = true)]
async fn c5_a_reported_write_is_folded_when_the_up_or_down_returns_worked_or_failed() -> Result<()>
{
    let _one = one_at_a_time().await;
    let steps = [
        ("keep", KEEP, Mode::Works),
        ("p1", P1, Mode::Works),
        ("p2", P2, Mode::FailsAlways),
        ("flop", FLOP, Mode::FailsFirst),
        ("stub", STUB, Mode::DownFails),
    ];
    let run = start(SETTINGS, "c5", &[("pair.json", PAIR)], &steps, slow(), &[])?;
    let db = run.world.db.clone();
    run.shared.ontology.put(&[("a", "b"), ("a", "q")])?;
    let warm = run.walk("a", 3).await?;

    // 1. An up that works.
    run.send(KEEP, &work("keep", &[("a", "c", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 1).await?;
    let one = both(&run, "a").await?;

    // 2. A down that works, on the walk back.
    run.send(P1, &work("p1", &[("c", "d", 1)]))?;
    until(&db, |rows| count(rows, P1, 2) == 1).await?;
    let p1_up = both(&run, "a").await?;
    settle(&db, |rows| {
        rows.iter()
            .any(|r| is_down(r) && r.ty == P1 && !statuses(rows, r.id).is_empty())
    })
    .await?;
    let two = both(&run, "a").await?;

    // 3. An up that fails.
    run.send(FLOP, &work("flop", &[("b", "e", 1)]))?;
    until(&db, |rows| count(rows, FLOP, -1) == 1).await?;
    let three = both(&run, "a").await?;
    settle(&db, |rows| count(rows, FLOP, 2) == 1).await?;

    // Beyond: an up that fails, then a down that fails.
    run.send(STUB, &work("stub", &[("q", "f", 1)]))?;
    until(&db, |rows| count(rows, STUB, -1) == 1).await?;
    let stub_up = both(&run, "a").await?;
    until(&db, |rows| count(rows, STUB, -1) == 2).await?;
    let stub_down = both(&run, "a").await?;
    settle(&db, |rows| count(rows, STUB, -1) == 4).await?;

    // Beyond: a write no one reported, then one that is.
    run.quietly(&[("q", "z")]).await?;
    run.send(KEEP, &work("keep", &[("a", "w", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 2).await?;
    let unreported = both(&run, "a").await?;
    let gap = longest_unwalked(&run, "a");
    run.app.stop().await?;
    let show = |name: &str, (warm, fresh): &(Value, Value)| {
        println!(
            "{name}: warm {warm}\n{:width$}  cold {fresh}",
            "",
            width = name.len()
        );
    };
    println!("warmed {warm}");
    for (name, pair) in [
        ("1 keep up", &one),
        ("  p1 up", &p1_up),
        ("2 p1 down", &two),
        ("3 flop up -1", &three),
        ("  stub up -1", &stub_up),
        ("  stub down -1", &stub_down),
        ("  unreported", &unreported),
    ] {
        show(name, pair);
    }
    println!("longest the hood went unwalked: {gap} ms");

    // The hood was walked well inside its decay time, so no walk here read it again whole.
    assert!(gap < 30_000);
    assert_eq!(nodes(&warm)?, ns(&[("b", 1), ("q", 1)]));
    let at = |pair: &(Value, Value), want: &[(&str, i64)]| -> Result<()> {
        assert_eq!(pair.0, pair.1);
        assert_eq!(nodes(&pair.0)?, ns(want));
        Ok(())
    };
    at(&one, &[("b", 1), ("c", 1), ("q", 1)])?;
    at(&p1_up, &[("b", 1), ("c", 1), ("q", 1), ("d", 2)])?;
    at(&two, &[("b", 1), ("c", 1), ("q", 1)])?;
    at(&three, &[("b", 1), ("c", 1), ("q", 1), ("e", 2)])?;
    at(
        &stub_up,
        &[("b", 1), ("c", 1), ("q", 1), ("e", 2), ("f", 2)],
    )?;
    at(&stub_down, &[("b", 1), ("c", 1), ("q", 1), ("e", 2)])?;
    // Beyond the scenario: folded, and still not the store's.
    let (warm_now, cold_now) = unreported;
    assert!(reaches(&warm_now, "w") && !reaches(&warm_now, "z"));
    assert!(reaches(&cold_now, "w") && reaches(&cold_now, "z"));
    Ok(())
}

// c5, the panic. Scenario: a warm hood; one step's up writes a link from a node inside the hood
// and panics; another step's down takes a link inside the hood back and panics; after each, the
// next walk of the hood's node equals a walk made with no hood warm.
// This is the regression the proof caught at 0154fec, where the base folded only once an up or a
// down returned, and a hood never learned what a panicking run had written.
// Predicted, the hood from a holding b and q: boom's up writes b->e and panics; the queue's -1
// says the run panicked, and warm and cold both walk b, q and e. stub's up writes q->f and
// fails, and warm and cold both hold f; its retry's down takes q->f back and panics, the queue's
// -1 says so, there is no further retry, and neither warm nor cold holds f.
#[tokio::test(start_paused = true)]
async fn c5_what_an_up_or_a_down_wrote_before_it_panicked_is_folded_in() -> Result<()> {
    let _one = one_at_a_time().await;
    let steps = [
        ("boom", BOOM, Mode::Panics),
        ("stub", STUB, Mode::DownPanics),
    ];
    let run = start(SETTINGS, "c5_panic", &[], &steps, slow(), &[])?;
    let db = run.world.db.clone();
    run.shared.ontology.put(&[("a", "b"), ("a", "q")])?;
    let warm = run.walk("a", 3).await?;

    // An up that panics after it wrote.
    run.send(BOOM, &work("boom", &[("b", "e", 1)]))?;
    settle(&db, |rows| count(rows, BOOM, -1) == 1).await?;
    let boom = both(&run, "a").await?;

    // An up that fails after it wrote, then its retry's down, which panics after it cancelled.
    run.send(STUB, &work("stub", &[("q", "f", 1)]))?;
    until(&db, |rows| count(rows, STUB, -1) == 1).await?;
    let stub_up = both(&run, "a").await?;
    settle(&db, |rows| count(rows, STUB, -1) == 2).await?;
    let stub_down = both(&run, "a").await?;
    let whys: Vec<(u16, Value)> = common::rows(&db)?
        .into_iter()
        .filter(|r| r.status == -1)
        .map(|r| (r.ty, r.data))
        .collect();
    let gap = longest_unwalked(&run, "a");
    run.app.stop().await?;
    println!("warmed {warm}\nboom {boom:?}\nstub up {stub_up:?}\nstub down {stub_down:?}");
    println!("the -1s: {whys:?}; longest unwalked {gap} ms");

    // The hood was walked well inside its decay time, so no walk here read it again whole.
    assert!(gap < 30_000);
    assert_eq!(nodes(&warm)?, ns(&[("b", 1), ("q", 1)]));
    let at = |pair: &(Value, Value), want: &[(&str, i64)]| -> Result<()> {
        assert_eq!(pair.0, pair.1);
        assert_eq!(nodes(&pair.0)?, ns(want));
        Ok(())
    };
    at(&boom, &[("b", 1), ("q", 1), ("e", 2)])?;
    at(&stub_up, &[("b", 1), ("q", 1), ("e", 2), ("f", 2)])?;
    at(&stub_down, &[("b", 1), ("q", 1), ("e", 2)])?;
    // Each panic got the queue's own -1, and neither was retried.
    let panicked = |ty: u16| {
        whys.iter()
            .filter(|(t, why)| {
                *t == ty
                    && why
                        .as_str()
                        .is_some_and(|w| w.starts_with("the run panicked"))
            })
            .count()
    };
    assert_eq!((panicked(BOOM), panicked(STUB)), (1, 1));
    Ok(())
}

// c6. A reader who sees a step's 2 or -1 does not read a hood from before that step's writes.
// Scenario: a reader that walks at the moment a step's 2 (and, in a second case, its -1) is on
// disk gets the hood with that step's write folded in.
// The reader is the probe in the app's append: once a batch holding the status has committed,
// and before the append returns, it walks from a through the app's hoods.
// Predicted, the hood from a holding b: keep's up writes a->c, and the probe at keep's 2 walks b
// and c. flop's up writes a->d and fails its first attempt, and the probe at that -1 walks b, c
// and d.
// Beyond the scenario, a run that does not return: boom's up writes a->e and panics. The base
// folds what it wrote before the panic goes on to the queue, which sends the -1 itself.
// Predicted: the probe at boom's -1 walks b, c, d and e, and after it the warm walk holds e as
// the store does. At 0154fec the base folded only once an up returned, and this -1 came with a
// hood that lacked e.
#[tokio::test(start_paused = true)]
async fn c6_a_reader_who_sees_a_2_or_a_minus_1_reads_the_hood_with_that_steps_writes() -> Result<()>
{
    let _one = one_at_a_time().await;
    let steps = [
        ("keep", KEEP, Mode::Works),
        ("flop", FLOP, Mode::FailsFirst),
        ("boom", BOOM, Mode::Panics),
    ];
    let watch = [(KEEP, 2), (FLOP, -1), (BOOM, -1)];
    let run = start(SETTINGS, "c6", &[], &steps, slow(), &watch)?;
    let db = run.world.db.clone();
    run.shared.ontology.put(&[("a", "b")])?;
    let warm = run.walk("a", 3).await?;

    run.send(KEEP, &work("keep", &[("a", "c", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 1).await?;
    run.send(FLOP, &work("flop", &[("a", "d", 1)]))?;
    until(&db, |rows| count(rows, FLOP, -1) == 1).await?;
    settle(&db, |rows| count(rows, FLOP, 2) == 1).await?;
    run.send(BOOM, &work("boom", &[("a", "e", 1)]))?;
    settle(&db, |rows| count(rows, BOOM, -1) == 1).await?;
    let after_boom = both(&run, "a").await?;
    let (at_2, at_minus_1, at_panic) = (
        run.seen_at(KEEP, 2),
        run.seen_at(FLOP, -1),
        run.seen_at(BOOM, -1),
    );
    let why = common::rows(&db)?
        .into_iter()
        .find(|r| r.ty == BOOM && r.status == -1)
        .map(|r| r.data);
    run.app.stop().await?;
    println!("warm {warm}\nat keep's 2 {at_2:?}\nat flop's -1 {at_minus_1:?}");
    println!(
        "at boom's -1 ({why:?}) {at_panic:?}\nafter: warm {}\n       cold {}",
        after_boom.0, after_boom.1
    );

    assert_eq!(nodes(&warm)?, ns(&[("b", 1)]));
    let seen = |walks: &[std::result::Result<Value, String>]| -> Result<Nodes> {
        let first = walks.first().ok_or("the probe did not read")?;
        nodes(first.as_ref().map_err(Clone::clone)?)
    };
    assert_eq!(seen(&at_2)?, ns(&[("b", 1), ("c", 1)]));
    assert_eq!(seen(&at_minus_1)?, ns(&[("b", 1), ("c", 1), ("d", 1)]));
    // Beyond the scenario: the base folds what a panicking up wrote before the panic reaches the
    // queue, so the -1 the queue sends for it comes with the fold done too.
    assert!(why.is_some_and(|w| {
        w.as_str()
            .is_some_and(|w| w.starts_with("the run panicked"))
    }));
    assert_eq!(
        seen(&at_panic)?,
        ns(&[("b", 1), ("c", 1), ("d", 1), ("e", 1)])
    );
    assert!(reaches(&after_boom.0, "e") && reaches(&after_boom.1, "e"));
    Ok(())
}

// c7. A write that touches no warm hood changes none; with no hood warm, a write's rows are not
// read.
// Scenario: a warm hood and an unreported row written to a node it holds; a step's up writes,
// and reports, a row from a node the hood does not hold; the next walk of the hood's node gives
// what it gave before both rows. Second part: with no hood warm, a step writes; show as
// directly as the public API allows that the fold read nothing.
// How the second part is shown: `Store::new` sets the one store rannoch-graph's fold opens. It
// is pointed at a file that does not exist, which opening it would make. Opening is the first
// thing the fold does to read the store (hoods.rs:526-533), so a file still missing after the
// step's 2 means the fold opened no store. As a control, the same step with one hood warm and
// touched makes the file. That the rows themselves were not read is in the code only: `look`
// reads no row while no hood is warm (hoods.rs:481), and `cool` then returns before it opens a
// store (hoods.rs:519-520).
// Predicted: with no hood warm, keep writes a->c and reports it; after its 2 the file does not
// exist. Then the hood from a holds b and c; hush writes a->z, unreported; keep writes x->y and
// reports it; the warm walk of a gives b and c, as before both, while the store gives z too and
// a walk from x gives y. Control: keep writes a->d and reports it with the store pointed at a
// second missing file; after its 2 that file exists, the fold having opened it, failed to read
// `links` there, and dropped the hood, so the next walk of a reads the store: b, c, d and z.
#[tokio::test(start_paused = true)]
async fn c7_a_write_that_touches_no_warm_hood_changes_none_and_with_none_warm_reads_nothing()
-> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        SETTINGS,
        "c7",
        &[],
        &[("keep", KEEP, Mode::Works)],
        common::queue(),
        &[],
    )?;
    let db = run.world.db.clone();
    let dir = db.parent().ok_or("no folder")?.to_owned();
    run.shared.ontology.put(&[("a", "b")])?;

    // Second part, first, while no hood is warm.
    let missing = dir.join("no-hood.db");
    let from = micros();
    let decoy = redirect(&missing);
    run.send(KEEP, &work("keep", &[("a", "c", 1)]))?;
    until(&db, |rows| count(rows, KEEP, 2) == 1).await?;
    let no_hood_made_file = missing.exists();
    let took = micros() - from;
    drop(decoy);
    drop(redirect(&db));

    // First part.
    let before = run.walk("a", 3).await?;
    run.quietly(&[("a", "z")]).await?;
    run.send(KEEP, &work("keep", &[("x", "y", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 2).await?;
    let after = run.walk("a", 3).await?;
    let (cold_a, cold_x) = (cold("a", 3)?, cold("x", 3)?);

    // The control: one hood warm, and touched.
    let touched = dir.join("hood-warm.db");
    let from = micros();
    let decoy = redirect(&touched);
    run.send(KEEP, &work("keep", &[("a", "d", 1)]))?;
    until(&db, |rows| count(rows, KEEP, 2) == 3).await?;
    let control_made_file = touched.exists();
    let took_control = micros() - from;
    drop(decoy);
    drop(redirect(&db));
    let reread = run.walk("a", 3).await?;
    run.app.stop().await?;
    println!(
        "no hood warm: the store file made: {no_hood_made_file}, {} ms",
        took / 1_000
    );
    println!("before {before}\nafter {after}\ncold a {cold_a}\ncold x {cold_x}");
    println!(
        "one hood warm: the store file made: {control_made_file}, {} ms; next walk {reread}",
        took_control / 1_000
    );

    // Each check ran before the decoy store's checkpointer, which opens its file a second after
    // the store is made, could.
    assert!(took < 1_000_000 && took_control < 1_000_000);
    assert!(!no_hood_made_file);
    assert_eq!(nodes(&before)?, ns(&[("b", 1), ("c", 1)]));
    assert_eq!(after, before);
    assert_eq!(nodes(&cold_a)?, ns(&[("b", 1), ("c", 1), ("z", 1)]));
    assert_eq!(nodes(&cold_x)?, ns(&[("y", 1)]));
    assert!(control_made_file);
    assert_eq!(
        nodes(&reread)?,
        ns(&[("b", 1), ("c", 1), ("d", 1), ("z", 1)])
    );
    Ok(())
}

/// c8's big hood: hub has this many spokes.
const SPOKES: usize = 20_000;

/// The cap of a walk of c8's big hood.
const BIG: u64 = 100_000;

/// The ticks between the walker's walk marked `who` starting and returning, each walk in order,
/// with the order of each mark.
fn spans(run: &fr127::Run, who: &str) -> Vec<(u64, u64, u64)> {
    let marks: Vec<fr127::Mark> = run
        .shared
        .marks()
        .into_iter()
        .filter(|m| m.who == who)
        .collect();
    marks
        .chunks(2)
        .filter(|p| p.len() == 2 && p[0].what == "walk" && p[1].what == "walked")
        .map(|p| (p[1].tick.saturating_sub(p[0].tick), p[0].seq, p[1].seq))
        .collect()
}

fn median(mut ticks: Vec<u64>) -> u64 {
    ticks.sort_unstable();
    ticks.get(ticks.len() / 2).copied().unwrap_or(0)
}

// c8. Readers of a warm hood do not wait on each other.
// Scenario: a walk of a warm hood by one caller that has not returned; a second caller walks it
// and has its answer before the first returns.
// The hood is hub's to 2 hops: 20,000 spokes, and s00000->m. Caller A walks it whole, which
// builds an answer of 20,001 nodes under the hoods' read lock; while A's walk has not returned,
// caller B walks s00000 to 1 hop, again and again, which the same hood answers. The walker marks
// when each walk starts and when it has returned.
// Predicted: at least one of B's walks starts after A's walk starts and returns, with m, before
// A's walk returns. The public API has no way to hold a reader's lock, as main's test did; a
// walk long enough to overlap is the way here.
// Also reported, as a fact: what a reader does while a fold runs. cut's up writes hub->s00000 at
// -1, ending a link the hood holds, so the base's fold reads the hood again whole, 20,001 nodes,
// under the hoods' write lock. Readers R1 (hub's hood) and R2 (y's, another hood) walk again and
// again from the moment cut's up returns. A ticker thread counts as fast as it can, as the
// clock is frozen; each walk's ticks are its length. Expected from the code (hoods.rs:396-403,
// :436, :522): every reader of every hood waits while a fold runs, and R1 sees the hood as it
// was or as it is after the fold, nothing between.
#[tokio::test(start_paused = true)]
async fn c8_readers_of_a_warm_hood_do_not_wait_on_each_other() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(
        SETTINGS,
        "c8",
        &[],
        &[("cut", CUT, Mode::Marked)],
        common::queue(),
        &[(CUT, 2)],
    )?;
    let mut links: Vec<(String, String)> = (0..SPOKES)
        .map(|i| ("hub".to_owned(), format!("s{i:05}")))
        .collect();
    links.push(("s00000".to_owned(), "m".to_owned()));
    links.push(("y".to_owned(), "y1".to_owned()));
    run.shared.ontology.put(&links)?;
    let ticker = Ticker::start(&run.shared.ticks);

    // The hood, read whole from the store: what a fold that reads it again whole costs.
    let hub = run.ask("hub", 2, BIG, Some("seed")).await?;
    run.walk("y", 3).await?;

    // The scenario.
    let a = run.ask_later("hub", 2, BIG, Some("A"))?;
    while run.shared.first("A", "walk").is_none() {
        tokio::task::yield_now().await;
    }
    let mut b_walks = 0;
    while run.shared.first("A", "walked").is_none() && b_walks < 1_000_000 {
        let b = run.ask("s00000", 1, CAP, Some("B")).await?;
        assert_eq!(nodes(&b)?, ns(&[("m", 1)]));
        b_walks += 1;
    }
    let a = a.await??;
    let (a_walk, a_walked) = (
        run.shared.first("A", "walk").ok_or("no A")?,
        run.shared.first("A", "walked").ok_or("no A")?,
    );
    let b_spans = spans(&run, "B");
    let inside = b_spans
        .iter()
        .filter(|(_, walk, walked)| *walk > a_walk.seq && *walked < a_walked.seq)
        .count();

    // The fact: readers while a fold runs. The readers stop once R1 has seen the folded hood
    // five times: the queue's clock does not move while a reader's query runs, so cut's 2 is
    // written only once they stop.
    // The clock moved by hand: the broker writes cut's event only once its clock moves, and the
    // frozen clock does not move by itself while cut's run, a blocking task, runs.
    run.send(CUT, &work("cut", &[("hub", "s00000", -1)]))?;
    while run.shared.first("cut", "returning").is_none() {
        tokio::time::advance(std::time::Duration::from_millis(1)).await;
    }
    let after_fold = std::cell::Cell::new(0);
    let r1 = async {
        let mut seen = Vec::new();
        while after_fold.get() < 5 {
            let walked = run.ask("hub", 2, BIG, Some("R1")).await?;
            let had = reaches(&walked, "s00000");
            let size = nodes(&walked)?.len();
            after_fold.set(after_fold.get() + usize::from(!had));
            seen.push((had, size));
        }
        Ok::<_, Box<dyn std::error::Error>>(seen)
    };
    let r2 = async {
        let mut walks = 0;
        while after_fold.get() < 5 {
            run.ask("y", 3, CAP, Some("R2")).await?;
            walks += 1;
        }
        Ok::<_, Box<dyn std::error::Error>>(walks)
    };
    let (r1, r2) = tokio::join!(r1, r2);
    let (r1, r2_walks) = (r1?, r2?);
    settle(&run.world.db, |rows| count(rows, CUT, 2) == 1).await?;
    drop(ticker);
    let seed = spans(&run, "seed");
    let (r1_spans, r2_spans) = (spans(&run, "R1"), spans(&run, "R2"));
    run.app.stop().await?;

    let seed_ticks = seed.first().map_or(0, |s| s.0);
    let a_ticks = a_walked.tick - a_walk.tick;
    println!(
        "seed: hub's hood read whole, {} nodes, {seed_ticks} ticks",
        hub["nodes"].as_array().map_or(0, Vec::len)
    );
    println!(
        "A: {a_ticks} ticks; B: {b_walks} walks while A's had not returned, {inside} of them \
         wholly inside A's, median {} ticks",
        median(b_spans.iter().map(|s| s.0).collect())
    );
    let before = r1.iter().take_while(|(had, _)| *had).count();
    println!(
        "fold: R1 {} walks, {before} with s00000 then {} without, answers of {:?} nodes; \
         median {} ticks, longest {} ticks",
        r1.len(),
        r1.len() - before,
        r1.iter()
            .map(|(_, n)| *n)
            .collect::<std::collections::BTreeSet<_>>(),
        median(r1_spans.iter().map(|s| s.0).collect()),
        r1_spans.iter().map(|s| s.0).max().unwrap_or(0)
    );
    println!(
        "fold: R2 (another hood) {r2_walks} walks, median {} ticks, longest {} ticks",
        median(r2_spans.iter().map(|s| s.0).collect()),
        r2_spans.iter().map(|s| s.0).max().unwrap_or(0)
    );

    assert_eq!(a, hub);
    assert!(inside >= 1, "no walk of B ran wholly inside A's");
    // The fact's one check: R1 saw the hood before the fold or after it, and nothing between.
    assert!(r1[before..].iter().all(|(had, _)| !had));
    // Before: every spoke and m. After: hub->s00000 has ended, and m was reached only through it.
    assert!(
        r1.iter()
            .all(|(had, n)| *n == if *had { SPOKES + 1 } else { SPOKES - 1 })
    );
    Ok(())
}

// c9. The first walk of a node over given relations reads the store and is kept as a hood rooted
// at that node; a later walk of the same node and relations reads no store.
// Scenario: no hood warm; the app walks a node; an unreported row is written; the app walks the
// node again with the same relations; the second walk equals the first.
// Predicted: the first walk of a gives b and c; hush writes a->z, unreported; the second walk
// equals the first, without z, which the store holds. Beyond the scenario, and more directly:
// with the one store pointed at a file that does not exist, a third walk equals the first and
// the file is still missing, so the walk opened no store.
#[tokio::test(start_paused = true)]
async fn c9_the_first_walk_reads_the_store_and_a_later_one_of_the_same_node_does_not() -> Result<()>
{
    let _one = one_at_a_time().await;
    let run = start(SETTINGS, "c9", &[], &[], common::queue(), &[])?;
    let db = run.world.db.clone();
    run.shared.ontology.put(&[("a", "b"), ("b", "c")])?;

    let first = run.walk("a", 3).await?;
    run.quietly(&[("a", "z")]).await?;
    let second = run.walk("a", 3).await?;
    let fresh = cold("a", 3)?;
    let missing = db.parent().ok_or("no folder")?.join("no-store.db");
    let decoy = redirect(&missing);
    let third = run.walk("a", 3).await?;
    let opened = missing.exists();
    drop(decoy);
    drop(redirect(&db));
    run.app.stop().await?;
    println!("first {first}\nsecond {second}\nno hood warm {fresh}\nthird, no store {third}");

    assert_eq!(nodes(&first)?, ns(&[("b", 1), ("c", 2)]));
    assert_eq!(second, first);
    assert_eq!(nodes(&fresh)?, ns(&[("b", 1), ("z", 1), ("c", 2)]));
    assert_eq!(third, first);
    assert!(!opened);
    Ok(())
}

// c10. The decay time is the one rannoch-graph's section of the settings file gives, and 30
// seconds when it gives none.
// Scenario: settings giving 5 s, and settings giving none; a hood warmed under each and left
// unwalked; the first is released after 5 s and the second after 30.
// This half: these settings give no `[graph]` section. The other half, 5 s, is
// `fr127_c10_decay_5s.rs`: settings load once a process, so it is a binary of its own.
// Predicted: hoods from d1 and e1 warmed at one moment, then d1->d9 and e1->e9 written,
// unreported. At 29.999 s the walk of d1 gives d2 alone; at 30 s the walk of e1 gives e2 and
// e9, released, and d1's, walked a millisecond before, still d2 alone.
#[tokio::test(start_paused = true)]
async fn c10_the_decay_time_is_30_seconds_when_the_settings_give_none() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = start(SETTINGS, "c10", &[], &[], common::queue(), &[])?;
    let [warm, released, still] = fr127::released_after(&run, 30_000).await?;
    run.app.stop().await?;

    assert_eq!(warm, ns(&[("d2", 1)]));
    assert_eq!(released, ns(&[("e2", 1), ("e9", 1)]));
    assert_eq!(still, ns(&[("d2", 1)]));
    Ok(())
}

// ---- the soaks ----

/// d1, then d2, then d3, which never works.
const DOOMED: &str = r#"{ "name": "doomed", "steps": [
  { "do": "d1", "next": "d2" }, { "do": "d2", "next": "d3" }, { "do": "d3" } ] }"#;

/// Soak 1's `ty`s, on the default lane, one worker: add, flaky, d1, d2, d3, untake.
const SOAK1: [u16; 6] = [40, 41, 42, 43, 44, 45];

/// Soak 2's `ty`s, on the lane `writers`, four workers.
const SOAK2: [u16; 6] = [50, 51, 52, 53, 54, 55];

const NODES: u64 = 200;
const ROOTS: usize = 20;
const EVENTS: usize = 2_000;
const WINDOW: usize = 100;

/// A seeded generator: no real randomness.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn node(&mut self) -> String {
        format!("n{:03}", self.below(NODES))
    }

    /// A link between two nodes that are not one.
    fn link(&mut self) -> (String, String) {
        loop {
            let (from, to) = (self.node(), self.node());
            if from != to {
                return (from, to);
            }
        }
    }

    /// One new link at 1, kept in `written`.
    fn fresh(&mut self, written: &mut Vec<(String, String)>) -> Link {
        let (from, to) = self.link();
        written.push((from.clone(), to.clone()));
        Link(from, to, 1)
    }
}

/// What a soak found.
#[derive(Debug, Default)]
struct Soaked {
    sent: BTreeMap<&'static str, usize>,
    checkpoints: usize,
    comparisons: usize,
    differences: Vec<String>,
    scores: usize,
    score_differences: Vec<String>,
    /// Hoods whose warm walk changed between checkpoints at least once: a fold changed them.
    changed: usize,
    /// Hoods that held, inside their last hop at a window's start, a node a write in that
    /// window reported: a fold touched them, as far as the test can see from outside.
    touched: usize,
    /// Nodes reported to the base, one per row written.
    reported: usize,
    longest_unwalked_ms: i64,
    /// Hoods whose warm walk did not see a row written from their root at the end, unreported,
    /// which a walk with no hood warm saw: hoods still warm, never released.
    canaries_unseen: usize,
    /// The most ups and downs that ran at once, and how many started while another ran.
    most_at_once: usize,
    started_beside_another: usize,
    rows: i64,
    clock_s: i64,
}

/// A soak on the processors at `tys`: a graph of 200 nodes and 300 links, 20 hoods warmed from
/// n000, n010, .. n190 to 3 hops, then 2,000 events from the generator, 100 a window. Each
/// window, once the queue is idle, each warm walk is compared with the walk made with no hood
/// warm, and `learned` on 10 links with a plain SQL sum.
async fn soak(name: &str, tys: [u16; 6]) -> Result<Soaked> {
    let [add, flaky, d1, d2, d3, untake] = tys;
    let steps = [
        ("add", add, Mode::Works),
        ("flaky", flaky, Mode::FailsFirst),
        ("d1", d1, Mode::Works),
        ("d2", d2, Mode::Works),
        ("d3", d3, Mode::FailsAlways),
        ("untake", untake, Mode::Untake),
    ];
    let run = start(
        SETTINGS,
        name,
        &[("doomed.json", DOOMED)],
        &steps,
        common::queue(),
        &[],
    )?;
    let ontology = &run.shared.ontology;
    let began = micros();
    let conn = connect(&run.world.db)?;
    let mut lcg = Lcg(0x0127_5eed_0000_0001);
    let mut written: Vec<(String, String)> = (0..300).map(|_| lcg.link()).collect();
    ontology.put(&written)?;
    let roots: Vec<String> = (0..ROOTS).map(|i| format!("n{:03}", i * 10)).collect();
    let mut last = Vec::new();
    for root in &roots {
        let warm = run.walk(root, 3).await?;
        assert_eq!(warm, cold(root, 3)?);
        last.push(warm);
    }

    let mut s = Soaked::default();
    let (mut changed, mut touched) = ([false; ROOTS], [false; ROOTS]);
    let (mut tag, mut since) = (0_u64, String::new());
    let (mut available, mut untaken) = (Vec::<u64>::new(), HashSet::<u64>::new());
    for _ in 0..EVENTS / WINDOW {
        let inside: Vec<HashSet<String>> = last
            .iter()
            .zip(&roots)
            .map(|(walk, root)| {
                let held = nodes(walk)?.into_iter().filter(|(_, hops)| *hops < 3);
                let mut held: HashSet<String> = held.map(|(id, _)| id).collect();
                held.insert(root.clone());
                Ok(held)
            })
            .collect::<Result<_>>()?;
        for _ in 0..WINDOW {
            let kind = lcg.below(100);
            if kind >= 65 && !available.is_empty() {
                let at = usize::try_from(lcg.below(u64::try_from(available.len())?))?;
                let target = available.swap_remove(at);
                untaken.insert(target);
                let payload = Work {
                    tag: target,
                    ..Work::default()
                };
                run.send(untake, &payload)?;
                *s.sent.entry("untake").or_default() += 1;
                continue;
            }
            tag += 1;
            let (ty, name, payload) = if (40..55).contains(&kind) {
                let n = 1 + lcg.below(2);
                let links: Vec<Link> = (0..n).map(|_| lcg.fresh(&mut written)).collect();
                let links = BTreeMap::from([("flaky".to_owned(), links)]);
                (flaky, "flaky", Work { tag, links })
            } else if (55..65).contains(&kind) {
                let mut links = BTreeMap::new();
                for step in ["d1", "d2", "d3"] {
                    links.insert(step.to_owned(), vec![lcg.fresh(&mut written)]);
                }
                (d1, "doomed", Work { tag: 0, links })
            } else {
                let n = 1 + lcg.below(2);
                let links: Vec<Link> = (0..n).map(|_| lcg.fresh(&mut written)).collect();
                let links = BTreeMap::from([("add".to_owned(), links)]);
                (add, "add", Work { tag, links })
            };
            run.send(ty, &payload)?;
            *s.sent.entry(name).or_default() += 1;
        }
        idle(&conn, &mut since).await?;
        s.checkpoints += 1;

        let reported = ontology.reported();
        s.reported += reported.len();
        for (i, held) in inside.iter().enumerate() {
            touched[i] |= reported.iter().any(|node| held.contains(node));
        }
        for (i, root) in roots.iter().enumerate() {
            let (warm, fresh) = both(&run, root).await?;
            s.comparisons += 1;
            if warm != fresh {
                s.differences.push(format!(
                    "checkpoint {} {root}: warm {warm} cold {fresh}",
                    s.checkpoints
                ));
            }
            changed[i] |= warm != last[i];
            last[i] = warm;
        }
        for _ in 0..10 {
            let at = usize::try_from(lcg.below(u64::try_from(written.len())?))?;
            let (from, to) = &written[at];
            let (score, sum) = (learned(&run.hoods, from, to)?, ontology.between(from, to)?);
            s.scores += 1;
            if score != sum {
                s.score_differences.push(format!(
                    "checkpoint {} {from}-{to}: learned {score}, sum {sum}",
                    s.checkpoints
                ));
            }
        }
        available = {
            let done = fr127::lock(&run.shared.done);
            done.keys()
                .filter(|t| !untaken.contains(t))
                .copied()
                .collect()
        };
        available.sort_unstable();
    }

    // The end: a row from each root, unreported. A hood still warm does not see it.
    for root in &roots {
        ontology.put(&[(root.as_str(), "zz-canary")])?;
    }
    for root in &roots {
        let (warm, fresh) = both(&run, root).await?;
        if !reaches(&warm, "zz-canary") && reaches(&fresh, "zz-canary") {
            s.canaries_unseen += 1;
        }
    }
    s.longest_unwalked_ms = roots
        .iter()
        .map(|root| longest_unwalked(&run, root))
        .max()
        .unwrap_or(0);
    s.changed = changed.iter().filter(|c| **c).count();
    s.touched = touched.iter().filter(|t| **t).count();
    s.most_at_once = run.shared.most_at_once.load(Ordering::SeqCst);
    s.started_beside_another = run.shared.started_beside_another.load(Ordering::SeqCst);
    s.rows = conn.query_row("SELECT count(*) FROM _events", [], |r| r.get(0))?;
    s.clock_s = (micros() - began) / 1_000_000;
    run.app.stop().await?;
    Ok(s)
}

/// What every soak must show.
fn soaked(s: &Soaked) {
    println!("{s:#?}");
    assert_eq!(s.sent.values().sum::<usize>(), EVENTS);
    assert!(s.differences.is_empty(), "{:#?}", s.differences);
    assert!(s.score_differences.is_empty(), "{:#?}", s.score_differences);
    // No hood went unwalked for its decay time, so none was released and read again fresh.
    assert!(s.longest_unwalked_ms < 30_000);
    assert_eq!(s.canaries_unseen, ROOTS);
}

// Soak 1, one worker. A graph of 200 nodes and 300 links; 20 hoods warmed from different roots
// to three hops over `links`; then 2,000 events from a seeded generator, 100 a window: add (1 or
// 2 links, 40%), flaky (fails its first attempt after writing, works on retry, 15%), doomed (d1,
// d2, d3, whose d3 never works, so the walk back takes all three back, 10%), and untake (takes
// back the links of an earlier add or flaky, 35%, an add while none is left). Every 100 events,
// once the queue is idle, each of the 20 warm walks is compared with a cold walk, and `learned`
// on 10 links with a plain SQL sum.
// Predicted: zero differences at every checkpoint, of walks and of scores; every hood touched
// by a fold, and most changed by one; no hood unwalked for 30 s; every hood still warm at the
// end. The default lane runs one event at a time; retries run on the scheduled lane, so one
// retry can run beside one event.
#[tokio::test(start_paused = true)]
async fn soak1_one_worker_warm_walks_equal_cold_ones() -> Result<()> {
    let _one = one_at_a_time().await;
    soaked(&soak("soak1", SOAK1).await?);
    Ok(())
}

// Soak 2, a lane of four workers: soak 1, with the writing steps' `ty`s on the lane `writers`,
// `workers = 4`, so folds from several runs arrive while others run.
// Predicted: as soak 1.
#[tokio::test(start_paused = true)]
async fn soak2_four_workers_warm_walks_equal_cold_ones() -> Result<()> {
    let _one = one_at_a_time().await;
    let s = soak("soak2", SOAK2).await?;
    soaked(&s);
    // The lane ran its steps side by side, so folds arrived while other runs ran.
    assert!(s.most_at_once > 1 && s.started_beside_another > 0);
    Ok(())
}
