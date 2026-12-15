//! FR-RANNOCH-154's scenarios, `tests/features/fr_rannoch_154.feature`, through the real queue:
//! processors registered with rannoch-processor and wired by rannoch-flow write the app's ontology
//! and report what they wrote with `rannoch_processor::wrote`, and the base folds it into the
//! registry's hoods when each up and each down returns. The toy's cases (rannoch branch
//! `toys/proofs` at f21278f, `tests/fr127_through_queue.rs`) on the built base.
//!
//! These settings give rannoch-graph no section, so the decay time is the default, 30 seconds.
//! The decay scenario's half under settings that give 5 seconds is `fr_rannoch_154_decay.rs`, a
//! binary of its own, since the settings load once a process.
//!
//! rannoch-graph reads the process's one store, which each app's start makes its own, so the
//! tests take turns.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use common::{
    BOOM, FLOP, KEEP, Mode, Nodes, P1, P2, STUB, advance_to, cold, count, is_down, micros, nodes,
    ns, one_at_a_time, queue, reaches, redirect, rows, settle, slow, start, statuses, until, work,
};
use serde_json::Value;

/// This binary's settings: no `[graph]` section.
const SETTINGS: &str = "";

/// p1, then p2.
const PAIR: &str =
    r#"{ "name": "pair", "steps": [ { "do": "p1", "next": "p2" }, { "do": "p2" } ] }"#;

/// Asserts a warm walk equals the walk made with no hood warm at the same moment, and that it
/// gives `want`.
fn equal(pair: &(Value, Value), want: &[(&str, i64)]) -> common::Result<()> {
    assert_eq!(pair.0, pair.1);
    assert_eq!(nodes(&pair.0)?, ns(want));
    Ok(())
}

/// Scenario: Every walk is warm (01a276bc-bf04-70a0-bca4-a6d344e2f4a1). The toy's c1.
#[tokio::test(start_paused = true)]
async fn every_walk_is_warm() -> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given an app whose tables hold rows, with no hood warm
    let run = start(SETTINGS, "every-walk", &[], &[], queue(), &[])?;
    run.ontology.put(&[("a", "b"), ("b", "c")])?;

    // When the app walks a node
    let first = run.walk("a", 3)?;

    // Then the walk is kept as a hood without the app asking for one: with `links` dropped, the
    // store answers no walk over it, and the app's walk still gives what the first gave
    run.ontology.drop_links()?;
    let store = cold("a", 3).map_err(|e| e.to_string());
    let second = run.walk("a", 3)?;
    run.stop().await?;
    println!("first {first}\nthe store with no hood: {store:?}\nsecond {second}");
    assert_eq!(nodes(&first)?, ns(&[("b", 1), ("c", 2)]));
    assert!(store.is_err_and(|e| e.contains("no such table")));
    assert_eq!(second, first);
    Ok(())
}

/// Scenario: A walk from inside a warm hood reads the hood
/// (01a276bc-bf04-70a0-bca4-a6e46b7dfe7c). The toy's c2.
#[tokio::test(start_paused = true)]
async fn a_walk_from_inside_a_warm_hood_reads_the_hood() -> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given a hood warm from a walk of a node to three hops
    let run = start(SETTINGS, "inside", &[], &[], queue(), &[])?;
    run.ontology.put(&[("a", "b"), ("b", "c"), ("c", "d")])?;
    let warm = run.walk("a", 3)?;

    // When the ontology writes a row to one of its tables and does not report it, and the app
    // then walks a node the hood holds at one hop, over the same relations, to two hops
    run.quietly(&[("b", "x")]).await?;
    let inner = run.walk("b", 2)?;
    let fresh = cold("b", 2)?;
    run.stop().await?;
    println!("warm {warm}\nfrom b, 2 hops: {inner}\nno hood warm: {fresh}");

    // Then the walk gives what that node reached before the row was written
    assert_eq!(nodes(&warm)?, ns(&[("b", 1), ("c", 2), ("d", 3)]));
    assert_eq!(nodes(&inner)?, ns(&[("c", 1), ("d", 2)]));
    assert_eq!(nodes(&fresh)?, ns(&[("c", 1), ("x", 1), ("d", 2)]));
    Ok(())
}

/// Scenario: An idle hood is released (01a276bc-bf04-70a0-bca4-a6fb8eebb870). The toy's c3.
#[tokio::test(start_paused = true)]
async fn an_idle_hood_is_released() -> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given a warm hood, a decay time of 30 seconds, and a row then written to its table and not
    // reported
    let run = start(SETTINGS, "idle", &[], &[], queue(), &[])?;
    run.ontology.put(&[("a", "b")])?;
    let warmed = micros();
    let warm = run.walk("a", 3)?;
    run.quietly(&[("a", "z")]).await?;

    // When 31 seconds pass with no walk of it, and the app walks its node again
    advance_to(warmed + 31_000_000).await?;
    let after = run.walk("a", 3)?;
    let walks = run.walks_of("a");
    run.stop().await?;
    println!("warm {warm}\n31 s later {after}");

    // Then the walk holds the row that was not reported
    assert_eq!(nodes(&warm)?, ns(&[("b", 1)]));
    assert_eq!(walks, [warmed, warmed + 31_000_000]);
    assert_eq!(nodes(&after)?, ns(&[("b", 1), ("z", 1)]));
    Ok(())
}

/// Scenario: Each walk of a hood resets its decay (01a276bc-bf04-70a0-bca4-a704496fcfa9), and
/// the criterion's "a fold does not". The toy's c4.
#[tokio::test(start_paused = true)]
async fn each_walk_of_a_hood_resets_its_decay() -> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given a warm hood, a decay time of 30 seconds, and a row then written to its table and not
    // reported
    let steps = [("keep", KEEP, Mode::Works)];
    let run = start(SETTINGS, "reset", &[], &steps, queue(), &[])?;
    run.ontology.put(&[("a", "b"), ("b", "c")])?;
    let warmed = micros();
    let warm = run.walk("a", 3)?;
    run.quietly(&[("b", "y")]).await?;

    // When the app walks its node after 29 seconds, and again after 29 more
    advance_to(warmed + 29_000_000).await?;
    let at_29 = run.walk("a", 3)?;
    advance_to(warmed + 58_000_000).await?;
    let at_58 = run.walk("a", 3)?;

    // And a fold: at 78 s keep writes a->w and reports it, and the app walks at 88 s
    advance_to(warmed + 78_000_000).await?;
    run.send(KEEP, &work("keep", &[("a", "w", 1)]))?;
    settle(&run.db, |rows| count(rows, KEEP, 2) == 1).await?;
    let folded = micros();
    advance_to(warmed + 88_000_000).await?;
    let at_88 = run.walk("a", 3)?;
    let walks = run.walks_of("a");
    run.stop().await?;
    println!(
        "warm {warm}\nat 29 s {at_29}\nat 58 s {at_58}\nfolded by {} ms\nat 88 s {at_88}",
        (folded - warmed) / 1_000
    );

    // Then neither walk holds the row that was not reported
    let held = ns(&[("b", 1), ("c", 2)]);
    assert_eq!(nodes(&warm)?, held);
    let at = |s: i64| warmed + s * 1_000_000;
    assert_eq!(walks, [warmed, at(29), at(58), at(88)]);
    assert_eq!(nodes(&at_29)?, held);
    assert_eq!(nodes(&at_58)?, held);
    // And the fold did not reset it: 30 s after the last walk it was released, and the walk at
    // 88 s read the store, the row not reported among it
    assert!(folded < at(88));
    let all = ns(&[("b", 1), ("w", 1), ("c", 2), ("y", 2)]);
    assert_eq!(nodes(&at_88)?, all);
    Ok(())
}

/// Scenario: A processor's write that touches a warm hood is folded in
/// (01a276bc-bf04-70a0-bca4-a715dd8f16ca). The toy's c5, its three points.
#[tokio::test(start_paused = true)]
async fn a_processors_write_that_touches_a_warm_hood_is_folded_in() -> common::Result<()> {
    let _one = one_at_a_time().await;
    let steps = [
        ("keep", KEEP, Mode::Works),
        ("p1", P1, Mode::Works),
        ("p2", P2, Mode::FailsAlways),
        ("flop", FLOP, Mode::FailsFirst),
    ];
    // Given a warm hood
    let run = start(
        SETTINGS,
        "folded",
        &[("pair.json", PAIR)],
        &steps,
        slow(),
        &[],
    )?;
    let db = run.db.clone();
    run.ontology.put(&[("a", "b"), ("a", "q")])?;
    let warm = run.walk("a", 3)?;

    // When one step's up writes a link from a node inside the hood
    run.send(KEEP, &work("keep", &[("a", "c", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 1).await?;
    let one = run.both("a")?;

    // And another step's down takes back a link inside it: p1 writes c->d, p2 fails every
    // attempt, and the take-back runs p1's down
    run.send(P1, &work("p1", &[("c", "d", 1)]))?;
    until(&db, |rows| count(rows, P1, 2) == 1).await?;
    let p1_up = run.both("a")?;
    settle(&db, |rows| {
        rows.iter()
            .any(|r| is_down(r) && r.ty == P1 && !statuses(rows, r.id).is_empty())
    })
    .await?;
    let two = run.both("a")?;

    // And a third step's up writes a link and then fails
    run.send(FLOP, &work("flop", &[("b", "e", 1)]))?;
    until(&db, |rows| count(rows, FLOP, -1) == 1).await?;
    let three = run.both("a")?;
    settle(&db, |rows| count(rows, FLOP, 2) == 1).await?;
    let gap = run.longest_unwalked("a");
    run.stop().await?;
    println!("warmed {warm}");
    for (name, (warm, fresh)) in [
        ("keep's up", &one),
        ("p1's up", &p1_up),
        ("p1's down", &two),
        ("flop's up, -1", &three),
    ] {
        println!("{name}: warm {warm}\n{name}: cold {fresh}");
    }
    println!("longest the hood went unwalked: {gap} ms");

    // Then after each of the three, the next walk of the hood's node equals a walk made with no
    // hood warm. The hood was walked well inside its decay time, so none was read again whole.
    assert!(gap < 30_000);
    assert_eq!(nodes(&warm)?, ns(&[("b", 1), ("q", 1)]));
    equal(&one, &[("b", 1), ("c", 1), ("q", 1)])?;
    equal(&p1_up, &[("b", 1), ("c", 1), ("q", 1), ("d", 2)])?;
    equal(&two, &[("b", 1), ("c", 1), ("q", 1)])?;
    equal(&three, &[("b", 1), ("c", 1), ("q", 1), ("e", 2)])?;
    Ok(())
}

/// Scenario: A write that touches no hood changes none (01a276bc-bf04-70a0-bca4-a72c0895ab43),
/// and the criterion's half with no scenario, with no hood warm nothing is read, with its
/// control. The toy's c7.
///
/// How the second half is shown: `Store::new` sets the one store the fold opens. It is pointed
/// at a file that does not exist, which opening it would make, so a file still missing after
/// the step's 2 means the fold opened no store. The control, one hood warm and touched, makes
/// it. Each check runs before the decoy store's checkpointer, which opens its file a second after
/// the store is made, could.
#[tokio::test(start_paused = true)]
async fn a_write_that_touches_no_hood_changes_none() -> common::Result<()> {
    let _one = one_at_a_time().await;
    let steps = [("keep", KEEP, Mode::Works)];
    let run = start(SETTINGS, "no-hood", &[], &steps, queue(), &[])?;
    let db = run.db.clone();
    let dir = db.parent().ok_or("no folder")?.to_owned();
    run.ontology.put(&[("a", "b")])?;

    // With no hood warm, a step writes a->c and reports it
    let missing = dir.join("no-hood.db");
    let from = micros();
    let decoy = redirect(&missing);
    run.send(KEEP, &work("keep", &[("a", "c", 1)]))?;
    until(&db, |rows| count(rows, KEEP, 2) == 1).await?;
    let no_hood_made_file = missing.exists();
    let took = micros() - from;
    drop(decoy);
    drop(redirect(&db));

    // Given a warm hood, and a row then written to its table and not reported
    let before = run.walk("a", 3)?;
    run.quietly(&[("a", "z")]).await?;

    // When a step's up writes, and reports, a row from a node the hood does not hold
    run.send(KEEP, &work("keep", &[("x", "y", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 2).await?;
    let after = run.walk("a", 3)?;
    let (cold_a, cold_x) = (cold("a", 3)?, cold("x", 3)?);

    // The control: one hood warm, and touched
    let touched = dir.join("hood-warm.db");
    let from = micros();
    let decoy = redirect(&touched);
    run.send(KEEP, &work("keep", &[("a", "d", 1)]))?;
    until(&db, |rows| count(rows, KEEP, 2) == 3).await?;
    let control_made_file = touched.exists();
    let took_control = micros() - from;
    drop(decoy);
    drop(redirect(&db));
    let reread = run.walk("a", 3)?;
    run.stop().await?;
    println!(
        "no hood warm: the store file made: {no_hood_made_file}, {} ms",
        took / 1_000
    );
    println!("before {before}\nafter {after}\ncold a {cold_a}\ncold x {cold_x}");
    println!(
        "one hood warm: the store file made: {control_made_file}, {} ms; next walk {reread}",
        took_control / 1_000
    );

    // With no hood warm, nothing was read
    assert!(took < 1_000_000 && took_control < 1_000_000);
    assert!(!no_hood_made_file);
    // Then the next walk of the hood's node gives what it gave before both rows
    assert_eq!(nodes(&before)?, ns(&[("b", 1), ("c", 1)]));
    assert_eq!(after, before);
    assert_eq!(nodes(&cold_a)?, ns(&[("b", 1), ("c", 1), ("z", 1)]));
    assert_eq!(nodes(&cold_x)?, ns(&[("y", 1)]));
    // The control: the fold opened the decoy, could not read `links` there and dropped the
    // hood, so the next walk read the store
    assert!(control_made_file);
    let all = ns(&[("b", 1), ("c", 1), ("d", 1), ("z", 1)]);
    assert_eq!(nodes(&reread)?, all);
    Ok(())
}

/// c8's big hood: hub has this many spokes.
const SPOKES: usize = 20_000;

/// Who marked, what, and its place in the order of every mark.
type Marks = Arc<Mutex<Vec<(&'static str, &'static str, u64)>>>;

/// Scenario: Readers of a warm hood do not wait on each other
/// (01a276bc-bf04-70a0-bca4-a731ea4dd0f0). The toy's c8, its scenario.
///
/// The hood is hub's to 2 hops: 20,000 spokes, and s00000->m. Caller A walks it whole, which
/// builds an answer of 20,001 nodes while it reads the hood; while A's walk has not returned,
/// caller B walks s00000 to 1 hop, again and again, which the same hood answers. Each caller
/// marks, in one order, when each of its walks starts and when it has returned.
#[tokio::test(start_paused = true)]
async fn readers_of_a_warm_hood_do_not_wait_on_each_other() -> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given a warm hood
    let run = start(SETTINGS, "readers", &[], &[], queue(), &[])?;
    let mut links: Vec<(String, String)> = (0..SPOKES)
        .map(|i| ("hub".to_owned(), format!("s{i:05}")))
        .collect();
    links.push(("s00000".to_owned(), "m".to_owned()));
    run.ontology.put(&links)?;
    let big = 100_000;
    let hub = run.walk_capped("hub", 2, big)?;

    // And a walk of it by one caller that has not returned
    let order = Arc::new(AtomicU64::new(0));
    let marks: Marks = Arc::default();
    let walker = |who: &'static str, node: &'static str, hops: i64, cap: u64| {
        let (hoods, order, marks) = (run.hoods.clone(), Arc::clone(&order), Arc::clone(&marks));
        move || {
            let mark = |what| {
                let at = order.fetch_add(1, Ordering::SeqCst);
                common::lock(&marks).push((who, what, at));
            };
            mark("walk");
            let walked = hoods.walk_from(&common::options(hops, cap), node);
            mark("walked");
            walked
        }
    };
    let first = |who: &str, what: &str| {
        let marks = common::lock(&marks);
        marks
            .iter()
            .find(|m| m.0 == who && m.1 == what)
            .map(|m| m.2)
    };
    let a = tokio::task::spawn_blocking(walker("A", "hub", 2, big));
    while first("A", "walk").is_none() {
        tokio::task::yield_now().await;
    }

    // When a second caller walks it
    let mut b_walks = 0;
    while first("A", "walked").is_none() && b_walks < 1_000_000 {
        let b = tokio::task::spawn_blocking(walker("B", "s00000", 1, common::CAP)).await??;
        assert_eq!(nodes(&b)?, ns(&[("m", 1)]));
        b_walks += 1;
    }
    let a = a.await??;
    run.stop().await?;

    // Then the second caller has its answer before the first returns
    let (a_walk, a_walked) = (first("A", "walk"), first("A", "walked"));
    let (a_walk, a_walked) = (a_walk.ok_or("no A")?, a_walked.ok_or("no A")?);
    let b_marks: Vec<u64> = common::lock(&marks)
        .iter()
        .filter(|m| m.0 == "B")
        .map(|m| m.2)
        .collect();
    let inside = b_marks
        .chunks(2)
        .filter(|w| w.len() == 2 && w[0] > a_walk && w[1] < a_walked)
        .count();
    println!(
        "A's walk gave {} nodes; B walked {b_walks} times while A's had not returned, {inside} \
         of them wholly inside A's",
        nodes(&a)?.len()
    );
    assert_eq!(a, hub);
    assert!(inside >= 1, "no walk of B ran wholly inside A's");
    Ok(())
}

/// Scenario: The first walk reads the store and later ones do not
/// (01a276bc-bf04-70a0-bca4-a7498d553157). The toy's c9.
#[tokio::test(start_paused = true)]
async fn the_first_walk_reads_the_store_and_later_ones_do_not() -> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given an app whose tables hold rows, with no hood warm
    let run = start(SETTINGS, "first-walk", &[], &[], queue(), &[])?;
    let db = run.db.clone();
    run.ontology.put(&[("a", "b"), ("b", "c")])?;

    // When the app walks a node, a row is then written to the table and not reported, and the
    // app walks the node again with the same relations
    let first = run.walk("a", 3)?;
    run.quietly(&[("a", "z")]).await?;
    let second = run.walk("a", 3)?;
    let fresh = cold("a", 3)?;
    // And again with the one store pointed at a file that does not exist
    let missing = db.parent().ok_or("no folder")?.join("no-store.db");
    let decoy = redirect(&missing);
    let third = run.walk("a", 3)?;
    let opened = missing.exists();
    drop(decoy);
    drop(redirect(&db));
    run.stop().await?;
    println!("first {first}\nsecond {second}\nno hood warm {fresh}\nthird, no store {third}");

    // Then the second walk equals the first, and the third read no store
    assert_eq!(nodes(&first)?, ns(&[("b", 1), ("c", 2)]));
    assert_eq!(second, first);
    assert_eq!(nodes(&fresh)?, ns(&[("b", 1), ("z", 1), ("c", 2)]));
    assert_eq!(third, first);
    assert!(!opened);
    Ok(())
}

/// Scenario: The decay time comes from the settings file (01a276bc-bf04-70a0-bca4-a7525ca3392a),
/// the half whose settings give none. The toy's c10.
#[tokio::test(start_paused = true)]
async fn the_decay_time_comes_from_the_settings_file_30_seconds_when_they_give_none()
-> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given settings that give none
    let run = start(SETTINGS, "decay-30s", &[], &[], queue(), &[])?;

    // When a hood is warmed under them and left unwalked
    let [warm, released, still] = common::released_after(&run, 30_000).await?;
    run.stop().await?;

    // Then it is released after 30 seconds
    let held: Nodes = ns(&[("d2", 1)]);
    assert_eq!(warm, held);
    assert_eq!(released, ns(&[("e2", 1), ("e9", 1)]));
    assert_eq!(still, held);
    Ok(())
}

/// Scenario: A step's result is never ahead of the hood (01a276bc-bf04-70a0-bca4-a76c45de45c2),
/// and a run that panics: the toy's c6. The reader is the probe in the app's append: once a batch
/// holding the status has committed, and before the append returns, it walks from a through the
/// app's hoods.
#[tokio::test(start_paused = true)]
async fn a_steps_result_is_never_ahead_of_the_hood() -> common::Result<()> {
    let _one = one_at_a_time().await;
    let steps = [
        ("keep", KEEP, Mode::Works),
        ("flop", FLOP, Mode::FailsFirst),
        ("boom", BOOM, Mode::Panics),
    ];
    let watch = [(KEEP, 2), (FLOP, -1), (BOOM, -1)];
    // Given a warm hood and a step whose up writes a link from a node inside it
    let run = start(SETTINGS, "ahead", &[], &steps, slow(), &watch)?;
    let db = run.db.clone();
    run.ontology.put(&[("a", "b")])?;
    let warm = run.walk("a", 3)?;

    // When a reader walks the hood's node at the moment the step's 2 is in the record
    run.send(KEEP, &work("keep", &[("a", "c", 1)]))?;
    settle(&db, |rows| count(rows, KEEP, 2) == 1).await?;
    // And in a second case its -1
    run.send(FLOP, &work("flop", &[("a", "d", 1)]))?;
    until(&db, |rows| count(rows, FLOP, -1) == 1).await?;
    settle(&db, |rows| count(rows, FLOP, 2) == 1).await?;
    // And a run that panics: its -1 is the queue's
    run.send(BOOM, &work("boom", &[("a", "e", 1)]))?;
    settle(&db, |rows| count(rows, BOOM, -1) == 1).await?;
    let after_boom = run.both("a")?;
    let (at_2, at_minus_1, at_panic) = (
        run.seen_at(KEEP, 2),
        run.seen_at(FLOP, -1),
        run.seen_at(BOOM, -1),
    );
    let why = rows(&db)?
        .into_iter()
        .find(|r| r.ty == BOOM && r.status == -1)
        .map(|r| r.data);
    run.stop().await?;
    println!("warm {warm}\nat keep's 2 {at_2:?}\nat flop's -1 {at_minus_1:?}");
    println!(
        "at boom's -1 ({why:?}) {at_panic:?}\nafter: warm {}\n       cold {}",
        after_boom.0, after_boom.1
    );

    // Then the walk holds the step's link
    assert_eq!(nodes(&warm)?, ns(&[("b", 1)]));
    let seen = |walks: &[Result<Value, String>]| -> common::Result<Nodes> {
        let first = walks.first().ok_or("the probe did not read")?;
        nodes(first.as_ref().map_err(Clone::clone)?)
    };
    assert_eq!(seen(&at_2)?, ns(&[("b", 1), ("c", 1)]));
    assert_eq!(seen(&at_minus_1)?, ns(&[("b", 1), ("c", 1), ("d", 1)]));
    // And the base folds what a panicking up wrote before the panic reaches the queue, so the -1
    // the queue sends for it comes with the fold done
    let panicked = |w: &Value| {
        w.as_str()
            .is_some_and(|w| w.starts_with("the run panicked"))
    };
    assert!(why.as_ref().is_some_and(panicked));
    let all = ns(&[("b", 1), ("c", 1), ("d", 1), ("e", 1)]);
    assert_eq!(seen(&at_panic)?, all);
    assert!(reaches(&after_boom.0, "e") && reaches(&after_boom.1, "e"));
    Ok(())
}

/// Scenario: What a run wrote before it panicked is folded in
/// (01a276bc-bf04-70a0-bca4-a715dd8f16ca). The toy's c5, the panic.
#[tokio::test(start_paused = true)]
async fn what_a_run_wrote_before_it_panicked_is_folded_in() -> common::Result<()> {
    let _one = one_at_a_time().await;
    let steps = [
        ("boom", BOOM, Mode::Panics),
        ("stub", STUB, Mode::DownPanics),
    ];
    // Given a warm hood
    let run = start(SETTINGS, "panicked", &[], &steps, slow(), &[])?;
    let db = run.db.clone();
    run.ontology.put(&[("a", "b"), ("a", "q")])?;
    let warm = run.walk("a", 3)?;

    // When one step's up writes a link from a node inside the hood and then panics
    run.send(BOOM, &work("boom", &[("b", "e", 1)]))?;
    settle(&db, |rows| count(rows, BOOM, -1) == 1).await?;
    let boom = run.both("a")?;

    // And another step's down takes back a link inside it and then panics: stub's up writes q->f
    // and fails, and its retry's down takes q->f back and panics
    run.send(STUB, &work("stub", &[("q", "f", 1)]))?;
    until(&db, |rows| count(rows, STUB, -1) == 1).await?;
    let stub_up = run.both("a")?;
    let record = settle(&db, |rows| count(rows, STUB, -1) >= 2).await?;
    let stub_down = run.both("a")?;
    let gap = run.longest_unwalked("a");
    run.stop().await?;
    println!("warmed {warm}\nboom {boom:?}\nstub up {stub_up:?}\nstub down {stub_down:?}");
    common::show(&record);

    // Then after each of the two, the next walk of the hood's node equals a walk made with no
    // hood warm. The hood was walked well inside its decay time, so none was read again whole.
    assert!(gap < 30_000);
    assert_eq!(nodes(&warm)?, ns(&[("b", 1), ("q", 1)]));
    equal(&boom, &[("b", 1), ("q", 1), ("e", 2)])?;
    equal(&stub_up, &[("b", 1), ("q", 1), ("e", 2), ("f", 2)])?;
    equal(&stub_down, &[("b", 1), ("q", 1), ("e", 2)])?;
    // And each panic has the queue's -1 and no retry: no event of its own ty is sent from the
    // event that panicked but its take-back's down
    let panics: Vec<&common::Record> = record
        .iter()
        .filter(|r| {
            r.status == -1
                && r.data
                    .as_str()
                    .is_some_and(|w| w.starts_with("the run panicked"))
        })
        .collect();
    let of = |ty: u16| panics.iter().filter(|r| r.ty == ty).count();
    println!("the panics' -1s: boom {}, stub {}", of(BOOM), of(STUB));
    assert!(of(BOOM) >= 1 && of(STUB) >= 1);
    for minus_1 in &panics {
        let event = minus_1.source.ok_or("a -1 with no source")?;
        let retried = record
            .iter()
            .any(|r| r.source == Some(event) && r.status == 0 && !is_down(r));
        assert!(!retried, "{event} panicked and was retried");
    }
    Ok(())
}
