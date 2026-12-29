//! A unit of FR-RANNOCH-157: eight steps keep and take back at the same time, each on a connection
//! of its own, on a store on disk. No write fails, and the counts are exact. A feature cannot be
//! relied on to make two writers meet.

mod common;

use std::sync::Barrier;
use std::thread;

use common::door::{Door, TYS};
use common::{World, one_at_a_time};
use rannoch_core::clock::{new_id, now};
use rannoch_processor::Registry;
use rannoch_uncertainty::register;
use serde_json::json;

const WRITERS: u64 = 8;
/// What each writer predicts and has witnessed; it takes back every third.
const EACH: u64 = 60;

/// One writer: what failed.
fn write(registry: &Registry<u16>, start: &Barrier) -> Vec<String> {
    let [_, predict, witness, _] = TYS;
    let thought = json!({ "case": "front", "says": true, "sure": 0.5, "by": "an agent" });
    let thought = thought.to_string();
    let mut failed = Vec::new();
    start.wait();
    for n in 0..EACH {
        let (predicting, witnessing) = (new_id(), new_id());
        let open = match registry.up(predict, &thought, predicting) {
            Ok(predicted) => predicted["open"].clone(),
            Err(why) => {
                failed.push(why.to_string());
                continue;
            }
        };
        let seen = json!({
            "case": "front", "open": open, "happened": true, "source": "the door",
            "at": now().as_millisecond(),
        });
        let seen = seen.to_string();
        let told = registry.up(witness, &seen, witnessing);
        failed.extend(told.err().map(|why| why.to_string()));
        if n % 3 == 0 {
            let downs = [
                registry.down(witness, &seen, witnessing),
                registry.down(predict, &thought, predicting),
            ];
            let downs = downs.into_iter().filter_map(Result::err);
            failed.extend(downs.map(|why| why.to_string()));
        }
    }
    failed
}

#[tokio::test(start_paused = true)]
async fn writers_at_once_wait_for_each_other() -> common::Result<()> {
    let _one = one_at_a_time().await;
    let _world = World::new("writers", &[])?;
    let mut registry = Registry::<u16>::default();
    register::<Door, _>(&mut registry, TYS)?;
    let writers = usize::try_from(WRITERS)?;
    let start = Barrier::new(writers);

    let failed: Vec<String> = thread::scope(|scope| {
        let running: Vec<_> = (0..writers)
            .map(|_| scope.spawn(|| write(&registry, &start)))
            .collect();
        let done = running
            .into_iter()
            .flat_map(|writer| writer.join().unwrap());
        done.collect()
    });

    assert_eq!(failed, Vec::<String>::new());
    let answer = registry.up(TYS[3], r#"{"case": "front"}"#, new_id())?;
    let act = &answer["ways"][0]["acts"][0];
    let stands = WRITERS * (EACH - EACH.div_ceil(3));
    let found = (act["worked"].as_u64(), act["not_seen"].as_u64());
    assert_eq!(found, (Some(stands), Some(0)));
    Ok(())
}
