//! Document 01a26ce9-cd73-7441-b111-acc48171c6df, claim 3, the scheduled lane: settings that give
//! it bypass = true are refused at open. Its own process: the settings are loaded once.

mod common;

use std::sync::Arc;

use common::*;
use rannoch_toy_proofs::{App, Options, StartError};

#[tokio::test(start_paused = true)]
async fn c3_3_the_scheduled_lane_with_bypass_true_is_refused_at_open() -> Result<()> {
    settings("[lane.scheduled]\nbypass = true\n")?;
    let world = World::with("c3_3_scheduled", &[("one.json", ONE)])?;
    let registry = registry(&Arc::default(), &Arc::default())?;

    let started = App::start(&world.db, registry, Options::new(queue()));
    println!("start: {started:?}");

    assert!(matches!(
        started,
        Err(StartError::Open(rannoch_core::Error::Config))
    ));
    Ok(())
}
