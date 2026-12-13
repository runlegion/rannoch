//! Document 01a26ce9-cd73-7441-b111-acc48171c6df, claim 2: settings that list, in a bypass lane, a
//! ty whose processor does not say it is a query are refused at load. Its own process: the
//! settings are loaded once.

mod common;

use std::sync::Arc;

use common::*;
use rannoch_toy_proofs::{App, Options, StartError};

#[tokio::test(start_paused = true)]
async fn c3_2_a_bypass_lane_listing_a_ty_whose_processor_is_not_a_query_is_refused_at_load()
-> Result<()> {
    settings("[lane.reads]\ntys = [30, 10]\nbypass = true\n")?;
    let world = World::with("c3_2", &[("one.json", ONE)])?;
    let registry = registry(&Arc::default(), &Arc::default())?;

    let started = App::start(&world.db, registry, Options::new(queue()));
    println!("start: {started:?}");

    match started {
        Err(StartError::Lanes(errors)) => assert_eq!(
            errors,
            ["lane reads has bypass = true and lists ty 10, whose processor read is not a query"]
        ),
        other => return Err(format!("not refused at load: {other:?}").into()),
    }
    Ok(())
}
