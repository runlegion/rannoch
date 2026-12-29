//! A unit of FR-RANNOCH-157: a step that dies between keeping a prediction and keeping what it is
//! like leaves nothing, and its next attempt keeps all of it. A feature cannot stop a step there.

mod common;

use common::door::{Door, TYS};
use common::{Result, World, one_at_a_time};
use rannoch_core::clock::new_id;
use rannoch_processor::{Failure, Registry};
use rannoch_uncertainty::register;
use serde_json::json;

#[tokio::test(start_paused = true)]
async fn a_prediction_is_kept_whole_or_not_at_all() -> Result<()> {
    let _one = one_at_a_time().await;
    let world = World::new("whole", &[])?;
    let conn = world.connection()?;
    let mut registry = Registry::<u16>::default();
    register::<Door, _>(&mut registry, TYS)?;
    let [_, predict, _, ask] = TYS;
    let thought = json!({ "case": "front", "says": true, "sure": 0.9, "by": "an agent" });
    let thought = thought.to_string();
    let step = new_id();

    conn.execute_batch("ALTER TABLE _uncertainty_alike RENAME TO away")?;
    let died = registry.up(predict, &thought, step);
    assert!(matches!(died, Err(Failure::Ran(_))), "{died:?}");
    conn.execute_batch("ALTER TABLE away RENAME TO _uncertainty_alike")?;
    let sql = "SELECT count(*) FROM _uncertainty_predicted";
    let kept: i64 = conn.query_row(sql, [], |r| r.get(0))?;
    assert_eq!(kept, 0);

    registry.up(predict, &thought, step)?;
    let answer = registry.up(ask, r#"{"case": "front"}"#, new_id())?;
    assert_eq!(answer["ways"][0]["acts"][0]["not_seen"], 1);
    Ok(())
}
