//! The proposed FR-RANNOCH-127 c10, the first half, through the queue: settings whose
//! rannoch-graph section gives a decay time of 5 seconds. The settings load once a process, and
//! `fr127_through_queue.rs`'s give none, the second half, so this half is a binary of its own.

mod common;
mod fr127;

use common::{Result, one_at_a_time};
use fr127::ns;

/// This binary's settings: a decay time of 5 s, and the walk query's bypass lane.
const SETTINGS: &str = "[graph]\nhood_decay_ms = 5000\n\n[lane.reads]\ntys = [90]\nbypass = true\n";

// c10. The decay time is the one rannoch-graph's section of the settings file gives, and 30
// seconds when it gives none.
// Scenario: settings giving 5 s, and settings giving none; a hood warmed under each and left
// unwalked; the first is released after 5 s and the second after 30.
// This half: settings giving 5 s.
// Predicted: hoods from d1 and e1 warmed at one moment, then d1->d9 and e1->e9 written,
// unreported. At 4.999 s the walk of d1 gives d2 alone; at 5 s the walk of e1 gives e2 and e9,
// released, and d1's, walked a millisecond before, still d2 alone.
#[tokio::test(start_paused = true)]
async fn c10_the_decay_time_is_the_one_the_settings_give() -> Result<()> {
    let _one = one_at_a_time().await;
    let run = fr127::start(SETTINGS, "c10_5s", &[], &[], common::queue(), &[])?;
    let [warm, released, still] = fr127::released_after(&run, 5_000).await?;
    run.app.stop().await?;

    assert_eq!(warm, ns(&[("d2", 1)]));
    assert_eq!(released, ns(&[("e2", 1), ("e9", 1)]));
    assert_eq!(still, ns(&[("d2", 1)]));
    Ok(())
}
