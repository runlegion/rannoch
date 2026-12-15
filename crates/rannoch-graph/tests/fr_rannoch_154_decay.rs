//! FR-RANNOCH-154's scenario "The decay time comes from the settings file"
//! (01a276bc-bf04-70a0-bca4-a7525ca3392a), the half whose settings give 5 seconds: the toy's
//! `fr127_c10_decay_5s.rs` on the built base. The settings load once a process, and
//! `fr_rannoch_154.rs`'s give none, the other half, so this half is a binary of its own.

mod common;

use common::{Nodes, ns, one_at_a_time, queue, start};

/// This binary's settings: a decay time of 5 s.
const SETTINGS: &str = "[graph]\nhood_decay_ms = 5000\n";

#[tokio::test(start_paused = true)]
async fn the_decay_time_comes_from_the_settings_file_5_seconds_when_they_give_it()
-> common::Result<()> {
    let _one = one_at_a_time().await;
    // Given settings whose rannoch-graph section gives a decay time of 5 seconds
    let run = start(SETTINGS, "decay-5s", &[], &[], queue(), &[])?;

    // When a hood is warmed under them and left unwalked
    let [warm, released, still] = common::released_after(&run, 5_000).await?;
    run.stop().await?;

    // Then it is released after 5 seconds
    let held: Nodes = ns(&[("d2", 1)]);
    assert_eq!(warm, held);
    assert_eq!(released, ns(&[("e2", 1), ("e9", 1)]));
    assert_eq!(still, held);
    Ok(())
}
