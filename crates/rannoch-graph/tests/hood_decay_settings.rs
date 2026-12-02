//! 01a23350-de27-7803-a387-e0ab9d514286, the first half: settings whose rannoch-graph section
//! gives a decay time of 5 seconds. The settings load once in a process, so the half that gives
//! none is `hood_decay_default.rs`, a test binary of its own.

mod hood_decay;

use hood_decay::{Result, released_after};

#[tokio::test(start_paused = true)]
async fn the_decay_time_is_the_one_the_settings_file_gives() -> Result<()> {
    released_after("[graph]\nhood_decay_ms = 5000\n", 5_000).await
}
