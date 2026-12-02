//! 01a23350-de27-7803-a387-e0ab9d514286, the second half: settings that give rannoch-graph no
//! section leave the decay time at 30 seconds. The settings load once in a process, so the half
//! that gives 5 seconds is `hood_decay_settings.rs`, a test binary of its own.

mod hood_decay;

use hood_decay::{Result, released_after};

#[tokio::test(start_paused = true)]
async fn the_decay_time_is_30_seconds_when_the_settings_give_none() -> Result<()> {
    released_after("[store]\ncache_size_kib = 2048\n", 30_000).await
}
