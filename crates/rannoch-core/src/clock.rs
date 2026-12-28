//! Rannoch's one clock, on tokio's time.
//!
//! Elapsed time and waiting are `tokio::time`. Wall time is derived from it: the wall time when
//! the clock started, plus tokio time elapsed since. So freezing tokio's clock
//! (`#[tokio::test(start_paused = true)]`) freezes wall time and new ids too, and
//! `tokio::time::advance` moves all three by exactly what it is given.

use std::sync::{Mutex, OnceLock, PoisonError};

use jiff::{SignedDuration, Timestamp};
use tokio::time::Instant;
use uuid::Uuid;
use uuid::timestamp::context::ContextV7;

/// The wall time and tokio's time when the clock started: the first time any of its functions
/// is called in this process.
#[allow(
    clippy::disallowed_methods,
    reason = "the clock alone reads the real wall time, once, when it starts"
)]
fn start() -> &'static (Timestamp, Instant) {
    static START: OnceLock<(Timestamp, Instant)> = OnceLock::new();
    START.get_or_init(|| (Timestamp::now(), Instant::now()))
}

/// The wall time: the wall time when the clock started, plus tokio time elapsed since.
#[must_use]
pub fn now() -> Timestamp {
    let (wall, at) = *start();
    let tokio = elapsed();
    // Each paused runtime has a clock of its own, which can stand before the one the clock
    // started on, so the time since the start is signed.
    let since = match tokio.checked_duration_since(at) {
        Some(ahead) => SignedDuration::try_from(ahead),
        None => SignedDuration::try_from(at.duration_since(tokio)).map(|behind| -behind),
    };
    // Only a time past jiff's range, which ends at 9999-12-30, fails to add.
    since
        .and_then(|since| wall.checked_add(since))
        .unwrap_or(wall)
}

/// Tokio's time now: frozen while tokio's clock is paused.
#[must_use]
pub fn elapsed() -> Instant {
    Instant::now()
}

/// A new `UUIDv7` made from [`now`], greater than every id made before it in this process. Its
/// one counter is never started over, so when the clock moves back, as when two paused runtimes
/// stand at different times, the id carries the latest time the counter has seen.
#[must_use]
pub fn new_id() -> Uuid {
    static CONTEXT: Mutex<ContextV7> = Mutex::new(ContextV7::new());
    let now = now();
    let context = CONTEXT.lock().unwrap_or_else(PoisonError::into_inner);
    let seconds = u64::try_from(now.as_second()).unwrap_or(0);
    Uuid::new_v7(uuid::Timestamp::from_unix(
        &*context,
        seconds,
        now.subsec_nanosecond().unsigned_abs(),
    ))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn a_time_past_the_end_of_time_falls_back_to_the_clocks_start() {
        let (start, _) = *super::start();

        tokio::time::advance(Duration::from_hours(24 * 366 * 10_000)).await;

        assert_eq!(super::now(), start);
    }
}
