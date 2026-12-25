//! Runtime indirection seam.
//!
//! Production builds delegate to real `tokio`. Under `--cfg sim`, task spawning
//! and time require the in-repo deterministic executor (`crate::exec`) to be
//! active on the current thread.
//!
//! `tokio::sync` and `tokio::select!` are runtime-agnostic and are used directly
//! elsewhere (non-`biased` selects stay deterministic under sim via the seeded
//! branch-poll RNG; see `crate::exec::block_on_with`).

#[cfg(not(sim))]
mod native;
#[cfg(sim)]
mod sim;
mod wall_time;

#[cfg(not(sim))]
pub use native::*;
#[cfg(sim)]
pub use sim::*;
pub use wall_time::{WallClock, WallTime, WallTimeObservation};

/// Returns the name of the current OS thread, if it has one. The test harness
/// names each test thread after its test, and a simulation runs all its tasks
/// on that thread.
pub fn thread_name() -> Option<String> {
    std::thread::current().name().map(str::to_owned)
}

/// Error returned when a runtime-seam deadline expires.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("operation timed out")]
pub struct TimedOut;

#[cfg(all(test, not(sim)))]
mod native_tests;

#[cfg(all(test, sim))]
mod sim_tests;
