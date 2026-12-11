//! The runtime seam and concurrency utilities. [`rt`] gives tasks and model
//! time, which the deterministic executor drives in a simulation build. The
//! runtime diagnostics measure with that time: [`probe`] counts events and
//! phases, and `log` (with the `log` feature) installs a `tracing`
//! subscriber. The utilities are background task management, mergeable work
//! deduplication, and retry-with-backoff. Cancellation throughout is by
//! future-drop (`tokio::time::timeout`, `select!`, `JoinHandle::abort`);
//! [`tokio_util::sync::CancellationToken`] is the small wakeup primitive used
//! wherever an outside caller needs to drop a specific in-flight future (sim
//! `JoinHandle::abort`, `Dedup::close`, simulation-harness crash nemesis).
mod background;
mod dedup;
pub mod entropy;
#[cfg(sim)]
pub mod exec;
mod join;
#[cfg(feature = "log")]
pub mod log;
pub mod probe;
mod retry;
mod rng;
pub mod rt;
pub mod shard;
mod tape;

pub use background::{Background, StopSignal, TaskCompletion};
pub use dedup::{
    BatchHandle, Dedup, DedupError, DedupKeySnapshot, DedupStats, MergeRequest, Worker,
};
pub use join::{join_all_bounded, map_all_bounded};
pub use retry::{Backoff, RetrySchedule, ScanCadence};
pub use rng::Rng;
pub use tape::Tape;
