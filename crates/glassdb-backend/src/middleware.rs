//! Decorators for [`Backend`](crate::Backend) implementations: simulated
//! latency, deterministic scheduling, and operation logging. Ported from the
//! Go `backend/middleware` package.

mod delay;
mod fault;
mod hook;
mod latency;
mod logger;
mod recording;
mod scheduled;

pub use delay::{
    ClientRetry, DelayBackend, DelayOptions, DelayOptionsError, Latency, OutcomeLatency,
    ProviderLatencyProfile, RateLimit, RequestLatencies, RequestOutcome, ThrottleRetries,
    WriteRateLimits, gcs_delays, s3_delays,
};
pub use fault::{FaultBackend, FaultOptions};
pub use hook::{BackendOp, HookBackend, HookFuture, HookOutcome};
pub use latency::{Lognormal, LognormalError};
pub use logger::BackendLogger;
pub use recording::{OpLog, OpRecord, RecordingBackend, first_divergence};
pub use scheduled::{ScheduledBackend, Scheduler};

#[cfg(test)]
mod tests;
