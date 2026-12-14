//! Retry-with-backoff utilities. Ported from the Go `concurr` backoff helpers.

use std::time::Duration;

const INITIAL_INTERVAL: Duration = Duration::from_millis(200);
const MAX_INTERVAL: Duration = Duration::from_secs(5);
const MULTIPLIER: f64 = 1.5;
/// Fraction by which a backoff delay is randomized: a delay `d` becomes uniform
/// in `[0.5*d, 1.5*d]`, with the upper end limited by the configured maximum.
const JITTER_FACTOR: f64 = 0.5;

/// Tunes the exponential backoff used to retry transient operations: the first
/// delay, and the cap each delay grows toward.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetrySchedule {
    /// Base interval before the first retry, limited to `max_interval`.
    pub initial_interval: Duration,
    /// Upper bound on the per-retry delay, including jitter.
    pub max_interval: Duration,
}

impl Default for RetrySchedule {
    fn default() -> Self {
        RetrySchedule {
            initial_interval: INITIAL_INTERVAL,
            max_interval: MAX_INTERVAL,
        }
    }
}

impl RetrySchedule {
    /// Starts a fresh exponential backoff schedule from this configuration. Each
    /// retry loop gets its own [`Backoff`] so the interval resets per attempt.
    pub fn backoff(&self) -> Backoff {
        Backoff {
            current: self.initial_interval.min(self.max_interval),
            max: self.max_interval,
        }
    }
}

/// A stateful exponential backoff schedule. Call [`Backoff::next_delay`] before
/// each wait to get the (jittered) delay and advance the schedule, instead of
/// recomputing the interval growth and jitter at every call site.
#[derive(Debug, Clone)]
pub struct Backoff {
    current: Duration,
    max: Duration,
}

impl Backoff {
    /// Returns the jittered delay to wait before the next attempt, then grows the
    /// base interval toward `max` (capped) for the following call. Jitter is
    /// always on: it spreads retries to avoid thundering-herd contention when
    /// many clients poll the same transaction.
    pub fn next_delay(&mut self) -> Duration {
        let delay = jittered(self.current, self.max);
        self.current = Duration::try_from_secs_f64(self.current.as_secs_f64() * MULTIPLIER)
            .unwrap_or(self.max)
            .min(self.max);
        delay
    }
}

/// Perturbs `d` within its jitter band and the configured maximum.
fn jittered(d: Duration, max: Duration) -> Duration {
    let base = d.as_secs_f64();
    let min = base * (1.0 - JITTER_FACTOR);
    let upper = (base * (1.0 + JITTER_FACTOR)).min(max.as_secs_f64());
    Duration::try_from_secs_f64(min + crate::entropy::uniform_unit() * (upper - min))
        .unwrap_or(max)
        .min(max)
}

/// Adjusts scan intervals from recent progress within fixed bounds.
pub struct ScanCadence {
    minimum: Duration,
    maximum: Duration,
    productive: f64,
}

impl ScanCadence {
    /// Starts a scan schedule at its minimum interval, capped by `maximum`.
    pub fn new(minimum: Duration, maximum: Duration) -> Self {
        Self {
            minimum: minimum.min(maximum),
            maximum,
            productive: 1.0,
        }
    }

    /// Updates the demand estimate from the share of a scan's work that made
    /// useful progress, from 0 to 1.
    pub fn observe(&mut self, useful: f64) {
        self.productive = 0.75 * self.productive + 0.25 * useful;
    }

    /// Returns an interval with random variation within the configured bounds.
    pub fn delay(&self) -> Duration {
        if self.minimum.is_zero() {
            return Duration::ZERO;
        }
        let seconds = self.minimum.as_secs_f64()
            / self
                .productive
                .powi(2)
                .max(self.minimum.as_secs_f64() / self.maximum.as_secs_f64());
        Duration::try_from_secs_f64(seconds * (0.9 + 0.2 * crate::entropy::uniform_unit()))
            .unwrap_or(self.maximum)
            .clamp(self.minimum, self.maximum)
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, sim))]
mod sim_tests;
