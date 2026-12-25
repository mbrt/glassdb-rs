//! Wall time in state that database instances share.
//!
//! The clocks of two instances differ, so a wall time has no order and no
//! subtraction. Use [`Instant`] to measure time within one instance.

use std::time::Duration;

use super::Instant;

/// A time that an instance wrote into shared state, read from its own clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WallTime {
    unix_nanos: u64,
}

impl WallTime {
    /// Returns the current time, to write it into shared state.
    pub fn now() -> Self {
        Self::from_unix_nanos(super::wall_nanos())
    }

    /// Restores a time from its encoding.
    pub const fn from_unix_nanos(unix_nanos: u64) -> Self {
        Self { unix_nanos }
    }

    // Fixture: lets tests write the time of an old or a future update.
    /// Returns the time `age` ago.
    #[cfg(feature = "test-util")]
    pub fn ago(age: Duration) -> Self {
        let age = u64::try_from(age.as_nanos()).expect("the age fits the encoding");
        Self::from_unix_nanos(super::wall_nanos() - age)
    }

    // Fixture: as `ago`, for an instance whose clock is ahead.
    /// Returns the time `ahead` from now.
    #[cfg(feature = "test-util")]
    pub fn from_now(ahead: Duration) -> Self {
        let ahead = u64::try_from(ahead.as_nanos()).expect("the time fits the encoding");
        Self::from_unix_nanos(super::wall_nanos() + ahead)
    }

    /// Returns the nanoseconds since the Unix epoch, to encode the time.
    pub const fn unix_nanos(self) -> u64 {
        self.unix_nanos
    }

    /// Returns the age of this time if the clock that wrote it agrees with the
    /// clock of this process, or zero for a time in the future.
    ///
    /// The skew between the clocks makes it wrong, so use it only for decisions
    /// that can be wrong. [`WallClock::least_age`] gives a sure bound.
    pub fn likely_age(self) -> Duration {
        Duration::from_nanos(super::wall_nanos().saturating_sub(self.unix_nanos))
    }
}

/// What this instance saw in a place of shared state that holds a wall time,
/// and since when it saw the same there.
#[derive(Clone, Copy, Debug)]
pub struct WallTimeObservation {
    /// `None` when the place held no time.
    time: Option<WallTime>,
    since: Instant,
}

impl WallTimeObservation {
    /// Creates the observation of `time`, first seen at `since`.
    pub fn new(time: Option<WallTime>, since: Instant) -> Self {
        Self { time, since }
    }

    /// Observes the place again, now with `time`. The observation starts again
    /// if the time changed.
    pub fn observe(&mut self, time: Option<WallTime>) {
        if self.time != time {
            *self = Self::new(time, Instant::now());
        }
    }
}

/// The wall clock of this instance, with its allowed skew against the clocks
/// of the other instances.
#[derive(Clone, Copy, Debug)]
pub struct WallClock {
    max_skew: Duration,
}

impl WallClock {
    /// Creates a clock that differs from the clocks of the other instances by
    /// at most `max_skew`.
    pub fn new(max_skew: Duration) -> Self {
        Self { max_skew }
    }

    /// Returns a time that has surely passed since the last change of the
    /// observed place, while the clocks stay within the allowed skew.
    ///
    /// The place did not change since this instance first saw its time, which
    /// needs no skew. The time itself can prove a higher age at first sight.
    pub fn least_age(&self, observation: &WallTimeObservation) -> Duration {
        // The part from the wall clock is not kept in the observation, so that
        // a wrong wall clock has no effect after its correction.
        let by_time = observation
            .time
            .map_or(Duration::ZERO, |time| time.likely_age());
        by_time
            .saturating_sub(self.max_skew)
            .max(observation.since.elapsed())
    }
}
