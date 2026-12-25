#![cfg(not(sim))]

//! Tests of the ages of wall times in shared state, and of their observations.

use std::time::Duration;

use glassdb_concurr::rt::{self, Instant, WallClock, WallTime, WallTimeObservation};

const SKEW: Duration = Duration::from_secs(30);
const HOUR: Duration = Duration::from_secs(3600);

fn first_seen_now(time: Option<WallTime>) -> WallTimeObservation {
    WallTimeObservation::new(time, Instant::now())
}

#[tokio::test(start_paused = true)]
async fn a_time_from_the_future_has_no_age() {
    assert_eq!(WallTime::ago(HOUR).likely_age(), HOUR);
    for time in [
        WallTime::from_now(HOUR),
        WallTime::from_unix_nanos(u64::MAX),
    ] {
        assert_eq!(time.likely_age(), Duration::ZERO);
    }
}

// At first sight, only the time itself can prove an age, and the clock that
// wrote it can be behind by the allowed skew.
#[tokio::test(start_paused = true)]
async fn the_least_age_at_first_sight_leaves_out_the_skew() {
    let clock = WallClock::new(SKEW);
    // (time, least age)
    let cases = [
        (Some(WallTime::ago(HOUR)), HOUR - SKEW),
        (Some(WallTime::ago(SKEW)), Duration::ZERO),
        (Some(WallTime::from_now(HOUR)), Duration::ZERO),
        (None, Duration::ZERO),
    ];
    for (time, age) in cases {
        assert_eq!(clock.least_age(&first_seen_now(time)), age, "{time:?}");
    }
}

// The observation needs no trust in the clock that wrote the time.
#[tokio::test(start_paused = true)]
async fn an_unchanged_place_ages_from_its_first_sight() {
    let clock = WallClock::new(SKEW);
    for time in [Some(WallTime::from_now(HOUR)), None] {
        let mut observation = first_seen_now(time);
        rt::sleep(SKEW / 2).await;
        observation.observe(time);
        assert_eq!(clock.least_age(&observation), SKEW / 2, "{time:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_changed_place_starts_a_new_observation() {
    let clock = WallClock::new(SKEW);
    let first = WallTime::now();
    // (before, after)
    for (before, after) in [
        (Some(first), Some(WallTime::from_now(HOUR))),
        (None, Some(WallTime::from_now(HOUR))),
        (Some(first), None),
    ] {
        let mut observation = first_seen_now(before);
        rt::sleep(SKEW / 2).await;
        assert_eq!(clock.least_age(&observation), SKEW / 2);
        observation.observe(after);
        assert_eq!(clock.least_age(&observation), Duration::ZERO);
    }
}
