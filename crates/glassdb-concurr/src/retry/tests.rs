use super::*;

/// Draws the first delay of a fresh backoff that starts at `base`.
fn first_delay(base: Duration) -> Duration {
    RetrySchedule {
        initial_interval: base,
        max_interval: Duration::MAX,
    }
    .backoff()
    .next_delay()
}

#[test]
fn jitter_stays_within_half_to_one_and_a_half() {
    let base = Duration::from_millis(200);
    let lo = base.mul_f64(1.0 - JITTER_FACTOR);
    let hi = base.mul_f64(1.0 + JITTER_FACTOR);
    for _ in 0..10_000 {
        let d = first_delay(base);
        assert!(d >= lo && d <= hi, "jittered {d:?} out of [{lo:?}, {hi:?}]");
    }
}

#[test]
fn jitter_varies() {
    let base = Duration::from_millis(200);
    let first = first_delay(base);
    // Over many draws at least one differs from the first; a fixed output
    // would mean jitter is not actually applied.
    assert!((0..1000).any(|_| first_delay(base) != first));
}

#[test]
fn backoff_grows_until_the_cap() {
    let cfg = RetrySchedule {
        initial_interval: Duration::from_millis(1),
        max_interval: Duration::from_secs(1),
    };
    let mut b = cfg.backoff();
    let delays: Vec<_> = (0..40).map(|_| b.next_delay()).collect();
    assert!(delays.iter().all(|d| *d <= cfg.max_interval), "{delays:?}");
    assert!(
        delays[0] <= cfg.initial_interval.mul_f64(1.0 + JITTER_FACTOR),
        "{delays:?}"
    );
    // The ratio of the maximum to the initial interval is large, so only a
    // base interval that grew to the cap keeps the jitter band this high.
    let capped = cfg.max_interval.mul_f64(1.0 - JITTER_FACTOR);
    assert!(delays[30..].iter().all(|d| *d >= capped), "{delays:?}");
}

#[test]
fn backoff_caps_an_initial_interval_above_the_maximum() {
    for max_interval in [Duration::ZERO, Duration::from_millis(1)] {
        let mut backoff = RetrySchedule {
            initial_interval: Duration::from_secs(1),
            max_interval,
        }
        .backoff();
        for _ in 0..20 {
            assert!(backoff.next_delay() <= max_interval);
        }
    }
}

#[test]
fn backoff_handles_the_largest_duration() {
    let mut backoff = RetrySchedule {
        initial_interval: Duration::MAX,
        max_interval: Duration::MAX,
    }
    .backoff();
    for _ in 0..20 {
        assert!(backoff.next_delay() >= Duration::MAX / 2);
    }
}

#[test]
fn scan_cadence_caps_the_minimum_interval() {
    let maximum = Duration::from_secs(1);
    let mut cadence = ScanCadence::new(Duration::from_secs(2), maximum);
    assert_eq!(cadence.delay(), maximum);
    cadence.observe(0.0);
    assert_eq!(cadence.delay(), maximum);
}

#[test]
fn scan_cadence_accepts_zero_intervals() {
    for (minimum, maximum) in [
        (Duration::ZERO, Duration::from_secs(1)),
        (Duration::ZERO, Duration::ZERO),
        (Duration::from_secs(1), Duration::ZERO),
    ] {
        let mut cadence = ScanCadence::new(minimum, maximum);
        assert_eq!(cadence.delay(), Duration::ZERO);
        for _ in 0..2000 {
            cadence.observe(0.0);
        }
        assert_eq!(cadence.delay(), Duration::ZERO);
    }
}
