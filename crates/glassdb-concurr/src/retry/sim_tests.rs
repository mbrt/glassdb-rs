use super::*;

#[test]
fn retry_delays_never_exceed_the_configured_maximum() {
    crate::exec::block_on_with(crate::exec::TapeScheduler::new(Vec::new()), 7, async {
        for config in [
            RetrySchedule::default(),
            RetrySchedule {
                initial_interval: Duration::from_millis(1),
                max_interval: Duration::from_millis(1),
            },
        ] {
            let mut backoff = config.backoff();
            let mut delays = Vec::new();
            for _ in 0..100 {
                let delay = backoff.next_delay();
                assert!(delay <= config.max_interval);
                delays.push(delay);
            }
            assert!(delays.windows(2).any(|pair| pair[0] != pair[1]));
        }
    });
}

#[test]
fn scan_intervals_stay_within_bounds() {
    crate::exec::block_on_with(crate::exec::TapeScheduler::new(Vec::new()), 7, async {
        for (minimum, maximum) in [
            (Duration::from_millis(1), Duration::from_secs(1)),
            (Duration::MAX / 2, Duration::MAX),
            (Duration::MAX, Duration::MAX),
        ] {
            let mut cadence = ScanCadence::new(minimum, maximum);
            for useful in [0.0, 0.5, 1.0] {
                for _ in 0..100 {
                    cadence.observe(useful);
                    assert!((minimum..=maximum).contains(&cadence.delay()));
                }
            }
        }
    });
}
