#![cfg(not(sim))]

use std::time::Duration;

use glassdb_concurr::rt::{self, ModelTimeError};

// The tests of this file share one process, which installs model time once.
fn install_paused_model_time() {
    match rt::set_paused_model_time() {
        Ok(()) | Err(ModelTimeError::AlreadyInitialized) => {}
        Err(err) => panic!("cannot install paused model time: {err}"),
    }
}

// The paused clock of tokio rounds each timer up to a whole millisecond, so a
// model wait shorter than that must not round with it.
#[tokio::test(start_paused = true)]
async fn paused_model_time_resolves_waits_below_a_millisecond() {
    install_paused_model_time();

    for wait in [
        Duration::from_micros(1),
        Duration::from_micros(250),
        Duration::from_micros(1500),
        Duration::from_secs(5),
    ] {
        let start = rt::Instant::now();
        rt::sleep(wait).await;
        assert_eq!(start.elapsed(), wait);
    }

    let start = rt::Instant::now();
    assert_eq!(
        rt::timeout(Duration::from_micros(700), std::future::pending::<()>()).await,
        Err(rt::TimedOut)
    );
    assert_eq!(start.elapsed(), Duration::from_micros(700));
}

// Tasks that wake at the same instant of the paused clock must not get equal
// wall times, as they do not with a live clock.
#[tokio::test(start_paused = true)]
async fn paused_model_time_gives_each_wall_time_once() {
    install_paused_model_time();

    let instant = rt::Instant::now();
    let times: Vec<_> = (0..3).map(|_| rt::WallTime::now().unix_nanos()).collect();

    assert_eq!(instant.elapsed(), Duration::ZERO);
    assert!(times.is_sorted_by(|a, b| a < b));
}
