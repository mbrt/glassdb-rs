//! Process-wide counters and phase timers for performance investigations.
//!
//! A probe counts events or adds up the model time of a phase at one named
//! site. Probes are compiled in only with the `probe` feature. Without it,
//! [`count!`], [`add!`], and [`time!`] expand to nothing, [`snapshot`]
//! returns no probes, and a build pays nothing for the sites.
//!
//! The names are dotted strings, for example `coord.load`, and they are not a
//! stable interface. Sites with the same name add to the same value. The
//! values are process-wide, so a measurement calls [`reset`] at its start and
//! [`snapshot`] at its end.
//!
//! The atomics of the probes change the scheduling of a multi-threaded
//! runtime. A run with probes shows where the time goes, but it is not a
//! baseline for throughput.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, Once};
use std::time::Duration;

use crate::rt;

/// The total of the probe sites with one name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProbeValue {
    /// The events, or the phases that ended.
    pub count: u64,
    /// The model time of the phases that ended. Zero for a counter.
    pub total: Duration,
}

/// Returns the value of each probe name that a site used since the start of
/// the process.
pub fn snapshot() -> BTreeMap<&'static str, ProbeValue> {
    let mut values = BTreeMap::<&'static str, ProbeValue>::new();
    for probe in REGISTRY.lock().unwrap().iter() {
        let value = values.entry(probe.name).or_default();
        value.count += probe.count.load(Ordering::Relaxed);
        value.total += Duration::from_nanos(probe.nanos.load(Ordering::Relaxed));
    }
    values
}

/// Sets the value of each probe to zero.
pub fn reset() {
    for probe in REGISTRY.lock().unwrap().iter() {
        probe.count.store(0, Ordering::Relaxed);
        probe.nanos.store(0, Ordering::Relaxed);
    }
}

static REGISTRY: Mutex<Vec<&'static Probe>> = Mutex::new(Vec::new());

/// The state of one probe site. Use it through [`count!`], [`add!`], and
/// [`time!`].
#[doc(hidden)]
pub struct Probe {
    name: &'static str,
    count: AtomicU64,
    nanos: AtomicU64,
    registered: Once,
}

impl Probe {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            count: AtomicU64::new(0),
            nanos: AtomicU64::new(0),
            registered: Once::new(),
        }
    }

    pub fn add(&'static self, n: u64) {
        self.register();
        self.count.fetch_add(n, Ordering::Relaxed);
    }

    pub fn start(&'static self) -> PhaseTimer {
        PhaseTimer {
            probe: self,
            started: rt::Instant::now(),
        }
    }

    fn register(&'static self) {
        self.registered
            .call_once(|| REGISTRY.lock().unwrap().push(self));
    }
}

/// Adds the model time from its start to its drop to a probe.
#[doc(hidden)]
#[must_use = "the phase ends when the timer drops"]
pub struct PhaseTimer {
    probe: &'static Probe,
    started: rt::Instant,
}

impl Drop for PhaseTimer {
    fn drop(&mut self) {
        let nanos = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.probe.register();
        self.probe.count.fetch_add(1, Ordering::Relaxed);
        self.probe.nanos.fetch_add(nanos, Ordering::Relaxed);
    }
}

/// The timer of a phase when probes are off.
#[doc(hidden)]
#[must_use = "the phase ends when the timer drops"]
pub struct NoTimer;

#[cfg(feature = "probe")]
#[doc(hidden)]
#[macro_export]
macro_rules! __probe_add {
    ($name:literal, $n:expr) => {{
        static PROBE: $crate::probe::Probe = $crate::probe::Probe::new($name);
        PROBE.add($n)
    }};
}

#[cfg(not(feature = "probe"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __probe_add {
    // The closure keeps the operands used, and nothing evaluates them.
    ($name:literal, $n:expr) => {{
        let _ = || $n;
    }};
}

#[cfg(feature = "probe")]
#[doc(hidden)]
#[macro_export]
macro_rules! __probe_time {
    ($name:literal) => {{
        static PROBE: $crate::probe::Probe = $crate::probe::Probe::new($name);
        PROBE.start()
    }};
}

#[cfg(not(feature = "probe"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __probe_time {
    ($name:literal) => {
        $crate::probe::NoTimer
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __probe_count {
    ($name:literal) => {
        $crate::probe::add!($name, 1)
    };
}

/// Counts one event: `probe::count!("coord.exhausted")`.
pub use crate::__probe_count as count;

/// Adds `n` events: `probe::add!("gc.deleted", deleted.len() as u64)`. Without
/// the `probe` feature, `n` is not evaluated.
pub use crate::__probe_add as add;

/// Starts a phase, which ends when the returned timer drops:
/// `let _phase = probe::time!("coord.load");`.
pub use crate::__probe_time as time;

// The tests use `Probe` directly, so that they run without the `probe` feature.
#[cfg(test)]
#[cfg(not(sim))]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn sites_with_one_name_add_up_counts_and_model_time() {
        static EVENT_A: Probe = Probe::new("test.event");
        static EVENT_B: Probe = Probe::new("test.event");
        static PHASE_A: Probe = Probe::new("test.phase");
        static PHASE_B: Probe = Probe::new("test.phase");

        EVENT_A.add(1);
        EVENT_B.add(2);
        {
            let _phase = PHASE_A.start();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        {
            let _phase = PHASE_B.start();
        }

        let values = snapshot();
        assert_eq!(values["test.event"].count, 3);
        assert_eq!(values["test.event"].total, Duration::ZERO);
        assert_eq!(values["test.phase"].count, 2);
        assert_eq!(values["test.phase"].total, Duration::from_millis(5));

        reset();
        assert_eq!(snapshot()["test.event"], ProbeValue::default());
    }
}
