//! A `tracing` subscriber for tests, simulation runs, and benchmarks.
//!
//! [`init`] installs it when `RUST_LOG` is set, with the `EnvFilter` syntax,
//! for example `RUST_LOG=glassdb::backend=debug,glassdb::coord=debug`. Each
//! line starts with the model time: virtual time since the start of the run in
//! a simulation build, and model time since the first [`init`] of the process
//! otherwise. The thread name tells apart the tests that log from their own
//! thread. The lines go through the output capture of the test harness, so a
//! test shows them only when it fails, or with `--nocapture`.

use std::fmt;
use std::sync::Once;

use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::FormatTime;
use tracing_subscriber::fmt::writer::TestWriter;

/// Installs the subscriber once for the process, if `RUST_LOG` is set.
///
/// Without `RUST_LOG`, the process has no subscriber, and each event site
/// costs one check of an atomic.
///
/// With `RUST_LOG`, it reads the model clock, which fixes the model-time
/// configuration of the process. So call it after that configuration.
pub fn init() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        if std::env::var_os(EnvFilter::DEFAULT_ENV).is_none() {
            return;
        }
        // Another subscriber of the process wins.
        let _ = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::from_default_env())
            .with_timer(ModelTime::new())
            .with_thread_names(true)
            .with_writer(TestWriter::with_stderr())
            .try_init();
    });
}

struct ModelTime {
    #[cfg(not(sim))]
    start: crate::rt::Instant,
}

impl ModelTime {
    fn new() -> Self {
        Self {
            #[cfg(not(sim))]
            start: crate::rt::Instant::now(),
        }
    }
}

impl FormatTime for ModelTime {
    #[cfg(not(sim))]
    fn format_time(&self, w: &mut Writer<'_>) -> fmt::Result {
        write!(w, "{:.6}", self.start.elapsed().as_secs_f64())
    }

    // An event outside of the executor, for example between two runs, has no
    // virtual time.
    #[cfg(sim)]
    fn format_time(&self, w: &mut Writer<'_>) -> fmt::Result {
        match crate::exec::executor::try_now_nanos() {
            Some(nanos) => write!(w, "{:.6}", nanos as f64 / 1e9),
            None => write!(w, "-"),
        }
    }
}
