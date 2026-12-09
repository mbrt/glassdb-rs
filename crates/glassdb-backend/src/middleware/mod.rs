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
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;
    use crate::memory::MemoryBackend;
    use crate::{Backend, StatsBackend};

    fn delay_options() -> DelayOptions {
        DelayOptions {
            latency: ProviderLatencyProfile {
                list: Latency::new(2, 0),
                ..ProviderLatencyProfile::zero()
            },
            rate_limits: WriteRateLimits {
                same_obj_write_ps: RateLimit::Unlimited,
                same_obj_write_retry_delay: Duration::ZERO,
                prefix_read_ps: RateLimit::Unlimited,
                prefix_write_ps: RateLimit::Unlimited,
                prefix_depth: 0,
                prefix_retries: ThrottleRetries::none(),
            },
        }
    }

    struct ListingStack {
        backend: Arc<StatsBackend>,
        provider_stats: Arc<StatsBackend>,
        hook: Arc<HookBackend>,
        log: OpLog,
    }

    fn listing_stack(memory: Arc<MemoryBackend>, scheduled: Vec<u8>) -> ListingStack {
        let provider_stats = Arc::new(StatsBackend::new(memory));
        let delayed = DelayBackend::new(provider_stats.clone(), delay_options()).unwrap();
        let faulted = FaultBackend::new(Arc::new(delayed), 1, FaultOptions::from_intensity(0));
        faulted.set_active(true);
        let hook = HookBackend::new(faulted);
        let logger = BackendLogger::new(hook.clone(), "request-forwarding");
        let recording = RecordingBackend::new(Arc::new(logger));
        let log = recording.log();
        let scheduled = ScheduledBackend::new(
            Arc::new(recording),
            Arc::new(Scheduler::new(scheduled, Duration::from_millis(1))),
        );
        ListingStack {
            backend: Arc::new(StatsBackend::new(Arc::new(scheduled))),
            provider_stats,
            hook,
            log,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn listing_arguments_flow_through_every_decorator() {
        let memory = Arc::new(MemoryBackend::new());
        memory
            .write_if_not_exists("a/one", Vec::new())
            .await
            .unwrap();
        memory
            .write_if_not_exists("a/two", Vec::new())
            .await
            .unwrap();
        let limit = NonZeroUsize::new(1).unwrap();
        let first = memory.list("a/", None, limit).await.unwrap();
        let cursor = first.next.unwrap();

        // A bare recorder gives the record that the same call must leave
        // after it passes every decorator above the recorder.
        let bare = RecordingBackend::new(memory.clone());
        bare.list("a/", Some(&cursor), limit).await.unwrap();
        let bare_log = bare.log();
        let expected = bare_log.lock().unwrap().clone();

        let stack = listing_stack(memory, vec![3]);
        let seen = Arc::new(Mutex::new(Vec::new()));
        stack.hook.set_before({
            let seen = seen.clone();
            move |op| {
                if let BackendOp::List {
                    path,
                    cursor,
                    limit,
                } = op
                {
                    seen.lock()
                        .unwrap()
                        .push((path.to_string(), cursor.cloned(), limit.get()));
                }
                Box::pin(async { Ok(()) })
            }
        });

        let started = tokio::time::Instant::now();
        let erased: Arc<dyn Backend> = stack.backend.clone();
        let page = erased.list("a/", Some(&cursor), limit).await.unwrap();

        assert_eq!(page.objects, ["a/two"]);
        assert!(page.next.is_none());
        assert_eq!(started.elapsed(), Duration::from_millis(5));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![("a/".to_string(), Some(cursor.clone()), 1)]
        );
        assert_eq!(stack.backend.stats_and_reset().lists, 1);
        assert_eq!(stack.provider_stats.stats_and_reset().lists, 1);
        assert_eq!(*stack.log.lock().unwrap(), expected);
    }
}
