//! Slow mutation injection for deterministic simulation.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture};
use glassdb_concurr::{Tape, rt};
use glassdb_proto::TransactionRecord;
use glassdb_proto::transaction_record::Status;
use glassdb_trans::ProtocolTiming;
use prost::Message;

const MUTATION_WINDOW: u64 = 8;
/// How far after a lease expiry check a delay or a wait ends, so that the
/// check sees it as past.
pub(super) const BOUNDARY_EPSILON: Duration = Duration::from_millis(1);
const LATE_MULTIPLE: u32 = 4;

/// How late a slow commit lands. With a longer delay, the lease of its
/// transaction often expires first, and then the commit does not land.
const COMMIT_DELAY: Duration = Duration::from_millis(60);
/// How late a backup learns of its instant. Its copy starts then, and wounds
/// the transactions that it finds pending. So this is longer than
/// [`COMMIT_DELAY`].
const INSTANT_REPLY_DELAY: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DelayPoint {
    Before,
    After,
}

#[derive(Debug, Clone, Copy)]
struct SlowMutationPlan {
    ordinal: usize,
    point: DelayPoint,
    duration: Duration,
}

impl SlowMutationPlan {
    fn from_tape(tape: &mut Tape, timing: ProtocolTiming) -> Self {
        let ordinal = tape.below(MUTATION_WINDOW) as usize;
        let point = if tape.roll(128) {
            DelayPoint::Before
        } else {
            DelayPoint::After
        };
        let pending = timing.pending_timeout();
        // The expiry of a lease by its foreign timestamp. The retention period
        // of a final record has the same value.
        let lease_expiry = pending + timing.max_clock_skew();
        // Near the two lease expiry checks: just before and just after the
        // check on the observer's clock, just after the check on the foreign
        // timestamp, or long after both, when GC can have deleted records
        // that the delayed mutation depends on.
        let duration = match tape.below(4) {
            0 => pending.saturating_sub(BOUNDARY_EPSILON),
            1 => pending + BOUNDARY_EPSILON,
            2 => lease_expiry + BOUNDARY_EPSILON,
            _ => lease_expiry * LATE_MULTIPLE,
        };
        Self {
            ordinal,
            point,
            duration,
        }
    }
}

struct SlowMutationController {
    plan: SlowMutationPlan,
    seen: AtomicUsize,
    injected: AtomicBool,
}

impl SlowMutationController {
    fn new(plan: SlowMutationPlan) -> Self {
        Self {
            plan,
            seen: AtomicUsize::new(0),
            injected: AtomicBool::new(false),
        }
    }

    fn next_delay(&self) -> Option<Duration> {
        let ordinal = self.seen.fetch_add(1, Ordering::SeqCst);
        if ordinal != self.plan.ordinal || self.injected.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some(self.plan.duration)
    }

    // Probe: the elapsed time shows only that the delay ended. This shows that
    // it started before the mutation landed.
    #[cfg(test)]
    fn injected(&self) -> bool {
        self.injected.load(Ordering::SeqCst)
    }
}

fn is_mutation(operation: &BackendOp<'_>) -> bool {
    matches!(
        operation,
        BackendOp::WriteIf { .. } | BackendOp::WriteIfNotExists { .. } | BackendOp::DeleteIf { .. }
    )
}

/// Returns the committed transaction record that `operation` writes, if any.
fn committed_record(operation: &BackendOp<'_>) -> Option<TransactionRecord> {
    let (BackendOp::WriteIf { path, value, .. } | BackendOp::WriteIfNotExists { path, value }) =
        operation
    else {
        return None;
    };
    if !path.contains("/_t/") {
        return None;
    }
    let record = TransactionRecord::decode(*value).expect("decoding a transaction record");
    (record.status() == Status::Committed).then_some(record)
}

fn delay_if(selected: bool, duration: Duration) -> HookFuture {
    Box::pin(async move {
        if selected {
            rt::sleep(duration).await;
        }
        Ok(())
    })
}

/// Wraps a backend so that each locked commit that writes keys of several
/// collections lands late, and each reply to the commit of a backup instant
/// arrives late.
pub(super) fn with_slow_commits(inner: Arc<dyn Backend>) -> Arc<dyn Backend> {
    let backend = HookBackend::new(inner);
    backend.set_before(|operation| {
        // A record groups its writes by collection.
        let slow = committed_record(operation).is_some_and(|record| record.writes.len() > 1);
        delay_if(slow, COMMIT_DELAY)
    });
    backend.set_after(|operation, _| {
        // Only the identities of a backup name a copy identity, and only its
        // instant identity commits.
        let instant =
            committed_record(operation).is_some_and(|record| !record.copy_identity.is_empty());
        delay_if(instant, INSTANT_REPLY_DELAY)
    });
    backend
}

fn delay_selected(
    controller: &Arc<SlowMutationController>,
    operation: &BackendOp<'_>,
) -> HookFuture {
    let duration = is_mutation(operation)
        .then(|| controller.next_delay())
        .flatten();
    Box::pin(async move {
        if let Some(duration) = duration {
            rt::sleep(duration).await;
        }
        Ok(())
    })
}

fn with_plan(
    inner: Arc<dyn Backend>,
    plan: SlowMutationPlan,
) -> (Arc<HookBackend>, Arc<SlowMutationController>) {
    let backend = HookBackend::new(inner);
    let controller = Arc::new(SlowMutationController::new(plan));
    match plan.point {
        DelayPoint::Before => backend.set_before({
            let controller = controller.clone();
            move |operation| delay_selected(&controller, operation)
        }),
        DelayPoint::After => backend.set_after({
            let controller = controller.clone();
            // HookBackend has no per-call token, so selecting at completion
            // avoids assigning the delay to a different concurrent mutation.
            move |operation, _| delay_selected(&controller, operation)
        }),
    }
    (backend, controller)
}

/// Wraps a backend with a simulation-only hook that delays at most one
/// conditional mutation without serializing other operations.
pub(super) fn with_tape(
    inner: Arc<dyn Backend>,
    tape: Vec<u8>,
    seed: u64,
    timing: ProtocolTiming,
) -> Arc<dyn Backend> {
    let mut tape = Tape::new(tape, seed);
    let plan = SlowMutationPlan::from_tape(&mut tape, timing);
    with_plan(inner, plan).0
}

#[cfg(test)]
mod sim_tests {
    use std::num::NonZeroUsize;

    use glassdb_backend::{BackendError, Revision, memory::MemoryBackend};
    use glassdb_concurr::exec;

    use super::*;

    fn wrapper(
        inner: Arc<dyn Backend>,
        plan: SlowMutationPlan,
    ) -> (Arc<HookBackend>, Arc<SlowMutationController>) {
        with_plan(inner, plan)
    }

    #[test]
    fn delays_before_forwarding() {
        exec::block_on_with(exec::TapeScheduler::new(vec![0, 1]), 0, async {
            let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
            let (slow, _) = wrapper(
                inner.clone(),
                SlowMutationPlan {
                    ordinal: 0,
                    point: DelayPoint::Before,
                    duration: Duration::from_secs(10),
                },
            );
            let start = rt::Instant::now();
            let task = rt::spawn({
                let slow = slow.clone();
                async move { slow.write_if_not_exists("p", b"v".to_vec()).await }
            });

            rt::yield_now().await;
            assert!(matches!(inner.read("p").await, Err(BackendError::NotFound)));
            task.await.unwrap().unwrap();
            assert_eq!(start.elapsed(), Duration::from_secs(10));
            assert_eq!(inner.read("p").await.unwrap().contents, b"v");
        });
    }

    #[test]
    fn delays_after_the_mutation_lands() {
        exec::block_on_with(exec::TapeScheduler::new(vec![0, 1]), 0, async {
            let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
            let (slow, _) = wrapper(
                inner.clone(),
                SlowMutationPlan {
                    ordinal: 0,
                    point: DelayPoint::After,
                    duration: Duration::from_secs(10),
                },
            );
            let start = rt::Instant::now();
            let task = rt::spawn({
                let slow = slow.clone();
                async move { slow.write_if_not_exists("p", b"v".to_vec()).await }
            });

            rt::yield_now().await;
            assert_eq!(inner.read("p").await.unwrap().contents, b"v");
            task.await.unwrap().unwrap();
            assert_eq!(start.elapsed(), Duration::from_secs(10));
        });
    }

    #[test]
    fn only_mutations_consume_the_one_shot_ordinal() {
        exec::block_on_with(exec::TapeScheduler::new(vec![0, 1]), 0, async {
            let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
            let initial = inner
                .write_if_not_exists("p", b"v1".to_vec())
                .await
                .unwrap();
            let (slow, controller) = wrapper(
                inner.clone(),
                SlowMutationPlan {
                    ordinal: 1,
                    point: DelayPoint::Before,
                    duration: Duration::from_secs(10),
                },
            );

            slow.read("p").await.unwrap();
            slow.read_if_modified("p", &Revision::new("different"))
                .await
                .unwrap();
            slow.list("", None, NonZeroUsize::new(10).unwrap())
                .await
                .unwrap();
            let updated = slow.write_if("p", b"v2".to_vec(), &initial).await.unwrap();

            let start = rt::Instant::now();
            let delete = rt::spawn({
                let slow = slow.clone();
                async move { slow.delete_if("p", &updated).await }
            });
            rt::yield_now().await;
            assert!(controller.injected());
            assert_eq!(inner.read("p").await.unwrap().contents, b"v2");
            delete.await.unwrap().unwrap();
            assert_eq!(start.elapsed(), Duration::from_secs(10));

            slow.write_if_not_exists("q", b"v".to_vec()).await.unwrap();
            assert_eq!(inner.read("q").await.unwrap().contents, b"v");
        });
    }
}
