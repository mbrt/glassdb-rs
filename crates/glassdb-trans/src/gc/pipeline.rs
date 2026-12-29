//! Pipelined GC checks that share their leaf reads (ADR-078, ADR-079, ADR-131).

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use glassdb_concurr::rt;
use glassdb_data::TxId;
use glassdb_storage::{CurrentnessBarrier, Observation, transaction::TxRecord};

use super::PAGE_SIZE;
use super::reclaim::{GcEligibility, GcOutcome, Reclaimer};
use crate::error::TransError;
use crate::monitor::ProtocolTiming;

// Records that wait for an epoch hold only their observed record, not a check
// slot. Leaf reads are shared only when an epoch holds many records compared to
// the number of leaves they touch, so an epoch can be several LIST pages.
const MAX_EPOCH: usize = 8 * PAGE_SIZE;
// The longest wait of a forming epoch. The writers of a busy leaf confirm it many
// times in this time, so most checks of its records need no read of their own.
const MAX_EPOCH_WAIT: Duration = Duration::from_secs(1);

/// Returns how long a reclaimable candidate waits at most for others to join its
/// epoch. The wait delays the deletion of the record, so it is short compared to
/// the retention period of `timing`.
pub(super) fn epoch_wait(timing: ProtocolTiming) -> Duration {
    MAX_EPOCH_WAIT.min(timing.retention_period() / 16)
}

type StatusRead = BoxFuture<'static, (TxId, Result<GcEligibility, TransError>)>;
type ReferenceCheck = BoxFuture<'static, (TxId, Result<GcOutcome, TransError>)>;

/// A candidate that GC can reclaim if no leaf references it.
struct Reclaimable {
    tid: TxId,
    observation: Observation<TxRecord>,
    /// The bound of the reads that prove the absence of a reference. It follows
    /// the status read of this candidate (ADR-079).
    barrier: CurrentnessBarrier,
}

/// Runs GC checks with at most `limit` backend operations in flight.
///
/// A check first reads its candidate's status. A candidate that GC can reclaim
/// then waits for an epoch, whose reference checks start together. They share
/// their leaf reads, because a leaf read of the epoch starts after the barriers
/// of all its candidates. Each check completes independently of the others.
///
/// A forming epoch waits until it is full or [`epoch_wait`] ends. Meanwhile the
/// writers of a leaf can confirm its state after the barrier of a candidate. The
/// check then uses that state, and does not delay these writers with a read of
/// its own (ADR-131). A caller that waits for the outcomes, and has no more
/// candidates, calls [`CheckPipeline::flush`].
pub(super) struct CheckPipeline {
    reclaimer: Reclaimer,
    limit: NonZeroUsize,
    /// The longest wait of a forming epoch.
    pub(super) epoch_wait: Duration,
    queued: VecDeque<TxId>,
    flushed: bool,
    status_reads: FuturesUnordered<StatusRead>,
    forming: Vec<Reclaimable>,
    forming_since: Option<rt::Instant>,
    /// The candidates of the sealed epoch whose reference check has not started.
    sealed: VecDeque<Reclaimable>,
    reference_checks: FuturesUnordered<ReferenceCheck>,
}

impl CheckPipeline {
    pub(super) fn new(reclaimer: Reclaimer, limit: NonZeroUsize) -> Self {
        Self {
            epoch_wait: epoch_wait(reclaimer.timing()),
            reclaimer,
            limit,
            queued: VecDeque::new(),
            flushed: false,
            status_reads: FuturesUnordered::new(),
            forming: Vec::new(),
            forming_since: None,
            sealed: VecDeque::new(),
            reference_checks: FuturesUnordered::new(),
        }
    }

    pub(super) fn set_limit(&mut self, limit: NonZeroUsize) {
        self.limit = limit;
    }

    /// Queues the check of `tid`. It cancels an earlier flush.
    pub(super) fn push(&mut self, tid: TxId) {
        self.queued.push_back(tid);
        self.flushed = false;
    }

    /// Tells the pipeline that no more candidates come, so that the forming epoch
    /// can seal as soon as its status reads complete.
    pub(super) fn flush(&mut self) {
        self.flushed = true;
    }

    /// Reports whether no check is queued, running, or waiting for an epoch.
    pub(super) fn is_idle(&self) -> bool {
        self.queued.is_empty()
            && self.status_reads.is_empty()
            && self.forming.is_empty()
            && self.sealed.is_empty()
            && self.reference_checks.is_empty()
    }

    /// Returns the number of candidates whose check has not started.
    pub(super) fn queued(&self) -> usize {
        self.queued.len()
    }

    /// Reports whether the pipeline wants another candidate. It keeps about one
    /// round of queued candidates, so that it can refill a slot as soon as a
    /// check completes. A caller that chooses among its candidates then keeps
    /// the choice for every later one.
    pub(super) fn wants_candidates(&self) -> bool {
        self.queued.len() < self.limit.get()
    }

    /// Returns the number of backend checks in flight.
    pub(super) fn in_flight(&self) -> usize {
        self.status_reads.len() + self.reference_checks.len()
    }

    /// Returns the number of candidates that wait for a slot or an epoch.
    pub(super) fn waiting(&self) -> usize {
        self.queued.len() + self.forming.len() + self.sealed.len()
    }

    /// Returns the next completed check, or `None` when no check is left.
    ///
    /// Cancel-safe: dropping the future loses no completed status read or
    /// check.
    pub(super) async fn next(&mut self) -> Option<(TxId, Result<GcOutcome, TransError>)> {
        loop {
            self.refill();
            if self.is_idle() {
                return None;
            }
            let wait = self
                .forming_since
                .filter(|_| self.sealed.is_empty())
                .map(|since| {
                    (since + self.epoch_wait).saturating_duration_since(rt::Instant::now())
                });
            tokio::select! {
                biased;
                Some((tid, result)) = self.reference_checks.next(), if !self.reference_checks.is_empty() => {
                    self.refill();
                    return Some((tid, result));
                }
                Some((tid, result)) = self.status_reads.next(), if !self.status_reads.is_empty() => {
                    let outcome = match result {
                        Ok(GcEligibility::Ready(observation)) => {
                            self.forming_since.get_or_insert_with(rt::Instant::now);
                            // Barrier: after the proving read (the status read).
                            // A leaf state from after it shows each reference
                            // of this record (ADR-079).
                            let barrier = self.reclaimer.timeline.currentness_barrier();
                            self.forming.push(Reclaimable { tid, observation, barrier });
                            continue;
                        }
                        Ok(GcEligibility::Deferred(delay)) => Ok(GcOutcome::Deferred(delay)),
                        Ok(GcEligibility::Retained) => Ok(GcOutcome::Retained),
                        Ok(GcEligibility::Missing) => Ok(GcOutcome::Missing),
                        Ok(GcEligibility::Checked(outcome)) => Ok(outcome),
                        Err(error) => Err(error),
                    };
                    self.refill();
                    return Some((tid, outcome));
                }
                _ = rt::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
            }
        }
    }

    /// Gives every free slot to waiting work: first to the reference checks of
    /// a sealed epoch, then to the status reads of queued candidates.
    fn refill(&mut self) {
        self.seal_if_due();
        self.start_reference_checks();
        // The sealed epoch can drain above, which lets a due epoch seal before
        // new status reads take the slots.
        self.seal_if_due();
        self.start_reference_checks();
        self.start_status_reads();
    }

    /// Reports whether more candidates can still join the forming epoch.
    fn epoch_can_grow(&self) -> bool {
        let joining = self.forming.len() + self.status_reads.len();
        joining < MAX_EPOCH
            && (!self.status_reads.is_empty() || !self.queued.is_empty() || !self.flushed)
    }

    /// Seals the forming epoch when no earlier epoch waits for a slot, and the
    /// epoch is full, has waited long enough, or cannot grow.
    fn seal_if_due(&mut self) {
        let Some(since) = self.forming_since else {
            return;
        };
        if !self.sealed.is_empty() || (self.epoch_can_grow() && since.elapsed() < self.epoch_wait) {
            return;
        }
        self.sealed.extend(self.forming.drain(..));
        self.forming_since = None;
    }

    /// Gives free slots to the reference checks of the sealed epoch first, so
    /// that an epoch drains before the next one grows.
    fn start_reference_checks(&mut self) {
        while self.status_reads.len() + self.reference_checks.len() < self.limit.get()
            && let Some(candidate) = self.sealed.pop_front()
        {
            let reclaimer = self.reclaimer.clone();
            self.reference_checks.push(
                async move {
                    let Reclaimable {
                        tid,
                        observation,
                        barrier,
                    } = candidate;
                    // Yield so concurrent writers can publish observations
                    // that satisfy the barrier; otherwise GC adds backend reads
                    // for leaves those writers are already refreshing.
                    rt::yield_now().await;
                    let result = reclaimer.try_reclaim(&tid, &observation, barrier).await;
                    (tid, result)
                }
                .boxed(),
            );
        }
    }

    fn start_status_reads(&mut self) {
        while self.sealed.is_empty()
            && self.in_flight() < self.limit.get()
            && self.forming.len() + self.status_reads.len() < MAX_EPOCH
            && let Some(tid) = self.queued.pop_front()
        {
            let reclaimer = self.reclaimer.clone();
            self.status_reads.push(
                async move {
                    // Barrier: fresh state (the status of a candidate). A cached
                    // committed or aborted status is final, so the read serves
                    // it without a check. The barrier applies to the
                    // states that can change: a stale absence would report the
                    // candidate missing, and a stale pending or wounded state
                    // would decide its outcome.
                    let barrier = reclaimer.timeline.currentness_barrier();
                    let result = reclaimer.filter_candidate(&tid, barrier).await;
                    (tid, result)
                }
                .boxed(),
            );
        }
    }
}
