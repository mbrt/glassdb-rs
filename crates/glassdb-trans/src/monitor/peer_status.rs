//! The status of the transactions that other database instances own.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use glassdb_concurr::RetrySchedule;
use glassdb_concurr::rt::{self, WallClock, WallTime};
use glassdb_data::TxId;
use glassdb_storage::transaction::{
    TxCommitStatus, TxRecord, TxRecordState, TxRecordStore, TxStatus,
};
use glassdb_storage::{Observation, Requirement};

use super::local_txs::{LocalTxs, RemoteLivenessDecision};
use super::owner::AbortTransition;
use super::record_writes::RecordWrites;
use super::status_evidence::TxStatusEvidence;
use super::{MonitorStats, ProtocolTiming, TxRecoveryManifest};
use crate::error::TransError;
use crate::gc_hints::GcHints;

/// Resolves the status of a transaction from its record, and decides whether
/// its owner is still alive. It wounds an identity whose owner made no progress
/// for one pending timeout. Local owner state has precedence over the record.
pub(super) struct PeerStatus {
    tx_records: TxRecordStore,
    local: Arc<LocalTxs>,
    writes: Arc<RecordWrites>,
    holder_poll: RetrySchedule,
    timing: ProtocolTiming,
    clock: WallClock,
    // Reports the wounds whose lock sets GC must release.
    gc_hints: GcHints,
    expiries: ExpiryCounters,
}

impl PeerStatus {
    pub(super) fn new(
        tx_records: TxRecordStore,
        local: Arc<LocalTxs>,
        writes: Arc<RecordWrites>,
        holder_poll: RetrySchedule,
        timing: ProtocolTiming,
        gc_hints: GcHints,
    ) -> Self {
        Self {
            tx_records,
            local,
            writes,
            holder_poll,
            timing,
            clock: WallClock::new(timing.max_clock_skew()),
            gc_hints,
            expiries: ExpiryCounters::default(),
        }
    }

    /// Returns the liveness decisions since the previous sample.
    pub(super) fn take_stats(&self) -> MonitorStats {
        self.expiries.take()
    }

    /// Resolves status at the requested bound together with its exact evidence.
    pub(super) async fn resolve_tx_status_at(
        &self,
        tid: &TxId,
        requirement: Requirement,
    ) -> Result<TxStatusEvidence, TransError> {
        if let Some(evidence) = self.local.owned(tid, |tx| tx.status_evidence()).flatten() {
            return Ok(evidence);
        }
        if let Some(status) = self.local.statuses.get(tid) {
            return Ok(TxStatusEvidence::cached_final(status));
        }
        let status = self.tx_records.commit_status_at(tid, requirement).await?;
        self.resolve_remote_tx_status(tid, status).await
    }

    /// See [`super::Monitor::persisted_status`].
    pub(super) async fn resolve_persisted_status(
        &self,
        tid: &TxId,
    ) -> Result<TxCommitStatus, TransError> {
        if let Some(evidence) = self.local.owned(tid, |tx| tx.status_evidence()).flatten() {
            return Ok(evidence.status());
        }
        if let Some(status) = self.local.statuses.get(tid) {
            return Ok(status);
        }
        let requirement = self.local.statuses.current_requirement();
        let status = self.tx_records.commit_status_at(tid, requirement).await?;
        if status.observation.is_absent() {
            self.local.statuses.note_ended(tid);
            return Ok(TxCommitStatus::Aborted);
        }
        Ok(self.resolve_remote_tx_status(tid, status).await?.status())
    }

    pub(super) async fn fetch_remote_tx_status(
        &self,
        tid: &TxId,
    ) -> Result<TxStatusEvidence, TransError> {
        self.resolve_tx_status_at(tid, self.local.statuses.current_requirement())
            .await
    }

    /// Waits until the state of `tid` changes, and polls the record of a
    /// foreign identity.
    pub(super) async fn wait_for_tx_change(self: &Arc<Self>, tid: &TxId) {
        let (changed, must_poll) = self.local.add_waiter(tid);
        if must_poll {
            let peers = self.clone();
            let tid = *tid;
            // Detached poller: it terminates either when the tx finalizes (final
            // status or a fetch error) or when every caller has dropped its
            // `await_tx_final` future.
            rt::spawn(async move {
                peers.poll_tx_status_with_liveness(&tid).await;
            });
        }
        let _ = changed.await;
    }

    /// Conditionally pins an exact foreign transaction observation as wounded.
    /// The boolean reports a confirmed state change made by this call.
    pub(super) async fn try_wound_observed(
        &self,
        tid: &TxId,
        expected: &Observation<TxRecord>,
    ) -> Result<(TxStatus, bool), TransError> {
        self.writes
            .advance_abort_transition(
                tid,
                expected,
                AbortTransition::EnsureWounded,
                &TxRecoveryManifest::default(),
            )
            .await
    }

    /// Gives GC the lock list of the pending record `pending` that this
    /// instance wounded after its lease expired. The owner is probably gone
    /// and will not acknowledge. The list can be older than the lock set of
    /// the owner, so the release can miss locks (ADR-095).
    ///
    /// Only the instance whose wound write was confirmed gives the list. A
    /// wound write that was in doubt and landed reads back as an existing
    /// wound, so its release is lost.
    fn release_expired_locks(&self, tid: &TxId, pending: &Observation<TxRecord>) {
        let Some(record) = pending.value() else {
            return;
        };
        if record.locks.is_empty() {
            return;
        }
        self.local
            .history(tid, |history| history.pin_locks(tid, record.locks.clone()));
        self.gc_hints.schedule(*tid);
    }

    async fn resolve_remote_tx_status(
        &self,
        tid: &TxId,
        status: TxStatus,
    ) -> Result<TxStatusEvidence, TransError> {
        // The backend read is outside the runtime-state lock. A local owner may
        // have registered the identity while it was in flight; ownership takes
        // precedence over foreign liveness tracking.
        if let Some(evidence) = self.local.owned(tid, |tx| tx.status_evidence()).flatten() {
            return Ok(evidence);
        }

        match TxRecordState::from_observation(&status.observation) {
            TxRecordState::Missing => self.resolve_missing_tx(tid, status).await,
            TxRecordState::Pending => self.resolve_pending_tx(tid, status).await,
            TxRecordState::Wounded
            | TxRecordState::BlindWounded
            | TxRecordState::Committed
            | TxRecordState::Aborted => {
                self.local
                    .record_durable_observation(tid, &status.observation);
                Ok(TxStatusEvidence::observed(status))
            }
        }
    }

    async fn resolve_pending_tx(
        &self,
        tid: &TxId,
        status: TxStatus,
    ) -> Result<TxStatusEvidence, TransError> {
        match self.check_remote_liveness(tid, status.last_update) {
            RemoteLivenessDecision::Owned(evidence) => Ok(evidence),
            RemoteLivenessDecision::Live => Ok(TxStatusEvidence::observed(status)),
            RemoteLivenessDecision::Expired => {
                self.expiries.lease.fetch_add(1, Ordering::Relaxed);
                let (wounded, changed) = self.try_wound_observed(tid, &status.observation).await?;
                if changed {
                    self.release_expired_locks(tid, &status.observation);
                }
                Ok(TxStatusEvidence::observed(wounded))
            }
        }
    }

    /// Observes the last refresh of the holder `tid` (see
    /// [`LocalTxs::check_remote_liveness`]).
    fn check_remote_liveness(
        &self,
        tid: &TxId,
        last_refresh: Option<WallTime>,
    ) -> RemoteLivenessDecision {
        self.local
            .check_remote_liveness(tid, last_refresh, |observation| {
                self.clock.least_age(observation) > self.timing.pending_timeout()
            })
    }

    async fn resolve_missing_tx(
        &self,
        tid: &TxId,
        status: TxStatus,
    ) -> Result<TxStatusEvidence, TransError> {
        match self.check_remote_liveness(tid, None) {
            RemoteLivenessDecision::Owned(evidence) => return Ok(evidence),
            RemoteLivenessDecision::Live => return Ok(TxStatusEvidence::observed(status)),
            RemoteLivenessDecision::Expired => {}
        }

        // The record must appear within one observer-relative timeout. Re-read
        // at the boundary so a concurrently created pending or final record is
        // never used as the expected side of an absence-based wound.
        let refreshed = self
            .tx_records
            .commit_status_at(tid, self.local.statuses.current_requirement())
            .await?;
        if refreshed.observation.is_absent() {
            self.expiries.missing_record.fetch_add(1, Ordering::Relaxed);
            let (wounded, _) = self.try_wound_observed(tid, &refreshed.observation).await?;
            return Ok(TxStatusEvidence::observed(wounded));
        }
        match TxRecordState::from_observation(&refreshed.observation) {
            TxRecordState::Pending => self.resolve_pending_tx(tid, refreshed).await,
            TxRecordState::Wounded
            | TxRecordState::BlindWounded
            | TxRecordState::Committed
            | TxRecordState::Aborted => {
                self.local
                    .record_durable_observation(tid, &refreshed.observation);
                Ok(TxStatusEvidence::observed(refreshed))
            }
            TxRecordState::Missing => Err(TransError::other(
                "present transaction read normalized to a missing record",
            )),
        }
    }

    /// Polls the remote tx status until it finalizes, a fetch fails, or every
    /// caller has dropped its `await_tx_final` future (signalled by closed
    /// `oneshot::Sender`s in the waiters list). The latter is the future-drop
    /// equivalent of the per-call cancellation contexts the Go original used.
    ///
    /// [`super::Monitor::await_tx_final`] re-resolves after every wake, so the poller
    /// only needs to wake its waiters when it stops. Each waiter resolved the
    /// status just before it registered, so the first fetch comes after one
    /// backoff.
    async fn poll_tx_status_with_liveness(&self, tid: &TxId) {
        let mut backoff = self.holder_poll.backoff();
        let finalized = loop {
            rt::sleep(backoff.next_delay()).await;
            if !self.local.retain_live_waiters(tid) {
                break false;
            }
            let evidence = match self.fetch_remote_tx_status(tid).await {
                Err(_) => break false,
                Ok(evidence) => evidence,
            };
            if evidence.status().is_final() {
                break true;
            }
        };
        self.local.finish_status_poll(tid, finalized);
    }
}

/// The liveness decisions that [`MonitorStats`] reports.
#[derive(Default)]
struct ExpiryCounters {
    lease: AtomicU64,
    missing_record: AtomicU64,
}

impl ExpiryCounters {
    fn take(&self) -> MonitorStats {
        MonitorStats {
            lease_expiries: self.lease.swap(0, Ordering::Relaxed),
            missing_record_expiries: self.missing_record.swap(0, Ordering::Relaxed),
            ..MonitorStats::default()
        }
    }
}
