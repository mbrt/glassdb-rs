//! The writes of transaction records, and what a durable read proves after a
//! write without a clear result (ADR-009, ADR-057).

use std::sync::Arc;

use glassdb_concurr::{Backoff, rt};
use glassdb_data::TxId;
use glassdb_storage::transaction::{
    TxCommitStatus, TxLifecycleRelation, TxRecord, TxRecordState, TxRecordStore, TxStatus,
};
use glassdb_storage::{Observation, Requirement, StorageError};

use super::local_txs::LocalTxs;
use super::owner::{AbortTransition, PendingWrite};
use super::{ProtocolTiming, TxRecoveryManifest, in_doubt, not_owned};
use crate::error::TransError;
use crate::retry_timing::RetryTiming;

/// Writes the transaction records of one database instance, and records each
/// state that it observes in [`LocalTxs`].
pub(super) struct RecordWrites {
    pub(super) tx_records: TxRecordStore,
    pub(super) local: Arc<LocalTxs>,
    pub(super) retry: RetryTiming,
    pub(super) timing: ProtocolTiming,
}

impl RecordWrites {
    /// Persists the commit decision and resolves in-doubt mutations while its
    /// durable record can still be read back (ADR-009, ADR-057).
    pub(super) async fn persist_committed_record(
        &self,
        mut record: TxRecord,
    ) -> Result<(), CommitWriteError> {
        let tid = &record.id;
        record.status = TxCommitStatus::Committed;
        let mut expected = self.local.owned(tid, |tx| tx.last_observation()).flatten();

        let mut attempts = CommitAttempts {
            saw_pending: expected.as_ref().is_some_and(|observed| {
                observed
                    .value()
                    .is_some_and(|stored| stored.status == TxCommitStatus::Pending)
            }),
            create_may_land: false,
            write_may_land: false,
        };
        // The block keeps every early return inside it, so every error reports
        // a create that may still land.
        let result: Result<(), TransError> = async {
            let mut backoff = self.retry.wait.backoff();
            loop {
                let started_at = rt::Instant::now();
                let attempt = match &expected {
                    Some(observed) => self.tx_records.set_if(&record, observed).await,
                    None => self.tx_records.set(&record).await,
                };
                let failure = match attempt {
                    Ok(observed) => {
                        self.local.record_durable_observation(tid, &observed);
                        return Ok(());
                    }
                    // A clean rejection proves this write did not land. An
                    // unavailable result does not, so its read-back is bounded by
                    // the record's reclamation horizon.
                    Err(StorageError::Precondition) => CommitWriteFailure::Rejected,
                    Err(StorageError::Unavailable(_)) => {
                        attempts.note_in_doubt(expected.is_none());
                        CommitWriteFailure::InDoubt { started_at }
                    }
                    Err(error) => return Err(error.into()),
                };
                let rejected = matches!(failure, CommitWriteFailure::Rejected);
                let status = match failure {
                    CommitWriteFailure::Rejected => {
                        self.read_tx_status_retrying_unavailable(tid, &mut backoff)
                            .await?
                    }
                    CommitWriteFailure::InDoubt { started_at } => {
                        self.read_in_doubt_commit_before_reclaim(tid, &mut backoff, started_at)
                            .await?
                    }
                };

                let record_state = TxRecordState::from_observation(&status.observation);
                match classify_commit_observation(record_state, attempts)? {
                    CommitResolution::Committed => {
                        self.local
                            .record_durable_observation(tid, &status.observation);
                        return Ok(());
                    }
                    CommitResolution::Reclaimed => {
                        // The blind wound says less than this owner knows: the
                        // identity committed, and GC reclaimed its record.
                        self.local.statuses.note_reclaimed(tid);
                        return Ok(());
                    }
                    CommitResolution::AlreadyFinalized => {
                        self.local
                            .record_durable_observation(tid, &status.observation);
                        return Err(TransError::AlreadyFinalized);
                    }
                    CommitResolution::InDoubt => {
                        return Err(in_doubt(format!(
                            "transaction {tid} record was reclaimed while its outcome was in doubt"
                        )));
                    }
                    CommitResolution::Retry => {
                        // Pending proves only that the preceding attempt had not
                        // landed yet. If it lands later, the next write is rejected
                        // and its read-back decides the outcome.
                        expected = Some(status.observation);
                        attempts.saw_pending = true;
                        // Only this owner writes a pending record, and its
                        // lease refresh stopped before the first attempt. So a
                        // rejection lost to an earlier pending write of this
                        // owner: a refresh in flight, or an in-doubt write that
                        // landed late. No refresh follows, so write again at
                        // once. A backoff wait lets the lease expire, and a
                        // peer then wounds the transaction.
                        if !rejected {
                            rt::sleep(backoff.next_delay()).await;
                        }
                    }
                }
            }
        }
        .await;
        result.map_err(|error| attempts.failure(tid, error))
    }

    /// Advances an abort-side lifecycle transition from an exact observation.
    pub(super) async fn advance_abort_transition(
        &self,
        tid: &TxId,
        expected: &Observation<TxRecord>,
        transition: AbortTransition,
        recovery: &TxRecoveryManifest,
    ) -> Result<(TxStatus, bool), TransError> {
        let mut expected = expected.clone();
        let mut backoff = self.retry.wait.backoff();
        loop {
            let current = TxStatus::from_observation(expected.clone());
            let record_state = TxRecordState::from_observation(&current.observation);
            let target = match classify_abort_observation(transition, record_state) {
                AbortObservationAction::Settled => {
                    self.local
                        .record_durable_observation(tid, &current.observation);
                    return Ok((current, false));
                }
                AbortObservationAction::Write(target) => target,
            };
            let abort_record = build_abort_record(tid, target, recovery);
            let r = if expected.is_absent() {
                self.tx_records.set(&abort_record).await
            } else {
                self.tx_records.set_if(&abort_record, &expected).await
            };
            match r {
                Ok(observed) => {
                    self.local.record_durable_observation(tid, &observed);
                    return Ok((TxStatus::from_observation(observed), true));
                }
                Err(StorageError::Precondition) => {
                    // The revision moved under us (a commit, a pending-record
                    // refresh, or another abort). A clean rejection is not
                    // retried here: lease-based callers must treat a refresh as
                    // proof of liveness, while wound-wait decides separately to
                    // retry it.
                    let st = self
                        .read_tx_status_retrying_unavailable(tid, &mut backoff)
                        .await?;
                    self.local.record_durable_observation(tid, &st.observation);
                    return Ok((st, false));
                }
                // In-doubt: the abort write may or may not have landed. Forcing
                // a not-yet-final record to an abort-side state is idempotent and
                // convergent, so it is always safe to retry (ADR-009). This is
                // what keeps a lost ack on a wound (or on an expired-tx abort)
                // from escaping the locker as a `failed locking` error: a
                // pre-commit outcome must be recovered in place, never surfaced
                // to the caller. The observation table decides whether the
                // read-back is settled or should be retried.
                Err(StorageError::Unavailable(_)) => {
                    let st = self
                        .read_tx_status_retrying_unavailable(tid, &mut backoff)
                        .await?;
                    self.local.record_durable_observation(tid, &st.observation);
                    let record_state = TxRecordState::from_observation(&st.observation);
                    if classify_abort_observation(transition, record_state)
                        == AbortObservationAction::Settled
                    {
                        return Ok((st, false));
                    }
                    expected = st.observation;
                }
                Err(e) => return Err(e.into()),
            }
            rt::sleep(backoff.next_delay()).await;
        }
    }

    pub(super) async fn read_tx_status_retrying_unavailable(
        &self,
        tid: &TxId,
        backoff: &mut Backoff,
    ) -> Result<TxStatus, TransError> {
        loop {
            match self
                .tx_records
                .commit_status_at(tid, self.local.statuses.current_requirement())
                .await
            {
                Ok(status) => return Ok(status),
                Err(StorageError::Unavailable(_)) => {
                    rt::sleep(backoff.next_delay()).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub(super) async fn persist_pending_tx(&self, tid: &TxId) -> Result<(), TransError> {
        let mut backoff = self.retry.wait.backoff();
        loop {
            let write = self
                .local
                .owned(tid, |tx| tx.next_pending_write(tid, false))
                .ok_or_else(not_owned)??
                .ok_or(TransError::AlreadyFinalized)?;
            match self.write_pending(&write).await {
                Ok(observed) => {
                    self.local.record_durable_observation(tid, &observed);
                    return Ok(());
                }
                Err(StorageError::Precondition) => {
                    // Proof for a pending record: conditional mutation. The
                    // rejection keeps a newer cached state, so this load finds
                    // the write that won without a backend read when it came
                    // through this instance. Proof for a final record: stable
                    // fact.
                    let mut status = self
                        .tx_records
                        .commit_status_at(tid, Requirement::ANY)
                        .await?;
                    if status.observation.is_absent() {
                        // Proof for a missing record: a read at the current
                        // requirement.
                        status = self
                            .tx_records
                            .commit_status_at(tid, self.local.statuses.current_requirement())
                            .await?;
                    }
                    // An absent object was reclaimed rather than never written,
                    // and GC only deletes a final one. This write only ever
                    // stamps `pending`, so it cannot have been the reclaimed
                    // final status: the transaction is durably dead and must
                    // not be re-created over its own tombstone.
                    if status.status().is_some_and(TxCommitStatus::is_final)
                        || status.observation.is_absent()
                    {
                        self.local
                            .record_durable_observation(tid, &status.observation);
                        return Err(TransError::AlreadyFinalized);
                    }
                    self.local
                        .record_durable_observation(tid, &status.observation);
                    // Only this owner writes a pending record, so the write
                    // that won is not contention: write again at once. A
                    // backoff wait lets the next lease refresh start first,
                    // and the write can then lose every time.
                    continue;
                }
                Err(StorageError::Unavailable(_)) => {}
                Err(error) => return Err(error.into()),
            }
            rt::sleep(backoff.next_delay()).await;
        }
    }

    /// Background lease refresher (ADR-021/ADR-024). Under hold-and-wait a live
    /// transaction can block while holding locks for far longer than the
    /// configured pending timeout, so this loop keeps its lease fresh until the
    /// transaction commits or aborts (`should_refresh` flips). It is
    /// load-bearing: when no pending record has been observed, its first write
    /// creates one with create-if-absent semantics (ADR-024). If another owner
    /// path already persisted the record, the refresher reuses that exact
    /// observation and starts directly with a CAS. Every later refresh
    /// CAS-bumps the `timestamp` halfway through each pending interval.
    ///
    /// Create-if-absent is what keeps lazy materialization wound-safe: if an
    /// older peer already wounded this transaction (wrote a `wounded` record)
    /// before it materialized its own pending record, the create loses, the
    /// refresher observes the final status, stops, and the owner's commit fails
    /// — it can never resurrect itself over a wound. A later refresh CAS that
    /// finds `Wounded` or `Aborted` observes the same final decision.
    /// Transient backend failures (in-doubt, unavailable) are retried rather
    /// than abandoning the lease, since re-applying a pending refresh is
    /// idempotent and convergent (ADR-009).
    pub(super) async fn refresh_pending(&self, tid: TxId) {
        if self.local.owned(&tid, |tx| tx.should_refresh()) != Some(true) {
            return;
        }

        loop {
            rt::sleep(self.timing.refresh_interval()).await;
            let write = match self
                .local
                .owned(&tid, |tx| tx.next_pending_write(&tid, true))
            {
                Some(Ok(Some(write))) => write,
                Some(Ok(None) | Err(_)) | None => return,
            };
            match self.write_pending(&write).await {
                Ok(observed) => {
                    self.local.record_durable_observation(&tid, &observed);
                }
                // The create lost (object already exists) or the revision
                // moved under us. Re-read: a final status is a wound (or a race
                // we lost) — stop and let the owner observe it; a still-pending
                // status means we adopt its revision and keep refreshing.
                Err(StorageError::Precondition) => {
                    match self
                        .tx_records
                        .commit_status_at(&tid, self.local.statuses.current_requirement())
                        .await
                    {
                        Ok(st) if st.status().is_some_and(TxCommitStatus::is_final) => {
                            self.local.record_durable_observation(&tid, &st.observation);
                            return;
                        }
                        // Reclaimed: the record went final and was collected,
                        // so this lease is over. There is nothing left to
                        // refresh and re-creating it would resurrect a dead
                        // transaction, so stop and let the owner's own commit
                        // establish the outcome.
                        Ok(st) if st.observation.is_absent() => return,
                        Ok(st) => self.local.record_durable_observation(&tid, &st.observation),
                        // Couldn't read it back; retry on the next cycle.
                        Err(_) => {}
                    }
                }
                // In-doubt or other transient failures: keep the lease alive by
                // retrying on the next cycle rather than abandoning a live
                // holder's locks to false reclamation.
                Err(_) => {}
            }
        }
    }

    /// Reads back an in-doubt commit write, giving up before its record usually
    /// becomes reclaimable.
    ///
    /// Correctness does not depend on this deadline: a missing record is always
    /// classified as in doubt. The deadline makes that outcome rare. GC
    /// reclaims a final transaction record only after its safety horizon has
    /// elapsed since the timestamp that write stamped (ADR-022), and that
    /// timestamp is never earlier than the attempt that may have landed it.
    /// Measuring from the attempt and omitting the skew allowance leaves at
    /// least GC's skew allowance, unless the owner pauses for longer.
    async fn read_in_doubt_commit_before_reclaim(
        &self,
        tid: &TxId,
        backoff: &mut Backoff,
        attempt_started: rt::Instant,
    ) -> Result<TxStatus, TransError> {
        // The deadline starts with the write because time spent waiting for its
        // in-doubt response also consumes the record's safety horizon.
        let remaining = self
            .timing
            .pending_timeout()
            .saturating_sub(attempt_started.elapsed());
        if remaining.is_zero() {
            return Err(in_doubt("commit recovery deadline expired"));
        }
        tokio::select! {
            // A status that arrives at the deadline is too late to decide the outcome.
            biased;
            _ = rt::sleep(remaining) => Err(in_doubt("commit recovery deadline expired")),
            status = self.read_tx_status_retrying_unavailable(tid, backoff) => status,
        }
    }

    /// Sends a pending write from
    /// [`super::owner::OwnedTxRuntime::next_pending_write`]. A create leaves the
    /// count of creates that can land only when it landed or was rejected.
    async fn write_pending(
        &self,
        write: &PendingWrite,
    ) -> Result<Observation<TxRecord>, StorageError> {
        let Some(observed) = &write.expected else {
            let result = self.tx_records.set(&write.record).await;
            if matches!(result, Ok(_) | Err(StorageError::Precondition)) {
                self.local
                    .owned(&write.record.id, |tx| tx.finish_pending_create());
            }
            return result;
        };
        self.tx_records.set_if(&write.record, observed).await
    }
}

/// A failure to persist the committed record.
pub(super) struct CommitWriteError {
    pub(super) error: TransError,
    /// A create of the record ended in doubt, so it can still land.
    pub(super) create_may_land: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AbortObservationAction {
    Settled,
    Write(TxCommitStatus),
}

#[derive(Clone, Copy)]
enum CommitWriteFailure {
    Rejected,
    InDoubt { started_at: rt::Instant },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitResolution {
    Committed,
    /// The commit landed, and GC reclaimed its record.
    Reclaimed,
    Retry,
    AlreadyFinalized,
    InDoubt,
}

/// Builds an abort-side transaction record. An `Aborted` record keeps
/// `recovery`, the manifest that GC needs to release the effects of the
/// identity.
fn build_abort_record(
    tid: &TxId,
    target: TxCommitStatus,
    recovery: &TxRecoveryManifest,
) -> TxRecord {
    debug_assert!(matches!(
        target,
        TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded
    ));
    let mut abort_record = TxRecord::new(*tid, target);
    // Only the owner writes `Aborted`, and its own manifest is newer than the
    // stored one. GC reads nothing of a `Wounded` record past its status, so
    // a wound holds no manifest (ADR-095).
    if target == TxCommitStatus::Aborted {
        recovery.clone().apply_to(&mut abort_record);
    }
    abort_record
}

/// Selects the abort-side action justified by one durable observation.
fn classify_abort_observation(
    transition: AbortTransition,
    current: TxRecordState,
) -> AbortObservationAction {
    let (desired, target) = match transition {
        AbortTransition::Acknowledge => (TxRecordState::Aborted, TxCommitStatus::Aborted),
        // A wound that creates the record is blind (ADR-104).
        AbortTransition::EnsureWounded | AbortTransition::WoundIfPresent
            if current == TxRecordState::Missing =>
        {
            (TxRecordState::BlindWounded, TxCommitStatus::BlindWounded)
        }
        AbortTransition::EnsureWounded | AbortTransition::WoundIfPresent => {
            (TxRecordState::Wounded, TxCommitStatus::Wounded)
        }
    };
    if transition == AbortTransition::WoundIfPresent && current == TxRecordState::Missing {
        return AbortObservationAction::Settled;
    }
    match current.relation_to(desired) {
        // A blind wound and a wound over a pending record both settle a wound.
        TxLifecycleRelation::Same | TxLifecycleRelation::Blocks => AbortObservationAction::Settled,
        TxLifecycleRelation::CanAdvance => AbortObservationAction::Write(target),
        TxLifecycleRelation::Invalid => {
            unreachable!("the wound target follows from the observed state")
        }
    }
}

/// What the owner knows about its earlier attempts to write the committed
/// record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CommitAttempts {
    /// The owner saw its own pending record. GC never deletes a pending
    /// record, so a later empty path proves that this commit landed.
    saw_pending: bool,
    /// An earlier create of the committed record was in doubt.
    create_may_land: bool,
    /// An earlier write of the committed record was in doubt, so it can have
    /// landed.
    write_may_land: bool,
}

impl CommitAttempts {
    /// Notes an attempt that ended in doubt. `create` tells whether it was a
    /// create of the record.
    fn note_in_doubt(&mut self, create: bool) {
        self.create_may_land |= create;
        self.write_may_land = true;
    }

    /// Returns the failure of the commit of `tid` that ends with `error`.
    ///
    /// After a write that can have landed, only a final record that proves
    /// another outcome is definitive. Any other failure leaves the commit in
    /// doubt.
    fn failure(self, tid: &TxId, error: TransError) -> CommitWriteError {
        let error = match error {
            error if !self.write_may_land => error,
            TransError::AlreadyFinalized | TransError::Storage(StorageError::Unavailable(_)) => {
                error
            }
            error => in_doubt(format!(
                "transaction {tid} commit outcome is unknown after an in-doubt write: {}",
                with_sources(&error)
            )),
        };
        CommitWriteError {
            error,
            create_may_land: self.create_may_land,
        }
    }
}

/// Classifies what a durable read proves after a committed-record write did not
/// return success.
///
/// A missing record is in doubt even after a clean rejection: GC deleted a
/// final record, and during a commit the only final record that GC can delete
/// is this owner's own `Committed` record from an earlier attempt that was in
/// doubt. A peer writes a wound, which GC keeps. No acknowledgement as `Aborted`
/// lands during the commit write: [`super::owner::OwnerLifecycle::close`] refuses it to a
/// preemption, and the owner aborts only after its commit recovery ends.
///
/// A blind wound landed at an empty path (ADR-104). If the owner saw its own
/// pending record, only the reclaimed `Committed` record of this owner can have
/// emptied the path. Otherwise the wound landed before the first create of the
/// committed record, unless a create was in doubt: then it is in doubt, as for a
/// missing record.
fn classify_commit_observation(
    current: TxRecordState,
    attempts: CommitAttempts,
) -> Result<CommitResolution, TransError> {
    match (current.relation_to(TxRecordState::Committed), current) {
        (TxLifecycleRelation::Same, TxRecordState::Committed) => Ok(CommitResolution::Committed),
        (TxLifecycleRelation::Blocks, TxRecordState::Aborted | TxRecordState::Wounded) => {
            Ok(CommitResolution::AlreadyFinalized)
        }
        (TxLifecycleRelation::Blocks, TxRecordState::BlindWounded) if attempts.saw_pending => {
            Ok(CommitResolution::Reclaimed)
        }
        (TxLifecycleRelation::Blocks, TxRecordState::BlindWounded) if attempts.create_may_land => {
            Ok(CommitResolution::InDoubt)
        }
        (TxLifecycleRelation::Blocks, TxRecordState::BlindWounded) => {
            Ok(CommitResolution::AlreadyFinalized)
        }
        (TxLifecycleRelation::CanAdvance, TxRecordState::Pending) => Ok(CommitResolution::Retry),
        (TxLifecycleRelation::CanAdvance, TxRecordState::Missing) => Ok(CommitResolution::InDoubt),
        _ => Err(TransError::other(
            "transaction lifecycle relation cannot resolve a commit",
        )),
    }
}

/// Returns the message of `error` and of its sources. An in-doubt error has no
/// source, so its message must keep the chain.
fn with_sources(error: &TransError) -> String {
    let mut message = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abort_observation_classification_matches_the_protocol() {
        let acknowledge = AbortTransition::Acknowledge;
        let ensure_wounded = AbortTransition::EnsureWounded;
        let wound_if_present = AbortTransition::WoundIfPresent;

        for transition in [acknowledge, ensure_wounded, wound_if_present] {
            assert_eq!(
                classify_abort_observation(transition, TxRecordState::Committed),
                AbortObservationAction::Settled
            );
            assert_eq!(
                classify_abort_observation(transition, TxRecordState::Aborted),
                AbortObservationAction::Settled
            );
        }

        assert_eq!(
            classify_abort_observation(acknowledge, TxRecordState::Wounded),
            AbortObservationAction::Write(TxCommitStatus::Aborted)
        );
        for transition in [ensure_wounded, wound_if_present] {
            assert_eq!(
                classify_abort_observation(transition, TxRecordState::Wounded),
                AbortObservationAction::Settled
            );
        }

        assert_eq!(
            classify_abort_observation(acknowledge, TxRecordState::Pending),
            AbortObservationAction::Write(TxCommitStatus::Aborted)
        );
        for transition in [ensure_wounded, wound_if_present] {
            assert_eq!(
                classify_abort_observation(transition, TxRecordState::Pending),
                AbortObservationAction::Write(TxCommitStatus::Wounded)
            );
        }

        assert_eq!(
            classify_abort_observation(acknowledge, TxRecordState::Missing),
            AbortObservationAction::Write(TxCommitStatus::Aborted)
        );
        assert_eq!(
            classify_abort_observation(ensure_wounded, TxRecordState::Missing),
            AbortObservationAction::Write(TxCommitStatus::BlindWounded)
        );
        assert_eq!(
            classify_abort_observation(wound_if_present, TxRecordState::Missing),
            AbortObservationAction::Settled
        );
    }

    #[test]
    fn commit_observation_classification_matches_the_protocol() {
        use CommitResolution::{AlreadyFinalized, Committed, InDoubt, Reclaimed, Retry};
        for saw_pending in [false, true] {
            for create_may_land in [false, true] {
                let attempts = CommitAttempts {
                    saw_pending,
                    create_may_land,
                    write_may_land: create_may_land,
                };
                let classify = |state| classify_commit_observation(state, attempts).unwrap();
                assert_eq!(classify(TxRecordState::Committed), Committed);
                assert_eq!(classify(TxRecordState::Aborted), AlreadyFinalized);
                // A wound over a pending record fenced the commit.
                assert_eq!(classify(TxRecordState::Wounded), AlreadyFinalized);
                assert_eq!(classify(TxRecordState::Pending), Retry);
                // GC deleted a final record. It can be this owner's own commit
                // from an earlier attempt, even if the latest attempt was a
                // clean rejection.
                assert_eq!(classify(TxRecordState::Missing), InDoubt);
                // A blind wound landed at an empty path. GC never deletes a
                // pending record, so after one only the reclaimed commit of
                // this owner can have emptied the path. Without one, the wound
                // is as ambiguous as a missing record if a create was in doubt.
                let blind = if saw_pending {
                    Reclaimed
                } else if create_may_land {
                    InDoubt
                } else {
                    AlreadyFinalized
                };
                assert_eq!(classify(TxRecordState::BlindWounded), blind, "{attempts:?}");
            }
        }
    }
}
