//! What one database instance knows of transactions, without backend I/O.

use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Mutex, MutexGuard};

use glassdb_concurr::rt::{self, WallTime, WallTimeObservation};
use glassdb_concurr::shard::Sharded;
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxStatus};
use glassdb_storage::{Observation, Requirement, Timeline};
use hashlink::{LinkedHashMap, LinkedHashSet};
use tokio::sync::oneshot;

use super::final_status::{FinalStatusCache, KnownFinal};
use super::owner::{
    AbortTransition, CommitWrite, OwnedTxRuntime, OwnerAdmission, OwnerClosePlan, OwnerCloseReason,
    OwnerLifecycle, RefreshState, TxStatusEntry,
};
use super::{LOCAL_RETENTION, MonitorStats, TxRecoveryManifest};
use crate::error::TransError;

const FINAL_STATUS_CACHE_SIZE: usize = 16384;

/// The recent local identities that one database instance keeps. At a rate of
/// owner operations that fills it before [`LOCAL_RETENTION`], the oldest
/// identities stop being local early. Read-only identities fill it too, but no
/// leaf entry names them as its writer.
const MAX_RECENT_LOCAL: usize = 65_536;

/// The retired identities without a record that one database instance keeps.
/// When it is full, the oldest identity loses its retirement proof, and a
/// wound of it stays pinned.
const MAX_RETIRED_WITHOUT_RECORD: usize = 65_536;

/// The number of lock sets of identities that one database instance pinned as
/// wounded and keeps until GC releases them. A set is the lock set of an
/// identity that this instance owned and pinned, or the lock list of the
/// pending record of an identity that it wounded after its lease expired. That
/// list can be older than the lock set of its owner. The limit is on the count
/// of sets, not on their size. When it is full, the oldest set is dropped, and
/// its locks stay until a writer on the same key removes them.
const MAX_PINNED_LOCK_SETS: usize = 4_096;

/// The transactions that one database instance tracks and the final statuses
/// that it knows. Each method changes or reads the runtime entry of an identity
/// in one atomic step, and none of them does backend I/O. The final-status
/// cache has its own lock, so it can change before the runtime entry.
pub(super) struct LocalTxs {
    timeline: Timeline,
    final_status: Mutex<FinalStatusCache>,
    // Runtime entries are partitioned into independent shards keyed by tid.
    // One lock keeps ownership, liveness, and waiter updates atomic for a given
    // transaction while the role enum prevents owned and foreign state from
    // coexisting.
    shards: Sharded<Mutex<State>>,
}

impl LocalTxs {
    pub(super) fn new(timeline: Timeline) -> Self {
        Self {
            timeline,
            final_status: Mutex::new(FinalStatusCache::new(FINAL_STATUS_CACHE_SIZE)),
            shards: Sharded::new(|_| Mutex::new(State::default())),
        }
    }

    /// Returns final-status cache activity since the previous sample.
    pub(super) fn take_stats(&self) -> MonitorStats {
        self.final_status.lock().unwrap().take_stats()
    }

    /// Tracks `tid` as an owned pending identity with the manifest `recovery`.
    pub(super) fn register_tx(&self, tid: &TxId, recovery: TxRecoveryManifest) {
        let mut st = self.state(tid);
        let Some(owned) = st.own(tid) else {
            panic!("cannot register a foreign transaction identity as owned");
        };
        owned.record = Some(TxStatusEntry {
            status: TxCommitStatus::Pending,
            last_observation: None,
            refresh_state: RefreshState::NotStarted,
            recovery,
        });
    }

    /// Changes the recovery manifest of an owned identity.
    pub(super) fn update_recovery(
        &self,
        tid: &TxId,
        update: impl FnOnce(&mut TxRecoveryManifest),
    ) -> Result<(), TransError> {
        let mut st = self.state(tid);
        update(&mut st.begun_mut(tid)?.1.recovery);
        Ok(())
    }

    /// Copies the recovery manifest that this owner registered for `tid` into
    /// `record`.
    pub(super) fn apply_recovery(&self, tid: &TxId, record: &mut TxRecord) {
        if let Some(entry) = self
            .state(tid)
            .owned(tid)
            .and_then(|owned| owned.record.as_ref())
        {
            entry.recovery.clone().apply_to(record);
        }
    }

    /// Opens one owner operation of `tid` (see [`super::Monitor::begin_owner_operation`]).
    pub(super) fn begin_owner_operation(&self, tid: &TxId) -> Result<(), TransError> {
        let mut st = self.state(tid);
        st.note_recent_local(*tid, self.shard_capacity(MAX_RECENT_LOCAL));
        st.own(tid)
            .ok_or_else(|| TransError::other("transaction identity is already tracked as foreign"))?
            .lifecycle
            .begin_operation()
    }

    /// Ends one owner operation of `tid`. With `unresolved`, a write of the
    /// operation can still land.
    pub(super) fn finish_owner_operation(&self, tid: &TxId, unresolved: bool) {
        let mut st = self.state(tid);
        let Some(owned) = st.owned_mut(tid) else {
            return;
        };
        owned.lifecycle.finish_operation(unresolved);
        if owned.record.is_none() && !owned.lifecycle.has_active_operations() {
            st.finish(tid);
        }
    }

    /// See [`super::Monitor::is_recent_local`].
    pub(super) fn is_recent_local(&self, tid: &TxId) -> bool {
        self.state(tid)
            .recent_local
            .get(tid)
            .is_some_and(|at| rt::Instant::now().saturating_duration_since(*at) < LOCAL_RETENTION)
    }

    /// See [`super::Monitor::is_tracked_local`].
    pub(super) fn is_tracked_local(&self, tid: &TxId) -> bool {
        self.state(tid)
            .owned(tid)
            .is_some_and(|owned| owned.record.is_some())
    }

    /// See [`super::Monitor::add_tx_locks`].
    pub(super) fn add_tx_locks(
        &self,
        tid: &TxId,
        locks: impl IntoIterator<Item = TxLock>,
    ) -> Vec<TxLock> {
        let mut st = self.state(tid);
        if let Some(record) = st.owned_mut(tid).and_then(|owned| owned.record.as_mut()) {
            record.recovery.add_locks(locks);
            return record.recovery.locks.clone();
        }
        let mut recovery = TxRecoveryManifest::default();
        recovery.add_locks(locks);
        recovery.locks
    }

    /// Marks the lease refresh of `tid` as running. Returns `false` if it must
    /// not start: it started before, or the identity is closed or not pending.
    pub(super) fn begin_refresh(&self, tid: &TxId) -> bool {
        let mut st = self.state(tid);
        match st.owned_mut(tid) {
            Some(owned) if owned.lifecycle.admission == OwnerAdmission::Open => {
                match owned.record.as_mut() {
                    Some(record)
                        if record.status == TxCommitStatus::Pending
                            && record.refresh_state == RefreshState::NotStarted =>
                    {
                        record.refresh_state = RefreshState::Running;
                        true
                    }
                    _ => false,
                }
            }
            _ => false,
        }
    }

    /// Reports whether the lease refresh of `tid` must go on.
    pub(super) fn should_refresh(&self, tid: &TxId) -> bool {
        self.state(tid)
            .owned(tid)
            .and_then(|owned| owned.record.as_ref())
            .is_some_and(|record| {
                record.status == TxCommitStatus::Pending
                    && record.refresh_state == RefreshState::Running
            })
    }

    /// Stops the lease refresh of `tid`.
    pub(super) fn stop_refresh(&self, tid: &TxId) {
        let mut st = self.state(tid);
        if let Some(record) = st.owned_mut(tid).and_then(|owned| owned.record.as_mut())
            && record.refresh_state == RefreshState::Running
        {
            record.refresh_state = RefreshState::Stopped;
        }
    }

    /// Builds the next pending-record mutation from current owner state.
    pub(super) fn pending_write_snapshot(
        &self,
        tid: &TxId,
        require_running_refresh: bool,
    ) -> Result<Option<PendingWrite>, TransError> {
        let mut st = self.state(tid);
        let (lifecycle, record) = st.begun_mut(tid)?;
        if record.status != TxCommitStatus::Pending
            || (require_running_refresh && record.refresh_state != RefreshState::Running)
        {
            return Ok(None);
        }

        let mut pending_record = TxRecord::new(*tid, TxCommitStatus::Pending);
        pending_record.timestamp = Some(WallTime::now());
        record.recovery.clone().apply_to(&mut pending_record);
        let expected = record.last_observation.clone();
        // The count changes under the same lock as the refresh state, so a
        // commit that stops the refresh sees each create that the refresh
        // can still send.
        if expected.is_none() {
            lifecycle.pending_creates_may_land += 1;
        }
        Ok(Some(PendingWrite {
            record: pending_record,
            expected,
        }))
    }

    /// Records that a create from [`Self::pending_write_snapshot`] landed or was
    /// rejected, so it can no longer land.
    pub(super) fn finish_pending_create(&self, tid: &TxId) {
        let mut st = self.state(tid);
        if let Some(owned) = st.owned_mut(tid) {
            let count = &mut owned.lifecycle.pending_creates_may_land;
            debug_assert!(*count > 0, "a pending create left an empty count");
            *count = count.saturating_sub(1);
        }
    }

    /// Admits the commit write of `tid`. After it, readers use the stored
    /// status until [`Self::finish_commit_write`].
    pub(super) fn begin_commit_write(&self, tid: &TxId) -> Result<(), TransError> {
        let mut st = self.state(tid);
        let owned = st.own(tid).ok_or(TransError::AlreadyFinalized)?;
        if owned
            .record
            .as_ref()
            .is_some_and(|record| record.status != TxCommitStatus::Pending)
        {
            return Err(TransError::AlreadyFinalized);
        }
        owned.lifecycle.begin_commit_write()
    }

    pub(super) fn finish_commit_write(&self, tid: &TxId, create_may_land: bool, lost: bool) {
        if let Some(owned) = self.state(tid).owned_mut(tid) {
            owned.lifecycle.finish_commit_write(create_may_land, lost);
        }
    }

    /// Returns the last observation of the record of an owned identity.
    pub(super) fn last_observation(&self, tid: &TxId) -> Option<Observation<TxRecord>> {
        self.state(tid)
            .owned(tid)?
            .record
            .as_ref()?
            .last_observation
            .clone()
    }

    /// Returns the durable observation of a wound on an owned transaction, when
    /// this Database already saw it.
    pub(super) fn owned_wound_observation(&self, tid: &TxId) -> Option<Observation<TxRecord>> {
        // Only the owner changes a `Wounded` record: other aborters settle on
        // it, a refresh or commit cannot replace it, and GC skips it
        // (ADR-071). So an old observation is still a correct CAS expectation,
        // and a stale one only fails the CAS and causes a read.
        self.last_observation(tid).filter(|observation| {
            observation.value().is_some_and(|record| {
                matches!(
                    record.status,
                    TxCommitStatus::Wounded | TxCommitStatus::BlindWounded
                )
            })
        })
    }

    /// Closes local admission and selects the strongest transition justified
    /// without waiting for owner work to finish, with the recovery manifest
    /// for its record (see [`OwnedTxRuntime::close`]).
    pub(super) fn preemption_plan(&self, tid: &TxId) -> (AbortTransition, TxRecoveryManifest) {
        let wound = (
            AbortTransition::EnsureWounded,
            TxRecoveryManifest::default(),
        );
        let mut st = self.state(tid);
        let Some(plan) = st
            .transactions
            .get_mut(tid)
            .and_then(|entry| entry.close_owner(OwnerCloseReason::Preemption))
        else {
            return wound;
        };
        match plan {
            (OwnerClosePlan::Transition(transition), recovery) => (transition, recovery),
            (OwnerClosePlan::PreserveCommit | OwnerClosePlan::AlreadyFinished, _) => {
                debug_assert!(false, "preemption must select an abort transition");
                wound
            }
        }
    }

    /// Closes owner admission and derives the strongest safe abort transition
    /// from facts recorded by [`super::OwnerOperation`]. Untracked internal
    /// protocols call this only after their own mutation sequence has quiesced.
    /// Also returns the recovery manifest for the record of the transition (see
    /// [`OwnedTxRuntime::close`]).
    pub(super) fn owner_close_plan(&self, tid: &TxId) -> (OwnerClosePlan, TxRecoveryManifest) {
        let finished = (
            OwnerClosePlan::AlreadyFinished,
            TxRecoveryManifest::default(),
        );
        let mut st = self.state(tid);
        st.transactions
            .get_mut(tid)
            .and_then(|entry| entry.close_owner(OwnerCloseReason::OwnerAbort))
            .unwrap_or(finished)
    }

    pub(super) fn is_abort_retrying(&self, tid: &TxId) -> bool {
        self.state(tid)
            .owned(tid)
            .is_some_and(|owned| owned.abort_retrying)
    }

    /// Notes that the failed owner abort of `tid` is retried. Returns `false`
    /// if the identity is not owned any more.
    pub(super) fn begin_abort_retry(&self, tid: &TxId) -> bool {
        let mut st = self.state(tid);
        let Some(owned) = st.owned_mut(tid) else {
            return false;
        };
        owned.abort_retrying = true;
        true
    }

    /// Finishes an owned identity, and wakes its waiters.
    pub(super) fn finish_local_tx(&self, tid: &TxId) {
        let mut st = self.state(tid);
        if st.owned(tid).is_some() {
            st.finish(tid);
        }
    }

    /// Finishes a local identity that this instance pinned as wounded, and
    /// keeps its lock set for GC. The wound is durable, so a release of these
    /// locks cannot expose an effect of the identity (ADR-059).
    pub(super) fn finish_pinned_tx(&self, tid: &TxId) {
        let mut st = self.state(tid);
        let Some(owned) = st.owned_mut(tid) else {
            return;
        };
        let locks = owned
            .record
            .take()
            .map(|record| record.recovery.locks)
            .unwrap_or_default();
        st.finish(tid);
        st.pin_locks(tid, locks, self.shard_capacity(MAX_PINNED_LOCK_SETS));
    }

    /// Finishes a local identity that wrote no record, and keeps its
    /// retirement proof when it has one.
    pub(super) fn finish_tx_without_record(&self, tid: &TxId) {
        let mut st = self.state(tid);
        let Some(owned) = st.owned(tid) else {
            return;
        };
        let retires = owned.retires_without_record();
        st.finish(tid);
        if retires {
            st.note_retired_without_record(*tid, self.shard_capacity(MAX_RETIRED_WITHOUT_RECORD));
        }
    }

    /// Reports whether this instance has the retirement proof of an identity
    /// that wrote no record. The proof stays until eviction, so a later wound
    /// of the same identity is acknowledged too.
    pub(super) fn retired_without_record(&self, tid: &TxId) -> bool {
        self.state(tid).retired_without_record.contains(tid)
    }

    /// Turns an owned identity into a foreign one, and returns its lock set.
    /// Local waiters then resolve it from its record. The owner saw the state
    /// of the record last at `seen_at`, so the liveness timers start there.
    /// Returns `None` if the identity is not owned.
    pub(super) fn turn_foreign(&self, tid: &TxId, seen_at: rt::Instant) -> Option<Vec<TxLock>> {
        let mut st = self.state(tid);
        let entry = st.transactions.get_mut(tid)?;
        let TxRuntimeRole::Owned(owned) = &mut entry.role else {
            return None;
        };
        let record = owned.record.take();
        let last_refresh = record
            .as_ref()
            .and_then(|record| record.last_observation.clone())
            .and_then(|observation| TxStatus::from_observation(observation).last_update);
        entry.role = TxRuntimeRole::Foreign(ForeignTxRuntime {
            last_refresh: Some(WallTimeObservation::new(last_refresh, seen_at)),
        });
        notify_waiters(&mut entry.waiters);
        Some(
            record
                .map(|record| record.recovery.locks)
                .unwrap_or_default(),
        )
    }

    /// Finishes a foreign identity from [`Self::turn_foreign`], and keeps
    /// `locks` for GC.
    pub(super) fn finish_foreign_tx(&self, tid: &TxId, locks: Vec<TxLock>) {
        let mut st = self.state(tid);
        st.pin_locks(tid, locks, self.shard_capacity(MAX_PINNED_LOCK_SETS));
        if st.is_foreign(tid) {
            st.finish(tid);
        }
    }

    /// Keeps `locks`, the lock set of an identity with a durable wound, for GC.
    pub(super) fn pin_locks(&self, tid: &TxId, locks: Vec<TxLock>) {
        self.state(tid)
            .pin_locks(tid, locks, self.shard_capacity(MAX_PINNED_LOCK_SETS));
    }

    /// See [`super::Monitor::pinned_locks`].
    pub(super) fn pinned_locks(&self, tid: &TxId) -> Option<Vec<TxLock>> {
        self.state(tid).pinned_locks.get(tid).cloned()
    }

    /// See [`super::Monitor::forget_pinned_locks`].
    pub(super) fn forget_pinned_locks(&self, tid: &TxId) {
        self.state(tid).pinned_locks.remove(tid);
    }

    /// Returns the status of `tid` that its owner state decides. `None` means
    /// that the stored status decides: the identity is not owned, or its commit
    /// write can have landed.
    pub(super) fn owned_status_evidence(&self, tid: &TxId) -> Option<TxStatusEvidence> {
        let st = self.state(tid);
        let owned = st.owned(tid)?;
        // A dispatched commit can take effect before its acknowledgement.
        // Readers must check durable status while that outcome is pending,
        // including when a peer has already published the writer in a leaf.
        if owned.lifecycle.commit_write != CommitWrite::NotStarted
            && owned
                .record
                .as_ref()
                .is_none_or(|record| !record.status.is_final())
        {
            return None;
        }
        let mut evidence = TxStatusEvidence::local(owned.record.as_ref());
        evidence.aborted_locally = owned.cannot_commit();
        Some(evidence)
    }

    /// See [`super::Monitor::known_final_status`].
    pub(super) fn known_final_status(&self, tid: &TxId) -> Option<TxCommitStatus> {
        if let Some(evidence) = self.owned_status_evidence(tid) {
            let status = evidence.status();
            return status.is_final().then_some(status);
        }
        self.cached_final_status(tid)
    }

    pub(super) fn cached_final_status(&self, tid: &TxId) -> Option<TxCommitStatus> {
        self.final_status
            .lock()
            .unwrap()
            .get(tid)
            .map(KnownFinal::status)
    }

    /// See [`super::Monitor::no_value_requirement`].
    pub(super) fn no_value_requirement(&self, tid: &TxId) -> Requirement {
        self.final_status
            .lock()
            .unwrap()
            .no_value_after(tid)
            .unwrap_or_else(|| self.current_requirement())
    }

    /// Returns the requirement that a leaf observation must reach to show no
    /// value of `tid`, for a blind wound or a reclaimed committed record.
    pub(super) fn no_value_after(
        &self,
        tid: &TxId,
        evidence: &TxStatusEvidence,
    ) -> Option<Requirement> {
        if let Some(observed) = &evidence.observation {
            // A fresh observation recorded its requirement in the cache. The
            // cache can have evicted it since, and then this call records it.
            self.remember_final(tid, observed);
        }
        self.final_status.lock().unwrap().no_value_after(tid)
    }

    /// Notes that `tid` committed and that GC reclaimed its record. Returns the
    /// requirement at which an observation shows no value of `tid`.
    pub(super) fn note_reclaimed(&self, tid: &TxId) -> Requirement {
        let now = self.current_requirement();
        self.final_status.lock().unwrap().note_reclaimed(*tid, now)
    }

    /// Records an exact durable observation in local owner state and in the
    /// final-status cache.
    pub(super) fn record_durable_observation(&self, tid: &TxId, observed: &Observation<TxRecord>) {
        let Some(stored) = observed.value() else {
            return;
        };
        self.remember_final(tid, observed);

        let mut st = self.state(tid);
        if stored.status.is_final() && st.is_foreign(tid) {
            st.finish(tid);
            return;
        }
        let Some(TxRuntimeEntry {
            role: TxRuntimeRole::Owned(owned),
            waiters,
        }) = st.transactions.get_mut(tid)
        else {
            return;
        };
        let Some(record) = owned.record.as_mut() else {
            return;
        };
        record.status = stored.status;
        record.last_observation = Some(observed.clone());
        if stored.status.is_final() {
            record.refresh_state = RefreshState::Stopped;
            owned.lifecycle.admission = OwnerAdmission::Closed;
            notify_waiters(waiters);
        }
    }

    /// Registers a waiter for the next change of `tid`. Also returns whether
    /// the caller must poll the record for the waiters: the identity is
    /// foreign, and this is its first waiter.
    pub(super) fn add_waiter(&self, tid: &TxId) -> (oneshot::Receiver<()>, bool) {
        let (tx, rx) = oneshot::channel();

        let mut st = self.state(tid);
        let must_poll = match st.transactions.entry(*tid) {
            Entry::Vacant(entry) => {
                let entry = entry.insert(TxRuntimeEntry::foreign());
                entry.waiters.push(tx);
                true
            }
            Entry::Occupied(entry) => {
                let entry = entry.into_mut();
                match &entry.role {
                    // A close that made the owner unable to commit can come
                    // between the caller's status read and this registration,
                    // and it notified the waiters before this one.
                    TxRuntimeRole::Owned(owned)
                        if owned.cannot_commit()
                            || owned
                                .record
                                .as_ref()
                                .is_some_and(|record| record.status.is_final()) =>
                    {
                        let _ = tx.send(());
                        return (rx, false);
                    }
                    TxRuntimeRole::Owned(_) => {
                        // Local transition: no worker is needed; commit or
                        // owner closure will notify these waiters.
                        entry.waiters.push(tx);
                        false
                    }
                    TxRuntimeRole::Foreign(_) => {
                        let must_poll = entry.waiters.is_empty();
                        entry.waiters.push(tx);
                        must_poll
                    }
                }
            }
        };
        (rx, must_poll)
    }

    /// Drops the closed waiters of `tid`, and reports whether one is left.
    pub(super) fn retain_live_waiters(&self, tid: &TxId) -> bool {
        let mut st = self.state(tid);
        let Some(entry) = st.transactions.get_mut(tid) else {
            return false;
        };
        entry.waiters.retain(|waiter| !waiter.is_closed());
        !entry.waiters.is_empty()
    }

    /// Wakes the waiters of `tid` after its poll ended. With `finalized`, a
    /// foreign identity is finished.
    pub(super) fn finish_status_poll(&self, tid: &TxId, finalized: bool) {
        let mut st = self.state(tid);
        if finalized && st.is_foreign(tid) {
            st.finish(tid);
        } else if let Some(entry) = st.transactions.get_mut(tid) {
            notify_waiters(&mut entry.waiters);
        }
    }

    /// Observes the last refresh in the transaction record of `tid`, or `None`
    /// for a missing record, and reports whether the holder made no progress
    /// for one pending timeout: it neither refreshed its lease nor created its
    /// record. `expired` decides it from the observation.
    pub(super) fn check_remote_liveness(
        &self,
        tid: &TxId,
        last_refresh: Option<WallTime>,
        expired: impl FnOnce(&WallTimeObservation) -> bool,
    ) -> RemoteLivenessDecision {
        let mut st = self.state(tid);
        let entry = st
            .transactions
            .entry(*tid)
            .or_insert_with(TxRuntimeEntry::foreign);
        let foreign = match &mut entry.role {
            TxRuntimeRole::Owned(owned) => {
                return RemoteLivenessDecision::Owned(TxStatusEvidence::local(
                    owned.record.as_ref(),
                ));
            }
            TxRuntimeRole::Foreign(foreign) => foreign,
        };
        let observation = foreign
            .last_refresh
            .get_or_insert_with(|| WallTimeObservation::new(last_refresh, rt::Instant::now()));
        observation.observe(last_refresh);
        if expired(observation) {
            RemoteLivenessDecision::Expired
        } else {
            RemoteLivenessDecision::Live
        }
    }

    /// Starts a transaction-record poll after all status evidence already seen by
    /// this monitor. Unlike transaction validation, a remote-holder poll has no
    /// preceding CAS or validation barrier to reuse, so the monitor must create
    /// the lower bound itself.
    pub(super) fn current_requirement(&self) -> Requirement {
        // Barrier: fresh state (the record of a holder that another instance
        // can change).
        Requirement::after(self.timeline.currentness_barrier())
    }

    // Probe: no public signal tells a test that a waiter registered.
    /// Returns the open waiters of `tid`, or `None` if it is not tracked.
    #[cfg(test)]
    pub(super) fn open_waiters(&self, tid: &TxId) -> Option<usize> {
        let st = self.state(tid);
        let waiters = &st.transactions.get(tid)?.waiters;
        Some(waiters.iter().filter(|waiter| !waiter.is_closed()).count())
    }

    fn remember_final(&self, tid: &TxId, observed: &Observation<TxRecord>) {
        let Some(stored) = observed.value() else {
            return;
        };
        let known = match stored.status {
            TxCommitStatus::BlindWounded => KnownFinal::blind_wound(self.current_requirement()),
            status => {
                let Some(known) = KnownFinal::observed(status) else {
                    return;
                };
                known
            }
        };
        self.final_status.lock().unwrap().insert(*tid, known);
    }

    /// Locks the shard of `tid`.
    fn state(&self, tid: &TxId) -> MutexGuard<'_, State> {
        self.shards.for_key(tid.as_bytes()).lock().unwrap()
    }

    /// The share of one shard in a limit of the database instance.
    fn shard_capacity(&self, limit: usize) -> usize {
        (limit / self.shards.len()).max(1)
    }
}

pub(super) enum RemoteLivenessDecision {
    Live,
    Expired,
    Owned(TxStatusEvidence),
}

pub(super) struct PendingWrite {
    pub(super) record: TxRecord,
    pub(super) expected: Option<Observation<TxRecord>>,
}

/// Transaction status together with the exact evidence used to resolve it.
pub(super) struct TxStatusEvidence {
    /// The persisted status, or `None` for a missing record.
    pub(super) stored: Option<TxCommitStatus>,
    pub(super) observation: Option<Observation<TxRecord>>,
    /// The owner is in this database instance and cannot commit (see
    /// [`OwnedTxRuntime::cannot_commit`]). The record can still be pending.
    aborted_locally: bool,
}

impl TxStatusEvidence {
    fn local(record: Option<&TxStatusEntry>) -> Self {
        match record {
            Some(record) => Self {
                stored: Some(record.status),
                observation: record.last_observation.clone(),
                aborted_locally: false,
            },
            // An owner operation may precede entry into the locked commit.
            // Like a freshly observed absent foreign record, it is not yet
            // final and is exposed as pending.
            None => Self {
                stored: None,
                observation: None,
                aborted_locally: false,
            },
        }
    }

    pub(super) fn observed(status: TxStatus) -> Self {
        Self {
            stored: status.status(),
            observation: Some(status.observation),
            aborted_locally: false,
        }
    }

    pub(super) fn cached_final(status: TxCommitStatus) -> Self {
        Self {
            stored: Some(status),
            observation: None,
            aborted_locally: false,
        }
    }

    pub(super) fn status(&self) -> TxCommitStatus {
        if self.aborted_locally {
            return TxCommitStatus::Aborted;
        }
        match self.stored {
            // Missing is exposed as pending only during the observer-relative
            // appearance grace. Once the grace expires, resolution first pins
            // the identity as wounded and returns that exact observation.
            None => TxCommitStatus::Pending,
            Some(status) => status,
        }
    }
}

#[derive(Default)]
struct State {
    transactions: HashMap<TxId, TxRuntimeEntry>,
    // The identities of the recent owner operations, oldest first, with the
    // instant of their last operation (ADR-085).
    recent_local: LinkedHashMap<TxId, rt::Instant>,
    // The identities that retired without a record and with a retirement
    // proof, oldest first. GC acknowledges a later wound of one of them.
    retired_without_record: LinkedHashSet<TxId>,
    // The lock sets of the identities that this instance pinned as wounded,
    // oldest first. GC releases each set until one release completes.
    pinned_locks: LinkedHashMap<TxId, Vec<TxLock>>,
}

impl State {
    /// Returns the owner state of `tid`, or `None` if it is not owned.
    fn owned(&self, tid: &TxId) -> Option<&OwnedTxRuntime> {
        match &self.transactions.get(tid)?.role {
            TxRuntimeRole::Owned(owned) => Some(owned),
            TxRuntimeRole::Foreign(_) => None,
        }
    }

    fn owned_mut(&mut self, tid: &TxId) -> Option<&mut OwnedTxRuntime> {
        match &mut self.transactions.get_mut(tid)?.role {
            TxRuntimeRole::Owned(owned) => Some(owned),
            TxRuntimeRole::Foreign(_) => None,
        }
    }

    /// Returns the owner state of `tid`, and starts to track an unknown
    /// identity as owned. Returns `None` for a foreign one.
    fn own(&mut self, tid: &TxId) -> Option<&mut OwnedTxRuntime> {
        self.transactions
            .entry(*tid)
            .or_insert_with(TxRuntimeEntry::owned);
        self.owned_mut(tid)
    }

    /// Returns the owner state of `tid`, which must have been begun.
    fn begun_mut(
        &mut self,
        tid: &TxId,
    ) -> Result<(&mut OwnerLifecycle, &mut TxStatusEntry), TransError> {
        if self.is_foreign(tid) {
            return Err(TransError::other(
                "pending transaction is tracked as foreign",
            ));
        }
        let not_begun = || TransError::other("pending transaction was not begun");
        let owned = self.owned_mut(tid).ok_or_else(not_begun)?;
        let record = owned.record.as_mut().ok_or_else(not_begun)?;
        Ok((&mut owned.lifecycle, record))
    }

    fn is_foreign(&self, tid: &TxId) -> bool {
        self.transactions
            .get(tid)
            .is_some_and(|entry| matches!(entry.role, TxRuntimeRole::Foreign(_)))
    }

    /// Stops tracking `tid`, and wakes its waiters.
    fn finish(&mut self, tid: &TxId) {
        if let Some(mut entry) = self.transactions.remove(tid) {
            notify_waiters(&mut entry.waiters);
        }
    }

    /// Makes `tid` the newest recent local identity of the shard, which keeps
    /// at most `capacity` of them.
    fn note_recent_local(&mut self, tid: TxId, capacity: usize) {
        let now = rt::Instant::now();
        self.recent_local.remove(&tid);
        self.recent_local.insert(tid, now);
        while let Some((_, at)) = self.recent_local.front()
            && (self.recent_local.len() > capacity
                || now.saturating_duration_since(*at) >= LOCAL_RETENTION)
        {
            self.recent_local.pop_front();
        }
    }

    /// Adds `locks` to the pinned lock set of `tid`, in a shard that keeps at
    /// most `capacity` sets. Two paths can pin the same wound, and one of them
    /// can know fewer locks (ADR-095).
    fn pin_locks(&mut self, tid: &TxId, locks: Vec<TxLock>, capacity: usize) {
        if locks.is_empty() {
            return;
        }
        let mut pinned = self.pinned_locks.remove(tid).unwrap_or_default();
        for lock in locks {
            if !pinned.contains(&lock) {
                pinned.push(lock);
            }
        }
        self.pinned_locks.insert(*tid, pinned);
        while self.pinned_locks.len() > capacity {
            self.pinned_locks.pop_front();
        }
    }

    /// Keeps the retirement proof of `tid`, in a shard that keeps at most
    /// `capacity` of them.
    fn note_retired_without_record(&mut self, tid: TxId, capacity: usize) {
        self.retired_without_record.insert(tid);
        while self.retired_without_record.len() > capacity {
            self.retired_without_record.pop_front();
        }
    }
}

#[derive(Default)]
struct ForeignTxRuntime {
    /// The last refresh in the transaction record, or no time while the record
    /// is missing. `None` before the first check.
    last_refresh: Option<WallTimeObservation>,
}

enum TxRuntimeRole {
    // Boxed: an owned entry is much larger than a foreign one.
    Owned(Box<OwnedTxRuntime>),
    Foreign(ForeignTxRuntime),
}

struct TxRuntimeEntry {
    role: TxRuntimeRole,
    waiters: Vec<oneshot::Sender<()>>,
}

impl TxRuntimeEntry {
    fn owned() -> Self {
        Self {
            role: TxRuntimeRole::Owned(Box::default()),
            waiters: Vec::new(),
        }
    }

    fn foreign() -> Self {
        Self {
            role: TxRuntimeRole::Foreign(ForeignTxRuntime::default()),
            waiters: Vec::new(),
        }
    }

    /// Closes the owner state, as [`OwnedTxRuntime::close`] does. Returns
    /// `None` for a foreign identity. An owner that cannot commit after the
    /// close is aborted for local waiters, so they stop waiting now.
    fn close_owner(
        &mut self,
        reason: OwnerCloseReason,
    ) -> Option<(OwnerClosePlan, TxRecoveryManifest)> {
        let TxRuntimeRole::Owned(owned) = &mut self.role else {
            return None;
        };
        let plan = owned.close(reason);
        if owned.cannot_commit() {
            notify_waiters(&mut self.waiters);
        }
        Some(plan)
    }
}

fn notify_waiters(waiters: &mut Vec<oneshot::Sender<()>>) {
    for waiter in waiters.drain(..) {
        // `send` silently fails if the receiver has been dropped, which is the
        // waiter-cancelled signal.
        let _ = waiter.send(());
    }
}

#[cfg(test)]
mod tests {
    use glassdb_data::{CollectionAddress, NodeId};

    use super::*;

    #[test]
    fn pins_of_one_wound_keep_every_lock() {
        let tid = TxId::with_priority(0, b"pinned");
        let lock = |node| TxLock::StructuralGate {
            collection: CollectionAddress::root("test"),
            node: Some(NodeId::from_bytes([node; 16])),
        };
        let mut st = State::default();
        st.pin_locks(&tid, vec![lock(1), lock(2)], 8);
        st.pin_locks(&tid, vec![lock(1)], 8);
        st.pin_locks(&tid, vec![lock(3)], 8);
        assert_eq!(
            st.pinned_locks.get(&tid).unwrap(),
            &vec![lock(1), lock(2), lock(3)]
        );
    }
}
