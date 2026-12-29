//! What one database instance knows of transactions, without backend I/O.

use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Mutex, MutexGuard};

use glassdb_concurr::rt::{self, WallTime, WallTimeObservation};
use glassdb_concurr::shard::Sharded;
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxStatus};
use glassdb_storage::{Observation, Timeline};
use tokio::sync::oneshot;

use super::TxRecoveryManifest;
use super::final_status::FinalStatuses;
use super::local_history::LocalHistory;
use super::owner::{OwnedTxRuntime, OwnerClosePlan, OwnerCloseReason};
use super::status_evidence::TxStatusEvidence;
use crate::error::TransError;

/// The transactions that one database instance tracks and the final statuses
/// that it knows. None of its methods does backend I/O. Each method changes or
/// reads the runtime entry and the history of an identity in one atomic step,
/// also when it runs a step of the caller. Such a step must be short, and must
/// not call this type again. The final statuses have their own lock, so they
/// can change before the runtime entry.
pub(super) struct LocalTxs {
    pub(super) statuses: FinalStatuses,
    // Runtime entries are partitioned into independent shards keyed by tid.
    // One lock keeps ownership, liveness, and waiter updates atomic for a given
    // transaction while the role enum prevents owned and foreign state from
    // coexisting.
    shards: Sharded<Mutex<State>>,
}

impl LocalTxs {
    pub(super) fn new(timeline: Timeline) -> Self {
        Self {
            statuses: FinalStatuses::new(timeline),
            shards: Sharded::new(|_| Mutex::new(State::default())),
        }
    }

    /// Runs `step` on the owner state of `tid`, in one atomic step. Starts to
    /// track an unknown identity as owned. Returns `None` for a foreign one.
    pub(super) fn own<T>(
        &self,
        tid: &TxId,
        step: impl FnOnce(&mut OwnedTxRuntime) -> T,
    ) -> Option<T> {
        self.state(tid).own(tid).map(step)
    }

    /// Runs `step` on the owner state of `tid`, in one atomic step. Returns
    /// `None` if this instance does not own `tid`, or not any more.
    pub(super) fn owned<T>(
        &self,
        tid: &TxId,
        step: impl FnOnce(&mut OwnedTxRuntime) -> T,
    ) -> Option<T> {
        self.state(tid).owned_mut(tid).map(step)
    }

    /// Runs `step` on the history of the shard of `tid`, in one atomic step.
    pub(super) fn history<T>(&self, tid: &TxId, step: impl FnOnce(&mut LocalHistory) -> T) -> T {
        step(&mut self.state(tid).history)
    }

    /// Opens one owner operation of `tid` (see
    /// [`super::Monitor::begin_owner_operation`]).
    pub(super) fn begin_owner_operation(&self, tid: &TxId) -> Result<(), TransError> {
        let mut st = self.state(tid);
        st.history.note_operation(*tid);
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
        if !owned.is_engaged() && !owned.lifecycle.has_active_operations() {
            st.finish(tid);
        }
    }

    /// Closes owner admission and selects the strongest transition that the
    /// facts from each [`super::OwnerOperation`] allow, without a wait for owner
    /// work to finish. An untracked internal protocol calls this for an owner
    /// abort only after its own mutations ended. Also returns the recovery
    /// manifest for the record of the transition (see [`OwnedTxRuntime::close`]).
    /// Returns `None` if this instance does not own `tid`.
    pub(super) fn close(
        &self,
        tid: &TxId,
        reason: OwnerCloseReason,
    ) -> Option<(OwnerClosePlan, TxRecoveryManifest)> {
        self.state(tid)
            .transactions
            .get_mut(tid)?
            .close_owner(reason)
    }

    /// Ends an owned identity and wakes its waiters. What must stay known of
    /// it after `end` goes to the history in the same atomic step.
    pub(super) fn finish(&self, tid: &TxId, end: End) {
        let mut st = self.state(tid);
        let Some(owned) = st.owned_mut(tid) else {
            return;
        };
        match end {
            End::Settled => {}
            End::Pinned => {
                let locks = owned
                    .recovery()
                    .map(|recovery| recovery.locks.clone())
                    .unwrap_or_default();
                st.history.pin_locks(tid, locks);
            }
            End::WithoutRecord => {
                if owned.retires_without_record() {
                    st.history.note_retired_without_record(*tid);
                }
            }
        }
        st.finish(tid);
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
        let locks = owned
            .recovery()
            .map(|recovery| recovery.locks.clone())
            .unwrap_or_default();
        let last_refresh = owned
            .last_observation()
            .and_then(|observation| TxStatus::from_observation(observation).last_update);
        entry.role = TxRuntimeRole::Foreign(ForeignTxRuntime {
            last_refresh: Some(WallTimeObservation::new(last_refresh, seen_at)),
        });
        notify_waiters(&mut entry.waiters);
        Some(locks)
    }

    /// Finishes a foreign identity from [`Self::turn_foreign`], and keeps
    /// `locks` for GC.
    pub(super) fn finish_foreign_tx(&self, tid: &TxId, locks: Vec<TxLock>) {
        let mut st = self.state(tid);
        st.history.pin_locks(tid, locks);
        if st.is_foreign(tid) {
            st.finish(tid);
        }
    }

    /// See [`super::Monitor::known_final_status`].
    pub(super) fn known_final_status(&self, tid: &TxId) -> Option<TxCommitStatus> {
        // The owner state comes first. A writer fills the cache before it ends
        // an identity, so an identity that ends in between is still known.
        if let Some(evidence) = self.owned(tid, |tx| tx.status_evidence()).flatten() {
            let status = evidence.status();
            return status.is_final().then_some(status);
        }
        self.statuses.get(tid)
    }

    /// Records an exact durable observation in local owner state and in the
    /// final-status cache.
    pub(super) fn record_durable_observation(&self, tid: &TxId, observed: &Observation<TxRecord>) {
        let Some(stored) = observed.value() else {
            return;
        };
        self.statuses.remember(tid, observed);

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
        if owned.observe(stored.status, observed) {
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
                    TxRuntimeRole::Owned(owned) if owned.cannot_commit() || owned.is_final() => {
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
                return RemoteLivenessDecision::Owned(owned.seen_status());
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

    // Probe: no public signal tells a test that a waiter registered.
    /// Returns the open waiters of `tid`, or `None` if it is not tracked.
    #[cfg(test)]
    pub(super) fn open_waiters(&self, tid: &TxId) -> Option<usize> {
        let st = self.state(tid);
        let waiters = &st.transactions.get(tid)?.waiters;
        Some(waiters.iter().filter(|waiter| !waiter.is_closed()).count())
    }

    /// Locks the shard of `tid`.
    fn state(&self, tid: &TxId) -> MutexGuard<'_, State> {
        self.shards.for_key(tid.as_bytes()).lock().unwrap()
    }
}

/// How an owned identity ends, which decides what stays known of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum End {
    /// Its final status is durable, or a waiter must read it from the record.
    Settled,
    /// This instance pinned it as wounded. Its lock set stays for GC. The wound
    /// is durable, so a release of these locks cannot expose an effect of the
    /// identity (ADR-059).
    Pinned,
    /// It wrote no record. Its retirement proof stays, if it has one.
    WithoutRecord,
}

pub(super) enum RemoteLivenessDecision {
    Live,
    Expired,
    Owned(TxStatusEvidence),
}

#[derive(Default)]
struct State {
    transactions: HashMap<TxId, TxRuntimeEntry>,
    history: LocalHistory,
}

impl State {
    /// Returns the owner state of `tid`, or `None` if it is not owned.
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

    /// Stops tracking `tid`, and wakes its waiters.
    fn finish(&mut self, tid: &TxId) {
        if let Some(mut entry) = self.transactions.remove(tid) {
            notify_waiters(&mut entry.waiters);
        }
    }

    fn is_foreign(&self, tid: &TxId) -> bool {
        self.transactions
            .get(tid)
            .is_some_and(|entry| matches!(entry.role, TxRuntimeRole::Foreign(_)))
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
