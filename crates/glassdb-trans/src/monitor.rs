//! Transaction lifecycle monitor. Ported from the Go `internal/trans/monitor.go`.
//!
//! Tracks local and remote transaction state, refreshes pending records to keep
//! locks alive, aborts expired remote transactions, and lets callers wait for a
//! transaction to finalize.

use std::collections::{HashMap, hash_map::Entry};
use std::ops::{AddAssign, Sub};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use glassdb_concurr::rt::{self, WallClock, WallTime, WallTimeObservation};
use glassdb_concurr::{Background, Backoff, RetrySchedule, shard::Sharded};
use glassdb_data::{CollectionAddress, LeafRef, LogicalKey, NodeId, TxId};
use glassdb_storage::transaction::{
    TxCollectionChange, TxCommitStatus, TxLifecycleRelation, TxLock, TxRecord, TxRecordState,
    TxRecordStore, TxStatus,
};
use glassdb_storage::{LockType, Observation, Requirement, StorageError, Timeline};
use hashlink::{LinkedHashMap, LinkedHashSet};
use tokio::sync::oneshot;

use crate::error::TransError;
use crate::gc_hints::GcHints;
use crate::retry_timing::RetryTiming;

mod final_status;

use final_status::{FinalStatusCache, KnownFinal};

const FINAL_STATUS_CACHE_SIZE: usize = 16384;

/// How long the identities of the owner operations of this database instance
/// stay recent local identities (ADR-085). It covers the recency window of the
/// writers of leaf entries.
pub(crate) const LOCAL_RETENTION: Duration = Duration::from_secs(60);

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

/// Final-status cache activity and the liveness decisions of the monitor, for
/// one snapshot or accumulated interval.
///
/// Each final-status cache lookup counts once. Reads from local owner state
/// bypass this cache and do not count.
///
/// Each liveness decision that lets this database instance wound a foreign
/// identity counts once, also when the wound then finds the identity final.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MonitorStats {
    /// Final-status cache lookups that found a committed, wounded, or aborted
    /// status.
    pub hits: u64,
    /// Final-status cache lookups that found no status.
    pub misses: u64,
    /// Pending records whose lease expired: by their timestamp, with the
    /// allowed clock skew, or because this database instance saw them
    /// unchanged for one pending timeout.
    pub lease_expiries: u64,
    /// Identities that this database instance saw with no transaction record
    /// for one pending timeout on its own clock.
    pub missing_record_expiries: u64,
}

impl AddAssign for MonitorStats {
    fn add_assign(&mut self, rhs: Self) {
        // Destructuring fails to compile when a field is added and not summed.
        let Self {
            hits,
            misses,
            lease_expiries,
            missing_record_expiries,
        } = rhs;
        self.hits += hits;
        self.misses += misses;
        self.lease_expiries += lease_expiries;
        self.missing_record_expiries += missing_record_expiries;
    }
}

impl Sub for MonitorStats {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self {
        Self {
            hits: self.hits.saturating_sub(rhs.hits),
            misses: self.misses.saturating_sub(rhs.misses),
            lease_expiries: self.lease_expiries.saturating_sub(rhs.lease_expiries),
            missing_record_expiries: self
                .missing_record_expiries
                .saturating_sub(rhs.missing_record_expiries),
        }
    }
}

/// Timing parameters for transaction liveness and recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolTiming {
    pending_timeout: Duration,
    max_clock_skew: Duration,
}

impl ProtocolTiming {
    /// Creates a timing profile with an explicit pending-transaction timeout
    /// and maximum expected clock skew between database instances.
    ///
    /// `max_clock_skew` must conservatively bound the clocks of every database
    /// instance using the database; underestimating it can reclaim a live transaction.
    ///
    /// # Panics
    ///
    /// Panics when `pending_timeout` is zero.
    pub const fn new(pending_timeout: Duration, max_clock_skew: Duration) -> Self {
        assert!(
            !pending_timeout.is_zero(),
            "pending timeout must be non-zero"
        );
        Self {
            pending_timeout,
            max_clock_skew,
        }
    }

    /// Returns the timing profile used by deterministic simulation.
    ///
    /// The retention period is short, so that GC deletes transaction records
    /// while cached leaves, stale views, and late CASes still name them.
    /// Neither GC safety nor commit recovery depends on these values (ADR-079,
    /// ADR-080). The skew is not zero, so that the lease check on the foreign
    /// timestamp and the check on the observer's clock expire at different
    /// times, as they do in production.
    pub const fn simulation() -> Self {
        Self::new(Duration::from_millis(50), Duration::from_millis(50))
    }

    /// Returns the interval after which an unrefreshed transaction is stale.
    pub const fn pending_timeout(self) -> Duration {
        self.pending_timeout
    }

    /// Returns the allowance for timestamps written by another machine.
    pub const fn max_clock_skew(self) -> Duration {
        self.max_clock_skew
    }

    /// Returns how long GC keeps a final transaction record after its last
    /// update.
    pub(crate) fn retention_period(self) -> Duration {
        self.pending_timeout + self.max_clock_skew
    }

    fn refresh_interval(self) -> Duration {
        // refreshMultiplier = 0.5
        self.pending_timeout / 2
    }
}

impl Default for ProtocolTiming {
    fn default() -> Self {
        Self::new(Duration::from_secs(15), Duration::from_secs(30))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RefreshState {
    NotStarted,
    Running,
    Stopped,
}

struct TxStatusEntry {
    status: TxCommitStatus,
    last_observation: Option<Observation<TxRecord>>,
    refresh_state: RefreshState,
    recovery: TxRecoveryManifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum OwnerOperations {
    #[default]
    Internal,
    Guarded {
        active: usize,
        unresolved: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum OwnerAdmission {
    #[default]
    Open,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum CommitWrite {
    #[default]
    NotStarted,
    InFlight,
    Finished,
    /// Commit recovery proved that the commit did not land.
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct OwnerLifecycle {
    operations: OwnerOperations,
    admission: OwnerAdmission,
    commit_write: CommitWrite,
    /// A create of the committed record ended in doubt, so it can still land
    /// on an empty path. No later write can clear this. The owner then never
    /// acknowledges a wound, so GC keeps the record that fences the create
    /// (ADR-080). [`Self::pending_creates_may_land`] guards the pending
    /// record instead.
    commit_create_may_land: bool,
    /// The creates of the pending record that can still land on an empty
    /// path: sent and not answered yet, or ended in doubt. Only a create that
    /// landed or was rejected leaves the count. While it is not zero, the
    /// identity does not commit, so a late create cannot bring back the
    /// pending record of a committed identity (ADR-111).
    /// [`Self::commit_create_may_land`] guards the committed record instead.
    pending_creates_may_land: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerCloseReason {
    Preemption,
    OwnerAbort,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerRecordState {
    NotEngaged,
    Wounded,
    BlindWounded,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerRetirementProof {
    Internal,
    Guarded,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerClosePlan {
    Transition(AbortTransition),
    PreserveCommit,
    AlreadyFinished,
}

impl OwnerLifecycle {
    fn begin_operation(&mut self) -> Result<(), TransError> {
        if self.admission == OwnerAdmission::Closed {
            return Err(TransError::Wounded);
        }
        match &mut self.operations {
            OwnerOperations::Internal => {
                self.operations = OwnerOperations::Guarded {
                    active: 1,
                    unresolved: false,
                };
            }
            OwnerOperations::Guarded { active, .. } => *active += 1,
        }
        Ok(())
    }

    fn finish_operation(&mut self, unresolved: bool) {
        let OwnerOperations::Guarded {
            active,
            unresolved: has_unresolved,
        } = &mut self.operations
        else {
            return;
        };
        debug_assert!(*active > 0, "owner operation finished more than once");
        *active = active.saturating_sub(1);
        *has_unresolved |= unresolved;
    }

    fn begin_commit_write(&mut self) -> Result<(), TransError> {
        // A create of the pending record that can still land would land on
        // the empty path after GC deleted the committed record, and a wound of
        // it would state that this identity never committed (ADR-111).
        if self.admission == OwnerAdmission::Closed || self.pending_creates_may_land > 0 {
            return Err(TransError::AlreadyFinalized);
        }
        self.commit_write = CommitWrite::InFlight;
        Ok(())
    }

    fn finish_commit_write(&mut self, create_may_land: bool, lost: bool) {
        debug_assert_eq!(
            self.commit_write,
            CommitWrite::InFlight,
            "commit write finished without a matching begin"
        );
        self.commit_write = if lost {
            CommitWrite::Lost
        } else {
            CommitWrite::Finished
        };
        self.commit_create_may_land |= create_may_land;
    }

    fn close(&mut self, reason: OwnerCloseReason, record: OwnerRecordState) -> OwnerClosePlan {
        self.admission = OwnerAdmission::Closed;
        if reason == OwnerCloseReason::OwnerAbort && record == OwnerRecordState::NotEngaged {
            return OwnerClosePlan::AlreadyFinished;
        }

        let retirement = match self.operations {
            OwnerOperations::Internal => OwnerRetirementProof::Internal,
            OwnerOperations::Guarded {
                active: 0,
                unresolved: false,
            } => OwnerRetirementProof::Guarded,
            OwnerOperations::Guarded { .. } => OwnerRetirementProof::Unavailable,
        };
        let commit_write_started = self.commit_write != CommitWrite::NotStarted;
        let commit_write_fenced = match self.commit_write {
            CommitWrite::NotStarted => true,
            // GC can delete an acknowledged abort, and then a delayed create
            // lands on the empty path (ADR-059).
            _ if self.commit_create_may_land => false,
            CommitWrite::Lost => true,
            // A wound changes the revision that a conditional commit expects.
            // A create in flight is not fenced by a wound, but its owner
            // operation is still active or unresolved, so the retirement proof
            // already refuses an acknowledgement. A blind wound can follow a
            // landed commit whose record GC reclaimed, so only commit recovery
            // can prove that it fenced the commit (ADR-104).
            CommitWrite::InFlight | CommitWrite::Finished => record == OwnerRecordState::Wounded,
        };

        match reason {
            OwnerCloseReason::Preemption => {
                if record != OwnerRecordState::NotEngaged
                    && retirement == OwnerRetirementProof::Guarded
                    && commit_write_fenced
                    // Commit recovery can still read the record. If GC deletes
                    // an acknowledged abort first, a blind wound follows, and
                    // recovery takes it for a reclaimed commit (ADR-104). The
                    // owner acknowledges after the recovery ends.
                    && self.commit_write != CommitWrite::InFlight
                {
                    OwnerClosePlan::Transition(AbortTransition::Acknowledge)
                } else {
                    OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
                }
            }
            OwnerCloseReason::OwnerAbort
                if commit_write_started
                    && !matches!(
                        record,
                        OwnerRecordState::Wounded | OwnerRecordState::BlindWounded
                    ) =>
            {
                if retirement != OwnerRetirementProof::Unavailable {
                    OwnerClosePlan::PreserveCommit
                } else {
                    OwnerClosePlan::Transition(AbortTransition::WoundIfPresent)
                }
            }
            OwnerCloseReason::OwnerAbort => {
                if retirement != OwnerRetirementProof::Unavailable && commit_write_fenced {
                    OwnerClosePlan::Transition(AbortTransition::Acknowledge)
                } else {
                    OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
                }
            }
        }
    }

    /// Reports whether the owner can prove that no operation of the identity
    /// is active or can still publish an effect.
    fn is_quiescent(&self) -> bool {
        matches!(
            self.operations,
            OwnerOperations::Internal
                | OwnerOperations::Guarded {
                    active: 0,
                    unresolved: false,
                }
        )
    }

    fn has_active_operations(&self) -> bool {
        matches!(
            self.operations,
            OwnerOperations::Guarded { active, .. } if active > 0
        )
    }
}

struct OwnedTxRuntime {
    record: Option<TxStatusEntry>,
    lifecycle: OwnerLifecycle,
    /// An owner abort failed, and the `Monitor` retries it in the background
    /// (see [`Monitor::abort_owned_tx`]).
    abort_retrying: bool,
}

impl OwnedTxRuntime {
    fn new(record: Option<TxStatusEntry>) -> Self {
        Self {
            record,
            lifecycle: OwnerLifecycle::default(),
            abort_retrying: false,
        }
    }

    /// Reports whether the identity sent no record write, holds no recovery
    /// manifest, and has a retirement proof. Then a later wound of it can be
    /// acknowledged after its owner state is gone (ADR-059).
    fn retires_without_record(&self) -> bool {
        let Some(record) = &self.record else {
            return false;
        };
        record.status == TxCommitStatus::Pending
            && record.last_observation.is_none()
            && record.refresh_state == RefreshState::NotStarted
            && record.recovery == TxRecoveryManifest::default()
            && self.lifecycle.commit_write == CommitWrite::NotStarted
            && self.lifecycle.is_quiescent()
    }

    /// Reports whether this database instance knows that the engaged identity
    /// cannot commit, although its record can still be pending: a wound or an
    /// owner abort closed its owner admission before its commit write. An engaged
    /// identity commits only through its record write, and
    /// `begin_commit_write` refuses it now. So a local waiter treats it as
    /// aborted at once. The owner abort makes the outcome durable, and other
    /// instances still wait for the stored status.
    fn cannot_commit(&self) -> bool {
        self.lifecycle.admission == OwnerAdmission::Closed
            && self.lifecycle.commit_write == CommitWrite::NotStarted
            && self
                .record
                .as_ref()
                .is_some_and(|record| !record.status.is_final())
    }

    /// Closes owner admission and selects the close plan. With an
    /// acknowledgement, it also returns a copy of the recovery manifest for
    /// the `Aborted` record. An acknowledgement needs a quiescent owner: no
    /// owner operation is active, or an internal protocol closes only after
    /// its mutations. So the manifest cannot grow after this copy. The copy
    /// stays valid when this owner state becomes foreign before the write,
    /// which removes the manifest from the state.
    fn close(&mut self, reason: OwnerCloseReason) -> (OwnerClosePlan, TxRecoveryManifest) {
        let record = match self.record.as_mut() {
            Some(record) => {
                record.refresh_state = RefreshState::Stopped;
                match record.status {
                    TxCommitStatus::Wounded => OwnerRecordState::Wounded,
                    TxCommitStatus::BlindWounded => OwnerRecordState::BlindWounded,
                    _ => OwnerRecordState::Other,
                }
            }
            None => OwnerRecordState::NotEngaged,
        };
        let plan = self.lifecycle.close(reason, record);
        let recovery = match (plan, &self.record) {
            (OwnerClosePlan::Transition(AbortTransition::Acknowledge), Some(record)) => {
                record.recovery.clone()
            }
            _ => TxRecoveryManifest::default(),
        };
        (plan, recovery)
    }
}

enum RemoteLivenessDecision {
    Live,
    Expired,
    Owned(TxStatusEvidence),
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
    fn owned(record: Option<TxStatusEntry>) -> Self {
        Self {
            role: TxRuntimeRole::Owned(Box::new(OwnedTxRuntime::new(record))),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AbortTransition {
    Acknowledge,
    EnsureWounded,
    WoundIfPresent,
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

/// A failure to persist the committed record.
struct CommitWriteError {
    error: TransError,
    /// A create of the record ended in doubt, so it can still land.
    create_may_land: bool,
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

struct PendingWrite {
    record: TxRecord,
    expected: Option<Observation<TxRecord>>,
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
    fn note_pinned_locks(&mut self, tid: TxId, locks: Vec<TxLock>, capacity: usize) {
        let mut pinned = self.pinned_locks.remove(&tid).unwrap_or_default();
        for lock in locks {
            if !pinned.contains(&lock) {
                pinned.push(lock);
            }
        }
        self.pinned_locks.insert(tid, pinned);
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

struct Inner {
    tx_records: TxRecordStore,
    timeline: Timeline,
    final_status: Mutex<FinalStatusCache>,
    // Weak so a `Monitor` clone captured inside a spawned task does not keep
    // the [`Background`] alive across DB shutdown. `Engine` is the single
    // strong owner.
    background: Weak<Background>,
    retry: RetryTiming,
    timing: ProtocolTiming,
    clock: WallClock,
    // Reports the wounds whose lock sets GC must release.
    gc_hints: GcHints,
    // Runtime entries are partitioned into independent shards keyed by tid.
    // One lock keeps ownership, liveness, and waiter updates atomic for a given
    // transaction while the role enum prevents owned and foreign state from
    // coexisting.
    shards: Sharded<Mutex<State>>,
    expiries: ExpiryCounters,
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

/// Tracks the lifecycle of transactions: commit, abort, status queries, and
/// asynchronous waits.
#[derive(Clone)]
pub struct Monitor {
    inner: Arc<Inner>,
}

/// Tracks one owner-side protocol execution so a concurrent local wound can
/// distinguish an acknowledged retirement from work that may still publish.
/// Dropping the operation without [`Self::settle`], for example when a future
/// is cancelled, leaves it unresolved.
#[must_use = "dropping an owner operation leaves it unresolved"]
pub(crate) struct OwnerOperation {
    monitor: Monitor,
    tid: TxId,
    completed: bool,
}

impl OwnerOperation {
    /// The identity of this operation.
    pub(crate) fn id(&self) -> &TxId {
        &self.tid
    }

    /// Ends the operation. Without `pending_writes`, it records that no write
    /// of the identity can land after this point. With `pending_writes`, it
    /// stays unresolved, so a later abort stays pinned.
    pub(crate) fn settle(mut self, pending_writes: bool) {
        if !pending_writes {
            self.monitor.finish_owner_operation(&self.tid, false);
            self.completed = true;
        }
    }

    // Fixture: a short form of `settle(false)`.
    /// Records that the owner operation returned normally, including with a
    /// classified error, so it cannot publish anything after this point.
    #[cfg(test)]
    pub(crate) fn complete(self) {
        self.settle(false);
    }
}

impl Drop for OwnerOperation {
    fn drop(&mut self) {
        if !self.completed {
            self.monitor.finish_owner_operation(&self.tid, true);
        }
    }
}

/// Outcome of aborting a transaction from its owning Database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnerAbortOutcome {
    /// The abort is acknowledged and eligible for ordinary GC.
    Acknowledged,
    /// The abort is final but pinned because owner work remains unresolved.
    Pinned,
    /// The transaction committed before owner-side retirement won.
    Committed,
    /// A commit write was dispatched, so the abort must preserve its outcome.
    CommitOutcomePreserved,
    /// The Monitor had already stopped tracking the transaction.
    AlreadyFinished,
}

/// Durable recovery manifest needed to recover a pending transaction after its
/// owner disappears.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TxRecoveryManifest {
    pub(crate) locks: Vec<TxLock>,
    pub(crate) collection_changes: Vec<TxCollectionChange>,
    pub(crate) prepared_collections: Vec<CollectionAddress>,
    /// The copy identity of the backup that the identity belongs to
    /// (ADR-126).
    pub(crate) backup_copy: Option<TxId>,
}

impl TxRecoveryManifest {
    /// Applies the durable recovery manifest to a transaction record.
    pub(crate) fn apply_to(self, record: &mut TxRecord) {
        record.locks = self.locks;
        record.collection_changes = self.collection_changes;
        record.prepared_collections = self.prepared_collections;
        record.backup_copy = self.backup_copy;
    }

    /// Adds `locks` to the lock set of the identity (ADR-095). A lock on a
    /// target that the set already has replaces it only when the new lock is a
    /// write lock.
    fn add_locks(&mut self, locks: impl IntoIterator<Item = TxLock>) {
        let mut index: HashMap<LockTarget, usize> = self
            .locks
            .iter()
            .enumerate()
            .map(|(i, lock)| (LockTarget::of(lock), i))
            .collect();
        for lock in locks {
            match index.entry(LockTarget::of(&lock)) {
                Entry::Occupied(entry) => {
                    if lock.typ() == LockType::Write {
                        self.locks[*entry.get()] = lock;
                    }
                }
                Entry::Vacant(entry) => {
                    entry.insert(self.locks.len());
                    self.locks.push(lock);
                }
            }
        }
    }
}

/// The object that a recorded lock locks, without its lock type.
#[derive(PartialEq, Eq, Hash)]
enum LockTarget {
    Key(LogicalKey),
    Membership(LeafRef),
    Directory(CollectionAddress),
    TopologyParticipant(CollectionAddress),
    StructuralGate(CollectionAddress, Option<NodeId>),
}

impl LockTarget {
    fn of(lock: &TxLock) -> Self {
        match lock {
            TxLock::Key { key, .. } => Self::Key(key.clone()),
            TxLock::Membership { leaf, .. } => Self::Membership(leaf.clone()),
            TxLock::Directory { collection, .. } => Self::Directory(collection.clone()),
            TxLock::TopologyParticipant { collection } => {
                Self::TopologyParticipant(collection.clone())
            }
            TxLock::StructuralGate { collection, node } => {
                Self::StructuralGate(collection.clone(), *node)
            }
        }
    }
}

/// A transaction status known to be durable and final.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxFinalStatus {
    Committed,
    Aborted,
}

/// A value written by a transaction, including whether it was deleted or absent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TValue {
    pub value: Arc<[u8]>,
    pub deleted: bool,
    /// True when the transaction committed without writing this value.
    pub not_written: bool,
}

/// A transaction's commit status for a specific key, plus the value written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyCommitStatus {
    pub status: TxCommitStatus,
    pub value: TValue,
    /// The backup instant that a committed transaction is after (ADR-126).
    pub after_instant: Option<TxId>,
}

/// What this database instance knows about the value of a transaction for one
/// key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CommittedValue {
    /// The status, and the value when the transaction committed.
    Known(KeyCommitStatus),
    /// A blind wound, or a committed record that GC reclaimed. The transaction
    /// holds no value in a current object, or in an observation that reaches
    /// `after`. An older observation can still name it where it held a value
    /// (ADR-104).
    NoValueAfter {
        status: TxCommitStatus,
        after: Requirement,
    },
}

/// The final record of a transaction, or the requirement after which GC
/// reclaimed it.
enum FinalRecord {
    Present(Observation<TxRecord>),
    Reclaimed(Requirement),
}

/// Transaction status together with the exact evidence used to resolve it.
struct TxStatusEvidence {
    /// The persisted status, or `None` for a missing record.
    stored: Option<TxCommitStatus>,
    observation: Option<Observation<TxRecord>>,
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

    fn observed(status: TxStatus) -> Self {
        Self {
            stored: status.status(),
            observation: Some(status.observation),
            aborted_locally: false,
        }
    }

    fn cached_final(status: TxCommitStatus) -> Self {
        Self {
            stored: Some(status),
            observation: None,
            aborted_locally: false,
        }
    }

    fn status(&self) -> TxCommitStatus {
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

impl Monitor {
    /// Creates a monitor with retry-backoff and transaction-liveness timing.
    /// The `wait` schedule of `retry` tunes the writes of transaction records,
    /// and `holder_poll` tunes the polls of the commit status of a peer
    /// transaction and the waits for a lock holder (ADR-024). The
    /// `contention` schedule tunes the wounds that the refresh of a live owner
    /// rejected.
    pub fn with_config(
        tx_records: TxRecordStore,
        timeline: Timeline,
        background: Weak<Background>,
        retry: RetryTiming,
        timing: ProtocolTiming,
        gc_hints: GcHints,
    ) -> Self {
        Monitor {
            inner: Arc::new(Inner {
                tx_records,
                timeline,
                final_status: Mutex::new(FinalStatusCache::new(FINAL_STATUS_CACHE_SIZE)),
                background,
                retry,
                timing,
                clock: WallClock::new(timing.max_clock_skew()),
                gc_hints,
                shards: Sharded::new(|_| Mutex::new(State::default())),
                expiries: ExpiryCounters::default(),
            }),
        }
    }

    /// Returns final-status cache activity and liveness decisions since the
    /// previous sample.
    pub(crate) fn stats_and_reset(&self) -> MonitorStats {
        let mut stats = self.inner.final_status.lock().unwrap().take_stats();
        stats += self.inner.expiries.take();
        stats
    }

    pub(crate) fn protocol_timing(&self) -> ProtocolTiming {
        self.inner.timing
    }

    /// The schedule of the polls of a lock holder (ADR-024).
    pub(crate) fn holder_poll(&self) -> RetrySchedule {
        self.inner.retry.holder_poll
    }

    /// Registers a new pending local transaction.
    pub(crate) fn begin_tx(&self, tid: &TxId) {
        self.register_tx(tid, TxRecoveryManifest::default());
    }

    /// Registers a transaction and makes its recovery manifest durable before
    /// returning.
    pub(crate) async fn begin_persisted_tx(
        &self,
        tid: &TxId,
        recovery: TxRecoveryManifest,
    ) -> Result<(), TransError> {
        self.register_tx(tid, recovery);
        self.persist_pending_tx(tid).await
    }

    /// Updates a pending transaction's recovery manifest and makes the result
    /// durable before returning.
    pub(crate) async fn update_pending_tx(
        &self,
        tid: &TxId,
        update: impl FnOnce(&mut TxRecoveryManifest) + Send,
    ) -> Result<(), TransError> {
        {
            let mut st = self.shard_for(tid).lock().unwrap();
            let entry = st
                .transactions
                .get_mut(tid)
                .ok_or_else(|| TransError::other("pending transaction was not begun"))?;
            let TxRuntimeRole::Owned(owned) = &mut entry.role else {
                return Err(TransError::other(
                    "pending transaction is tracked as foreign",
                ));
            };
            let record = owned
                .record
                .as_mut()
                .ok_or_else(|| TransError::other("pending transaction was not begun"))?;
            update(&mut record.recovery);
        }
        self.persist_pending_tx(tid).await
    }

    /// Opens one owner-side protocol execution for `tid`.
    ///
    /// The guard is deliberately registered before the transaction publishes a
    /// holder. If the future is dropped, its guard records an unresolved
    /// operation and any later wound must remain pinned.
    pub(crate) fn begin_owner_operation(&self, tid: &TxId) -> Result<OwnerOperation, TransError> {
        let mut st = self.shard_for(tid).lock().unwrap();
        let capacity = (MAX_RECENT_LOCAL / self.inner.shards.len()).max(1);
        st.note_recent_local(*tid, capacity);
        let owned = match st.transactions.entry(*tid) {
            Entry::Vacant(entry) => {
                let entry = entry.insert(TxRuntimeEntry::owned(None));
                let TxRuntimeRole::Owned(owned) = &mut entry.role else {
                    unreachable!();
                };
                owned
            }
            Entry::Occupied(entry) => match &mut entry.into_mut().role {
                TxRuntimeRole::Owned(owned) => owned,
                TxRuntimeRole::Foreign(_) => {
                    return Err(TransError::other(
                        "transaction identity is already tracked as foreign",
                    ));
                }
            },
        };
        owned.lifecycle.begin_operation()?;
        Ok(OwnerOperation {
            monitor: self.clone(),
            tid: *tid,
            completed: false,
        })
    }

    /// Reports whether the identity `tid` opened an owner operation in this
    /// database instance less than [`LOCAL_RETENTION`] ago (ADR-085).
    pub(crate) fn is_recent_local(&self, tid: &TxId) -> bool {
        self.shard_for(tid)
            .lock()
            .unwrap()
            .recent_local
            .get(tid)
            .is_some_and(|at| rt::Instant::now().saturating_duration_since(*at) < LOCAL_RETENTION)
    }

    /// Whether this database instance still tracks `tid` as one of its locked-commit identities.
    /// A wounded identity remains tracked until its owner acknowledges it or
    /// cancellation recovery releases local ownership. Transactions that never
    /// engage the locked commit are not tracked.
    pub(crate) fn is_tracked_local(&self, tid: &TxId) -> bool {
        self.shard_for(tid)
            .lock()
            .unwrap()
            .transactions
            .get(tid)
            .is_some_and(|entry| {
                matches!(&entry.role, TxRuntimeRole::Owned(owned) if owned.record.is_some())
            })
    }

    /// Adds `locks` to the lock set of an owned identity and returns the whole
    /// set (ADR-095). The owner adds a lock before it sends the CAS that takes
    /// it, so every record that the owner writes lists the lock even if the CAS
    /// lands late. The set keeps the locks of every commit pass of the
    /// identity. Returns only `locks` if the transaction is no longer tracked.
    pub(crate) fn add_tx_locks(
        &self,
        tid: &TxId,
        locks: impl IntoIterator<Item = TxLock>,
    ) -> Vec<TxLock> {
        let mut st = self.shard_for(tid).lock().unwrap();
        let mut recovery = match st.transactions.get_mut(tid) {
            Some(TxRuntimeEntry {
                role: TxRuntimeRole::Owned(owned),
                ..
            }) => match owned.record.as_mut() {
                Some(record) => {
                    record.recovery.add_locks(locks);
                    return record.recovery.locks.clone();
                }
                None => TxRecoveryManifest::default(),
            },
            _ => TxRecoveryManifest::default(),
        };
        recovery.add_locks(locks);
        recovery.locks
    }

    /// Starts a background task that periodically refreshes the pending record so
    /// the transaction is not considered expired. The task is aborted when its
    /// [`Background`] is dropped.
    pub(crate) fn start_refresh_tx(&self, tid: &TxId) {
        let need_start = {
            let mut st = self.shard_for(tid).lock().unwrap();
            match st.transactions.get_mut(tid) {
                Some(TxRuntimeEntry {
                    role: TxRuntimeRole::Owned(owned),
                    ..
                }) if owned.lifecycle.admission == OwnerAdmission::Open => {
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
        };
        if !need_start {
            return;
        }
        // The captured `Monitor` clone only holds a `Weak<Background>`, so it
        // does not keep `Background` alive past DB shutdown. If `Background`
        // is already gone the refresh is silently skipped.
        let Some(bg) = self.inner.background.upgrade() else {
            return;
        };
        let m = self.clone();
        let tid = *tid;
        bg.spawn(async move {
            m.refresh_pending(tid).await;
        });
    }

    /// Marks the transaction committed, writing the final transaction record
    /// (if it produced any writes or held any locks), updating local storage,
    /// and notifying waiters.
    ///
    /// Returns [`TransError::AlreadyFinalized`] without a write when the
    /// identity cannot commit. The caller then aborts the identity.
    pub(crate) async fn commit_tx(&self, record: TxRecord) -> Result<(), TransError> {
        let tid = record.id;
        // In v2 the transaction record is the value store: it must be persisted
        // whenever the transaction has writes (the committed values readers
        // help-forward), a recovery manifest, or a backup instant that other
        // instances read (ADR-126). A read-only transaction
        // carries neither, so it skips the write entirely — its in-memory
        // bookkeeping is simply cleared below. This is the create-or-flip commit
        // point: `persist_committed_record` creates the committed record when no
        // pending one was written (the short-transaction case where the lazy
        // refresh never fired), or CASes pending -> committed otherwise.
        if !record.locks.is_empty()
            || !record.writes.is_empty()
            || !record.collection_changes.is_empty()
            || !record.prepared_collections.is_empty()
            || record.backup_copy.is_some()
        {
            // The refresh stops first, so that it sends no create of the
            // pending record after the check of `begin_commit_write`.
            self.stop_tx_refresh(&tid);
            // This handshake shares the owner-state lock with local wounding.
            // Either the wound closes admission first, or the commit is marked
            // as dispatched before a local task can report safe retirement.
            self.begin_commit_write(&tid)?;
            let result = self.persist_committed_record(record).await;
            let create_may_land = result.as_ref().is_err_and(|error| error.create_may_land);
            let lost = result
                .as_ref()
                .is_err_and(|error| matches!(error.error, TransError::AlreadyFinalized));
            self.finish_commit_write(&tid, create_may_land, lost);
            tracing::debug!(
                target: "glassdb::monitor",
                tx = %tid,
                written = result.is_ok(),
                create_may_land,
                lost,
                "commit record write ended"
            );
            // `context` preserves the `AlreadyFinalized` sentinel so the commit
            // path can recognize an abort-side final status, as well as any
            // classification of an escaping error.
            // In-doubt outcomes are normally retried inside
            // `persist_committed_record` because the record is keyed by transaction
            // identity and the write is idempotent.
            result.map_err(|error| error.error.context("writing transaction record"))?;
            self.finish_local_tx(&tid);
        } else {
            tracing::debug!(target: "glassdb::monitor", tx = %tid, "committed without a record");
            self.finish_tx_without_record(&tid);
        }
        Ok(())
    }

    /// Commits the transaction `tid` from [`Self::begin_persisted_tx`] with no
    /// writes, and returns its final status. Its record keeps the registered
    /// recovery manifest, so that GC releases each claim before it deletes the
    /// record. If `tid` cannot commit, this aborts it and returns `Aborted`,
    /// and the abort acknowledges a wound (ADR-059).
    pub(crate) async fn finish_persisted_tx(
        &self,
        tid: &TxId,
    ) -> Result<TxFinalStatus, TransError> {
        let mut record = TxRecord::new(*tid, TxCommitStatus::Committed);
        self.apply_recovery(tid, &mut record);
        match self.commit_tx(record).await {
            Ok(()) => Ok(TxFinalStatus::Committed),
            Err(TransError::AlreadyFinalized) => {
                self.abort_owned_tx(tid).await?;
                Ok(TxFinalStatus::Aborted)
            }
            Err(error) => Err(error),
        }
    }

    /// Acknowledges the wound `observed` of an identity that retired in this
    /// database instance without a record. Returns the `Aborted` status, or
    /// `None` when this instance has no retirement proof for the identity.
    ///
    /// A peer can wound such an identity after it retired, through an old
    /// view of one of its holders. Its owner state is gone, so only this
    /// proof lets the wound be acknowledged (ADR-059).
    pub(crate) async fn acknowledge_retired_wound(
        &self,
        tid: &TxId,
        observed: &Observation<TxRecord>,
    ) -> Result<Option<TxStatus>, TransError> {
        let retired = self
            .shard_for(tid)
            .lock()
            .unwrap()
            .retired_without_record
            .contains(tid);
        if !retired {
            return Ok(None);
        }
        // The proof stays until eviction, so a later wound of the same
        // identity is acknowledged too.
        let (status, _) = self
            .advance_abort_transition(
                tid,
                observed,
                AbortTransition::Acknowledge,
                &TxRecoveryManifest::default(),
            )
            .await?;
        Ok((status.status() == Some(TxCommitStatus::Aborted)).then_some(status))
    }

    /// Aborts a transaction owned by this Database, deriving the strongest safe
    /// durable state from tracked owner activity.
    ///
    /// Quiescent work may acknowledge `Aborted`; a dropped operation remains
    /// pinned as `Wounded`. An unresolved commit write stays in doubt
    /// (ADR-057) instead of manufacturing an abort-side record.
    ///
    /// After an error, this `Monitor` retries the abort in the background
    /// and returns the error. When no clean-shutdown work can start any
    /// more, the call runs the retry itself, and returns only when the
    /// record has a final status. A success wakes the local waiters at once. The
    /// abort closed owner admission and stopped the lease refresh, so after
    /// one pending timeout the lease of the identity has expired on the
    /// owner's clock. Then the `Monitor` turns its local owner state into
    /// foreign state, so that local waiters resolve the identity from its
    /// transaction record, as peers do. It also resolves the identity as a
    /// peer until the record has a final status, so that the locks of the
    /// identity do not stay without a record when no transaction waits for
    /// it. While the retry runs, a later call returns
    /// [`OwnerAbortOutcome::AlreadyFinished`].
    pub(crate) async fn abort_owned_tx(&self, tid: &TxId) -> Result<OwnerAbortOutcome, TransError> {
        if self.is_abort_retrying(tid) {
            return Ok(OwnerAbortOutcome::AlreadyFinished);
        }
        let result = self.close_and_abort_owned_tx(tid).await;
        if result.is_err() {
            self.retry_abort(tid).await;
        }
        result
    }

    async fn close_and_abort_owned_tx(&self, tid: &TxId) -> Result<OwnerAbortOutcome, TransError> {
        let (plan, recovery) = self.owner_close_plan(tid);
        let transition = match plan {
            OwnerClosePlan::Transition(transition) => transition,
            OwnerClosePlan::PreserveCommit => {
                // The owner has stopped, but its commit outcome is unknown.
                // Retaining local Pending state would keep waiters from using
                // durable recovery after the refresher has stopped.
                self.finish_local_tx(tid);
                return Ok(OwnerAbortOutcome::CommitOutcomePreserved);
            }
            OwnerClosePlan::AlreadyFinished => return Ok(OwnerAbortOutcome::AlreadyFinished),
        };
        let mut status = match self.owned_wound_observation(tid) {
            Some(observation) => TxStatus::from_observation(observation),
            None => {
                self.inner
                    .tx_records
                    .commit_status_at(tid, self.current_requirement())
                    .await?
            }
        };
        let mut backoff = self.inner.retry.wait.backoff();
        loop {
            if transition == AbortTransition::WoundIfPresent && status.observation.is_absent() {
                return Err(in_doubt(format!(
                    "transaction {tid} owner operation was dropped after commit write dispatch"
                )));
            }
            status = self
                .advance_abort_transition(tid, &status.observation, transition, &recovery)
                .await?
                .0;
            let outcome = match status.status() {
                Some(TxCommitStatus::Committed) => Some(OwnerAbortOutcome::Committed),
                Some(TxCommitStatus::Aborted) => Some(OwnerAbortOutcome::Acknowledged),
                Some(TxCommitStatus::Wounded | TxCommitStatus::BlindWounded)
                    if transition != AbortTransition::Acknowledge =>
                {
                    Some(OwnerAbortOutcome::Pinned)
                }
                Some(
                    TxCommitStatus::Wounded
                    | TxCommitStatus::BlindWounded
                    | TxCommitStatus::Pending,
                )
                | None => None,
            };
            if let Some(outcome) = outcome {
                tracing::debug!(
                    target: "glassdb::monitor",
                    tx = %tid,
                    ?transition,
                    ?outcome,
                    "owner abort ended"
                );
                if outcome == OwnerAbortOutcome::Pinned {
                    self.finish_pinned_tx(tid);
                } else {
                    self.finish_local_tx(tid);
                }
                return Ok(outcome);
            }
            rt::sleep(backoff.next_delay()).await;
        }
    }

    /// Preempts a transaction under wound-wait, returning the durable final
    /// status that wins.
    ///
    /// A committed transaction is left untouched. A pending refresh does not
    /// defeat a wound: after each rejected wound, the wound is sent again
    /// until either the abort lands or the owner commits.
    pub(crate) async fn preempt_tx(&self, tid: &TxId) -> Result<TxFinalStatus, TransError> {
        let (transition, recovery) = self.preemption_plan(tid);
        // Proof for a pending or missing record: conditional mutation
        // (Rejected create). A rejected wound reads the record again at a new
        // barrier. Proof for a final record: stable fact (Transaction
        // lifecycle). A caller usually read the holder just before, so the
        // cache holds that observation.
        let mut status = self
            .inner
            .tx_records
            .commit_status_at(tid, Requirement::ANY)
            .await
            .map_err(|e| {
                TransError::Storage(e.context(format!("reading status of wound target {tid}")))
            })?;
        let mut rejected = self.inner.retry.contention.backoff();
        let mut unavailable = self.inner.retry.wait.backoff();
        loop {
            let settled = self
                .advance_abort_transition(tid, &status.observation, transition, &recovery)
                .await?
                .0;
            match settled.status() {
                Some(TxCommitStatus::Committed) => return Ok(TxFinalStatus::Committed),
                Some(TxCommitStatus::Aborted) => return Ok(TxFinalStatus::Aborted),
                // The caller removes the holder with a CAS on the current
                // object, so a blind wound holds no committed effect there.
                Some(TxCommitStatus::Wounded | TxCommitStatus::BlindWounded)
                    if transition != AbortTransition::Acknowledge =>
                {
                    return Ok(TxFinalStatus::Aborted);
                }
                Some(
                    TxCommitStatus::Wounded
                    | TxCommitStatus::BlindWounded
                    | TxCommitStatus::Pending,
                )
                | None => {}
            }
            // Lease expiry must stop here because the refresh proves liveness.
            // Wound-wait is authorized by priority instead, so the wound is
            // sent again. A live owner refreshes its record during the wait,
            // so the next wound expects a status read after the wait. The
            // refresh is a short write of a writer that is still live, so the
            // wait uses the contention schedule.
            rt::sleep(rejected.next_delay()).await;
            status = self
                .read_tx_status_retrying_unavailable(tid, &mut unavailable)
                .await?;
        }
    }

    /// Returns the commit status, checking locally first then remote storage.
    /// A missing record is pending until the grace period ends, and then
    /// wounded.
    pub(crate) async fn tx_status(&self, tid: &TxId) -> Result<TxCommitStatus, TransError> {
        Ok(self
            .resolve_tx_status_at(tid, self.current_requirement())
            .await?
            .status())
    }

    /// Reports whether the transaction record of `tid` is stored as pending
    /// in a state that satisfies `requirement`, or in the record that its
    /// owner in this database instance knows before its commit write. Then
    /// `tid` had not committed at `requirement`, because a record does not
    /// come back to pending (ADR-111). A missing record shows no such thing:
    /// GC can have reclaimed the record of a committed identity (ADR-104).
    pub(crate) async fn is_pending_at(
        &self,
        tid: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let evidence = self.resolve_tx_status_at(tid, requirement).await?;
        Ok(evidence.stored == Some(TxCommitStatus::Pending))
    }

    /// Returns the commit status using a caller-provided observation bound.
    pub(crate) async fn tx_status_at(
        &self,
        tid: &TxId,
        requirement: Requirement,
    ) -> Result<TxCommitStatus, TransError> {
        Ok(self.resolve_tx_status_at(tid, requirement).await?.status())
    }

    /// Returns the final status of `tid` if this database instance already
    /// knows it, without backend I/O. `None` does not mean that the identity
    /// is live.
    pub(crate) fn known_final_status(&self, tid: &TxId) -> Option<TxCommitStatus> {
        match self.owned_status_evidence(tid) {
            Ok(Some(evidence)) => {
                let status = evidence.status();
                return status.is_final().then_some(status);
            }
            Ok(None) => {}
            Err(_) => return None,
        }
        self.cached_final_status(tid)
    }

    /// Reports whether `tid` was wounded or aborted, for its owner before its
    /// commit write.
    ///
    /// The wound can be local only: the write of a wound by another
    /// transaction of this database instance can fail after it closed the
    /// owner admission. The identity still cannot commit, and the other
    /// transactions of the instance already treat it as aborted. Without a
    /// local answer, this reads the durable status, because local owner state
    /// may not yet reflect the wound of a peer.
    pub(crate) async fn is_wounded(&self, tid: &TxId) -> Result<bool, TransError> {
        let is_wound = |status| {
            matches!(
                status,
                TxCommitStatus::Wounded | TxCommitStatus::BlindWounded | TxCommitStatus::Aborted
            )
        };
        if self
            .owned_status_evidence(tid)?
            .is_some_and(|evidence| is_wound(evidence.status()))
        {
            return Ok(true);
        }
        let status = self
            .inner
            .tx_records
            .commit_status_at(tid, self.current_requirement())
            .await?;
        // The owner asks before its commit write, so it has not committed and
        // a blind wound is a wound of this identity too.
        let wounded = status.status().is_some_and(is_wound);
        if wounded {
            self.record_durable_observation(tid, &status.observation);
        }
        Ok(wounded)
    }

    /// Waits for and returns a transaction's durable final status.
    pub(crate) async fn await_tx_final(&self, tid: &TxId) -> Result<TxFinalStatus, TransError> {
        // A stale pending or missing status only delays the return by one
        // poll, or leads to a wound of an expired lease. Proof for that wound:
        // conditional mutation. The lease expiry counter then counts a lease
        // that the owner can have refreshed. Proof for a final status: stable
        // fact (Transaction lifecycle). A caller usually read the holder just
        // before, so the cache holds that observation. The resolutions after a
        // wait are current.
        let mut requirement = Requirement::ANY;
        loop {
            // Resolve before registering a waiter so local state retains
            // precedence over a potentially newer final-status cache entry.
            match self.tx_status_at(tid, requirement).await? {
                TxCommitStatus::Committed => return Ok(TxFinalStatus::Committed),
                // A blind holder cannot commit any more, so a waiter can go on.
                // It decides from the current object, which holds no committed
                // effect of a blind-wounded holder.
                TxCommitStatus::Aborted
                | TxCommitStatus::Wounded
                | TxCommitStatus::BlindWounded => {
                    return Ok(TxFinalStatus::Aborted);
                }
                TxCommitStatus::Pending => {}
            }

            // Notifications and poll failures are only wake-up hints. Resolve
            // again before returning so a cancelled poll cannot decide status.
            self.wait_for_tx_change(tid).await;
            requirement = self.current_requirement();
        }
    }

    /// Returns the first requirement at which an observation shows no value
    /// of `tid`, after this instance saw a blind wound of `tid` or found its
    /// committed record reclaimed (ADR-104). If this instance lost it, returns
    /// a requirement after now: the next read of the record learns a newer one.
    pub(crate) fn no_value_requirement(&self, tid: &TxId) -> Requirement {
        self.inner
            .final_status
            .lock()
            .unwrap()
            .no_value_after(tid)
            .unwrap_or_else(|| self.current_requirement())
    }

    /// Returns what this instance knows about the value of `tid` for `key`.
    /// The status read reaches `requirement`.
    pub(crate) async fn committed_value(
        &self,
        key: &LogicalKey,
        tid: &TxId,
        requirement: Requirement,
    ) -> Result<CommittedValue, TransError> {
        let evidence = self.resolve_tx_status_at(tid, requirement).await?;
        let status = evidence.status();
        let known = |value, after_instant| {
            Ok(CommittedValue::Known(KeyCommitStatus {
                status,
                value,
                after_instant,
            }))
        };
        if !matches!(
            status,
            TxCommitStatus::Committed | TxCommitStatus::BlindWounded
        ) {
            return known(TValue::default(), None);
        }
        let after = self.no_value_after(tid, &evidence);
        if after.is_some() || status == TxCommitStatus::BlindWounded {
            // Without the requirement of a blind wound, the next read of the
            // record learns a newer one.
            let after = after.unwrap_or_else(|| self.current_requirement());
            return Ok(CommittedValue::NoValueAfter { status, after });
        }

        let observed = match self.final_record(tid, status, evidence.observation).await? {
            FinalRecord::Present(observed) => observed,
            FinalRecord::Reclaimed(after) => {
                return Ok(CommittedValue::NoValueAfter { status, after });
            }
        };
        let record = observed
            .value()
            .ok_or_else(|| TransError::other(format!("missing final record for {tid}")))?;
        let value = match record.writes.iter().find(|entry| &entry.key == key) {
            Some(entry) => TValue {
                value: entry.value.clone(),
                deleted: entry.deleted,
                not_written: false,
            },
            None => TValue {
                not_written: true,
                ..Default::default()
            },
        };
        known(value, record.after_instant)
    }

    /// Conditionally pins an exact foreign transaction observation as wounded.
    /// The boolean reports a confirmed state change made by this call.
    async fn try_wound_observed(
        &self,
        tid: &TxId,
        expected: &Observation<TxRecord>,
    ) -> Result<(TxStatus, bool), TransError> {
        self.advance_abort_transition(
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
        let capacity = self.pinned_lock_capacity();
        self.shard_for(tid)
            .lock()
            .unwrap()
            .note_pinned_locks(*tid, record.locks.clone(), capacity);
        self.inner.gc_hints.schedule(*tid);
    }

    /// The number of pinned lock sets that one shard keeps.
    fn pinned_lock_capacity(&self) -> usize {
        (MAX_PINNED_LOCK_SETS / self.inner.shards.len()).max(1)
    }

    /// Resolves status at the requested bound together with its exact evidence.
    async fn resolve_tx_status_at(
        &self,
        tid: &TxId,
        requirement: Requirement,
    ) -> Result<TxStatusEvidence, TransError> {
        if let Some(evidence) = self.owned_status_evidence(tid)? {
            return Ok(evidence);
        }
        if let Some(status) = self.cached_final_status(tid) {
            return Ok(TxStatusEvidence::cached_final(status));
        }
        let status = self
            .inner
            .tx_records
            .commit_status_at(tid, requirement)
            .await?;
        self.resolve_remote_tx_status(tid, status).await
    }

    /// Persists the commit decision and resolves in-doubt mutations while its
    /// durable record can still be read back (ADR-009, ADR-057).
    async fn persist_committed_record(&self, mut record: TxRecord) -> Result<(), CommitWriteError> {
        let tid = &record.id;
        record.status = TxCommitStatus::Committed;
        let mut expected = {
            let st = self.shard_for(tid).lock().unwrap();
            st.transactions
                .get(tid)
                .and_then(|entry| match &entry.role {
                    TxRuntimeRole::Owned(owned) => owned
                        .record
                        .as_ref()
                        .and_then(|record| record.last_observation.clone()),
                    TxRuntimeRole::Foreign(_) => None,
                })
        };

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
            let mut backoff = self.inner.retry.wait.backoff();
            loop {
                let started_at = rt::Instant::now();
                let attempt = match &expected {
                    Some(observed) => self.inner.tx_records.set_if(&record, observed).await,
                    None => self.inner.tx_records.set(&record).await,
                };
                let failure = match attempt {
                    Ok(observed) => {
                        self.record_durable_observation(tid, &observed);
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
                        self.record_durable_observation(tid, &status.observation);
                        return Ok(());
                    }
                    CommitResolution::Reclaimed => {
                        // The blind wound says less than this owner knows: the
                        // identity committed, and GC reclaimed its record.
                        let now = self.current_requirement();
                        self.inner
                            .final_status
                            .lock()
                            .unwrap()
                            .note_reclaimed(*tid, now);
                        return Ok(());
                    }
                    CommitResolution::AlreadyFinalized => {
                        self.record_durable_observation(tid, &status.observation);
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
    async fn advance_abort_transition(
        &self,
        tid: &TxId,
        expected: &Observation<TxRecord>,
        transition: AbortTransition,
        recovery: &TxRecoveryManifest,
    ) -> Result<(TxStatus, bool), TransError> {
        let mut expected = expected.clone();
        let mut backoff = self.inner.retry.wait.backoff();
        loop {
            let current = TxStatus::from_observation(expected.clone());
            let record_state = TxRecordState::from_observation(&current.observation);
            let target = match classify_abort_observation(transition, record_state) {
                AbortObservationAction::Settled => {
                    self.record_durable_observation(tid, &current.observation);
                    return Ok((current, false));
                }
                AbortObservationAction::Write(target) => target,
            };
            let abort_record = build_abort_record(tid, target, recovery);
            let r = if expected.is_absent() {
                self.inner.tx_records.set(&abort_record).await
            } else {
                self.inner.tx_records.set_if(&abort_record, &expected).await
            };
            match r {
                Ok(observed) => {
                    self.record_durable_observation(tid, &observed);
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
                    self.record_durable_observation(tid, &st.observation);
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
                    self.record_durable_observation(tid, &st.observation);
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

    /// Copies the recovery manifest that this owner registered for `tid` into
    /// `record`.
    fn apply_recovery(&self, tid: &TxId, record: &mut TxRecord) {
        if let Some(TxRuntimeEntry {
            role: TxRuntimeRole::Owned(owned),
            ..
        }) = self.shard_for(tid).lock().unwrap().transactions.get(tid)
            && let Some(entry) = owned.record.as_ref()
        {
            entry.recovery.clone().apply_to(record);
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
            .inner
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

    async fn read_tx_status_retrying_unavailable(
        &self,
        tid: &TxId,
        backoff: &mut Backoff,
    ) -> Result<TxStatus, TransError> {
        loop {
            match self
                .inner
                .tx_records
                .commit_status_at(tid, self.current_requirement())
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

    fn finish_owner_operation(&self, tid: &TxId, unresolved: bool) {
        let mut st = self.shard_for(tid).lock().unwrap();
        let Some(entry) = st.transactions.get_mut(tid) else {
            return;
        };
        let TxRuntimeRole::Owned(owned) = &mut entry.role else {
            return;
        };
        owned.lifecycle.finish_operation(unresolved);
        let remove = owned.record.is_none() && !owned.lifecycle.has_active_operations();
        if remove && let Some(mut entry) = st.transactions.remove(tid) {
            notify_waiters(&mut entry.waiters);
        }
    }

    /// Closes local admission and selects the strongest transition justified
    /// without waiting for owner work to finish, with the recovery manifest
    /// for its record (see [`OwnedTxRuntime::close`]).
    fn preemption_plan(&self, tid: &TxId) -> (AbortTransition, TxRecoveryManifest) {
        let wound = (
            AbortTransition::EnsureWounded,
            TxRecoveryManifest::default(),
        );
        let mut st = self.shard_for(tid).lock().unwrap();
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
    /// from facts recorded by [`OwnerOperation`]. Untracked internal protocols
    /// call this only after their own mutation sequence has quiesced. Also
    /// returns the recovery manifest for the record of the transition (see
    /// [`OwnedTxRuntime::close`]).
    fn owner_close_plan(&self, tid: &TxId) -> (OwnerClosePlan, TxRecoveryManifest) {
        let finished = (
            OwnerClosePlan::AlreadyFinished,
            TxRecoveryManifest::default(),
        );
        let mut st = self.shard_for(tid).lock().unwrap();
        st.transactions
            .get_mut(tid)
            .and_then(|entry| entry.close_owner(OwnerCloseReason::OwnerAbort))
            .unwrap_or(finished)
    }

    /// Returns the durable observation of a wound on an owned transaction, when
    /// this Database already saw it.
    fn owned_wound_observation(&self, tid: &TxId) -> Option<Observation<TxRecord>> {
        let st = self.shard_for(tid).lock().unwrap();
        let TxRuntimeRole::Owned(owned) = &st.transactions.get(tid)?.role else {
            return None;
        };
        // Only the owner changes a `Wounded` record: other aborters settle on
        // it, a refresh or commit cannot replace it, and GC skips it
        // (ADR-071). So an old observation is still a correct CAS expectation,
        // and a stale one only fails the CAS and causes a read.
        owned
            .record
            .as_ref()?
            .last_observation
            .clone()
            .filter(|observation| {
                observation.value().is_some_and(|record| {
                    matches!(
                        record.status,
                        TxCommitStatus::Wounded | TxCommitStatus::BlindWounded
                    )
                })
            })
    }

    fn begin_commit_write(&self, tid: &TxId) -> Result<(), TransError> {
        let mut st = self.shard_for(tid).lock().unwrap();
        let owned = match st.transactions.entry(*tid) {
            Entry::Vacant(entry) => {
                let entry = entry.insert(TxRuntimeEntry::owned(None));
                let TxRuntimeRole::Owned(owned) = &mut entry.role else {
                    unreachable!();
                };
                owned
            }
            Entry::Occupied(entry) => match &mut entry.into_mut().role {
                TxRuntimeRole::Owned(owned) => owned,
                TxRuntimeRole::Foreign(_) => return Err(TransError::AlreadyFinalized),
            },
        };
        if owned
            .record
            .as_ref()
            .is_some_and(|record| record.status != TxCommitStatus::Pending)
        {
            return Err(TransError::AlreadyFinalized);
        }
        owned.lifecycle.begin_commit_write()
    }

    fn finish_commit_write(&self, tid: &TxId, create_may_land: bool, lost: bool) {
        let mut st = self.shard_for(tid).lock().unwrap();
        if let Some(TxRuntimeEntry {
            role: TxRuntimeRole::Owned(owned),
            ..
        }) = st.transactions.get_mut(tid)
        {
            owned.lifecycle.finish_commit_write(create_may_land, lost);
        }
    }

    /// Returns the lock set that this instance kept when it pinned `tid` as
    /// wounded. The set stays until [`Self::forget_pinned_locks`], so a
    /// failed or cancelled release can run again.
    pub(crate) fn pinned_locks(&self, tid: &TxId) -> Option<Vec<TxLock>> {
        self.shard_for(tid)
            .lock()
            .unwrap()
            .pinned_locks
            .get(tid)
            .cloned()
    }

    /// Drops the lock set of the pinned identity `tid` after a complete
    /// release. An unresolved owner operation can still add a lock later. That
    /// lock stays until a writer on the same key removes it, and a reader
    /// drops it at once.
    pub(crate) fn forget_pinned_locks(&self, tid: &TxId) {
        self.shard_for(tid).lock().unwrap().pinned_locks.remove(tid);
    }

    /// Finishes a local identity that this instance pinned as wounded, and
    /// keeps its lock set for GC. The wound is durable, so a release of these
    /// locks cannot expose an effect of the identity (ADR-059).
    fn finish_pinned_tx(&self, tid: &TxId) {
        let mut st = self.shard_for(tid).lock().unwrap();
        let Some(TxRuntimeEntry {
            role: TxRuntimeRole::Owned(_),
            ..
        }) = st.transactions.get(tid)
        else {
            return;
        };
        let Some(mut entry) = st.transactions.remove(tid) else {
            return;
        };
        notify_waiters(&mut entry.waiters);
        let TxRuntimeRole::Owned(owned) = entry.role else {
            return;
        };
        let locks = owned
            .record
            .map(|record| record.recovery.locks)
            .unwrap_or_default();
        if !locks.is_empty() {
            st.note_pinned_locks(*tid, locks, self.pinned_lock_capacity());
        }
    }

    /// Finishes a local identity that wrote no record, and keeps its
    /// retirement proof when it has one.
    fn finish_tx_without_record(&self, tid: &TxId) {
        let mut st = self.shard_for(tid).lock().unwrap();
        let retires = match st.transactions.get(tid) {
            Some(TxRuntimeEntry {
                role: TxRuntimeRole::Owned(owned),
                ..
            }) => owned.retires_without_record(),
            _ => return,
        };
        if let Some(mut entry) = st.transactions.remove(tid) {
            notify_waiters(&mut entry.waiters);
        }
        if retires {
            let capacity = (MAX_RETIRED_WITHOUT_RECORD / self.inner.shards.len()).max(1);
            st.note_retired_without_record(*tid, capacity);
        }
    }

    fn is_abort_retrying(&self, tid: &TxId) -> bool {
        let st = self.shard_for(tid).lock().unwrap();
        matches!(
            st.transactions.get(tid),
            Some(TxRuntimeEntry {
                role: TxRuntimeRole::Owned(owned),
                ..
            }) if owned.abort_retrying
        )
    }

    /// Retries the failed owner abort of `tid` until the lease of `tid`
    /// expires. Then gives `tid` to peer recovery, so that a final record
    /// exists also when no other transaction waits for `tid`.
    ///
    /// The retry runs as clean-shutdown work, so that no lock of `tid` stays
    /// without a record. When no such work can start any more, for example
    /// while shutdown drains, the caller runs it.
    async fn retry_abort(&self, tid: &TxId) {
        {
            let mut st = self.shard_for(tid).lock().unwrap();
            let Some(TxRuntimeEntry {
                role: TxRuntimeRole::Owned(owned),
                ..
            }) = st.transactions.get_mut(tid)
            else {
                return;
            };
            owned.abort_retrying = true;
        }
        let failed_at = rt::Instant::now();
        let deadline = failed_at + self.inner.timing.pending_timeout();
        let retry = || {
            let m = self.clone();
            let tid = *tid;
            async move { m.retry_then_recover(&tid, deadline, failed_at).await }
        };
        let spawned = self
            .inner
            .background
            .upgrade()
            .is_some_and(|bg| bg.spawn_waited(|_| retry()).is_some());
        if !spawned {
            retry().await;
        }
    }

    async fn retry_then_recover(&self, tid: &TxId, deadline: rt::Instant, failed_at: rt::Instant) {
        if self.retry_owner_abort(tid, deadline).await {
            self.inner.gc_hints.schedule(*tid);
            return;
        }
        tracing::debug!(
            target: "glassdb::monitor",
            tx = %tid,
            "owner abort retry ended at lease expiry"
        );
        self.recover_as_peer(tid, failed_at).await;
    }

    /// Retries the owner abort of `tid` until `deadline`. Returns whether an
    /// attempt succeeded.
    async fn retry_owner_abort(&self, tid: &TxId, deadline: rt::Instant) -> bool {
        let mut backoff = self.inner.retry.wait.backoff();
        loop {
            let remaining = deadline.saturating_duration_since(rt::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            if let Ok(Ok(_)) = rt::timeout(remaining, self.close_and_abort_owned_tx(tid)).await {
                return true;
            }
            let remaining = deadline.saturating_duration_since(rt::Instant::now());
            rt::sleep(backoff.next_delay().min(remaining)).await;
        }
    }

    /// Turns the local owner state of `tid` into foreign state and resolves
    /// `tid` as a peer does, until its record has a final status. A wound of
    /// an expired lease or of a missing record gives it one. The wound is
    /// durable, so this keeps the lock set of `tid` for GC.
    ///
    /// The owner saw the record state of `tid` last at `failed_at`, and its
    /// refresh had stopped, so the liveness timers start there. A refresh or
    /// a create that lands later changes the record, which starts them again.
    async fn recover_as_peer(&self, tid: &TxId, failed_at: rt::Instant) {
        let locks = {
            let mut st = self.shard_for(tid).lock().unwrap();
            let Some(entry) = st.transactions.get_mut(tid) else {
                return;
            };
            let TxRuntimeRole::Owned(owned) = &entry.role else {
                return;
            };
            let locks = owned
                .record
                .as_ref()
                .map(|record| record.recovery.locks.clone())
                .unwrap_or_default();
            let last_refresh = owned
                .record
                .as_ref()
                .and_then(|record| record.last_observation.clone())
                .and_then(|observation| TxStatus::from_observation(observation).last_update);
            entry.role = TxRuntimeRole::Foreign(ForeignTxRuntime {
                last_refresh: Some(WallTimeObservation::new(last_refresh, failed_at)),
            });
            // Local waiters now resolve `tid` from its record.
            notify_waiters(&mut entry.waiters);
            locks
        };
        let mut backoff = self.inner.retry.holder_poll.backoff();
        let status = loop {
            if let Ok(evidence) = self.fetch_remote_tx_status(tid).await {
                let status = evidence.status();
                if status.is_final() {
                    break status;
                }
            }
            rt::sleep(backoff.next_delay()).await;
        };
        let mut st = self.shard_for(tid).lock().unwrap();
        if status != TxCommitStatus::Committed && !locks.is_empty() {
            st.note_pinned_locks(*tid, locks, self.pinned_lock_capacity());
        }
        if let Some(entry) = st.transactions.get(tid)
            && matches!(entry.role, TxRuntimeRole::Foreign(_))
            && let Some(mut entry) = st.transactions.remove(tid)
        {
            notify_waiters(&mut entry.waiters);
        }
        drop(st);
        self.inner.gc_hints.schedule(*tid);
    }

    fn finish_local_tx(&self, tid: &TxId) {
        let mut st = self.shard_for(tid).lock().unwrap();
        let remove = st
            .transactions
            .get(tid)
            .is_some_and(|entry| matches!(entry.role, TxRuntimeRole::Owned(_)));
        if remove && let Some(mut entry) = st.transactions.remove(tid) {
            notify_waiters(&mut entry.waiters);
        }
    }

    fn register_tx(&self, tid: &TxId, recovery: TxRecoveryManifest) {
        let mut st = self.shard_for(tid).lock().unwrap();
        let record = TxStatusEntry {
            status: TxCommitStatus::Pending,
            last_observation: None,
            refresh_state: RefreshState::NotStarted,
            recovery,
        };
        match st.transactions.entry(*tid) {
            Entry::Vacant(entry) => {
                entry.insert(TxRuntimeEntry::owned(Some(record)));
            }
            Entry::Occupied(entry) => match &mut entry.into_mut().role {
                TxRuntimeRole::Owned(owned) => owned.record = Some(record),
                TxRuntimeRole::Foreign(_) => {
                    panic!("cannot register a foreign transaction identity as owned")
                }
            },
        }
    }

    /// Builds the next pending-record mutation from current owner state.
    fn pending_write_snapshot(
        &self,
        tid: &TxId,
        require_running_refresh: bool,
    ) -> Result<Option<PendingWrite>, TransError> {
        let mut st = self.shard_for(tid).lock().unwrap();
        let entry = st
            .transactions
            .get_mut(tid)
            .ok_or_else(|| TransError::other("pending transaction disappeared"))?;
        let TxRuntimeRole::Owned(owned) = &mut entry.role else {
            return Err(TransError::other(
                "pending transaction is tracked as foreign",
            ));
        };
        let record = owned
            .record
            .as_ref()
            .ok_or_else(|| TransError::other("pending transaction was not begun"))?;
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
            owned.lifecycle.pending_creates_may_land += 1;
        }
        Ok(Some(PendingWrite {
            record: pending_record,
            expected,
        }))
    }

    /// Sends a pending write from [`Self::pending_write_snapshot`]. A create
    /// leaves the count of creates that can land only when it landed or was
    /// rejected.
    async fn write_pending(
        &self,
        write: &PendingWrite,
    ) -> Result<Observation<TxRecord>, StorageError> {
        let Some(observed) = &write.expected else {
            let result = self.inner.tx_records.set(&write.record).await;
            if matches!(result, Ok(_) | Err(StorageError::Precondition)) {
                let tid = &write.record.id;
                let mut st = self.shard_for(tid).lock().unwrap();
                if let Some(TxRuntimeEntry {
                    role: TxRuntimeRole::Owned(owned),
                    ..
                }) = st.transactions.get_mut(tid)
                {
                    let count = &mut owned.lifecycle.pending_creates_may_land;
                    debug_assert!(*count > 0, "a pending create left an empty count");
                    *count = count.saturating_sub(1);
                }
            }
            return result;
        };
        self.inner.tx_records.set_if(&write.record, observed).await
    }

    async fn persist_pending_tx(&self, tid: &TxId) -> Result<(), TransError> {
        let mut backoff = self.inner.retry.wait.backoff();
        loop {
            let write = self
                .pending_write_snapshot(tid, false)?
                .ok_or(TransError::AlreadyFinalized)?;
            match self.write_pending(&write).await {
                Ok(observed) => {
                    self.record_durable_observation(tid, &observed);
                    self.start_refresh_tx(tid);
                    return Ok(());
                }
                Err(StorageError::Precondition) => {
                    // Proof for a pending record: conditional mutation. The
                    // rejection keeps a newer cached state, so this load finds
                    // the write that won without a backend read when it came
                    // through this instance. Proof for a final record: stable
                    // fact.
                    let mut status = self
                        .inner
                        .tx_records
                        .commit_status_at(tid, Requirement::ANY)
                        .await?;
                    if status.observation.is_absent() {
                        // Proof for a missing record: a read at the current
                        // requirement.
                        status = self
                            .inner
                            .tx_records
                            .commit_status_at(tid, self.current_requirement())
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
                        self.record_durable_observation(tid, &status.observation);
                        return Err(TransError::AlreadyFinalized);
                    }
                    self.record_durable_observation(tid, &status.observation);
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

    async fn final_record(
        &self,
        tid: &TxId,
        expected_status: TxCommitStatus,
        known: Option<Observation<TxRecord>>,
    ) -> Result<FinalRecord, TransError> {
        if let Some(observed) = known
            && observed
                .value()
                .is_some_and(|record| record.status == expected_status)
        {
            return Ok(FinalRecord::Present(observed));
        }
        match self
            .inner
            .tx_records
            .get_at(tid, self.current_requirement())
            .await
        {
            Ok(observed)
                if observed
                    .value()
                    .is_some_and(|record| record.status == expected_status) =>
            {
                Ok(FinalRecord::Present(observed))
            }
            // The status is permanent, but GC reclaimed the record: the record
            // is missing, or another instance wounded the identity at the empty
            // path. An observation that reaches the returned requirement shows
            // no value of the identity, also when it still names it as a stray
            // holder (ADR-104).
            Ok(_) | Err(StorageError::NotFound) => {
                let now = self.current_requirement();
                let reclaimed = self
                    .inner
                    .final_status
                    .lock()
                    .unwrap()
                    .note_reclaimed(*tid, now);
                Ok(FinalRecord::Reclaimed(reclaimed))
            }
            Err(error) => Err(TransError::Storage(
                error.context(format!("getting TID {tid}")),
            )),
        }
    }

    /// Starts a transaction-record poll after all status evidence already seen by
    /// this monitor. Unlike transaction validation, a remote-holder poll has no
    /// preceding CAS or validation barrier to reuse, so the monitor must create
    /// the lower bound itself.
    fn current_requirement(&self) -> Requirement {
        // Barrier: fresh state (the record of a holder that another instance
        // can change).
        Requirement::after(self.inner.timeline.currentness_barrier())
    }

    fn owned_status_evidence(&self, tid: &TxId) -> Result<Option<TxStatusEvidence>, TransError> {
        let st = self.shard_for(tid).lock().unwrap();
        let Some(entry) = st.transactions.get(tid) else {
            return Ok(None);
        };
        match &entry.role {
            // A dispatched commit can take effect before its acknowledgement.
            // Readers must check durable status while that outcome is pending,
            // including when a peer has already published the writer in a leaf.
            TxRuntimeRole::Owned(owned)
                if owned.lifecycle.commit_write != CommitWrite::NotStarted
                    && owned
                        .record
                        .as_ref()
                        .is_none_or(|record| !record.status.is_final()) =>
            {
                Ok(None)
            }
            TxRuntimeRole::Owned(owned) => {
                let mut evidence = TxStatusEvidence::local(owned.record.as_ref());
                evidence.aborted_locally = owned.cannot_commit();
                Ok(Some(evidence))
            }
            TxRuntimeRole::Foreign(_) => Ok(None),
        }
    }

    /// Returns the requirement that a leaf observation must reach to show no
    /// value of `tid`, for a blind wound or a reclaimed committed record.
    fn no_value_after(&self, tid: &TxId, evidence: &TxStatusEvidence) -> Option<Requirement> {
        if let Some(observed) = &evidence.observation {
            // A fresh observation recorded its requirement in the cache. The
            // cache can have evicted it since, and then this call records it.
            self.remember_final(tid, observed);
        }
        self.inner.final_status.lock().unwrap().no_value_after(tid)
    }

    fn cached_final_status(&self, tid: &TxId) -> Option<TxCommitStatus> {
        self.inner
            .final_status
            .lock()
            .unwrap()
            .get(tid)
            .map(KnownFinal::status)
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
        self.inner.final_status.lock().unwrap().insert(*tid, known);
    }

    /// Records an exact durable observation in local owner state and in the
    /// final-status cache.
    fn record_durable_observation(&self, tid: &TxId, observed: &Observation<TxRecord>) {
        let Some(stored) = observed.value() else {
            return;
        };
        self.remember_final(tid, observed);

        let mut st = self.shard_for(tid).lock().unwrap();
        let foreign_final = stored.status.is_final()
            && st
                .transactions
                .get(tid)
                .is_some_and(|entry| matches!(entry.role, TxRuntimeRole::Foreign(_)));
        if foreign_final {
            if let Some(mut entry) = st.transactions.remove(tid) {
                notify_waiters(&mut entry.waiters);
            }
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

    /// Returns the shard lock responsible for `tid`.
    fn shard_for(&self, tid: &TxId) -> &Mutex<State> {
        self.inner.shards.for_key(tid.as_bytes())
    }

    fn wait_for_tx_change(
        &self,
        tid: &TxId,
    ) -> impl std::future::Future<Output = ()> + Send + use<> {
        let rx = self.wait_for_tx_change_rx(tid);
        async move {
            let _ = rx.await;
        }
    }

    fn wait_for_tx_change_rx(&self, tid: &TxId) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();

        let mut st = self.shard_for(tid).lock().unwrap();
        let should_spawn = match st.transactions.entry(*tid) {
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
                        return rx;
                    }
                    TxRuntimeRole::Owned(_) => {
                        // Local transition: no worker is needed; commit or
                        // owner closure will notify these waiters.
                        entry.waiters.push(tx);
                        false
                    }
                    TxRuntimeRole::Foreign(_) => {
                        let should_spawn = entry.waiters.is_empty();
                        entry.waiters.push(tx);
                        should_spawn
                    }
                }
            }
        };
        drop(st);

        if !should_spawn {
            return rx;
        }

        let m = self.clone();
        let tid = *tid;
        // Detached poller: it terminates either when the tx finalizes (final
        // status or a fetch error) or when every caller has dropped its
        // `await_tx_final` future.
        rt::spawn(async move {
            m.poll_tx_status_with_liveness(&tid).await;
        });

        rx
    }

    async fn fetch_remote_tx_status(&self, tid: &TxId) -> Result<TxStatusEvidence, TransError> {
        self.resolve_tx_status_at(tid, self.current_requirement())
            .await
    }

    async fn resolve_remote_tx_status(
        &self,
        tid: &TxId,
        status: TxStatus,
    ) -> Result<TxStatusEvidence, TransError> {
        // The backend read is outside the runtime-state lock. A local owner may
        // have registered the identity while it was in flight; ownership takes
        // precedence over foreign liveness tracking.
        if let Some(evidence) = self.owned_status_evidence(tid)? {
            return Ok(evidence);
        }

        match TxRecordState::from_observation(&status.observation) {
            TxRecordState::Missing => self.resolve_missing_tx(tid, status).await,
            TxRecordState::Pending => self.resolve_pending_tx(tid, status).await,
            TxRecordState::Wounded
            | TxRecordState::BlindWounded
            | TxRecordState::Committed
            | TxRecordState::Aborted => {
                self.record_durable_observation(tid, &status.observation);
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
                self.inner.expiries.lease.fetch_add(1, Ordering::Relaxed);
                let (wounded, changed) = self.try_wound_observed(tid, &status.observation).await?;
                if changed {
                    self.release_expired_locks(tid, &status.observation);
                }
                Ok(TxStatusEvidence::observed(wounded))
            }
        }
    }

    /// Observes the last refresh in the transaction record of `tid`, or `None`
    /// for a missing record, and reports whether the holder made no progress
    /// for one pending timeout: it neither refreshed its lease nor created its
    /// record.
    fn check_remote_liveness(
        &self,
        tid: &TxId,
        last_refresh: Option<WallTime>,
    ) -> RemoteLivenessDecision {
        let mut st = self.shard_for(tid).lock().unwrap();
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
        if self.inner.clock.least_age(observation) > self.inner.timing.pending_timeout() {
            RemoteLivenessDecision::Expired
        } else {
            RemoteLivenessDecision::Live
        }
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
            .inner
            .tx_records
            .commit_status_at(tid, self.current_requirement())
            .await?;
        if refreshed.observation.is_absent() {
            self.inner
                .expiries
                .missing_record
                .fetch_add(1, Ordering::Relaxed);
            let (wounded, _) = self.try_wound_observed(tid, &refreshed.observation).await?;
            return Ok(TxStatusEvidence::observed(wounded));
        }
        match TxRecordState::from_observation(&refreshed.observation) {
            TxRecordState::Pending => self.resolve_pending_tx(tid, refreshed).await,
            TxRecordState::Wounded
            | TxRecordState::BlindWounded
            | TxRecordState::Committed
            | TxRecordState::Aborted => {
                self.record_durable_observation(tid, &refreshed.observation);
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
    /// [`Monitor::await_tx_final`] re-resolves after every wake, so the poller
    /// only needs to wake its waiters when it stops. Each waiter resolved the
    /// status just before it registered, so the first fetch comes after one
    /// backoff.
    async fn poll_tx_status_with_liveness(&self, tid: &TxId) {
        let mut backoff = self.inner.retry.holder_poll.backoff();
        let finalized = loop {
            rt::sleep(backoff.next_delay()).await;
            if !self.retain_live_waiters(tid) {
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
        self.finish_status_poll(tid, finalized);
    }

    fn retain_live_waiters(&self, tid: &TxId) -> bool {
        let mut st = self.shard_for(tid).lock().unwrap();
        let Some(entry) = st.transactions.get_mut(tid) else {
            return false;
        };
        entry.waiters.retain(|waiter| !waiter.is_closed());
        !entry.waiters.is_empty()
    }

    fn finish_status_poll(&self, tid: &TxId, finalized: bool) {
        let mut st = self.shard_for(tid).lock().unwrap();
        let remove = st
            .transactions
            .get(tid)
            .is_some_and(|entry| finalized && matches!(entry.role, TxRuntimeRole::Foreign(_)));
        if remove {
            if let Some(mut entry) = st.transactions.remove(tid) {
                notify_waiters(&mut entry.waiters);
            }
            return;
        }
        if let Some(entry) = st.transactions.get_mut(tid) {
            notify_waiters(&mut entry.waiters);
        }
    }

    fn should_refresh(&self, tid: &TxId) -> bool {
        let st = self.shard_for(tid).lock().unwrap();
        matches!(
            st.transactions.get(tid),
            Some(TxRuntimeEntry {
                role: TxRuntimeRole::Owned(owned),
                ..
            }) if owned.record.as_ref().is_some_and(|record| {
                record.status == TxCommitStatus::Pending
                    && record.refresh_state == RefreshState::Running
            })
        )
    }

    fn stop_tx_refresh(&self, tid: &TxId) -> bool {
        let mut st = self.shard_for(tid).lock().unwrap();
        let Some(TxRuntimeEntry {
            role: TxRuntimeRole::Owned(owned),
            ..
        }) = st.transactions.get_mut(tid)
        else {
            return false;
        };
        match &mut owned.record {
            Some(record) if record.refresh_state == RefreshState::Running => {
                record.refresh_state = RefreshState::Stopped;
                true
            }
            _ => false,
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
    async fn refresh_pending(&self, tid: TxId) {
        if !self.should_refresh(&tid) {
            return;
        }

        loop {
            rt::sleep(self.inner.timing.refresh_interval()).await;
            let write = match self.pending_write_snapshot(&tid, true) {
                Ok(Some(write)) => write,
                Ok(None) | Err(_) => return,
            };
            match self.write_pending(&write).await {
                Ok(observed) => {
                    self.record_durable_observation(&tid, &observed);
                }
                // The create lost (object already exists) or the revision
                // moved under us. Re-read: a final status is a wound (or a race
                // we lost) — stop and let the owner observe it; a still-pending
                // status means we adopt its revision and keep refreshing.
                Err(StorageError::Precondition) => {
                    match self
                        .inner
                        .tx_records
                        .commit_status_at(&tid, self.current_requirement())
                        .await
                    {
                        Ok(st) if st.status().is_some_and(TxCommitStatus::is_final) => {
                            self.record_durable_observation(&tid, &st.observation);
                            return;
                        }
                        // Reclaimed: the record went final and was collected,
                        // so this lease is over. There is nothing left to
                        // refresh and re-creating it would resurrect a dead
                        // transaction, so stop and let the owner's own commit
                        // establish the outcome.
                        Ok(st) if st.observation.is_absent() => return,
                        Ok(st) => self.record_durable_observation(&tid, &st.observation),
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
/// lands during the commit write: [`OwnerLifecycle::close`] refuses it to a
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

/// Builds the error that reports a transaction outcome as irreducibly unknown,
/// which the public surface classifies as `Error::InDoubt`.
fn in_doubt(reason: impl Into<String>) -> TransError {
    TransError::Storage(StorageError::Unavailable(reason.into()))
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

fn notify_waiters(waiters: &mut Vec<oneshot::Sender<()>>) {
    for waiter in waiters.drain(..) {
        // `send` silently fails if the receiver has been dropped, which is the
        // waiter-cancelled signal.
        let _ = waiter.send(());
    }
}

// Fixture: tests in other modules inject failed owner aborts.
/// Fault injection for tests of failed owner aborts.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use glassdb_backend::BackendError;
    use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture};
    use glassdb_data::{ObjectPath, TxId};

    use super::Monitor;

    /// Makes `backend` fail each conditional write of the transaction record
    /// of `holder` while `mon` tracks `holder` as a local identity. So every
    /// owner abort of `holder` fails, and the writes of other instances or
    /// identities do not. Returns a flag that reports whether a write failed.
    pub(crate) fn fail_record_writes_while_owned(
        backend: &HookBackend,
        mon: &Monitor,
        holder: TxId,
    ) -> Arc<AtomicBool> {
        let failed = Arc::new(AtomicBool::new(false));
        backend.set_before({
            let failed = failed.clone();
            let mon = mon.clone();
            move |op| {
                let fail = is_owned_record_write(op, &mon, holder);
                if fail {
                    failed.store(true, Ordering::SeqCst);
                }
                let future: HookFuture = Box::pin(async move {
                    if fail {
                        return Err(BackendError::other("injected record write failure"));
                    }
                    Ok(())
                });
                future
            }
        });
        failed
    }

    /// Reports whether `op` is a conditional write of the transaction record
    /// of `holder` while `mon` tracks `holder` as a local identity.
    pub(crate) fn is_owned_record_write(op: &BackendOp<'_>, mon: &Monitor, holder: TxId) -> bool {
        matches!(
            op,
            BackendOp::WriteIf { .. } | BackendOp::WriteIfNotExists { .. }
        ) && is_record_op(op, holder)
            && mon.is_tracked_local(&holder)
    }

    /// Reports whether `op` targets the transaction record of `holder`.
    pub(crate) fn is_record_op(op: &BackendOp<'_>, holder: TxId) -> bool {
        matches!(
            ObjectPath::try_from(op.path()),
            Ok(ObjectPath::Transaction { id, .. }) if id == holder
        )
    }
}

#[cfg(test)]
mod tests;
