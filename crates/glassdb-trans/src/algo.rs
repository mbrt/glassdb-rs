//! The transaction commit protocol with serializable isolation for the v2
//! object-native engine (ADR-016 … ADR-021).
//!
//! A complete point transaction whose dependencies and inline-admissible outputs
//! share one leaf first tries ADR-061's direct commit. Other read-write
//! transactions validate their reads and install locks with one read-modify-write
//! CAS per touched leaf, flip their transaction record to committed, then publish
//! current states and release their locks. A read-only transaction
//! starts with optimistic validation. After [`LOCKED_READS_AFTER`] failed
//! validations, later body replays use locked validation on their point reads
//! and scan predicates so sustained churn cannot make them replay the body
//! forever.
//!
//! Concurrency control (ADR-002 / ADR-020 / ADR-021 / ADR-024): strict two-phase
//! locking with wound-wait and leases for crash recovery. On a conflict it cannot
//! win, a younger-or-equal transaction **waits while holding its locks**
//! (hold-and-wait, ADR-024) instead of aborting; an older one wounds the holder
//! and proceeds. Distinct priorities cannot deadlock (wound-wait keeps the
//! wait-for graph acyclic); two equal-priority transactions that would cycle are
//! broken by escalating to serial acquisition. Lock acquisition has two modes:
//! the default **parallel acquisition** locks every leaf concurrently; after a
//! [`MAX_DEADLOCK_TIMEOUT`] wait, after [`SERIAL_FALLBACK_AFTER`] parallel
//! acquisition passes that end in a lock conflict, or after a lock CAS that
//! stays in doubt, the commit pass ends and the parallel identity is renewed for
//! **serial acquisition** in sorted order. First-CAS-wins on the lowest
//! contended leaf then guarantees that one contender makes progress. Renewals
//! for other reasons, such as a wound, keep parallel acquisition (ADR-129).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use glassdb_concurr::{Background, Backoff, RetrySchedule, probe, rt};
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxWrite};
use glassdb_storage::{
    CurrentnessBarrier, InlinePolicy, MonotonicFloor, NodeSizePolicy, Requirement, StalenessCutoff,
    StorageError, Timeline, TreeRouter, ViewRead,
};

use crate::access::{AccessSet, WriteOp};
use crate::backup_marks::{BackupMarks, LeafMarker, MarkState};
use crate::collection_commit::{
    CollectionCommit, CollectionHandleState, CollectionReservations, IdentityCollectionResources,
    ObsoleteCollections,
};
use crate::collection_coordination::DirectoryLocks;
use crate::collections::{CatalogAccesses, CollectionOp};
use crate::error::TransError;
use crate::gc::GcHints;
use crate::leaf_coord::LeafCoordinator;
use crate::monitor::{Monitor, OwnerAbortOutcome};
use crate::structural::{LandedSplits, StructuralHintSink};
use crate::tlocker::{LockAdmission, LockOutcome, LockedTx, Locker};

mod direct_commit;
mod handle_state;
mod validation;

pub use direct_commit::DirectCommitStats;
use direct_commit::{DirectCommit, DirectOutcome};
use handle_state::HandleState;
pub(crate) use validation::ReadValidator;
use validation::{ReadCertification, ValidationContext};

/// Parallel acquisition passes that end in a lock conflict before the
/// transaction changes to serial acquisition (ADR-020, ADR-129). Parallel
/// acquisition is fast but can *livelock* two equal-priority transactions that
/// each grab a different leaf first; serial acquisition, where first-CAS-wins on
/// the lowest contended leaf, guarantees one of them makes progress.
const SERIAL_FALLBACK_AFTER: usize = 3;

/// Failed optimistic validations of the reads of a transaction before its body
/// replays use locked validation (ADR-091). A read lock on a hot leaf makes the
/// direct commits of its writers fall back to locked commits, and their locks
/// make more validations fail, so one near miss can keep the leaf locked. A few
/// optimistic replays absorb a near miss and leave no lock. Each one costs a
/// body replay and its validation reads, so the bound stays small; it matches
/// `SERIAL_FALLBACK_AFTER`, the other point where a transaction gives up on
/// its optimistic path.
pub const LOCKED_READS_AFTER: usize = 3;

/// Upper bound on how long a transaction blocks acquiring its locks with the
/// default parallel acquisition before suspecting a deadlock and escalating to
/// the serial-acquisition fallback (ADR-024). Under hold-and-wait a
/// younger-or-equal transaction *waits* for a conflicting holder while keeping
/// its locks; distinct priorities cannot cycle (wound-wait), but two
/// equal-priority transactions can each wait on the other forever. This timeout
/// bounds that wait: on elapse the commit pass ends and the identity is renewed
/// for the global sorted order, where one contender always completes. Reuses
/// v1's 5s budget (ADR-002 / architecture.md).
const MAX_DEADLOCK_TIMEOUT: Duration = Duration::from_secs(5);

/// Upper bound for one continuous leaf-capacity retry episode. Revisions and
/// reroutes do not extend it: until acquisition succeeds, capacity has not made
/// foreground progress.
const MAX_LEAF_FULL_WAIT: Duration = Duration::from_secs(30);

struct IdentityRetirement {
    mon: Monitor,
    gc_hints: GcHints,
    collection_commit: CollectionCommit,
    background: Option<Weak<Background>>,
}

impl IdentityRetirement {
    /// Hands an unfinished transaction identity to managed recovery.
    fn retire_unfinished(&self, tx_id: &TxId) {
        // Optimistic validation and a direct one-CAS commit have no locked-commit
        // identity. Publishing an abort for either would invent a transaction
        // that peers never observed.
        if !self.mon.is_tracked_local(tx_id) {
            return;
        }
        let Some(bg) = self.background() else {
            return;
        };
        let mon = self.mon.clone();
        let gc_hints = self.gc_hints.clone();
        let tx_id = *tx_id;
        bg.spawn_waited(|_| async move {
            if mon.abort_owned_tx(&tx_id).await.is_ok() {
                gc_hints.schedule(tx_id);
            }
        });
    }

    /// Acknowledges the wound of a retired identity and rolls back its
    /// collection resources. After a failed abort, the [`Monitor`] retries
    /// the abort; recovery and GC handle the rest.
    async fn acknowledge_wound(
        self: Arc<Self>,
        tx_id: TxId,
        resources: IdentityCollectionResources,
    ) {
        let result = match self.mon.abort_owned_tx(&tx_id).await {
            Ok(outcome) => self.clean_up_abort(&tx_id, outcome, &resources).await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            tracing::debug!(
                transaction = %tx_id,
                error = ?error,
                "wounded transaction retirement deferred to managed recovery"
            );
        }
    }

    /// Runs the cleanup that an owner abort with `outcome` leaves to the owner.
    /// Only an acknowledged abort uses `resources`.
    async fn clean_up_abort(
        &self,
        tx_id: &TxId,
        outcome: OwnerAbortOutcome,
        resources: &IdentityCollectionResources,
    ) -> Result<(), TransError> {
        match outcome {
            OwnerAbortOutcome::Acknowledged => {
                self.gc_hints.schedule(*tx_id);
                self.collection_commit.abort(tx_id, resources).await
            }
            // A dropped or otherwise unresolved owner operation was pinned as
            // `Wounded`. GC keeps the record and its effects (ADR-071). Local
            // rollback must not race an effect that may land after this
            // future returns.
            OwnerAbortOutcome::Pinned => {
                self.gc_hints.schedule(*tx_id);
                Ok(())
            }
            // The collection objects and drop intents of a commit that won, or
            // whose outcome is preserved, belong to the committed record and
            // must be left for write-back and recovery. Without its owner
            // record, an identity that another local path finished must not
            // attempt collection rollback either.
            OwnerAbortOutcome::Committed
            | OwnerAbortOutcome::CommitOutcomePreserved
            | OwnerAbortOutcome::AlreadyFinished => Ok(()),
        }
    }

    fn background(&self) -> Option<Arc<Background>> {
        self.background.as_ref().and_then(Weak::upgrade)
    }
}

/// Hands the active identity to recovery if its owner future does not finish.
struct IdentityRetirementGuard {
    retirement: Arc<IdentityRetirement>,
    armed: Option<TxId>,
}

impl IdentityRetirementGuard {
    fn new(retirement: Arc<IdentityRetirement>, tx_id: TxId) -> Self {
        Self {
            retirement,
            armed: Some(tx_id),
        }
    }

    fn arm(&mut self, tx_id: TxId) {
        assert!(
            self.armed.is_none(),
            "cannot replace a live transaction identity"
        );
        self.armed = Some(tx_id);
    }

    fn disarm(&mut self) {
        self.armed = None;
    }

    fn retire_current(&mut self) {
        if let Some(tx_id) = self.armed.take() {
            self.retirement.retire_unfinished(&tx_id);
        }
    }
}

impl Drop for IdentityRetirementGuard {
    fn drop(&mut self) {
        self.retire_current();
    }
}

/// An opaque handle to an in-progress transaction managed by [`Algo`].
pub struct Handle {
    accesses: AccessSet,
    collections: CollectionHandleState,
    state: HandleState,
    id: TxId,
    /// Per-transaction backoff for the internal CAS-contention retry in
    /// [`Algo::acquire_locks`] (a lost leaf/root CAS race): advanced before each
    /// same-identity re-lock so churning contenders spread out instead of busy-looping.
    /// Body replay after a wound or invalidated read and read-only validation do not
    /// use this schedule.
    backoff: Backoff,
    retirement: IdentityRetirementGuard,
    /// The directory locks that this identity holds. The identity keeps them
    /// until it commits or ends (ADR-090).
    directory_locks: DirectoryLocks,
    /// The staleness cutoff of the cut point of a read-only pass, captured
    /// when the transaction starts (ADR-097, ADR-099).
    staleness_cutoff: StalenessCutoff,
    /// The monotonic floor of the stale view that runs the transaction. A
    /// certified read-only pass uses and raises it. Only a stale read-only
    /// transaction has one (ADR-099, ADR-102).
    floor: Option<MonotonicFloor>,
    /// How the body of a stale read-only transaction of a stale view reads:
    /// the first execution at the floor, when the floor is within the bound at
    /// the start of the transaction (ADR-103).
    view_read: Option<ViewRead>,
    /// The lock admission of an identity that can hold locks. The identity
    /// gives it back when it commits or renews.
    admission: Option<LockAdmission>,
    /// An earlier identity of the transaction waited for a lock holder, so a
    /// new identity waits for a lock admission within the admission limit.
    waited_for_holder: bool,
}

impl Handle {
    /// The transaction's ID.
    pub fn id(&self) -> &TxId {
        &self.id
    }

    /// Returns collection-ID reservations owned by the current identity.
    pub(crate) fn collection_reservations(&self) -> CollectionReservations {
        self.collections.reservations()
    }

    /// Returns how the next body execution reads, for a stale read-only
    /// transaction of a stale view. Only the first execution reads at the
    /// floor: a replay follows a cut that the floor could not give, so it
    /// reads the latest states and the floor moves (ADR-103).
    pub(crate) fn next_view_read(&mut self) -> Option<ViewRead> {
        let view_read = self.view_read;
        self.view_read = view_read.map(ViewRead::for_replay);
        view_read
    }

    /// Whether this read-only transaction is past optimistic validation and must
    /// use locked validation.
    fn should_lock_reads(&self) -> bool {
        self.state.should_lock_reads()
    }

    /// Engages the new identity with its lock admission. An engaged
    /// identity keeps the lock admission until it commits or renews.
    fn engage(&mut self, admission: LockAdmission) {
        assert!(self.state.engage(), "the identity is new");
        self.admission = Some(admission);
    }

    fn commit(&mut self) {
        self.state.commit();
        self.admission = None;
    }

    fn fail_optimistic_validation(&mut self) {
        self.state.fail_optimistic_validation();
    }

    fn force_serial_acquisition(&mut self) {
        self.state.force_serial_acquisition();
    }

    fn needs_abort(&self) -> bool {
        self.state.needs_abort()
    }

    fn assert_resettable(&self) {
        self.state.assert_resettable();
    }

    fn renewals(&self) -> usize {
        self.state.renewals()
    }

    fn should_acquire_serially(&self) -> bool {
        self.state.should_acquire_serially()
    }

    fn renew(&mut self) {
        let id = self.id.renew();
        self.collections.renew();
        self.state.renew();
        self.directory_locks = DirectoryLocks::default();
        if self.admission.as_ref().is_some_and(LockAdmission::waited) {
            self.waited_for_holder = true;
        }
        self.admission = None;
        self.id = id;
        self.retirement.arm(id);
    }
}

/// Reports whether GlassDB can return a body outcome or must execute the body again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyDecision {
    /// The body outcome can be returned.
    ReturnOutcome,
    /// Handle state changed and the transaction needs fresh logical accesses.
    ReplayBody,
}

/// The non-error end of one commit pass.
#[derive(Debug)]
enum PassOutcome {
    Complete,
    /// The identity ends, and the transaction continues under a renewed
    /// identity: for serial acquisition (ADR-065), or to keep the lock order
    /// (ADR-090).
    Renew {
        replay_body: bool,
        /// A cancelled lock-acquisition write may still land under the old
        /// identity. Its owner operation must remain unresolved so retirement
        /// pins that identity as `Wounded`.
        pending_writes: bool,
    },
}

/// Reports the end of a `pass` of `tx` on the `glassdb::tx` target.
fn trace_pass(pass: &'static str, tx: &Handle, result: &Result<PassOutcome, TransError>) {
    tracing::debug!(
        target: "glassdb::tx",
        tx = %tx.id,
        pass,
        renewals = tx.renewals(),
        serial = tx.should_acquire_serially(),
        outcome = ?result,
        "pass ended"
    );
}

/// Reports whether a write of the identity of a pass can still land after the
/// pass ends with `result`.
fn pass_has_pending_writes(result: &Result<PassOutcome, TransError>) -> bool {
    match result {
        Ok(outcome) => outcome.has_pending_writes(),
        Err(error) => error.write_may_land(),
    }
}

impl PassOutcome {
    fn has_pending_writes(&self) -> bool {
        matches!(
            self,
            Self::Renew {
                pending_writes: true,
                ..
            }
        )
    }
}

/// Outcome of one lock-acquisition episode. Read validation happens after
/// [`Acquired::Locked`], so an invalidated read is not an acquisition outcome.
enum Acquired {
    /// Every lock is held; proceed to validate reads, then the commit point.
    Locked(LockedTx),
    /// A higher-priority peer aborted this transaction: renew the id and replay
    /// the body ([`TransError::Wounded`]).
    Wounded,
    /// Parallel acquisition must end before the replacement identity enters
    /// sorted serial acquisition.
    RenewForSerial {
        /// A cancelled acquisition write may still land after this function
        /// returns. Retirement must keep the old identity pinned.
        pending_writes: bool,
    },
}

/// Gives the start times of the transactions of one database instance. Each
/// one is later than the one before it, so wound-wait orders all transactions
/// of the instance. Transactions of equal priority that wait for each other
/// would stay blocked until [`MAX_DEADLOCK_TIMEOUT`].
#[derive(Clone, Default)]
struct StartTimes {
    /// The last start time, in nanoseconds since the Unix epoch.
    last: Arc<AtomicU64>,
}

impl StartTimes {
    /// Returns the current time, or the first free instant after the last start
    /// time when the clock did not advance past it.
    fn next(&self) -> SystemTime {
        let now = rt::system_now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as u64);
        let after = |last: u64| now.max(last + 1);
        let last = self
            .last
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                Some(after(last))
            })
            .expect("the update always gives a value");
        UNIX_EPOCH + Duration::from_nanos(after(last))
    }
}

/// Coordinates transactions: when to validate reads, locking, commit, and
/// write-back.
#[derive(Clone)]
pub struct Algo {
    validator: ReadValidator,
    locker: Locker,
    direct_commit: DirectCommit,
    structural_hints: StructuralHintSink,
    landed_splits: LandedSplits,
    mon: Monitor,
    gc_hints: GcHints,
    timeline: Timeline,
    start_times: StartTimes,
    // Factory for each transaction's same-identity acquisition schedule. Other
    // coordination loops own independent schedules from the same engine policy.
    acquisition_retry: RetrySchedule,
    node_size_policy: NodeSizePolicy,
    collection_reservation_limit: usize,
    collection_commit: CollectionCommit,
    /// Marks the leaves of a collection that a commit creates while a backup
    /// marks.
    marker: LeafMarker,
    marks: BackupMarks,
    retirement: Arc<IdentityRetirement>,
    // Weak so a captured `Algo` clone inside a spawned retirement task does not
    // keep [`Background`] alive past DB shutdown.
    background: Option<Weak<Background>>,
}

impl Algo {
    /// Creates a transaction algorithm coordinator.
    ///
    /// Validation barriers use `timeline`; transaction priorities and leases
    /// share the process-wide model-time domain.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        validator: ReadValidator,
        timeline: Timeline,
        acquisition_retry: RetrySchedule,
        locker: Locker,
        coord: LeafCoordinator,
        mon: Monitor,
        collection_commit: CollectionCommit,
        gc_hints: GcHints,
        background: Option<Weak<Background>>,
        router: TreeRouter,
        node_size_policy: NodeSizePolicy,
        collection_reservation_limit: usize,
        inline_policy: InlinePolicy,
        structural_hints: StructuralHintSink,
        landed_splits: LandedSplits,
        marker: LeafMarker,
        marks: BackupMarks,
    ) -> Self {
        let direct_commit = DirectCommit::new(
            router,
            coord,
            inline_policy,
            structural_hints.clone(),
            gc_hints.clone(),
        );
        let retirement = Arc::new(IdentityRetirement {
            mon: mon.clone(),
            gc_hints: gc_hints.clone(),
            collection_commit: collection_commit.clone(),
            background: background.clone(),
        });
        Algo {
            validator,
            locker,
            direct_commit,
            structural_hints,
            landed_splits,
            mon,
            gc_hints,
            timeline,
            start_times: StartTimes::default(),
            acquisition_retry,
            node_size_policy,
            collection_reservation_limit,
            collection_commit,
            marker,
            marks,
            retirement,
            background,
        }
    }

    /// Returns and resets direct same-leaf commit coverage counters.
    pub fn direct_commit_stats_and_reset(&self) -> DirectCommitStats {
        self.direct_commit.stats_and_reset()
    }

    /// Starts a stale read-only transaction that accepts a cut point no older
    /// than `max_staleness` before this call (ADR-097), and not before
    /// `floor`, the monotonic floor of its stale view (ADR-102). Replays of
    /// its body keep the same cutoff. While the floor is within the bound, the
    /// first body execution reads at it (ADR-103).
    pub fn begin_stale(&self, max_staleness: Duration, floor: MonotonicFloor) -> Handle {
        let mut tx = self.begin(AccessSet::default(), CatalogAccesses::default());
        tx.staleness_cutoff = self.timeline.staleness_cutoff(max_staleness);
        tx.view_read = Some(floor.view_read(tx.staleness_cutoff));
        tx.floor = Some(floor);
        tx
    }

    /// Starts a new transaction with its key and collection-management accesses.
    /// The id's random prefix and timestamp are deterministic under `--cfg sim`.
    /// The transaction has priority over every transaction that this
    /// coordinator starts later.
    ///
    /// A read-only pass of the transaction can use a cut point that follows
    /// the start of this call (ADR-099).
    pub fn begin(&self, accesses: AccessSet, catalog_accesses: CatalogAccesses) -> Handle {
        let id = TxId::new_at(self.start_times.next());
        Handle {
            accesses,
            collections: CollectionHandleState::new(
                catalog_accesses,
                self.collection_reservation_limit,
            ),
            state: HandleState::new(),
            retirement: IdentityRetirementGuard::new(self.retirement.clone(), id),
            id,
            backoff: self.acquisition_retry.backoff(),
            directory_locks: DirectoryLocks::default(),
            staleness_cutoff: self.timeline.staleness_cutoff(Duration::ZERO),
            floor: None,
            view_read: None,
            admission: None,
            waited_for_holder: false,
        }
    }

    /// Validates all reads and applies all writes.
    pub async fn commit(&self, tx: &mut Handle) -> Result<BodyDecision, TransError> {
        loop {
            match self.commit_pass(tx).await {
                Ok(PassOutcome::Complete) => return Ok(BodyDecision::ReturnOutcome),
                Ok(PassOutcome::Renew { replay_body, .. }) => {
                    self.end_and_renew(tx).await?;
                    if replay_body {
                        return Ok(BodyDecision::ReplayBody);
                    }
                }
                Err(TransError::Wounded) => {
                    self.renew_after_wound(tx).await;
                    return Ok(BodyDecision::ReplayBody);
                }
                Err(TransError::Retry) => {
                    return Ok(BodyDecision::ReplayBody);
                }
                Err(error) => return self.replay_changed_catalog(tx, error).await,
            }
        }
    }

    /// Validates the reads and range scans of a read-only transaction.
    pub async fn validate_reads(&self, tx: &mut Handle) -> Result<BodyDecision, TransError> {
        loop {
            match self.validation_pass(tx).await {
                Ok(PassOutcome::Complete) => return Ok(BodyDecision::ReturnOutcome),
                Ok(PassOutcome::Renew { replay_body, .. }) => {
                    debug_assert!(
                        !replay_body,
                        "read-only validation cannot change collections"
                    );
                    self.end_and_renew(tx).await?;
                }
                Err(TransError::Wounded) => {
                    self.renew_after_wound(tx).await;
                    return Ok(BodyDecision::ReplayBody);
                }
                Err(TransError::Retry) => {
                    return Ok(BodyDecision::ReplayBody);
                }
                Err(error) => return self.replay_changed_catalog(tx, error).await,
            }
        }
    }

    /// Raises the monotonic floor of the stale view after a stale read-only
    /// transaction validated its reads at `barrier` (ADR-097, ADR-102).
    fn raise_floor_after_validation(&self, tx: &Handle, barrier: CurrentnessBarrier) {
        if let Some(floor) = &tx.floor {
            floor.raise_to_barrier(barrier);
        }
    }

    /// Replaces the transaction's access set before commit.
    pub fn reset(&self, tx: &mut Handle, accesses: AccessSet) {
        tx.assert_resettable();
        tx.accesses = accesses;
    }

    /// Replaces both key and collection-management accesses before commit.
    pub fn reset_with_collections(
        &self,
        tx: &mut Handle,
        accesses: AccessSet,
        catalog_accesses: CatalogAccesses,
    ) {
        self.reset(tx, accesses);
        tx.collections.replace_accesses(catalog_accesses);
    }

    /// Aborts a non-committed, engaged transaction, acknowledging it when safe
    /// and releasing its locks lazily. A read-only transaction that never left
    /// optimistic validation never engaged, so there is nothing to abort.
    pub async fn end(&self, tx: &mut Handle) -> Result<(), TransError> {
        let result = self.end_inner(tx).await;
        if result.is_ok() {
            tx.retirement.disarm();
        }
        result
    }

    /// Runs one commit pass as one owner operation of the current identity.
    async fn commit_pass(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        let _pass = probe::time!("tx.commit_pass");
        let owner_operation = self.mon.begin_owner_operation(&tx.id)?;
        let result = self.commit_inner(tx).await;
        self.observe_pass(tx, &result);
        let result = self.resolve_reclaimed_resources(tx, result).await;
        trace_pass("commit", tx, &result);
        // Completing the guard proves that no old-identity write can land
        // after retirement. Leaving it unresolved records the opposite fact.
        owner_operation.settle(pass_has_pending_writes(&result));
        result
    }

    /// Runs one read-only commit pass as one owner operation of the current
    /// identity.
    async fn validation_pass(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        let _pass = probe::time!("tx.validation_pass");
        let owner_operation = self.mon.begin_owner_operation(&tx.id)?;
        let result = self.validate_handle_reads(tx).await;
        self.observe_pass(tx, &result);
        let result = self.resolve_reclaimed_resources(tx, result).await;
        trace_pass("validation", tx, &result);
        // Completing the guard proves that no old-identity write can land
        // after retirement. Leaving it unresolved records the opposite fact.
        owner_operation.settle(pass_has_pending_writes(&result));
        result
    }

    /// Replays the body when a stale-collection error follows changed directory observations.
    async fn replay_changed_catalog(
        &self,
        tx: &mut Handle,
        error: TransError,
    ) -> Result<BodyDecision, TransError> {
        if !matches!(
            error,
            TransError::StaleCollection | TransError::Storage(StorageError::StaleCollection)
        ) {
            return Err(error);
        }
        // Acquisition can stop before it records all held locks. Retire the
        // identity before the recheck, so a foreign directory holder cannot
        // wait for this identity while the recheck waits for that holder.
        self.end(tx).await?;
        // Barrier: after the work (the body and the end of the identity).
        let barrier = self.timeline.currentness_barrier();
        if self
            .collection_commit
            .validate_reads(&tx.collections, barrier)
            .await?
        {
            return Err(error);
        }
        tx.renew();
        Ok(BodyDecision::ReplayBody)
    }

    /// Resolves commit failures caused by a wounded owner's reclaimed resources.
    async fn resolve_reclaimed_resources(
        &self,
        tx: &Handle,
        result: Result<PassOutcome, TransError>,
    ) -> Result<PassOutcome, TransError> {
        if tx.needs_abort()
            && matches!(
                result,
                Err(TransError::Storage(StorageError::NotFound | StorageError::StaleCollection)
                    | TransError::StaleCollection)
            )
            // Local Pending status cannot rule out a peer's wound. Keep the
            // owner operation active until this check also completes.
            && self.mon.is_wounded(&tx.id).await?
        {
            return Err(TransError::Wounded);
        }
        result
    }

    async fn end_inner(&self, tx: &mut Handle) -> Result<(), TransError> {
        if !tx.needs_abort() {
            return Ok(());
        }
        let outcome = self.mon.abort_owned_tx(&tx.id).await?;
        let resources = match outcome {
            OwnerAbortOutcome::Acknowledged => tx.collections.take_resources(),
            _ => IdentityCollectionResources::default(),
        };
        self.retirement
            .clean_up_abort(&tx.id, outcome, &resources)
            .await?;
        // The commit point won before cleanup observed its result, or the
        // commit write was dispatched and its result is no longer abortable.
        // Either way the handle must act as committed. An identity that another
        // local path already finished, or whose failed abort the monitor
        // retries, is also done.
        if matches!(
            outcome,
            OwnerAbortOutcome::Committed
                | OwnerAbortOutcome::CommitOutcomePreserved
                | OwnerAbortOutcome::AlreadyFinished
        ) {
            tx.commit();
        }
        Ok(())
    }

    async fn end_and_renew(&self, tx: &mut Handle) -> Result<(), TransError> {
        self.end(tx).await?;
        tx.renew();
        Ok(())
    }

    async fn renew_after_wound(&self, tx: &mut Handle) {
        let retired_id = tx.id;
        if tx.needs_abort()
            && let Some(bg) = self.retirement.background()
        {
            // The wound is decided: admission is closed and the record is, or
            // will be, abort-side. The replay does not depend on the
            // acknowledgement, and only GC waits for it (ADR-059), so it does
            // not have to delay the replay.
            //
            // If shutdown discards the task, the record stays `Wounded`, as for
            // any owner that does not acknowledge. If the wound is local only,
            // peers wound the identity after its lease expires.
            let resources = tx.collections.take_resources();
            tx.retirement.disarm();
            let retirement = self.retirement.clone();
            bg.spawn_waited(|_| retirement.acknowledge_wound(retired_id, resources));
        } else if let Err(error) = self.end(tx).await {
            tracing::debug!(
                transaction = %retired_id,
                error = ?error,
                "wounded transaction retirement deferred to managed recovery"
            );
            tx.retirement.retire_current();
        }
        tx.renew();
    }

    async fn commit_inner(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        if !tx.accesses.has_writes() && !tx.collections.has_writes() {
            if tx.should_lock_reads() {
                self.validate_coordination_keys(&tx.accesses)?;
                let outcome = self.commit_locked(tx).await;
                if matches!(outcome, Ok(PassOutcome::Complete)) {
                    // Barrier: after the work (the validation).
                    self.raise_floor_after_validation(tx, self.timeline.currentness_barrier());
                }
                return outcome;
            }
            let certification = {
                let _phase = probe::time!("tx.certify_at_cut");
                self.validator
                    .certify_at_cut(
                        &tx.accesses,
                        tx.collections.accesses(),
                        tx.staleness_cutoff,
                        tx.floor.as_ref(),
                    )
                    .await?
            };
            return match certification {
                ReadCertification::AtCutPoint => {
                    tx.commit();
                    Ok(PassOutcome::Complete)
                }
                ReadCertification::ValidateAt(barrier) => self.commit_readonly(tx, barrier).await,
            };
        }
        self.validate_coordination_keys(&tx.accesses)?;
        // Try direct commit first: a complete point transaction whose
        // dependencies share one leaf and whose outputs fit inline commits in
        // one leaf CAS with no transaction record (ADR-061). It writes nothing
        // unless it commits, so a non-landing direct commit is classified rather
        // than failed (ADR-053).
        // An engaged identity holds locks and has a pending record, which only
        // a locked commit releases and finalizes.
        // A direct commit validates no directory read, so every directory
        // read must be a covered binding read (ADR-092).
        if !tx.needs_abort()
            && !tx.collections.has_writes()
            && tx
                .collections
                .accesses()
                .without_covered_reads(&tx.accesses)
                .reads
                .is_empty()
        {
            let direct = {
                let _phase = probe::time!("tx.direct_commit");
                self.direct_commit
                    .try_commit(&tx.id, &tx.accesses, &mut tx.state)
                    .await?
            };
            match direct {
                DirectOutcome::Committed => return Ok(PassOutcome::Complete),
                // A certified direct-commit loss reevaluates the body rather than
                // publishing a holder that would make every subsequent direct
                // commit on the key ineligible (ADR-053). The id is unengaged —
                // no record, no lock, no published identity — so the ordinary
                // retry contract applies with no cleanup.
                DirectOutcome::Replay => return Err(TransError::Retry),
                DirectOutcome::Locked => {}
            }
        }
        self.commit_locked(tx).await
    }

    /// Reports a commit or validation pass that ended with `outcome` to the
    /// leaf changes, when it committed.
    fn observe_pass(&self, tx: &Handle, outcome: &Result<PassOutcome, TransError>) {
        if matches!(outcome, Ok(PassOutcome::Complete)) {
            self.structural_hints.observe_commit(&tx.accesses);
        }
    }

    async fn validate_handle_reads(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        if tx.accesses.has_writes() || tx.collections.has_writes() {
            return Err(TransError::other(
                "cannot validate only reads when writes are present",
            ));
        }
        if tx.should_lock_reads() {
            let outcome = self.validate_locked_reads(tx).await;
            if matches!(outcome, Ok(PassOutcome::Complete)) {
                // Barrier: after the work (the validation).
                self.raise_floor_after_validation(tx, self.timeline.currentness_barrier());
            }
            return outcome;
        }
        // The transaction body has finished and no CAS has yet certified its
        // reads, so optimistic validation must establish its own lower bound.
        let barrier = match self
            .validator
            .certify_at_cut(
                &tx.accesses,
                tx.collections.accesses(),
                tx.staleness_cutoff,
                tx.floor.as_ref(),
            )
            .await?
        {
            ReadCertification::AtCutPoint => return Ok(PassOutcome::Complete),
            ReadCertification::ValidateAt(barrier) => barrier,
        };
        if self
            .validator
            .validate(&tx.accesses, ValidationContext::Optimistic, barrier)
            .await?
            && self
                .collection_commit
                .validate(None, tx.collections.accesses(), barrier)
                .await?
        {
            self.raise_floor_after_validation(tx, barrier);
            return Ok(PassOutcome::Complete);
        }
        tx.fail_optimistic_validation();
        Err(TransError::Retry)
    }

    /// Rejects keys that can never fit before the transaction has side effects.
    fn validate_coordination_keys(&self, accesses: &AccessSet) -> Result<(), TransError> {
        for key in accesses.points().map(|point| point.key) {
            if !self.node_size_policy.key_fits(key.key()) {
                return Err(TransError::InvalidInput(
                    "key exceeds the coordination node size limit".into(),
                ));
            }
        }
        Ok(())
    }

    /// Optimistic validation for read-only commit: re-resolve each read's
    /// effective writer against the nodes and commit if none changed. The body
    /// executions take no locks until [`LOCKED_READS_AFTER`] validations have
    /// failed; the replays after that use locked validation.
    ///
    /// A failed validation does not back off before signalling [`Retry`]: the
    /// replay re-reads the authoritative values (the cache was just invalidated)
    /// rather than busy-spinning on the stale ones, and an idle delay would only
    /// add commit latency.
    ///
    /// [`Retry`]: TransError::Retry
    ///
    /// Read-only commit has no CAS receipt, so `barrier` must separate the
    /// completed body from the physical observations that certify it.
    async fn commit_readonly(
        &self,
        tx: &mut Handle,
        barrier: CurrentnessBarrier,
    ) -> Result<PassOutcome, TransError> {
        let _phase = probe::time!("tx.optimistic_validation");
        if self
            .validator
            .validate(&tx.accesses, ValidationContext::Optimistic, barrier)
            .await?
            && self
                .collection_commit
                .validate(None, tx.collections.accesses(), barrier)
                .await?
        {
            self.raise_floor_after_validation(tx, barrier);
            tx.commit();
            return Ok(PassOutcome::Complete);
        }
        tx.fail_optimistic_validation();
        Err(TransError::Retry)
    }

    /// Locked commit for read-write transactions and read-only transactions that
    /// escalated to locked validation.
    async fn commit_locked(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        let is_new = self.engage(tx).await;
        let _phase = probe::time!("tx.commit_locked");
        // The key locks of this pass protect its covered binding reads until
        // the commit point, so they need no directory lock (ADR-092).
        let directory = tx
            .collections
            .accesses()
            .without_covered_reads(&tx.accesses);
        let directory_locks = DirectoryLocks::needed(&directory.reads, &directory.changes);
        // A replay that needs a new directory lock would take it after its
        // kept key locks. See `lock_directories`.
        if !is_new && !tx.directory_locks.covers(&directory_locks) {
            return Ok(PassOutcome::Renew {
                replay_body: tx.collections.has_writes(),
                pending_writes: false,
            });
        }

        self.collection_commit
            .reconcile_replay(&tx.id, &mut tx.collections)
            .await?;
        if tx.collections.has_writes() {
            let result = self
                .collection_commit
                .persist_manifest(&tx.id, is_new, &tx.collections)
                .await;
            if let Err(error) = result {
                if matches!(error, TransError::AlreadyFinalized) {
                    return Err(TransError::Wounded);
                }
                return Err(error);
            }
        } else if is_new {
            self.mon.begin_tx(&tx.id);
        }

        self.collection_commit.prepare(&mut tx.collections).await?;
        self.lock_directories(tx, directory_locks).await?;

        // Barrier: after the work (the body). Capture before lock
        // acquisition so every successful lock CAS is eligible to certify the
        // reads it protects against this same bound.
        let barrier = self.timeline.currentness_barrier();
        let requirement = Requirement::after(barrier);
        let mut locked = match self.acquire_locks(tx, requirement).await? {
            Acquired::Locked(l) => l,
            // A higher-priority peer aborted us: renew the id and replay the body.
            Acquired::Wounded => return Err(TransError::Wounded),
            Acquired::RenewForSerial { pending_writes } => {
                return Ok(PassOutcome::Renew {
                    replay_body: tx.collections.has_writes(),
                    pending_writes,
                });
            }
        };

        // The locker added the planned locks before its CASes. The held set
        // can have stronger membership locks than planned. The committed record
        // lists the set of every pass, so that GC can release the locks that
        // the last pass did not take again (ADR-095).
        let locks = self.mon.add_tx_locks(&tx.id, locked.locked_paths());
        let after_instant = self.backup_side(tx, &locked).await?;
        locked.set_after_instant(after_instant);

        // Validate point reads and scans after their entry/predicate locks are
        // held. An invalidated read replays the body under the same id while the
        // acquired locks prevent another change in the validation-to-commit gap.
        if !self
            .validator
            .validate(
                &tx.accesses,
                ValidationContext::LocksHeldBy {
                    tx_id: &tx.id,
                    locked: &locked,
                },
                barrier,
            )
            .await?
            || !self
                .collection_commit
                .validate(Some(&tx.id), &directory, barrier)
                .await?
        {
            return Err(TransError::Retry);
        }

        self.collection_commit
            .fence(&tx.id, &mut tx.collections)
            .await?;

        // Commit point: create-or-flip the transaction record to committed.
        if let Err(e) = self
            .commit_writes(
                &tx.accesses,
                &tx.collections,
                locks.clone(),
                &tx.id,
                after_instant,
            )
            .await
        {
            if matches!(e, TransError::AlreadyFinalized) {
                // An abort-side final status won between locking and commit.
                return Err(TransError::Wounded);
            }
            return Err(e.context(format!("committing writes for tx {}", tx.id)));
        }
        tx.commit();

        // Best effort from cache. A stale result can skip a directory, and GC
        // writes back the remaining directories under its own bound.
        if let Err(error) = self
            .locker
            .collections()
            .write_back(
                &tx.id,
                &tx.collections.accesses().changes,
                &locks,
                Requirement::ANY,
            )
            .await
        {
            tracing::debug!(%error, "collection-directory write-back deferred");
        }
        self.write_back(&tx.id, locked).await;
        self.reclaim_obsolete(tx.collections.obsolete()).await;
        Ok(PassOutcome::Complete)
    }

    /// Acquires and validates a read-only transaction whose body returned an
    /// error after escalating to locked validation. The caller will abort
    /// through [`Algo::end`] after a successful validation, so this deliberately
    /// does not commit the handle.
    async fn validate_locked_reads(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        self.validate_coordination_keys(&tx.accesses)?;
        let is_new = self.engage(tx).await;
        // As in `commit_locked`, the key locks protect the covered binding
        // reads while the outcome is validated (ADR-092).
        let directory = tx
            .collections
            .accesses()
            .without_covered_reads(&tx.accesses);
        let directory_locks = DirectoryLocks::needed(&directory.reads, &[]);
        // See `lock_directories`.
        if !is_new && !tx.directory_locks.covers(&directory_locks) {
            return Ok(PassOutcome::Renew {
                replay_body: false,
                pending_writes: false,
            });
        }
        if is_new {
            self.mon.begin_tx(&tx.id);
        }
        // Barrier: after the work (the body). The escalated read-only path
        // uses lock CASes as validation evidence, so their shared lower bound
        // must precede acquisition.
        let barrier = self.timeline.currentness_barrier();
        let requirement = Requirement::after(barrier);
        self.lock_directories(tx, directory_locks).await?;
        let locked = match self.acquire_locks(tx, requirement).await? {
            Acquired::Locked(locked) => locked,
            Acquired::Wounded => return Err(TransError::Wounded),
            Acquired::RenewForSerial { pending_writes } => {
                return Ok(PassOutcome::Renew {
                    replay_body: false,
                    pending_writes,
                });
            }
        };
        self.mon.add_tx_locks(&tx.id, locked.locked_paths());
        if self
            .validator
            .validate(
                &tx.accesses,
                ValidationContext::LocksHeldBy {
                    tx_id: &tx.id,
                    locked: &locked,
                },
                barrier,
            )
            .await?
            && self
                .collection_commit
                .validate(Some(&tx.id), &directory, barrier)
                .await?
        {
            return Ok(PassOutcome::Complete);
        }
        Err(TransError::Retry)
    }

    /// Engages the identity of `tx`, and reports whether this is its first
    /// engagement. A new identity first takes a lock admission. It holds no
    /// locks yet, so no admitted transaction waits for it. An engaged identity
    /// keeps its lock admission, also in a locked replay, because admitted
    /// transactions can wait for its locks.
    ///
    /// Each new identity waits for a lock admission of the leaves that it
    /// writes, which only hot leaves limit (ADR-130). Then only a transaction
    /// that waited for a lock holder before waits for a lock admission within
    /// the admission limit of the instance. Other transactions get one
    /// at once. So a transaction that writes no hot leaf and does not conflict
    /// is not held back by hot keys of the same instance.
    async fn engage(&self, tx: &mut Handle) -> bool {
        if tx.needs_abort() {
            return false;
        }
        let leaves = {
            let _phase = probe::time!("tx.leaf_admission");
            self.locker.admit_leaves(&tx.id, &tx.accesses).await
        };
        let admission = if tx.waited_for_holder {
            let _phase = probe::time!("tx.lock_admission");
            self.locker.admit(&tx.id).await
        } else {
            self.locker.admit_outside_limit(&tx.id)
        };
        tx.engage(match leaves {
            Ok(leaves) => admission.with_leaves(leaves),
            // The lock acquisition routes the keys again, and reports the
            // error if it remains.
            Err(_) => admission,
        });
        true
    }

    /// Takes the backup side of a locked commit that holds all its locks,
    /// before its validation (ADR-126). Returns the instant identity of the
    /// backup instant that the commit is after.
    ///
    /// The locks keep the commit in its place from this read to its commit. A
    /// commit that locked no marked object took each lock before the last
    /// mark, so it is before the instant.
    async fn backup_side(
        &self,
        tx: &Handle,
        locked: &LockedTx,
    ) -> Result<Option<TxId>, TransError> {
        let rules = &self.marks;
        let records = self
            .locker
            .collections()
            .backup_marks(&tx.directory_locks)
            .await?;
        let mut marks = locked.backup_marks();
        marks.extend(records.values().copied());
        // A collection that a commit creates below a marked record gets the
        // mark too, before the commit makes it visible. A collection that the
        // commit creates below such a collection gets it in turn, because a
        // create of a child follows the create of its parent.
        let mut marked = records;
        for change in &tx.collections.accesses().changes {
            if change.op == CollectionOp::Create
                && let Some(ids) = marked.get(&change.parent).copied()
                && rules.known(&ids) != MarkState::Ended
            {
                self.collection_commit
                    .mark_created(&change.collection, &ids)
                    .await?;
                // A split can make the fresh root an index before this, while
                // this transaction fills the root with its locks.
                self.marker.mark_tree(&change.collection, &ids).await?;
                marked.insert(change.collection.clone(), ids);
            }
        }
        rules.side(marks).await
    }

    /// Takes the directory locks of a pass, unless the identity already holds
    /// them.
    ///
    /// The identity keeps its directory and key locks for a body replay
    /// (ADR-024, ADR-090). A pass whose identity can hold locks of an earlier
    /// pass must therefore need no other directory lock: the caller renews the
    /// identity instead. So the directory locks of an identity are always taken
    /// before its key locks, and in address order.
    async fn lock_directories(
        &self,
        tx: &mut Handle,
        directory_locks: DirectoryLocks,
    ) -> Result<(), TransError> {
        if tx.directory_locks.covers(&directory_locks) {
            return Ok(());
        }
        self.mon
            .add_tx_locks(&tx.id, directory_locks.durable_locks());
        let admission = tx
            .admission
            .as_ref()
            .expect("an engaged identity has a lock admission");
        self.locker
            .collections()
            .lock(admission, &directory_locks)
            .await?;
        tx.directory_locks = directory_locks;
        Ok(())
    }

    /// Publishes the committed transaction's current states and releases its locks.
    /// Idempotent and best-effort: the transaction is already durably committed,
    /// so a write-back failure only delays lazy lock release, never the result.
    /// It is spawned in the background so commit returns immediately rather than
    /// waiting for the current-state publishes and lock releases; a shutdown drains
    /// the spawned task (`Background::spawn_waited`). A live holder defers that
    /// write-back rather than making the task wait. Without a background executor
    /// (unit tests, or after shutdown dropped it) it releases inline so locks are
    /// not left to lazy reclaim.
    async fn write_back(&self, id: &TxId, locked: LockedTx) {
        match self.background.as_ref().and_then(|w| w.upgrade()) {
            Some(bg) => {
                let locker = self.locker.clone();
                let gc_hints = self.gc_hints.clone();
                let id = *id;
                // Cancelling a dedup driver may need to spawn a successor for
                // merged callers, so shutdown drains this finite pass.
                bg.spawn_waited(|_| async move {
                    let superseded = locker.keys().write_back(&id, &locked).await;
                    gc_hints.schedule_all(superseded);
                });
            }
            None => {
                let superseded = self.locker.keys().write_back(id, &locked).await;
                self.gc_hints.schedule_all(superseded);
            }
        }
    }

    /// Deletes the collections that a committed transaction no longer needs, in
    /// the background, so that a drop does not wait for the deletes of its
    /// nodes. Shutdown does not wait for them either: they can take long, and GC
    /// finishes them. Without a background executor it deletes them inline.
    async fn reclaim_obsolete(&self, obsolete: ObsoleteCollections) {
        if obsolete.is_empty() {
            return;
        }
        match self.background.as_ref().and_then(|w| w.upgrade()) {
            Some(bg) => {
                let collection_commit = self.collection_commit.clone();
                bg.spawn(async move { collection_commit.finish_committed(&obsolete).await });
            }
            None => self.collection_commit.finish_committed(&obsolete).await,
        }
    }

    /// Acquires every lock the transaction needs while retaining successful
    /// leaf holds across complete-set retries.
    ///
    /// A parallel timeout or repeated conflicting acquisition passes end the
    /// commit pass and ask for an identity renewal for serial acquisition. An
    /// identity that already starts with serial acquisition keeps its sorted
    /// prefix and retries lock acquisition without another renewal.
    async fn acquire_locks(
        &self,
        tx: &mut Handle,
        requirement: Requirement,
    ) -> Result<Acquired, TransError> {
        let _phase = probe::time!("tx.acquire_locks");
        let serial = tx.should_acquire_serially();
        let mut conflicts: usize = 0;
        let mut leaf_full_since: Option<rt::Instant> = None;
        // Made before the first pass, so that a split that lands after a
        // `LeafFull` and before its wait still ends the wait.
        let mut landed_splits = self.landed_splits.watch();
        loop {
            // A higher-priority peer may have aborted us; re-checked each
            // iteration so a wound landing during a long wait surfaces promptly
            // rather than driving a pointless re-lock.
            if self.was_wounded(tx).await {
                return Ok(Acquired::Wounded);
            }
            let admission = tx
                .admission
                .as_ref()
                .expect("an engaged identity has a lock admission");
            let outcome = if serial {
                self.locker
                    .keys()
                    .lock_at(admission, &tx.accesses, true, requirement)
                    .await
            } else {
                let key_locker = self.locker.keys();
                tokio::select! {
                    res = key_locker.lock_at(admission, &tx.accesses, false, requirement) => res,
                    _ = rt::sleep(MAX_DEADLOCK_TIMEOUT) => Err(TransError::LockTimeout),
                }
            };
            match outcome {
                Ok(LockOutcome::Locked(l)) => return Ok(Acquired::Locked(l)),
                // A failed acquisition pass keeps any leaf holds that landed.
                // The next acquisition pass can recognize or idempotently
                // complete those same-identity holds.
                Ok(LockOutcome::Conflict) => {
                    conflicts += 1;
                    if !serial && conflicts >= SERIAL_FALLBACK_AFTER {
                        tx.force_serial_acquisition();
                        return Ok(Acquired::RenewForSerial {
                            pending_writes: false,
                        });
                    }
                    rt::sleep(tx.backoff.next_delay()).await;
                }
                // Capacity is not lock contention. Retain other leaf holds and
                // wait for the hinted split without serial escalation. A split
                // that lands ends the wait at once, so that the transaction
                // uses the new leaves before other changes, such as a merge,
                // can join them again.
                Ok(LockOutcome::LeafFull) => {
                    let since = *leaf_full_since.get_or_insert_with(rt::Instant::now);
                    if since.elapsed() >= MAX_LEAF_FULL_WAIT {
                        return Err(TransError::other(format!(
                            "leaf capacity remained unavailable for {} seconds",
                            MAX_LEAF_FULL_WAIT.as_secs()
                        )));
                    }
                    tokio::select! {
                        _ = rt::sleep(tx.backoff.next_delay()) => {}
                        _ = landed_splits.next() => {}
                    }
                }
                // A lock CAS can still land. Leave the owner operation
                // unresolved so end pins the old identity (ADR-105).
                Ok(LockOutcome::InDoubt) => {
                    tx.force_serial_acquisition();
                    return Ok(Acquired::RenewForSerial {
                        pending_writes: true,
                    });
                }
                // The dropped parallel acquisition can still publish. Leave its
                // owner operation unresolved so end pins the old identity.
                Err(TransError::LockTimeout) => {
                    tx.force_serial_acquisition();
                    return Ok(Acquired::RenewForSerial {
                        pending_writes: true,
                    });
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Reports whether the transaction was already aborted by a higher-priority
    /// transaction. Best-effort: a status read error is not treated as a wound,
    /// and a local pending status hides the wound of a peer, which
    /// [`Monitor::is_wounded`] finds with a backend read.
    async fn was_wounded(&self, tx: &Handle) -> bool {
        matches!(
            self.mon.tx_status(&tx.id).await,
            // Before its commit write, the owner has not committed, so a blind
            // wound is a wound of this identity too.
            Ok(TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded)
        )
    }

    /// Builds and writes the committed transaction record (the commit point).
    /// Records `locks` (the held lock set) alongside `writes` so the object
    /// carries its full recovery manifest for the GC check (ADR-022).
    async fn commit_writes(
        &self,
        accesses: &AccessSet,
        collections: &CollectionHandleState,
        locks: Vec<TxLock>,
        id: &TxId,
        after_instant: Option<TxId>,
    ) -> Result<(), TransError> {
        let mut record = TxRecord::new(*id, TxCommitStatus::Committed);
        record.after_instant = after_instant;
        for w in accesses.final_writes() {
            let (value, deleted): (Arc<[u8]>, bool) = match w.operation() {
                WriteOp::Put(value) => (value.clone(), false),
                WriteOp::Delete => (Arc::from(&[] as &[u8]), true),
            };
            record.writes.push(TxWrite {
                key: w.key().clone(),
                value,
                deleted,
            });
        }
        collections.committed_manifest(locks).apply_to(&mut record);
        // `context` preserves the `AlreadyFinalized` sentinel and any in-doubt
        // outcome instead of collapsing them into a generic error.
        self.mon
            .commit_tx(record)
            .await
            .map_err(|e| e.context("creating transaction record"))
    }
}

#[cfg(test)]
mod tests;
