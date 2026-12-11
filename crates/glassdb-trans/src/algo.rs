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
//! [`MAX_DEADLOCK_TIMEOUT`] wait, after [`SERIAL_FALLBACK_AFTER`] identity
//! renewals, or after [`SERIAL_FALLBACK_AFTER`] parallel acquisition passes that
//! end in a lock conflict, the commit pass ends and the parallel identity is
//! renewed for **serial acquisition** in sorted order. First-CAS-wins on the
//! lowest contended leaf then guarantees that one contender makes progress.

use std::sync::{Arc, Weak};
use std::time::Duration;

use glassdb_concurr::{Background, Backoff, RetrySchedule, probe, rt};
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxWrite};
use glassdb_storage::{
    CurrentnessBarrier, InlinePolicy, MonotonicFloor, NodeSizePolicy, Requirement, StalenessCutoff,
    StorageError, Timeline, TreeRouter, ViewRead,
};

use crate::access::{AccessSet, WriteOp};
use crate::collection_commit::{
    CollectionCommit, CollectionHandleState, CollectionReservations, IdentityCollectionResources,
};
use crate::collection_coordination::DirectoryLocks;
use crate::collections::CatalogAccesses;
use crate::error::TransError;
use crate::gc::GcHints;
use crate::leaf_coord::LeafCoordinator;
use crate::monitor::{Monitor, OwnerAbortOutcome};
use crate::structural::{LandedSplits, StructuralHintSink};
use crate::tlocker::{LockOutcome, LockedTx, Locker};

mod direct_commit;
mod handle_state;
mod validation;

pub use direct_commit::DirectCommitStats;
use direct_commit::{DirectCommit, DirectOutcome};
use handle_state::HandleState;
pub(crate) use validation::ReadValidator;
use validation::{ReadCertification, ValidationContext};

/// Threshold for escalating to serial acquisition (ADR-020).
/// [`Handle::should_acquire_serially`] treats this many [`HandleState::renewals`]
/// as a serial trigger, and parallel acquisition uses the same count for
/// acquisition passes that end in a lock conflict. Parallel acquisition is fast
/// but can *livelock* two equal-priority transactions that each grab a
/// different leaf first; serial acquisition, where first-CAS-wins on the lowest
/// contended leaf, guarantees one of them makes progress.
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
        bg.spawn_waited(async move {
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

    fn engage(&mut self) -> bool {
        self.state.engage()
    }

    fn commit(&mut self) {
        self.state.commit();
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
        self.state.should_acquire_serially() || self.renewals() >= SERIAL_FALLBACK_AFTER
    }

    fn renew(&mut self) {
        let id = self.id.renew();
        self.collections.renew();
        self.state.renew();
        self.directory_locks = DirectoryLocks::default();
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
    // Factory for each transaction's same-identity acquisition schedule. Other
    // coordination loops own independent schedules from the same engine policy.
    acquisition_retry: RetrySchedule,
    node_size_policy: NodeSizePolicy,
    collection_reservation_limit: usize,
    collection_commit: CollectionCommit,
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
            acquisition_retry,
            node_size_policy,
            collection_reservation_limit,
            collection_commit,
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
    ///
    /// A read-only pass of the transaction can use a cut point that follows
    /// the start of this call (ADR-099).
    pub fn begin(&self, accesses: AccessSet, catalog_accesses: CatalogAccesses) -> Handle {
        let id = TxId::new_at(rt::system_now());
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
            // owner operation active until this durable read also completes.
            && self.mon.has_durable_wound(&tx.id).await?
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
            // any owner that does not acknowledge.
            let resources = tx.collections.take_resources();
            tx.retirement.disarm();
            bg.spawn_waited(
                self.retirement
                    .clone()
                    .acknowledge_wound(retired_id, resources),
            );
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
        let _phase = probe::time!("tx.commit_locked");
        let is_new = tx.engage();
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
        let locked = match self.acquire_locks(tx, requirement).await? {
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
            .commit_writes(&tx.accesses, &tx.collections, locks.clone(), &tx.id)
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
        self.collection_commit
            .finish_committed(&tx.collections)
            .await;
        Ok(PassOutcome::Complete)
    }

    /// Acquires and validates a read-only transaction whose body returned an
    /// error after escalating to locked validation. The caller will abort
    /// through [`Algo::end`] after a successful validation, so this deliberately
    /// does not commit the handle.
    async fn validate_locked_reads(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        self.validate_coordination_keys(&tx.accesses)?;
        let is_new = tx.engage();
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
        self.locker
            .collections()
            .lock(&tx.id, &directory_locks)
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
                bg.spawn_waited(async move {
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
            let outcome = if serial {
                self.locker
                    .keys()
                    .lock_at(&tx.id, &tx.accesses, true, requirement)
                    .await
            } else {
                let key_locker = self.locker.keys();
                tokio::select! {
                    res = key_locker.lock_at(&tx.id, &tx.accesses, false, requirement) => res,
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
    /// transaction. Best-effort: a status read error is not treated as a wound.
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
    ) -> Result<(), TransError> {
        let mut record = TxRecord::new(*id, TxCommitStatus::Committed);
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
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::access::{ReadAccess, ScanRange, WriteAccess};
    use crate::collections::{
        CollectionChange, CollectionOp, DirectoryEvidence, DirectoryRead, DirectoryReadKind,
    };
    use crate::engine::{AssemblyFixture, Engine, EngineConfig, EngineFixture, engine_fixture};
    use crate::key_resolver::KeyResolver;
    use crate::key_state_resolver::KeyStateResolver;
    use crate::monitor::{ProtocolTiming, TxRecoveryManifest};
    use crate::reader::Reader;
    use glassdb_backend::middleware::{
        BackendOp, HookBackend, HookFuture, OpLog, OpRecord, RecordingBackend,
    };
    use glassdb_backend::{Backend, StatsBackend, memory::MemoryBackend};
    use glassdb_concurr::RetrySchedule;
    use glassdb_data::{
        CollectionAddress, CollectionId, CollectionName, DatabaseId, DbPrefix, LeafRef, LogicalKey,
        NodeId, ObjectPath,
    };
    use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
    use glassdb_storage::{
        CachedStore, CollectionRecord, CollectionStore, CurrentState, LeafBody, LeafEntry,
        LockType, Node, NodeStore, StorageError, TreeRouter,
    };
    use tokio::sync::Notify;

    const TEST_DB: &str = "testp";

    pub(super) fn test_collection() -> CollectionAddress {
        CollectionAddress::root(TEST_DB)
    }

    fn test_db_prefix() -> DbPrefix {
        DbPrefix::try_from(TEST_DB).unwrap()
    }

    pub(super) fn test_node_id(byte: u8) -> NodeId {
        NodeId::from_bytes([byte; 16])
    }

    pub(super) fn test_root_path() -> ObjectPath {
        ObjectPath::TreeRoot {
            collection: test_collection(),
        }
    }

    pub(super) fn logical_key(key: &[u8]) -> LogicalKey {
        LogicalKey::new(test_collection(), key)
    }

    pub(super) struct Tctx {
        pub(super) backend: Arc<dyn Backend>,
        pub(super) tx_records: TxRecordStore,
        pub(super) tmon: Monitor,
        pub(super) records: CollectionStore,
        pub(super) nodes: NodeStore,
        pub(super) timeline: Timeline,
        pub(super) locker: Locker,
        pub(super) gc: crate::gc::Gc,
        _engine: EngineFixture,
    }

    pub(super) async fn new_algo() -> (Algo, Tctx) {
        new_algo_from_backend(Arc::new(MemoryBackend::new())).await
    }

    pub(super) async fn new_algo_from_backend(b: Arc<dyn Backend>) -> (Algo, Tctx) {
        new_algo_from_backend_with_cache(b, 1024).await
    }

    async fn new_algo_with_policy(policy: NodeSizePolicy) -> (Algo, Tctx) {
        new_algo_from_backend_with_cache_and_policy(Arc::new(MemoryBackend::new()), 1024, policy)
            .await
    }

    async fn new_algo_from_backend_with_cache(
        b: Arc<dyn Backend>,
        cache_bytes: usize,
    ) -> (Algo, Tctx) {
        new_algo_from_backend_with_cache_and_policy(b, cache_bytes, NodeSizePolicy::default()).await
    }

    async fn new_algo_from_backend_with_cache_and_policy(
        b: Arc<dyn Backend>,
        cache_bytes: usize,
        node_size_policy: NodeSizePolicy,
    ) -> (Algo, Tctx) {
        new_algo_from_backend_with_cache_policy_and_retirement(
            b,
            cache_bytes,
            node_size_policy,
            false,
        )
        .await
    }

    async fn new_algo_from_backend_with_cache_policy_and_retirement(
        b: Arc<dyn Backend>,
        cache_bytes: usize,
        node_size_policy: NodeSizePolicy,
        managed_retirement: bool,
    ) -> (Algo, Tctx) {
        let config = test_engine_config(cache_bytes, node_size_policy);
        new_algo_from_config(b, config, managed_retirement).await
    }

    /// Builds an algo whose leaves split on inline pressure (ADR-056).
    pub(super) async fn new_writers_algo_from_backend(b: Arc<dyn Backend>) -> (Algo, Tctx) {
        let mut config = test_engine_config(1024, NodeSizePolicy::default());
        config.set_topology_policy(crate::structural::TopologyPolicy::Writers);
        new_algo_from_config(b, config, false).await
    }

    fn test_engine_config(cache_bytes: usize, node_size_policy: NodeSizePolicy) -> EngineConfig {
        let mut config = EngineConfig::default();
        config.set_cache_size(cache_bytes);
        config.set_node_size_policy(node_size_policy);
        config.set_protocol_timing(ProtocolTiming::simulation());
        config
    }

    async fn new_algo_from_config(
        b: Arc<dyn Backend>,
        config: EngineConfig,
        managed_retirement: bool,
    ) -> (Algo, Tctx) {
        let foundation = AssemblyFixture::new(b.clone(), test_db_prefix(), &config);

        // Create the tree root so the test collection exists up front.
        foundation
            .records
            .create_record(&test_collection(), &CollectionRecord::new())
            .await
            .unwrap();
        foundation
            .nodes
            .create_root(&test_collection(), &Node::leaf(LeafBody::new()))
            .await
            .unwrap();

        let engine = engine_fixture(&foundation, test_db_prefix(), config, managed_retirement);
        let algo = engine.algo.clone();
        (
            algo,
            Tctx {
                backend: b,
                tx_records: foundation.tx_records.clone(),
                tmon: foundation.monitor.clone(),
                records: foundation.records.clone(),
                nodes: foundation.nodes.clone(),
                timeline: foundation.timeline.clone(),
                locker: engine.locker.clone(),
                gc: engine.gc.clone(),
                _engine: engine,
            },
        )
    }

    pub(super) fn wa(key: &LogicalKey, val: &[u8]) -> WriteAccess {
        WriteAccess::put(key.clone(), Arc::from(val))
    }

    pub(super) fn wdel(key: &LogicalKey) -> WriteAccess {
        WriteAccess::delete(key.clone())
    }

    pub(super) async fn do_read(tctx: &Tctx, key: &LogicalKey) -> ReadAccess {
        let outcome = read_outcome(tctx, key).await;
        let (_, evidence) = outcome.into_parts();
        ReadAccess::new(key.clone(), evidence)
    }

    pub(super) async fn read_outcome(tctx: &Tctx, key: &LogicalKey) -> crate::reader::ReadOutcome {
        let reader = Reader::new(
            KeyResolver::new(
                TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
                KeyStateResolver::new(tctx.tmon.clone()),
                std::num::NonZeroUsize::MIN,
            ),
            tctx.timeline.clone(),
            RetrySchedule::default(),
        );
        match reader.read(key).await {
            Ok(outcome) => outcome,
            Err(e) => panic!("reading {key:?}: {e:?}"),
        }
    }

    pub(super) fn begin_accesses(tm: &Algo, accesses: AccessSet) -> Handle {
        tm.begin(accesses, CatalogAccesses::default())
    }

    pub(super) async fn commit_access(tm: &Algo, accesses: AccessSet) -> Handle {
        let mut h = begin_accesses(tm, accesses);
        tm.commit(&mut h).await.unwrap();
        tm.end(&mut h).await.unwrap();
        h
    }

    pub(super) async fn commit_writes(tm: &Algo, ws: Vec<WriteAccess>) -> Handle {
        commit_access(tm, AccessSet::new(Vec::new(), ws, Vec::new())).await
    }

    pub(super) async fn entry(tctx: &Tctx, key: &[u8]) -> Option<LeafEntry> {
        let loaded = tctx
            .nodes
            .load_leaf(
                &test_root_path(),
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        loaded.entries().lookup(key).cloned()
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_retirement_hands_off_local_locks_when_its_status_read_fails() {
        let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let backend = Arc::new(HookBackend::new(inner));
        let fail_status_read = Arc::new(AtomicBool::new(false));
        let failure_reached = Arc::new(Notify::new());
        backend.set_before({
            let fail_status_read = fail_status_read.clone();
            let failure_reached = failure_reached.clone();
            move |op| {
                let fail = matches!(
                    op,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                ) && fail_status_read.swap(false, Ordering::SeqCst);
                let failure_reached = failure_reached.clone();
                let future: HookFuture = Box::pin(async move {
                    if fail {
                        failure_reached.notify_one();
                        return Err(glassdb_backend::BackendError::other(
                            "injected retirement status-read failure",
                        ));
                    }
                    Ok(())
                });
                future
            }
        });
        let (algo, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
            backend.clone(),
            1024,
            NodeSizePolicy::default(),
            true,
        )
        .await;
        let key = logical_key(b"interrupted");
        let accesses = AccessSet::new(Vec::new(), vec![wa(&key, b"uncommitted")], Vec::new());
        let interrupted_handle = begin_accesses(&algo, accesses.clone());
        let interrupted = *interrupted_handle.id();
        tctx.tmon.begin_tx(&interrupted);
        let outcome = tctx
            .locker
            .keys()
            .lock_at(&interrupted, &accesses, false, Requirement::ANY)
            .await
            .unwrap();
        assert!(matches!(outcome, LockOutcome::Locked(_)));

        fail_status_read.store(true, Ordering::SeqCst);
        drop(interrupted_handle);
        tokio::time::timeout(Duration::from_secs(1), failure_reached.notified())
            .await
            .expect("retirement never attempted its status read");

        let (peer, peer_ctx) = new_algo_from_backend(backend).await;
        peer_ctx.tmon.preempt_tx(&interrupted).await.unwrap();
        let mut peer_handle = begin_accesses(&peer, accesses);
        tokio::time::timeout(Duration::from_secs(1), peer.commit(&mut peer_handle))
            .await
            .expect("protocol help-forward did not make progress")
            .unwrap();
        peer.end(&mut peer_handle).await.unwrap();
    }

    /// Builds an algo with `timing` and managed retirement, and locks a key
    /// for an identity that it then drops. Returns the accesses of the
    /// dropped identity, which a younger transaction can then commit. The
    /// returned context keeps the background work alive.
    async fn drop_locked_identity(
        backend: Arc<dyn Backend>,
        timing: ProtocolTiming,
        before_drop: impl FnOnce(&Tctx, TxId),
    ) -> (Algo, Tctx, AccessSet) {
        let mut config = test_engine_config(1024, NodeSizePolicy::default());
        config.set_protocol_timing(timing);
        let (algo, tctx) = new_algo_from_config(backend, config, true).await;
        let key = logical_key(b"interrupted");
        let accesses = AccessSet::new(Vec::new(), vec![wa(&key, b"uncommitted")], Vec::new());
        let interrupted_handle = begin_accesses(&algo, accesses.clone());
        let interrupted = *interrupted_handle.id();
        tctx.tmon.begin_tx(&interrupted);
        let outcome = tctx
            .locker
            .keys()
            .lock_at(&interrupted, &accesses, false, Requirement::ANY)
            .await
            .unwrap();
        assert!(matches!(outcome, LockOutcome::Locked(_)));
        before_drop(&tctx, interrupted);
        drop(interrupted_handle);
        (algo, tctx, accesses)
    }

    // The retirement abort of a dropped identity fails once. The monitor
    // retries it, so a younger transaction of the same database instance
    // does not wait for the lease of the dropped identity. The lease is
    // longer than the test timeout, so only the retry can end the wait.
    #[tokio::test]
    async fn local_waiter_gets_a_retried_retirement_without_a_lease_wait() {
        let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let backend = Arc::new(HookBackend::new(inner));
        let armed = Arc::new(AtomicBool::new(false));
        let failure_reached = Arc::new(Notify::new());
        backend.set_before({
            let armed = armed.clone();
            let failure_reached = failure_reached.clone();
            move |op| {
                let fail = matches!(
                    op,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                ) && armed.swap(false, Ordering::SeqCst);
                let failure_reached = failure_reached.clone();
                let future: HookFuture = Box::pin(async move {
                    if fail {
                        failure_reached.notify_one();
                        return Err(glassdb_backend::BackendError::other(
                            "injected retirement status-read failure",
                        ));
                    }
                    Ok(())
                });
                future
            }
        });
        let (algo, _tctx, accesses) = drop_locked_identity(
            backend,
            ProtocolTiming::new(Duration::from_secs(60), Duration::from_millis(50)),
            |_, _| {
                armed.store(true, Ordering::SeqCst);
            },
        )
        .await;
        tokio::time::timeout(Duration::from_secs(1), failure_reached.notified())
            .await
            .expect("retirement never reached the injected failure");

        let mut younger = begin_accesses(&algo, accesses);
        tokio::time::timeout(Duration::from_secs(5), algo.commit(&mut younger))
            .await
            .expect("the younger transaction still waits for the dropped identity")
            .unwrap();
        algo.end(&mut younger).await.unwrap();
    }

    // Every retirement abort of a dropped identity fails. At lease expiry the
    // monitor drops the local owner state, so a younger transaction of the
    // same database instance wounds the identity, as a peer does.
    #[tokio::test(start_paused = true)]
    async fn local_waiter_recovers_identity_after_retirement_abort_keeps_failing() {
        let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let backend = Arc::new(HookBackend::new(inner));
        let failed = std::sync::Mutex::new(None);
        let (algo, _tctx, accesses) =
            drop_locked_identity(backend.clone(), ProtocolTiming::simulation(), |tctx, id| {
                *failed.lock().unwrap() =
                    Some(crate::monitor::testing::fail_record_writes_while_owned(
                        &backend, &tctx.tmon, id,
                    ));
            })
            .await;

        let mut younger = begin_accesses(&algo, accesses);
        tokio::time::timeout(Duration::from_secs(5), algo.commit(&mut younger))
            .await
            .expect("the younger transaction still waits for the dropped identity")
            .unwrap();
        algo.end(&mut younger).await.unwrap();
        let failed = failed.lock().unwrap().take().unwrap();
        assert!(failed.load(Ordering::SeqCst), "no retirement write failed");
    }

    // Every retirement abort of a dropped identity fails, and no other
    // transaction waits for it. The monitor still gives the identity a final
    // record and keeps its lock set, so that GC releases its lock.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_identity_gets_a_final_record_when_its_abort_keeps_failing() {
        let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let backend = Arc::new(HookBackend::new(inner));
        let dropped = std::sync::Mutex::new(None);
        let (_algo, tctx, _) =
            drop_locked_identity(backend.clone(), ProtocolTiming::simulation(), |tctx, id| {
                crate::monitor::testing::fail_record_writes_while_owned(&backend, &tctx.tmon, id);
                *dropped.lock().unwrap() = Some(id);
            })
            .await;
        let dropped = dropped.lock().unwrap().unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = tctx
                    .tx_records
                    .commit_status_at(
                        &dropped,
                        Requirement::after(tctx.timeline.currentness_barrier()),
                    )
                    .await
                    .unwrap();
                if status.status().is_some_and(TxCommitStatus::is_final) {
                    return;
                }
                rt::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the dropped identity has no final record");

        let locked = entry(&tctx, b"interrupted")
            .await
            .is_some_and(|e| e.is_locked_by(&dropped));
        assert!(locked, "the dropped identity holds no lock before GC");
        tctx.gc.collect(std::num::NonZeroUsize::MIN).await.unwrap();
        // GC removes an entry that has neither a value nor a lock.
        let locked = entry(&tctx, b"interrupted")
            .await
            .is_some_and(|e| e.is_locked_by(&dropped));
        assert!(!locked, "GC left the lock of the dropped identity");
    }

    #[tokio::test]
    async fn direct_write_new() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");
        let val = b"v";

        let mut h = begin_accesses(
            &tm,
            AccessSet::new(Vec::new(), vec![wa(&keyp, val)], Vec::new()),
        );
        tm.commit(&mut h).await.unwrap();
        let tid = *h.id();
        tm.end(&mut h).await.unwrap();

        let status = tctx
            .tx_records
            .commit_status_at(&tid, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(status.status(), None);
        assert!(
            matches!(
                tctx.tx_records.get_at(&tid, Requirement::ANY).await,
                Err(StorageError::NotFound)
            ),
            "a direct create has no transaction record"
        );

        // The leaf entry points at the committed writer and the lock is gone.
        let e = entry(&tctx, b"k").await.unwrap();
        assert_eq!(e.current.writer(), Some(&tid));
        assert!(e.lock_holders().is_empty());
    }

    // Regression (review 1.1 / ADR-022): the committed transaction record must
    // record its full lock set, not just its writes, so the GC check
    // and lock pruning operate on real records. A transaction that reads one
    // key and creates another records both key locks plus the leaf's structural
    // gate and membership scopes (ADR-032).
    #[tokio::test]
    async fn commit_records_locks() {
        let (tm, tctx) = new_algo().await;
        let readp = logical_key(b"r");
        let writep = logical_key(b"w");

        // Seed the read key so it resolves to a committed value.
        commit_writes(&tm, vec![wa(&readp, b"seed")]).await;

        let r = do_read(&tctx, &readp).await;
        let external = vec![b'v'; InlinePolicy::default().max_value_bytes + 1];
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(vec![r], vec![wa(&writep, &external)], Vec::new()),
        );
        tm.commit(&mut h).await.unwrap();
        let tid = *h.id();
        tm.end(&mut h).await.unwrap();

        let record = tctx
            .tx_records
            .get_at(&tid, Requirement::ANY)
            .await
            .unwrap();
        let record = record.value().unwrap();
        assert!(record.locks.contains(&TxLock::Key {
            key: readp,
            typ: LockType::Read,
        }));
        assert!(record.locks.contains(&TxLock::Key {
            key: writep,
            typ: LockType::Write,
        }));
        let leaf = LeafRef::root(test_collection());
        assert!(record.locks.contains(&TxLock::Membership {
            leaf,
            typ: LockType::Write,
        }));
    }

    #[tokio::test]
    async fn committed_manifest_preserves_prepared_roots_from_earlier_body_runs() {
        let (tm, tctx) = new_algo().await;
        let earlier = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([1; 16]));
        let active = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([2; 16]));
        let earlier_accesses = CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("earlier").unwrap(),
                collection: earlier.clone(),
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        };
        let active_accesses = CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("active").unwrap(),
                collection: active.clone(),
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        };
        let mut handle = tm.begin(AccessSet::default(), earlier_accesses);
        tm.collection_commit
            .prepare(&mut handle.collections)
            .await
            .unwrap();
        handle.collections.replace_accesses(active_accesses);
        tm.collection_commit
            .prepare(&mut handle.collections)
            .await
            .unwrap();
        let id = *handle.id();
        tm.mon.begin_tx(&id);

        tm.commit_writes(&AccessSet::default(), &handle.collections, Vec::new(), &id)
            .await
            .unwrap();

        let record = tctx.tx_records.get_at(&id, Requirement::ANY).await.unwrap();
        let record = record.value().unwrap();
        assert_eq!(record.prepared_collections, vec![earlier, active.clone()]);
        assert_eq!(record.collection_changes.len(), 1);
        assert_eq!(record.collection_changes[0].collection, active);
    }

    #[tokio::test]
    async fn pending_collection_manifest_update_preserves_existing_locks() {
        let (tm, tctx) = new_algo().await;
        let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        let handle = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("created").unwrap(),
                    collection: created.clone(),
                    expected: None,
                    op: CollectionOp::Create,
                }],
                missing_collection: false,
            },
        );
        let id = *handle.id();
        let lock = TxLock::TopologyParticipant {
            collection: test_collection(),
        };
        tm.mon
            .begin_persisted_tx(
                &id,
                TxRecoveryManifest {
                    locks: vec![lock.clone()],
                    ..TxRecoveryManifest::default()
                },
            )
            .await
            .unwrap();

        tm.collection_commit
            .persist_manifest(&id, false, &handle.collections)
            .await
            .unwrap();

        let record = tctx.tx_records.get_at(&id, Requirement::ANY).await.unwrap();
        let record = record.value().unwrap();
        assert_eq!(record.status, TxCommitStatus::Pending);
        assert_eq!(record.locks, vec![lock]);
        assert_eq!(record.collection_changes.len(), 1);
        assert_eq!(record.collection_changes[0].collection, created.clone());
        assert_eq!(record.prepared_collections, vec![created]);
    }

    #[tokio::test]
    async fn end_preserves_prepared_collection_when_commit_won() {
        let (tm, tctx) = new_algo().await;
        let prepared = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        let mut handle = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("prepared").unwrap(),
                    collection: prepared.clone(),
                    expected: None,
                    op: CollectionOp::Create,
                }],
                missing_collection: false,
            },
        );
        tm.collection_commit
            .prepare(&mut handle.collections)
            .await
            .unwrap();
        let id = *handle.id();
        tm.mon.begin_tx(&id);
        assert!(handle.engage());
        tm.commit_writes(&AccessSet::default(), &handle.collections, Vec::new(), &id)
            .await
            .unwrap();

        tm.end(&mut handle).await.unwrap();

        tctx.records
            .load_record(&prepared, Requirement::ANY)
            .await
            .expect("committed collection record must survive cleanup");
        tctx.nodes
            .load_root(&prepared, Requirement::ANY)
            .await
            .expect("committed collection tree root must survive cleanup");
    }

    #[tokio::test]
    async fn a_replayed_body_clears_a_discarded_partial_drop() {
        let (tm, tctx) = new_algo().await;
        let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        assert!(
            tctx.records
                .create_record(&dropped, &CollectionRecord::new())
                .await
                .unwrap()
        );
        assert!(
            tctx.nodes
                .create_root(&dropped, &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        let mut handle = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("dropped").unwrap(),
                    collection: dropped.clone(),
                    expected: Some(dropped.id()),
                    op: CollectionOp::Drop,
                }],
                missing_collection: false,
            },
        );
        let id = *handle.id();
        tm.mon.begin_tx(&id);
        assert!(handle.engage());
        tm.collection_commit
            .fence(&id, &mut handle.collections)
            .await
            .unwrap();
        handle
            .collections
            .replace_accesses(CatalogAccesses::default());

        tm.commit(&mut handle).await.unwrap();

        let (root, _) = tctx
            .nodes
            .load_root(
                &dropped,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(root.locks().drop_intent(), None);
        let (record, _) = tctx
            .records
            .load_record(&dropped, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(record.topology_freeze(), None);
        tm.end(&mut handle).await.unwrap();
    }

    #[tokio::test]
    async fn renewed_identity_keeps_accesses_without_old_physical_resources() {
        let mut config = test_engine_config(1024, NodeSizePolicy::default());
        config.set_collection_reservation_limit(1);
        let (tm, tctx) = new_algo_from_config(Arc::new(MemoryBackend::new()), config, false).await;
        let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([1; 16]));
        let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([2; 16]));
        assert!(
            tctx.records
                .create_record(&dropped, &CollectionRecord::new())
                .await
                .unwrap()
        );
        assert!(
            tctx.nodes
                .create_root(&dropped, &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        let accesses = CatalogAccesses {
            reads: Vec::new(),
            changes: vec![
                CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("created").unwrap(),
                    collection: created.clone(),
                    expected: None,
                    op: CollectionOp::Create,
                },
                CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("dropped").unwrap(),
                    collection: dropped.clone(),
                    expected: Some(dropped.id()),
                    op: CollectionOp::Drop,
                },
            ],
            missing_collection: false,
        };
        let mut handle = tm.begin(AccessSet::default(), accesses.clone());
        let id = *handle.id();
        tm.mon.begin_tx(&id);
        assert!(handle.engage());
        tm.collection_commit
            .prepare(&mut handle.collections)
            .await
            .unwrap();
        tm.collection_commit
            .fence(&id, &mut handle.collections)
            .await
            .unwrap();
        let parent = test_collection();
        let child = CollectionName::new("child").unwrap();
        let retired_reservations = handle.collection_reservations();
        let old_id = retired_reservations.reserve(&parent, &child).unwrap();
        // A won commit point leaves the physical resources in the handle, so
        // only the renewal can drop them.
        tm.commit_writes(&AccessSet::default(), &handle.collections, Vec::new(), &id)
            .await
            .unwrap();
        tm.end(&mut handle).await.unwrap();

        handle.renew();

        let reservations = handle.collection_reservations();
        assert_ne!(reservations.reserve(&parent, &child).unwrap(), old_id);
        assert_eq!(
            retired_reservations.reserve(&parent, &child).unwrap(),
            old_id
        );
        let other = CollectionName::new("other").unwrap();
        for reservations in [retired_reservations, reservations] {
            assert_eq!(reservations.reserve(&parent, &other).unwrap_err().limit, 1);
        }
        let kept = |accesses: &CatalogAccesses| {
            accesses
                .changes
                .iter()
                .map(|change| (change.collection.clone(), change.op))
                .collect::<Vec<_>>()
        };
        assert_eq!(kept(handle.collections.accesses()), kept(&accesses));
        // No `Handle` method shows the drop-intent targets, and the cleanup
        // after a commit reclaims every target that is left.
        tm.collection_commit
            .finish_committed(&handle.collections)
            .await;
        tctx.records
            .load_record(&dropped, Requirement::ANY)
            .await
            .expect("the renewed identity must not reclaim the old drop target");

        // An abort of the renewed identity must not roll back the physical
        // resources of the retired identity.
        let renewed = *handle.id();
        tm.mon.begin_tx(&renewed);
        assert!(handle.engage());
        tm.end(&mut handle).await.unwrap();
        tctx.records
            .load_record(&created, Requirement::ANY)
            .await
            .expect("the renewed identity must not reclaim the old prepared collection");
    }

    #[tokio::test]
    async fn read_then_write_round_trips() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");

        let h = commit_writes(&tm, vec![wa(&keyp, b"init")]).await;
        let _ = h;

        let r = do_read(&tctx, &keyp).await;
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(vec![r], vec![wa(&keyp, b"v2")], Vec::new()),
        );
        tm.commit(&mut h).await.unwrap();
        tm.end(&mut h).await.unwrap();

        let r = do_read(&tctx, &keyp).await;
        assert!(r.validates(Some(h.id()), 0));
    }

    // Full path (ADR-024): a read whose value moved before it was locked does not
    // abort-and-renew; it replays the body in place (`Retry`) while holding its
    // locks. The engine validates *after* locking, so unlike a pre-lock check the
    // moved key is itself locked during the replay window — the v1 guarantee that
    // the replay holds all its locks. An over-inline-budget output explicitly
    // forces locked commit.
    #[tokio::test]
    async fn invalidated_read_write_retries_holding_locks() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let ka = logical_key(b"k");
        let kb = logical_key(b"k2");

        // Seed both keys so the writes are overwrites (not creates), keeping the
        // transaction on the read-write path rather than a membership change.
        commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
        commit_writes(&tm2, vec![wa(&kb, b"x1")]).await;
        let ra = do_read(&tctx, &ka).await;

        // Another database instance overwrites `k`, making `ra` stale.
        commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

        let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(
                vec![ra],
                vec![wa(&ka, b"v3"), wa(&kb, &external)],
                Vec::new(),
            ),
        );
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);

        // The moved key is locked by us when the invalidated read is signalled: the
        // replay owns the lock and cannot lose it again to the same race.
        let e = entry(&tctx, b"k").await.expect("entry exists");
        assert_eq!(e.lock_holders(), std::slice::from_ref(h.id()));

        tm.end(&mut h).await.unwrap();
    }

    #[tokio::test]
    async fn a_replay_that_drops_a_key_keeps_its_lock_in_the_record() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let ka = logical_key(b"k");
        let kb = logical_key(b"k2");
        commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
        commit_writes(&tm2, vec![wa(&kb, b"x1")]).await;
        let stale = do_read(&tctx, &ka).await;
        commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

        let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(
                vec![stale],
                vec![wa(&ka, b"v3"), wa(&kb, &external)],
                Vec::new(),
            ),
        );
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);

        // The replay of the same identity no longer writes `k2`.
        let fresh = do_read(&tctx, &ka).await;
        h.accesses = AccessSet::new(vec![fresh], vec![wa(&ka, &external)], Vec::new());
        assert_eq!(
            tm.commit(&mut h).await.unwrap(),
            BodyDecision::ReturnOutcome
        );

        let record = tctx
            .tx_records
            .get_at(h.id(), Requirement::ANY)
            .await
            .unwrap();
        let record = record.value().unwrap();
        assert_eq!(record.status, TxCommitStatus::Committed);
        assert!(record.locks.contains(&TxLock::Key {
            key: kb,
            typ: LockType::Write,
        }));
    }

    fn directory_read(parent: CollectionAddress) -> DirectoryRead {
        DirectoryRead {
            parent,
            kind: DirectoryReadKind::Entry {
                name: CollectionName::new("child").unwrap(),
                collection: None,
            },
            evidence: DirectoryEvidence::default(),
        }
    }

    async fn directory_holders(tctx: &Tctx, parent: &CollectionAddress) -> Vec<TxId> {
        let (record, _) = tctx
            .records
            .load_record(
                parent,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        record.directory_lock().holders().to_vec()
    }

    // An identity never releases a directory hold while it can still commit
    // (ADR-090). Otherwise a peer that cached the hold of an earlier pass takes
    // it for the hold of the committed pass, and finds bindings that changed
    // between the passes. So an invalidated read keeps the directory hold for
    // the body replay, as it keeps the key holds.
    #[tokio::test]
    async fn an_invalidated_read_keeps_its_directory_locks() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let key = logical_key(b"k");
        commit_writes(&tm2, vec![wa(&key, b"v1")]).await;
        let stale = do_read(&tctx, &key).await;
        commit_writes(&tm2, vec![wa(&key, b"v2")]).await;
        let catalog = || CatalogAccesses {
            reads: vec![directory_read(test_collection())],
            changes: Vec::new(),
            missing_collection: false,
        };

        let mut h = tm.begin(
            AccessSet::new(vec![stale], vec![wa(&key, b"v3")], Vec::new()),
            catalog(),
        );
        let id = *h.id();
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
        assert_eq!(h.id(), &id);
        assert_eq!(directory_holders(&tctx, &test_collection()).await, vec![id]);

        let fresh = do_read(&tctx, &key).await;
        tm.reset_with_collections(
            &mut h,
            AccessSet::new(vec![fresh], vec![wa(&key, b"v3")], Vec::new()),
            catalog(),
        );
        assert_eq!(
            tm.commit(&mut h).await.unwrap(),
            BodyDecision::ReturnOutcome
        );
        assert_eq!(h.id(), &id);
        assert!(
            directory_holders(&tctx, &test_collection())
                .await
                .is_empty()
        );
    }

    // A body replay keeps its key locks (ADR-024), and a younger drop waits
    // for them when it fences their node. So a body read must not wait for the
    // drop intent that the drop installed on another node: the two would wait
    // for each other, and neither wait wounds the other. The read sees the
    // collection from before the pending drop, and validation checks it
    // (ADR-118). A deep PCT sweep of
    // `shared_collection_history_holds_under_contention_and_failures` found
    // the cycle.
    #[tokio::test(start_paused = true)]
    async fn a_replayed_body_does_not_wait_for_a_pending_drop() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        assert!(
            tctx.records
                .create_record(&dropped, &CollectionRecord::new())
                .await
                .unwrap()
        );
        assert!(
            tctx.nodes
                .create_root(&dropped, &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        // The writes and the drop of the dropped collection use the instance
        // of the reads, so that its cache has the current leaf.
        let dropped_key = LogicalKey::new(dropped.clone(), b"d");
        commit_writes(&tm, vec![wa(&dropped_key, b"live")]).await;
        let key = logical_key(b"k");
        commit_writes(&tm2, vec![wa(&key, b"v1")]).await;

        // The older transaction fails validation and keeps its key lock for
        // the replay.
        let stale = do_read(&tctx, &key).await;
        commit_writes(&tm2, vec![wa(&key, b"v2")]).await;
        let mut replayed = begin_accesses(
            &tm,
            AccessSet::new(vec![stale], vec![wa(&key, b"v3")], Vec::new()),
        );
        assert_eq!(
            tm.commit(&mut replayed).await.unwrap(),
            BodyDecision::ReplayBody
        );

        // A younger drop fences the dropped collection and stays pending.
        let mut drop = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("dropped").unwrap(),
                    collection: dropped.clone(),
                    expected: Some(dropped.id()),
                    op: CollectionOp::Drop,
                }],
                missing_collection: false,
            },
        );
        let drop_id = *drop.id();
        tm.mon.begin_tx(&drop_id);
        assert!(drop.engage());
        tm.collection_commit
            .fence(&drop_id, &mut drop.collections)
            .await
            .unwrap();

        let outcome = rt::timeout(Duration::from_secs(1), read_outcome(&tctx, &dropped_key))
            .await
            .expect("a body read waited for a pending drop");
        let (value, _) = outcome.into_parts();
        assert_eq!(value.unwrap().value.as_ref(), b"live");
        let resolver = KeyResolver::new(
            TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
            KeyStateResolver::new(tctx.tmon.clone()),
            std::num::NonZeroUsize::MIN,
        );
        let page = rt::timeout(
            Duration::from_secs(1),
            resolver.scan_keys(&dropped, &ScanRange::all(), &[], None, None),
        )
        .await
        .expect("a body scan waited for a pending drop")
        .unwrap();
        assert_eq!(page.keys(), &[b"d".to_vec()]);
        assert_eq!(
            tctx.tmon.tx_status(&drop_id).await.unwrap(),
            TxCommitStatus::Pending
        );
        tm.end(&mut replayed).await.unwrap();
    }

    // A replay that needs a directory lock that its identity does not hold
    // would take it after the kept key locks. Directory waits have no deadlock
    // timeout, so that order could make a wait cycle. The replay renews its
    // identity instead, and the renewed identity takes all its locks in order.
    #[tokio::test(start_paused = true)]
    async fn a_replay_that_needs_another_directory_renews_the_identity() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let other = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        assert!(
            tctx.records
                .create_record(&other, &CollectionRecord::new())
                .await
                .unwrap()
        );
        let key = logical_key(b"k");
        commit_writes(&tm2, vec![wa(&key, b"v1")]).await;
        let stale = do_read(&tctx, &key).await;
        commit_writes(&tm2, vec![wa(&key, b"v2")]).await;

        let mut h = tm.begin(
            AccessSet::new(vec![stale], vec![wa(&key, b"v3")], Vec::new()),
            CatalogAccesses {
                reads: vec![directory_read(test_collection())],
                changes: Vec::new(),
                missing_collection: false,
            },
        );
        let first = *h.id();
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);

        let fresh = do_read(&tctx, &key).await;
        tm.reset_with_collections(
            &mut h,
            AccessSet::new(vec![fresh], vec![wa(&key, b"v3")], Vec::new()),
            CatalogAccesses {
                reads: vec![
                    directory_read(test_collection()),
                    directory_read(other.clone()),
                ],
                changes: Vec::new(),
                missing_collection: false,
            },
        );
        assert_eq!(
            tm.commit(&mut h).await.unwrap(),
            BodyDecision::ReturnOutcome
        );
        assert_ne!(h.id(), &first);
        await_tx_status(&tctx, &first, TxCommitStatus::Aborted).await;
    }

    // A locked replay keeps the key locks and the membership lock of its
    // identity. A replayed body that fits a direct commit must still use the
    // locked commit: a direct commit cannot release those locks, and the
    // committed handle would never retire its pending record.
    #[tokio::test]
    async fn a_locked_replay_never_commits_direct() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let ka = logical_key(b"k");
        let kb = logical_key(b"new");
        let kc = logical_key(b"other");
        commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
        let ra = do_read(&tctx, &ka).await;
        commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

        // The over-inline-budget create takes key locks and the membership lock.
        let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(vec![ra], vec![wa(&kb, &external)], Vec::new()),
        );
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
        let replayed = *h.id();

        // The replayed body creates another key in the same leaf.
        tm.reset(
            &mut h,
            AccessSet::new(Vec::new(), vec![wa(&kc, b"v")], Vec::new()),
        );
        assert_eq!(
            tm.commit(&mut h).await.unwrap(),
            BodyDecision::ReturnOutcome
        );
        tm.end(&mut h).await.unwrap();

        assert_eq!(*h.id(), replayed);
        assert_eq!(
            tctx.tmon.tx_status(&replayed).await.unwrap(),
            TxCommitStatus::Committed
        );
        let membership = tctx
            .nodes
            .load_leaf(
                &test_root_path(),
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap()
            .locks()
            .membership()
            .clone();
        assert!(!membership.contains(&replayed));
        for key in [b"new".as_slice(), b"other"] {
            if let Some(entry) = entry(&tctx, key).await {
                assert!(!entry.is_locked_by(&replayed));
            }
        }
    }

    #[tokio::test]
    async fn wound_renews_the_identity_before_body_replay() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");
        let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(Vec::new(), vec![wa(&keyp, &value)], Vec::new()),
        );
        let old_id = *h.id();
        assert!(h.engage());
        tctx.tmon.begin_tx(&old_id);
        tctx.tmon.preempt_tx(&old_id).await.unwrap();

        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
        assert_ne!(*h.id(), old_id);
        assert!(!h.id().older(&old_id));
        assert!(!old_id.older(h.id()));

        tm.end(&mut h).await.unwrap();
    }

    // A peer instance wounds the transaction. The replay must not wait for
    // the owner's acknowledgement: the acknowledgement CAS stays blocked until
    // the replay starts, and it lands later in the background.
    #[tokio::test(start_paused = true)]
    async fn a_wounded_transaction_replays_before_its_acknowledgement_lands() {
        let backend = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
        let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
            backend.clone(),
            1024,
            NodeSizePolicy::default(),
            true,
        )
        .await;
        let keyp = logical_key(b"k");
        let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(Vec::new(), vec![wa(&keyp, &value)], Vec::new()),
        );
        let old_id = *h.id();
        assert!(h.engage());
        tctx.tmon.begin_tx(&old_id);
        let (_peer, peer_ctx) = new_algo_from_backend(backend.clone()).await;
        peer_ctx.tmon.preempt_tx(&old_id).await.unwrap();
        let acknowledgement = Arc::new(tokio::sync::Semaphore::new(0));
        backend.set_before({
            let old_path = ObjectPath::Transaction {
                db_prefix: test_db_prefix(),
                id: old_id,
            }
            .to_string();
            let acknowledgement = acknowledgement.clone();
            move |op| {
                let blocked = matches!(op, BackendOp::WriteIf { path, .. } if *path == old_path);
                let acknowledgement = acknowledgement.clone();
                let future: HookFuture = Box::pin(async move {
                    if blocked {
                        acknowledgement.acquire_owned().await.unwrap().forget();
                    }
                    Ok(())
                });
                future
            }
        });

        let decision = tokio::time::timeout(Duration::from_secs(1), tm.commit(&mut h))
            .await
            .expect("the replay waited for the wound acknowledgement")
            .unwrap();
        assert_eq!(decision, BodyDecision::ReplayBody);
        assert_ne!(*h.id(), old_id);
        assert_eq!(
            tctx.tx_records
                .commit_status_at(&old_id, Requirement::ANY)
                .await
                .unwrap()
                .status(),
            Some(TxCommitStatus::BlindWounded)
        );

        acknowledgement.add_permits(1);
        await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
        tm.end(&mut h).await.unwrap();
    }

    // The background acknowledgement keeps the collection rollback of the
    // synchronous one: the wounded identity's prepared collection is reclaimed
    // after the abort is acknowledged.
    #[tokio::test(start_paused = true)]
    async fn a_background_wound_acknowledgement_reclaims_prepared_collections() {
        let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
            Arc::new(MemoryBackend::new()),
            1024,
            NodeSizePolicy::default(),
            true,
        )
        .await;
        let prepared = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        let mut handle = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("prepared").unwrap(),
                    collection: prepared.clone(),
                    expected: None,
                    op: CollectionOp::Create,
                }],
                missing_collection: false,
            },
        );
        tm.collection_commit
            .prepare(&mut handle.collections)
            .await
            .unwrap();
        let old_id = *handle.id();
        tm.mon.begin_tx(&old_id);
        assert!(handle.engage());
        tctx.tmon.preempt_tx(&old_id).await.unwrap();
        tctx.records
            .load_record(&prepared, Requirement::ANY)
            .await
            .expect("preparation creates the collection record");

        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            BodyDecision::ReplayBody
        );

        await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
        let mut reclaimed = false;
        for _ in 0..100 {
            let requirement = Requirement::after(tctx.timeline.currentness_barrier());
            if tctx
                .records
                .load_record(&prepared, requirement)
                .await
                .is_err()
            {
                reclaimed = true;
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(reclaimed, "the prepared collection was not reclaimed");
        tm.end(&mut handle).await.unwrap();
    }

    // ADR-106: a directory lock CAS whose fence is in doubt too can still
    // land. The pass keeps its owner operation unresolved, so the identity
    // ends pinned as wounded, and GC keeps its record.
    #[tokio::test(start_paused = true)]
    async fn an_in_doubt_directory_lock_pins_the_identity() {
        let backend = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
        let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
            backend.clone(),
            1024,
            NodeSizePolicy::default(),
            true,
        )
        .await;
        let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([4; 16]));
        let mut handle = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("created").unwrap(),
                    collection: created,
                    expected: None,
                    op: CollectionOp::Create,
                }],
                missing_collection: false,
            },
        );
        let id = *handle.id();
        backend.set_before({
            let parent = ObjectPath::CollectionRecord {
                collection: test_collection(),
            }
            .to_string();
            move |op| {
                let refused = matches!(op, BackendOp::WriteIf { path, .. } if *path == parent);
                let future: HookFuture = Box::pin(async move {
                    if refused {
                        Err(glassdb_backend::BackendError::Unavailable("refused".into()))
                    } else {
                        Ok(())
                    }
                });
                future
            }
        });

        let committed = tm.commit(&mut handle).await;
        assert!(
            matches!(committed, Err(TransError::MutationInDoubt(_))),
            "{committed:?}"
        );
        backend.clear_before();
        let _ = tm.end(&mut handle).await;

        await_tx_status(&tctx, &id, TxCommitStatus::Wounded).await;
    }

    // The background acknowledgement also clears the drop intents and the
    // topology freeze that the wounded identity installed.
    #[tokio::test(start_paused = true)]
    async fn a_background_wound_acknowledgement_clears_drop_intents() {
        let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
            Arc::new(MemoryBackend::new()),
            1024,
            NodeSizePolicy::default(),
            true,
        )
        .await;
        let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
        assert!(
            tctx.records
                .create_record(&dropped, &CollectionRecord::new())
                .await
                .unwrap()
        );
        assert!(
            tctx.nodes
                .create_root(&dropped, &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        let mut handle = tm.begin(
            AccessSet::default(),
            CatalogAccesses {
                reads: Vec::new(),
                changes: vec![CollectionChange {
                    parent: test_collection(),
                    name: CollectionName::new("dropped").unwrap(),
                    collection: dropped.clone(),
                    expected: Some(dropped.id()),
                    op: CollectionOp::Drop,
                }],
                missing_collection: false,
            },
        );
        let old_id = *handle.id();
        tm.mon.begin_tx(&old_id);
        assert!(handle.engage());
        tm.collection_commit
            .fence(&old_id, &mut handle.collections)
            .await
            .unwrap();
        tctx.tmon.preempt_tx(&old_id).await.unwrap();

        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            BodyDecision::ReplayBody
        );

        await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
        let mut cleared = false;
        for _ in 0..100 {
            let requirement = Requirement::after(tctx.timeline.currentness_barrier());
            let (root, _) = tctx.nodes.load_root(&dropped, requirement).await.unwrap();
            let (record, _) = tctx
                .records
                .load_record(&dropped, requirement)
                .await
                .unwrap();
            if root.locks().drop_intent().is_none() && record.topology_freeze().is_none() {
                cleared = true;
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(cleared, "the drop intent or the topology freeze remained");
        tm.end(&mut handle).await.unwrap();
    }

    async fn await_tx_status(tctx: &Tctx, id: &TxId, expected: TxCommitStatus) {
        let mut status = None;
        for _ in 0..100 {
            let requirement = Requirement::after(tctx.timeline.currentness_barrier());
            status = tctx
                .tx_records
                .commit_status_at(id, requirement)
                .await
                .unwrap()
                .status();
            if status == Some(expected) {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("transaction {id} stayed {status:?}, expected {expected:?}");
    }

    // ADR-065: a timed-out parallel acquisition asks its owner to make the old
    // identity durably abort-side before it renews for serial acquisition.
    #[tokio::test(start_paused = true)]
    async fn deadlock_timeout_renews_before_serial_acquisition() {
        use crate::tlocker::LockOutcome;
        use std::time::Duration;
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");

        // An older holder takes the key's write lock and does not finalize.
        let holder = TxId::with_priority(0, b"holder");
        tctx.tmon.begin_tx(&holder);
        let held = tctx
            .locker
            .keys()
            .lock_at(
                &holder,
                &AccessSet::new(Vec::new(), vec![wa(&keyp, b"h")], Vec::new()),
                false,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(
            matches!(held, LockOutcome::Locked(_)),
            "older holder should acquire its lock"
        );

        // A younger transaction wants the same key; it cannot wound the holder.
        // Drive its commit concurrently so we can observe it parked waiting.
        let mut h = begin_accesses(
            &tm,
            AccessSet::new(Vec::new(), vec![wa(&keyp, b"a")], Vec::new()),
        );
        let id_before = *h.id();
        let tm2 = tm.clone();
        let committing = tokio::spawn(async move {
            let res = tm2.commit(&mut h).await;
            (h, res)
        });

        // The parallel wait times out. The algorithm retires the old identity
        // and continues under a renewed identity with serial acquisition.
        rt::sleep(MAX_DEADLOCK_TIMEOUT + Duration::from_secs(1)).await;
        assert!(!committing.is_finished());

        let old_status = tctx
            .tx_records
            .commit_status_at(&id_before, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(old_status.status(), Some(TxCommitStatus::Wounded));

        // The replacement commits after the older holder becomes abort-side.
        tctx.tmon.abort_owned_tx(&holder).await.unwrap();
        let (mut h, res) = committing.await.unwrap();
        assert_eq!(
            res.expect("renewed identity commits once the holder releases"),
            BodyDecision::ReturnOutcome
        );
        let renewed_id = *h.id();
        assert_ne!(renewed_id, id_before);
        assert!(!renewed_id.older(&id_before));
        assert!(!id_before.older(&renewed_id));
        assert_eq!(*h.id(), renewed_id);
        tm.end(&mut h).await.unwrap();
    }

    // A database can contain an unsafe singleton written by an older database instance or
    // admitted under a former policy. While a transaction holds a lock on it, the
    // singleton can still get smaller, so a create next to it waits for capacity. If
    // capacity remains unavailable while the restructurer cannot relieve it, lock
    // acquisition must report the bounded wait instead of retrying forever.
    #[tokio::test(start_paused = true)]
    async fn leaf_capacity_retry_episode_is_bounded() {
        let policy = NodeSizePolicy::builder()
            .node_soft_max_bytes(384)
            .node_max_bytes(512)
            .split_headroom_bytes(128)
            .build()
            .unwrap();
        let (tm, tctx) = new_algo_with_policy(policy).await;

        let mut low = 0;
        let mut high = policy.content_limit() + 1;
        while low + 1 < high {
            let middle = low + (high - low) / 2;
            if policy.key_fits(&vec![b'a'; middle]) {
                low = middle;
            } else {
                high = middle;
            }
        }
        let first = vec![b'a'; low];
        let second = vec![b'z'; low];
        assert!(policy.key_fits(&first));
        assert!(policy.key_fits(&second));

        let writer = TxId::with_priority(1, b"old");
        let creator = TxId::with_priority(2, b"new");
        let mut create_entry = LeafEntry::new(second.clone());
        create_entry.replace_create_lock(creator);
        // The holder never ends, so the lock stays for the whole test.
        let unsafe_entry = |value_len| {
            let mut entry = LeafEntry::new(first.clone()).with_current(CurrentState::Inline {
                writer,
                value: Arc::from(vec![b'v'; value_len]),
            });
            entry.replace_write_lock(TxId::with_priority(1, b"holder"));
            entry
        };
        // The value is the shortest one with which the accepted second key
        // gets LeafFull.
        let value_len = (0..)
            .find(|&len| {
                Node::leaf(LeafBody::from_entries([
                    unsafe_entry(len),
                    create_entry.clone(),
                ]))
                .content_encoded_len()
                    > policy.content_limit()
            })
            .unwrap();
        let unsafe_entry = unsafe_entry(value_len);
        assert!(!policy.entry_fits_split_budget(&unsafe_entry));
        assert!(
            Node::leaf(LeafBody::from_entries([unsafe_entry.clone()])).encoded_len()
                <= policy.node_max_bytes(),
            "the grandfathered singleton itself must remain storable"
        );

        let path = test_root_path();
        let loaded = tctx
            .nodes
            .load_leaf(
                &path,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::from_entries([unsafe_entry]));
        assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());

        let key = logical_key(&second);
        let mut handle = begin_accesses(
            &tm,
            AccessSet::new(Vec::new(), vec![wa(&key, b"value")], Vec::new()),
        );
        let started = rt::Instant::now();
        let error = tokio::time::timeout(
            MAX_LEAF_FULL_WAIT + Duration::from_secs(10),
            tm.commit(&mut handle),
        )
        .await
        .expect("the unchanged full leaf must produce a final result")
        .unwrap_err();
        assert!(
            started.elapsed() >= MAX_LEAF_FULL_WAIT,
            "the error must come after the bounded wait"
        );
        assert!(
            matches!(error, TransError::Other { .. }),
            "expected a stalled-capacity error, got {error:?}"
        );
        tm.end(&mut handle).await.unwrap();
    }

    #[tokio::test]
    async fn a_key_that_no_node_can_hold_is_rejected_before_any_write() {
        let policy = NodeSizePolicy::builder()
            .node_soft_max_bytes(384)
            .node_max_bytes(512)
            .split_headroom_bytes(128)
            .build()
            .unwrap();
        let (tm, tctx) = new_algo_with_policy(policy).await;
        let oversized = vec![b'a'; policy.content_limit()];
        assert!(!policy.key_fits(&oversized));

        let mut handle = begin_accesses(
            &tm,
            AccessSet::new(
                Vec::new(),
                vec![wa(&logical_key(&oversized), b"value")],
                Vec::new(),
            ),
        );
        let error = tm.commit(&mut handle).await.unwrap_err();
        assert!(
            matches!(error, TransError::InvalidInput(_)),
            "expected InvalidInput, got {error:?}"
        );
        let id = *handle.id();
        tm.end(&mut handle).await.unwrap();
        assert!(entry(&tctx, &oversized).await.is_none());
        // The key is rejected before the transaction writes anything.
        let record = tctx
            .tx_records
            .commit_status_at(&id, Requirement::ANY)
            .await
            .unwrap();
        assert!(
            record.observation.is_absent(),
            "the rejected transaction wrote its record"
        );
    }

    /// Controls a hook that makes a bounded number of leaf CASes miss.
    struct FlakyCas {
        path: String,
        armed: std::sync::atomic::AtomicBool,
        remaining: std::sync::atomic::AtomicUsize,
        attempts: std::sync::Mutex<Vec<rt::Instant>>,
    }

    impl FlakyCas {
        fn wrap(
            inner: Arc<dyn Backend>,
            path: String,
            budget: usize,
        ) -> (Arc<HookBackend>, Arc<Self>) {
            let flaky = Arc::new(Self {
                path,
                armed: std::sync::atomic::AtomicBool::new(false),
                remaining: std::sync::atomic::AtomicUsize::new(budget),
                attempts: std::sync::Mutex::new(Vec::new()),
            });
            let backend = HookBackend::new(inner);
            backend.set_before({
                let flaky = flaky.clone();
                move |op| {
                    use std::sync::atomic::Ordering::SeqCst;
                    let targeted = match op {
                        BackendOp::WriteIf { path, value, .. } if path == &flaky.path => {
                            Node::decode(value)
                                .ok()
                                .and_then(|node| node.as_leaf().cloned())
                                .is_some_and(|leaf| {
                                    leaf.entries().any(|entry| !entry.lock_holders().is_empty())
                                })
                        }
                        _ => false,
                    };
                    let armed = targeted && flaky.armed.load(SeqCst);
                    if armed {
                        flaky.attempts.lock().unwrap().push(rt::Instant::now());
                    }
                    let fail = armed
                        && flaky
                            .remaining
                            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                            .is_ok();
                    let result = if fail {
                        Err(glassdb_backend::BackendError::Precondition)
                    } else {
                        Ok(())
                    };
                    let future: HookFuture = Box::pin(async move { result });
                    future
                }
            });
            (backend, flaky)
        }

        fn arm(&self) {
            self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn remaining(&self) -> usize {
            self.remaining.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn attempts(&self) -> Vec<rt::Instant> {
            self.attempts.lock().unwrap().clone()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn invalidated_read_replay_reports_an_earlier_internal_renewal() {
        let (backend, flaky) = FlakyCas::wrap(
            Arc::new(MemoryBackend::new()),
            test_root_path().to_string(),
            SERIAL_FALLBACK_AFTER * crate::leaf_coord::CAS_RETRIES,
        );
        let (algo, context) = new_algo_from_backend(backend).await;
        let key = logical_key(b"key");
        let external = vec![1; InlinePolicy::default().max_value_bytes + 1];
        commit_writes(&algo, vec![wa(&key, &external)]).await;
        let stale = do_read(&context, &key).await;
        commit_writes(&algo, vec![wa(&key, b"changed")]).await;
        flaky.arm();
        let mut handle = begin_accesses(
            &algo,
            AccessSet::new(vec![stale], vec![wa(&key, &external)], Vec::new()),
        );
        let old_id = *handle.id();
        assert_eq!(
            algo.commit(&mut handle).await.unwrap(),
            BodyDecision::ReplayBody,
        );
        assert_ne!(handle.id(), &old_id);
        assert_eq!(flaky.remaining(), 0);
        algo.end(&mut handle).await.unwrap();
    }

    // ADR-065: sustained completed parallel conflicts renew once before sorted
    // serial acquisition. They do not replay the transaction body.
    //
    // Direct publication is disabled explicitly so this test genuinely
    // exercises locked commit's renewed serial-fallback behaviour.
    #[tokio::test(start_paused = true)]
    async fn cas_contention_renews_before_serial_acquisition() {
        let retry = RetrySchedule {
            initial_interval: Duration::from_millis(10),
            max_interval: Duration::from_millis(20),
        };
        const ACQUISITION_RETRIES: usize = 8;
        let failures = ACQUISITION_RETRIES * crate::leaf_coord::CAS_RETRIES;
        let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let (backend, flaky) = FlakyCas::wrap(mem, test_root_path().to_string(), failures);
        Engine::prepare_permanent_collection(backend.as_ref(), TEST_DB)
            .await
            .unwrap();
        let mut config = EngineConfig::default();
        config.set_cache_size(1024);
        config.set_retry_timing(crate::retry_timing::RetryTiming::uniform(retry));
        config.set_inline_policy(InlinePolicy::none());
        let status_backend = backend.clone();
        let engine = Engine::open(
            TEST_DB,
            DatabaseId::from_bytes([7; 16]),
            Arc::new(StatsBackend::new(backend)),
            config,
        )
        .await
        .unwrap();
        let keyp = logical_key(b"k");
        let keyp2 = logical_key(b"k2");

        // Seed the keys over a clean connection so their nodes exist (the lock
        // CAS is then a `write_if`, the thing we fault).
        let mut seed = engine.begin_transaction(
            AccessSet::new(
                Vec::new(),
                vec![wa(&keyp, b"v1"), wa(&keyp2, b"v1")],
                Vec::new(),
            ),
            CatalogAccesses::default(),
        );
        engine.commit(&mut seed).await.unwrap();
        engine.end(&mut seed).await.unwrap();

        flaky.arm();
        let mut h = engine.begin_transaction(
            AccessSet::new(
                Vec::new(),
                vec![wa(&keyp, b"v2"), wa(&keyp2, b"v2")],
                Vec::new(),
            ),
            CatalogAccesses::default(),
        );
        let id_before = *h.id();
        let outcome = engine
            .commit(&mut h)
            .await
            .expect("serial fallback commits after contention clears");
        assert_eq!(outcome, BodyDecision::ReturnOutcome);
        assert_ne!(*h.id(), id_before);
        let status_objects = CachedStore::new(status_backend.clone(), 1024, Timeline::new(), None);
        let status_records = TxRecordStore::new(status_objects.clone(), test_db_prefix());
        let old_status = status_records
            .commit_status_at(&id_before, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(old_status.status(), Some(TxCommitStatus::Aborted));
        engine.end(&mut h).await.unwrap();

        // The whole budget was consumed, so the transaction did exhaust the
        // serial CAS budget (the `Conflict` path), not merely time out in
        // parallel acquisition.
        assert_eq!(flaky.remaining(), 0, "expected sustained CAS contention");
        let attempts = flaky.attempts();
        assert!(attempts.len() > failures);
        let acquisition_gaps: Vec<_> = (1..=ACQUISITION_RETRIES)
            .map(|round| {
                let next = round * crate::leaf_coord::CAS_RETRIES;
                attempts[next].duration_since(attempts[next - 1])
            })
            .collect();
        assert!(
            acquisition_gaps[0] >= Duration::from_millis(5)
                && acquisition_gaps[0] <= Duration::from_millis(16),
            "configured initial acquisition delay was {:?}",
            acquisition_gaps[0]
        );
        for delay in &acquisition_gaps[ACQUISITION_RETRIES - 2..] {
            assert!(
                *delay >= Duration::from_millis(10) && *delay <= Duration::from_millis(31),
                "configured capped acquisition delay was {delay:?}"
            );
        }
        // It still committed: the nodes point at our writer with no live lock.
        // An engine with an empty cache reads them from the backend.
        let observer = Engine::open(
            TEST_DB,
            DatabaseId::from_bytes([8; 16]),
            Arc::new(StatsBackend::new(status_backend)),
            EngineConfig::default(),
        )
        .await
        .unwrap();
        for key in [&keyp, &keyp2] {
            let read = observer.body_reader(None).read(key).await.unwrap();
            assert_eq!(read.value.unwrap().value.as_ref(), b"v2");
        }
        observer.shutdown().await;
        engine.shutdown().await;
        status_objects.shutdown().await;
    }

    // Builds an algo whose backend records every operation, so tests can prove
    // whether direct commit or locked commit ran by counting the CAS writes it issued.
    pub(super) async fn new_recording_algo() -> (Algo, Tctx, OpLog) {
        let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let rec = Arc::new(RecordingBackend::new(mem));
        let log = rec.log();
        let (tm, tctx) = new_algo_from_backend(rec).await;
        (tm, tctx, log)
    }

    // CAS-write counts by object kind, the fingerprint of direct commit vs locked commit: a
    // Direct commit (ADR-051) issues one leaf write and no transaction record at
    // all; locked commit issues one transaction-record write and two leaf writes (the
    // lock CAS then the write-back CAS that publishes the current state — run
    // synchronously here because tests build the algo with no background
    // executor). Node-level
    // locks are included in those writes rather than adding another CAS (ADR-032).
    #[derive(Debug, Default)]
    pub(super) struct WriteCounts {
        // Writes to a leaf coordination object (ADR-031): a standalone node
        // `/_n/` or the tree root `/_r`, which holds the small collection's
        // single leaf entries. Key-lock and write-back CAS both land here and
        // cannot be told apart by path alone.
        pub(super) leaf: usize,
        pub(super) tx: usize,
    }

    pub(super) fn write_counts(log: &OpLog) -> WriteCounts {
        let mut c = WriteCounts::default();
        for o in log.lock().unwrap().iter() {
            if o.op != "write_if" && o.op != "write_if_not_exists" {
                continue;
            }
            if let Ok(path) = ObjectPath::try_from(o.path.as_str()) {
                match path {
                    ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. } => c.leaf += 1,
                    ObjectPath::Transaction { .. } => c.tx += 1,
                    _ => {}
                }
            }
        }
        c
    }

    // Transaction nodes use two symbols from the same alphabet as path type
    // markers. In particular, a transaction can live under `/_t/_/n/`; path
    // substring checks would mistake its object create for a standalone-node
    // write and make commit-path counts depend on random transaction entropy.
    #[test]
    fn write_counts_parses_transaction_prefix_named_like_node() {
        let id = TxId::with_priority(0, &[0x97, 0x30]);
        let path = ObjectPath::Transaction {
            db_prefix: test_db_prefix(),
            id,
        }
        .to_string();
        assert!(path.contains("/_t/_/n/"), "test id mapped to {path:?}");
        let log = Arc::new(std::sync::Mutex::new(vec![OpRecord {
            op: "write_if_not_exists",
            path,
            args: Vec::new(),
        }]));

        let counts = write_counts(&log);
        assert_eq!(counts.leaf, 0);
        assert_eq!(counts.tx, 1);
    }

    // Backend reads against leaf objects: `read` is a cold full read (cache
    // miss), `read_if_modified` a revalidation of a cached copy.
    pub(super) fn leaf_reads(log: &OpLog) -> (usize, usize) {
        let (mut full, mut revalidate) = (0, 0);
        for o in log.lock().unwrap().iter() {
            if !matches!(
                ObjectPath::try_from(o.path.as_str()),
                Ok(ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. })
            ) {
                continue;
            }
            if o.op == "read" {
                full += 1;
            } else if o.op == "read_if_modified" {
                revalidate += 1;
            }
        }
        (full, revalidate)
    }

    // A recording algo with a cache large enough that nothing is evicted, so a
    // warm-cache op count is deterministic across executors.
    pub(super) async fn new_recording_algo_big_cache() -> (Algo, Tctx, OpLog) {
        let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let rec = Arc::new(RecordingBackend::new(mem));
        let log = rec.log();
        let (tm, tctx) = new_algo_from_backend_with_cache(rec, 1 << 20).await;
        (tm, tctx, log)
    }

    #[tokio::test]
    async fn locked_rw_commit_reuses_cached_leaf() {
        let (tm, tctx, log) = new_recording_algo_big_cache().await;
        let key = logical_key(b"key");
        commit_writes(&tm, vec![wa(&key, b"initial")]).await;
        let read = do_read(&tctx, &key).await;
        // This value requires locked commit, including lock acquisition,
        // post-lock validation, and write-back.
        let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
        let mut handle = begin_accesses(
            &tm,
            AccessSet::new(vec![read], vec![wa(&key, &value)], Vec::new()),
        );

        log.lock().unwrap().clear();
        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            BodyDecision::ReturnOutcome
        );
        tm.end(&mut handle).await.unwrap();
        let writes = write_counts(&log);
        assert_eq!(writes.leaf, 2);
        assert_eq!(writes.tx, 1);
        assert_eq!(leaf_reads(&log), (0, 0));
        let (actual, _) = read_outcome(&tctx, &key).await.into_parts();
        assert_eq!(actual.unwrap().value.as_ref(), value);
    }

    #[tokio::test]
    async fn readonly_validates() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");

        commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
        let r = do_read(&tctx, &keyp).await;

        let mut h = begin_accesses(&tm, AccessSet::new(vec![r], Vec::new(), Vec::new()));
        tm.commit(&mut h).await.unwrap();
        tm.end(&mut h).await.unwrap();
    }

    #[tokio::test]
    async fn opaque_point_read_evidence_tracks_validation() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");
        commit_writes(&tm, vec![wa(&keyp, b"v1")]).await;

        let outcome = read_outcome(&tctx, &keyp).await;
        let (_, evidence) = outcome.into_parts();
        let accesses = AccessSet::new(
            vec![ReadAccess::new(keyp.clone(), evidence)],
            Vec::new(),
            Vec::new(),
        );

        let barrier = tctx.timeline.currentness_barrier();
        assert!(
            tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap(),
            "opaque evidence accepts its current value"
        );

        let (peer, _peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
        commit_writes(&peer, vec![wa(&keyp, b"v2")]).await;
        let barrier = tctx.timeline.currentness_barrier();
        assert!(
            !tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap(),
            "opaque evidence rejects a superseded value"
        );
    }

    #[tokio::test]
    async fn unmarked_absence_validates_representation_churn_but_not_membership_aba() {
        let (tm, tctx) = new_algo().await;
        let key = logical_key(b"missing");
        let read = do_read(&tctx, &key).await;
        assert!(read.validates(None, 0));
        assert!(!read.validates(None, 1));
        let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());

        let barrier = tctx.timeline.currentness_barrier();
        let loaded = tctx
            .nodes
            .load_leaf(&test_root_path(), Requirement::ANY)
            .await
            .unwrap();
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::from_entries([LeafEntry::new(b"other")
            .with_current(CurrentState::Tombstone {
                writer: TxId::with_priority(1, b"representation"),
            })]));
        assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
        assert!(
            tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap(),
            "representing an unrelated absence does not change membership"
        );

        let barrier = tctx.timeline.currentness_barrier();
        let loaded = tctx
            .nodes
            .load_leaf(&test_root_path(), Requirement::ANY)
            .await
            .unwrap();
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::new());
        let mut locks = edit.locks().clone();
        locks.advance_membership_generation();
        locks.advance_membership_generation();
        edit.set_locks(locks);
        assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
        assert!(
            !tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap(),
            "create-delete-reclaim returning to unmarked absence changes its generation"
        );
    }

    #[tokio::test]
    async fn tombstone_read_is_invalidated_when_its_exact_marker_is_reclaimed() {
        let (tm, tctx) = new_algo().await;
        let key = logical_key(b"deleted");
        let writer = TxId::with_priority(1, b"deleter");
        let loaded = tctx
            .nodes
            .load_leaf(&test_root_path(), Requirement::ANY)
            .await
            .unwrap();
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::from_entries([
            LeafEntry::new(b"deleted").with_current(CurrentState::Tombstone { writer })
        ]));
        assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());

        let read = do_read(&tctx, &key).await;
        assert!(read.validates(Some(&writer), 0));
        assert!(read.validates(Some(&writer), 1));
        let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());
        let barrier = tctx.timeline.currentness_barrier();

        let external_timeline = Timeline::new();
        let external = NodeStore::new(
            CachedStore::new(
                tctx.backend.clone(),
                1 << 20,
                external_timeline.clone(),
                None,
            ),
            std::num::NonZeroUsize::MIN,
        );
        let loaded = external
            .load_leaf(
                &test_root_path(),
                Requirement::after(external_timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::new());
        assert!(external.commit_leaf(edit).await.unwrap().is_applied());

        assert!(
            !tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn readonly_replay_locks_its_complete_point_read_set() {
        let (tm, tctx) = new_algo().await;
        let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
        let ka = logical_key(b"a");
        let kb = logical_key(b"b");

        commit_writes(&tm2, vec![wa(&ka, b"a1"), wa(&kb, b"b1")]).await;
        let ra = do_read(&tctx, &ka).await;
        let rb = do_read(&tctx, &kb).await;
        commit_writes(&tm2, vec![wa(&ka, b"a2")]).await;

        // Each failed optimistic validation leaves no lock. Only the last one
        // of the bound escalates the replays to locked validation.
        let mut h = begin_accesses(&tm, AccessSet::default());
        for failures in 1..=LOCKED_READS_AFTER {
            tm.reset(
                &mut h,
                AccessSet::new(vec![ra.clone(), rb.clone()], Vec::new(), Vec::new()),
            );
            assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
            assert_eq!(h.should_lock_reads(), failures == LOCKED_READS_AFTER);
            for key in [b"a".as_slice(), b"b"] {
                assert_eq!(
                    entry(&tctx, key).await.unwrap().lock_type(),
                    LockType::None,
                    "failed optimistic validation must not lock"
                );
            }
        }

        // The replay re-reads, then its locked validation acquires locks for the
        // complete fresh read set before deciding whether it can commit.
        let ra = do_read(&tctx, &ka).await;
        let rb = do_read(&tctx, &kb).await;
        tm.reset(&mut h, AccessSet::new(vec![ra, rb], Vec::new(), Vec::new()));
        tm.commit(&mut h).await.unwrap();
        let record = tctx
            .tx_records
            .get_at(h.id(), Requirement::ANY)
            .await
            .unwrap();
        let record = record.value().unwrap();
        for key in [ka, kb] {
            assert!(record.locks.contains(&TxLock::Key {
                key,
                typ: LockType::Read,
            }));
        }
    }

    #[tokio::test]
    async fn readonly_after_delete_not_found() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");

        commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
        let deleted_by = *commit_writes(&tm, vec![wdel(&keyp)]).await.id();

        // A read now resolves to not-found.
        let r = do_read(&tctx, &keyp).await;
        assert!(r.validates(Some(&deleted_by), 0));
        let mut h = begin_accesses(&tm, AccessSet::new(vec![r], Vec::new(), Vec::new()));
        tm.commit(&mut h).await.unwrap();
    }

    #[tokio::test]
    async fn delete_round_trips() {
        let (tm, tctx) = new_algo().await;
        let keyp = logical_key(b"k");

        commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
        let r = do_read(&tctx, &keyp).await;
        let mut h = begin_accesses(&tm, AccessSet::new(vec![r], vec![wdel(&keyp)], Vec::new()));
        tm.commit(&mut h).await.unwrap();
        tm.end(&mut h).await.unwrap();

        let e = entry(&tctx, b"k").await.unwrap();
        assert!(e.current.is_tombstone());
        let r = do_read(&tctx, &keyp).await;
        assert!(r.validates(Some(h.id()), 0));
    }

    #[tokio::test]
    async fn multi_key_commit() {
        let (tm, tctx) = new_algo().await;
        let k1 = logical_key(b"k1");
        let k2 = logical_key(b"k2");

        let mut h = begin_accesses(
            &tm,
            AccessSet::new(Vec::new(), vec![wa(&k1, b"v1"), wa(&k2, b"v2")], Vec::new()),
        );
        tm.commit(&mut h).await.unwrap();
        tm.end(&mut h).await.unwrap();

        assert!(entry(&tctx, b"k1").await.unwrap().exists());
        assert!(entry(&tctx, b"k2").await.unwrap().exists());
    }

    // Installs live committed current states for `keys` directly in the collection's
    // root leaf `_r` (no lock holders or pending write-back), giving scan tests a
    // stable membership baseline.
    async fn seed_live_keys(tctx: &Tctx, keys: &[&[u8]]) {
        let path = test_root_path();
        let loaded = tctx
            .nodes
            .load_leaf(
                &path,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut entries: std::collections::BTreeMap<Vec<u8>, LeafEntry> = loaded
            .entries()
            .entries()
            .cloned()
            .map(|e| (e.key.clone(), e))
            .collect();
        for (i, k) in keys.iter().enumerate() {
            let w = TxId::with_priority((i as u64) + 1, b"seed");
            entries.insert(
                k.to_vec(),
                LeafEntry::new(*k).with_current(CurrentState::External { writer: w }),
            );
        }
        let leaf = LeafBody::from_entries(entries.into_values());
        let mut edit = loaded.into_edit();
        edit.set_entries(leaf);
        assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
    }

    // Builds a read-only listing transaction's [`AccessSet`] from a fresh scan of the
    // test collection, returning the scan's live keys alongside so a test can
    // assert on the snapshot and later re-validate the same coverage.
    async fn scan_accesses_for_range(
        tctx: &Tctx,
        range: ScanRange,
        writes: Vec<WriteAccess>,
    ) -> (AccessSet, Vec<Vec<u8>>) {
        let resolver = KeyResolver::new(
            TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
            KeyStateResolver::new(tctx.tmon.clone()),
            std::num::NonZeroUsize::MIN,
        );
        let scan = resolver
            .scan_keys(&test_collection(), &range, &[], None, None)
            .await
            .unwrap();
        let keys = scan.keys().to_vec();
        let access = scan.into_access(test_collection(), range, Vec::new());
        let accesses = AccessSet::new(Vec::new(), writes, vec![access]);
        (accesses, keys)
    }

    async fn scan_accesses(tctx: &Tctx) -> (AccessSet, Vec<Vec<u8>>) {
        scan_accesses_for_range(tctx, ScanRange::all(), Vec::new()).await
    }

    #[tokio::test]
    async fn opaque_scan_evidence_tracks_validation() {
        let (tm, tctx) = new_algo().await;
        seed_live_keys(&tctx, &[b"a", b"c"]).await;

        let range = ScanRange::all();
        let resolver = KeyResolver::new(
            TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
            KeyStateResolver::new(tctx.tmon.clone()),
            std::num::NonZeroUsize::MIN,
        );
        let result = resolver
            .scan_keys(&test_collection(), &range, &[], None, None)
            .await
            .unwrap();
        let accesses = AccessSet::new(
            Vec::new(),
            Vec::new(),
            vec![result.into_access(test_collection(), range, Vec::new())],
        );

        let barrier = tctx.timeline.currentness_barrier();
        assert!(
            tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap(),
            "opaque evidence accepts its current membership"
        );

        commit_writes(&tm, vec![wa(&logical_key(b"b"), b"1")]).await;
        let barrier = tctx.timeline.currentness_barrier();
        assert!(
            !tm.validator
                .validate(&accesses, ValidationContext::Optimistic, barrier)
                .await
                .unwrap(),
            "opaque evidence rejects a changed membership"
        );
    }

    // ADR-031 phantom prevention: a listing whose covered leaves are unchanged
    // commits, but one whose leaf a concurrent create mutated (bumping the leaf
    // generation) fails validation and must replay the body — so the create can never appear
    // as a phantom inside an already-validated snapshot.
    #[tokio::test]
    async fn scan_detects_racing_create() {
        let (tm, tctx) = new_algo().await;
        seed_live_keys(&tctx, &[b"a", b"c"]).await;

        let (accesses, keys) = scan_accesses(&tctx).await;
        assert_eq!(keys, vec![b"a".to_vec(), b"c".to_vec()]);

        // No concurrent change: the listing validates and commits.
        tctx.locker.stats_and_reset();
        let mut h = begin_accesses(&tm, accesses.clone());
        tm.commit(&mut h).await.unwrap();
        tm.end(&mut h).await.unwrap();
        assert_eq!(tctx.locker.stats_and_reset().calls, 0);

        // A create between the scan and (re-)validation bumps the covered leaf.
        commit_writes(&tm, vec![wa(&logical_key(b"b"), b"1")]).await;

        let mut stale = begin_accesses(&tm, AccessSet::default());
        for failures in 1..=LOCKED_READS_AFTER {
            tm.reset(&mut stale, accesses.clone());
            assert_eq!(
                tm.commit(&mut stale).await.unwrap(),
                BodyDecision::ReplayBody
            );
            assert_eq!(
                stale.should_lock_reads(),
                failures == LOCKED_READS_AFTER,
                "scan body replays escalate to read locks at the bound"
            );
        }

        // The body replay computes a fresh page, then commits through locked commit.
        let (fresh, keys) = scan_accesses(&tctx).await;
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        tm.reset(&mut stale, fresh);
        tctx.locker.stats_and_reset();
        tm.commit(&mut stale).await.unwrap();
        assert!(tctx.locker.stats_and_reset().calls >= 1);
        let record = tctx
            .tx_records
            .get_at(stale.id(), Requirement::ANY)
            .await
            .unwrap();
        let record = record.value().unwrap();
        assert!(record.locks.iter().any(|lock| matches!(
            lock,
            TxLock::Membership {
                typ: LockType::Read,
                ..
            }
        )));
        tm.end(&mut stale).await.unwrap();
    }

    #[tokio::test]
    async fn scan_rechecks_pending_membership_holder_that_commits() {
        let (tm, tctx) = new_algo().await;
        let key_path = logical_key(b"new");
        let holder = TxId::with_priority(1, b"holder");
        tctx.tmon.begin_tx(&holder);
        let holder_data = AccessSet::new(Vec::new(), vec![wa(&key_path, b"value")], Vec::new());
        let locked = match tctx
            .locker
            .keys()
            .lock_at(
                &holder,
                &holder_data,
                false,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap()
        {
            LockOutcome::Locked(locked) => locked,
            LockOutcome::Conflict => panic!("holder lock conflicted"),
            LockOutcome::LeafFull => panic!("holder leaf unexpectedly full"),
            LockOutcome::InDoubt => panic!("holder lock unexpectedly in doubt"),
        };

        // The scan observes the pending create as absent and records its
        // membership holder as a status dependency.
        let (scan, keys) = scan_accesses(&tctx).await;
        assert!(keys.is_empty());

        // Commit only the transaction record: membership_generation is unchanged
        // until write-back, so the dependency is what must reject validation.
        let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
        record.locks = locked.locked_paths();
        record.writes.push(TxWrite {
            key: key_path,
            value: Arc::from(b"value".as_slice()),
            deleted: false,
        });
        tctx.tmon.commit_tx(record).await.unwrap();

        let mut stale = begin_accesses(&tm, scan);
        assert_eq!(
            tm.commit(&mut stale).await.unwrap(),
            BodyDecision::ReplayBody
        );
    }

    #[tokio::test]
    async fn scan_with_write_records_predicate_locks() {
        let (tm, tctx) = new_algo().await;
        let key_path = logical_key(b"a");
        seed_live_keys(&tctx, &[b"a"]).await;
        let (accesses, _) =
            scan_accesses_for_range(&tctx, ScanRange::all(), vec![wa(&key_path, b"updated")]).await;

        let mut handle = begin_accesses(&tm, accesses);
        tm.commit(&mut handle).await.unwrap();
        let record = tctx
            .tx_records
            .get_at(handle.id(), Requirement::ANY)
            .await
            .unwrap();
        let record = record.value().unwrap();
        assert!(record.locks.contains(&TxLock::Key {
            key: key_path,
            typ: LockType::Write,
        }));
        let leaf = LeafRef::root(test_collection());
        assert!(record.locks.contains(&TxLock::Membership {
            leaf,
            typ: LockType::Read,
        }));
    }

    #[tokio::test]
    async fn limited_scan_retry_expands_its_locked_frontier() {
        let (tm, tctx) = new_algo().await;
        seed_live_keys(&tctx, &[b"a", b"b", b"m", b"z"]).await;
        split_root_in_place(&tctx).await;

        let range = ScanRange {
            start: Vec::new(),
            start_exclusive: false,
            end: None,
            limit: Some(2),
        };
        let (stale, keys) = scan_accesses_for_range(
            &tctx,
            range.clone(),
            vec![wa(&logical_key(b"a"), b"updated")],
        )
        .await;
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(stale.range_scans()[0].frontier(), Some(b"b".as_slice()));

        // Removing the old frontier means the refreshed two-key page reaches
        // into S1. The first locked validation only owns S0 and must retry.
        commit_writes(&tm, vec![wdel(&logical_key(b"b"))]).await;
        let mut handle = begin_accesses(&tm, stale);
        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            BodyDecision::ReplayBody
        );

        // The body replays while S0 stays locked. Its new frontier is `m`, so
        // the next validation adds S1 before committing.
        let (fresh, keys) =
            scan_accesses_for_range(&tctx, range, vec![wa(&logical_key(b"a"), b"updated")]).await;
        assert_eq!(keys, vec![b"a".to_vec(), b"m".to_vec()]);
        assert_eq!(fresh.range_scans()[0].frontier(), Some(b"m".as_slice()));
        tm.reset(&mut handle, fresh);
        tm.commit(&mut handle).await.unwrap();

        let record = tctx
            .tx_records
            .get_at(handle.id(), Requirement::ANY)
            .await
            .unwrap();
        let record = record.value().unwrap();
        for node_id in [test_node_id(0), test_node_id(1)] {
            assert!(record.locks.contains(&TxLock::Membership {
                leaf: LeafRef::node(test_collection(), node_id),
                typ: LockType::Read,
            }));
        }
        tm.end(&mut handle).await.unwrap();
    }

    // ADR-032 phantom prevention: a delete bumps the covered leaf's membership
    // generation, so an earlier scan fails re-validation.
    #[tokio::test]
    async fn scan_detects_racing_delete() {
        let (tm, tctx) = new_algo().await;
        let bp = logical_key(b"b");
        seed_live_keys(&tctx, &[b"a", b"b"]).await;

        let (accesses, keys) = scan_accesses(&tctx).await;
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);

        commit_writes(&tm, vec![wdel(&bp)]).await;

        let mut stale = begin_accesses(&tm, accesses);
        assert_eq!(
            tm.commit(&mut stale).await.unwrap(),
            BodyDecision::ReplayBody
        );
    }

    // A pure split changes physical coverage but not logical membership. The
    // fallback re-resolves the page and accepts it without a false retry.
    #[tokio::test]
    async fn scan_accepts_concurrent_split_with_unchanged_membership() {
        let (tm, tctx) = new_algo().await;
        seed_live_keys(&tctx, &[b"a", b"m"]).await;

        let (accesses, _keys) = scan_accesses(&tctx).await;

        // Grow the tree in place: rewrite `_r` from its single leaf into an index
        // root pointing at two fresh leaves (the shape the background
        // restructurer produces), so the covered leaf set is no longer just `_r`.
        split_root_in_place(&tctx).await;

        let mut stable = begin_accesses(&tm, accesses);
        tm.commit(&mut stable).await.unwrap();
        tm.end(&mut stable).await.unwrap();
    }

    #[tokio::test]
    async fn locked_scan_uses_current_coverage_after_a_peer_split() {
        for insert in [false, true] {
            let (tm, tctx) =
                new_algo_from_backend_with_cache(Arc::new(MemoryBackend::new()), 1 << 20).await;
            commit_writes(
                &tm,
                vec![wa(&logical_key(b"a"), b"a0"), wa(&logical_key(b"m"), b"m0")],
            )
            .await;
            let (accesses, keys) = scan_accesses_for_range(
                &tctx,
                ScanRange::all(),
                vec![wa(&logical_key(b"a"), b"updated")],
            )
            .await;
            assert_eq!(keys, [b"a".to_vec(), b"m".to_vec()]);

            // The peer leaves this instance's cached root and the body's scan
            // coverage unchanged. Acquisition must discover both new leaves.
            let (peer, peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
            split_root_in_place(&peer_ctx).await;
            if insert {
                commit_writes(&peer, vec![wa(&logical_key(b"z"), b"new")]).await;
            }

            let mut handle = begin_accesses(&tm, accesses);
            assert_eq!(
                tm.commit(&mut handle).await.unwrap(),
                if insert {
                    BodyDecision::ReplayBody
                } else {
                    BodyDecision::ReturnOutcome
                },
                "logical scan validation must distinguish a split from a phantom"
            );
            if !insert {
                let observed = tctx
                    .tx_records
                    .get_at(handle.id(), Requirement::ANY)
                    .await
                    .unwrap();
                let record = observed.value().unwrap();
                for node_id in [test_node_id(0), test_node_id(1)] {
                    assert!(record.locks.contains(&TxLock::Membership {
                        leaf: LeafRef::node(test_collection(), node_id),
                        typ: LockType::Read,
                    }));
                }
            }
            tm.end(&mut handle).await.unwrap();
            let (value, _) = read_outcome(&tctx, &logical_key(b"a")).await.into_parts();
            assert_eq!(
                value.unwrap().value.as_ref(),
                if insert {
                    b"a0".as_slice()
                } else {
                    b"updated".as_slice()
                }
            );
        }
    }

    // ADR-032 says a split is caught by the covered-leaf-set change, not by the
    // membership generation, which a split never bumps. The locked shortcut compares
    // the exact observed leaf state instead of that generation, and a split rewrites
    // the leaf it shrinks. So a create in the leaf a split produced — a leaf no
    // coverage entry names — still forces logical re-resolution of the page.
    #[tokio::test]
    async fn locked_scan_detects_a_create_in_a_leaf_a_peer_split_produced() {
        use glassdb_storage::Node;
        let (tm, tctx) = new_algo().await;
        let (_, s1_id) = seed_two_leaf_tree(&tctx).await;
        let s2_id = test_node_id(2);
        let seed = TxId::with_priority(1, b"seed");

        // The write makes commit validate the scan while holding its own locks.
        let (accesses, keys) = scan_accesses_for_range(
            &tctx,
            ScanRange::all(),
            vec![wa(&logical_key(b"a"), b"updated")],
        )
        .await;
        assert_eq!(
            keys,
            vec![b"a".to_vec(), b"c".to_vec(), b"m".to_vec(), b"p".to_vec()]
        );

        // A peer splits the covered leaf S1(m,p) into S1(m | high "p") -> S2(p).
        // S1 keeps its path, so it stays in this transaction's lock cover; only
        // its state changes. The parent separator may lag (ADR-031), because the
        // right-link carries the scan to S2 either way.
        let entry =
            |key: &[u8]| LeafEntry::new(key).with_current(CurrentState::External { writer: seed });
        tctx.nodes
            .store_node(
                &test_collection(),
                &s2_id,
                &Node::leaf(LeafBody::from_entries([entry(b"p")])),
                None,
            )
            .await
            .unwrap();
        let (_, s1_ver) = tctx
            .nodes
            .load_node(
                &test_collection(),
                &s1_id,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        tctx.nodes
            .store_node(
                &test_collection(),
                &s1_id,
                &Node::leaf(LeafBody::from_entries([entry(b"m")]))
                    .with_high_key(Some(b"p".to_vec()))
                    .with_right_sibling(Some(s2_id)),
                Some(&s1_ver),
            )
            .await
            .unwrap();

        // A peer then creates `z` in S2. It bumps only S2's membership generation,
        // which no coverage entry of the earlier scan carries.
        let (s2, s2_ver) = tctx
            .nodes
            .load_node(
                &test_collection(),
                &s2_id,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut entries: Vec<LeafEntry> = s2.as_leaf().unwrap().entries().cloned().collect();
        let creator = TxId::with_priority(2, b"phantom");
        entries.push(LeafEntry::new(b"z").with_current(CurrentState::External { writer: creator }));
        let mut new_s2 = Node::leaf(LeafBody::from_entries(entries));
        new_s2.locks_mut().add_membership_writer(creator);
        new_s2.locks_mut().remove_membership_holder(&creator);
        tctx.nodes
            .store_node(&test_collection(), &s2_id, &new_s2, Some(&s2_ver))
            .await
            .unwrap();

        let mut handle = begin_accesses(&tm, accesses);
        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            BodyDecision::ReplayBody,
            "a create in the split's new leaf is a phantom the scan must not miss"
        );
        tm.end(&mut handle).await.unwrap();
    }

    // ADR-032 boundary protection: on a multi-leaf tree a full scan covers every
    // leaf including the endpoints, so a membership change in the final leaf
    // invalidates the scan.
    #[tokio::test]
    async fn scan_detects_boundary_membership_change() {
        let (tm, tctx) = new_algo().await;
        let (_, s1_id) = seed_two_leaf_tree(&tctx).await;

        let (accesses, keys) = scan_accesses(&tctx).await;
        assert_eq!(
            keys,
            vec![b"a".to_vec(), b"c".to_vec(), b"m".to_vec(), b"p".to_vec()]
        );

        // Append a key past the current maximum: it lands in the last covered
        // leaf S1, bumping its membership generation.
        let (s1, s1_observation) = tctx
            .nodes
            .load_node(
                &test_collection(),
                &s1_id,
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut entries: Vec<LeafEntry> = s1.as_leaf().unwrap().entries().cloned().collect();
        entries.push(LeafEntry::new(b"z").with_current(CurrentState::External {
            writer: TxId::with_priority(2, b"boundary"),
        }));
        let mut new_s1 = Node::leaf(LeafBody::from_entries(entries));
        let membership_writer = TxId::with_priority(2, b"membership");
        new_s1.locks_mut().add_membership_writer(membership_writer);
        new_s1
            .locks_mut()
            .remove_membership_holder(&membership_writer);
        tctx.nodes
            .store_node(&test_collection(), &s1_id, &new_s1, Some(&s1_observation))
            .await
            .unwrap();

        let mut stale = begin_accesses(&tm, accesses);
        assert_eq!(
            tm.commit(&mut stale).await.unwrap(),
            BodyDecision::ReplayBody
        );
    }

    // Replaces the test collection's root leaf with a two-level tree: an index
    // root over S0(a,c | high "m") -> S1(m,p), chained by right-sibling.
    // Returns both leaf IDs.
    async fn seed_two_leaf_tree(tctx: &Tctx) -> (NodeId, NodeId) {
        use glassdb_storage::{IndexNode, Node};
        let s0_id = test_node_id(0);
        let s1_id = test_node_id(1);

        let leaf = |ks: &[&[u8]], high: Option<&[u8]>, right: Option<NodeId>| {
            Node::leaf(LeafBody::from_entries(ks.iter().map(|k| {
                LeafEntry::new(*k).with_current(CurrentState::External {
                    writer: TxId::with_priority(1, b"seed"),
                })
            })))
            .with_high_key(high.map(<[u8]>::to_vec))
            .with_right_sibling(right)
        };
        tctx.nodes
            .store_node(
                &test_collection(),
                &s0_id,
                &leaf(&[b"a", b"c"], Some(b"m"), Some(s1_id)),
                None,
            )
            .await
            .unwrap();
        tctx.nodes
            .store_node(
                &test_collection(),
                &s1_id,
                &leaf(&[b"m", b"p"], None, None),
                None,
            )
            .await
            .unwrap();
        let root = Node::index(IndexNode::from_children([
            (b"".to_vec(), s0_id),
            (b"m".to_vec(), s1_id),
        ]));
        let cur = tctx
            .nodes
            .load_leaf(
                &test_root_path(),
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        tctx.nodes
            .store_root(&test_collection(), &root, cur.observation())
            .await
            .unwrap();
        (s0_id, s1_id)
    }

    // Rewrites the test collection's root `_r` (a single leaf holding `a`,`m`)
    // into a two-level tree: an index root over leaf `S0` (a) and `S1` (m),
    // chained by right-sibling. A CAS on `_r` makes this the topology-growth
    // linearization point, mirroring the in-place root split (ADR-031).
    async fn split_root_in_place(tctx: &Tctx) {
        use glassdb_storage::{IndexNode, Node};
        let s0_id = test_node_id(0);
        let s1_id = test_node_id(1);

        let loaded = tctx
            .nodes
            .load_leaf(
                &test_root_path(),
                Requirement::after(tctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let entries: Vec<LeafEntry> = loaded.entries().entries().cloned().collect();
        let (lower, upper): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .partition(|e| e.key.as_slice() < b"m".as_slice());

        let s0 = Node::leaf(LeafBody::from_entries(lower))
            .with_high_key(Some(b"m".to_vec()))
            .with_right_sibling(Some(s1_id));
        tctx.nodes
            .store_node(&test_collection(), &s0_id, &s0, None)
            .await
            .unwrap();
        let s1 = Node::leaf(LeafBody::from_entries(upper));
        tctx.nodes
            .store_node(&test_collection(), &s1_id, &s1, None)
            .await
            .unwrap();

        let root = Node::index(IndexNode::from_children([
            (b"".to_vec(), s0_id),
            (b"m".to_vec(), s1_id),
        ]));
        assert!(
            tctx.nodes
                .store_root(&test_collection(), &root, loaded.observation())
                .await
                .unwrap(),
            "root split CAS must win"
        );
    }

    // Instance `b` caches the absence of four collections, and instance `a`
    // then creates them. A commit, a point read, and a scan on `b` read past
    // the cached absence, so they do not report a dropped collection.
    #[tokio::test]
    async fn transaction_path_reads_past_a_cached_absence() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        // The cache must keep the absences.
        let (algo, b) = new_algo_from_backend_with_cache(backend.clone(), 1 << 20).await;
        let collection =
            |byte| CollectionAddress::new(TEST_DB, CollectionId::from_bytes([byte; 16]));
        let (written, written_twice, read, scanned) =
            (collection(7), collection(8), collection(9), collection(10));
        let all = [&written, &written_twice, &read, &scanned];
        for collection in all {
            assert!(matches!(
                b.records.load_record(collection, Requirement::ANY).await,
                Err(StorageError::NotFound)
            ));
            let root = b
                .nodes
                .reads()
                .load_root_state(collection, Requirement::ANY)
                .await;
            assert!(root.unwrap().is_absent());
        }
        let (_creator, a) = new_algo_from_backend(backend).await;
        for collection in all {
            let record = CollectionRecord::new();
            assert!(a.records.create_record(collection, &record).await.unwrap());
            let root = Node::leaf(LeafBody::new());
            assert!(a.nodes.create_root(collection, &root).await.unwrap());
        }

        commit_writes(&algo, vec![wa(&LogicalKey::new(written, b"k"), b"v")]).await;
        commit_writes(
            &algo,
            vec![
                wa(&LogicalKey::new(written_twice.clone(), b"k1"), b"v"),
                wa(&LogicalKey::new(written_twice, b"k2"), b"v"),
            ],
        )
        .await;
        let outcome = read_outcome(&b, &LogicalKey::new(read, b"k")).await;
        assert!(outcome.value.is_none());
        let resolver = KeyResolver::new(
            TreeRouter::new(b.nodes.clone(), std::num::NonZeroUsize::MIN),
            KeyStateResolver::new(b.tmon.clone()),
            std::num::NonZeroUsize::MIN,
        );
        let body =
            crate::reader::BodyReader::new(resolver, b.timeline.clone(), RetrySchedule::default());
        body.scan(&scanned, &ScanRange::all(), &[]).await.unwrap();
    }
}
