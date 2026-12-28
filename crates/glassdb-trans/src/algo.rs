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
//! broken by a renewal for serial acquisition ([`acquisition`]).

use std::sync::{Arc, Weak};
use std::time::Duration;

use glassdb_concurr::{Background, probe, rt};
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxWrite};
use glassdb_storage::{
    InlinePolicy, MonotonicFloor, NodeSizePolicy, Requirement, StorageError, TreeRouter, ViewRead,
};

use crate::access::{AccessSet, WriteOp};
use crate::backup_marks::{BackupMarks, LeafMarker, MarkState};
use crate::backup_participants::BackupParticipants;
use crate::collection_commit::{
    CollectionCommit, CollectionHandleState, CollectionReservations, IdentityCollectionResources,
    ObsoleteCollections,
};
use crate::collections::{CatalogAccesses, CollectionOp};
use crate::error::TransError;
use crate::gc::GcHints;
use crate::leaf_coord::LeafCoordinator;
use crate::monitor::{Monitor, OwnerAbortOutcome};
use crate::structural::StructuralHintSink;
use crate::tlocker::{LockedTx, Locker};

mod acquisition;
mod direct_commit;
mod handle_state;
mod validation;

pub(crate) use acquisition::LockAcquisition;
use acquisition::{Acquired, TxLocks};
pub use direct_commit::DirectCommitStats;
use direct_commit::{DirectCommit, DirectOutcome};
use handle_state::HandleState;
pub(crate) use validation::ReadValidator;
use validation::{ReadBounds, ValidationContext};

/// Failed optimistic validations of the reads of a transaction before its body
/// replays use locked validation (ADR-091). A read lock on a hot leaf makes the
/// direct commits of its writers fall back to locked commits, and their locks
/// make more validations fail, so one near miss can keep the leaf locked. A few
/// optimistic replays absorb a near miss and leave no lock. Each one costs a
/// body replay and its validation reads, so the bound stays small; it matches
/// `SERIAL_FALLBACK_AFTER`, the other point where a transaction gives up on
/// its optimistic path.
pub const LOCKED_READS_AFTER: usize = 3;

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
    retirement: IdentityRetirementGuard,
    /// The locks and the lock admission of the identity.
    locks: TxLocks,
    /// The cut points that a read-only pass can use.
    bounds: ReadBounds,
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
    /// transaction of a stale view (ADR-103).
    pub(crate) fn next_view_read(&mut self) -> Option<ViewRead> {
        self.bounds.next_view_read()
    }

    /// Whether this read-only transaction is past optimistic validation and must
    /// use locked validation.
    fn should_lock_reads(&self) -> bool {
        self.state.should_lock_reads()
    }

    fn commit(&mut self) {
        self.state.commit();
        self.locks.end_admission();
    }

    fn fail_optimistic_validation(&mut self) {
        self.state.fail_optimistic_validation();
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
        self.locks.is_serial()
    }

    fn renew(&mut self) {
        let id = self.id.renew();
        self.collections.renew();
        self.state.renew();
        self.locks.renew();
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

/// Coordinates transactions: when to validate reads, locking, commit, and
/// write-back.
#[derive(Clone)]
pub struct Algo {
    validator: ReadValidator,
    locker: Locker,
    direct_commit: DirectCommit,
    structural_hints: StructuralHintSink,
    locks: LockAcquisition,
    mon: Monitor,
    gc_hints: GcHints,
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
    /// Transaction priorities and leases share the process-wide model-time
    /// domain.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        validator: ReadValidator,
        locks: LockAcquisition,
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
        marker: LeafMarker,
        marks: BackupMarks,
        participants: BackupParticipants,
    ) -> Self {
        let direct_commit = DirectCommit::new(
            router,
            coord,
            inline_policy,
            structural_hints.clone(),
            gc_hints.clone(),
            participants,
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
            locks,
            mon,
            gc_hints,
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
        let bounds = self.validator.stale_bounds(max_staleness, floor);
        self.begin_with(AccessSet::default(), CatalogAccesses::default(), bounds)
    }

    /// Starts a new transaction with its key and collection-management accesses.
    /// The id's random prefix and timestamp are deterministic under `--cfg sim`.
    ///
    /// A read-only pass of the transaction can use a cut point that follows
    /// the start of this call (ADR-099).
    pub fn begin(&self, accesses: AccessSet, catalog_accesses: CatalogAccesses) -> Handle {
        self.begin_with(accesses, catalog_accesses, self.validator.bounds())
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

    fn begin_with(
        &self,
        accesses: AccessSet,
        catalog_accesses: CatalogAccesses,
        bounds: ReadBounds,
    ) -> Handle {
        let id = TxId::new_at(rt::WallTime::now());
        Handle {
            accesses,
            collections: CollectionHandleState::new(
                catalog_accesses,
                self.collection_reservation_limit,
            ),
            state: HandleState::new(),
            retirement: IdentityRetirementGuard::new(self.retirement.clone(), id),
            id,
            locks: self.locks.new_locks(),
            bounds,
        }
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
        if self
            .validator
            .directory_reads_hold(tx.collections.accesses())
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
                    self.validator.raise_floor_after_locks(&tx.bounds);
                }
                return outcome;
            }
            self.certify_reads(tx).await?;
            tx.commit();
            return Ok(PassOutcome::Complete);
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
                self.validator.raise_floor_after_locks(&tx.bounds);
            }
            return outcome;
        }
        self.certify_reads(tx).await?;
        Ok(PassOutcome::Complete)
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

    /// Certifies the reads of a read-only pass without locks, or fails with
    /// [`TransError::Retry`]. The body executions take no locks until
    /// [`LOCKED_READS_AFTER`] validations have failed; the replays after that
    /// use locked validation.
    ///
    /// A failed validation does not back off before it asks for a replay: the
    /// replay re-reads the authoritative values (the cache was just invalidated)
    /// rather than busy-spinning on the stale ones, and an idle delay would only
    /// add commit latency.
    async fn certify_reads(&self, tx: &mut Handle) -> Result<(), TransError> {
        let valid = self
            .validator
            .certify(&tx.accesses, tx.collections.accesses(), &tx.bounds)
            .await?;
        if valid {
            return Ok(());
        }
        tx.fail_optimistic_validation();
        Err(TransError::Retry)
    }

    /// Locked commit for read-write transactions and read-only transactions that
    /// escalated to locked validation.
    async fn commit_locked(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        let Some(pass) = self
            .locks
            .begin_pass(
                &tx.id,
                &tx.accesses,
                tx.collections.accesses(),
                &mut tx.locks,
            )
            .await
        else {
            return Ok(PassOutcome::Renew {
                replay_body: tx.collections.has_writes(),
                pending_writes: false,
            });
        };
        let _phase = probe::time!("tx.commit_locked");
        let is_new = tx.state.engage();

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
        let mut held = match self
            .locks
            .acquire(&tx.id, &tx.accesses, &mut tx.locks, pass)
            .await?
        {
            Acquired::Locked(held) => held,
            Acquired::RenewForSerial { pending_writes } => {
                return Ok(PassOutcome::Renew {
                    replay_body: tx.collections.has_writes(),
                    pending_writes,
                });
            }
        };
        let after_instant = self.backup_side(tx, &held.keys).await?;
        held.keys.set_after_instant(after_instant);

        // Validate point reads and scans after their entry/predicate locks are
        // held. An invalidated read replays the body under the same id while the
        // acquired locks prevent another change in the validation-to-commit gap.
        if !self
            .validator
            .validate(
                &tx.accesses,
                &held.directory,
                ValidationContext::LocksHeldBy {
                    tx_id: &tx.id,
                    locked: &held.keys,
                },
                held.barrier,
            )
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
                held.recorded.clone(),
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
                &held.recorded,
                Requirement::ANY,
            )
            .await
        {
            tracing::debug!(%error, "collection-directory write-back deferred");
        }
        self.write_back(&tx.id, held.keys).await;
        self.reclaim_obsolete(tx.collections.obsolete()).await;
        Ok(PassOutcome::Complete)
    }

    /// Acquires and validates a read-only transaction whose body returned an
    /// error after escalating to locked validation. The caller will abort
    /// through [`Algo::end`] after a successful validation, so this deliberately
    /// does not commit the handle.
    async fn validate_locked_reads(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        self.validate_coordination_keys(&tx.accesses)?;
        let Some(pass) = self
            .locks
            .begin_pass(
                &tx.id,
                &tx.accesses,
                tx.collections.accesses(),
                &mut tx.locks,
            )
            .await
        else {
            return Ok(PassOutcome::Renew {
                replay_body: false,
                pending_writes: false,
            });
        };
        if tx.state.engage() {
            self.mon.begin_tx(&tx.id);
        }
        let held = match self
            .locks
            .acquire(&tx.id, &tx.accesses, &mut tx.locks, pass)
            .await?
        {
            Acquired::Locked(held) => held,
            Acquired::RenewForSerial { pending_writes } => {
                return Ok(PassOutcome::Renew {
                    replay_body: false,
                    pending_writes,
                });
            }
        };
        if self
            .validator
            .validate(
                &tx.accesses,
                &held.directory,
                ValidationContext::LocksHeldBy {
                    tx_id: &tx.id,
                    locked: &held.keys,
                },
                held.barrier,
            )
            .await?
        {
            return Ok(PassOutcome::Complete);
        }
        Err(TransError::Retry)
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
            .backup_marks(tx.locks.directories())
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
