//! The life of the transaction identities of one transaction: from its first
//! owner operation to its final status, its renewal, and the work that its
//! commit leaves behind (ADR-059, ADR-065).

use std::sync::{Arc, Weak};

use glassdb_concurr::{Background, rt};
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxWrite};
use glassdb_storage::{Requirement, StorageError, ViewRead};

use super::acquisition::{HeldLocks, TxLocks};
use super::handle_state::HandleState;
use super::validation::ReadBounds;
use crate::access::{AccessSet, WriteOp};
use crate::collection_commit::{
    CollectionCommit, CollectionHandleState, CollectionReservations, IdentityCollectionResources,
    ObsoleteCollections,
};
use crate::collections::CatalogAccesses;
use crate::error::TransError;
use crate::gc::GcHints;
use crate::monitor::{Monitor, OwnerAbortOutcome, OwnerOperation};
use crate::tlocker::{LockedTx, Locker};

/// The non-error end of one commit pass.
#[derive(Debug)]
pub(super) enum PassOutcome {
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

/// An opaque handle to an in-progress transaction: its identity, and what
/// it keeps across body replays and identity renewals.
pub struct Handle {
    pub(super) accesses: AccessSet,
    pub(super) collections: CollectionHandleState,
    pub(super) state: HandleState,
    pub(super) id: TxId,
    /// Hands the identity to recovery if the owner stops.
    retirement: IdentityRetirementGuard,
    /// The locks and the lock admission of the identity.
    pub(super) locks: TxLocks,
    /// The cut points that a read-only pass can use.
    pub(super) bounds: ReadBounds,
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
    pub(super) fn should_lock_reads(&self) -> bool {
        self.state.should_lock_reads()
    }

    /// Marks the transaction committed.
    pub(super) fn commit(&mut self) {
        self.state.commit();
        self.locks.end_admission();
    }

    /// Records a failed validation without locks.
    pub(super) fn fail_optimistic_validation(&mut self) {
        self.state.fail_optimistic_validation();
    }

    /// Whether the current identity is engaged.
    pub(super) fn needs_abort(&self) -> bool {
        self.state.needs_abort()
    }

    /// Checks that the accesses of the transaction can still change.
    pub(super) fn assert_resettable(&self) {
        self.state.assert_resettable();
    }

    fn renewals(&self) -> usize {
        self.state.renewals()
    }

    /// Whether the transaction uses serial acquisition.
    pub(super) fn should_acquire_serially(&self) -> bool {
        self.locks.is_serial()
    }

    /// Replaces the ended identity with a new one of the same priority.
    pub(super) fn renew(&mut self) {
        let id = self.id.renew();
        self.collections.renew();
        self.state.renew();
        self.locks.renew();
        self.id = id;
        self.retirement.arm(id);
    }
}

/// Starts, ends, commits, and renews the identities of transactions.
#[derive(Clone)]
pub(crate) struct TxIdentities {
    retirement: Arc<IdentityRetirement>,
    locker: Locker,
    collection_reservation_limit: usize,
}

impl TxIdentities {
    /// Creates the identities of one database instance. Without `background`,
    /// the work after a commit runs inline, and nothing retires the identity
    /// of a dropped transaction.
    pub(crate) fn new(
        mon: Monitor,
        locker: Locker,
        collection_commit: CollectionCommit,
        gc_hints: GcHints,
        background: Option<Weak<Background>>,
        collection_reservation_limit: usize,
    ) -> Self {
        Self {
            retirement: Arc::new(IdentityRetirement {
                mon,
                gc_hints,
                collection_commit,
                background,
            }),
            locker,
            collection_reservation_limit,
        }
    }

    /// Starts a transaction with its first identity. The id's random prefix
    /// and timestamp are deterministic under `--cfg sim`.
    pub(super) fn begin(
        &self,
        accesses: AccessSet,
        catalog_accesses: CatalogAccesses,
        locks: TxLocks,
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
            locks,
            bounds,
        }
    }

    /// Opens the owner operation of one commit or validation pass, which
    /// [`Self::end_pass`] settles.
    pub(super) fn begin_pass(&self, tx: &Handle) -> Result<OwnerOperation, TransError> {
        self.retirement.mon.begin_owner_operation(&tx.id)
    }

    /// Settles the owner operation of the pass named `name`, and returns the
    /// end of the pass. A pass that failed because a peer wounded the identity
    /// and reclaimed its resources ends with [`TransError::Wounded`].
    pub(super) async fn end_pass(
        &self,
        name: &'static str,
        tx: &Handle,
        operation: OwnerOperation,
        result: Result<PassOutcome, TransError>,
    ) -> Result<PassOutcome, TransError> {
        let result = self.resolve_reclaimed_resources(tx, result).await;
        trace_pass(name, tx, &result);
        // Completing the guard proves that no old-identity write can land
        // after retirement. Leaving it unresolved records the opposite fact.
        operation.settle(pass_has_pending_writes(&result));
        result
    }

    /// Engages the identity of `tx` for a locked pass, before the pass takes a
    /// lock. The record is durable first if the body changes collections,
    /// because its recovery manifest names their objects.
    pub(super) async fn engage(&self, tx: &mut Handle) -> Result<(), TransError> {
        let is_new = tx.state.engage();
        if tx.collections.has_writes() {
            let persisted = self
                .retirement
                .collection_commit
                .persist_manifest(&tx.id, is_new, &tx.collections)
                .await;
            return match persisted {
                Err(TransError::AlreadyFinalized) => Err(TransError::Wounded),
                persisted => persisted,
            };
        }
        if is_new {
            self.retirement.mon.begin_tx(&tx.id);
        }
        Ok(())
    }

    /// Commits `tx`, which holds `held`. This is the commit point:
    /// create-or-flip the transaction record to committed. `after_instant` is
    /// the instant identity of the backup instant that the commit is after.
    pub(super) async fn commit(
        &self,
        tx: &mut Handle,
        held: &HeldLocks,
        after_instant: Option<TxId>,
    ) -> Result<(), TransError> {
        match self
            .write_record(tx, held.recorded.clone(), after_instant)
            .await
        {
            Ok(()) => {
                tx.commit();
                Ok(())
            }
            // An abort-side final status won between locking and commit.
            Err(TransError::AlreadyFinalized) => Err(TransError::Wounded),
            Err(error) => Err(error.context(format!("committing writes for tx {}", tx.id))),
        }
    }

    /// Writes back the committed `tx`, releases its locks, and deletes the
    /// collections that it no longer needs. It is best effort: a failure only
    /// delays the work, and never changes the result of the commit.
    pub(super) async fn write_back(&self, tx: &Handle, held: HeldLocks) {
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
        self.write_back_keys(&tx.id, held.keys).await;
        self.reclaim_obsolete(tx.collections.obsolete()).await;
    }

    /// Aborts a non-committed, engaged transaction, acknowledging it when safe
    /// and releasing its locks lazily. A read-only transaction that never left
    /// optimistic validation never engaged, so there is nothing to abort.
    pub(super) async fn end(&self, tx: &mut Handle) -> Result<(), TransError> {
        let result = self.end_inner(tx).await;
        if result.is_ok() {
            tx.retirement.disarm();
        }
        result
    }

    /// Ends the current identity and starts a new one.
    pub(super) async fn end_and_renew(&self, tx: &mut Handle) -> Result<(), TransError> {
        self.end(tx).await?;
        tx.renew();
        Ok(())
    }

    /// Starts a new identity after a peer wounded the current one, whose end
    /// can continue in the background.
    pub(super) async fn renew_after_wound(&self, tx: &mut Handle) {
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
            && self.retirement.mon.is_wounded(&tx.id).await?
        {
            return Err(TransError::Wounded);
        }
        result
    }

    async fn end_inner(&self, tx: &mut Handle) -> Result<(), TransError> {
        if !tx.needs_abort() {
            return Ok(());
        }
        let outcome = self.retirement.mon.abort_owned_tx(&tx.id).await?;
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

    /// Builds and writes the committed record of `tx` (the commit point).
    /// Records `locks` (the held lock set) alongside `writes` so the object
    /// carries its full recovery manifest for the GC check (ADR-022).
    async fn write_record(
        &self,
        tx: &Handle,
        locks: Vec<TxLock>,
        after_instant: Option<TxId>,
    ) -> Result<(), TransError> {
        let mut record = TxRecord::new(tx.id, TxCommitStatus::Committed);
        record.after_instant = after_instant;
        for w in tx.accesses.final_writes() {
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
        tx.collections
            .committed_manifest(locks)
            .apply_to(&mut record);
        // `context` preserves the `AlreadyFinalized` sentinel and any in-doubt
        // outcome instead of collapsing them into a generic error.
        self.retirement
            .mon
            .commit_tx(record)
            .await
            .map_err(|e| e.context("creating transaction record"))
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
    async fn write_back_keys(&self, id: &TxId, locked: LockedTx) {
        match self.retirement.background() {
            Some(bg) => {
                let locker = self.locker.clone();
                let gc_hints = self.retirement.gc_hints.clone();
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
                self.retirement.gc_hints.schedule_all(superseded);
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
        match self.retirement.background() {
            Some(bg) => {
                let collection_commit = self.retirement.collection_commit.clone();
                bg.spawn(async move { collection_commit.finish_committed(&obsolete).await });
            }
            None => {
                self.retirement
                    .collection_commit
                    .finish_committed(&obsolete)
                    .await
            }
        }
    }
}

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
