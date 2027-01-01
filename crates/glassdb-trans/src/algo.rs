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
//! forever. A stale read-only transaction reads a snapshot before that
//! (ADR-133).
//!
//! Concurrency control (ADR-002 / ADR-020 / ADR-021 / ADR-024): strict two-phase
//! locking with wound-wait and leases for crash recovery. On a conflict it cannot
//! win, a younger-or-equal transaction **waits while holding its locks**
//! (hold-and-wait, ADR-024) instead of aborting; an older one wounds the holder
//! and proceeds. Distinct priorities cannot deadlock (wound-wait keeps the
//! wait-for graph acyclic); two equal-priority transactions that would cycle are
//! broken by a renewal for serial acquisition ([`acquisition`]).

use std::time::Duration;

use glassdb_concurr::probe;
use glassdb_storage::{NodeSizePolicy, StorageError};

use crate::access::AccessSet;
use crate::collection_commit::CollectionCommit;
use crate::collections::CatalogAccesses;
use crate::error::TransError;
use crate::snapshot::{Execution, SnapshotUse, Snapshots, ViewOrder};
use crate::structural::StructuralHintSink;

mod acquisition;
mod direct_commit;
mod handle_state;
mod identity;
mod instant_sides;
mod validation;

use acquisition::Acquired;
pub(crate) use acquisition::LockAcquisition;
pub(crate) use direct_commit::DirectCommit;
pub use direct_commit::DirectCommitStats;
use direct_commit::DirectOutcome;
pub use identity::Handle;
pub(crate) use identity::TxIdentities;
use identity::{PassOutcome, TxPass};
pub(crate) use instant_sides::CommitSides;
pub(crate) use validation::ReadValidator;
use validation::ValidationContext;

/// Failed optimistic validations of the reads of a transaction before its body
/// replays use a snapshot (ADR-133) or locked validation (ADR-091). A read lock
/// on a hot leaf makes the direct commits of its writers fall back to locked
/// commits, and their locks make more validations fail, so one near miss can
/// keep the leaf locked. A few optimistic replays absorb a near miss and leave
/// no lock. Each one costs a body replay and its validation reads, so the bound
/// stays small; it matches `SERIAL_FALLBACK_AFTER`, the other point where a
/// transaction gives up on its optimistic path.
pub const LOCKED_READS_AFTER: usize = 3;

/// Reports whether GlassDB can return a body outcome or must execute the body again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyDecision {
    /// The body outcome can be returned.
    ReturnOutcome,
    /// Handle state changed and the transaction needs fresh logical accesses.
    ReplayBody,
}

/// Coordinates transactions: when to validate reads, locking, commit, and
/// write-back.
#[derive(Clone)]
pub struct Algo {
    validator: ReadValidator,
    direct_commit: DirectCommit,
    locks: LockAcquisition,
    identities: TxIdentities,
    collection_commit: CollectionCommit,
    sides: CommitSides,
    snapshots: Snapshots,
    structural_hints: StructuralHintSink,
    node_size_policy: NodeSizePolicy,
}

impl Algo {
    /// Creates a transaction algorithm coordinator.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        validator: ReadValidator,
        direct_commit: DirectCommit,
        locks: LockAcquisition,
        identities: TxIdentities,
        collection_commit: CollectionCommit,
        sides: CommitSides,
        snapshots: Snapshots,
        structural_hints: StructuralHintSink,
        node_size_policy: NodeSizePolicy,
    ) -> Self {
        Self {
            validator,
            direct_commit,
            locks,
            identities,
            collection_commit,
            sides,
            snapshots,
            structural_hints,
            node_size_policy,
        }
    }

    /// Returns and resets direct same-leaf commit coverage counters.
    pub fn direct_commit_stats_and_reset(&self) -> DirectCommitStats {
        self.direct_commit.stats_and_reset()
    }

    /// Starts a stale read-only transaction that accepts a cut point no older
    /// than `max_staleness` before this call (ADR-097), and not before
    /// the monotonic floor of its stale view with the order `order` (ADR-102).
    /// Replays of its body keep the same cutoff. While the floor is within the
    /// bound, the first body execution reads at it (ADR-103), or a snapshot
    /// (ADR-133).
    pub(crate) fn begin_stale(&self, max_staleness: Duration, order: &ViewOrder) -> Handle {
        let floor = order.floor().clone();
        let bounds = self.validator.stale_bounds(max_staleness, floor);
        let snapshot = self
            .snapshots
            .begin(order.clone(), max_staleness, bounds.cutoff());
        self.identities.begin(
            AccessSet::default(),
            CatalogAccesses::default(),
            self.locks.new_locks(),
            bounds,
            snapshot,
        )
    }

    /// Starts a new transaction with its key and collection-management accesses.
    ///
    /// A read-only pass of the transaction can use a cut point that follows
    /// the start of this call (ADR-099).
    pub fn begin(&self, accesses: AccessSet, catalog_accesses: CatalogAccesses) -> Handle {
        self.identities.begin(
            accesses,
            catalog_accesses,
            self.locks.new_locks(),
            self.validator.bounds(),
            SnapshotUse::never(),
        )
    }

    /// Validates all reads and applies all writes.
    pub async fn commit(&self, tx: &mut Handle) -> Result<BodyDecision, TransError> {
        loop {
            match self.commit_pass(tx).await {
                Ok(PassOutcome::Complete) => return Ok(BodyDecision::ReturnOutcome),
                Ok(PassOutcome::Renew { .. }) => {
                    self.identities.end_and_renew(tx).await?;
                    // The physical resources of the collection changes
                    // belonged to the old identity (ADR-065).
                    if tx.collections.has_writes() {
                        return Ok(BodyDecision::ReplayBody);
                    }
                }
                Err(TransError::Wounded) => {
                    self.identities.renew_after_wound(tx).await;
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
                Ok(PassOutcome::Renew { .. }) => self.identities.end_and_renew(tx).await?,
                Err(TransError::Wounded) => {
                    self.identities.renew_after_wound(tx).await;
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
        tx.state.assert_resettable();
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
        self.identities.end(tx).await
    }

    /// Runs one commit pass as one owner operation of the current identity.
    async fn commit_pass(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        let _pass = probe::time!("tx.commit_pass");
        let mut pass = self.identities.begin_pass(tx)?;
        let result = self.commit_inner(&mut pass).await;
        self.observe_pass(pass.tx, &result);
        pass.finish("commit", result).await
    }

    /// Runs one read-only commit pass as one owner operation of the current
    /// identity.
    async fn validation_pass(&self, tx: &mut Handle) -> Result<PassOutcome, TransError> {
        let _pass = probe::time!("tx.validation_pass");
        let mut pass = self.identities.begin_pass(tx)?;
        let result = self.validate_handle_reads(&mut pass).await;
        self.observe_pass(pass.tx, &result);
        pass.finish("validation", result).await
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
        // Without locks, this is a failed validation like any other (ADR-091).
        if !tx.state.should_lock_reads() && tx.state.fail_optimistic_validation() {
            self.stop_optimistic_reads(tx).await?;
        }
        tx.renew();
        Ok(BodyDecision::ReplayBody)
    }

    async fn commit_inner(&self, pass: &mut TxPass<'_>) -> Result<PassOutcome, TransError> {
        if !pass.tx.accesses.has_writes() && !pass.tx.collections.has_writes() {
            if pass.tx.state.should_lock_reads() {
                self.validate_coordination_keys(&pass.tx.accesses)?;
                let outcome = self.commit_locked(pass).await;
                if matches!(outcome, Ok(PassOutcome::Complete)) {
                    self.record_locked_point(pass.tx);
                }
                return outcome;
            }
            self.certify_reads(pass.tx).await?;
            pass.tx.mark_committed();
            return Ok(PassOutcome::Complete);
        }
        self.validate_coordination_keys(&pass.tx.accesses)?;
        // Try direct commit first: a complete point transaction whose
        // dependencies share one leaf and whose outputs fit inline commits in
        // one leaf CAS with no transaction record (ADR-061). It writes nothing
        // unless it commits, so a non-landing direct commit is classified rather
        // than failed (ADR-053).
        // An engaged identity holds locks and has a pending record, which only
        // a locked commit releases and finalizes.
        // A direct commit validates no directory read, so every directory
        // read must be a covered binding read (ADR-092).
        if !pass.tx.state.needs_abort()
            && !pass.tx.collections.has_writes()
            && pass
                .tx
                .collections
                .accesses()
                .without_covered_reads(&pass.tx.accesses)
                .reads
                .is_empty()
        {
            let direct = {
                let _phase = probe::time!("tx.direct_commit");
                self.direct_commit
                    .try_commit(&pass.tx.id, &pass.tx.accesses, &mut pass.tx.state)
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
        self.commit_locked(pass).await
    }

    /// Reports a commit or validation pass that ended with `outcome` to the
    /// leaf changes, when it committed.
    fn observe_pass(&self, tx: &Handle, outcome: &Result<PassOutcome, TransError>) {
        if matches!(outcome, Ok(PassOutcome::Complete)) {
            self.structural_hints.observe_commit(&tx.accesses);
        }
    }

    async fn validate_handle_reads(
        &self,
        pass: &mut TxPass<'_>,
    ) -> Result<PassOutcome, TransError> {
        if pass.tx.accesses.has_writes() || pass.tx.collections.has_writes() {
            return Err(TransError::other(
                "cannot validate only reads when writes are present",
            ));
        }
        if pass.tx.state.should_lock_reads() {
            let outcome = self.validate_locked_reads(pass).await;
            if matches!(outcome, Ok(PassOutcome::Complete)) {
                self.record_locked_point(pass.tx);
            }
            return outcome;
        }
        self.certify_reads(pass.tx).await?;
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

    /// Records in its stale view that a transaction validated its reads under
    /// locks.
    fn record_locked_point(&self, tx: &Handle) {
        self.validator.raise_floor_after_locks(&tx.bounds);
        tx.snapshot.record_other_point();
    }

    /// Certifies the reads of a read-only pass without locks, or fails with
    /// [`TransError::Retry`]. The body executions take no locks until
    /// [`LOCKED_READS_AFTER`] validations have failed. The replays after that
    /// read a snapshot, or use locked validation if there can be none.
    ///
    /// A failed validation does not back off before it asks for a replay: the
    /// replay re-reads the authoritative values (the cache was just invalidated)
    /// rather than busy-spinning on the stale ones, and an idle delay would only
    /// add commit latency.
    async fn certify_reads(&self, tx: &mut Handle) -> Result<(), TransError> {
        let catalog = tx.collections.accesses();
        match self.snapshots.end_execution(&mut tx.snapshot) {
            Execution::OnSnapshot => return Ok(()),
            Execution::Missed => {}
            Execution::Replay => return Err(TransError::Retry),
            Execution::Ordinary => {
                if self
                    .validator
                    .certify(&tx.accesses, catalog, &tx.bounds)
                    .await?
                {
                    tx.snapshot.record_other_point();
                    return Ok(());
                }
                if !tx.state.fail_optimistic_validation() {
                    return Err(TransError::Retry);
                }
            }
        }
        self.stop_optimistic_reads(tx).await?;
        Err(TransError::Retry)
    }

    /// Makes the next body execution read a snapshot, or use locked validation
    /// if there can be none.
    async fn stop_optimistic_reads(&self, tx: &mut Handle) -> Result<(), TransError> {
        let catalog = tx.collections.accesses();
        if !self
            .snapshots
            .fall_back(&tx.id, &mut tx.snapshot, &tx.accesses, catalog)
            .await?
        {
            tx.state.lock_reads();
        }
        Ok(())
    }

    /// Locked commit for read-write transactions and read-only transactions that
    /// escalated to locked validation.
    async fn commit_locked(&self, pass: &mut TxPass<'_>) -> Result<PassOutcome, TransError> {
        let Some(lock_pass) = self
            .locks
            .begin_pass(
                &pass.tx.id,
                &pass.tx.accesses,
                pass.tx.collections.accesses(),
                &mut pass.tx.locks,
            )
            .await
        else {
            return Ok(PassOutcome::Renew {
                pending_writes: false,
            });
        };
        let _phase = probe::time!("tx.commit_locked");
        self.collection_commit
            .reconcile_replay(&pass.tx.id, &mut pass.tx.collections)
            .await?;
        pass.engage().await?;
        self.collection_commit
            .prepare(&mut pass.tx.collections)
            .await?;
        let mut held = match self
            .locks
            .acquire(
                &pass.tx.id,
                &pass.tx.accesses,
                &mut pass.tx.locks,
                lock_pass,
            )
            .await?
        {
            Acquired::Locked(held) => held,
            Acquired::Renew { pending_writes } => {
                return Ok(PassOutcome::Renew { pending_writes });
            }
        };

        // Validate point reads and scans after their entry/predicate locks are
        // held. An invalidated read replays the body under the same id while the
        // acquired locks prevent another change in the validation-to-commit gap.
        if !self
            .validator
            .validate(
                &pass.tx.accesses,
                &held.directory,
                ValidationContext::LocksHeldBy {
                    tx_id: &pass.tx.id,
                    locked: &held.keys,
                },
                held.barrier,
            )
            .await?
        {
            return Err(TransError::Retry);
        }

        self.collection_commit
            .fence(&pass.tx.id, &mut pass.tx.collections)
            .await?;

        let mut sides = self
            .sides
            .take(
                &pass.tx.id,
                &held.keys,
                pass.tx.locks.directories(),
                pass.tx.collections.accesses(),
            )
            .await?;
        held.keys
            .set_after_instants(std::mem::take(&mut sides.after_instants));

        let committed = pass.commit(held).await;
        sides.end(&committed);
        pass.write_back(committed?).await;
        Ok(PassOutcome::Complete)
    }

    /// Acquires and validates a read-only transaction whose body returned an
    /// error after escalating to locked validation. The caller will abort
    /// through [`Algo::end`] after a successful validation, so this deliberately
    /// does not commit the handle.
    async fn validate_locked_reads(
        &self,
        pass: &mut TxPass<'_>,
    ) -> Result<PassOutcome, TransError> {
        self.validate_coordination_keys(&pass.tx.accesses)?;
        let Some(lock_pass) = self
            .locks
            .begin_pass(
                &pass.tx.id,
                &pass.tx.accesses,
                pass.tx.collections.accesses(),
                &mut pass.tx.locks,
            )
            .await
        else {
            return Ok(PassOutcome::Renew {
                pending_writes: false,
            });
        };
        pass.engage().await?;
        let held = match self
            .locks
            .acquire(
                &pass.tx.id,
                &pass.tx.accesses,
                &mut pass.tx.locks,
                lock_pass,
            )
            .await?
        {
            Acquired::Locked(held) => held,
            Acquired::Renew { pending_writes } => {
                return Ok(PassOutcome::Renew { pending_writes });
            }
        };
        if self
            .validator
            .validate(
                &pass.tx.accesses,
                &held.directory,
                ValidationContext::LocksHeldBy {
                    tx_id: &pass.tx.id,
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
}

#[cfg(test)]
mod tests;
