//! Certification and validation of the reads of a transaction body: whether
//! what the body read still holds at a cut point or after a validation barrier
//! (ADR-024, ADR-032, ADR-097, ADR-099).
//!
//! It decides whether the reads hold, from leaf states, collection records,
//! and transaction statuses.

use glassdb_concurr::probe;
use glassdb_data::{LogicalKey, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    CollectionRecord, CollectionStore, CurrentnessBarrier, LeafObservation, LeafObservationCheck,
    LockType, MonotonicFloor, NodeStore, Observation, Requirement, StalenessCutoff, StorageError,
    Timeline,
};

use crate::access::{AccessSet, LeafCoverage, ReadAccess};
use crate::collections::CatalogAccesses;
use crate::error::TransError;
use crate::key_resolver::KeyResolver;
use crate::key_state_resolver::PendingHolders;
use crate::monitor::Monitor;
use crate::tlocker::LockedTx;

/// Describes whether validation runs before locks are acquired or while the
/// transaction's own locks are visible in the coordination tree.
#[derive(Clone, Copy)]
pub(super) enum ValidationContext<'a> {
    Optimistic,
    LocksHeldBy {
        tx_id: &'a TxId,
        locked: &'a LockedTx,
    },
}

impl<'a> ValidationContext<'a> {
    /// Identifies the lock holder that scan resolution must treat as the
    /// validating transaction itself rather than as a concurrent writer.
    fn own_lock_holder(self) -> Option<&'a TxId> {
        match self {
            Self::Optimistic => None,
            Self::LocksHeldBy { tx_id, .. } => Some(tx_id),
        }
    }

    fn lock_validation(self) -> Option<&'a LockedTx> {
        match self {
            Self::Optimistic => None,
            Self::LocksHeldBy { locked, .. } => Some(locked),
        }
    }
}

/// How a read-only pass certifies its reads.
pub(super) enum ReadCertification {
    /// A cut point covers every read (ADR-097).
    AtCutPoint,
    /// Optimistic validation must certify the reads at this barrier.
    ValidateAt(CurrentnessBarrier),
}

/// The observed states that the reads of a read-only pass
/// depend on, when no holder can change what the reads found (ADR-097).
struct CutStates {
    /// The leaf state and the key of each point read.
    keys: Vec<(LeafObservation, Vec<u8>)>,
    /// The leaf states of the scan coverage.
    leaves: Vec<LeafObservation>,
    records: Vec<Observation<CollectionRecord>>,
}

impl CutStates {
    /// Returns `None` when a read depends on a holder or found a missing
    /// collection, which needs a fresh barrier. Every directory read needs its
    /// record, also a binding read that a key access covers: that coverage
    /// needs a lock or a CAS (ADR-092), and a cut has neither.
    fn collect(
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
    ) -> Result<Option<Self>, TransError> {
        // The body can read a binding at a past cut point and then find that
        // the bound collection is missing now. The cut point does not explain
        // that absence, so only a fresh barrier can certify it.
        if catalog.missing_collection {
            return Ok(None);
        }
        let mut keys = Vec::new();
        for read in accesses.point_reads() {
            if read_depends_on_holder(read)? {
                return Ok(None);
            }
            keys.push((read.observation().clone(), read.key().key().to_vec()));
        }
        let mut leaves = Vec::new();
        for scan in accesses.range_scans() {
            for coverage in scan.covered() {
                if !coverage.pending_membership.is_empty() || has_drop_intent(&coverage.observation)
                {
                    return Ok(None);
                }
                leaves.push(coverage.observation.clone());
            }
        }
        let mut records = Vec::new();
        for read in &catalog.reads {
            let Some(record) = &read.evidence.0 else {
                return Ok(None);
            };
            records.push(record.clone());
        }
        Ok(Some(Self {
            keys,
            leaves,
            records,
        }))
    }
}

/// Reports whether the observed leaf has a drop intent. The commit of the drop
/// removes the keys without a new leaf state, so an unchanged leaf proves
/// nothing about them.
fn has_drop_intent(observation: &LeafObservation) -> bool {
    observation
        .value()
        .is_some_and(|node| node.locks().drop_intent().is_some())
}

/// Reports whether the observed leaf contains an exclusive holder or a drop
/// intent whose final state can change the effective writer without rewriting
/// the leaf.
fn read_depends_on_holder(read: &ReadAccess) -> Result<bool, TransError> {
    let raw_key = read.key().key();
    let Some(node) = read.observation().value().map(AsRef::as_ref) else {
        return Ok(false);
    };
    let leaf = node
        .as_leaf()
        .ok_or_else(|| TransError::other("read observation contains a non-leaf node"))?;
    Ok(has_drop_intent(read.observation())
        || leaf.lookup(raw_key).is_some_and(|entry| {
            matches!(entry.lock_type(), LockType::Write | LockType::Create)
                && !entry.lock_holders().is_empty()
        }))
}

/// Certifies and validates the reads of transaction bodies.
#[derive(Clone)]
pub(crate) struct ReadValidator {
    nodes: NodeStore,
    /// The collection records behind the directory reads of a cut.
    records: CollectionStore,
    resolver: KeyResolver,
    mon: Monitor,
    timeline: Timeline,
}

impl ReadValidator {
    pub(crate) fn new(
        nodes: NodeStore,
        records: CollectionStore,
        resolver: KeyResolver,
        mon: Monitor,
        timeline: Timeline,
    ) -> Self {
        Self {
            nodes,
            records,
            resolver,
            mon,
            timeline,
        }
    }

    /// Certifies the reads of a read-only pass at a cut point, or returns the
    /// barrier for optimistic validation (ADR-097, ADR-099).
    ///
    /// A pass whose planned cut finds a changed state validates at the barrier
    /// of that cut, so the states that the cut search already checked need no
    /// second check.
    pub(super) async fn certify_at_cut(
        &self,
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
        cutoff: StalenessCutoff,
        floor: Option<&MonotonicFloor>,
    ) -> Result<ReadCertification, TransError> {
        // Barrier: after the work (the body).
        let fresh = || {
            Ok(ReadCertification::ValidateAt(
                self.timeline.currentness_barrier(),
            ))
        };
        let Some(CutStates {
            keys,
            mut leaves,
            records,
        }) = CutStates::collect(accesses, catalog)?
        else {
            probe::count!("cut.no_states");
            return fresh();
        };
        let mut search = self.nodes.cut_search();
        let mut nodes = self.nodes.cut(floor);
        // A stale view cuts a point read with the interval of its key, which
        // spans the writes of the other keys of the leaf (ADR-103), and a
        // covered leaf with the interval of its key membership, which spans
        // the writes that do not create or delete keys (ADR-114).
        if floor.is_some() {
            for (observed, key) in &keys {
                nodes.add_key(&mut search, observed, key)?;
            }
            for observed in &leaves {
                nodes.add_coverage(&mut search, observed)?;
            }
        } else {
            leaves.extend(keys.into_iter().map(|(observed, _)| observed));
            nodes.add_leaves(&mut search, &leaves)?;
        }
        self.records.add_records_to_cut(&mut search, &records)?;
        let Some(target) = search.plan(cutoff, floor) else {
            probe::count!("cut.no_target");
            return fresh();
        };
        // A cached leaf state already shows that a part changed after its
        // interval, so no check can make the part reach the target. A replay
        // reads the cached states with no check.
        if nodes.cached_changed(&target) {
            probe::count!("cut.cached_changed");
            return Err(TransError::Retry);
        }
        let (leaves_reach, records_reach) = {
            let _phase = probe::time!("cut.refresh");
            futures::future::join(
                nodes.refresh(&target),
                self.records.refresh_records_for_cut(&records, &target),
            )
            .await
        };
        if !(leaves_reach? && records_reach?) {
            probe::count!("cut.not_reached");
            return Ok(ReadCertification::ValidateAt(target.barrier()));
        }
        probe::count!("cut.reached");
        nodes.raise_floor(&target);
        Ok(ReadCertification::AtCutPoint)
    }

    /// Reports whether the transaction's snapshot still holds: every read's
    /// effective writer is unchanged (ADR-024) **and** every range scan's
    /// membership dependencies are unchanged (ADR-032 phantom prevention).
    /// When locks are already held, scan resolution ignores this transaction's
    /// own holder ID so it is not mistaken for a concurrent membership change.
    /// Locked validation accepts an exact physical shortcut only from this
    /// transaction's own successful lock CAS, and only when that CAS left the
    /// leaf with the membership the scan observed. When the leaf has moved, logical
    /// validation compares the observed writer or membership against current
    /// state satisfying the same pre-lock bound; evidence advanced by another
    /// operation can therefore avoid I/O without deciding logical validity.
    pub(super) async fn validate(
        &self,
        accesses: &AccessSet,
        context: ValidationContext<'_>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        let lock_validation = context.lock_validation();
        let own_lock_holder = context.own_lock_holder();
        let (physical_reads_valid, physical_scans_valid) = self
            .validate_observations(accesses, barrier, lock_validation)
            .await?;
        let reads_valid = physical_reads_valid
            || self
                .validate_reads_inner(accesses, own_lock_holder, lock_validation, barrier)
                .await?;
        if !reads_valid {
            return Ok(false);
        }
        let scans_valid = physical_scans_valid
            || self
                .validate_scans_inner(accesses, own_lock_holder, barrier)
                .await?;
        Ok(scans_valid)
    }

    /// Reports whether the point reads, and then the range scans, are still
    /// in the leaf states that they observed. Without lock validation, it
    /// checks the leaf states of both in one batch, so a leaf that a read and
    /// a scan share needs one check.
    async fn validate_observations(
        &self,
        accesses: &AccessSet,
        barrier: CurrentnessBarrier,
        lock_validation: Option<&LockedTx>,
    ) -> Result<(bool, bool), TransError> {
        let covered = accesses
            .range_scans()
            .iter()
            .flat_map(|scan| scan.covered());
        let Some(locked) = lock_validation else {
            let reads = accesses.point_reads();
            let observations: Vec<_> = reads
                .iter()
                .map(|read| read.observation().clone())
                .chain(covered.clone().map(|coverage| coverage.observation.clone()))
                .collect();
            let mut checks = self
                .nodes
                .check_leaves_current(&observations, Requirement::after(barrier))
                .await;
            let scan_checks = checks.split_off(reads.len());
            let reads_valid = self.reads_unchanged(reads, checks)?;
            let scans = covered.zip(scan_checks).map(|(coverage, check)| {
                let unchanged = check.map(|check| {
                    matches!(check, LeafObservationCheck::Current)
                        && !has_drop_intent(&coverage.observation)
                });
                (coverage, unchanged)
            });
            return Ok((reads_valid, self.scans_unchanged(scans, barrier).await?));
        };
        let scans = covered.map(|coverage| {
            let unchanged = locked.certifies_membership(
                &coverage.observation,
                coverage.membership_generation,
                barrier,
            );
            (coverage, Ok(unchanged))
        });
        Ok((false, self.scans_unchanged(scans, barrier).await?))
    }

    /// Reports whether every point read is still in the leaf state it
    /// observed, from the check of each state.
    fn reads_unchanged(
        &self,
        reads: &[ReadAccess],
        checks: Vec<Result<LeafObservationCheck, StorageError>>,
    ) -> Result<bool, TransError> {
        for (read, check) in reads.iter().zip(checks) {
            if !matches!(check?, LeafObservationCheck::Current) {
                return Ok(false);
            }
            if read_depends_on_holder(read)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Reports whether every covered leaf is still in the exact state the scan
    /// observed, which needs no re-resolution of the page. `covered` gives
    /// each covered leaf with the result of the check of its state.
    ///
    /// This is stronger than ADR-032's membership-generation condition, so it also
    /// covers what that generation cannot: a split does not bump it, but a split
    /// rewrites the leaf it shrinks, and new leaves enter a range only through
    /// such a rewrite. Exact per-leaf state equality therefore leaves the
    /// covered leaf set unchanged, and the set comparison stays in the logical
    /// fallback.
    async fn scans_unchanged<'a>(
        &self,
        covered: impl Iterator<Item = (&'a LeafCoverage, Result<bool, StorageError>)>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        for (coverage, unchanged) in covered {
            if !unchanged? || self.any_committed([coverage], barrier).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Re-resolves every read's effective writer and reports whether they all
    /// still match what the transaction observed (a consistent snapshot exists).
    /// The read set is resolved in one leaf-batched pass (each touched leaf is
    /// loaded once) rather than one leaf load per key.
    ///
    /// With locks held, an absent read of a locked key compares the membership
    /// generation from before the lock CAS. The lock itself can advance the
    /// generation, but it keeps the membership of that key unchanged after it.
    async fn validate_reads_inner(
        &self,
        accesses: &AccessSet,
        own_lock_holder: Option<&TxId>,
        locked: Option<&LockedTx>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        if accesses.point_reads().is_empty() {
            return Ok(true);
        }
        let keys: Vec<LogicalKey> = accesses
            .point_reads()
            .iter()
            .map(|read| read.key().clone())
            .collect();
        let current = self
            .resolver
            .effective_point_states(&keys, own_lock_holder, Requirement::after(barrier))
            .await?;
        for (r, state) in accesses.point_reads().iter().zip(current) {
            let generation = locked
                .and_then(|locked| locked.prior_generation(r.observation(), r.key().key()))
                .unwrap_or(state.membership_generation);
            if !r.validates(state.writer.as_ref(), generation) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Re-scans every range the transaction listed and reports whether each
    /// still covers the same leaves at the same membership generations (ADR-032).
    /// Pending membership writers observed by the original scan are rechecked
    /// because their commit transition does not itself bump the membership
    /// generation.
    /// If physical coverage changed, status-aware resolution distinguishes a
    /// harmless split from a logical page change.
    async fn validate_scans_inner(
        &self,
        accesses: &AccessSet,
        own_lock_holder: Option<&TxId>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        for scan in accesses.range_scans() {
            let current = self
                .resolver
                .scan_coverage(
                    scan.collection(),
                    scan.range(),
                    scan.frontier(),
                    own_lock_holder,
                    Requirement::after(barrier),
                )
                .await?;
            let unchanged = current.len() == scan.covered().len()
                && !current.iter().zip(scan.covered()).any(|(now, observed)| {
                    now.path != observed.path
                        || now.membership_generation != observed.membership_generation
                });
            if unchanged && !self.any_committed(scan.covered(), barrier).await? {
                continue;
            }

            let resolved = self
                .resolver
                .scan_keys_at(
                    scan.collection(),
                    scan.range(),
                    scan.overlay(),
                    own_lock_holder,
                    scan.frontier(),
                    PendingHolders::ProveOrWait,
                    Requirement::after(barrier),
                )
                .await?;
            if resolved.keys() != scan.keys() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Reports whether any recorded membership holder has committed.
    async fn any_committed<'a>(
        &self,
        covered: impl IntoIterator<Item = &'a LeafCoverage>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        for leaf in covered {
            for holder in &leaf.pending_membership {
                if self
                    .mon
                    .tx_status_at(holder, Requirement::after(barrier))
                    .await?
                    == TxCommitStatus::Committed
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests;
