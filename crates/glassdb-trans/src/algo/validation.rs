//! Certification and validation of the reads of a transaction body: whether
//! what the body read still holds at a cut point or after a validation barrier
//! (ADR-024, ADR-032, ADR-097, ADR-099).
//!
//! It decides whether the reads hold, from leaf states, collection records,
//! and transaction statuses.

use std::time::Duration;

use glassdb_concurr::probe;
use glassdb_data::{LogicalKey, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    CollectionRecord, CollectionStore, CurrentnessBarrier, LeafObservation, LeafObservationCheck,
    LockType, MonotonicFloor, NodeSizePolicy, NodeStore, Observation, Requirement, StalenessCutoff,
    StorageError, Timeline, ViewRead,
};

use crate::access::{AccessSet, LeafCoverage, ReadAccess};
use crate::collection_catalog::CollectionCatalog;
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

/// Which cut points a read-only pass of one transaction can use, and how the
/// body of a stale read-only transaction reads. It does not change with an
/// identity renewal.
pub(super) struct ReadBounds {
    /// The staleness cutoff of the cut point of a read-only pass, captured
    /// when the transaction starts (ADR-097, ADR-099).
    cutoff: StalenessCutoff,
    /// The monotonic floor of the stale view that runs the transaction. A
    /// certified read-only pass uses and raises it. Only a stale read-only
    /// transaction has one (ADR-099, ADR-102).
    floor: Option<MonotonicFloor>,
    /// How the body of a stale read-only transaction of a stale view reads:
    /// the first execution at the floor, when the floor is within the bound at
    /// the start of the transaction (ADR-103).
    view_read: Option<ViewRead>,
}

impl ReadBounds {
    /// Returns how the next body execution reads, for a stale read-only
    /// transaction of a stale view. Only the first execution reads at the
    /// floor: a replay follows a cut that the floor could not give, so it
    /// reads the latest states and the floor moves (ADR-103).
    pub(super) fn next_view_read(&mut self) -> Option<ViewRead> {
        let view_read = self.view_read;
        self.view_read = view_read.map(ViewRead::for_replay);
        view_read
    }

    pub(super) fn cutoff(&self) -> StalenessCutoff {
        self.cutoff
    }

    /// Raises the monotonic floor of the stale view after its transaction
    /// validated its reads at `barrier` (ADR-097, ADR-102).
    fn raise_floor(&self, barrier: CurrentnessBarrier) {
        if let Some(floor) = &self.floor {
            floor.raise_to_barrier(barrier);
        }
    }
}

/// How a read-only pass certifies its reads.
enum ReadCertification {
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
    catalog: CollectionCatalog,
    node_size_policy: NodeSizePolicy,
    mon: Monitor,
    timeline: Timeline,
}

impl ReadValidator {
    pub(crate) fn new(
        nodes: NodeStore,
        records: CollectionStore,
        resolver: KeyResolver,
        catalog: CollectionCatalog,
        node_size_policy: NodeSizePolicy,
        mon: Monitor,
        timeline: Timeline,
    ) -> Self {
        Self {
            nodes,
            records,
            resolver,
            catalog,
            node_size_policy,
            mon,
            timeline,
        }
    }

    /// Returns the bounds of a transaction that starts now. Its read-only
    /// passes can use a cut point that follows this call (ADR-099).
    pub(super) fn bounds(&self) -> ReadBounds {
        ReadBounds {
            cutoff: self.timeline.staleness_cutoff(Duration::ZERO),
            floor: None,
            view_read: None,
        }
    }

    /// Returns the bounds of a stale read-only transaction that starts now. It
    /// accepts a cut point no older than `max_staleness` before this call
    /// (ADR-097), and not before `floor`, the monotonic floor of its stale
    /// view (ADR-102).
    pub(super) fn stale_bounds(
        &self,
        max_staleness: Duration,
        floor: MonotonicFloor,
    ) -> ReadBounds {
        let cutoff = self.timeline.staleness_cutoff(max_staleness);
        ReadBounds {
            cutoff,
            view_read: Some(floor.view_read(cutoff)),
            floor: Some(floor),
        }
    }

    /// Reports whether the reads of a read-only pass hold, without locks: at
    /// a cut point, or else at a validation barrier. Raises the monotonic
    /// floor of a stale view when they hold.
    pub(super) async fn certify(
        &self,
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
        bounds: &ReadBounds,
    ) -> Result<bool, TransError> {
        let certification = {
            let _phase = probe::time!("tx.certify_at_cut");
            self.certify_at_cut(accesses, catalog, bounds).await?
        };
        let barrier = match certification {
            ReadCertification::AtCutPoint => return Ok(true),
            ReadCertification::ValidateAt(barrier) => barrier,
        };
        let _phase = probe::time!("tx.optimistic_validation");
        let valid = self
            .validate(accesses, catalog, ValidationContext::Optimistic, barrier)
            .await?;
        if valid {
            bounds.raise_floor(barrier);
        }
        Ok(valid)
    }

    /// Reports whether the key accesses and the directory accesses of a body
    /// still hold at `barrier`, which follows the body.
    ///
    /// With locks held, `catalog` has only the directory reads that the key
    /// locks do not cover (ADR-092).
    pub(super) async fn validate(
        &self,
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
        context: ValidationContext<'_>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        Ok(self.validate_keys(accesses, context, barrier).await?
            && self
                .validate_directories(catalog, context.own_lock_holder(), barrier)
                .await?)
    }

    /// Reports whether the directory reads of a body still hold now, without
    /// its directory changes.
    pub(super) async fn directory_reads_hold(
        &self,
        catalog: &CatalogAccesses,
    ) -> Result<bool, TransError> {
        // Barrier: after the work (the body, and what its caller did after it).
        let barrier = self.timeline.currentness_barrier();
        self.validate_directories(&catalog.clone().into_read_only(), None, barrier)
            .await
    }

    /// Raises the monotonic floor of a stale view after a pass validated its
    /// reads under locks (ADR-097, ADR-102).
    pub(super) fn raise_floor_after_locks(&self, bounds: &ReadBounds) {
        // Barrier: after the work (the validation).
        bounds.raise_floor(self.timeline.currentness_barrier());
    }

    /// Certifies the reads of a read-only pass at a cut point, or returns the
    /// barrier for optimistic validation (ADR-097, ADR-099).
    ///
    /// A pass whose planned cut finds a changed state validates at the barrier
    /// of that cut, so the states that the cut search already checked need no
    /// second check.
    async fn certify_at_cut(
        &self,
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
        bounds: &ReadBounds,
    ) -> Result<ReadCertification, TransError> {
        let floor = bounds.floor.as_ref();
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
        let Some(target) = search.plan(bounds.cutoff, floor) else {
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

    /// Reports whether the directory accesses of a body hold at `barrier`: its
    /// reads, and the preconditions of its changes. `own_lock_holder` is the
    /// transaction when it holds its directory locks.
    async fn validate_directories(
        &self,
        catalog: &CatalogAccesses,
        own_lock_holder: Option<&TxId>,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        self.catalog
            .validate(
                own_lock_holder,
                &catalog.reads,
                &catalog.changes,
                barrier,
                &self.node_size_policy,
            )
            .await
    }

    /// Reports whether the key reads of the body still hold: every read's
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
    async fn validate_keys(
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
