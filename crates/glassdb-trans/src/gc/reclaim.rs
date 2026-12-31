//! The check and the reclamation of one transaction record.
//!
//! Candidates record the keys and locks that can reference their transaction
//! identity. GC checks these recorded references instead of scanning every leaf
//! (ADR-022). A committed record stays live while a reference names it.
//!
//! GC skips missing, pending, and wounded records (ADR-071). It filters
//! committed and acknowledged aborted candidates by durable status and the
//! retention period before capturing the currentness barrier of their reference
//! checks. Cached leaf contents from before eligibility cannot rule out a
//! reference (ADR-079). Pinned wounds stay until owner acknowledgement
//! (ADR-059). GC acknowledges for the owner only a wound of an identity that
//! retired in this instance without a record, from the proof that `Monitor`
//! keeps. For an identity that this instance pinned, or wounded after its
//! lease expired, GC releases once the lock set that `Monitor` kept, and the
//! record stays pinned.
//!
//! Lock reclamation uses the locker's coordinator-backed operations (ADR-029),
//! so GC does not issue its own leaf mutations.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use glassdb_concurr::{probe, rt};
use glassdb_data::{CollectionAddress, LogicalKey, TxId};
use glassdb_storage::transaction::{
    TxCollectionOp, TxCommitStatus, TxLock, TxRecord, TxRecordState, TxRecordStore,
};
use glassdb_storage::{
    CurrentnessBarrier, NodeStore, Observation, Requirement, StorageError, StructuralIntentStore,
    Timeline, TreeRouter,
};

use crate::collections::CollectionLifecycle;
use crate::error::TransError;
use crate::listed_backups::ListedBackups;
use crate::mark_rules::MarkRules;
use crate::monitor::{Monitor, ProtocolTiming};
use crate::structural::TopologyMembership;
use crate::tlocker::Locker;

// The delay before GC checks again a record that a backup can still read.
// Each check repeats the reference check, so a short delay repeats work
// during a long copy. A long delay keeps the records for longer after the
// copy ends. 2 s is short compared to the retention period.
const COPY_PIN_DELAY: Duration = Duration::from_secs(2);

/// Result of the status read of a candidate.
pub(super) enum Checked {
    /// The status read already completed the check.
    Done(GcOutcome),
    Ready(Reclaimable),
}

/// A candidate that GC can reclaim if no leaf references it. Only
/// [`Reclaimer::check`] makes one, so its barrier always follows the status read.
pub(super) struct Reclaimable {
    tid: TxId,
    observation: Observation<TxRecord>,
    /// The bound of the reads that prove the absence of a reference (ADR-079).
    barrier: CurrentnessBarrier,
}

impl Reclaimable {
    pub(super) fn tid(&self) -> TxId {
        self.tid
    }

    // Fixture: a candidate from a state of the test's choice, for tests that
    // change objects between the status read and the reclamation.
    #[cfg(test)]
    pub(super) fn at(
        tid: TxId,
        observation: Observation<TxRecord>,
        barrier: CurrentnessBarrier,
    ) -> Self {
        Self {
            tid,
            observation,
            barrier,
        }
    }
}

/// Result of a GC candidate check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GcOutcome {
    Retained,
    Missing,
    Deferred(Duration),
    Reclaimed,
    Progress,
}

struct Reclamation {
    complete: bool,
    changed: bool,
}

/// Which leaf-entry field a GC check consults for a recorded key: a
/// written key is referenced while it is the entry's `current_writer`; a locked
/// key while it appears in `locked_by`. Rides along as the per-key payload of
/// [`Reclaimer::entries_referenced`]'s batched leaf load.
enum CheckKind {
    Writer,
    Holder,
}

/// Decides whether GC can delete a transaction record, and releases the effects
/// that the record names. It knows nothing about hints, scans, or budgets.
#[derive(Clone)]
pub(crate) struct Reclaimer {
    tx_records: TxRecordStore,
    structural_intents: StructuralIntentStore,
    collection_lifecycle: CollectionLifecycle,
    router: TreeRouter,
    locker: Locker,
    topology: TopologyMembership,
    monitor: Monitor,
    timeline: Timeline,
    backups: ListedBackups,
    marks: MarkRules,
    // Where this clone counts its estimated writes. Background GC spends
    // them from its budget; full GCs count them only so that GC earns no
    // budget from them.
    own_writes: Arc<AtomicU64>,
}

impl Reclaimer {
    /// Creates a reclaimer with a write counter of its own.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        tx_records: TxRecordStore,
        nodes: NodeStore,
        structural_intents: StructuralIntentStore,
        timeline: Timeline,
        locker: Locker,
        topology: TopologyMembership,
        collection_lifecycle: CollectionLifecycle,
        monitor: Monitor,
        backups: ListedBackups,
        marks: MarkRules,
    ) -> Self {
        Self {
            tx_records,
            structural_intents,
            collection_lifecycle,
            router: TreeRouter::new(nodes, NonZeroUsize::MIN),
            locker,
            topology,
            monitor,
            timeline,
            backups,
            marks,
            own_writes: Arc::default(),
        }
    }

    /// Returns the same reclaimer, which counts its writes in `own_writes`.
    pub(super) fn counting_into(&self, own_writes: Arc<AtomicU64>) -> Self {
        Self {
            own_writes,
            ..self.clone()
        }
    }

    pub(super) fn timing(&self) -> ProtocolTiming {
        self.monitor.protocol_timing()
    }

    /// Reads the status of `tid`, and reports whether its durable state and
    /// retention period permit reclamation.
    pub(super) async fn check(&self, tid: &TxId) -> Result<Checked, TransError> {
        let _phase = probe::time!("gc.check");
        // Barrier: fresh state (the status of a candidate). A cached committed
        // or aborted status is final, so the read serves it without a check.
        // The barrier applies to the states that can change: a stale absence
        // would report the candidate missing, and a stale pending or wounded
        // state would decide its outcome.
        let barrier = self.timeline.currentness_barrier();
        // GC needs exact durable evidence for reclamation. A status cached
        // without its record cannot authorize deletion, and absence must not
        // create a wound merely because a scan or hint named an ID.
        let mut status = self
            .tx_records
            .commit_status_at(tid, Requirement::after(barrier))
            .await?;
        match TxRecordState::from_observation(&status.observation) {
            TxRecordState::Missing => return Ok(Checked::Done(GcOutcome::Missing)),
            TxRecordState::Pending => return Ok(Checked::Done(GcOutcome::Retained)),
            // A wound stays pinned, unless this instance retired the identity
            // with a proof and so acknowledges for its owner (ADR-059). The
            // acknowledgement restarts the retention period.
            TxRecordState::Wounded | TxRecordState::BlindWounded => {
                match self
                    .monitor
                    .acknowledge_retired_wound(tid, &status.observation)
                    .await?
                {
                    Some(aborted) => status = aborted,
                    None => {
                        return Ok(Checked::Done(
                            self.release_pinned_locks(tid, barrier).await?,
                        ));
                    }
                }
            }
            TxRecordState::Committed | TxRecordState::Aborted => {}
        }
        // GC safety does not depend on the retention period (ADR-079), so a
        // likely age is enough.
        let age = status
            .last_update
            .map_or(Duration::MAX, rt::WallTime::likely_age);
        let left = self.timing().retention_period().saturating_sub(age);
        if !left.is_zero() {
            return Ok(Checked::Done(GcOutcome::Deferred(left)));
        }
        // Barrier: after the proving read (the status read). A leaf state from
        // after it shows each reference of this record (ADR-079).
        let barrier = self.timeline.currentness_barrier();
        Ok(Checked::Ready(Reclaimable {
            tid: *tid,
            observation: status.observation,
            barrier,
        }))
    }

    /// Reclaims a candidate after checking its recorded references.
    pub(super) async fn reclaim(&self, candidate: &Reclaimable) -> Result<GcOutcome, TransError> {
        let _phase = probe::time!("gc.reclaim");
        let Reclaimable {
            tid,
            observation: observed,
            barrier,
        } = candidate;
        let barrier = *barrier;
        let record = observed
            .value()
            .ok_or_else(|| StorageError::other("GC candidate has no transaction record"))?;
        if let Some(copy) = &record.copy_identity {
            // Marks name the identities of a backup, and they stay after its
            // copy ends (ADR-126). So, as for a lock, the record stays while an
            // object can name it.
            if self.backups.lists(copy).await? {
                return Ok(GcOutcome::Retained);
            }
            // A missing instant record means that the snapshot ended (ADR-133),
            // so the record stays until then.
            if copy != tid && !self.marks.copy_identity_ended(copy).await? {
                return Ok(GcOutcome::Deferred(COPY_PIN_DELAY));
            }
        }
        match record.status {
            TxCommitStatus::Committed => {
                self.reclaim_committed(tid, record, observed, barrier).await
            }
            TxCommitStatus::Aborted => self.reclaim_aborted(tid, record, observed, barrier).await,
            TxCommitStatus::Pending | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded => {
                Ok(GcOutcome::Retained)
            }
        }
    }

    /// Releases the lock set that this instance kept when it pinned `tid` as
    /// wounded, until one release completes. The record stays pinned, and GC
    /// does not check its resources after that (ADR-071).
    async fn release_pinned_locks(
        &self,
        tid: &TxId,
        barrier: CurrentnessBarrier,
    ) -> Result<GcOutcome, TransError> {
        let Some(locks) = self.monitor.pinned_locks(tid) else {
            return Ok(GcOutcome::Retained);
        };
        let reclaimed = self.release_locks(tid, &locks, barrier).await?;
        if reclaimed.changed {
            self.count_writes(locks.len() as u64);
        }
        if reclaimed.complete {
            self.monitor.forget_pinned_locks(tid);
        }
        Ok(GcOutcome::from_progress(reclaimed.changed))
    }

    /// Adds to the estimate of the writes of GC. The estimate is about
    /// one write for each object that a check changed or deleted.
    fn count_writes(&self, writes: u64) {
        self.own_writes.fetch_add(writes, Ordering::Relaxed);
    }

    /// Adds an estimate of the lock releases of a check: one write for each
    /// recorded lock, when the check changed anything. Collection deletes are
    /// counted where they happen.
    fn count_lock_writes(&self, record: &TxRecord, changed: bool) {
        if changed {
            self.count_writes(record.locks.len() as u64);
        }
    }

    /// Deletes the objects of `collections`, and reports whether it deleted
    /// any. Each deleted object is a GC write. Deletes before an error are not
    /// counted, which the rough estimate accepts.
    async fn reclaim_collections(
        &self,
        collections: &[CollectionAddress],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let deleted = self
            .collection_lifecycle
            .reclaim(collections, requirement)
            .await?;
        self.count_writes(deleted);
        Ok(deleted > 0)
    }

    /// A committed candidate past its retention period is deleted only once its complete
    /// record proves it unreferenced. Any recorded write still pointed at by a
    /// `current_writer`, or a held lock on a key that it wrote (the
    /// commit→write-back gap), keeps it. Those locks become `current_writer`
    /// through write-back, never through GC. GC releases the other locks, which
    /// hold no value, before it deletes the record (ADR-095).
    async fn reclaim_committed(
        &self,
        tid: &TxId,
        record: &TxRecord,
        observation: &Observation<TxRecord>,
        barrier: CurrentnessBarrier,
    ) -> Result<GcOutcome, TransError> {
        // Collection effects are independent of the transaction record's value
        // reachability. A crash after the commit point must not leave a dropped
        // collection forever merely because this same record stores a live value
        // in another collection.
        // Proof: conditional mutation. Only an applied removal goes into
        // `removed_directories`. A skip from a stale state only delays work,
        // because the bounded phase below handles the remaining directories.
        let removed_directories = self
            .locker
            .collections()
            .recover_write_back(
                tid,
                &record.collection_changes,
                &record.locks,
                Requirement::ANY,
            )
            .await?;
        let mut changed = !removed_directories.is_empty();
        let dropped = record
            .collection_changes
            .iter()
            .filter(|change| change.op == TxCollectionOp::Drop)
            .map(|change| change.collection.clone())
            .collect::<Vec<_>>();
        let active_created = record
            .collection_changes
            .iter()
            .filter(|change| change.op == TxCollectionOp::Create)
            .map(|change| change.collection.clone())
            .collect::<BTreeSet<_>>();
        let unused_prepared = record
            .prepared_collections
            .iter()
            .filter(|collection| !active_created.contains(*collection))
            .cloned()
            .collect::<Vec<_>>();
        // The drop fenced these objects, but this instance can have cached the
        // absence of one of them before its create landed. A structural change
        // names its new nodes before it creates them, and a recovery of the
        // change can read them. So an absence must meet the barrier, or the
        // node keeps a drop intent after GC deleted this record.
        let deleted = self
            .collection_lifecycle
            .reclaim_dropped(&dropped, Requirement::after(barrier))
            .await?;
        self.count_writes(deleted);
        changed |= deleted > 0;
        // An in-doubt create of a prepared object can land after this
        // instance cached its absence.
        changed |= self
            .reclaim_collections(&unused_prepared, Requirement::after(barrier))
            .await?;
        if self.entries_referenced(tid, record, barrier).await? {
            return Ok(GcOutcome::from_progress(changed));
        }
        // This bounded phase comes after the early return above. If it moved
        // before the early return, each check of a record that still stores
        // live values would read all of its directories.
        // The original record's entry references are clear. Applied directory
        // write-back proves removal even after cache eviction: this
        // committed identity cannot acquire those holders again. Keep every
        // other directory, the locks on keys that it did not write, and all
        // membership/topology obligations.
        let written = written_keys(record);
        let mut remaining: Vec<_> = record
            .locks
            .iter()
            .filter(|lock| match lock {
                TxLock::Key { key, .. } => !written.contains(key),
                TxLock::Directory { collection, .. } => !removed_directories.contains(collection),
                _ => true,
            })
            .cloned()
            .collect();
        changed |= !self
            .locker
            .collections()
            .recover_write_back(
                tid,
                &record.collection_changes,
                &remaining,
                Requirement::after(barrier),
            )
            .await?
            .is_empty();
        // Successful bounded completion proves every submitted directory clear,
        // including no-ops. The returned progress set alone is not that proof.
        remaining.retain(|lock| !matches!(lock, TxLock::Directory { .. }));
        let released = self.release_locks(tid, &remaining, barrier).await?;
        changed |= released.changed;
        self.count_lock_writes(record, changed);
        if !released.complete {
            return Ok(GcOutcome::from_progress(changed));
        }
        // A backup can still read this record through an instant body, which
        // the reference check above does not read (ADR-126). The reference
        // checks of an epoch run together, so the cached store shares one
        // fresh registry read among them.
        let copy_reads = !record.writes.is_empty() || !record.collection_changes.is_empty();
        if copy_reads && self.backups.copy_in_progress().await? {
            return Ok(GcOutcome::Deferred(COPY_PIN_DELAY));
        }
        self.tx_records.delete(observation).await?;
        self.count_writes(1);
        Ok(GcOutcome::Reclaimed)
    }

    /// An acknowledged aborted candidate holds no value. Past its retention
    /// period, release its recorded effects and delete it. The
    /// anti-resurrection proof is the owner's acknowledgement, not elapsed time.
    async fn reclaim_aborted(
        &self,
        tid: &TxId,
        record: &TxRecord,
        observation: &Observation<TxRecord>,
        barrier: CurrentnessBarrier,
    ) -> Result<GcOutcome, TransError> {
        let reclaimed = self.reclaim_aborted_effects(tid, record, barrier).await?;
        self.count_lock_writes(record, reclaimed.changed);
        if !reclaimed.complete {
            return Ok(GcOutcome::from_progress(reclaimed.changed));
        }
        self.tx_records.delete(observation).await?;
        self.count_writes(1);
        Ok(GcOutcome::Reclaimed)
    }

    async fn reclaim_aborted_effects(
        &self,
        tid: &TxId,
        record: &TxRecord,
        barrier: CurrentnessBarrier,
    ) -> Result<Reclamation, TransError> {
        let mut reclaimed = self.release_locks(tid, &record.locks, barrier).await?;
        if !reclaimed.complete {
            return Ok(reclaimed);
        }
        let drops = record
            .collection_changes
            .iter()
            .filter(|change| change.op == TxCollectionOp::Drop)
            .map(|change| change.collection.clone())
            .collect::<Vec<_>>();
        reclaimed.changed |= self
            .collection_lifecycle
            .clear_aborted_drops(tid, &drops, Requirement::after(barrier))
            .await?;
        reclaimed.changed |= self
            // As for the unused prepared collections of a committed record.
            .reclaim_collections(&record.prepared_collections, Requirement::after(barrier))
            .await?;
        Ok(reclaimed)
    }

    /// Reports whether any key that the candidate wrote still names its
    /// transaction identity, as `current_writer` or in `locked_by`. Checking
    /// only the recorded set is equivalent to scanning every leaf, because an
    /// entry can name the identity only if that transaction put it there.
    ///
    /// The recorded keys are routed to their leaves by descent
    /// ([`TreeRouter::route_keys_checking_leaf`]) so each touched leaf is fetched
    /// once — a write and its write-lock name the same key, and sibling keys
    /// share a leaf, so a per-key load would re-read the same leaf several times
    /// per candidate. Each key carries the [`CheckKind`] that says which field
    /// to inspect.
    async fn entries_referenced(
        &self,
        tid: &TxId,
        record: &TxRecord,
        barrier: CurrentnessBarrier,
    ) -> Result<bool, TransError> {
        // A lock on a key that the candidate did not write holds no value, so
        // GC releases it instead (ADR-095).
        let written = written_keys(record);
        let mut items: Vec<(LogicalKey, CheckKind)> = record
            .writes
            .iter()
            .map(|write| (write.key.clone(), CheckKind::Writer))
            .collect();
        for lock in &record.locks {
            if let TxLock::Key { key, .. } = lock
                && written.contains(key)
            {
                items.push((key.clone(), CheckKind::Holder));
            }
        }

        let mut by_collection = std::collections::BTreeMap::new();
        for (key, kind) in items {
            by_collection
                .entry(key.collection().clone())
                .or_insert_with(Vec::new)
                .push((key, kind));
        }
        for items in by_collection.into_values() {
            // Stale indexes remain usable routing hints: right links correct
            // split placement, and the terminal leaf must meet the GC bound.
            // Committed keys name collections created before commit; children
            // are created before their links are published. Neither identity
            // is reused, and published nodes remain until collection reclamation.
            // Recovery fences the split source before probing unpublished nodes.
            // Thus an old absence cannot hide a later live route.
            let groups = match self
                .router
                .route_keys_checking_leaf(items, Requirement::after(barrier))
                .await
            {
                Ok(groups) => groups,
                // Reclaiming a collection removes every reference it could
                // contain; its absent tree is therefore negative evidence.
                Err(StorageError::NotFound | StorageError::StaleCollection) => continue,
                Err(error) => return Err(error.into()),
            };
            for group in groups {
                let Some(leaf) = group.node().and_then(|node| node.as_leaf()) else {
                    continue;
                };
                for (raw_key, kind) in &group.keys {
                    let referenced = match kind {
                        CheckKind::Writer => {
                            leaf.lookup(raw_key).and_then(|e| e.current.writer()) == Some(tid)
                        }
                        CheckKind::Holder => {
                            leaf.lookup(raw_key).is_some_and(|e| e.is_locked_by(tid))
                        }
                    };
                    if referenced {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Reclaims recorded locks while retaining unresolved structural recovery.
    async fn release_locks(
        &self,
        tid: &TxId,
        locks: &[TxLock],
        barrier: CurrentnessBarrier,
    ) -> Result<Reclamation, TransError> {
        let mut changed = self
            .locker
            .release(tid, locks, Requirement::after(barrier))
            .await?;
        let topology: BTreeSet<_> = locks
            .iter()
            .filter_map(|lock| match lock {
                TxLock::TopologyParticipant { collection } => Some(collection),
                _ => None,
            })
            .collect();
        for collection in topology {
            let records = self
                .structural_intents
                .discover_for_participant(
                    collection.db_prefix_component(),
                    tid,
                    Requirement::after(barrier),
                )
                .await?;
            if !records.is_empty() {
                return Ok(Reclamation {
                    complete: false,
                    changed,
                });
            }
            changed |= self
                .topology
                .leave(
                    collection,
                    std::slice::from_ref(tid),
                    Requirement::after(barrier),
                )
                .await?;
        }
        Ok(Reclamation {
            complete: true,
            changed,
        })
    }
}

/// The keys that a committed record wrote.
fn written_keys(record: &TxRecord) -> BTreeSet<&LogicalKey> {
    record.writes.iter().map(|write| &write.key).collect()
}

impl GcOutcome {
    fn from_progress(changed: bool) -> Self {
        if changed {
            Self::Progress
        } else {
            Self::Retained
        }
    }
}
