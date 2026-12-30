//! Logical snapshots and validation for collection name-to-ID directories.

use std::collections::{BTreeMap, BTreeSet};

use glassdb_data::{CollectionAddress, CollectionId, TxId};
use glassdb_storage::{
    CollectionRecord, CurrentnessBarrier, LockType, NodeSizePolicy, Requirement, StorageError,
    Timeline,
};

use crate::collection_coordination::{CollectionStateResolver, RecordHolders};
use crate::collections::{
    CollectionChange, CollectionOp, DirectoryEvidence, DirectoryRead, DirectoryReadKind,
    DirectorySnapshot,
};
use crate::error::TransError;

/// Builds and validates semantic views of transactional collection directories.
#[derive(Clone)]
pub(crate) struct CollectionCatalog {
    state: CollectionStateResolver,
    timeline: Timeline,
}

impl CollectionCatalog {
    /// Creates access to transactional collection directories.
    pub(crate) fn new(state: CollectionStateResolver, timeline: Timeline) -> Self {
        CollectionCatalog { state, timeline }
    }

    /// Loads a direct-child directory for a transaction body of the identity
    /// `own`.
    ///
    /// The load does not wait for a pending holder or a pending topology
    /// freeze, and it ignores the holds of `own`. An identity keeps its
    /// directory locks for a body replay, so a wait there could close a wait
    /// cycle (ADR-090). A pending writer has not changed the record yet, so the
    /// snapshot shows the bindings from before its change. A pending drop has
    /// not removed the collection yet. The pending changes of `own` are not in
    /// the record either.
    pub(crate) async fn snapshot(
        &self,
        parent: &CollectionAddress,
        own: &TxId,
    ) -> Result<DirectorySnapshot, TransError> {
        // Callers retain directory reads and mutation preconditions as semantic
        // dependencies. Validation checks them after the body before accepting
        // its outcome, so this snapshot can use cached contents.
        let load = |requirement| {
            self.state
                .load_resolved(parent, Some(own), requirement, RecordHolders::Skip)
        };
        let (record, observed) = match load(Requirement::ANY).await {
            // Barrier: fresh state (a missing record can be a cached absence,
            // and validation does not check it again). Only a bounded absence
            // reports a dropped collection.
            Err(TransError::Storage(StorageError::NotFound | StorageError::StaleCollection)) => {
                load(Requirement::after(self.timeline.currentness_barrier())).await?
            }
            loaded => loaded?,
        };
        // A topology freeze or a directory writer can change the bindings
        // without a new record state, so only a record without them is exact
        // evidence for a cut point.
        let without_holders = record.topology_freeze().is_none()
            && (record.directory_lock().lock_type() == LockType::Read
                || record.directory_lock().holders().is_empty());
        Ok(DirectorySnapshot {
            children: record
                .children()
                .map(|(name, id)| (name.clone(), id))
                .collect(),
            generation: record.directory_generation(),
            evidence: DirectoryEvidence(without_holders.then_some(observed)),
        })
    }

    /// Validates logical directory reads and mutation preconditions.
    pub(crate) async fn validate(
        &self,
        id: Option<&TxId>,
        reads: &[DirectoryRead],
        changes: &[CollectionChange],
        barrier: CurrentnessBarrier,
        node_size_policy: &NodeSizePolicy,
    ) -> Result<bool, TransError> {
        // Without locks, the reads can serialize before a pending writer or a
        // pending drop of the directory (ADR-120). Under locks, validation can
        // still find the topology freeze of a pending drop, which can wait for
        // a lock of this transaction. So the wait follows the priority
        // (ADR-135).
        let requirement = Requirement::after(barrier);
        let wait = self.state.holder_wait();
        let requester = id.map(|id| self.state.holder_wait().of(id));
        let pending = match &requester {
            None => RecordHolders::SkipIfPendingAt(requirement, &wait),
            Some(requester) => RecordHolders::WoundWait(requester),
        };
        let mut records = BTreeMap::<CollectionAddress, CollectionRecord>::new();
        let mut dropped = BTreeSet::new();
        for parent in reads
            .iter()
            .map(|read| &read.parent)
            .chain(changes.iter().map(|change| &change.parent))
        {
            if !records.contains_key(parent) && !dropped.contains(parent) {
                let record = match self
                    .state
                    .load_resolved(parent, id, requirement, pending)
                    .await
                {
                    Ok((record, _)) => record,
                    // A removed name can invalidate this body even if a later
                    // directory read refers to the dropped collection. Check
                    // the surviving directories before returning that error.
                    Err(
                        TransError::StaleCollection
                        | TransError::Storage(StorageError::StaleCollection),
                    ) => {
                        dropped.insert(parent.clone());
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                records.insert(parent.clone(), record);
            }
        }

        for read in reads {
            // A committed drop removes the binding of its collection and
            // advances the generation of its parent. The records do not
            // resolve atomically, so a parent's record can predate a drop that
            // the resolution of the child found. Such a record cannot prove
            // the reads of the bindings that the drop removed.
            let is_dropped = |child: CollectionId| {
                dropped.contains(&CollectionAddress::from_db_prefix(
                    read.parent.db_prefix_component().clone(),
                    child,
                ))
            };
            let record = records.get(&read.parent);
            let valid = match &read.kind {
                DirectoryReadKind::Entry { name, collection } => {
                    !collection.is_some_and(is_dropped)
                        && record.is_none_or(|record| record.child(name) == *collection)
                }
                DirectoryReadKind::Listing { generation } => record.is_none_or(|record| {
                    record.directory_generation() == *generation
                        && !record.children().any(|(_, child)| is_dropped(child))
                }),
            };
            if !valid {
                return Ok(false);
            }
        }
        for change in changes {
            if let Some(record) = records.get(&change.parent)
                && record.child(&change.name) != change.expected
            {
                return Ok(false);
            }
        }
        if !dropped.is_empty() {
            return Err(TransError::StaleCollection);
        }
        for change in changes {
            let record = records
                .get_mut(&change.parent)
                .expect("every changed directory was loaded above");
            match change.op {
                CollectionOp::Create => {
                    if !record.add_child(change.name.clone(), change.collection.id())? {
                        return Ok(false);
                    }
                }
                CollectionOp::Drop => {
                    if record.remove_child(&change.name) != Some(change.collection.id()) {
                        return Ok(false);
                    }
                }
            }
        }
        for parent in changes.iter().map(|change| &change.parent) {
            if !Self::directory_fits(&records[parent], node_size_policy) {
                return Err(TransError::InvalidInput(
                    "subcollection directory exceeds the collection-record size limit".into(),
                ));
            }
        }
        Ok(true)
    }

    fn directory_fits(record: &CollectionRecord, policy: &NodeSizePolicy) -> bool {
        record.content_encoded_len() <= policy.content_limit()
            && record.encoded_len() <= policy.node_max_bytes()
    }
}

#[cfg(test)]
mod tests;
