//! Physical preparation, fencing, and reclamation of collections.

use std::collections::BTreeSet;
use std::future::ready;
use std::num::NonZeroUsize;
use std::sync::Arc;

use async_trait::async_trait;
use glassdb_concurr::{RetrySchedule, map_all_bounded};
use glassdb_data::{CollectionAddress, NodeId, ObjectPath, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    BackupMark, CasRetries, CollectionRecord, CollectionStore, Converged, Decision, Fenced,
    LeafBody, Node, NodeStore, Requirement, StorageError, Timeline, YieldRequestStore,
};

use super::{CollectionChange, CollectionOp};
use crate::backup_marks::{BackupMarks, MarkState};
use crate::error::TransError;
use crate::holder_wait::RequesterWait;
use crate::listed_backups::MarkIds;
use crate::monitor::{Monitor, TxFinalStatus};

/// Completes the structural recovery a topology participant with a final status left
/// behind, so a drop can freeze the topology without waiting for the background
/// sweep. The [`Restructurer`](crate::structural::Restructurer) supplies the implementation.
#[async_trait]
pub trait TopologySettler: Send + Sync {
    /// Finishes and releases `id`'s structural work on `collection`. Returns
    /// [`TransError::Retry`] while `id` is not yet final.
    ///
    /// The caller must share the cache that admitted `id` or installed a
    /// topology freeze with `id` still present. This permits completion from
    /// local record evidence after another operation removes the participant.
    async fn settle_topology_participant(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError>;
}

/// Drives collections through preparation, dropping, and cleanup.
#[derive(Clone)]
pub struct CollectionLifecycle {
    records: CollectionStore,
    nodes: NodeStore,
    yield_requests: YieldRequestStore,
    monitor: Monitor,
    marks: BackupMarks,
    timeline: Timeline,
    retry: RetrySchedule,
    fence_parallelism: NonZeroUsize,
    // A drop must outlive every pre-existing topology participant before its
    // commit point, so fencing settles them rather than racing them.
    topology: Arc<dyn TopologySettler>,
}

impl CollectionLifecycle {
    /// Creates collection lifecycle access over the shared stores. A drop
    /// fences at most `fence_parallelism` nodes at the same time.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        records: CollectionStore,
        nodes: NodeStore,
        yield_requests: YieldRequestStore,
        monitor: Monitor,
        marks: BackupMarks,
        timeline: Timeline,
        retry: RetrySchedule,
        fence_parallelism: NonZeroUsize,
        topology: Arc<dyn TopologySettler>,
    ) -> Self {
        Self {
            records,
            nodes,
            yield_requests,
            monitor,
            marks,
            timeline,
            retry,
            fence_parallelism,
            topology,
        }
    }

    /// Returns the requirement of a read after a bounded wait for a holder
    /// that can have left the object (ADR-024).
    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a holder that can have left the object).
        Requirement::after(self.timeline.currentness_barrier())
    }

    /// Creates both objects of every fresh, still-undiscoverable collection.
    pub(crate) async fn prepare_collections(
        &self,
        changes: &[CollectionChange],
    ) -> Result<(), TransError> {
        for change in changes
            .iter()
            .filter(|change| change.op == CollectionOp::Create)
        {
            // Proof: shared local knowledge (rejected create) for both
            // existence checks. These fresh identities belong to this active
            // transaction identity, and a successful create updates this
            // cache.
            if !self
                .records
                .create_record(&change.collection, &CollectionRecord::new())
                .await?
            {
                self.records
                    .load_record(&change.collection, Requirement::ANY)
                    .await
                    .map_err(TransError::from)?;
            }
            if !self
                .nodes
                .create_root(&change.collection, &Node::leaf(LeafBody::new()))
                .await?
            {
                self.nodes
                    .load_root(&change.collection, Requirement::ANY)
                    .await
                    .map_err(TransError::from)?;
            }
        }
        Ok(())
    }

    /// Puts the backup mark `ids` on the record of the fresh collection
    /// `collection` (ADR-126). Only its creator can see the collection, so no
    /// other writer changes the record.
    pub(crate) async fn mark_created(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<(), TransError> {
        // Proof: shared local knowledge (same cache). The creator wrote both
        // objects through this cache.
        let record = self
            .records
            .converge(
                collection,
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut record, _| {
                    ready(Ok::<_, TransError>(
                        if record.backup_mark().map(MarkIds::of) == Some(*ids) {
                            Decision::Done(())
                        } else if record.install_backup_mark(BackupMark::new(ids.instant, ids.copy))
                        {
                            Decision::Write(record, ())
                        } else {
                            Decision::Stop(())
                        },
                    ))
                },
            )
            .await?
            .or_unavailable()?;
        match record {
            Converged::Written { .. } | Converged::Done(()) => Ok(()),
            _ => Err(TransError::other(
                "a created collection has another backup mark or no record",
            )),
        }
    }

    /// Installs drop intents on all nodes of every staged drop.
    pub(crate) async fn install_drop_intents(
        &self,
        id: &TxId,
        changes: &[CollectionChange],
    ) -> Result<(), TransError> {
        for collection in changes
            .iter()
            .filter(|change| change.op == CollectionOp::Drop)
            .map(|change| &change.collection)
        {
            self.freeze_topology(collection, id).await?;
            // Proof: publication and lifecycle (created before seen, nodes
            // outlive links). Completed topology settlement fences abandoned
            // publication, so a late create can only leave an unreachable
            // orphan.
            let nodes = self.nodes.list_node_ids(collection).await?;
            self.fence_nodes(collection, nodes, id).await?;
            self.fence_root(collection, id).await?;
        }
        Ok(())
    }

    /// Clears drop preparation that a transaction no longer needs.
    ///
    /// The transaction must have stopped fencing these collections. A present
    /// state without its intent or freeze must satisfy `requirement`. Owner
    /// cleanup can use `ANY` because it shares the fencing cache; recovery
    /// needs a bound captured after the owner's acknowledgement.
    pub(crate) async fn clear_aborted_drops(
        &self,
        id: &TxId,
        collections: &[CollectionAddress],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let mut changed = false;
        for collection in collections {
            // A structural change names its new nodes before it creates them,
            // so this instance can have cached the absence of a fenced node
            // before its create landed. A listed absence, and the no-change
            // result of each present body below, must meet `requirement`.
            let mut cursor = None;
            loop {
                let page = self
                    .nodes
                    .scan_nodes(collection, cursor.as_ref(), requirement)
                    .await?;
                for (node_id, _) in page.nodes {
                    changed |= self
                        .clear_node_fence(collection, &node_id, id, requirement)
                        .await?;
                }
                match page.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            changed |= self.clear_root_fence(collection, id, requirement).await?;
        }
        Ok(changed)
    }

    /// Reclaims the objects of dropped collections, as [`Self::reclaim`]
    /// does. Returns [`TransError::Retry`] while the record of one of them has
    /// a backup mark that can still have an effect: the copy of that backup
    /// can read the collection (ADR-126).
    pub(crate) async fn reclaim_dropped(
        &self,
        collections: &[CollectionAddress],
        requirement: Requirement,
    ) -> Result<u64, TransError> {
        for collection in collections {
            let observed = self
                .records
                .load_record_state(collection, requirement)
                .await?;
            let Some(mark) = observed.value().and_then(|record| record.backup_mark()) else {
                continue;
            };
            if self.marks.refreshed(&MarkIds::of(mark)).await? != MarkState::Ended {
                return Err(TransError::Retry);
            }
        }
        self.reclaim(collections, requirement).await
    }

    /// Reclaims physical objects for collections no longer discoverable, and
    /// returns how many objects it deleted.
    ///
    /// An absent node, tree root, or collection record must satisfy
    /// `requirement`.
    pub(crate) async fn reclaim(
        &self,
        collections: &[CollectionAddress],
        requirement: Requirement,
    ) -> Result<u64, TransError> {
        // Proof: conditional mutation for each delete of a present body.
        // GC starts after a commit or an acknowledged abort, so the owner and
        // GC can reclaim the same collection at the same time. Each delete
        // therefore retries on the current state of its object until the
        // object is gone (Cleaners only).
        //
        // An in-doubt create of a prepared root or record, or of a node of a
        // structural change, can land after an instance cached its absence. So
        // an absence must meet `requirement`, and GC passes its barrier to find
        // a create that landed before it. A create that lands later leaves an
        // orphan that nothing reads.
        let mut deleted = 0;
        for collection in collections {
            let mut cursor = None;
            loop {
                let page = self
                    .nodes
                    .scan_nodes(collection, cursor.as_ref(), requirement)
                    .await?;
                for (_, observed) in page.nodes {
                    deleted += u64::from(self.nodes.delete_current_node(observed).await?);
                }
                match page.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            deleted += u64::from(self.yield_requests.delete(collection).await?);
            let root = self
                .nodes
                .reads()
                .load_root_state(collection, requirement)
                .await?;
            deleted += u64::from(self.nodes.delete_current_node(root).await?);
            deleted += u64::from(self.delete_current_record(collection, requirement).await?);
        }
        Ok(deleted)
    }

    /// Deletes the current record of `collection`, and returns whether it
    /// existed. An absent record must satisfy `requirement`.
    async fn delete_current_record(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        loop {
            let observed = self
                .records
                .load_record_state(collection, requirement)
                .await?;
            if !observed.exists() {
                return Ok(false);
            }
            match self.records.delete_record(&observed).await {
                Ok(()) => return Ok(true),
                // As for a node, the next load reads the current record.
                Err(StorageError::Precondition) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    async fn freeze_topology(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError> {
        // A freeze adds a holder, so its owner must know whether it can still
        // land (ADR-106).
        let wait = self.monitor.holder_wait().of(id);
        let wait = &wait;
        let frozen = self
            .records
            .converge(
                collection,
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut record, _| async move {
                    if record.topology_freeze() != Some(id)
                        && let Some(holder) = record.topology_freeze().cloned()
                    {
                        match wait.resolve(&holder).await? {
                            // The holder can have left the record (ADR-024).
                            None => return Ok(Decision::Reload(self.fresh())),
                            Some(TxFinalStatus::Committed) => {
                                return Err(TransError::StaleCollection);
                            }
                            Some(TxFinalStatus::Aborted) => {
                                record.remove_topology_freeze(&holder);
                            }
                        }
                    }
                    if record.topology_freeze().is_none() {
                        assert!(record.set_topology_freeze(*id));
                        return Ok(Decision::Advance(record));
                    }
                    if record.topology_freeze() != Some(id) {
                        return Ok(Decision::Reload(Requirement::ANY));
                    }
                    let Some(participant) = record.topology_participants().next().cloned() else {
                        // Proof: shared local knowledge (same cache). This
                        // cache includes our freeze CAS. While this identity
                        // can still commit, the freeze prevents admission, so
                        // participants can only leave.
                        return Ok(Decision::Done(()));
                    };
                    if wait.resolve(&participant).await?.is_none() {
                        return Ok(Decision::Reload(self.fresh()));
                    }
                    self.topology
                        .settle_topology_participant(collection, &participant)
                        .await?;
                    Ok::<_, TransError>(Decision::Wait(Requirement::ANY))
                },
            )
            .await?;
        let frozen = match frozen {
            Fenced::Converged(frozen) => frozen,
            Fenced::InDoubt => {
                return Err(TransError::MutationInDoubt(format!(
                    "topology freeze of {id} on {collection:?}"
                )));
            }
        };
        match frozen {
            Converged::Done(()) => Ok(()),
            Converged::Missing => Err(StorageError::NotFound.into()),
            Converged::Written { .. } | Converged::Stop(()) | Converged::Exhausted => {
                Err(TransError::Retry)
            }
        }
    }

    /// Fences standalone nodes in parallel. Every started fence ends before
    /// this returns, so no intent CAS of `id` runs after it.
    async fn fence_nodes(
        &self,
        collection: &CollectionAddress,
        nodes: Vec<NodeId>,
        id: &TxId,
    ) -> Result<(), TransError> {
        let fenced = map_all_bounded(nodes, self.fence_parallelism, |node_id| async move {
            self.fence_node(collection, &node_id, id).await
        })
        .await;
        // Another error must not hide an intent that can still land, because
        // the owner must then keep the identity pinned (ADR-117).
        match fenced
            .into_iter()
            .filter_map(Result::err)
            .max_by_key(TransError::write_may_land)
        {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn fence_node(
        &self,
        collection: &CollectionAddress,
        node_id: &NodeId,
        id: &TxId,
    ) -> Result<(), TransError> {
        // Proof for a missing node, which needs no intent: publication and
        // lifecycle (created before seen, nodes outlive links). A cached
        // absence of a listed node comes after the reclamation of its
        // collection.
        self.fence(&ObjectPath::tree_node(collection, Some(node_id)), id)
            .await
            .map(|_| ())
    }

    async fn fence_root(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError> {
        if self
            .fence(&ObjectPath::tree_node(collection, None), id)
            .await?
        {
            Ok(())
        } else {
            Err(StorageError::NotFound.into())
        }
    }

    /// Installs the drop intent of `id` on the node at `path`. Returns `false`
    /// when the node is missing.
    async fn fence(&self, path: &ObjectPath, id: &TxId) -> Result<bool, TransError> {
        let wait = self.monitor.holder_wait().of(id);
        let wait = &wait;
        let fenced = self
            .nodes
            .converge(
                path,
                // Proof: shared local knowledge (same cache, final before
                // foreign removal) for an installed intent of `id`.
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut node, _| async move {
                    if node.locks().drop_intent() == Some(id) {
                        return Ok(Decision::Done(()));
                    }
                    // A holder can leave the node before its final status is
                    // known here, so a wait reads the node again (ADR-024).
                    if let Some(holder) = node.locks().drop_intent().cloned() {
                        if !self.resolve_drop_intent_holder(&holder, wait).await? {
                            return Ok(Decision::Reload(self.fresh()));
                        }
                        // The holder is final, so this CAS removes it.
                        node.locks_mut().release_drop_intent(&holder);
                    }
                    if let Some(holder) = self.pending_node_holder(&node, id).await? {
                        return Ok(Decision::Reload(
                            if self.resolve_pending_holder(id, &holder, wait).await? {
                                Requirement::ANY
                            } else {
                                self.fresh()
                            },
                        ));
                    }
                    // The topology freeze has drained structural participants.
                    // This exact-revision rewrite fuses the remaining one-shot
                    // structural exclusion with intent installation: a late node
                    // CAS either lands first and makes us retry, or loses and then
                    // observes the intent. No separate gate is left to recover on
                    // abort.
                    assert!(node.locks_mut().install_drop_intent(*id));
                    Ok::<_, TransError>(Decision::Write(node, ()))
                },
            )
            .await?;
        // A drop intent adds a holder, so its owner must know whether it can
        // still land (ADR-117).
        let fenced = match fenced {
            Fenced::Converged(fenced) => fenced,
            Fenced::InDoubt => {
                return Err(TransError::MutationInDoubt(format!(
                    "drop intent of {id} on {path}"
                )));
            }
        };
        match fenced {
            Converged::Written { .. } | Converged::Done(()) => Ok(true),
            Converged::Missing => Ok(false),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    async fn pending_node_holder(
        &self,
        node: &Node,
        own: &TxId,
    ) -> Result<Option<TxId>, TransError> {
        let mut holders = BTreeSet::new();
        holders.extend(node.locks().structural_gate().holders().iter().cloned());
        holders.extend(node.locks().membership().holders().iter().cloned());
        if let Some(leaf) = node.as_leaf() {
            for entry in leaf.entries() {
                holders.extend(entry.lock_holders().iter().cloned());
            }
        }
        holders.remove(own);
        for holder in holders {
            if matches!(
                self.monitor.tx_status(&holder).await?,
                TxCommitStatus::Pending
            ) {
                return Ok(Some(holder));
            }
        }
        Ok(None)
    }

    /// Waits for an older pending holder of a node, for at most one step of
    /// `wait`, and wounds any other. Returns whether the holder has a final
    /// status.
    ///
    /// Unlike wound-wait, the drop `id` also wounds a holder of equal priority
    /// (ADR-127). Its fences run in parallel, so it can hold one node while it
    /// waits for the holder of another, and that holder can wait for the drop.
    async fn resolve_pending_holder(
        &self,
        id: &TxId,
        holder: &TxId,
        wait: &RequesterWait<'_>,
    ) -> Result<bool, TransError> {
        if holder.older(id) {
            return Ok(wait.final_status(holder).await?.is_some());
        }
        let status = self.monitor.preempt_tx(holder).await?;
        tracing::debug!(
            target: "glassdb::lock",
            tx = %id,
            %holder,
            ?status,
            "drop wounded holder"
        );
        Ok(true)
    }

    /// Establishes that a foreign drop intent can be replaced. Returns `false`
    /// when its holder has no final status after one step of `wait`.
    async fn resolve_drop_intent_holder(
        &self,
        holder: &TxId,
        wait: &RequesterWait<'_>,
    ) -> Result<bool, TransError> {
        match wait.resolve(holder).await? {
            None => Ok(false),
            Some(TxFinalStatus::Committed) => Err(TransError::StaleCollection),
            Some(TxFinalStatus::Aborted) => Ok(true),
        }
    }

    async fn clear_node_fence(
        &self,
        collection: &CollectionAddress,
        node_id: &NodeId,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        self.clear_fence(
            &ObjectPath::tree_node(collection, Some(node_id)),
            id,
            requirement,
        )
        .await?
        .ok_or_else(|| StorageError::NotFound.into())
    }

    /// Removes the drop intent of `id` from the node at `path`. Returns whether
    /// it removed one, or `None` when the node is missing.
    ///
    /// Enumeration can reuse a body from before the fence. So a state without
    /// the intent ends the call only if it satisfies `requirement`. A removal
    /// CAS proves completion itself.
    async fn clear_fence(
        &self,
        path: &ObjectPath,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<Option<bool>, TransError> {
        let cleared = self
            .nodes
            .converge(
                path,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut node, _| {
                    ready(Ok::<_, TransError>(
                        if node.locks_mut().release_drop_intent(id) {
                            Decision::Write(node, ())
                        } else {
                            Decision::Done(())
                        },
                    ))
                },
            )
            .await?
            .or_unavailable()?;
        match cleared {
            Converged::Written { .. } => Ok(Some(true)),
            Converged::Done(()) => Ok(Some(false)),
            Converged::Missing => Ok(None),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    async fn clear_root_fence(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let Some(changed) = self
            .clear_fence(&ObjectPath::tree_node(collection, None), id, requirement)
            .await?
        else {
            return Ok(false);
        };
        // The record needs its own completion evidence, but a cached freeze
        // still permits a removal CAS without a preceding currentness check.
        let unfrozen = self
            .records
            .converge(
                collection,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut record, _| {
                    ready(Ok::<_, TransError>(if record.remove_topology_freeze(id) {
                        Decision::Write(record, ())
                    } else {
                        Decision::Done(())
                    }))
                },
            )
            .await?
            .or_unavailable()?;
        match unfrozen {
            Converged::Written { .. } => Ok(true),
            Converged::Done(()) | Converged::Missing => Ok(changed),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }
}

#[cfg(test)]
mod tests;
