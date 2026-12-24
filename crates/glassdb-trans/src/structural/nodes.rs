//! Structural-node mutation primitives.

use std::future::ready;

use glassdb_concurr::rt;
use glassdb_data::{CollectionAddress, NodeId, ObjectPath, StructuralIntentId, TxId};
use glassdb_storage::transaction::TxLock;
use glassdb_storage::{
    CasRetries, Converged, Decision, LeafObservation, MergeTarget, Node, NodeStore, Requirement,
};

use crate::error::TransError;
use crate::monitor::{Monitor, OwnerOperation, TxRecoveryManifest};
use crate::node_locking::{GateAcquisition, GateLocker, NODE_CAS_ATTEMPTS};

/// Shares structural-node mutation primitives between structural changes,
/// parent reconciliation, and recovery.
#[derive(Clone)]
pub(super) struct StructuralNodeAccess {
    nodes: NodeStore,
    gates: GateLocker,
    mon: Monitor,
}

impl StructuralNodeAccess {
    pub(super) fn new(nodes: NodeStore, gates: GateLocker, mon: Monitor) -> Self {
        Self { nodes, gates, mon }
    }

    /// Returns the structural-gate locking interface.
    pub(super) fn gates(&self) -> &GateLocker {
        &self.gates
    }

    /// Starts the worker `id`, which gates the node `node_id` of
    /// `collection`. The record of the worker lists the gate before the gate
    /// CAS (ADR-117). The worker runs under its owner operation, which
    /// [`Self::end_worker`] settles. A worker that cannot start is finalized
    /// at once.
    pub(super) async fn begin_owned_worker(
        &self,
        id: &TxId,
        collection: &CollectionAddress,
        node_id: Option<&NodeId>,
    ) -> Result<OwnerOperation, TransError> {
        let manifest = TxRecoveryManifest {
            locks: vec![TxLock::StructuralGate {
                collection: collection.clone(),
                node: node_id.copied(),
            }],
            ..TxRecoveryManifest::default()
        };
        let started = match self.mon.begin_persisted_tx(id, manifest).await {
            Ok(()) => self.mon.begin_owner_operation(id),
            Err(error) => Err(error),
        };
        if started.is_err() {
            self.finalize_worker(id).await;
        }
        started
    }

    /// Wakes the local requests that wait for the worker `id`, because its gate
    /// probably left the node. A gate that stayed costs each of them one read.
    pub(super) fn note_gate_exit(&self, id: &TxId) {
        self.mon.note_holder_exit(id);
    }

    /// Settles the owner operation of a worker from
    /// [`Self::begin_owned_worker`] after its work ended with `result`, and
    /// finalizes its record. If a gate CAS of the worker can still land, the
    /// worker is aborted as pinned, so that GC keeps its record (ADR-117).
    pub(super) async fn end_worker<T>(
        &self,
        owner: OwnerOperation,
        result: &Result<T, TransError>,
    ) {
        let id = *owner.id();
        let may_land = result.as_ref().is_err_and(TransError::write_may_land);
        owner.settle(may_land);
        if !may_land {
            self.finalize_worker(&id).await;
            return;
        }
        if let Err(error) = self.mon.abort_owned_tx(&id).await {
            tracing::debug!(
                target: "glassdb::restructurer",
                error = %error,
                "abandoning structural worker failed"
            );
        }
    }

    /// Gives the record of the worker `id` its final status, with its gate
    /// claim, so that GC releases the gate before it deletes the record. If
    /// the final write fails, the worker hands `id` to the owner abort, as a
    /// transaction does.
    async fn finalize_worker(&self, id: &TxId) {
        let Err(error) = self.mon.finish_persisted_tx(id).await else {
            return;
        };
        tracing::debug!(
            target: "glassdb::restructurer",
            identity = %id,
            error = %error,
            "finalizing structural worker failed"
        );
        if let Err(error) = self.mon.abort_owned_tx(id).await {
            tracing::debug!(
                target: "glassdb::restructurer",
                identity = %id,
                error = %error,
                "aborting structural worker failed"
            );
        }
    }

    /// Registers a new worker identity and acquires one node's structural gate
    /// under wound-wait, under the owner operation of the worker, which
    /// [`Self::finish_gated_worker`] settles.
    ///
    /// `None` reports that the gate was not taken — contention, a wait, or a
    /// lost CAS — and that the worker already ended, so the caller can retry
    /// without cleanup of its own. An error ends it likewise.
    pub(super) async fn begin_gated_worker(
        &self,
        collection: &CollectionAddress,
        node_id: Option<&NodeId>,
    ) -> Result<Option<(OwnerOperation, Node, LeafObservation)>, TransError> {
        let id = TxId::new_at(rt::system_now());
        let owner = self.begin_owned_worker(&id, collection, node_id).await?;
        let acquired = self
            .gates
            .acquire_gate(collection, node_id, &id, GateAcquisition::WoundWait)
            .await;
        match acquired {
            Ok(Some((node, observation))) => Ok(Some((owner, node, observation))),
            acquired => {
                self.end_worker(owner, &acquired).await;
                acquired.map(|_| None)
            }
        }
    }

    /// Compare-and-swaps `node` over the object `observation` was taken from,
    /// reporting the observation of the state it installed.
    pub(super) async fn store_structural_node(
        &self,
        node: &Node,
        observation: &LeafObservation,
    ) -> Result<Option<LeafObservation>, TransError> {
        Ok(self
            .nodes
            .store_node_at(observation.path(), node, observation)
            .await?)
    }

    /// Makes sure that the merge of `intent` into `target` never takes effect,
    /// once its drain can no longer land (ADR-073). If the absorb landed, it
    /// reverts it. If not, it advances the target's membership generation
    /// when the absorb could still land, because the absorb requires the
    /// generation recorded in the intent.
    ///
    /// A target state that needs no change ends the call only if it satisfies
    /// `proof`.
    pub(super) async fn abandon_merge(
        &self,
        collection: &CollectionAddress,
        target: &MergeTarget,
        intent: &StructuralIntentId,
        proof: Requirement,
    ) -> Result<(), TransError> {
        self.update_node(collection, &target.node_id, proof, |node| {
            if node.abandon_merge(intent, &target.boundary) {
                return true;
            }
            if node.is_drained() || node.locks().membership_generation() != target.generation {
                return false;
            }
            let mut locks = node.locks().clone();
            locks.advance_membership_generation();
            node.set_locks(locks);
            true
        })
        .await
    }

    /// Removes the merge reservation of `intent` from node `node_id`, if
    /// present. A state without the reservation ends the call only if it
    /// satisfies `proof`.
    pub(super) async fn remove_merge_reservation(
        &self,
        collection: &CollectionAddress,
        node_id: &NodeId,
        intent: &StructuralIntentId,
        proof: Requirement,
    ) -> Result<(), TransError> {
        self.update_node(collection, node_id, proof, |node| {
            node.locks_mut().release_merge_reservation(intent)
        })
        .await
    }

    /// Releases the structural gate of a worker from
    /// [`Self::begin_gated_worker`] and ends the worker.
    ///
    /// A release CAS removes a holder, so it needs no pin, and the owner
    /// operation ends as complete (ADR-106).
    pub(super) async fn finish_gated_worker(
        &self,
        collection: &CollectionAddress,
        node_id: Option<&NodeId>,
        owner: OwnerOperation,
    ) -> Result<(), TransError> {
        let id = *owner.id();
        // Proof: shared local knowledge (same cache, one acquisition). The
        // worker acquired the gate through this cache.
        let release = self
            .gates
            .release_gate(collection, node_id, &id, Requirement::ANY)
            .await
            .map(|_| ());
        self.end_worker(owner, &release).await;
        release
    }

    /// Applies `change` to node `node_id`, retrying on a lost CAS. `change`
    /// returns `false` when the node needs no change, and that state ends the
    /// call only if it satisfies `proof`. A missing node needs no change.
    async fn update_node(
        &self,
        collection: &CollectionAddress,
        node_id: &NodeId,
        proof: Requirement,
        mut change: impl FnMut(&mut Node) -> bool,
    ) -> Result<(), TransError> {
        let updated = self
            .nodes
            .converge(
                &ObjectPath::tree_node(collection, Some(node_id)),
                proof,
                CasRetries::Bounded(NODE_CAS_ATTEMPTS),
                |mut node, _| {
                    ready(Ok::<_, TransError>(if change(&mut node) {
                        Decision::Write(node, ())
                    } else {
                        Decision::Done(())
                    }))
                },
            )
            .await?
            .or_unavailable()?;
        match updated {
            Converged::Written { .. } | Converged::Done(()) | Converged::Missing => Ok(()),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }
}
