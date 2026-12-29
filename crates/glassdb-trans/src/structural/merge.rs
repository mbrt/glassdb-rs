//! Background merges of underfull nodes into their right sibling (ADR-073).
//!
//! A merge uses the same outer lifecycle as a non-root split. After the Ready
//! transition, one CAS on the target R absorbs the entries of the gated source
//! L and installs a merge reservation. One CAS on L then drains it, which is
//! the linearization point. If the drain cannot land, one CAS on R abandons
//! the merge.

use std::sync::Arc;

use glassdb_data::{CollectionAddress, NodeId, ObjectPath, StructuralIntentId, TxId};
use glassdb_storage::{
    CasRetries, Converged, Decision, LeafBody, LeafObservation, MergeTarget, Node, NodeBody,
    NodeSizePolicy, NodeStore, Requirement, StorageError, Timeline, TreeRouter,
};

use crate::backup_marks::{BackupMarks, MarkState};
use crate::error::TransError;
use crate::listed_backups::MarkIds;
use crate::monitor::Monitor;

use super::change::{Applied, ParentRoute, Prepared};
use super::nodes::StructuralNodeAccess;
use super::policy::{MergeDecision, TopologyDecisions};
use super::reclamation::{ReclamationReporter, reclaim_holder_free_tombstones};
use super::recovery::ReadyChange;
use super::stats::Stats;
use crate::node_locking::NODE_CAS_ATTEMPTS;

/// Safety bound on the right-link hops that the search for a merge target
/// walks past drained nodes, so a malformed chain can never spin the
/// restructurer.
const MAX_TARGET_SEARCH_HOPS: usize = 4096;

/// Why a merge does not go ahead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MergeVeto {
    /// The merged node would be over half of a threshold of a split cause
    /// (ADR-073).
    TooLarge,
    /// The reason does not apply to the nodes.
    NotNeeded,
    /// Another database instance writes one of the two leaves, so the merge
    /// waits for its writers to stop being recent (ADR-088).
    KeptApart,
}

/// Decides which merges are necessary, and writes their nodes.
#[derive(Clone)]
pub(super) struct Merger {
    nodes: NodeStore,
    structural_nodes: StructuralNodeAccess,
    router: TreeRouter,
    timeline: Timeline,
    mon: Monitor,
    marks: BackupMarks,
    // The limits of nodes, which every topology policy keeps.
    sizes: NodeSizePolicy,
    decisions: Arc<dyn TopologyDecisions>,
    stats: Arc<Stats>,
    reclamation: ReclamationReporter,
}

/// Why a node may need a merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MergeReason {
    /// The node is below an underfull threshold.
    Underfull,
    /// Transactions write keys of the leaf and of its right sibling together
    /// (ADR-084).
    WriteSpan,
}

/// The node writes of one merge. The source gate protects them until the
/// drain lands.
pub(super) struct MergePlan {
    left: Node,
    merge: MergeTarget,
    reclaimed: Vec<TxId>,
}

/// A merge target and the state that the merge decision used.
struct TargetState {
    id: NodeId,
    node: Node,
}

impl Merger {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        nodes: NodeStore,
        structural_nodes: StructuralNodeAccess,
        router: TreeRouter,
        timeline: Timeline,
        mon: Monitor,
        marks: BackupMarks,
        sizes: NodeSizePolicy,
        decisions: Arc<dyn TopologyDecisions>,
        stats: Arc<Stats>,
        reclamation: ReclamationReporter,
    ) -> Self {
        Self {
            nodes,
            structural_nodes,
            router,
            timeline,
            mon,
            marks,
            sizes,
            decisions,
            stats,
            reclamation,
        }
    }

    /// Returns the merge target of node `source` if cached state shows it as
    /// an actionable merge source for `reason`. Busy nodes defer the merge, so
    /// that it does not write an intent that the polite gate acquisition would
    /// then cancel.
    pub(super) async fn actionable_target(
        &self,
        collection: &CollectionAddress,
        source: &NodeId,
        reason: MergeReason,
    ) -> Result<Option<NodeId>, TransError> {
        // A stale result only delays the merge. `prepare` decides again with
        // `checked_target`, from the current state under the gate.
        let left = match self
            .nodes
            .load_node(collection, source, Requirement::ANY)
            .await
        {
            Ok((left, _)) => left,
            Err(StorageError::NotFound) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let Some(boundary) = left.high_key().filter(|_| !left.is_drained()) else {
            return Ok(None);
        };
        let Some(target) = self.target(collection, &left, Requirement::ANY).await? else {
            return Ok(None);
        };
        if let Err(veto) = self.need(&left, &target.node, reason) {
            self.count_veto(veto);
            return Ok(None);
        }
        // Merging the children of two parents would leave the left parent
        // routing through the drained node (ADR-073).
        let parent = self
            .router
            .parent_of(collection, left.low_key(), source, Requirement::ANY)
            .await?;
        if !parent
            .as_ref()
            .and_then(|parent| parent.node())
            .is_some_and(|parent| parent.covers(boundary))
        {
            return Ok(None);
        }
        // A merge removes a node that a backup copies (ADR-126).
        if self.backed_up(&left).await? || self.backed_up(&target.node).await? {
            return Ok(None);
        }
        if left.locks().merge_reservation().is_some()
            || target.node.locks().merge_reservation().is_some()
            || self.has_live_holder(&left).await?
            || self.has_live_holder(&target.node).await?
        {
            return Err(TransError::Retry);
        }
        Ok(Some(target.id))
    }

    /// Checks the merge of the gated source `left` again in current state, and
    /// plans its node writes. Holder-free tombstones are removed first
    /// (ADR-062).
    pub(super) async fn prepare(
        &self,
        collection: &CollectionAddress,
        mut left: Node,
        reason: MergeReason,
    ) -> Prepared<MergePlan> {
        let reclaimed = reclaim_holder_free_tombstones(&mut left);
        let target = match self.checked_target(collection, &left, reason).await {
            Ok(Some(checked)) => checked,
            Ok(None) if !reclaimed.is_empty() => {
                return Prepared::ReclaimOnly {
                    node: left,
                    reclaimed,
                };
            }
            Ok(None) => return Prepared::Cancel(Ok(())),
            Err(error) => return Prepared::Cancel(Err(error)),
        };
        let merge = MergeTarget {
            node_id: target.id,
            boundary: left
                .high_key()
                .expect("a merge source has a right sibling")
                .to_vec(),
            generation: target.node.locks().membership_generation(),
        };
        Prepared::Ready {
            change: ReadyChange::Merge(merge.clone()),
            plan: MergePlan {
                left,
                merge,
                reclaimed,
            },
        }
    }

    /// Writes the planned nodes of a merge whose intent `intent` is Ready:
    /// the absorb into the target, the drain of the source `source`, and the
    /// removal of the merge reservation.
    pub(super) async fn apply(
        &self,
        collection: &CollectionAddress,
        source: &NodeId,
        observation: &LeafObservation,
        intent: &StructuralIntentId,
        plan: MergePlan,
    ) -> Result<Applied, TransError> {
        let MergePlan {
            left,
            merge,
            reclaimed,
        } = plan;
        match self.absorb(collection, &merge, &left, intent).await? {
            Some(target_reclaimed) => self.reclamation.record(&target_reclaimed, false),
            None => return Ok(Applied::Stopped),
        }
        let mut drained = left;
        drained.drain(merge.node_id);
        if !self
            .nodes
            .store_node(collection, source, &drained, Some(observation))
            .await?
        {
            // Proof: shared local knowledge (same cache) for the reservation
            // that the absorb CAS set through this store. A drained target or a
            // newer membership generation does not revert (one-way states).
            self.structural_nodes
                .abandon_merge(collection, &merge, intent, Requirement::ANY)
                .await?;
            return Ok(Applied::Stopped);
        }
        self.reclamation.record(&reclaimed, false);
        self.stats.record_merge();
        // Proof: shared local knowledge (same cache). The absorb CAS set the
        // reservation through this store.
        self.structural_nodes
            .remove_merge_reservation(collection, &merge.node_id, intent, Requirement::ANY)
            .await?;
        Ok(Applied::Landed(Some(ParentRoute {
            key: merge.boundary,
            target: merge.node_id,
        })))
    }

    /// Finds the merge target of the gated `left` in current state and checks
    /// the merge decision again. `None` cancels the merge.
    async fn checked_target(
        &self,
        collection: &CollectionAddress,
        left: &Node,
        reason: MergeReason,
    ) -> Result<Option<TargetState>, TransError> {
        if left.is_drained() || left.high_key().is_none() {
            return Ok(None);
        }
        // Barrier: after the work (the gate of `left`).
        let requirement = Requirement::after(self.timeline.currentness_barrier());
        let Some(target) = self.target(collection, left, requirement).await? else {
            return Ok(None);
        };
        // The target already holds the range of `left`, so a peer merged this
        // copy of `left` after it wounded this worker (ADR-107).
        if Some(target.node.low_key()) != left.high_key() {
            return Ok(None);
        }
        if let Err(veto) = self.need(left, &target.node, reason) {
            self.count_veto(veto);
            return Ok(None);
        }
        if self.backed_up(&target.node).await? {
            return Ok(None);
        }
        if target.node.locks().merge_reservation().is_some()
            || self.has_live_holder(&target.node).await?
        {
            return Err(TransError::Retry);
        }
        Ok(Some(target))
    }

    /// Finds the node that receives a merge of `left`: the first node on its
    /// right-link chain that is not drained.
    async fn target(
        &self,
        collection: &CollectionAddress,
        left: &Node,
        requirement: Requirement,
    ) -> Result<Option<TargetState>, TransError> {
        let mut next = left.right_sibling();
        for _ in 0..MAX_TARGET_SEARCH_HOPS {
            let Some(id) = next else {
                return Ok(None);
            };
            let (node, _) = self.nodes.load_node(collection, &id, requirement).await?;
            if !node.is_drained() {
                return Ok(Some(TargetState { id, node }));
            }
            next = node.right_sibling();
        }
        Err(TransError::other(
            "merge target search exceeded the right-link hop bound",
        ))
    }

    /// Reports whether `left` still has the need of `reason`, and whether its
    /// merge with `right` fits. The topology policy decides whether two leaves
    /// merge, and the limits of the merged leaf. The merge compacts both nodes, so their
    /// holder-free tombstones do not count. Only an underfull merge applies to
    /// index nodes.
    fn need(&self, left: &Node, right: &Node, reason: MergeReason) -> Result<(), MergeVeto> {
        let (mut left, mut right) = (left.clone(), right.clone());
        reclaim_holder_free_tombstones(&mut left);
        reclaim_holder_free_tombstones(&mut right);
        let policy = &self.sizes;
        let fits_bytes = left.content_encoded_len() + right.content_encoded_len()
            <= policy.node_soft_max_bytes().min(policy.content_limit()) / 2;
        match (left.body(), right.body()) {
            (NodeBody::Leaf(left_leaf), NodeBody::Leaf(right_leaf)) => {
                let (max_entries, max_inline_bytes) =
                    match self.decisions.merge(&left, &right, reason) {
                        MergeDecision::Within {
                            max_entries,
                            max_inline_bytes,
                        } => (max_entries, max_inline_bytes),
                        MergeDecision::Veto(veto) => return Err(veto),
                    };
                let inline_len = |leaf: &LeafBody| -> usize {
                    leaf.entries().map(|e| e.current.inline_len()).sum()
                };
                let fits = left_leaf.len() + right_leaf.len() <= max_entries
                    && inline_len(left_leaf) + inline_len(right_leaf) <= max_inline_bytes
                    && fits_bytes;
                if fits {
                    Ok(())
                } else {
                    Err(MergeVeto::TooLarge)
                }
            }
            (NodeBody::Index(left), NodeBody::Index(right)) => {
                if reason != MergeReason::Underfull || left.len() >= policy.index_min_children() {
                    Err(MergeVeto::NotNeeded)
                } else if left.len() + right.len() > policy.index_max_children() / 2 || !fits_bytes
                {
                    Err(MergeVeto::TooLarge)
                } else {
                    Ok(())
                }
            }
            _ => Err(MergeVeto::NotNeeded),
        }
    }

    /// Counts each merge that waits for the writers of its leaves.
    fn count_veto(&self, veto: MergeVeto) {
        if veto == MergeVeto::KeptApart {
            self.stats.record_kept_apart();
        }
    }

    /// Reports whether `node` has a backup mark that can still have an effect.
    /// A merge waits for the copy of that backup to end (ADR-126).
    async fn backed_up(&self, node: &Node) -> Result<bool, TransError> {
        let Some(mark) = node.locks().backup_mark() else {
            return Ok(false);
        };
        let state = self.marks.refreshed(&MarkIds::of(mark)).await?;
        Ok(state != MarkState::Ended)
    }

    /// Reports whether a holder of any claim on `node` can still be live.
    async fn has_live_holder(&self, node: &Node) -> Result<bool, TransError> {
        let entry_holders = node
            .as_leaf()
            .into_iter()
            .flat_map(LeafBody::entries)
            .flat_map(|entry| entry.lock_holders());
        let holders = node
            .locks()
            .structural_gate()
            .holders()
            .iter()
            .chain(node.locks().membership().holders())
            .chain(node.locks().drop_intent())
            .chain(entry_holders);
        for holder in holders {
            if !self.mon.tx_status(holder).await?.is_final() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Compacts the merge target, adds the entries of the gated `left` to it,
    /// and installs the merge reservation of `intent`. Returns the writers of
    /// the reclaimed tombstones, or `None` when the merge must stop, with no
    /// absorb CAS that can still land.
    async fn absorb(
        &self,
        collection: &CollectionAddress,
        merge: &MergeTarget,
        left: &Node,
        intent: &StructuralIntentId,
    ) -> Result<Option<Vec<TxId>>, TransError> {
        let absorbed = self
            .nodes
            .converge(
                &ObjectPath::tree_node(collection, Some(&merge.node_id)),
                // Proof: conditional mutation for the write. A stop only
                // delays the merge.
                Requirement::ANY,
                CasRetries::Bounded(NODE_CAS_ATTEMPTS),
                |mut right, _| async move {
                    // Only this absorb installs the reservation of `intent`, so
                    // the reservation shows that its CAS landed, also when its
                    // result was lost (ADR-117). The reclaimed tombstones are
                    // then unknown, and they only feed the statistics.
                    if right.locks().merge_reservation() == Some(intent) {
                        return Ok(Decision::Done(Some(Vec::new())));
                    }
                    // Recovery advances the generation to fence this absorb after
                    // it deleted the intent. A target whose low key is below the
                    // boundary already holds the range of `left` (ADR-107).
                    if right.is_drained()
                        || right.low_key() != merge.boundary.as_slice()
                        || right.locks().membership_generation() != merge.generation
                        || right.locks().drop_intent().is_some()
                        || right.locks().merge_reservation().is_some()
                    {
                        return Ok(Decision::Stop(None));
                    }
                    if self.backed_up(&right).await? {
                        return Ok(Decision::Stop(None));
                    }
                    if let Some(holder) = right.locks().structural_gate().holders().first().cloned()
                    {
                        if !self.mon.tx_status(&holder).await?.is_final() {
                            return Ok(Decision::Stop(None));
                        }
                        right.locks_mut().remove_structural_gate(&holder);
                    }
                    // The CAS expects this exact state of R, so it removes only
                    // tombstones that have no holder when it lands. R's gate is not
                    // necessary for that (ADR-073).
                    let reclaimed = reclaim_holder_free_tombstones(&mut right);
                    right.absorb(left, *intent)?;
                    let policy = &self.sizes;
                    if right.content_encoded_len() > policy.content_limit()
                        || right.encoded_len() > policy.node_max_bytes()
                    {
                        return Ok(Decision::Stop(None));
                    }
                    Ok::<_, TransError>(Decision::Write(right, Some(reclaimed)))
                },
            )
            .await?
            .or_unavailable()?;
        match absorbed {
            Converged::Written { value, .. } | Converged::Done(value) | Converged::Stop(value) => {
                Ok(value)
            }
            Converged::Missing => Err(StorageError::NotFound.into()),
            Converged::Exhausted => Ok(None),
        }
    }
}

impl MergeReason {
    pub(super) fn class(self) -> u8 {
        match self {
            MergeReason::Underfull => 4,
            MergeReason::WriteSpan => 5,
        }
    }
}
