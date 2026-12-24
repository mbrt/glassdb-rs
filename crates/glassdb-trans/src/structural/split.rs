//! Background growth of the B-link coordination tree by leaf and node splits
//! (ADR-031).
//!
//! A leaf that crosses its soft cap is halved so no single object becomes a
//! scalability or contention bottleneck. Splitting runs off the hot path in a
//! periodic background task, fed candidates from stored over-cap leaves,
//! capacity rejections, and inline admission misses — never a key-space
//! enumeration.
//!
//! Every split is a sequence of independent, idempotent compare-and-swaps. The
//! split of a non-root leaf first tries to make them in one coordinator round,
//! without a structural gate, with steps 0 and 1 at the same time (ADR-128).
//! The other splits, and a leaf split that loses to other database instances,
//! make them under a one-node structural gate. Before joining collection
//! topology in `_i`, a split writes a `Preparing` intent below its topology
//! participant's `_s` prefix. It then conditionally advances that intent to
//! `Ready`; only then may it link nodes. A lifecycle freeze can therefore find
//! exactly one participant's work and cancel an unadvanced intent:
//!
//! 0. Advance the structural intent with the source observation and split key;
//!    its created-node IDs were reserved while `Preparing`.
//! 1. Create the right sibling (`write_if_not_exists`) holding the upper half
//!    and inheriting the source's former high-key and right-sibling.
//! 2. **Shrink the source in one CAS** — drop the upper half, set high-key to
//!    the split key, link to the sibling. This is the linearization point:
//!    descent now finds the moved keys by stepping right, and a concurrent
//!    locker that retained the pre-shrink observation loses its CAS and
//!    re-routes (ADR-031 coverage re-check).
//! 3. Reconcile the parent with the right-link chain of its children so
//!    future descents skip the right-link hop (ADR-073); recurse when the
//!    parent itself overflows. Purely an optimization — correctness never
//!    depends on it landing.
//!
//! A gated leaf split, including a root-leaf split, acquires its structural gate
//! through the shared [`LeafCoordinator`](crate::leaf_coord::LeafCoordinator),
//! in the same batched CAS stream as data mutations on that leaf. Interior
//! indexes use direct structural CASes. The source shrink (or root rewrite)
//! releases the structural gate inline, so no unlocked post-split state is
//! exposed before a separate release CAS. Once a split has a leaf for itself,
//! holder-free tombstones are removed before the final reason check. The
//! compacted leaf either cancels the split in one CAS or supplies the ordinary
//! recoverable split outputs (ADR-062).
//!
//! The tree root `_r` cannot move (its address is fixed), so when it
//! overflows it splits **in place**: two children are created and the root is
//! rewritten into a two-entry index over them, growing the tree's height while
//! leaving the independent collection record untouched.

use std::sync::Arc;

use glassdb_data::{CollectionAddress, NodeId, ObjectPath, TxId};
use glassdb_storage::{
    BackupMark, IndexNode, LeafObservation, Node, NodeSizePolicy, NodeStore, Requirement,
    StorageError, Timeline, TreeRouter,
};
use tokio::sync::watch;

use crate::backup_marks::{BackupMarks, KnownSide};
use crate::error::TransError;

use super::candidates::{CandidateCause, MaintenanceCandidates};
use super::change::{Applied, ParentRoute, Prepared};
use super::policy::{SplitDecision, TopologyDecisions};
use super::reclamation::{
    ReclamationReporter, is_holder_free_tombstone, reclaim_holder_free_tombstones,
};
use super::recovery::{PreparedIntent, ReadyChange};
use super::stats::Stats;

/// Decides which splits are necessary, and writes their nodes.
#[derive(Clone)]
pub(super) struct Splitter {
    nodes: NodeStore,
    marks: BackupMarks,
    router: TreeRouter,
    timeline: Timeline,
    // Receives the split outputs that are still over their soft cap.
    candidates: MaintenanceCandidates,
    // The limits of nodes, which every topology policy keeps.
    sizes: NodeSizePolicy,
    decisions: Arc<dyn TopologyDecisions>,
    stats: Arc<Stats>,
    reclamation: ReclamationReporter,
    landed: LandedSplits,
}

/// The splits that land in one database instance. A transaction that waits
/// for leaf capacity retries when one lands, and does not wait for its whole
/// backoff.
#[derive(Clone)]
pub(crate) struct LandedSplits {
    sender: Arc<watch::Sender<()>>,
}

/// Waits for the splits that land after it was made.
pub(crate) struct SplitWatch {
    receiver: watch::Receiver<()>,
}

impl LandedSplits {
    pub(super) fn new() -> Self {
        Self {
            sender: Arc::new(watch::Sender::new(())),
        }
    }

    /// Starts to watch for the splits that land from now on.
    pub(crate) fn watch(&self) -> SplitWatch {
        SplitWatch {
            receiver: self.sender.subscribe(),
        }
    }

    fn record(&self) {
        self.sender.send_replace(());
    }
}

impl SplitWatch {
    /// Waits until a split lands that this watch did not return for yet.
    pub(crate) async fn next(&mut self) {
        // The sender closes only when every `LandedSplits` is dropped, and
        // then no split can land any more.
        if self.receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Why a node may need a split.
#[derive(Clone)]
pub(super) enum SplitReason {
    SoftCap,
    Capacity,
    InlinePressure {
        key: Vec<u8>,
        value_len: usize,
    },
    /// This database instance loses leaf CASes on the contended key `key` to
    /// other database instances, so the leaf of the key splits away from
    /// their keys (ADR-085).
    Contention {
        key: Vec<u8>,
    },
}

/// Whether a node still needs the split that its reason asked for.
pub(super) enum SplitNeed {
    Split,
    NotActionable,
    Reroute,
}

/// The node that a split divides.
#[derive(Clone, Copy)]
pub(super) enum SplitTarget<'a> {
    Root,
    NonRoot(&'a NodeId),
}

/// The node writes of one split. The CAS of the source shrink or of the root
/// rewrite lands only on the state that the split was planned from.
// One value exists for each split, and only while it runs, so the size of its
// largest variant costs nothing.
#[allow(clippy::large_enum_variant)]
pub(super) enum SplitPlan {
    NonRoot(SiblingSplit),
    Root {
        left_id: NodeId,
        right_id: NodeId,
        left: Node,
        right: Node,
        index: Node,
        reclaimed: Vec<TxId>,
    },
}

/// The node writes of the split of a non-root node.
pub(super) struct SiblingSplit {
    source_id: NodeId,
    source: Node,
    right_id: NodeId,
    right: Node,
    split_key: Vec<u8>,
    reclaimed: Vec<TxId>,
}

impl SiblingSplit {
    /// Returns the source without the entries that move to the created node.
    pub(super) fn source(&self) -> &Node {
        &self.source
    }

    /// Returns the ID of the node that the split creates.
    pub(super) fn created_id(&self) -> &NodeId {
        &self.right_id
    }
}

impl Splitter {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        nodes: NodeStore,
        marks: BackupMarks,
        router: TreeRouter,
        timeline: Timeline,
        candidates: MaintenanceCandidates,
        sizes: NodeSizePolicy,
        decisions: Arc<dyn TopologyDecisions>,
        stats: Arc<Stats>,
        reclamation: ReclamationReporter,
        landed: LandedSplits,
    ) -> Self {
        Self {
            nodes,
            marks,
            router,
            timeline,
            candidates,
            sizes,
            decisions,
            stats,
            reclamation,
            landed,
        }
    }

    /// Finds the node that a split candidate asks to split: the node of the
    /// candidate, or for a split for a key the leaf that covers the key now.
    /// `None` tells that the candidate is no longer actionable.
    pub(super) async fn locate(
        &self,
        path: &ObjectPath,
        reason: &SplitReason,
    ) -> Result<Option<ObjectPath>, TransError> {
        let (ObjectPath::TreeRoot { collection } | ObjectPath::Node { collection, .. }) = path
        else {
            return Err(TransError::other("split candidate is not a tree node"));
        };
        let Some(key) = reason.key() else {
            return self
                .soft_cap_split_is_actionable(collection, path, reason)
                .await
                .map(|actionable| actionable.then(|| path.clone()));
        };
        // Barrier: fresh state (a missing route discards the split, so a
        // cached absence must not end it).
        let located = match self
            .router
            .route_key(
                collection,
                key,
                Requirement::after(self.timeline.currentness_barrier()),
            )
            .await
        {
            Ok(located) => located,
            Err(StorageError::NotFound) => {
                self.stats.count_discarded_split(reason);
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let target = match &located.path {
            ObjectPath::Node { id, .. } => SplitTarget::NonRoot(id),
            _ => SplitTarget::Root,
        };
        match located
            .node()
            .map(|node| self.need(target, node, reason))
            .unwrap_or(SplitNeed::NotActionable)
        {
            SplitNeed::Split => Ok(Some(located.path)),
            SplitNeed::NotActionable => {
                self.stats.count_discarded_split(reason);
                Ok(None)
            }
            SplitNeed::Reroute => Err(TransError::Retry),
        }
    }

    /// Classifies whether `node`, the node of `target`, still needs the split
    /// represented by `reason`.
    pub(super) fn need(
        &self,
        target: SplitTarget<'_>,
        node: &Node,
        reason: &SplitReason,
    ) -> SplitNeed {
        need_of(&self.decide(target, node, reason))
    }

    /// Checks the split of the source `node` again, which has no foreign
    /// holders. Then plans its node writes into the nodes that `prepared`
    /// reserved. The writes open the gate of `worker`, if the source has one: a
    /// split in a coordinator round has none (ADR-128). Holder-free tombstones
    /// are removed first, and can make the split unnecessary (ADR-062).
    pub(super) fn prepare(
        &self,
        target: SplitTarget<'_>,
        reason: &SplitReason,
        worker: &TxId,
        mut node: Node,
        prepared: &PreparedIntent,
    ) -> Prepared<SplitPlan> {
        let decision = self.decide(target, &node, reason);
        match need_of(&decision) {
            SplitNeed::Split => {}
            need => return self.cancel(reason, need),
        }
        let reclaimed = reclaim_holder_free_tombstones(&mut node);
        // The reclamation can change the decision only when it removed
        // entries.
        let decision = if reclaimed.is_empty() {
            decision
        } else {
            self.decide(target, &node, reason)
        };
        let at = match decision {
            SplitDecision::Split { at } => at,
            SplitDecision::Reroute => return self.cancel(reason, SplitNeed::Reroute),
            SplitDecision::Wait | SplitDecision::NotNeeded if !reclaimed.is_empty() => {
                return Prepared::ReclaimOnly { node, reclaimed };
            }
            SplitDecision::Wait | SplitDecision::NotNeeded => {
                return self.cancel(reason, SplitNeed::NotActionable);
            }
        };
        let split = Split { at: at.as_deref() };
        match target {
            SplitTarget::NonRoot(id) => {
                self.plan_nonroot_split(id, split, prepared, node, worker, reclaimed)
            }
            SplitTarget::Root => self.plan_root_split(split, prepared, &node, worker, reclaimed),
        }
    }

    /// Writes the planned nodes of a split whose intent is Ready.
    pub(super) async fn apply(
        &self,
        collection: &CollectionAddress,
        reason: &SplitReason,
        observation: &LeafObservation,
        plan: SplitPlan,
    ) -> Result<Applied, TransError> {
        match plan {
            SplitPlan::NonRoot(mut split) => {
                self.keep_instant_body(&mut split.source, observation)
                    .await?;
                self.create_sibling(collection, &split).await?;
                if !self
                    .nodes
                    .store_node(
                        collection,
                        &split.source_id,
                        &split.source,
                        Some(observation),
                    )
                    .await?
                {
                    return Err(TransError::Retry);
                }
                let route = self.record_sibling_split(collection, reason, split);
                Ok(Applied::Landed(Some(route)))
            }
            SplitPlan::Root {
                left_id,
                right_id,
                mut left,
                right,
                mut index,
                reclaimed,
            } => {
                // The root keeps its mark, and the instant body of the root
                // is the state of the whole tree at the instant. The children
                // are new since the instant, so their marks name no body.
                if let Some(mark) = observation
                    .value()
                    .and_then(|root| root.locks().backup_mark())
                {
                    let fresh = BackupMark::new(*mark.instant(), *mark.copy());
                    let locks = left.locks_mut();
                    locks.remove_backup_mark(mark.instant());
                    assert!(locks.install_backup_mark(fresh));
                    assert!(index.locks_mut().install_backup_mark(*mark));
                }
                self.keep_instant_body(&mut index, observation).await?;
                self.create_node(collection, &left_id, &left).await?;
                self.create_node(collection, &right_id, &right).await?;
                if self
                    .nodes
                    .store_node_at(observation.path(), &index, observation)
                    .await?
                    .is_none()
                {
                    return Err(TransError::Retry);
                }
                self.record_completed_split(
                    collection,
                    reason,
                    &reclaimed,
                    [(&left_id, &left), (&right_id, &right)],
                );
                Ok(Applied::Landed(None))
            }
        }
    }

    /// Creates the right sibling of `split`.
    pub(super) async fn create_sibling(
        &self,
        collection: &CollectionAddress,
        split: &SiblingSplit,
    ) -> Result<(), TransError> {
        self.create_node(collection, &split.right_id, &split.right)
            .await
    }

    /// Records `split` after the CAS of its source landed. Returns the route
    /// that the parent must hold.
    pub(super) fn record_sibling_split(
        &self,
        collection: &CollectionAddress,
        reason: &SplitReason,
        split: SiblingSplit,
    ) -> ParentRoute {
        self.record_completed_split(
            collection,
            reason,
            &split.reclaimed,
            [
                (&split.source_id, &split.source),
                (&split.right_id, &split.right),
            ],
        );
        ParentRoute {
            key: split.split_key,
            target: split.right_id,
        }
    }

    /// Reports whether the node `id` can split in a coordinator round now: it
    /// is a leaf, and it has no structural gate, also not one of an ended
    /// worker. The read also refreshes the cached node, so that a split of it
    /// does not start from a state that another database instance changed.
    pub(super) async fn fits_round(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
    ) -> Result<bool, TransError> {
        // Barrier: fresh state (a stale leaf makes the split lose its CAS).
        let fresh = Requirement::after(self.timeline.currentness_barrier());
        let (node, _) = self.nodes.load_node(collection, id, fresh).await?;
        let gated = !node.locks().structural_gate().holders().is_empty();
        Ok(node.as_leaf().is_some() && !gated)
    }

    /// Reports whether the non-root node at `path` has a soft cap split to make
    /// now in cached state. A split that waits for its write spans (ADR-084),
    /// or that an earlier split made unnecessary, takes no structural gate.
    /// Each write of a leaf over its soft cap asks for the split again. A leaf
    /// with holder-free tombstones stays actionable, so that the split reclaims
    /// them.
    async fn soft_cap_split_is_actionable(
        &self,
        collection: &CollectionAddress,
        path: &ObjectPath,
        reason: &SplitReason,
    ) -> Result<bool, TransError> {
        let (SplitReason::SoftCap, ObjectPath::Node { id, .. }) = (reason, path) else {
            return Ok(true);
        };
        // This result is only a hint. A stale node only delays the split, so
        // it needs no proof.
        let mut node = match self.nodes.load_node(collection, id, Requirement::ANY).await {
            Ok((node, _)) => node,
            Err(StorageError::NotFound) => return Ok(true),
            Err(error) => return Err(error.into()),
        };
        let reclaimable = !reclaim_holder_free_tombstones(&mut node).is_empty();
        Ok(reclaimable
            || !matches!(
                self.decide(SplitTarget::NonRoot(id), &node, reason),
                SplitDecision::Wait | SplitDecision::NotNeeded
            ))
    }

    /// Decides the split of `node`, the node of `target`, for `reason`. The
    /// capacity splits and the splits of index nodes do not depend on the
    /// topology policy, and the policy decides the other splits of leaves.
    fn decide(&self, target: SplitTarget<'_>, node: &Node, reason: &SplitReason) -> SplitDecision {
        match reason {
            // The rejected operation is retried by its owner. A hint only asks
            // for one split of a divisible node, even below soft caps. The
            // split of a leaf reclaims its holder-free tombstones first. That
            // also makes room in a leaf that is not divisible.
            SplitReason::Capacity => {
                if node.as_leaf().is_some_and(|leaf| {
                    leaf.len() >= 2 || leaf.entries().any(is_holder_free_tombstone)
                }) || node.as_index().is_some_and(|index| index.len() >= 2)
                {
                    SplitDecision::median()
                } else {
                    SplitDecision::NotNeeded
                }
            }
            SplitReason::SoftCap if node.as_leaf().is_none() => {
                if node.over_soft_cap(&self.sizes) {
                    SplitDecision::median()
                } else {
                    SplitDecision::NotNeeded
                }
            }
            _ => self.decisions.split(target, node, reason),
        }
    }

    /// Cancels a split that the last check of the source no longer calls for.
    fn cancel(&self, reason: &SplitReason, need: SplitNeed) -> Prepared<SplitPlan> {
        let result = match need {
            SplitNeed::NotActionable => {
                self.stats.count_discarded_split(reason);
                Ok(())
            }
            SplitNeed::Reroute => Err(TransError::Retry),
            SplitNeed::Split => unreachable!("a required split must remain in coordination"),
        };
        Prepared::Cancel(result)
    }

    /// Splits a non-root source into itself and the reserved right sibling.
    fn plan_nonroot_split(
        &self,
        source_id: &NodeId,
        split: Split<'_>,
        prepared: &PreparedIntent,
        mut source: Node,
        worker: &TxId,
        reclaimed: Vec<TxId>,
    ) -> Prepared<SplitPlan> {
        let right_id = prepared
            .nonroot_sibling()
            .expect("a prepared non-root intent always reserves one sibling");
        let content_limit = self.sizes.content_limit();
        let Some((right, split_key)) = split.divide(&mut source, right_id, content_limit) else {
            return Prepared::Cancel(Ok(()));
        };
        source.locks_mut().remove_structural_gate(worker);
        Prepared::Ready {
            change: ReadyChange::Split {
                split_key: split_key.clone(),
            },
            plan: SplitPlan::NonRoot(SiblingSplit {
                source_id: *source_id,
                source,
                right_id,
                right,
                split_key,
                reclaimed,
            }),
        }
    }

    /// Builds both root children and the replacement root index.
    fn plan_root_split(
        &self,
        split: Split<'_>,
        prepared: &PreparedIntent,
        node: &Node,
        worker: &TxId,
        reclaimed: Vec<TxId>,
    ) -> Prepared<SplitPlan> {
        let (left_id, right_id) = prepared
            .root_children()
            .expect("a prepared root intent always reserves two children");
        let content_limit = self.sizes.content_limit();
        let (left, right, split_key) =
            split_into_children(split, node, right_id, worker, content_limit);
        let index = Node::index(IndexNode::from_children([
            (Vec::new(), left_id),
            (split_key.clone(), right_id),
        ]));
        let policy = &self.sizes;
        if index.content_encoded_len() > policy.content_limit()
            || index.encoded_len() > policy.node_max_bytes()
        {
            return Prepared::Cancel(Err(TransError::InvalidInput(
                "root index exceeds the coordination node size limit".into(),
            )));
        }
        Prepared::Ready {
            change: ReadyChange::Split { split_key },
            plan: SplitPlan::Root {
                left_id,
                right_id,
                left,
                right,
                index,
                reclaimed,
            },
        }
    }

    /// Keeps the observed source of a split as the instant body that the mark
    /// on `kept_on` names, if the split is after the backup instant
    /// (ADR-126). A split moves keys, so it changes values of the source.
    pub(super) async fn keep_instant_body(
        &self,
        kept_on: &mut Node,
        observation: &LeafObservation,
    ) -> Result<(), TransError> {
        let Some(observed) = observation.value() else {
            return Ok(());
        };
        let mut locks = kept_on.locks().clone();
        self.marks
            .prepare_node(
                observation.path(),
                observed,
                &mut locks,
                true,
                std::iter::once(KnownSide::Unknown),
            )
            .await?;
        kept_on.set_locks(locks);
        Ok(())
    }

    /// Creates one immutable child reserved by a structural split.
    async fn create_node(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
        node: &Node,
    ) -> Result<(), TransError> {
        if self.nodes.store_node(collection, id, node, None).await? {
            Ok(())
        } else {
            Err(TransError::Retry)
        }
    }

    /// Publishes statistics, follow-up candidates, and GC hints after the
    /// source/root linearization is acknowledged.
    fn record_completed_split(
        &self,
        collection: &CollectionAddress,
        reason: &SplitReason,
        reclaimed: &[TxId],
        outputs: [(&NodeId, &Node); 2],
    ) {
        self.reclamation.record(reclaimed, false);
        self.stats.record_split(reason);
        self.landed.record();
        for (id, node) in outputs {
            self.enqueue_if_over_soft_cap(collection, id, node);
        }
    }

    /// Carries an oversized split output into a later sweep so one hint can
    /// drive the whole split cascade.
    fn enqueue_if_over_soft_cap(&self, collection: &CollectionAddress, id: &NodeId, node: &Node) {
        if !node.over_soft_cap(&self.sizes) {
            return;
        }
        let path = ObjectPath::Node {
            collection: collection.clone(),
            id: *id,
        };
        self.candidates
            .push_cause(&path, CandidateCause::Split(SplitReason::SoftCap));
    }
}

/// Classifies whether a split with `decision` is still necessary.
fn need_of(decision: &SplitDecision) -> SplitNeed {
    match decision {
        SplitDecision::Split { .. } | SplitDecision::Wait => SplitNeed::Split,
        SplitDecision::NotNeeded => SplitNeed::NotActionable,
        SplitDecision::Reroute => SplitNeed::Reroute,
    }
}

impl SplitReason {
    pub(super) fn class(&self) -> u8 {
        match self {
            SplitReason::SoftCap => 0,
            SplitReason::InlinePressure { .. } => 1,
            SplitReason::Capacity => 2,
            SplitReason::Contention { .. } => 3,
            // The merge reasons use 4 and 5.
        }
    }

    /// The key whose leaf the split is for, when the reason names one. The
    /// leaf of the key can change between the request and the split.
    fn key(&self) -> Option<&[u8]> {
        match self {
            SplitReason::InlinePressure { key, .. } | SplitReason::Contention { key } => Some(key),
            SplitReason::SoftCap | SplitReason::Capacity => None,
        }
    }
}

/// A split of one node, as the topology policy decided it: at a key, or at
/// the median.
#[derive(Clone, Copy)]
struct Split<'a> {
    at: Option<&'a [u8]>,
}

impl Split<'_> {
    /// Divides `node` like [`Node::split`], at the key of the split, if any.
    ///
    /// A split copies its key into the low key of the right node, so the right
    /// leaf can be larger than its source. When it is over `content_limit`, the
    /// split moves to the next key up, which moves an entry to the left. The
    /// last key always fits (ADR-124). Only long keys make the first key fail,
    /// and leaves of long keys have few entries, so the copies are cheap.
    fn divide(
        &self,
        node: &mut Node,
        right_id: NodeId,
        content_limit: usize,
    ) -> Option<(Node, Vec<u8>)> {
        let Some(leaf) = node.as_leaf() else {
            return node.split(right_id);
        };
        let first = match self.at {
            Some(key) => key.to_vec(),
            None => leaf.median_key()?.to_vec(),
        };
        let later = leaf
            .entries()
            .map(|entry| entry.key.clone())
            .filter(|key| *key > first);
        let candidates: Vec<Vec<u8>> = std::iter::once(first.clone()).chain(later).collect();
        for key in &candidates {
            let mut source = node.clone();
            let Some((right, split_key)) = source.split_leaf_at(right_id, key) else {
                continue;
            };
            if right.content_encoded_len() <= content_limit {
                *node = source;
                return Some((right, split_key));
            }
        }
        node.split_leaf_at(right_id, &first)
    }
}

impl<'a> SplitTarget<'a> {
    pub(super) fn source_node_id(self) -> Option<&'a NodeId> {
        match self {
            Self::Root => None,
            Self::NonRoot(id) => Some(id),
        }
    }
}

/// Splits `node` (a root leaf or root index) into a lower and an upper child for
/// an in-place root split, returning `(left, right, split_key)`. `left` links to
/// `right_id`; `right` inherits `node`'s former bounds.
fn split_into_children(
    split: Split<'_>,
    node: &Node,
    right_id: NodeId,
    structure_holder: &TxId,
    content_limit: usize,
) -> (Node, Node, Vec<u8>) {
    let mut source = node.clone();
    let (right, split_key) = split
        .divide(&mut source, right_id, content_limit)
        .expect("a split source has entries or children in both halves");
    source.locks_mut().remove_structural_gate(structure_holder);
    (source, right, split_key)
}
