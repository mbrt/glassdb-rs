//! The marks of a backup or a snapshot on leaves (ADR-126, ADR-133).

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use glassdb_concurr::{RetrySchedule, probe, rt};
use glassdb_data::{CollectionAddress, ObjectPath, TxId};
use glassdb_storage::{
    InstantMark, LeafObservation, LockType, MarkIds, MarkKind, Node, NodeStore, Requirement,
    StorageError, Timeline,
};

use crate::error::TransError;
use crate::leaf_coord::{
    CoordinatedOutcome, LeafCoordinator, LeafOperation, MemberOutcome, MemberPolicy, ResolveCtx,
    StageAdmission, StagedLeaf, Step,
};
use crate::mark_rules::MarkRules;
use crate::monitor::Monitor;

/// Puts a mark on one leaf, in the CAS rounds of the leaf coordinator, so that
/// the mark shares the CAS of the writers of the leaf (ADR-028).
struct MarkLeaf {
    path: ObjectPath,
    ids: MarkIds,
    /// The instant identities of other marks that the caller read as ended.
    ended: Vec<TxId>,
}

/// What a [`MarkLeaf`] did.
enum LeafMarked {
    /// The leaf has the mark, in the state of the observation.
    Marked(LeafObservation),
    /// The structural gate of `holder`, which has no final status, keeps the
    /// mark out.
    Wait(TxId),
    /// The mark did not land, and the leaf can still take it: the leaf has a
    /// merge reservation, or too many marks that the caller did not read as
    /// ended, or the CAS round used all of its attempts. The caller reads those
    /// marks, or tries again later.
    Blocked,
    /// The leaf has no room for the bytes of the mark until it splits.
    Full,
    /// The leaf is no longer a leaf, or the CAS can still land. The caller
    /// loads the node again.
    Reload,
}

impl MarkLeaf {
    fn new(path: ObjectPath, ids: MarkIds, ended: Vec<TxId>) -> Self {
        Self { path, ids, ended }
    }
}

#[async_trait]
impl MemberPolicy for MarkLeaf {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let mut draft = staged.draft();
        let marks = draft.locks_mut().marks_mut();
        if marks.get(&self.ids.instant).is_some() {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Marked,
            });
        }
        ctx.marks.prune(marks);
        for ended in &self.ended {
            marks.remove(ended);
        }
        if !marks.install(InstantMark::new(self.ids)) {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Conflict,
            });
        }
        // A mark does not land between the writes of a split or a merge.
        if let Some(holder) = draft.locks().structural_gate().holders().first().copied() {
            if !ctx.tmon.tx_status(&holder).await?.is_final() {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Wait(holder),
                });
            }
            // A publish of the holder that is still in flight loses to this
            // CAS.
            draft.locks_mut().remove_structural_gate(&holder);
        }
        if draft.locks().merge_reservation().is_some() {
            // Only the merge or its recovery removes it.
            return Ok(Step::Skip {
                outcome: MemberOutcome::Conflict,
            });
        }
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Marked))
    }

    /// A mark changes no entry, so it can join any round.
    fn reorderable(&self) -> bool {
        true
    }

    /// A mark is idempotent: the caller loads the leaf again.
    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("the CAS of the mark can still land".into())
        } else {
            MemberOutcome::Conflict
        }
    }

    /// A leaf that became an index, for example by a root split, needs the
    /// marks of its children: the caller loads it again.
    fn reroute_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            self.exhausted_outcome(in_doubt)
        } else {
            MemberOutcome::Reroute
        }
    }

    /// A mark changes no keys, so it gives the restructurer nothing to do.
    fn signals_topology(&self) -> bool {
        false
    }
}

impl LeafOperation for MarkLeaf {
    type Output = LeafMarked;

    fn path(&self) -> &ObjectPath {
        &self.path
    }

    fn id(&self) -> &TxId {
        &self.ids.instant
    }

    fn requirement(&self) -> Requirement {
        // Proof: conditional mutation for the mark. A cached leaf only delays
        // the mark.
        Requirement::ANY
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<LeafMarked, TransError> {
        let Some(CoordinatedOutcome { outcome, evidence }) = outcome else {
            return Err(TransError::other("coordinator shut down during a mark"));
        };
        Ok(match outcome {
            MemberOutcome::Marked => LeafMarked::Marked(
                evidence
                    .ok_or_else(|| TransError::other("a mark has no evidence"))?
                    .into_observation(),
            ),
            MemberOutcome::Wait(holder) => LeafMarked::Wait(holder),
            MemberOutcome::Conflict => LeafMarked::Blocked,
            MemberOutcome::LeafFull => LeafMarked::Full,
            _ => LeafMarked::Reload,
        })
    }
}

/// The attempts of a mark after a transient error. A writer in the CAS round
/// of the mark can fail with an error of its own, which the round gives to
/// each member. A few attempts keep such an error from ending a backup or a
/// snapshot, and an outage still ends it.
const MARK_ATTEMPTS: u32 = 8;

/// What [`LeafMarker::mark_node`] did.
pub(crate) enum Marking {
    /// The node has the mark, or it needs none: an index node, or a drained
    /// leaf. `None` means that the node is missing.
    Marked(Option<Arc<Node>>),
    /// The leaf cannot take the mark: too many others can still have an effect,
    /// or the leaf of a snapshot is full.
    NoRoom,
}

/// Returns the nodes that `node` at `path` links: the children of an index node,
/// or the right sibling of a leaf.
pub(crate) fn linked_nodes(path: &ObjectPath, node: &Node) -> Vec<ObjectPath> {
    let (ObjectPath::TreeRoot { collection } | ObjectPath::Node { collection, .. }) = path else {
        return Vec::new();
    };
    match node.as_index() {
        Some(index) => index
            .children()
            .map(|(_, child)| ObjectPath::tree_node(collection, Some(&child)))
            .collect(),
        None => node
            .right_sibling()
            .map(|next| ObjectPath::tree_node(collection, Some(&next)))
            .into_iter()
            .collect(),
    }
}

/// Returns the writers that hold a key lock of `node`. One that locked its keys
/// before a mark does not know of the mark.
pub(crate) fn key_writers(node: &Node) -> BTreeSet<TxId> {
    node.as_leaf()
        .into_iter()
        .flat_map(|leaf| leaf.entries())
        .filter(|entry| matches!(entry.lock_type(), LockType::Write | LockType::Create))
        .flat_map(|entry| entry.lock_holders().iter().copied())
        .collect()
}

/// Puts marks on the leaves of a tree, through the leaf coordinator (ADR-126).
#[derive(Clone)]
pub(crate) struct LeafMarker {
    nodes: NodeStore,
    coord: LeafCoordinator,
    marks: MarkRules,
    monitor: Monitor,
    timeline: Timeline,
    retry: RetrySchedule,
}

impl LeafMarker {
    pub(crate) fn new(
        nodes: NodeStore,
        coord: LeafCoordinator,
        marks: MarkRules,
        monitor: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
    ) -> Self {
        Self {
            nodes,
            coord,
            marks,
            monitor,
            timeline,
            retry,
        }
    }

    /// Puts the mark of `ids` on each leaf of the tree of `collection`, which
    /// only the caller can see and write.
    pub(crate) async fn mark_tree(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<(), TransError> {
        let mut paths = vec![ObjectPath::tree_node(collection, None)];
        let mut seen: BTreeSet<ObjectPath> = paths.iter().cloned().collect();
        while let Some(path) = paths.pop() {
            let Marking::Marked(node) = self.mark_node(&path, ids).await? else {
                return Err(TransError::other(
                    "a created collection has no room for a mark",
                ));
            };
            let node = node.iter();
            for linked in node.flat_map(|node| linked_nodes(&path, node)) {
                if seen.insert(linked.clone()) {
                    paths.push(linked);
                }
            }
        }
        Ok(())
    }

    /// Puts the mark of `ids` on the leaf at `path`.
    ///
    /// The mark goes through the leaf coordinator, so it shares the CAS of the
    /// writers of the leaf. It waits for a structural gate and for a merge
    /// reservation, so that it does not land between the writes of a split or
    /// a merge.
    pub(crate) async fn mark_node(
        &self,
        path: &ObjectPath,
        ids: &MarkIds,
    ) -> Result<Marking, TransError> {
        let wait = self.monitor.holder_wait().of(&ids.copy);
        let rules = &self.marks;
        let mut backoff = self.retry.backoff();
        let mut failures = 0;
        // Proof: conditional mutation for a mark. A cached index node or
        // drained leaf is one-way state, and a node that a split links later
        // has the mark of its source.
        let mut requirement = Requirement::ANY;
        let mut ended = Vec::new();
        loop {
            let observed = self
                .nodes
                .reads()
                .load_node_at_state(path, requirement)
                .await?;
            let Some(node) = observed.value() else {
                return Ok(Marking::Marked(None));
            };
            if node.as_index().is_some() || node.is_drained() {
                return Ok(Marking::Marked(Some(node.clone())));
            }
            probe::count!("mark.leaf_decide");
            // Barrier: fresh state (a mark, a holder, or a split that the last
            // load can miss).
            requirement = Requirement::after(self.timeline.currentness_barrier());
            let marked = match self
                .coord
                .coordinate(MarkLeaf::new(path.clone(), *ids, ended.clone()))
                .await
            {
                Ok(marked) => marked,
                // A merge or a drop deleted the node after the load. The node
                // that absorbed its keys, or nothing, is linked.
                Err(TransError::Storage(StorageError::NotFound)) => {
                    return Ok(Marking::Marked(None));
                }
                Err(
                    TransError::Storage(StorageError::Unavailable(_))
                    | TransError::Retry
                    | TransError::MutationInDoubt(_),
                ) if failures + 1 < MARK_ATTEMPTS => {
                    failures += 1;
                    rt::sleep(backoff.next_delay()).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            match marked {
                LeafMarked::Marked(observation) => {
                    return Ok(Marking::Marked(observation.value().cloned()));
                }
                LeafMarked::Wait(holder) => {
                    probe::count!("mark.leaf_wait");
                    wait.final_status(&holder).await?;
                }
                LeafMarked::Blocked => {
                    probe::count!("mark.leaf_wait");
                    let mut marks = node.locks().marks().clone();
                    for ended in &ended {
                        marks.remove(ended);
                    }
                    let before = marks.clone();
                    if !rules.make_room(&mut marks, ids).await? {
                        return Ok(Marking::NoRoom);
                    }
                    let removed = before.iter().map(|mark| mark.ids().instant);
                    let removed: Vec<_> =
                        removed.filter(|other| marks.get(other).is_none()).collect();
                    if removed.is_empty() {
                        // The leaf has room, so something else blocks the mark.
                        rt::sleep(backoff.next_delay()).await;
                    }
                    ended.extend(removed);
                }
                LeafMarked::Full if ids.kind == MarkKind::Snapshot => {
                    return Ok(Marking::NoRoom);
                }
                LeafMarked::Full => rt::sleep(backoff.next_delay()).await,
                // The next load shows whether the mark landed, or the index
                // that the leaf became.
                LeafMarked::Reload => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A reload has no wait, so a leaf that stays full would make the mark read
    // it again and again.
    #[test]
    fn a_mark_that_does_not_fit_its_leaf_is_not_a_reload() {
        let path = ObjectPath::TreeRoot {
            collection: CollectionAddress::root("db"),
        };
        let ids = MarkIds {
            kind: MarkKind::Backup,
            instant: TxId::from_bytes([1; 16]),
            copy: TxId::from_bytes([2; 16]),
        };
        let marked = MarkLeaf::new(path, ids, Vec::new())
            .complete(Some(CoordinatedOutcome {
                outcome: MemberOutcome::LeafFull,
                evidence: None,
            }))
            .unwrap();
        assert!(matches!(marked, LeafMarked::Full));
    }
}
