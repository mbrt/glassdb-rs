//! The marks of a backup on the leaves of a tree (ADR-126).

use std::collections::BTreeSet;

use async_trait::async_trait;
use glassdb_concurr::{RetrySchedule, probe, rt};
use glassdb_data::{CollectionAddress, ObjectPath, TxId};
use glassdb_storage::{
    BackupMark, LeafObservation, LockType, Node, NodeStore, Requirement, StorageError, Timeline,
};

use crate::backup_marks::{BackupMarks, MarkState};
use crate::error::TransError;
use crate::leaf_coord::{
    CoordinatedOutcome, LeafCoordinator, LeafOperation, MemberOutcome, MemberPolicy, ResolveCtx,
    StageAdmission, StagedLeaf, Step,
};
use crate::listed_backups::MarkIds;
use crate::monitor::Monitor;

/// Puts the mark of a backup on one leaf, in the CAS rounds of the leaf
/// coordinator, so that the mark shares the CAS of the writers of the leaf
/// (ADR-028).
struct MarkLeaf {
    path: ObjectPath,
    ids: MarkIds,
    /// The mark of another backup that the caller read as ended.
    ended: Option<MarkIds>,
}

/// What a [`MarkLeaf`] did.
enum LeafMarked {
    /// The leaf has the mark, in the state of the observation.
    Marked(LeafObservation),
    /// The structural gate of `holder`, which has no final status, keeps the
    /// mark out.
    Wait(TxId),
    /// The mark did not land, and the leaf can still take it: the leaf has a
    /// merge reservation, the mark of another backup that the caller did not
    /// read as ended, or no room, or the CAS round used all of its attempts.
    /// The caller reads that mark, or tries again later.
    Blocked,
    /// The leaf is no longer a leaf, or the CAS can still land. The caller
    /// loads the node again.
    Reload,
}

impl MarkLeaf {
    fn new(path: ObjectPath, ids: MarkIds, ended: Option<MarkIds>) -> Self {
        Self { path, ids, ended }
    }
}

#[async_trait]
impl MemberPolicy for MarkLeaf {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let mut draft = staged.draft();
        if let Some(found) = draft.locks().backup_mark().map(MarkIds::of) {
            if found == self.ids {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Marked,
                });
            }
            // Only one copy runs at a time, so the copy of an old mark ended
            // unless another backup runs. The caller reads its status.
            if self.ended != Some(found) && ctx.marks.known(&found) != MarkState::Ended {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Conflict,
                });
            }
            draft.locks_mut().remove_backup_mark(&found.instant);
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
        assert!(
            draft
                .locks_mut()
                .install_backup_mark(BackupMark::new(self.ids.instant, self.ids.copy))
        );
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Marked))
    }

    /// A mark changes no entry, so it can join any round.
    fn reorderable(&self) -> bool {
        true
    }

    /// A mark is idempotent: the caller loads the leaf again.
    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("the backup mark CAS can still land".into())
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
            return Err(TransError::other(
                "coordinator shut down during a backup mark",
            ));
        };
        Ok(match outcome {
            MemberOutcome::Marked => LeafMarked::Marked(
                evidence
                    .ok_or_else(|| TransError::other("a backup mark has no evidence"))?
                    .into_observation(),
            ),
            MemberOutcome::Wait(holder) => LeafMarked::Wait(holder),
            MemberOutcome::Conflict | MemberOutcome::LeafFull => LeafMarked::Blocked,
            _ => LeafMarked::Reload,
        })
    }
}

/// What the mark of a backup found on one node.
#[derive(Default)]
pub(crate) struct MarkedNode {
    /// The nodes that the node links: the children of an index node, or the
    /// right sibling of a leaf.
    pub(crate) linked: Vec<ObjectPath>,
    /// The writers that hold a key lock of the leaf together with the mark. One
    /// that locked its keys before the mark can commit without a permit.
    pub(crate) writers: BTreeSet<TxId>,
}

/// The attempts of a mark after a transient error. A writer in the CAS round
/// of the mark can fail with an error of its own, which the round gives to
/// each member. A few attempts keep such an error from ending a backup, and an
/// outage still ends it.
const MARK_ATTEMPTS: u32 = 8;

/// Puts the marks of a backup on the leaves of a tree, through the leaf
/// coordinator (ADR-126).
#[derive(Clone)]
pub(crate) struct LeafMarker {
    nodes: NodeStore,
    coord: LeafCoordinator,
    marks: BackupMarks,
    monitor: Monitor,
    timeline: Timeline,
    retry: RetrySchedule,
}

impl LeafMarker {
    pub(crate) fn new(
        nodes: NodeStore,
        coord: LeafCoordinator,
        marks: BackupMarks,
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
            for linked in self.mark_node(&path, ids).await?.linked {
                if seen.insert(linked.clone()) {
                    paths.push(linked);
                }
            }
        }
        Ok(())
    }

    /// Puts the mark of `ids` on the leaf at `path`. A missing node
    /// links nothing and has no writers.
    ///
    /// The mark goes through the leaf coordinator, so it shares the CAS of the
    /// writers of the leaf. It waits for a structural gate and for a merge
    /// reservation, so that it does not land between the writes of a split or
    /// a merge.
    pub(crate) async fn mark_node(
        &self,
        path: &ObjectPath,
        ids: &MarkIds,
    ) -> Result<MarkedNode, TransError> {
        let collection = match path {
            ObjectPath::TreeRoot { collection } | ObjectPath::Node { collection, .. } => collection,
            _ => return Err(TransError::other("a backup mark target is not a tree node")),
        };
        let marked_node = |node: &Node| -> MarkedNode {
            let linked = match node.as_index() {
                Some(index) => index
                    .children()
                    .map(|(_, child)| ObjectPath::tree_node(collection, Some(&child)))
                    .collect(),
                None => node
                    .right_sibling()
                    .map(|next| ObjectPath::tree_node(collection, Some(&next)))
                    .into_iter()
                    .collect(),
            };
            let writers = node
                .as_leaf()
                .into_iter()
                .flat_map(|leaf| leaf.entries())
                .filter(|entry| matches!(entry.lock_type(), LockType::Write | LockType::Create))
                .flat_map(|entry| entry.lock_holders().iter().copied())
                .collect();
            MarkedNode { linked, writers }
        };
        let wait = self.monitor.holder_wait().of(&ids.copy);
        let rules = &self.marks;
        let mut backoff = self.retry.backoff();
        let mut failures = 0;
        // Proof: conditional mutation for a mark. A cached index node or
        // drained leaf is one-way state, and a node that a split links later
        // has the mark of its source.
        let mut requirement = Requirement::ANY;
        let mut ended = None;
        loop {
            let observed = self
                .nodes
                .reads()
                .load_node_at_state(path, requirement)
                .await?;
            let Some(node) = observed.value() else {
                return Ok(MarkedNode::default());
            };
            if node.as_index().is_some() || node.is_drained() {
                return Ok(marked_node(node));
            }
            probe::count!("backup.leaf_decide");
            // Barrier: fresh state (a mark, a holder, or a split that the last
            // load can miss).
            requirement = Requirement::after(self.timeline.currentness_barrier());
            let marked = match self
                .coord
                .coordinate(MarkLeaf::new(path.clone(), *ids, ended))
                .await
            {
                Ok(marked) => marked,
                // A merge or a drop deleted the node after the load. The node
                // that absorbed its keys, or nothing, is linked.
                Err(TransError::Storage(StorageError::NotFound)) => {
                    return Ok(MarkedNode::default());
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
                    return Ok(observation
                        .value()
                        .map(|node| marked_node(node))
                        .unwrap_or_default());
                }
                LeafMarked::Wait(holder) => {
                    probe::count!("backup.leaf_wait");
                    wait.final_status(&holder).await?;
                }
                LeafMarked::Blocked => {
                    probe::count!("backup.leaf_wait");
                    match node.locks().backup_mark().map(MarkIds::of) {
                        Some(found) if found != *ids && ended != Some(found) => {
                            if rules.refreshed(&found).await? != MarkState::Ended {
                                return Err(TransError::BackupInProgress);
                            }
                            ended = Some(found);
                        }
                        _ => rt::sleep(backoff.next_delay()).await,
                    }
                }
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
    fn a_mark_that_does_not_fit_its_leaf_waits() {
        let path = ObjectPath::TreeRoot {
            collection: CollectionAddress::root("db"),
        };
        let ids = MarkIds {
            instant: TxId::from_bytes([1; 16]),
            copy: TxId::from_bytes([2; 16]),
        };
        let marked = MarkLeaf::new(path, ids, None)
            .complete(Some(CoordinatedOutcome {
                outcome: MemberOutcome::LeafFull,
                evidence: None,
            }))
            .unwrap();
        assert!(matches!(marked, LeafMarked::Blocked));
    }
}
