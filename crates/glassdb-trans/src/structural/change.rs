//! The lifecycle and the steps that every structural change shares.
//!
//! A change first writes a `Preparing` structural intent below its topology
//! participant and joins the collection topology. The lifecycle then gates the
//! source, and the split or merge module checks the change again and plans its
//! node writes. After the lifecycle marks the intent `Ready`, the module makes
//! the writes, and the lifecycle reconciles the parent. A split of a leaf first
//! tries to make its writes in one coordinator round, without the gate
//! (ADR-128). The lifecycle deletes the intent when the change completes,
//! discards it when the change stops before `Ready`, and leaves it to recovery
//! otherwise.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb_concurr::{join_all_bounded, rt};
use glassdb_data::{CollectionAddress, NodeId, ObjectPath, TxId};
use glassdb_storage::{LeafObservation, Node, Requirement};
use tokio::sync::Notify;

use crate::error::TransError;
use crate::monitor::OwnerOperation;
use crate::node_locking::GateAcquisition;

use super::merge::{MergeReason, Merger};
use super::nodes::StructuralNodeAccess;
use super::reclamation::ReclamationReporter;
use super::reconcile::{ParentReconciler, ParentReconciliation, ReconciliationOutcome};
use super::recovery::{
    ChangeKind, PreparedIntent, PreparedIntentCancellation, ReadyChange, ReadyIntent,
    ReadyIntentCompletion, ReadyIntentTransition, StructuralRecovery,
};
use super::split::{SplitPlan, SplitReason, SplitTarget, Splitter};
use super::topology::TopologyMembership;

/// Runs splits and merges through the structural-intent lifecycle, and
/// reconciles the parents that they change.
#[derive(Clone)]
pub(super) struct ChangeLifecycle {
    recovery: StructuralRecovery,
    pub(super) topology: TopologyMembership,
    pub(super) structural_nodes: StructuralNodeAccess,
    reconciler: ParentReconciler,
    reclamation: ReclamationReporter,
    // Wakes the independent recovery loop when a local change leaves `_s` work.
    recovery_wake: Arc<Notify>,
    splitter: Splitter,
    merger: Merger,
}

/// The structural change that one attempt makes.
#[derive(Clone, Copy)]
pub(super) enum PlannedChange<'a> {
    Split {
        collection: &'a CollectionAddress,
        target: SplitTarget<'a>,
        reason: &'a SplitReason,
    },
    Merge {
        collection: &'a CollectionAddress,
        source: &'a NodeId,
        reason: MergeReason,
    },
}

/// Whether a change owns its topology participant, or runs beneath the
/// participant of another change.
#[derive(Clone, Copy)]
pub(super) enum StructuralTopology<'a> {
    Owned,
    Joined(&'a TxId),
}

/// The result of checking a change again while it has its source for itself.
// One value exists for each structural change, and only while it runs, so the
// size of its largest variant costs nothing.
#[allow(clippy::large_enum_variant)]
pub(super) enum Prepared<P> {
    /// The change is not necessary, or the check failed.
    Cancel(Result<(), TransError>),
    /// Only the removal of holder-free tombstones is necessary. `node` is the
    /// compacted source, with the gate that `prepare` got.
    ReclaimOnly { node: Node, reclaimed: Vec<TxId> },
    /// The change is necessary. `change` goes into the Ready intent, and
    /// `plan` holds the node writes.
    Ready { change: ReadyChange, plan: P },
}

/// The result of the node writes of a change whose intent is Ready.
pub(super) enum Applied {
    /// The change took effect. A change below a parent gives the route that
    /// the parent must hold.
    Landed(Option<ParentRoute>),
    /// The change did not take effect, and none of its writes can still land.
    Stopped,
}

/// A route from a parent to its child `target` for `key`, which a change
/// created in the right-link chain (ADR-073).
pub(super) struct ParentRoute {
    pub(super) key: Vec<u8>,
    pub(super) target: NodeId,
}

/// Preserves the operation result independently from structural cleanup state.
pub(super) struct ChangeAttemptOutcome {
    pub(super) result: Result<(), TransError>,
    pub(super) state: ChangeAttemptResult,
}

/// Whether a coordinated change finished, can discard Preparing, or needs
/// recovery.
pub(super) enum ChangeAttemptResult {
    Completed,
    RetryCleanly,
    // Keep the common change outcomes small through a Box while retaining
    // recovery authority.
    RecoveryRequired(Box<ReadyIntent>),
}

/// One split or merge with a single outer lifecycle, under the structural
/// `identity` of its worker: the owner operation of an owned topology
/// participant, or the identity of a worker beneath the participant of
/// another change.
struct StructuralChangeAttempt<'a, W> {
    lifecycle: &'a ChangeLifecycle,
    change: PlannedChange<'a>,
    identity: W,
}

/// The structural identity of an attempt.
trait AttemptWorker: Send + Sync {
    fn id(&self) -> &TxId;
}

/// An owned participant sends each CAS of its attempt under its owner
/// operation (ADR-059, ADR-106).
impl AttemptWorker for OwnerOperation {
    fn id(&self) -> &TxId {
        OwnerOperation::id(self)
    }
}

/// A joined worker runs under an owner operation of its own, so each wound of
/// it stays pinned (`StructuralNodeAccess::begin_owned_worker`).
impl AttemptWorker for TxId {
    fn id(&self) -> &TxId {
        self
    }
}

/// The parents that a reconciliation could not make agree with their routes.
pub(super) struct UnreconciledParents {
    pub(super) error: TransError,
    /// The keys of the routes whose parents can disagree with them. `None`
    /// reports that a parent split failed beneath the participant of another
    /// change, which then can have an intent left.
    pub(super) keys: Option<BTreeSet<Vec<u8>>>,
}

/// The change of an owned participant after its node writes, with the
/// witness that can still discard its Preparing intent.
struct Written {
    coordinated: Coordinated,
    cancellation: PreparedIntentCancellation,
    /// Whether a split in a coordinator round lost to a writer of another
    /// database instance.
    lost_round: bool,
}

/// The state of a change after its node writes.
// One value exists for each change of a batch, and only while it runs, so
// the size of its largest variant costs nothing.
#[allow(clippy::large_enum_variant)]
enum Coordinated {
    /// The change ended, or left its Ready intent to recovery.
    Ended(ChangeAttemptOutcome),
    /// The node writes of the change landed. Its parent must agree with its
    /// route before its Ready intent completes.
    Landed(LandedChange),
}

impl Coordinated {
    /// Returns the route that the parent of a change must hold, after its
    /// node writes landed.
    fn route(&self) -> Option<&ParentRoute> {
        match self {
            Coordinated::Landed(landed) => landed.route.as_ref(),
            Coordinated::Ended(_) => None,
        }
    }
}

impl UnreconciledParents {
    /// Reports whether the parent of the route for `key` can disagree with
    /// it.
    fn includes(&self, key: &[u8]) -> bool {
        self.keys.as_ref().is_none_or(|keys| keys.contains(key))
    }
}

/// How a sweep splits a non-root leaf (ADR-128). The other changes always take
/// the structural gate.
#[derive(Clone, Copy)]
enum SplitWay {
    /// In one coordinator round, without the gate.
    Round,
    /// Under the gate.
    Gate,
}

/// The end of one attempt to split a leaf in a coordinator round.
// One value exists for each split, and only while it runs, so the size of its
// largest variant costs nothing.
#[allow(clippy::large_enum_variant)]
enum RoundSplit {
    Coordinated(Coordinated),
    /// Another writer changed the source first. The attempt left no node, and
    /// its outcome tells whether it has a Preparing intent to discard.
    Lost(ChangeAttemptOutcome),
}

/// The result of the writes of a split in its coordinator round.
// As for `RoundSplit`.
#[allow(clippy::large_enum_variant)]
enum RoundWrites {
    Ended(Coordinated),
    /// Recovery cancelled the intent before it was Ready, so the node `created`
    /// is never linked.
    Unready {
        created: NodeId,
        error: TransError,
    },
    /// The source CAS that links the node `created` lost.
    Lost {
        ready: ReadyIntent,
        created: NodeId,
    },
    /// The source CAS that only removes tombstones lost.
    ReclamationLost,
}

/// A change whose node writes landed.
struct LandedChange {
    ready: ReadyIntent,
    route: Option<ParentRoute>,
}

/// One change of a sweep, which owns its topology participant `worker`.
pub(super) struct SweepChange<'a> {
    pub(super) change: PlannedChange<'a>,
    pub(super) worker: TxId,
}

impl ChangeLifecycle {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        recovery: StructuralRecovery,
        topology: TopologyMembership,
        structural_nodes: StructuralNodeAccess,
        reconciler: ParentReconciler,
        reclamation: ReclamationReporter,
        recovery_wake: Arc<Notify>,
        splitter: Splitter,
        merger: Merger,
    ) -> Self {
        Self {
            recovery,
            topology,
            structural_nodes,
            reconciler,
            reclamation,
            recovery_wake,
            splitter,
            merger,
        }
    }

    /// Makes `change` under the structural identity `worker`. The change
    /// completes, or leaves its Ready intent to recovery.
    pub(super) async fn run(
        &self,
        change: PlannedChange<'_>,
        worker: TxId,
        topology: StructuralTopology<'_>,
    ) -> Result<(), TransError> {
        match topology {
            StructuralTopology::Owned => self
                .run_sweep(vec![&SweepChange { change, worker }], NonZeroUsize::MIN)
                .await
                .pop()
                .expect("a sweep returns one result for each change"),
            StructuralTopology::Joined(participant) => {
                StructuralChangeAttempt {
                    lifecycle: self,
                    change,
                    identity: worker,
                }
                .run_joined(participant)
                .await
            }
        }
    }

    /// Makes the `changes` of one sweep, at most `parallelism` at a time,
    /// and returns the result of each one. Each change completes, or leaves
    /// its Ready intent to recovery.
    ///
    /// Each change has its own topology participant, but the participants of
    /// one collection join and leave its record with one CAS. Concurrent
    /// changes of one collection otherwise lose most of their record CASes to
    /// each other, and back off for longer than the changes take.
    ///
    /// A leaf split that loses its coordinator round starts again at once, and
    /// takes the structural gate, so that other database instances cannot
    /// starve it (ADR-128). It gets a new topology participant: recovery can
    /// already have settled the first one, and then a drop does not wait for a
    /// new intent below it.
    pub(super) async fn run_sweep(
        &self,
        changes: Vec<&SweepChange<'_>>,
        parallelism: NonZeroUsize,
    ) -> Vec<Result<(), TransError>> {
        let (mut results, lost) = self.run_batch(&changes, parallelism, SplitWay::Round).await;
        if lost.is_empty() {
            return results;
        }
        let again: Vec<_> = lost
            .iter()
            .map(|at| SweepChange {
                change: changes[*at].change,
                // The retry keeps the wound-wait priority of the candidate.
                worker: changes[*at].worker.renew(),
            })
            .collect();
        let again: Vec<_> = again.iter().collect();
        let (gated, _) = self.run_batch(&again, parallelism, SplitWay::Gate).await;
        for (at, result) in lost.into_iter().zip(gated) {
            results[at] = result;
        }
        results
    }

    /// Makes each change of [`Self::run_sweep`] once, and splits leaves the way
    /// `way`. Also returns the positions of the leaf splits that lost their
    /// coordinator round.
    async fn run_batch(
        &self,
        changes: &[&SweepChange<'_>],
        parallelism: NonZeroUsize,
        way: SplitWay,
    ) -> (Vec<Result<(), TransError>>, Vec<usize>) {
        // A change whose owner operation cannot open makes no attempt.
        let mut results: Vec<Option<Result<(), TransError>>> = Vec::with_capacity(changes.len());
        let mut attempts = Vec::with_capacity(changes.len());
        let mut positions = Vec::with_capacity(changes.len());
        for (position, change) in changes.iter().enumerate() {
            match self.topology.begin_attempt(&change.worker) {
                Ok(owner) => {
                    results.push(None);
                    positions.push(position);
                    attempts.push(StructuralChangeAttempt {
                        lifecycle: self,
                        change: change.change,
                        identity: owner,
                    });
                }
                Err(error) => results.push(Some(Err(error))),
            }
        }
        // The futures are collected before they run, because an iterator of
        // closures over borrowed state held across an await is not `Send`.
        let preparing: Vec<_> = attempts
            .iter()
            .map(|attempt| attempt.prepare_owned())
            .collect();
        let prepared = join_all_bounded(preparing, parallelism).await;

        let mut joining = Participants::default();
        for (attempt, prepared) in attempts.iter().zip(&prepared) {
            if prepared.is_ok() {
                joining.add(attempt);
            }
        }
        let joined = joining.join(&self.topology, parallelism).await;

        let writing: Vec<_> = attempts
            .iter()
            .zip(prepared)
            .map(|(attempt, prepared)| attempt.write_admitted(prepared, &joined, way))
            .collect();
        let written = join_all_bounded(writing, parallelism).await;
        let lost = positions
            .into_iter()
            .zip(&written)
            .filter_map(|(position, written)| {
                written
                    .as_ref()
                    .is_ok_and(|written| written.lost_round)
                    .then_some(position)
            })
            .collect();

        // The sibling changes of one batch have the same parent, so their
        // routes reconcile together. They otherwise lose the gate of the
        // parent to each other, and end in recovery.
        let mut routes = BTreeMap::<&CollectionAddress, Vec<(Vec<u8>, NodeId)>>::new();
        for (attempt, written) in attempts.iter().zip(&written) {
            if let Some(route) = written.as_ref().ok().and_then(|w| w.coordinated.route()) {
                routes
                    .entry(attempt.change.collection())
                    .or_default()
                    .push((route.key.clone(), route.target));
            }
        }
        let reconciling: Vec<_> = routes
            .iter()
            .map(|(collection, routes)| self.reconcile_parents(collection, routes.clone(), None))
            .collect();
        let reconciled = join_all_bounded(reconciling, parallelism).await;
        let reconciled: BTreeMap<_, _> = routes.keys().copied().zip(reconciled).collect();

        let settling: Vec<_> = attempts
            .iter()
            .zip(written)
            .map(|(attempt, written)| {
                attempt.settle_written(written, reconciled.get(attempt.change.collection()))
            })
            .collect();
        let settled = join_all_bounded(settling, parallelism).await;

        let mut leaving = Participants::default();
        for (attempt, (_, departs)) in attempts.iter().zip(&settled) {
            if *departs {
                leaving.add(attempt);
            }
        }
        let left = leaving.leave(&self.topology, parallelism).await;

        let finalizing: Vec<_> = attempts
            .into_iter()
            .zip(settled)
            .map(|(attempt, (result, departs))| {
                let departed = departs.then(|| &left[attempt.change.collection()]);
                attempt.finalize_owned(result, departed)
            })
            .collect();
        let mut finalized = join_all_bounded(finalizing, parallelism).await.into_iter();
        let results = results
            .into_iter()
            .map(|result| {
                result.unwrap_or_else(|| finalized.next().expect("each attempt has a result"))
            })
            .collect();
        (results, lost)
    }

    /// Splits the node at `path` when `reason` still calls for it.
    pub(super) async fn split_path(
        &self,
        path: &ObjectPath,
        reason: &SplitReason,
        topology: StructuralTopology<'_>,
    ) -> Result<(), TransError> {
        // A joined split also gets its own structural identity. Recovery can
        // reconcile parents after the topology participant has a final
        // status, and a fresh identity prevents help-forward from mistaking
        // this in-flight split for stale work.
        let worker = TxId::new_at(rt::system_now());
        self.run(PlannedChange::split(path, reason)?, worker, topology)
            .await
    }

    /// Makes the parents that route the keys of `routes` to their nodes agree
    /// with the right-link chains of their children through the keys, so
    /// later descents route directly instead of walking right-links
    /// (ADR-073).
    ///
    /// This also heals a cascade: splitting a sibling whose own separator was
    /// never added still adds every intermediate separator, so the parent never
    /// grows unboundedly reliant on right-link walks. Idempotent and
    /// re-drivable: a lost CAS is re-queued for a later sweep. A parent that
    /// overflows splits beneath `topology_participant`, or beneath its own
    /// participant without one.
    pub(super) async fn reconcile_parents(
        &self,
        collection: &CollectionAddress,
        routes: Vec<(Vec<u8>, NodeId)>,
        topology_participant: Option<&TxId>,
    ) -> Result<(), UnreconciledParents> {
        let topology = match topology_participant {
            Some(id) => StructuralTopology::Joined(id),
            None => StructuralTopology::Owned,
        };
        let mut reconciliation = self.reconciler.begin(collection, routes);
        loop {
            match self.reconciler.reconcile(&mut reconciliation).await {
                Ok(ReconciliationOutcome::Reconciled) => return Ok(()),
                Ok(ReconciliationOutcome::ParentRequiresSplit(first)) => {
                    let mut failed = None;
                    let mut next = Some(first);
                    while let Some(action) = next {
                        let split =
                            Box::pin(self.split_path(&action.path, &action.reason, topology));
                        if let Err(error) = split.await {
                            failed.get_or_insert(error);
                        }
                        next = reconciliation.next_split();
                    }
                    if let Some(error) = failed {
                        // A split beneath the participant of another change
                        // can leave its intent to that participant.
                        let keys = match topology {
                            StructuralTopology::Joined(_) => None,
                            StructuralTopology::Owned => Some(unresolved(&reconciliation)),
                        };
                        return Err(UnreconciledParents { error, keys });
                    }
                }
                Err(error) => {
                    return Err(UnreconciledParents {
                        error,
                        keys: Some(unresolved(&reconciliation)),
                    });
                }
            }
        }
    }

    // Fixture: lets recovery tests coordinate a change with a prepared intent
    // of their own.
    /// Coordinates `change` after its intent `prepared` is written and its
    /// topology participant is admitted.
    #[cfg(test)]
    pub(super) async fn coordinate(
        &self,
        change: PlannedChange<'_>,
        worker: &TxId,
        prepared: PreparedIntent,
    ) -> ChangeAttemptOutcome {
        StructuralChangeAttempt {
            lifecycle: self,
            change,
            identity: *worker,
        }
        .coordinate(prepared)
        .await
    }
}

impl<'a> PlannedChange<'a> {
    /// Plans a split of the tree node at `path`.
    pub(super) fn split(path: &'a ObjectPath, reason: &'a SplitReason) -> Result<Self, TransError> {
        let (collection, target) = match path {
            ObjectPath::TreeRoot { collection } => (collection, SplitTarget::Root),
            ObjectPath::Node { collection, id } => (collection, SplitTarget::NonRoot(id)),
            _ => return Err(TransError::other("split candidate is not a tree node")),
        };
        Ok(Self::Split {
            collection,
            target,
            reason,
        })
    }

    fn collection(self) -> &'a CollectionAddress {
        match self {
            Self::Split { collection, .. } | Self::Merge { collection, .. } => collection,
        }
    }

    fn source_node_id(self) -> Option<&'a NodeId> {
        match self {
            Self::Split { target, .. } => target.source_node_id(),
            Self::Merge { source, .. } => Some(source),
        }
    }

    fn kind(self) -> ChangeKind {
        match self {
            Self::Split { .. } => ChangeKind::Split,
            Self::Merge { .. } => ChangeKind::Merge,
        }
    }
}

impl ChangeAttemptOutcome {
    pub(super) fn completed() -> Self {
        Self {
            result: Ok(()),
            state: ChangeAttemptResult::Completed,
        }
    }

    pub(super) fn retry_cleanly(result: Result<(), TransError>) -> Self {
        Self {
            result,
            state: ChangeAttemptResult::RetryCleanly,
        }
    }

    pub(super) fn recovery_required(ready: ReadyIntent, error: TransError) -> Self {
        Self {
            result: Err(error),
            state: ChangeAttemptResult::RecoveryRequired(Box::new(ready)),
        }
    }
}

impl<W: AttemptWorker> StructuralChangeAttempt<'_, W> {
    /// The structural identity of the change.
    fn worker(&self) -> &TxId {
        self.identity.id()
    }

    /// Completes the change of an owned participant after `reconciled`, the
    /// reconciliation of the parents of its batch, and settles its intent.
    /// Returns the result of the change, and whether its participant can
    /// leave the topology.
    async fn settle_written(
        &self,
        written: Result<Written, TransError>,
        reconciled: Option<&Result<(), UnreconciledParents>>,
    ) -> (Result<(), TransError>, bool) {
        let Written {
            coordinated,
            cancellation,
            lost_round: _,
        } = match written {
            Ok(written) => written,
            Err(error) => return (Err(error), false),
        };
        let outcome = match coordinated {
            Coordinated::Ended(outcome) => outcome,
            Coordinated::Landed(landed) => {
                let reconciled = match (reconciled, &landed.route) {
                    (Some(Err(failed)), Some(route)) if failed.includes(&route.key) => {
                        Err(failed.error.clone())
                    }
                    _ => Ok(()),
                };
                self.complete(landed, reconciled).await
            }
        };
        self.settle(outcome, &cancellation).await
    }

    async fn prepare_intent(&self, participant: &TxId) -> Result<PreparedIntent, TransError> {
        self.lifecycle
            .recovery
            .prepare_intent(
                self.change.collection(),
                self.change.source_node_id(),
                self.change.kind(),
                participant,
            )
            .await
    }

    /// Makes the change alone: its node writes, the reconciliation of its
    /// parent, and the completion of its intent.
    async fn coordinate(&self, prepared: PreparedIntent) -> ChangeAttemptOutcome {
        match self.write_nodes(prepared).await {
            Coordinated::Ended(outcome) => outcome,
            Coordinated::Landed(landed) => {
                let reconciled = match &landed.route {
                    Some(ParentRoute { key, target }) => {
                        self.lifecycle
                            .reconcile_parents(
                                self.change.collection(),
                                vec![(key.clone(), *target)],
                                Some(landed.ready.participant()),
                            )
                            .await
                    }
                    None => Ok(()),
                };
                self.complete(landed, reconciled.map_err(|failed| failed.error))
                    .await
            }
        }
    }

    /// Gates the source of the change, makes its node writes, and opens the
    /// gate. After an error, the gate can stay for recovery.
    async fn write_nodes(&self, prepared: PreparedIntent) -> Coordinated {
        let lifecycle = self.lifecycle;
        let collection = self.change.collection();
        debug_assert!(prepared.targets(collection, self.change.source_node_id()));
        let acquisition = match self.change {
            PlannedChange::Split { .. } => GateAcquisition::WoundWait,
            // A merge is optional maintenance and must not abort user
            // transactions (ADR-073).
            PlannedChange::Merge { .. } => GateAcquisition::Polite,
        };
        let (node, observation) = match lifecycle
            .structural_nodes
            .gates()
            .acquire_gate(
                collection,
                self.change.source_node_id(),
                self.worker(),
                acquisition,
            )
            .await
        {
            Ok(Some(acquired)) => acquired,
            Ok(None) => {
                return Coordinated::Ended(ChangeAttemptOutcome::retry_cleanly(Err(
                    TransError::Retry,
                )));
            }
            Err(error) => {
                return Coordinated::Ended(ChangeAttemptOutcome::retry_cleanly(Err(error)));
            }
        };
        let (ready, applied) = match self.change {
            PlannedChange::Split { target, reason, .. } => {
                let planned =
                    lifecycle
                        .splitter
                        .prepare(target, reason, self.worker(), node, &prepared);
                let (ready, plan) = match self.mark_ready(planned, prepared, &observation).await {
                    Ok(ready) => ready,
                    Err(outcome) => return Coordinated::Ended(outcome),
                };
                let applied = lifecycle
                    .splitter
                    .apply(collection, reason, &observation, plan)
                    .await;
                (ready, applied)
            }
            PlannedChange::Merge { source, reason, .. } => {
                let planned = lifecycle.merger.prepare(collection, node, reason).await;
                let (ready, plan) = match self.mark_ready(planned, prepared, &observation).await {
                    Ok(ready) => ready,
                    Err(outcome) => return Coordinated::Ended(outcome),
                };
                let applied = lifecycle
                    .merger
                    .apply(collection, source, &observation, ready.id(), plan)
                    .await;
                (ready, applied)
            }
        };
        match applied {
            Ok(Applied::Landed(route)) => Coordinated::Landed(LandedChange { ready, route }),
            Ok(Applied::Stopped) => Coordinated::Ended(self.stop_ready(ready).await),
            Err(error) => Coordinated::Ended(ChangeAttemptOutcome::recovery_required(ready, error)),
        }
    }

    /// Transitions the structural intent to Ready while its source gate is
    /// still held, or ends a change that is not necessary while the intent
    /// is still Preparing.
    async fn mark_ready<P>(
        &self,
        planned: Prepared<P>,
        prepared: PreparedIntent,
        observation: &LeafObservation,
    ) -> Result<(ReadyIntent, P), ChangeAttemptOutcome> {
        let (change, plan) = match planned {
            Prepared::Cancel(result) => return Err(self.cancel_preparing(result).await),
            Prepared::ReclaimOnly { node, reclaimed } => {
                return Err(self
                    .finish_reclamation_only(node, observation, &reclaimed)
                    .await);
            }
            Prepared::Ready { change, plan } => (change, plan),
        };
        match self
            .lifecycle
            .recovery
            .mark_ready(prepared, observation, change)
            .await
        {
            ReadyIntentTransition::Ready(ready) => Ok((ready, plan)),
            ReadyIntentTransition::RetryCleanly(error) => {
                Err(self.cancel_preparing(Err(error)).await)
            }
            ReadyIntentTransition::RecoveryRequired(ready, error) => {
                Err(ChangeAttemptOutcome::recovery_required(ready, error))
            }
        }
    }

    /// Deletes the Ready intent of a change whose node writes landed, once
    /// `reconciled` reports that its parent agrees with its route.
    async fn complete(
        &self,
        landed: LandedChange,
        reconciled: Result<(), TransError>,
    ) -> ChangeAttemptOutcome {
        if let Err(error) = reconciled {
            return ChangeAttemptOutcome::recovery_required(landed.ready, error);
        }
        self.finish_ready(landed.ready).await
    }

    /// Releases the source gate of a Ready change that did not take effect,
    /// and deletes its intent.
    async fn stop_ready(&self, ready: ReadyIntent) -> ChangeAttemptOutcome {
        if let Err(error) = self.release_gate().await {
            return ChangeAttemptOutcome::recovery_required(ready, error);
        }
        let mut outcome = self.finish_ready(ready).await;
        outcome.result = outcome.result.and(Err(TransError::Retry));
        outcome
    }

    /// Deletes an acknowledged Ready intent or leaves it for recovery.
    async fn finish_ready(&self, ready: ReadyIntent) -> ChangeAttemptOutcome {
        match self.lifecycle.recovery.complete_ready(ready).await {
            ReadyIntentCompletion::Completed => ChangeAttemptOutcome::completed(),
            ReadyIntentCompletion::RecoveryRequired(ready, error) => ChangeAttemptOutcome {
                result: Err(error),
                state: ChangeAttemptResult::RecoveryRequired(ready),
            },
        }
    }

    /// Releases the structural gate while the intent is still safe to discard.
    async fn cancel_preparing(&self, result: Result<(), TransError>) -> ChangeAttemptOutcome {
        let release = self.release_gate().await;
        ChangeAttemptOutcome::retry_cleanly(release.and(result))
    }

    /// Persists compaction and opens the gate in the same CAS when the change
    /// is not necessary. The intent is still Preparing and can be discarded
    /// through the ordinary clean-cancellation path.
    async fn finish_reclamation_only(
        &self,
        node: Node,
        observation: &LeafObservation,
        reclaimed: &[TxId],
    ) -> ChangeAttemptOutcome {
        match self.store_reclaimed(node, observation, reclaimed).await {
            Ok(()) => ChangeAttemptOutcome::retry_cleanly(Ok(())),
            Err(TransError::Retry) => self.cancel_preparing(Err(TransError::Retry)).await,
            Err(error) => {
                let _ = self.release_gate().await;
                ChangeAttemptOutcome::retry_cleanly(Err(error))
            }
        }
    }

    /// Stores the compacted source `node` without the gate of this worker, with
    /// a CAS on `observation`. A lost CAS gives `Retry`.
    async fn store_reclaimed(
        &self,
        mut node: Node,
        observation: &LeafObservation,
        reclaimed: &[TxId],
    ) -> Result<(), TransError> {
        node.locks_mut().remove_structural_gate(self.worker());
        self.lifecycle
            .structural_nodes
            .store_structural_node(&node, observation)
            .await?
            .ok_or(TransError::Retry)?;
        let split_avoided = matches!(self.change, PlannedChange::Split { .. });
        self.lifecycle.reclamation.record(reclaimed, split_avoided);
        Ok(())
    }

    async fn release_gate(&self) -> Result<(), TransError> {
        // Proof: shared local knowledge (same cache, one acquisition). The
        // worker acquired the gate through this cache.
        self.lifecycle
            .structural_nodes
            .gates()
            .release_gate(
                self.change.collection(),
                self.change.source_node_id(),
                self.worker(),
                Requirement::ANY,
            )
            .await
            .map(|_| ())
    }

    /// Discards the Preparing intent of a change that stopped cleanly.
    /// Returns the result of the change, and whether its participant can
    /// leave the topology, because the participant has no intent left.
    async fn settle(
        &self,
        outcome: ChangeAttemptOutcome,
        prepared: &PreparedIntentCancellation,
    ) -> (Result<(), TransError>, bool) {
        let ChangeAttemptOutcome { result, state } = outcome;
        match state {
            ChangeAttemptResult::Completed => (result, true),
            ChangeAttemptResult::RetryCleanly => {
                match self.lifecycle.recovery.discard_prepared(prepared).await {
                    Ok(()) => (result, true),
                    Err(error) => (result.and(Err(error)), false),
                }
            }
            ChangeAttemptResult::RecoveryRequired(_ready) => (result, false),
        }
    }
}

impl StructuralChangeAttempt<'_, TxId> {
    /// Makes the change beneath the topology participant of another change.
    async fn run_joined(&self, participant: &TxId) -> Result<(), TransError> {
        let lifecycle = self.lifecycle;
        let owner = lifecycle
            .structural_nodes
            .begin_owned_worker(
                &self.identity,
                self.change.collection(),
                self.change.source_node_id(),
            )
            .await?;
        let result = match self.prepare_intent(participant).await {
            Ok(prepared) => {
                let cancellation = prepared.cancellation_witness();
                let outcome = self.coordinate(prepared).await;
                self.settle(outcome, &cancellation).await.0
            }
            Err(error) => Err(error),
        };
        lifecycle.structural_nodes.end_worker(owner, &result).await;
        if result.is_err() {
            lifecycle.recovery_wake.notify_one();
        }
        result
    }
}

impl StructuralChangeAttempt<'_, OwnerOperation> {
    /// Persists the recovery manifest of the owned topology participant, and
    /// writes the Preparing intent of the change beneath it.
    async fn prepare_owned(
        &self,
    ) -> Result<(PreparedIntent, PreparedIntentCancellation), TransError> {
        self.lifecycle
            .topology
            .begin(
                self.change.collection(),
                self.change.source_node_id(),
                self.worker(),
            )
            .await?;
        let prepared = self.prepare_intent(self.worker()).await?;
        let cancellation = prepared.cancellation_witness();
        Ok((prepared, cancellation))
    }

    /// Makes the node writes of the change of an owned participant, after
    /// its collection admission in `joined`.
    async fn write_admitted(
        &self,
        prepared: Result<(PreparedIntent, PreparedIntentCancellation), TransError>,
        joined: &RecordResults<'_>,
        way: SplitWay,
    ) -> Result<Written, TransError> {
        let (prepared, cancellation) = prepared?;
        let written = |coordinated, lost_round| {
            Ok(Written {
                coordinated,
                cancellation,
                lost_round,
            })
        };
        if let Err(error) = &joined[self.change.collection()] {
            let outcome = ChangeAttemptOutcome::retry_cleanly(Err(error.clone()));
            return written(Coordinated::Ended(outcome), false);
        }
        let (
            SplitWay::Round,
            PlannedChange::Split {
                collection,
                target: SplitTarget::NonRoot(source),
                reason,
            },
        ) = (way, self.change)
        else {
            return written(self.write_nodes(prepared).await, false);
        };
        match self.lifecycle.splitter.fits_round(collection, source).await {
            Ok(true) => {}
            Ok(false) => return written(self.write_nodes(prepared).await, false),
            Err(error) => {
                let outcome = ChangeAttemptOutcome::retry_cleanly(Err(error));
                return written(Coordinated::Ended(outcome), false);
            }
        }
        match self
            .split_in_round(collection, source, reason, prepared)
            .await
        {
            RoundSplit::Coordinated(coordinated) => written(coordinated, false),
            RoundSplit::Lost(outcome) => written(Coordinated::Ended(outcome), true),
        }
    }

    /// Splits the non-root leaf `source` in one coordinator round, without a
    /// structural gate (ADR-128). The intent of this owned participant tells
    /// recovery whose status decides whether the source CAS can still land.
    async fn split_in_round(
        &self,
        collection: &CollectionAddress,
        source: &NodeId,
        reason: &SplitReason,
        prepared: PreparedIntent,
    ) -> RoundSplit {
        let lifecycle = self.lifecycle;
        let path = ObjectPath::tree_node(collection, Some(source));
        let written = lifecycle
            .structural_nodes
            .gates()
            .with_quiet_leaf(&path, self.worker(), |node, observation| {
                self.write_round_split(collection, source, reason, prepared, node, observation)
            })
            .await;
        // The clean-up is outside of the round, so that the writers of the leaf
        // do not wait for it.
        let ended = match written {
            Ok(Some(RoundWrites::Ended(coordinated))) => coordinated,
            Ok(Some(RoundWrites::Unready { created, error })) => {
                lifecycle
                    .recovery
                    .discard_created_node(collection, &created)
                    .await;
                Coordinated::Ended(ChangeAttemptOutcome::retry_cleanly(Err(error)))
            }
            Ok(Some(RoundWrites::Lost { ready, created })) => {
                match lifecycle.recovery.undo_split(ready, &created).await {
                    ReadyIntentCompletion::Completed => {
                        return RoundSplit::Lost(ChangeAttemptOutcome::completed());
                    }
                    ReadyIntentCompletion::RecoveryRequired(ready, error) => {
                        Coordinated::Ended(ChangeAttemptOutcome::recovery_required(*ready, error))
                    }
                }
            }
            // The next attempt gives the result of the change.
            Ok(Some(RoundWrites::ReclamationLost)) => {
                return RoundSplit::Lost(ChangeAttemptOutcome::retry_cleanly(Ok(())));
            }
            Ok(None) => {
                Coordinated::Ended(ChangeAttemptOutcome::retry_cleanly(Err(TransError::Retry)))
            }
            Err(error) => Coordinated::Ended(ChangeAttemptOutcome::retry_cleanly(Err(error))),
        };
        RoundSplit::Coordinated(ended)
    }

    /// Makes the writes of a split in its coordinator round: the Ready intent
    /// and the created node at the same time, and then the source CAS on
    /// `observation`. `node` is the source as [`GateLocker::with_quiet_leaf`]
    /// gives it.
    ///
    /// [`GateLocker::with_quiet_leaf`]: crate::node_locking::GateLocker::with_quiet_leaf
    async fn write_round_split(
        &self,
        collection: &CollectionAddress,
        source: &NodeId,
        reason: &SplitReason,
        prepared: PreparedIntent,
        mut node: Node,
        observation: LeafObservation,
    ) -> RoundWrites {
        let lifecycle = self.lifecycle;
        let cancelled = |result| {
            RoundWrites::Ended(Coordinated::Ended(ChangeAttemptOutcome::retry_cleanly(
                result,
            )))
        };
        // Before the plan, because each CAS of the round can be the first one that
        // stores the values of the removed holders (ADR-126).
        let kept = lifecycle
            .splitter
            .keep_instant_body(&mut node, &observation)
            .await;
        if let Err(error) = kept {
            return cancelled(Err(error));
        }
        let target = SplitTarget::NonRoot(source);
        let planned = lifecycle
            .splitter
            .prepare(target, reason, self.worker(), node, &prepared);
        let (change, split) = match planned {
            Prepared::Cancel(result) => return cancelled(result),
            Prepared::ReclaimOnly { node, reclaimed } => {
                return match self.store_reclaimed(node, &observation, &reclaimed).await {
                    Err(TransError::Retry) => RoundWrites::ReclamationLost,
                    result => cancelled(result),
                };
            }
            Prepared::Ready {
                change,
                plan: SplitPlan::NonRoot(split),
            } => (change, split),
            Prepared::Ready { .. } => unreachable!("the split of a non-root node has one sibling"),
        };
        let (ready, created) = futures::join!(
            lifecycle
                .recovery
                .mark_ready(prepared, &observation, change),
            lifecycle.splitter.create_sibling(collection, &split),
        );
        let ready = match ready {
            ReadyIntentTransition::Ready(ready) => ready,
            ReadyIntentTransition::RetryCleanly(error) => {
                return RoundWrites::Unready {
                    created: *split.created_id(),
                    error,
                };
            }
            ReadyIntentTransition::RecoveryRequired(ready, error) => {
                return RoundWrites::Ended(Coordinated::Ended(
                    ChangeAttemptOutcome::recovery_required(ready, error),
                ));
            }
        };
        if let Err(error) = created {
            return RoundWrites::Ended(Coordinated::Ended(
                ChangeAttemptOutcome::recovery_required(ready, error),
            ));
        }
        let created = *split.created_id();
        match lifecycle
            .splitter
            .shrink_source(collection, reason, &observation, split)
            .await
        {
            Ok(Some(route)) => RoundWrites::Ended(Coordinated::Landed(LandedChange {
                ready,
                route: Some(route),
            })),
            Ok(None) => RoundWrites::Lost { ready, created },
            // The CAS can still land. It adds no holder, so only recovery has
            // to fence it.
            Err(error) => RoundWrites::Ended(Coordinated::Ended(
                ChangeAttemptOutcome::recovery_required(ready, error),
            )),
        }
    }

    /// Gives the owned participant its final status, after its departure
    /// `departed`, if it could depart, and ends the owner operation of the
    /// attempt.
    async fn finalize_owned(
        self,
        result: Result<(), TransError>,
        departed: Option<&Result<(), TransError>>,
    ) -> Result<(), TransError> {
        let lifecycle = self.lifecycle;
        // One departure CAS removes all the participants of a collection, so
        // its error does not fail the changes that landed. Garbage collection
        // removes a participant with a final status and no intents.
        let departure_failed = departed.is_some_and(|departed| departed.is_err());
        // The join of the participant can still land (ADR-106), so the owner
        // operation stays unresolved.
        let may_land = result.as_ref().is_err_and(TransError::write_may_land);
        let worker = *self.identity.id();
        self.identity.settle(may_land);
        if may_land {
            lifecycle.topology.abandon_in_doubt(&worker).await;
        } else {
            lifecycle.topology.finalize(&worker).await;
        }
        if result.is_err() || departure_failed {
            lifecycle.recovery_wake.notify_one();
        }
        result
    }
}

/// The owned topology participants of one sweep, grouped by collection.
#[derive(Default)]
struct Participants<'a, 'w> {
    by_collection: BTreeMap<&'a CollectionAddress, Vec<&'w OwnerOperation>>,
}

/// The result of one CAS on the record of each collection.
type RecordResults<'a> = BTreeMap<&'a CollectionAddress, Result<(), TransError>>;

impl<'a, 'w> Participants<'a, 'w> {
    fn add(&mut self, attempt: &'w StructuralChangeAttempt<'a, OwnerOperation>) {
        self.by_collection
            .entry(attempt.change.collection())
            .or_default()
            .push(&attempt.identity);
    }

    /// Admits the participants of each collection with one CAS.
    async fn join(
        self,
        topology: &TopologyMembership,
        parallelism: NonZeroUsize,
    ) -> RecordResults<'a> {
        let joins: Vec<_> = self
            .by_collection
            .iter()
            .map(|(collection, workers)| topology.join(collection, workers))
            .collect();
        let results = join_all_bounded(joins, parallelism).await;
        self.by_collection.into_keys().zip(results).collect()
    }

    /// Removes the participants of each collection with one CAS.
    async fn leave(
        self,
        topology: &TopologyMembership,
        parallelism: NonZeroUsize,
    ) -> RecordResults<'a> {
        // Proof: shared local knowledge (same cache, one acquisition). `join`
        // admitted the participants through this cache.
        let leaves: Vec<_> = self
            .by_collection
            .iter()
            .map(|(collection, workers)| {
                let ids: Vec<TxId> = workers.iter().map(|worker| *worker.id()).collect();
                async move { topology.leave(collection, &ids, Requirement::ANY).await }
            })
            .collect();
        let results = join_all_bounded(leaves, parallelism).await;
        self.by_collection
            .into_keys()
            .zip(results.into_iter().map(|left| left.map(|_| ())))
            .collect()
    }
}

/// Returns the keys of the routes of `reconciliation` whose parents do not
/// agree with them yet.
fn unresolved(reconciliation: &ParentReconciliation) -> BTreeSet<Vec<u8>> {
    reconciliation
        .unresolved_keys()
        .map(<[u8]>::to_vec)
        .collect()
}
