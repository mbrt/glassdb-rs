use std::collections::{BTreeMap, BTreeSet};
use std::ops::{AddAssign, Sub};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use glassdb_data::{LogicalKey, ObjectPath, TxId};
use glassdb_storage::{
    CurrentState, InlinePolicy, LeafEntry, MarkIds, Requirement, StorageError, TreeRouter,
};

use super::handle_state::HandleState;
use crate::access::{AccessSet, ReadPredicate, WriteOp};
use crate::backup_participants::{BackupParticipants, CommitPermit};
use crate::error::TransError;
use crate::gc_hints::GcHints;
use crate::instant::{KnownSide, MarkState};
use crate::key_state_resolver::HolderResolution;
use crate::leaf_coord::{
    CoordinatedOutcome, LeafCoordinator, LeafOperation, MemberOutcome, MemberPolicy, ReloadCause,
    ResolveCtx, StageAdmission, StageDraft, StagedLeaf, Step,
};
use crate::node_locking::{GateAcquisition, NodeLockReconciler, leaf_collection};
use crate::structural::StructuralHintSink;

/// Direct same-leaf commit coverage for one snapshot or accumulated interval.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirectCommitStats {
    /// Mutation attempts shaped and routed for direct commit.
    pub candidates: u64,
    /// Candidates that committed directly.
    pub completed: u64,
}

impl AddAssign for DirectCommitStats {
    fn add_assign(&mut self, rhs: Self) {
        // Destructuring fails to compile when a field is added and not summed.
        let Self {
            candidates,
            completed,
        } = rhs;
        self.candidates += candidates;
        self.completed += completed;
    }
}

impl Sub for DirectCommitStats {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self {
        Self {
            candidates: self.candidates.saturating_sub(rhs.candidates),
            completed: self.completed.saturating_sub(rhs.completed),
        }
    }
}

#[derive(Default)]
struct DirectCommitCounters {
    candidates: AtomicU64,
    completed: AtomicU64,
}

/// Owns the direct same-leaf commit subprotocol.
#[derive(Clone)]
pub(crate) struct DirectCommit {
    router: TreeRouter,
    coord: LeafCoordinator,
    inline_policy: InlinePolicy,
    structural_hints: StructuralHintSink,
    gc_hints: GcHints,
    participants: BackupParticipants,
    counters: Arc<DirectCommitCounters>,
}

impl DirectCommit {
    /// Creates direct commit over the engine's shared collaborators.
    pub(crate) fn new(
        router: TreeRouter,
        coord: LeafCoordinator,
        inline_policy: InlinePolicy,
        structural_hints: StructuralHintSink,
        gc_hints: GcHints,
        participants: BackupParticipants,
    ) -> Self {
        DirectCommit {
            router,
            coord,
            inline_policy,
            structural_hints,
            gc_hints,
            participants,
            counters: Arc::new(DirectCommitCounters::default()),
        }
    }

    /// Returns and resets direct-commit coverage counters.
    pub(super) fn stats_and_reset(&self) -> DirectCommitStats {
        DirectCommitStats {
            candidates: self.counters.candidates.swap(0, Ordering::Relaxed),
            completed: self.counters.completed.swap(0, Ordering::Relaxed),
        }
    }

    /// Attempts one atomic direct commit for a complete point transaction.
    ///
    /// An eligible member publishes every output in one conditional leaf CAS.
    /// It creates no transaction record or lock and has no write-back phase.
    /// Certified losses either replay the body or fall back to a locked commit;
    /// an unresolved in-doubt CAS never leads to a body replay (ADR-061).
    pub(super) async fn try_commit(
        &self,
        id: &TxId,
        accesses: &AccessSet,
        state: &mut HandleState,
    ) -> Result<DirectOutcome, TransError> {
        let Some(member) = direct_member(accesses) else {
            return Ok(DirectOutcome::Locked);
        };
        // A zero policy disables the protocol even for all-delete members. All
        // put bytes must be durable in the commit leaf itself.
        if !self.inline_policy.admits_value(0)
            || member.keys.iter().any(|key| {
                matches!(
                    &key.write,
                    Some(DirectWrite::Put(value))
                        if !self.inline_policy.admits_value(value.len())
                )
            })
        {
            return Ok(DirectOutcome::Locked);
        }
        let Some(mut leaf_path) = self.route_member(&member).await? else {
            return Ok(DirectOutcome::Locked);
        };
        self.counters.candidates.fetch_add(1, Ordering::Relaxed);

        // A split can stale the path between grouping and submission. One fresh
        // regroup preserves direct commit for that race; repeated topology
        // churn falls back instead of borrowing the coordinator's CAS budget.
        let mut rerouted = false;
        loop {
            let operation = DirectCommitOperation::new(
                *id,
                leaf_path.clone(),
                member.clone(),
                self.inline_policy,
                self.structural_hints.clone(),
                self.participants.clone(),
            );
            // `route_member` found the leaf in the same cache, so a missing
            // leaf here is a later read, for example after a reclamation. The
            // locking path decides the absence at its barrier, so direct
            // commit needs no proof for it. A round gives each member whose
            // CAS can have landed an outcome, also when it fails later, so this
            // error proves that nothing landed (ADR-092, ADR-105).
            let outcome = match self.coord.coordinate(operation).await {
                Ok(outcome) => outcome,
                Err(TransError::Storage(
                    StorageError::NotFound | StorageError::StaleCollection,
                )) => return Ok(DirectOutcome::Locked),
                Err(error) => return Err(error),
            };
            match outcome {
                DirectMutationOutcome::Landed(predecessors) => {
                    self.counters.completed.fetch_add(1, Ordering::Relaxed);
                    state.commit();
                    self.gc_hints.schedule_all(predecessors);
                    return Ok(DirectOutcome::Committed);
                }
                DirectMutationOutcome::InDoubt(msg) => {
                    return Err(TransError::Storage(StorageError::Unavailable(msg)));
                }
                DirectMutationOutcome::Replay => return Ok(DirectOutcome::Replay),
                DirectMutationOutcome::Reroute if !rerouted => {
                    let Some(path) = self.route_member(&member).await? else {
                        return Ok(DirectOutcome::Locked);
                    };
                    leaf_path = path;
                    rerouted = true;
                }
                DirectMutationOutcome::Locked => return Ok(DirectOutcome::Locked),
                DirectMutationOutcome::Reroute => {
                    return Ok(DirectOutcome::Locked);
                }
            }
        }
    }

    /// Finds the leaf to which all dependencies of `member` route, if there
    /// is one.
    async fn route_member(&self, member: &DirectMember) -> Result<Option<ObjectPath>, TransError> {
        let keys = member
            .keys
            .iter()
            .map(|key| (key.key.clone(), ()))
            .collect::<Vec<_>>();
        // A missing route can come from a cached absence. The locking path
        // proves it at its barrier, so the caller falls back to it.
        let groups = match self
            .router
            .route_keys_checking_leaf(keys, Requirement::ANY)
            .await
        {
            Ok(groups) => groups,
            Err(StorageError::NotFound | StorageError::StaleCollection) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(match groups.as_slice() {
            [group] => Some(group.path().clone()),
            _ => None,
        })
    }
}

/// One normalized point dependency and its optional final mutation.
#[derive(Clone)]
struct DirectKey {
    key: LogicalKey,
    raw_key: Vec<u8>,
    read: Option<ReadPredicate>,
    write: Option<DirectWrite>,
}

/// A directly publishable final mutation.
#[derive(Clone)]
enum DirectWrite {
    Put(Arc<[u8]>),
    Delete,
}

/// A complete point-access transaction in deterministic key order.
#[derive(Clone)]
struct DirectMember {
    keys: Arc<[DirectKey]>,
    has_reads: bool,
}

impl DirectMember {
    fn output_keys(&self) -> impl Iterator<Item = &DirectKey> {
        self.keys.iter().filter(|key| key.write.is_some())
    }
}

/// Commits one complete same-leaf point transaction in a single leaf CAS.
struct DirectCommitOperation {
    id: TxId,
    leaf_path: ObjectPath,
    member: DirectMember,
    inline: InlinePolicy,
    structural_hints: StructuralHintSink,
    /// Output states replaced by the last proposed publication. The outer
    /// option distinguishes "not staged" from a staged create over absence.
    staged_over: Mutex<Option<BTreeMap<Vec<u8>, CurrentState>>>,
    /// Once any exact output marker is observed, the leaf CAS atomically proves
    /// the whole member landed even if a later planned change or CAS replaces it.
    landed_proven: AtomicBool,
    participants: BackupParticipants,
    /// Lets the member land on a leaf that a backup marked, before the backup
    /// instant (ADR-132).
    permit: Mutex<Option<CommitPermit>>,
}

impl DirectCommitOperation {
    fn new(
        id: TxId,
        leaf_path: ObjectPath,
        member: DirectMember,
        inline: InlinePolicy,
        structural_hints: StructuralHintSink,
        participants: BackupParticipants,
    ) -> Self {
        Self {
            id,
            leaf_path,
            member,
            inline,
            structural_hints,
            staged_over: Mutex::new(None),
            landed_proven: AtomicBool::new(false),
            participants,
            permit: Mutex::new(None),
        }
    }

    /// Returns transaction-record references displaced by the landed member.
    fn predecessors(&self) -> Vec<TxId> {
        let mut predecessors = BTreeSet::new();
        if let Some(staged) = self.staged_over.lock().unwrap().as_ref() {
            // Inline values and tombstones can have direct-commit writers. Scans find
            // any transaction records that remain behind those states.
            predecessors.extend(staged.values().filter_map(|state| match state {
                CurrentState::External { writer } => Some(*writer),
                _ => None,
            }));
        }
        predecessors.into_iter().collect()
    }

    /// Resolves all dependencies against one staged leaf state.
    async fn resolve_keys(
        &self,
        ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Vec<HolderResolution>, TransError> {
        let mut resolutions = Vec::with_capacity(self.member.keys.len());
        for key in self.member.keys.iter() {
            resolutions.push(
                ctx.key_state
                    .resolve_holders(&key.key, staged.entry(&key.raw_key), None, ctx.requirement)
                    .await?,
            );
        }
        Ok(resolutions)
    }

    /// Admits a direct publication over the node locks, reporting whether a
    /// live holder or the mark of an instant blocks it. A direct commit never waits or
    /// wounds.
    async fn reconcile_node_blockers(
        &self,
        ctx: &ResolveCtx<'_>,
        draft: &mut StageDraft<'_>,
        changes_membership: bool,
    ) -> Result<bool, TransError> {
        // Pruning only the draft keeps this outside the lock lifecycle:
        // removals of holders with a final status become durable iff the
        // publication CAS lands.
        let reconciler = NodeLockReconciler::with_acquisition(
            ctx.key_state,
            ctx.tmon,
            &self.id,
            GateAcquisition::Polite,
        );
        if reconciler
            .admit_non_structural(draft.locks_mut())
            .await?
            .is_some()
        {
            return Ok(true);
        }
        // A direct commit has no record that keeps its side of an instant. So on a
        // marked leaf, it needs a permit until it knows that the instant
        // committed, and else it takes the locked commit (ADR-132). Snapshots
        // give no permit (ADR-133). The draft drops the marks that have ended.
        for (ids, state) in ctx.marks.prune(draft.locks_mut().marks_mut()) {
            if state == MarkState::Unknown && !self.hold_permit(&ids) {
                return Ok(true);
            }
        }
        Ok(reconciler
            .admit_publication(
                draft,
                leaf_collection(&self.leaf_path)?,
                ctx.requirement,
                changes_membership,
            )
            .await?
            .is_some())
    }

    /// Reports whether the member holds a permit for the mark `ids`, and gets
    /// one if it can.
    fn hold_permit(&self, ids: &MarkIds) -> bool {
        let mut permit = self.permit.lock().unwrap();
        if permit
            .as_ref()
            .is_some_and(|permit| *permit.instant() == ids.instant)
        {
            return true;
        }
        let next = self.participants.permit(ids, &self.leaf_path);
        let held = next.is_some();
        // Only backups give permits, and a leaf has the mark of one backup, so a
        // CAS needs one permit at most. A round plans only on a leaf that fences
        // its earlier CASes, so the permit of an earlier mark can end (ADR-105).
        if let Some(previous) = std::mem::replace(&mut *permit, next) {
            previous.settle();
        }
        held
    }

    /// Produces the ordinary policy decision after an in-doubt CAS, if any, has
    /// been resolved as a definite non-landing.
    async fn resolve_fresh(
        &self,
        ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
        resolutions: &[HolderResolution],
    ) -> Result<Step, TransError> {
        let changes_membership = self
            .member
            .keys
            .iter()
            .zip(resolutions)
            .any(|(key, state)| match key.write {
                Some(DirectWrite::Put(_)) => state.writer.is_none() || state.deleted,
                Some(DirectWrite::Delete) => state.writer.is_some() && !state.deleted,
                None => false,
            });

        let mut draft = staged.draft();
        if self
            .reconcile_node_blockers(ctx, &mut draft, changes_membership)
            .await?
        {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Moved,
            });
        }

        // Coordination blockers win over an invalidated-read replay. Replaying a body
        // while the same live holder remains would otherwise spin.
        if resolutions.iter().any(|state| !state.pending.is_empty()) {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Moved,
            });
        }
        if self
            .member
            .keys
            .iter()
            .zip(resolutions)
            .any(|(key, state)| {
                key.read.as_ref().is_some_and(|read| {
                    !read.validates(state.writer.as_ref(), draft.locks().membership_generation())
                })
            })
        {
            // Releasing a membership writer with a final status advances the staged
            // generation. A skipped publication would discard that change, so
            // replaying the same absence read could never converge. The locked
            // path makes the cleanup durable before validating the read.
            let outcome = if draft.membership_moved() {
                MemberOutcome::Moved
            } else {
                MemberOutcome::Replay
            };
            return Ok(Step::Skip { outcome });
        }

        let output_keys: BTreeSet<&[u8]> = self
            .member
            .output_keys()
            .map(|key| key.raw_key.as_slice())
            .collect();
        let retained_inline = staged
            .entries()
            .iter()
            .filter(|(key, _)| !output_keys.contains(key.as_slice()))
            .try_fold(0usize, |total, (_, entry)| {
                total.checked_add(entry.current.inline_len())
            });
        let output_inline = self.member.output_keys().try_fold(0usize, |total, key| {
            let len = match key.write.as_ref().expect("output key has a write") {
                DirectWrite::Put(value) => value.len(),
                DirectWrite::Delete => 0,
            };
            total.checked_add(len)
        });
        let admitted = retained_inline
            .zip(output_inline)
            .and_then(|(retained, output)| retained.checked_add(output))
            .is_some_and(|total| total <= self.inline.max_leaf_bytes);
        if !admitted {
            self.observe_pressure();
            return Ok(Step::Skip {
                outcome: MemberOutcome::Moved,
            });
        }

        // The outputs replace any entry of the same key, held or not.
        let mut predecessors = BTreeMap::new();
        let mut adds_key = false;
        for (key, state) in self.member.keys.iter().zip(resolutions) {
            let Some(write) = &key.write else {
                continue;
            };
            predecessors.insert(
                key.raw_key.clone(),
                state.resolved_current(staged.entry(&key.raw_key)),
            );
            let current = match write {
                DirectWrite::Put(value) => {
                    adds_key |= state.writer.is_none() || state.deleted;
                    CurrentState::Inline {
                        writer: self.id,
                        value: value.clone(),
                    }
                }
                DirectWrite::Delete => CurrentState::Tombstone { writer: self.id },
            };
            draft.put(
                key.raw_key.clone(),
                LeafEntry::new(key.raw_key.clone()).with_current(current),
            );
        }
        if changes_membership {
            draft.locks_mut().advance_membership_generation();
        }
        *self.staged_over.lock().unwrap() = Some(predecessors);
        Ok(draft.stage(
            StageAdmission::InlinePublication {
                adds_key,
                pressure_hint: self.member.keys.len() == 1,
            },
            MemberOutcome::Landed,
        ))
    }

    /// Reports single-key aggregate pressure without steering multi-key
    /// transactions toward a split that could separate their dependencies.
    fn observe_pressure(&self) {
        if self.member.keys.len() != 1 {
            return;
        }
        let key = self
            .member
            .output_keys()
            .next()
            .expect("a direct member has at least one output");
        let value_len = match key.write.as_ref().expect("output key has a write") {
            DirectWrite::Put(value) => value.len(),
            DirectWrite::Delete => 0,
        };
        if !self.inline.admits_value(value_len) {
            return;
        }
        self.structural_hints
            .observe_inline_pressure(&self.leaf_path, &key.raw_key, value_len);
    }

    /// Whether any current state is an exact output marker for this member.
    fn has_marker(&self, entries: &BTreeMap<Vec<u8>, LeafEntry>) -> bool {
        self.member.output_keys().any(|key| {
            entries
                .get(&key.raw_key)
                .is_some_and(|entry| self.is_marker(&entry.current, key))
        })
    }

    fn is_marker(&self, current: &CurrentState, key: &DirectKey) -> bool {
        if current.writer() != Some(&self.id) {
            return false;
        }
        match key.write.as_ref().expect("marker checks an output key") {
            DirectWrite::Put(value) => current.inline() == Some(value),
            DirectWrite::Delete => current.is_tombstone(),
        }
    }

    /// Proves that the last attempted CAS has not changed any output, so far.
    /// It proves that the CAS never lands only together with a fenced leaf.
    fn proves_non_landing(&self, resolutions: &[HolderResolution]) -> bool {
        let staged = self.staged_over.lock().unwrap();
        let Some(staged) = staged.as_ref() else {
            return false;
        };
        let mut durable_witness = false;
        for (key, state) in self
            .member
            .keys
            .iter()
            .zip(resolutions)
            .filter(|(key, _)| key.write.is_some())
        {
            let predecessor = staged
                .get(&key.raw_key)
                .expect("every direct output records its predecessor");
            if predecessor.writer() != state.writer.as_ref() {
                return false;
            }
            durable_witness |= match key.write.as_ref().expect("output key has a write") {
                DirectWrite::Put(_) => true,
                DirectWrite::Delete => predecessor.writer().is_some(),
            };
        }
        durable_witness
    }

    fn proven_landed(&self) -> bool {
        self.landed_proven.load(Ordering::Acquire)
    }

    fn remember_landed(&self) {
        self.landed_proven.store(true, Ordering::Release);
    }

    fn known_or(&self, in_doubt: bool, otherwise: MemberOutcome) -> MemberOutcome {
        if self.proven_landed() {
            MemberOutcome::Landed
        } else if in_doubt {
            self.in_doubt_outcome()
        } else {
            otherwise
        }
    }

    fn in_doubt_outcome(&self) -> MemberOutcome {
        MemberOutcome::InDoubt(format!(
            "direct commit for {} could not be resolved after an in-doubt CAS",
            self.id
        ))
    }

    fn definitive_loss(&self) -> MemberOutcome {
        if self.member.has_reads {
            MemberOutcome::Replay
        } else {
            MemberOutcome::Moved
        }
    }
}

#[async_trait]
impl MemberPolicy for DirectCommitOperation {
    fn observe_loaded(&self, entries: &BTreeMap<Vec<u8>, LeafEntry>) {
        // Proof: stable fact (no reuse). An exact output marker of this
        // identity proves an earlier publication.
        if self.has_marker(entries) {
            self.remember_landed();
        }
    }

    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        // Proof: stable fact (no reuse). An exact output marker of this
        // identity proves an earlier publication.
        if self.proven_landed() || self.has_marker(staged.entries()) {
            self.remember_landed();
            return Ok(Step::Skip {
                outcome: MemberOutcome::Landed,
            });
        }

        let resolutions = self.resolve_keys(ctx, staged).await?;
        let in_doubt = match ctx.cause {
            ReloadCause::Fresh => false,
            ReloadCause::Reloaded { in_doubt } => in_doubt,
        };
        // The loaded leaf fences an in-doubt CAS, so unchanged predecessors
        // prove that it never lands (ADR-105).
        if in_doubt && !self.proves_non_landing(&resolutions) {
            return Ok(Step::Skip {
                outcome: self.in_doubt_outcome(),
            });
        }
        self.resolve_fresh(ctx, staged, &resolutions).await
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn known_side(&self) -> KnownSide {
        // The backup instant comes after the end of the permit.
        match self.permit.lock().unwrap().as_ref() {
            Some(permit) => KnownSide::Before(*permit.instant()),
            None => KnownSide::Unknown,
        }
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        self.known_or(in_doubt, MemberOutcome::Moved)
    }

    fn reroute_outcome(&self, in_doubt: bool) -> MemberOutcome {
        self.known_or(in_doubt, MemberOutcome::Reroute)
    }

    fn excluded_outcome(&self, in_doubt: bool) -> MemberOutcome {
        self.known_or(in_doubt, self.definitive_loss())
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        self.member
            .keys
            .iter()
            .map(|key| key.raw_key.as_slice())
            .collect()
    }

    fn direct_publication_keys(&self) -> Vec<&[u8]> {
        self.member
            .output_keys()
            .map(|key| key.raw_key.as_slice())
            .collect()
    }
}

impl LeafOperation for DirectCommitOperation {
    type Output = DirectMutationOutcome;

    fn path(&self) -> &ObjectPath {
        &self.leaf_path
    }

    fn id(&self) -> &TxId {
        &self.id
    }

    fn requirement(&self) -> Requirement {
        // Proof: conditional mutation for a new publication. Stable fact (no
        // reuse) for an exact output marker of this identity, which proves an
        // earlier publication but not that the output is still current.
        Requirement::ANY
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError> {
        // The CAS of an in-doubt outcome can still land, and so can the CAS of
        // a round that the shutdown of the coordinator stopped.
        let definitive = outcome
            .as_ref()
            .is_some_and(|outcome| !matches!(outcome.outcome, MemberOutcome::InDoubt(_)));
        if definitive && let Some(permit) = self.permit.lock().unwrap().take() {
            permit.settle();
        }
        match outcome {
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            }) => Ok(DirectMutationOutcome::Landed(self.predecessors())),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(message),
                ..
            }) => Ok(DirectMutationOutcome::InDoubt(message)),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Replay,
                ..
            }) => Ok(DirectMutationOutcome::Replay),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Reroute,
                ..
            }) => Ok(DirectMutationOutcome::Reroute),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Moved | MemberOutcome::Conflict | MemberOutcome::LeafFull,
                ..
            })
            | None => Ok(DirectMutationOutcome::Locked),
            Some(_) => Err(TransError::other(
                "direct commit produced a non-commit outcome",
            )),
        }
    }
}

/// Result of one direct-commit operation at the leaf-mutation seam.
enum DirectMutationOutcome {
    Landed(Vec<TxId>),
    InDoubt(String),
    Replay,
    Reroute,
    Locked,
}

/// What a tried direct commit established about its transaction.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DirectOutcome {
    /// The one-CAS commit landed.
    Committed,
    /// Nothing durable landed and the body must be replayed.
    Replay,
    /// A locked commit must coordinate the transaction.
    Locked,
}

/// Converts the access set's complete point-mutation shape into direct-commit
/// state.
fn direct_member(accesses: &AccessSet) -> Option<DirectMember> {
    let shape = accesses.direct_shape()?;
    let keys = shape
        .points()
        .map(|point| DirectKey {
            key: point.key.clone(),
            raw_key: point.key.key().to_vec(),
            read: point.read.map(|read| read.predicate().clone()),
            write: point.write.map(|write| match write.operation() {
                WriteOp::Put(value) => DirectWrite::Put(value.clone()),
                WriteOp::Delete => DirectWrite::Delete,
            }),
        })
        .collect::<Vec<_>>();
    Some(DirectMember {
        keys: keys.into(),
        has_reads: shape.read_count() != 0,
    })
}

#[cfg(test)]
mod tests;
