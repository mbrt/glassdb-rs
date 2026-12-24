//! The leaf-mutation coordinator (ADR-028): the transaction-aware shared
//! mutation engine through which every leaf entry mutation flows.
//!
//! The only coordination primitive is a content compare-and-swap on a B-link
//! leaf: a node (`{prefix}/_n/<node-id>`) or the tree root (`{prefix}/_r`,
//! the root leaf while the collection is small, ADR-031). Concurrent
//! transactions contending one object are **deduplicated** (ADR-025/026): each
//! per-object mutation is submitted to a [`Dedup`] keyed on the object path, so
//! several transactions merge into one owner-driven load + CAS. N GET+CAS
//! round-trips collapse to one; the [`Dedup`] fans out one shared result, so
//! each transaction's own outcome ([`MemberOutcome`]) travels back through a
//! per-submission slot the caller reads once its submission resolves.
//!
//! The coordinator owns the cross-operation protocol required to combine
//! heterogeneous mutations safely: transaction identity, oldest-first member
//! order, per-member in-doubt attribution, routing and capacity admission, and
//! same-key exclusion for direct publication. Each attempt loads the leaf,
//! builds a mutation plan from the round's installed [`LeafOperation`] policies,
//! and persists staged changes with one CAS after removing vestigial entries.
//! Recovery reloads the leaf and rebuilds the plan before the coordinator
//! delivers each member's outcome (ADR-029). Each policy owner packages its
//! mutation decision and typed result in a `LeafOperation`:
//! [`Locker`](crate::tlocker::Locker) supplies acquire / write-back / release,
//! direct commit supplies atomic direct publication, and the restructurer
//! supplies leaf structural-gate acquisition. Cross-leaf strategy stays with
//! the `Locker`, not in the engine.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{AddAssign, Bound, Sub};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use glassdb_concurr::{
    Backoff, BatchHandle, Dedup, DedupError, DedupKeySnapshot, MergeRequest, Worker, probe, rt,
};
use glassdb_data::{ObjectPath, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    CasReceipt, CasResult, CurrentnessBarrier, LeafBody, LeafEdit, LeafEntry, LeafObservation,
    LeafObservationCheck, LockType, Node, NodeLocks, NodeSizePolicy, NodeStore, Requirement,
    StorageError, YieldRequestStore,
};
use tokio::sync::Notify;

use crate::backup_marks::{BackupMarks, KnownSide};
use crate::error::TransError;
use crate::key_state_resolver::KeyStateResolver;
use crate::monitor::Monitor;
use crate::retry_timing::RetryTiming;

mod owned_leaf;
mod stage;
mod yield_request;
pub(crate) use owned_leaf::OwnedLeaf;
pub(crate) use stage::{StageDraft, StagedLeaf};
use yield_request::{REJECTIONS_TO_REQUEST, Yielding};

/// Maximum inner CAS retries on a single leaf/root before treating the
/// operation as conflicted and restarting the transaction.
pub(crate) const CAS_RETRIES: usize = 50;

/// The default [batching window](CoordinatorConfig::batching_window)
/// (ADR-087): the shortest wait that a live clock gives.
pub(crate) const DEFAULT_BATCHING_WINDOW: Duration = Duration::from_millis(1);

/// The settings of a [`LeafCoordinator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoordinatorConfig {
    /// The waits between the CAS attempts of a round.
    pub retry: RetryTiming,
    /// The time that a round waits before its first leaf load, so that other
    /// submissions for the leaf can join it (ADR-087). Zero gives one yield.
    pub batching_window: Duration,
    /// The hard size limit of a leaf.
    pub node_size_policy: NodeSizePolicy,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            retry: RetryTiming::default(),
            batching_window: DEFAULT_BATCHING_WINDOW,
            node_size_policy: NodeSizePolicy::default(),
        }
    }
}

/// Counters for CAS activity across all coordinated leaf operations.
#[derive(Default)]
struct Stats {
    n_retries: AtomicU64,
}

/// Coordination work for one snapshot or accumulated interval.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CoordinatorStats {
    /// Operations submitted to a coordinator round.
    pub submissions: u64,
    /// Coordinator rounds that ran.
    pub rounds: u64,
    /// Leaf CASes that a round retried after it lost them.
    pub cas_retries: u64,
}

impl AddAssign for CoordinatorStats {
    fn add_assign(&mut self, rhs: Self) {
        // Destructuring fails to compile when a field is added and not summed.
        let Self {
            submissions,
            rounds,
            cas_retries,
        } = rhs;
        self.submissions += submissions;
        self.rounds += rounds;
        self.cas_retries += cas_retries;
    }
}

impl Sub for CoordinatorStats {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self {
        Self {
            submissions: self.submissions.saturating_sub(rhs.submissions),
            rounds: self.rounds.saturating_sub(rhs.rounds),
            cas_retries: self.cas_retries.saturating_sub(rhs.cas_retries),
        }
    }
}

/// The policy outcome for one round member (ADR-028).
/// An outcome proposed with staged changes requires a successful CAS before
/// delivery. A skipped member's outcome can also depend on earlier staged
/// changes. [`CoordinatedOutcome`] pairs the delivered outcome with its evidence.
#[derive(Clone, Debug)]
pub(crate) enum MemberOutcome {
    /// A lock was installed (Acquire), carrying the strongest entry intention
    /// and the membership scope held on the leaf. `prior_generation` is the
    /// membership generation of the staged leaf before this member changed it.
    Locked {
        typ: LockType,
        membership: LockType,
        prior_generation: u64,
    },
    /// A touched key is held by a live holder this transaction does not
    /// outrank: wait for `holder` to finalize, then re-submit (hold-and-wait,
    /// ADR-024). Nothing was staged for this transaction in the round's CAS.
    Wait(TxId),
    /// The bounded CAS budget was exhausted under churn, or an inline
    /// publication does not fit the leaf. A member that adds holders also gets
    /// it, with nothing staged, when this instance knows its transaction as
    /// final.
    Conflict,
    /// A stage other than an inline publication does not fit the leaf now.
    /// Nothing was staged for this member; retry after the pending split
    /// relieves the leaf. The leaf can stay full, for example when no split
    /// can divide it.
    LeafFull,
    /// A create can fit no leaf that a split of the current leaf can make.
    /// Nothing was staged for this member.
    Oversized,
    /// A release or write-back completed (ADR-026). The current node state
    /// proved that the holder was removed or the corresponding CAS landed.
    /// `superseded` carries the `current_writer` transaction identities a write-back
    /// overwrote — GC reverse-check candidates (ADR-022); empty for a release.
    Released { superseded: Vec<TxId> },
    /// The submitted leaf no longer covers one of this operation's keys. The
    /// caller must descend again and regroup before retrying.
    Reroute,
    /// A direct commit landed: this transaction's value is published inline in
    /// the leaf, or it was already there (idempotent, ADR-051).
    Landed,
    /// A direct commit lost the race: the entry moved to another writer
    /// (or the key is now genuinely locked by someone else), so only a locked
    /// commit can resolve it. Definitively did not land.
    Moved,
    /// A direct commit definitively staged nothing *and* the round
    /// certifies it left no durable state anywhere, so its read-modify-write
    /// body may be reevaluated against the current leaf state under the same id
    /// rather than publishing a holder (ADR-053).
    Replay,
    /// The leaf has the backup mark of this member (ADR-126).
    Marked,
    /// A commit-critical CAS was in-doubt (`Unavailable`) and policy evaluation
    /// could not prove whether it landed, so the commit may or may not have happened:
    /// the one irreducible in-doubt case, surfaced rather than risking a
    /// double-apply.
    InDoubt(String),
}

/// The evidence that supports one coordinated outcome.
pub(crate) enum CoordinationEvidence {
    /// The member participated in the successful CAS that installed this state.
    Installed(CasReceipt<Node>),
    /// The loaded state retained by a member that staged no change. Its outcome
    /// can also depend on another member's changes in the mutation plan.
    Observed(LeafObservation),
}

impl CoordinationEvidence {
    /// Retains the exact observed state without the member's mutation proof.
    pub(crate) fn into_observation(self) -> LeafObservation {
        match self {
            Self::Installed(receipt) => receipt.into_installed(),
            Self::Observed(observation) => observation,
        }
    }

    /// Returns the leaf state of this evidence: the installed state, or the
    /// loaded state of a member that staged no change.
    pub(crate) fn observation(&self) -> &LeafObservation {
        match self {
            Self::Installed(receipt) => receipt.installed(),
            Self::Observed(observation) => observation,
        }
    }

    /// The state this round left behind, when it can prove one.
    ///
    /// A skipped member staged nothing, so it retains the state the round
    /// loaded. Another member's change can still have been published over it by
    /// the same CAS, which is why only an installed receipt answers this.
    pub(crate) fn installed(&self) -> Option<&LeafObservation> {
        match self {
            Self::Installed(receipt) => Some(receipt.installed()),
            Self::Observed(_) => None,
        }
    }

    /// Reports whether this round confirmed the retained leaf state at or after
    /// the validation barrier.
    pub(crate) fn validates(
        &self,
        observed: &LeafObservation,
        barrier: CurrentnessBarrier,
    ) -> bool {
        match self {
            Self::Installed(receipt) => receipt.confirms_expected(observed, barrier),
            Self::Observed(current) => {
                current.is_current_after(barrier) && current.same_state(observed)
            }
        }
    }
}

/// One member's policy outcome and the physical evidence from its round.
pub(crate) struct CoordinatedOutcome {
    pub(crate) outcome: MemberOutcome,
    pub(crate) evidence: Option<CoordinationEvidence>,
}

/// Whether a policy is evaluated on the first attempt or after a reload.
/// Reloads can follow a rejected CAS, an in-doubt CAS, or a stale transaction
/// dependency. `in_doubt` records an unresolved in-doubt outcome only for this member
/// from a prior CAS that included its staged changes.
///
/// The coordinator plans only on a leaf that fences each in-doubt CAS, so such a
/// CAS can have landed before the load, but it cannot land after it (ADR-105).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReloadCause {
    Fresh,
    Reloaded { in_doubt: bool },
}

/// Per-submission mailbox carrying one transaction's [`CoordinatedOutcome`]
/// back from the dedup worker. Owned by the caller and cloned into the merged
/// request, so it lives exactly as long as either side needs it and never leaks
/// when a caller's future is dropped mid-round.
type OutcomeSlot = Arc<Mutex<Option<CoordinatedOutcome>>>;

/// How a staged mutation participates in leaf-capacity admission.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StageAdmission {
    /// The stage adds no leaf entry and no user key, so it may use the split
    /// headroom but must still fit under the hard cap.
    ExistingKeys,
    /// The stage publishes an inline value. In addition to the absolute object
    /// limit, each published entry must retain the per-entry split budget so it
    /// cannot leave behind an intrinsically unsplittable singleton.
    InlinePublication {
        /// Whether the publication creates at least one live user key and must
        /// therefore follow the admission of [`StageAdmission::AddsEntries`].
        adds_key: bool,
        /// Whether a rejected publication should notify the restructurer.
        /// ADR-061 suppresses this for multi-key direct members because
        /// splitting can destroy their eligibility.
        pressure_hint: bool,
    },
    /// The stage adds at least one leaf entry or user key. The leaf admits it
    /// only while the leaf is within the create limit before the stage and
    /// within the content limit after it (ADR-093).
    AddsEntries,
}

/// One policy's proposed decision: either stage entry and node-lock changes
/// alongside its member outcome, or stage nothing.
pub(crate) enum Step {
    /// Apply these entry changes and replace the running node-lock state. The
    /// coordinator alone owns the node's topology, body reconstruction, and
    /// capacity admission. Only [`StageDraft::stage`] makes a stage.
    Stage(ProposedStage),
    /// Propose no changes. Delivery still waits for successful persistence if
    /// another member staged changes, because this outcome can depend on them.
    /// A direct-commit member that reports `Landed` also protects its existing markers
    /// from later publishers in this mutation plan.
    Skip { outcome: MemberOutcome },
}

impl Step {
    /// Returns the member outcome of this decision.
    pub(crate) fn outcome(&self) -> &MemberOutcome {
        match self {
            Step::Stage(ProposedStage { outcome, .. }) | Step::Skip { outcome } => outcome,
        }
    }
}

/// Transaction-state services and retry context for one policy evaluation.
pub(crate) struct ResolveCtx<'a> {
    pub(crate) key_state: &'a KeyStateResolver,
    pub(crate) tmon: &'a Monitor,
    pub(crate) marks: &'a BackupMarks,
    /// The combined bound for dependent reads and eventual leaf evidence. The
    /// loaded and staged entries do not necessarily satisfy it yet.
    pub(crate) requirement: Requirement,
    pub(crate) cause: ReloadCause,
}

/// The policy for one round member's mutation decision on a staged leaf state.
/// Policy implementations own the acquire, write-back, release, and
/// direct-commit decisions; the coordinator
/// owns the ordering, admission, and recovery contract they share (ADR-028).
#[async_trait]
pub(crate) trait MemberPolicy: Send + Sync {
    /// Lets a policy retain evidence from the leaf exactly as loaded, before
    /// any earlier-ordered member stages over it. Direct commit uses this to
    /// remember an exact own marker; other policies need no initial leaf state.
    fn observe_loaded(&self, _entries: &BTreeMap<Vec<u8>, LeafEntry>) {}

    /// Resolves this member against the leaf as currently staged this round,
    /// usually by drafting its stage with [`StagedLeaf::draft`]. Policies
    /// cannot mutate node topology.
    ///
    /// Use `ctx.requirement` for dependent object reads. The leaf state can
    /// predate that bound; the coordinator confirms it by CAS or a currentness
    /// check before delivery. A changed state discards the plan and repeats
    /// resolution. Retained facts must remain valid when a plan is discarded.
    ///
    /// When `ctx.cause` carries unresolved uncertainty, returning `InDoubt`
    /// preserves it. The loaded leaf fences the in-doubt CAS, so the CAS can
    /// have landed before the load but never after it. Any other decision
    /// certifies that the policy reconciled the earlier CAS; in particular, a
    /// new stage must already be safe to apply zero or one additional time.
    /// That reconciliation must remain valid even if this plan is discarded or
    /// its CAS is rejected.
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError>;

    /// Whether this member may join any in-flight round instead of FIFO-blocking
    /// behind an unrelated writer. Read-only acquires, releases, and write-backs
    /// are safe to reorder (ADR-026), even though a structural gate can make a
    /// cleanup member wait. A scheduling hint only.
    fn reorderable(&self) -> bool;

    /// The outcome delivered when this round cannot produce a definitive
    /// result. `in_doubt` reports whether a CAS carrying *this member's* stage
    /// may have landed, so a non-idempotent policy cannot downgrade
    /// uncertainty while ending the round.
    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome;

    /// The outcome delivered when a structural change invalidated routing.
    fn reroute_outcome(&self, in_doubt: bool) -> MemberOutcome {
        self.exhausted_outcome(in_doubt)
    }

    /// The outcome delivered when a peer already reserved one of this member's
    /// [`publication_keys`](MemberPolicy::publication_keys) as a direct
    /// publication this round, so this member staged nothing. Distinct
    /// from exhaustion: the peer's reservation proves this member staged nothing,
    /// which a spent CAS budget does not, so a policy may treat it as a
    /// certified loss rather than an unknown one (ADR-053). `in_doubt` still
    /// reports whether an *earlier* attempt of this round carried this member's
    /// own stage.
    fn excluded_outcome(&self, in_doubt: bool) -> MemberOutcome {
        self.exhausted_outcome(in_doubt)
    }

    /// The raw keys defining this member's leaf-local scope. The coordinator
    /// verifies that the loaded leaf still covers every key before evaluation
    /// (ADR-031). This includes read-only dependencies when their placement
    /// matters. A policy whose decision is valid for the leaf as a whole may
    /// leave the scope empty.
    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        Vec::new()
    }

    /// The raw keys whose current committed state this member may replace.
    /// Once a direct-commit member reserves a key, any later publisher intersecting it
    /// is excluded as a whole. Lock-only and release-only mutations leave this
    /// empty because they preserve current states.
    fn publication_keys(&self) -> Vec<&[u8]> {
        self.direct_publication_keys()
    }

    /// The [`publication_keys`](MemberPolicy::publication_keys) this member
    /// uses direct commit (ADR-051): their leaf state is the commit's only durable
    /// record, so no later publisher may stage over them in the same CAS. The
    /// coordinator lets at most one member stage per key per round and tells the
    /// rest they did not land. Disjoint keys still share a round. The default is
    /// empty: a member backed by a transaction record stores its commit outside
    /// the leaf and needs no exclusivity.
    fn direct_publication_keys(&self) -> Vec<&[u8]> {
        Vec::new()
    }

    /// Whether a leaf write that stages this member is a topology signal.
    fn signals_topology(&self) -> bool {
        true
    }

    /// Returns what this member knows of the backup side of the values that
    /// it stages (ADR-126).
    fn backup_side(&self) -> KnownSide {
        KnownSide::Unknown
    }

    /// Whether a stage of this member can add a holder that names its
    /// transaction, such as a lock or a structural gate. The coordinator stages
    /// no such member when this instance knows its transaction as final
    /// (`exhausted_outcome`).
    fn adds_holders(&self) -> bool {
        false
    }
}

/// One complete operation submitted to the shared leaf-mutation engine.
///
/// The operation owns its target, transaction identity, freshness requirement,
/// member policy, and typed result. The coordinator runs the shared mutation
/// mechanism and returns the raw round result to the operation for translation.
pub(crate) trait LeafOperation: MemberPolicy {
    /// The result vocabulary exposed to this operation's caller.
    type Output;

    /// Returns the leaf object this operation mutates.
    fn path(&self) -> &ObjectPath;

    /// Returns the transaction identity used to order this operation.
    fn id(&self) -> &TxId;

    /// Returns the bound for dependent reads and completed leaf evidence.
    /// This requirement is retained across joined attempts and retries.
    fn requirement(&self) -> Requirement;

    /// Translates the shared round result into this operation's result.
    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError>;
}

/// One transaction's participation in a leaf CAS batch: its installed policy,
/// where to deliver its outcome, and its wait for a round.
#[derive(Clone)]
struct LeafMember {
    policy: Arc<dyn MemberPolicy>,
    slot: OutcomeSlot,
}

/// A deduplication request for one leaf CAS coordination object (ADR-025): the
/// unit merged by [`Dedup`], keyed on the object path. A single submission
/// carries one transaction; a merged request accumulates several compatible
/// ones.
///
/// The leaf is identified by its object `path` — the tree root `_r` for a
/// small collection's single leaf, else a standalone node `_n`, resolved by
/// descent. `members` maps each contending transaction to its installed
/// policy and outcome slot. `requirement` combines the members' bounds for
/// dependent reads and completion checks. The first attempt can reuse any
/// cached leaf as a CAS precondition. Failed mutations invalidate their seed;
/// retries retain the requirement and use the winner or newer shared knowledge
/// only when it meets that bound.
#[derive(Clone)]
struct CasReq {
    path: ObjectPath,
    members: BTreeMap<TxId, LeafMember>,
    requirement: Requirement,
    /// Set for a round of [`LeafCoordinator::run_alone`], which has no members.
    turn: Option<Arc<LeafTurn>>,
}

/// The round of a caller that uses the leaf alone (ADR-128). The caller does
/// its own reads and writes while the round runs.
#[derive(Default)]
struct LeafTurn {
    granted: AtomicBool,
    started: Notify,
    ended: Notify,
}

/// Ends its turn on drop. A caller can be dropped while another task runs its
/// round, and that round must not wait for it.
struct TurnEnd(Arc<LeafTurn>);

impl Drop for TurnEnd {
    fn drop(&mut self) {
        self.0.ended.notify_one();
    }
}

impl MergeRequest for CasReq {
    fn merge(&self, other: &Self) -> Option<Self> {
        // The writes of a turn must not mix with the changes of other members.
        if self.turn.is_some() || other.turn.is_some() {
            return None;
        }
        // One transaction can have several operations in flight on the same leaf
        // at once — e.g. GC releasing a presumed-dead transaction's holds
        // (ADR-029) while that transaction's own acquire is still resolving on
        // the same object (ADR-025). Each submission carries its own outcome
        // slot, but a coordinator round runs at most one policy per transaction identity
        // and the dedup delivers to *every* merged submission. Merging two
        // submissions that share an id would collapse them to a single map
        // entry — silently dropping one submission's policy and its outcome
        // slot, leaving that caller a delivered-but-empty slot. Decline the
        // merge on any id overlap so the colliding submission runs in its own
        // subsequent round instead.
        if other.members.keys().any(|tx| self.members.contains_key(tx)) {
            return None;
        }
        // Otherwise union distinct-id leaf members into one round (ADR-028):
        // even same-key conflicting writers share a single load + CAS. Planning
        // resolves the conflict in-round by wound-wait order — the older member
        // stages its lock and the younger emits `Wait` — so there is no benefit
        // to keeping contenders in separate batches.
        let mut members = self.members.clone();
        for (tx, m) in &other.members {
            members.insert(*tx, m.clone());
        }
        Some(CasReq {
            path: self.path.clone(),
            members,
            requirement: self.requirement.stricter(other.requirement),
            turn: None,
        })
    }

    fn can_reorder(&self) -> bool {
        // Read-only acquires, releases, and write-backs can join any batch
        // instead of FIFO-blocking behind an unrelated writer (ADR-026); an
        // exclusive acquire / direct commit keeps FIFO order. A pure scheduling
        // hint — merging itself no longer depends on it.
        self.turn.is_none() && self.members.values().all(|m| m.policy.reorderable())
    }
}

/// Sink for stored-leaf observations and capacity rejections, so a background
/// maintenance policy can decide whether to split (ADR-031) or merge (ADR-073).
/// The coordinator depends only on this seam. The restructurer supplies the
/// implementation.
pub trait StructuralHinter: Send + Sync {
    /// Notes that `path`'s leaf was just stored holding `leaf`. Best-effort: a
    /// spurious call only costs the restructurer a reload and re-check, so the
    /// coordinator never blocks on it.
    fn observe_leaf(&self, path: &ObjectPath, leaf: &LeafBody);

    /// Requests capacity relief after a mutation cannot fit in `path`.
    fn capacity_rejected(&self, path: &ObjectPath);

    /// Notes a lost leaf CAS of a round of `path` on the keys `round_keys`: the
    /// CAS that landed before it changed only other keys of the leaf
    /// (ADR-085).
    fn lost_leaf_cas(&self, _path: &ObjectPath, _round_keys: &BTreeSet<Vec<u8>>) {}
}

// Fixture: a coordinator with no restructuring.
/// A [`StructuralHinter`] that ignores all hints.
#[cfg(test)]
pub(crate) struct NoStructuralHints;

// Fixture: see `NoStructuralHints`.
#[cfg(test)]
impl StructuralHinter for NoStructuralHints {
    fn observe_leaf(&self, _path: &ObjectPath, _leaf: &LeafBody) {}

    fn capacity_rejected(&self, _path: &ObjectPath) {}
}

/// State shared by the [`LeafCoordinator`] and its dedup [`CasWorker`]: the
/// storage handles, retry config, and stats.
struct CoordCore {
    tmon: Monitor,
    marks: BackupMarks,
    nodes: NodeStore,
    key_state: KeyStateResolver,
    config: CoordinatorConfig,
    stats: Stats,
    // Where stored over-cap leaves are reported: the background
    // [`Restructurer`](crate::structural::Restructurer)'s queue when one is wired.
    hinter: Arc<dyn StructuralHinter>,
    yielding: Yielding,
}

struct CoordState {
    core: Arc<CoordCore>,
    dedup: Dedup<CasReq, TransError, CasWorker>,
}

/// The [`Dedup`] worker responsible for planning, persistence, retries, and
/// outcome delivery for one coordinator round per leaf (ADR-025).
struct CasWorker {
    core: Arc<CoordCore>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Participation {
    Skipped,
    Staged,
}

struct PlannedMember {
    id: TxId,
    outcome: MemberOutcome,
    participation: Participation,
    /// The backup side of a staged member that changes a value.
    writes: Option<KnownSide>,
}

struct MutationPlan {
    staged: StagedLeaf,
    members: Vec<PlannedMember>,
    // Whether a staged member makes the leaf write a topology signal.
    signals_topology: bool,
}

impl MutationPlan {
    fn staged_ids(&self) -> impl Iterator<Item = &TxId> {
        self.members.iter().filter_map(|member| {
            (member.participation == Participation::Staged).then_some(&member.id)
        })
    }

    fn is_dirty(&self) -> bool {
        self.members
            .iter()
            .any(|member| member.participation == Participation::Staged)
    }

    /// Returns the backup sides of the staged members that change a value.
    fn value_writers(&self) -> impl Iterator<Item = KnownSide> + '_ {
        self.members.iter().filter_map(|member| member.writes)
    }
}

/// The entry changes, node locks, capacity admission, and outcome of one
/// member's stage.
pub(crate) struct ProposedStage {
    entries: Vec<(Vec<u8>, LeafEntry)>,
    locks: NodeLocks,
    admission: StageAdmission,
    outcome: MemberOutcome,
}

enum CapacityDecision {
    Admitted(ProposedStage),
    Rejected(MemberOutcome),
}

/// The members whose changes rode a CAS that came back in doubt, with the leaf
/// state that the CAS expected.
type InDoubtMembers = BTreeMap<TxId, LeafObservation>;

/// Whether `loaded` proves that a CAS which expected `expected` can never land.
///
/// Each change of a node changes its node sequence, so a state of the node
/// never comes back while the node exists (ADR-105). Any change after the
/// expected state fences the CAS.
fn fences(expected: &LeafObservation, loaded: &LeafObservation) -> bool {
    match (expected.value(), loaded.value()) {
        (Some(expected), Some(loaded)) => loaded.node_sequence() != expected.node_sequence(),
        _ => false,
    }
}

enum PersistResult {
    Applied(CasReceipt<Node>),
    Unchanged(LeafObservation),
    /// A peer changed the leaf first.
    Rejected,
    PreconditionMiss,
    InDoubt(BTreeSet<TxId>),
}

impl PersistResult {
    fn label(&self) -> &'static str {
        match self {
            PersistResult::Applied(_) => "applied",
            PersistResult::Unchanged(_) => "unchanged",
            PersistResult::Rejected => "rejected",
            PersistResult::PreconditionMiss => "precondition_miss",
            PersistResult::InDoubt(_) => "in_doubt",
        }
    }
}

/// What a peer changed in a leaf to make a round's CAS fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostCasCause {
    SameKeys,
    OtherKeys,
    NodeChange,
}

/// A rejected leaf CAS, kept until the next load shows what the peer changed.
struct LostCas {
    expected: Arc<Node>,
    round_keys: BTreeSet<Vec<u8>>,
}

impl LostCas {
    /// Records a rejected CAS against `expected` for the round of `members`.
    /// A round's keys include keys it reads, because a
    /// peer change of those also conflicts after any split. They do not
    /// include the other entries that the CAS cleans up, such as vestigial
    /// entries, because a split puts the entries of the other half out of
    /// the CAS of the round.
    fn new(expected: Arc<Node>, members: &BTreeMap<TxId, LeafMember>) -> Self {
        let round_keys: BTreeSet<Vec<u8>> = members
            .values()
            .flat_map(member_keys)
            .map(<[u8]>::to_vec)
            .collect();
        Self {
            expected,
            round_keys,
        }
    }

    /// Classifies the peer change from the expected node to `current`.
    fn cause(&self, current: &Node) -> LostCasCause {
        let expected = &*self.expected;
        let same_range = expected.low_key() == current.low_key()
            && expected.high_key() == current.high_key()
            && expected.right_sibling() == current.right_sibling()
            && expected.is_drained() == current.is_drained();
        let (Some(before), Some(after), true) = (expected.as_leaf(), current.as_leaf(), same_range)
        else {
            return LostCasCause::NodeChange;
        };
        let mut changed = changed_keys(before, after).peekable();
        if changed.peek().is_none() {
            LostCasCause::NodeChange
        } else if changed.any(|key| self.round_keys.contains(key)) {
            LostCasCause::SameKeys
        } else {
            LostCasCause::OtherKeys
        }
    }
}

/// The keys whose entries differ between `before` and `after`.
fn changed_keys<'a>(before: &'a LeafBody, after: &'a LeafBody) -> impl Iterator<Item = &'a [u8]> {
    let changed_or_removed = before
        .entries()
        .filter(|entry| after.lookup(&entry.key) != Some(*entry));
    let added = after
        .entries()
        .filter(|entry| before.lookup(&entry.key).is_none());
    changed_or_removed
        .chain(added)
        .map(|entry| entry.key.as_slice())
}

/// The keys that `member` reads or writes in the leaf.
fn member_keys(member: &LeafMember) -> Vec<&[u8]> {
    let mut keys = member.policy.leaf_scope_keys();
    keys.extend(member.policy.publication_keys());
    keys
}

impl CasWorker {
    /// Builds the ordered mutation plan for one loaded leaf attempt.
    async fn plan_mutation(
        &self,
        path: &ObjectPath,
        edit: &LeafEdit,
        members: &BTreeMap<TxId, LeafMember>,
        requirement: Requirement,
        reloaded: bool,
        in_doubt: &mut InDoubtMembers,
    ) -> Result<MutationPlan, TransError> {
        let mut plan = MutationPlan {
            staged: StagedLeaf::new(edit.entries(), edit.locks()),
            members: Vec::with_capacity(members.len()),
            signals_topology: false,
        };

        // Oldest-first planning prevents backtracking: a later member cannot
        // wound a member whose stage it has already observed (ADR-028).
        let mut ordered: Vec<(&TxId, &LeafMember)> = members.iter().collect();
        ordered.sort_by(|(a, _), (b, _)| compare_member_priority(a, b));
        // Marker evidence belongs to the loaded leaf observation, not to the
        // member evaluation order. Give every member a chance to retain it before a
        // preceding publisher can replace the corresponding entry in memory.
        for member in members.values() {
            member.policy.observe_loaded(plan.staged.entries());
        }
        // A direct-commit stage is its commit's only evidence, so another member may
        // not overwrite it before the shared CAS (ADR-051).
        let mut protected_markers: BTreeSet<Vec<u8>> = BTreeSet::new();
        for (tx, member) in ordered {
            let member_in_doubt = in_doubt.contains_key(tx);
            debug_assert!(
                in_doubt
                    .get(tx)
                    .is_none_or(|expected| fences(expected, edit.observation())),
                "a round plans only on a leaf that fences each in-doubt CAS"
            );
            let ctx = ResolveCtx {
                key_state: &self.core.key_state,
                tmon: &self.core.tmon,
                marks: &self.core.marks,
                requirement,
                cause: if reloaded {
                    ReloadCause::Reloaded {
                        in_doubt: member_in_doubt,
                    }
                } else {
                    ReloadCause::Fresh
                },
            };

            let needs_reroute = member
                .policy
                .leaf_scope_keys()
                .iter()
                .any(|&key| !edit.covers(key));
            if needs_reroute {
                plan.members.push(PlannedMember {
                    id: *tx,
                    outcome: member.policy.reroute_outcome(member_in_doubt),
                    participation: Participation::Skipped,
                    writes: None,
                });
                continue;
            }
            // An older member of this round can drop the holds of a
            // transaction that this instance knows as final, before this
            // member resolves (ADR-028). A new holder of that transaction
            // would then outlive its other holds, for example a key lock its
            // membership lock (ADR-077), and the transaction never commits. So
            // the round stages no member of it that adds holders.
            // Proof: stable fact (transaction lifecycle). A final record never
            // becomes pending again. Or stable fact (closed owner): a local
            // owner that cannot commit stays unable to commit. A final status
            // that this instance does not know yet only leaves the member to
            // resolve as before.
            if member.policy.adds_holders()
                && matches!(
                    self.core.tmon.known_final_status(tx),
                    Some(
                        TxCommitStatus::Aborted
                            | TxCommitStatus::Wounded
                            | TxCommitStatus::BlindWounded
                    )
                )
            {
                plan.members.push(PlannedMember {
                    id: *tx,
                    outcome: member.policy.exhausted_outcome(member_in_doubt),
                    participation: Participation::Skipped,
                    writes: None,
                });
                continue;
            }
            let protected_marker_conflict = member
                .policy
                .publication_keys()
                .iter()
                .any(|&key| protected_markers.contains(key));
            if protected_marker_conflict {
                plan.members.push(PlannedMember {
                    id: *tx,
                    outcome: member.policy.excluded_outcome(member_in_doubt),
                    participation: Participation::Skipped,
                    writes: None,
                });
                continue;
            }

            let step = member.policy.resolve(&ctx, &plan.staged).await?;
            if member_in_doubt && !matches!(step.outcome(), MemberOutcome::InDoubt(_)) {
                in_doubt.remove(tx);
            }
            match step {
                Step::Stage(proposed) => {
                    match self.capacity_decision(path, edit, &plan.staged, proposed)? {
                        CapacityDecision::Admitted(proposed) => {
                            let writes = plan
                                .staged
                                .changes_values(&proposed.entries)
                                .then(|| member.policy.backup_side());
                            plan.staged.apply(proposed.entries, proposed.locks);
                            protected_markers.extend(
                                member
                                    .policy
                                    .direct_publication_keys()
                                    .into_iter()
                                    .map(<[u8]>::to_vec),
                            );
                            plan.signals_topology |= member.policy.signals_topology();
                            plan.members.push(PlannedMember {
                                id: *tx,
                                outcome: proposed.outcome,
                                participation: Participation::Staged,
                                writes,
                            });
                        }
                        CapacityDecision::Rejected(outcome) => {
                            plan.members.push(PlannedMember {
                                id: *tx,
                                outcome,
                                participation: Participation::Skipped,
                                writes: None,
                            });
                        }
                    }
                }
                Step::Skip { outcome } => {
                    if matches!(&outcome, MemberOutcome::Landed) {
                        protected_markers.extend(
                            member
                                .policy
                                .direct_publication_keys()
                                .into_iter()
                                .map(<[u8]>::to_vec),
                        );
                    }
                    plan.members.push(PlannedMember {
                        id: *tx,
                        outcome,
                        participation: Participation::Skipped,
                        writes: None,
                    })
                }
            }
        }
        Ok(plan)
    }

    /// Classifies whether one proposed member stage fits the loaded leaf.
    fn capacity_decision(
        &self,
        path: &ObjectPath,
        edit: &LeafEdit,
        staged: &StagedLeaf,
        proposed: ProposedStage,
    ) -> Result<CapacityDecision, TransError> {
        let mut candidate_node = edit.node().clone();
        candidate_node.set_leaf(staged.leaf_with(&proposed.entries))?;
        candidate_node.set_locks(proposed.locks.clone());
        let (inline_publication, direct_adds_key, pressure_hint) = match proposed.admission {
            StageAdmission::InlinePublication {
                adds_key,
                pressure_hint,
            } => (true, adds_key, pressure_hint),
            _ => (false, false, true),
        };
        let create_full = (proposed.admission == StageAdmission::AddsEntries || direct_adds_key)
            && (candidate_node.content_encoded_len()
                > self.core.config.node_size_policy.content_limit()
                || self.over_create_limit(edit, staged)?);
        let inline_entry_full = inline_publication
            && proposed.entries.iter().any(|(_, entry)| {
                !self
                    .core
                    .config
                    .node_size_policy
                    .entry_fits_split_budget(entry)
            });
        if candidate_node.encoded_len() <= self.core.config.node_size_policy.node_max_bytes()
            && !create_full
            && !inline_entry_full
        {
            return Ok(CapacityDecision::Admitted(proposed));
        }

        if proposed.admission == StageAdmission::AddsEntries
            && create_full
            && self.never_fits(staged.entries(), &proposed)
        {
            return Ok(CapacityDecision::Rejected(MemberOutcome::Oversized));
        }
        // Splitting cannot make an intrinsically oversized entry fit. The
        // direct publisher falls back to an external value instead.
        if pressure_hint && !inline_entry_full {
            self.core.hinter.capacity_rejected(path);
        }
        // A stage certifies that the member reconciled any in-doubt CAS, and
        // the leaf fences that CAS, so the rejection is definitive (ADR-105).
        let outcome = if inline_publication {
            MemberOutcome::Conflict
        } else {
            MemberOutcome::LeafFull
        };
        Ok(CapacityDecision::Rejected(outcome))
    }

    /// Reports whether the leaf of `edit` with the entries of `staged` must
    /// split before it admits new entries (ADR-124). A leaf with fewer than two
    /// entries is never over the create limit, because a split cannot make it
    /// smaller.
    fn over_create_limit(&self, edit: &LeafEdit, staged: &StagedLeaf) -> Result<bool, TransError> {
        let leaf = staged.leaf();
        if leaf.len() < 2 {
            return Ok(false);
        }
        let mut node = edit.node().clone();
        node.set_leaf(leaf)?;
        Ok(node.content_encoded_len() > self.core.config.node_size_policy.create_limit())
    }

    /// Reports whether `proposed` stays over the content limit in every leaf
    /// that splits can make from `entries`.
    ///
    /// The caller found that the stage does not fit in the leaf. A leaf with
    /// fewer than two entries cannot split, so no other leaf can hold the
    /// stage (ADR-124).
    ///
    /// A split moves the keys at or above an existing key to a new sibling, so
    /// it divides the keys of the stage only at an existing key above the
    /// smallest of them. When no such key is at or below the largest of them,
    /// every leaf that holds the stage holds all of it. That leaf also holds
    /// the nearest entry below the stage, unless the smallest key of the stage
    /// is an entry that a split can start at.
    fn never_fits(&self, entries: &BTreeMap<Vec<u8>, LeafEntry>, proposed: &ProposedStage) -> bool {
        let staged = || proposed.entries.iter().map(|(key, _)| key.as_slice());
        let (Some(low), Some(high)) = (staged().min(), staged().max()) else {
            return false;
        };
        // A tombstone, a lock on an absent key, or the holder of a lock on the
        // entry can make the entry smaller, and the stage can then fit.
        let lasting = |entry: &LeafEntry| entry.exists() && entry.lock_holders().is_empty();
        let kept: Vec<&LeafEntry> = entries
            .values()
            .filter(|entry| !entry.is_vestigial())
            .collect();
        if kept.len() < 2 {
            return kept.into_iter().all(lasting);
        }
        let divisible = entries
            .range::<[u8], _>((Bound::Excluded(low), Bound::Included(high)))
            .any(|(_, entry)| !entry.is_vestigial());
        if divisible {
            return false;
        }
        let separable = entries.get(low).is_some_and(|entry| !entry.is_vestigial());
        let neighbor = entries
            .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(low)))
            .rev()
            .map(|(_, entry)| entry)
            .find(|entry| !entry.is_vestigial())
            .filter(|_| !separable);
        if neighbor.is_some_and(|entry| !lasting(entry)) {
            return false;
        }
        let stage = LeafBody::from_entries(
            proposed
                .entries
                .iter()
                .map(|(_, entry)| entry)
                .chain(neighbor)
                .filter(|entry| !entry.is_vestigial())
                .cloned(),
        );
        Node::leaf(stage).content_encoded_len() > self.core.config.node_size_policy.content_limit()
    }

    /// Persists one mutation plan and classifies its storage result.
    async fn persist(
        &self,
        path: &ObjectPath,
        mut edit: LeafEdit,
        plan: &mut MutationPlan,
        requirement: Requirement,
    ) -> Result<PersistResult, TransError> {
        if !plan.is_dirty() {
            // A late member can require evidence newer than the loaded leaf.
            // A dirty plan gets that evidence from its CAS; a clean plan needs
            // an exact-state check before its decisions can be delivered.
            return Ok(
                match self
                    .core
                    .nodes
                    .check_leaf_current(edit.observation(), requirement)
                    .await?
                {
                    LeafObservationCheck::Current => {
                        PersistResult::Unchanged(edit.observation().clone())
                    }
                    LeafObservationCheck::Changed(_) => PersistResult::PreconditionMiss,
                },
            );
        }

        // Drop entries a member left vestigial (no holder, no
        // `current_writer`): they name no transaction and are
        // indistinguishable from absent, so pruning them here — in the
        // same CAS that clears the last holder — keeps nodes tidy on
        // every path (acquire / write-back / release, ADR-029) instead
        // of leaving dead entries for a later GC cycle.
        let new_leaf = plan.staged.take_leaf();
        let mut locks = plan.staged.locks().clone();
        // The first change of a value after the backup instant keeps the
        // instant body before this CAS (ADR-126).
        if let Some(observed) = edit.observation().value() {
            self.core
                .marks
                .prepare_node(
                    edit.observation().path(),
                    observed,
                    &mut locks,
                    plan.value_writers().next().is_some(),
                    plan.value_writers(),
                )
                .await?;
        }
        edit.set_entries(new_leaf.clone());
        edit.set_locks(locks);
        match self.core.nodes.commit_leaf(edit).await {
            // Hint the background restructurer if this write left the leaf
            // over the soft cap (ADR-031); the restructurer reloads and
            // re-checks, so a spurious hint only costs one load.
            Ok(CasResult::Applied(receipt)) => {
                if plan.signals_topology {
                    self.core.hinter.observe_leaf(path, &new_leaf);
                }
                Ok(PersistResult::Applied(receipt))
            }
            Ok(CasResult::Rejected) => Ok(PersistResult::Rejected),
            Err(StorageError::Unavailable(_)) => {
                Ok(PersistResult::InDoubt(plan.staged_ids().cloned().collect()))
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Completes one coordinator round and delivers each member's outcome.
    /// A member that must wait for a holder receives its own wait outcome,
    /// so other members can complete while that caller waits and re-submits.
    async fn run_leaf(
        &self,
        submitted: &CasReq,
        batch: &BatchHandle<CasReq, TransError>,
    ) -> Result<(), TransError> {
        let _round = probe::time!("coord.round");
        let before = self.core.yielding.before_round(&submitted.path);
        // While this instance yields the collection, the round waits for the
        // gap after the last round of the leaf (ADR-110). The gap comes
        // before the batching window, so that the submissions that arrive
        // during the gap join the round.
        if let Some(gap) = before.wait {
            let _phase = probe::time!("coord.yield_gap");
            rt::sleep(gap).await;
        }
        {
            let _phase = probe::time!("coord.batching_window");
            self.wait_for_batching_window().await;
        }
        let result = match before.poll {
            // The poll decides only the later rounds, so it runs at the same
            // time as this one.
            Some(collection) => {
                let poll = self.core.yielding.poll(&collection);
                futures::join!(self.run_attempts(submitted, batch), poll).0
            }
            None => self.run_attempts(submitted, batch).await,
        };
        self.core.yielding.round_ended(&submitted.path);
        result
    }

    /// Runs the round of `turn`: its caller works alone on the leaf until it
    /// ends the turn. The round yields as other rounds do (ADR-110), but it has
    /// no batching window, because nothing can join it.
    async fn run_turn(&self, path: &ObjectPath, turn: &LeafTurn) {
        let _round = probe::time!("coord.turn");
        let before = self.core.yielding.before_round(path);
        if let Some(gap) = before.wait {
            rt::sleep(gap).await;
        }
        turn.granted.store(true, Ordering::Release);
        turn.started.notify_one();
        let ended = turn.ended.notified();
        match before.poll {
            Some(collection) => {
                let poll = self.core.yielding.poll(&collection);
                futures::join!(ended, poll);
            }
            None => ended.await,
        }
        self.core.yielding.round_ended(path);
    }

    /// Runs the CAS attempts of a round until it delivers the outcomes of its
    /// members.
    async fn run_attempts(
        &self,
        submitted: &CasReq,
        batch: &BatchHandle<CasReq, TransError>,
    ) -> Result<(), TransError> {
        let mut round = RoundState::new(submitted.requirement, &self.core.config.retry);
        for attempt in 0..CAS_RETRIES {
            if attempt > 0 {
                let _phase = probe::time!("coord.backoff");
                // The yield request goes out during the backoff, so that it
                // does not delay a CAS of the round (ADR-110).
                match round.request_due.take() {
                    Some(attempt) => {
                        let request = self.core.yielding.request(&submitted.path, attempt);
                        futures::join!(round.wait_for_retry(), request);
                    }
                    None => round.wait_for_retry().await,
                }
                self.core.stats.n_retries.fetch_add(1, Ordering::Relaxed);
            }
            match self.attempt(&submitted.path, batch, &mut round).await {
                Ok(AttemptEnd::Done) => return Ok(()),
                Ok(AttemptEnd::Retry) => {}
                // A member that had an in-doubt CAS in this round must not get
                // an error that lets its owner retire as if nothing landed,
                // also after it reconciled that CAS (ADR-105). The other
                // members get the error.
                Err(error) => {
                    deliver_in_doubt_outcomes(batch, &round.ever_in_doubt);
                    return Err(error);
                }
            }
        }
        // Bounded CAS budget exhausted under churn: each member gets its
        // policy's exhaustion outcome. Acquirers conflict and release/re-lock;
        // write-backs re-descend and releases re-submit, because exhaustion does
        // not prove convergence.
        probe::count!("coord.exhausted");
        tracing::debug!(
            target: "glassdb::coord",
            path = %submitted.path,
            "round used all of its CAS attempts"
        );
        deliver_policy_outcomes(batch, &round.in_doubt, |policy, in_doubt| {
            policy.exhausted_outcome(in_doubt)
        });
        Ok(())
    }

    /// Waits for the batching window before the first leaf load of a round.
    ///
    /// A cache-served `Any` load may complete without yielding, so batching
    /// cannot depend on backend I/O. The round waits for the batching window,
    /// so that the submissions for the leaf that arrive during it join the
    /// round (ADR-087). A zero window gives the peers already scheduled for
    /// this object one yield.
    async fn wait_for_batching_window(&self) {
        let window = self.core.config.batching_window;
        if window.is_zero() {
            rt::yield_now().await;
        } else {
            rt::sleep(window).await;
        }
    }

    /// Runs one CAS attempt of a round: loads the leaf, plans the mutation of
    /// the current members, persists it, and delivers their outcomes.
    async fn attempt(
        &self,
        path: &ObjectPath,
        batch: &BatchHandle<CasReq, TransError>,
        round: &mut RoundState,
    ) -> Result<AttemptEnd, TransError> {
        let started = rt::Instant::now();
        let loaded = {
            let _phase = probe::time!("coord.load");
            self.load_round_leaf(path, round).await
        };
        let edit = match loaded {
            Ok(edit) => edit,
            // A root split can turn the routed root leaf into an index
            // between grouping and this load. Deliver each policy's
            // reroute outcome so its caller rebuilds the current leaf set.
            Err(StorageError::Precondition) => {
                deliver_policy_outcomes(batch, &round.in_doubt, |policy, in_doubt| {
                    policy.reroute_outcome(in_doubt)
                });
                return Ok(AttemptEnd::Done);
            }
            // A leaf is missing only after a drop of its collection, which can
            // also remove an in-doubt CAS that landed. So the missing leaf
            // decides nothing about that CAS (ADR-081).
            Err(StorageError::NotFound) if !round.in_doubt.is_empty() => {
                deliver_policy_outcomes(batch, &round.in_doubt, |policy, in_doubt| {
                    policy.exhausted_outcome(in_doubt)
                });
                return Ok(AttemptEnd::Done);
            }
            Err(e) => return Err(e.into()),
        };
        if let Some(lost) = round.lost_cas.take() {
            self.note_lost_cas(path, &lost, edit.node(), round);
        }
        // Read the merged set *after* obtaining the leaf so this round
        // absorbs every member that queued while the load I/O was in flight
        // (ADR-025) — the window that turns N contenders' loads+CASes into
        // one. Keep these members with their combined requirement: their
        // dependent reads need that bound even when the leaf CAS can confirm
        // an older seed without a preliminary check.
        // A round whose every caller has gone away must stop here: nothing
        // consumes its outcomes, and planning again would publish state on
        // behalf of abandoned transactions — including, after a precondition
        // miss proved the first CAS did not land, a brand-new direct
        // publication over a newer writer.
        let Some(merged) = batch.merged() else {
            return Ok(AttemptEnd::Done);
        };
        round.requirement = round.requirement.stricter(merged.requirement);
        let members = merged.members;
        // While the leaf stays in the state that an in-doubt CAS expected, that
        // CAS can still land. A CAS that changes only the node sequence fences
        // it, so a plan never depends on an outcome that can still change
        // (ADR-105).
        if round
            .in_doubt
            .values()
            .any(|expected| !fences(expected, edit.observation()))
        {
            return self.fence(edit, round).await;
        }
        let planned = {
            let _phase = probe::time!("coord.plan");
            self.plan_mutation(
                path,
                &edit,
                &members,
                round.requirement,
                round.reloaded,
                &mut round.in_doubt,
            )
            .await
        };
        let mut plan = match planned {
            Ok(plan) => plan,
            Err(TransError::ValidateRetry(fresh)) => {
                round.requirement = round.requirement.stricter(fresh);
                return Ok(round.reload_and_retry());
            }
            Err(error) => return Err(error),
        };

        let loaded_observation = edit.observation().clone();
        let persist_result = {
            let _phase = probe::time!("coord.persist");
            self.persist(path, edit, &mut plan, round.requirement)
                .await?
        };
        tracing::debug!(
            target: "glassdb::coord",
            path = %path,
            members = members.len(),
            reloaded = round.reloaded,
            result = persist_result.label(),
            "round CAS"
        );
        let (observed, applied) = match persist_result {
            PersistResult::Applied(receipt) => {
                self.core.yielding.cas_ended(path, true);
                (loaded_observation, Some(receipt))
            }
            PersistResult::Unchanged(observed) => (observed, None),
            // The CAS did not land, or the clean plan's loaded state
            // changed. Neither resolves an earlier in-doubt mutation.
            // Every topology policy receives the lost leaf CASes
            // (ADR-085). A rejected CAS already cost a backend
            // operation, so recording it costs little.
            PersistResult::Rejected => {
                probe::count!("coord.rejected");
                // The next load shows the cause of this rejection, after the
                // backoff that writes the request. So the rejections before
                // it decide (ADR-110).
                if round.rejected_by_writers + 1 >= REJECTIONS_TO_REQUEST
                    && self.core.yielding.starves(path)
                {
                    round.request_due = Some(started.elapsed());
                }
                round.lost_cas = loaded_observation
                    .value()
                    .map(|expected| LostCas::new(expected.clone(), &members));
                return Ok(round.reload_and_retry());
            }
            PersistResult::PreconditionMiss => {
                probe::count!("coord.precondition_miss");
                return Ok(round.reload_and_retry());
            }
            // Rebuilding the plan from a reloaded leaf is idempotent. Only the
            // members this in-doubt CAS actually carried inherit its doubt.
            PersistResult::InDoubt(staged_ids) => {
                probe::count!("coord.in_doubt");
                for id in staged_ids {
                    round.ever_in_doubt.insert(id);
                    round.in_doubt.insert(id, loaded_observation.clone());
                }
                round.failed = true;
                return Ok(round.reload_and_retry());
            }
        };
        deliver_plan(plan.members, &members, applied.as_ref(), &observed)?;
        Ok(AttemptEnd::Done)
    }

    /// Reports the rejected CAS `lost` of a round of `path`, now that the
    /// round loaded `current`. Each topology policy receives a lost leaf CAS
    /// (ADR-085). The count of the rejections by other writers in a row
    /// grows, and the yield state records the rejection (ADR-110). A change
    /// of the node itself, such as a split, shows no other writer, so it
    /// starts the count again.
    fn note_lost_cas(
        &self,
        path: &ObjectPath,
        lost: &LostCas,
        current: &Node,
        round: &mut RoundState,
    ) {
        let cause = lost.cause(current);
        tracing::debug!(target: "glassdb::coord", path = %path, ?cause, "lost CAS");
        match cause {
            LostCasCause::NodeChange => {
                round.rejected_by_writers = 0;
                return;
            }
            LostCasCause::OtherKeys => self.core.hinter.lost_leaf_cas(path, &lost.round_keys),
            LostCasCause::SameKeys => {}
        }
        self.core.yielding.cas_ended(path, false);
        round.rejected_by_writers += 1;
    }

    /// Writes the loaded leaf again, so that its node sequence fences each CAS
    /// that expected the loaded state. A lost CAS fences them too. An in-doubt
    /// one can still land, so the next load decides again.
    async fn fence(
        &self,
        edit: LeafEdit,
        round: &mut RoundState,
    ) -> Result<AttemptEnd, TransError> {
        match self.core.nodes.commit_leaf(edit).await {
            Ok(CasResult::Applied(_) | CasResult::Rejected) => {}
            Err(StorageError::Unavailable(_)) => round.failed = true,
            Err(error) => return Err(error.into()),
        }
        Ok(round.reload_and_retry())
    }

    /// Loads the leaf with the load requirement of the round. If that load
    /// finds no leaf, and the load requirement is weaker than the requirement
    /// of the round, it loads again with the requirement of the round.
    async fn load_round_leaf(
        &self,
        path: &ObjectPath,
        round: &RoundState,
    ) -> Result<LeafEdit, StorageError> {
        let loaded = self
            .core
            .nodes
            .load_leaf(path, round.load_requirement)
            .await;
        // Absence cannot supply a leaf CAS precondition or reach persist's
        // no-change check. Preserve the submitted bound on this error path.
        let loaded = match loaded {
            Err(StorageError::NotFound) if round.load_requirement != round.requirement => {
                self.core.nodes.load_leaf(path, round.requirement).await
            }
            result => result,
        };
        loaded.map(|loaded| loaded.into_edit())
    }
}

/// How a CAS attempt of a round ends.
enum AttemptEnd {
    /// The round is over: it delivered the outcomes of its members, or it has
    /// no members left.
    Done,
    /// The round needs another attempt.
    Retry,
}

/// The state of a coordinator round that lasts across its CAS attempts.
struct RoundState {
    /// The combined bound of the submitted and the policy-requested
    /// requirements. It only becomes stricter across attempts.
    requirement: Requirement,
    /// The bound of the next leaf load. The first load accepts any cached
    /// leaf, even for members that require bounded evidence before completion:
    /// `ANY` seeds need no preliminary check when a CAS confirms their state.
    /// Retries load with `requirement`.
    load_requirement: Requirement,
    contention: Backoff,
    /// A CAS that came back in-doubt can be a backend that throttles or
    /// fails, so its retry waits longer.
    failure: Backoff,
    /// Whether the last CAS came back in doubt.
    failed: bool,
    /// Whether the round reloaded the leaf. Policies must distinguish the
    /// first attempt from recovery after a CAS failure or a stale transaction
    /// dependency.
    reloaded: bool,
    /// The members whose changes rode a CAS that came back in-doubt. For them
    /// in-doubt is *sticky* across planning retries until their policy returns
    /// a reconciled, non-InDoubt decision: that write may have landed durably
    /// (and been help-forwarded to a peer), so a later rejected CAS must not
    /// downgrade the in-doubt outcome to a definitive loss. Commit-install
    /// would otherwise misclassify a landed-but-unacked lock as `Moved` and
    /// unsafely discard the body outcome and replay a commit a peer already
    /// observed.
    ///
    /// It is per member rather than per round: a member the in-doubt CAS did
    /// not carry — one skipped for a same-key direct reservation, or merged
    /// into the batch afterwards — definitively did not land, and inheriting
    /// the batch's in-doubt outcome would strand it over a write it never
    /// made.
    ///
    /// Each member keeps the leaf state that its in-doubt CAS expected, so
    /// that the round can fence that CAS before it plans (ADR-105).
    in_doubt: InDoubtMembers,
    /// Every member that had an in-doubt CAS in this round. A member leaves
    /// `in_doubt` when its policy reconciles the CAS, but a later error of the
    /// round must still not reach it: the reconciled decision can depend on
    /// the stages of a plan whose CAS never lands. The error path gives these
    /// members the in-doubt exhaustion outcome of their policy, which knows
    /// what it proved, for example that a direct commit landed (ADR-105).
    ever_in_doubt: BTreeSet<TxId>,
    /// The last rejected CAS, until the next load shows what the peer changed.
    lost_cas: Option<LostCas>,
    /// The leaf CASes of the round that a key change of another writer
    /// rejected. The round ends when a CAS lands, so they are in a row
    /// (ADR-110). A change of the node itself breaks the row.
    rejected_by_writers: u32,
    /// While the round must write the yield request of its instance before
    /// its next attempt, the time of the leaf load and the CAS of the attempt
    /// that measured the gap.
    request_due: Option<Duration>,
}

impl RoundState {
    fn new(requirement: Requirement, retry: &RetryTiming) -> Self {
        Self {
            requirement,
            load_requirement: Requirement::ANY,
            contention: retry.contention.backoff(),
            failure: retry.wait.backoff(),
            failed: false,
            reloaded: false,
            in_doubt: InDoubtMembers::new(),
            ever_in_doubt: BTreeSet::new(),
            lost_cas: None,
            rejected_by_writers: 0,
            request_due: None,
        }
    }

    /// Waits for the backoff of the next attempt.
    async fn wait_for_retry(&mut self) {
        let backoff = if self.failed {
            &mut self.failure
        } else {
            &mut self.contention
        };
        rt::sleep(backoff.next_delay()).await;
        self.failed = false;
        self.load_requirement = self.requirement;
    }

    /// Ends an attempt with a retry that plans again from a reloaded leaf.
    fn reload_and_retry(&mut self) -> AttemptEnd {
        self.reloaded = true;
        AttemptEnd::Retry
    }
}

/// Delivers to each member of the round the outcome that `outcome` gives for
/// its policy and for whether the member is in doubt.
fn deliver_policy_outcomes(
    batch: &BatchHandle<CasReq, TransError>,
    in_doubt: &InDoubtMembers,
    outcome: impl Fn(&dyn MemberPolicy, bool) -> MemberOutcome,
) {
    let members = batch
        .merged()
        .map(|merged| merged.members)
        .unwrap_or_default();
    for (tx, member) in &members {
        *member.slot.lock().unwrap() = Some(CoordinatedOutcome {
            outcome: outcome(member.policy.as_ref(), in_doubt.contains_key(tx)),
            evidence: None,
        });
    }
}

/// Delivers to each member of the round that had an in-doubt CAS the in-doubt
/// exhaustion outcome of its policy. [`LeafCoordinator::submit_leaf`] gives a
/// delivered outcome before an error of the round.
///
/// It reads the merged members only when one had an in-doubt CAS, because the
/// read absorbs the members that queued since, and they must not get the
/// error.
fn deliver_in_doubt_outcomes(
    batch: &BatchHandle<CasReq, TransError>,
    ever_in_doubt: &BTreeSet<TxId>,
) {
    if ever_in_doubt.is_empty() {
        return;
    }
    let members = batch
        .merged()
        .map(|merged| merged.members)
        .unwrap_or_default();
    for (tx, member) in &members {
        if ever_in_doubt.contains(tx) {
            *member.slot.lock().unwrap() = Some(CoordinatedOutcome {
                outcome: member.policy.exhausted_outcome(true),
                evidence: None,
            });
        }
    }
}

/// Delivers the planned outcomes after the CAS landed, or after the plan
/// needed no CAS. `applied` is the receipt of the CAS, and `observed` is the
/// leaf state that the skipped members observed.
///
/// Each outcome goes into its slot before the round returns, so the deposit
/// happens-before the dedup delivers to the caller. Recording the held lock is
/// the caller's job (the [`Locker`](crate::tlocker::Locker)), done when it
/// observes its own `Locked` outcome.
fn deliver_plan(
    planned: Vec<PlannedMember>,
    members: &BTreeMap<TxId, LeafMember>,
    applied: Option<&CasReceipt<Node>>,
    observed: &LeafObservation,
) -> Result<(), TransError> {
    for planned in planned {
        let Some(member) = members.get(&planned.id) else {
            continue;
        };
        let evidence = match planned.participation {
            Participation::Staged => {
                let receipt = applied
                    .ok_or_else(|| TransError::other("staged leaf member has no successful CAS"))?;
                CoordinationEvidence::Installed(receipt.clone())
            }
            Participation::Skipped => CoordinationEvidence::Observed(observed.clone()),
        };
        *member.slot.lock().unwrap() = Some(CoordinatedOutcome {
            outcome: planned.outcome,
            evidence: Some(evidence),
        });
    }
    Ok(())
}

#[async_trait]
impl Worker<CasReq, TransError> for CasWorker {
    async fn run(
        &self,
        _key: &str,
        batch: &BatchHandle<CasReq, TransError>,
    ) -> Result<(), TransError> {
        let Some(submitted) = batch.merged() else {
            return Ok(());
        };
        match &submitted.turn {
            Some(turn) => {
                self.run_turn(&submitted.path, turn).await;
                Ok(())
            }
            None => self.run_leaf(&submitted, batch).await,
        }
    }
}

/// Coordinates leaf entry mutations and leaf structural-gate acquisition
/// across transactions (ADR-028). Owns batching, mutation planning, persistence,
/// and recovery; transaction lifecycle remains with its higher-level owner.
#[derive(Clone)]
pub struct LeafCoordinator {
    inner: Arc<CoordState>,
}

impl LeafCoordinator {
    /// Creates a coordinator that reports capacity observations to `hinter` —
    /// normally the background [`Restructurer`](crate::structural::Restructurer)'s queue.
    pub fn with_hinter(
        nodes: NodeStore,
        yield_requests: YieldRequestStore,
        key_state: KeyStateResolver,
        tmon: Monitor,
        marks: BackupMarks,
        config: CoordinatorConfig,
        hinter: Arc<dyn StructuralHinter>,
    ) -> Self {
        let yielding = Yielding::new(yield_requests);
        let core = Arc::new(CoordCore {
            yielding,
            tmon,
            marks,
            nodes,
            key_state,
            config,
            stats: Stats::default(),
            hinter,
        });
        let dedup = Dedup::new(CasWorker { core: core.clone() });
        LeafCoordinator {
            inner: Arc::new(CoordState { core, dedup }),
        }
    }

    /// Cancels in-flight coordination and awaits any spawned dedup owner tasks,
    /// so none leak when the database shuts down (ADR-025).
    pub async fn close(&self) {
        self.inner.dedup.close().await;
    }

    /// Returns and resets submission, worker-round, and inner-CAS retry counts.
    pub fn stats_and_reset(&self) -> CoordinatorStats {
        let dedup = self.inner.dedup.stats_and_reset();
        CoordinatorStats {
            submissions: dedup.submissions,
            rounds: dedup.rounds,
            cas_retries: self.inner.core.stats.n_retries.swap(0, Ordering::Relaxed),
        }
    }

    /// Returns a per-object dedup coordination snapshot (ADR-025).
    pub fn dedup_snapshot(&self) -> Vec<DedupKeySnapshot> {
        self.inner.dedup.snapshot()
    }

    /// Coordinates one complete operation and returns its operation-specific
    /// result.
    pub(crate) async fn coordinate<O>(&self, operation: O) -> Result<O::Output, TransError>
    where
        O: LeafOperation + 'static,
    {
        let operation = Arc::new(operation);
        let requirement = operation.requirement();
        let policy: Arc<dyn MemberPolicy> = operation.clone();
        let outcome = self
            .submit_leaf(operation.path(), operation.id(), policy, requirement)
            .await?;
        operation.complete(outcome)
    }

    /// Runs `work` in a round of the leaf at `path` that has no other member.
    ///
    /// The other operations on the leaf of this database instance wait until
    /// `work` ends. Other database instances do not, so `work` changes the
    /// leaf only with the CAS of its [`OwnedLeaf`]. `work` must not submit an
    /// operation for the same leaf, because it would wait for itself. The leaf
    /// can be stale until its CAS lands.
    ///
    /// Returns `None`, without a start of `work`, if the coordinator shut down.
    /// When it shuts down after the start, `work` still runs to its end.
    pub(crate) async fn run_alone<T, Fut>(
        &self,
        path: &ObjectPath,
        work: impl FnOnce(OwnedLeaf) -> Fut,
    ) -> Result<Option<T>, TransError>
    where
        Fut: Future<Output = T>,
    {
        let turn = Arc::new(LeafTurn::default());
        let request = CasReq {
            path: path.clone(),
            members: BTreeMap::new(),
            requirement: Requirement::ANY,
            turn: Some(turn.clone()),
        };
        let key = path.to_string();
        let mut round = std::pin::pin!(self.inner.dedup.run(&key, request));
        let end = TurnEnd(turn.clone());
        let mut work = std::pin::pin!(async {
            turn.started.notified().await;
            // Proof: conditional mutation. The CAS of the leaf rejects a stale
            // state.
            let leaf = OwnedLeaf::load(self.inner.core.nodes.clone(), path, Requirement::ANY).await;
            let result = match leaf {
                Ok(leaf) => Ok(Some(work(leaf).await)),
                Err(error) => Err(error.into()),
            };
            drop(end);
            result
        });
        // The round can run in this future, so both must make progress.
        tokio::select! {
            biased;
            result = &mut work => {
                // The caller can be the driver of the queue, so it must finish
                // the round before the next one can start.
                let _ = round.await;
                result
            }
            _ = &mut round => {
                if turn.granted.load(Ordering::Acquire) {
                    work.await
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Submits one operation's policy through the [`Dedup`] and awaits its
    /// single-round [`CoordinatedOutcome`]. The worker merges it into any
    /// in-flight round for the leaf, evaluates it, retries CAS contention / in-doubt
    /// internally, and deposits the policy outcome plus its physical evidence
    /// into the slot. Returns `Ok(None)` if the coordinator was shut down before
    /// the round ran, so the operation can preserve its best-effort behavior.
    ///
    /// `requirement` bounds dependent reads and completed leaf evidence across
    /// attempts. The first attempt accepts any cached leaf as a CAS precondition
    /// (ADR-030); retries load against the retained bound. Members merged during
    /// a load can raise the bound: a successful CAS confirms the loaded state,
    /// while a plan with no changes checks it explicitly. A changed state
    /// requires a new plan, not just newer evidence attached to the old outcome.
    ///
    /// `path` is the leaf's object path — the tree root `_r` for a small
    /// collection's single leaf, else a standalone node `_n` resolved by descent
    /// ([`TreeRouter`](glassdb_storage::TreeRouter)).
    async fn submit_leaf(
        &self,
        path: &ObjectPath,
        id: &TxId,
        policy: Arc<dyn MemberPolicy>,
        requirement: Requirement,
    ) -> Result<Option<CoordinatedOutcome>, TransError> {
        let slot: OutcomeSlot = Arc::new(Mutex::new(None));
        let mut members = BTreeMap::new();
        members.insert(
            *id,
            LeafMember {
                policy,
                slot: slot.clone(),
            },
        );
        let req = CasReq {
            path: path.clone(),
            members,
            requirement,
            turn: None,
        };
        let key = path.to_string();
        // The submission waits for its round, and for the rounds before it.
        let _phase = probe::time!("coord.submission");
        match self.inner.dedup.run(&key, req).await {
            // The worker deposits an outcome for every member before it returns
            // `Ok` (the CAS-landed and exhaustion paths both fill every slot), so
            // a completed round always leaves this member's slot filled — the
            // engine never fabricates a policy outcome of its own.
            Ok(()) => Ok(Some(slot.lock().unwrap().take().expect(
                "the CAS worker deposits an outcome for every member on success",
            ))),
            // A member whose CAS is in doubt gets its outcome, not the error
            // of the round (ADR-105).
            Err(DedupError::Work(e)) => match slot.lock().unwrap().take() {
                Some(outcome) => Ok(Some(outcome)),
                None => Err((*e).clone()),
            },
            Err(DedupError::Cancelled) => Ok(None),
        }
    }
}

/// Member evaluation order: oldest wound-wait priority first, with a
/// deterministic full-id byte tiebreak for equal-priority members. The tiebreak
/// is **round-local** — it only fixes who stages first this round, never who
/// wins a wound ([`should_wound`] ignores it) — so a renewed id (fresh prefix,
/// same priority) can reorder member evaluation without ever flipping a persistent wound
/// winner, which is what would let equal-priority peers livelock (ADR-002/028).
fn compare_member_priority(a: &TxId, b: &TxId) -> CmpOrdering {
    if a.older(b) {
        CmpOrdering::Less
    } else if b.older(a) {
        CmpOrdering::Greater
    } else {
        a.as_bytes().cmp(b.as_bytes())
    }
}

#[cfg(test)]
mod tests;
