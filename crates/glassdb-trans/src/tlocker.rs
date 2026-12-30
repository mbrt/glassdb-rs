//! Distributed locking **policy** over the v2 leaf/root coordination objects
//! (ADR-017, ADR-020, ADR-024). Ported in spirit from the Go
//! `internal/trans/tlocker.go`, but re-keyed from per-key objects onto nodes.
//!
//! A transaction groups its accessed keys by leaf and locks each leaf with a
//! single read-modify-write CAS: resolve every touched key's holders
//! (help-forward committed holders, drop abort-side ones, wound-wait the live
//! pending ones), install this transaction's locks, then CAS the leaf back.
//! Create/delete additionally take the routed leaf's membership-write lock.
//! Every node rewrite proves the exclusive structural gate absent in the state
//! it conditionally replaces (ADR-044).
//!
//! [`Locker`] is the common lock boundary. Its key view owns how a transaction
//! groups keys, the parallel/serial acquisition strategy, the hold-and-wait
//! loop; its collection view owns collection locks and their committed effects.
//! The data mutation *mechanism* — deduplicated
//! load + resolve + CAS with retry — lives in the
//! [`LeafCoordinator`](crate::leaf_coord::LeafCoordinator) below it, which
//! the locker shares with the direct commit mechanism so every leaf/root
//! mutation flows through one place (ADR-028, ADR-061).
//!
//! Lock acquisition has two modes (ADR-020): the default **parallel
//! acquisition** locks every touched leaf concurrently; the **serial
//! acquisition** fallback locks them one at a time in ascending leaf path order
//! so equal-priority contenders queue on the lowest contended leaf and exactly
//! one wins it (first-CAS-wins), guaranteeing progress where parallel
//! acquisition could livelock.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::ops::{AddAssign, Sub};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use glassdb_concurr::{join_all_bounded, map_all_bounded, probe, rt};
use glassdb_data::{CollectionAddress, LeafRef, LogicalKey, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxLock};
use glassdb_storage::{
    CurrentState, CurrentnessBarrier, KeyLockState, LeafEntry, LeafObservation, LockType,
    Requirement, RoutedLeaf, StorageError, TreeRouter,
};

use crate::access::{AccessSet, ScanAccess, WriteOp};
use crate::backup_marks::KnownSide;
use crate::collection_coordination::{CollectionLocker, CollectionStateResolver};
use crate::error::TransError;
use crate::holder_wait::Reclaim;
use crate::leaf_coord::{
    CoordinatedOutcome, CoordinationEvidence, LeafCoordinator, LeafOperation, MemberOutcome,
    MemberPolicy, ResolveCtx, StageAdmission, StageDraft, StagedLeaf, Step,
};
use crate::listed_backups::MarkIds;
use crate::lock_admission::{AdmissionLimit, LeafAdmission, LockAdmission, WaitReporter};
use crate::monitor::Monitor;
use crate::node_locking::{GateLocker, MembershipAccess, NodeLockReconciler, leaf_collection};
use crate::retry_timing::RetryTiming;

/// Rounds a release absorbs a contended leaf before returning it to its caller.
const RELEASE_CONTENTION_ROUNDS: usize = 8;

#[derive(Clone, Copy)]
struct HeldLeaf {
    key_lock: LockType,
    membership: LockType,
    /// The membership generation of the leaf before the lock CAS of this
    /// transaction changed it.
    prior_generation: u64,
}

/// Snapshot of distributed-locker activity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LockerStats {
    /// Lock-acquisition calls, including acquisition by renewed identities.
    pub calls: u64,
}

impl AddAssign for LockerStats {
    fn add_assign(&mut self, rhs: Self) {
        // Destructuring fails to compile when a field is added and not summed.
        let Self { calls } = rhs;
        self.calls += calls;
    }
}

impl Sub for LockerStats {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self {
        Self {
            calls: self.calls.saturating_sub(rhs.calls),
        }
    }
}

/// The writes of a committed transaction in one collection, by raw key: each
/// [`Desired::Put`] and [`Desired::Delete`] of all its lock groups.
type CollectionWrites = Arc<BTreeMap<Vec<u8>, Desired>>;

/// The lock a transaction wants on a key's leaf entry.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Desired {
    Read,
    Put,
    Delete,
}

impl Desired {
    fn is_write(self) -> bool {
        self != Self::Read
    }
}

/// One key's planned lock within a leaf.
#[derive(Clone)]
struct KeyIntent {
    /// Raw user key bytes (the leaf-entry key).
    pub raw_key: Vec<u8>,
    /// Logical key used to fetch a help-forwarded writer's value.
    pub key: LogicalKey,
    /// The lock to install.
    pub desired: Desired,
}

/// The keys a transaction touches in one leaf, plus the leaf's location
/// (ADR-031).
struct RoutedLockGroup {
    /// The leaf's object path: the tree root `_r` for a small collection's
    /// single leaf, else a standalone node `_n`, resolved by descent. This is
    /// the coordinator submit target.
    path: ObjectPath,
    leaf: LeafRef,
    /// Per-key intentions, in ascending raw-key order.
    intents: Vec<KeyIntent>,
    membership: LockType,
}

/// Proof that one transaction holds all its requested locks on one leaf.
struct LeafHoldProof {
    evidence: CoordinationEvidence,
    held: HeldLeaf,
}

impl LeafHoldProof {
    /// Returns the aggregate lock strengths held on the leaf.
    fn held(&self) -> HeldLeaf {
        self.held
    }
}

/// One routed group paired with the proof that its locks are held.
/// Keeping these together prevents successful lock acquisition from later
/// reconstructing commit and validation evidence from diagnostic bookkeeping.
struct HeldLockGroup {
    path: ObjectPath,
    leaf: LeafRef,
    intents: Vec<KeyIntent>,
    proof: LeafHoldProof,
}

/// The locks acquired through [`Locker::keys`]. Opaque to the caller: it carries
/// the per-leaf key groups this transaction holds and is later passed back for
/// write-back.
pub(crate) struct LockedTx {
    groups: BTreeMap<ObjectPath, HeldLockGroup>,
    /// The backup side of the commit, once the owner took it (ADR-126).
    side: KnownSide,
}

impl LockedTx {
    /// Reports whether the transaction changes a key.
    pub(crate) fn has_writes(&self) -> bool {
        let mut intents = self.groups.values().flat_map(|group| &group.intents);
        intents.any(|intent| intent.desired.is_write())
    }

    /// Returns the writes of all groups, by collection.
    fn writes(&self) -> BTreeMap<CollectionAddress, CollectionWrites> {
        let mut writes: BTreeMap<CollectionAddress, BTreeMap<Vec<u8>, Desired>> = BTreeMap::new();
        for group in self.groups.values() {
            for intent in &group.intents {
                if intent.desired.is_write() {
                    writes
                        .entry(group.leaf.collection().clone())
                        .or_default()
                        .insert(intent.raw_key.clone(), intent.desired);
                }
            }
        }
        writes
            .into_iter()
            .map(|(collection, writes)| (collection, Arc::new(writes)))
            .collect()
    }

    /// Pairs every routed group with its hold proof for that path.
    fn from_proofs(
        groups: BTreeMap<ObjectPath, RoutedLockGroup>,
        mut proofs: BTreeMap<ObjectPath, LeafHoldProof>,
    ) -> Result<Self, TransError> {
        let mut locked = BTreeMap::new();
        for (path, group) in groups {
            let proof = proofs.remove(&path).ok_or_else(|| {
                TransError::other(format!(
                    "lock acquisition returned no hold proof for {path}"
                ))
            })?;
            locked.insert(
                path,
                HeldLockGroup {
                    path: group.path,
                    leaf: group.leaf,
                    intents: group.intents,
                    proof,
                },
            );
        }
        if !proofs.is_empty() {
            return Err(TransError::other(
                "lock acquisition returned a hold proof for an unknown leaf",
            ));
        }
        Ok(Self {
            groups: locked,
            side: KnownSide::Unknown,
        })
    }

    /// Reports whether this transaction acquired its hold from the exact leaf
    /// state that was observed earlier, with evidence reaching `barrier`, and
    /// left that leaf with the membership generation `membership_generation`.
    ///
    /// One coordinated round publishes every member's staged change in a single
    /// CAS (ADR-028), so matching the pre-CAS state alone would hide a peer's
    /// create or delete that landed in the very same CAS. The installed state
    /// is what ADR-032's membership-generation condition must compare against.
    pub(crate) fn certifies_membership(
        &self,
        observed: &LeafObservation,
        membership_generation: u64,
        barrier: CurrentnessBarrier,
    ) -> bool {
        self.groups.get(observed.path()).is_some_and(|group| {
            group.proof.evidence.validates(observed, barrier)
                && group
                    .proof
                    .evidence
                    .installed()
                    .and_then(|installed| installed.value())
                    .is_some_and(|node| {
                        node.locks().membership_generation() == membership_generation
                    })
        })
    }

    /// Returns the membership generation that the leaf of `observed` had
    /// before the lock CAS of this transaction, if this transaction holds a
    /// lock on `raw_key` in that leaf. A leaf that moved after `observed`
    /// returns `None`.
    ///
    /// The lock of an absent key adds an entry (ADR-093), so no other
    /// transaction changes the membership of the key after that CAS. An absent
    /// read that observed this generation is still valid, also when this
    /// transaction or another membership writer advanced the generation after
    /// the CAS.
    pub(crate) fn prior_generation(
        &self,
        observed: &LeafObservation,
        raw_key: &[u8],
    ) -> Option<u64> {
        let group = self.groups.get(observed.path())?;
        group
            .intents
            .binary_search_by(|intent| intent.raw_key.as_slice().cmp(raw_key))
            .ok()
            .map(|_| group.proof.held().prior_generation)
    }

    /// Returns the backup marks that the held leaves had when this
    /// transaction locked them, or later (ADR-126).
    pub(crate) fn backup_marks(&self) -> BTreeSet<MarkIds> {
        self.groups
            .values()
            .filter_map(|group| group.proof.evidence.observation().value())
            .filter_map(|node| node.locks().backup_mark().map(MarkIds::of))
            .collect()
    }

    /// Records the backup side of the commit, for its record and its
    /// write-back.
    pub(crate) fn set_after_instant(&mut self, after_instant: Option<TxId>) {
        self.side = KnownSide::Known { after_instant };
    }

    /// Returns the instant identity of the backup instant that the commit is
    /// after. Panics if the commit did not take its backup side.
    pub(crate) fn after_instant(&self) -> Option<TxId> {
        match self.side {
            KnownSide::Known { after_instant } => after_instant,
            KnownSide::Unknown => panic!("a locked commit takes its backup side first"),
        }
    }

    /// The typed entry and leaf locks that this acquisition holds. The owner
    /// adds them to the lock set of the identity (ADR-095).
    pub(crate) fn locked_paths(&self) -> Vec<TxLock> {
        let mut out = Vec::new();
        for group in self.groups.values() {
            debug_assert_eq!(group.proof.held().key_lock, key_lock_type(&group.intents));
            for intent in &group.intents {
                out.push(TxLock::Key {
                    key: intent.key.clone(),
                    typ: lock_type(intent.desired),
                });
            }
            if group.proof.held().membership != LockType::None {
                out.push(TxLock::Membership {
                    leaf: group.leaf.clone(),
                    typ: group.proof.held().membership,
                });
            }
        }
        out
    }
}

/// The locks that an acquisition of `groups` asks for. A CAS can land after
/// its pass failed, so the owner records these before it sends any (ADR-095).
/// A key write can also take a write membership lock, which the held locks
/// add after the pass. A release of the key's leaf also removes that lock.
fn planned_locks(groups: &BTreeMap<ObjectPath, RoutedLockGroup>) -> Vec<TxLock> {
    let mut out = Vec::new();
    for group in groups.values() {
        out.extend(group.intents.iter().map(|intent| TxLock::Key {
            key: intent.key.clone(),
            typ: lock_type(intent.desired),
        }));
        if group.membership != LockType::None {
            out.push(TxLock::Membership {
                leaf: group.leaf.clone(),
                typ: group.membership,
            });
        }
    }
    out
}

/// The lock type a `Desired` intention records for a key lock.
fn lock_type(desired: Desired) -> LockType {
    match desired {
        Desired::Read => LockType::Read,
        Desired::Put | Desired::Delete => LockType::Write,
    }
}

/// Groups a transaction's accessed keys by their routed leaf, descending the
/// collection directory (ADR-031). Each key gets one intent carrying the lock to
/// install: a write/create/delete for a written key, a read lock for a key only
/// read. Optimistic read validation is the engine's job (it validates after
/// locking, ADR-024), so no read token is carried here.
async fn build_groups(
    router: &TreeRouter,
    accesses: &AccessSet,
    serial: bool,
    scan_requirement: Requirement,
) -> Result<BTreeMap<ObjectPath, RoutedLockGroup>, TransError> {
    // Collect before descending so the returned future does not close over a
    // borrowing iterator (which would not be higher-ranked / `Send` when a
    // caller spawns the lock).
    let items = || -> Vec<(LogicalKey, (LogicalKey, Desired))> {
        accesses
            .points()
            .map(|point| {
                let desired = match point.write.map(|write| write.operation()) {
                    Some(WriteOp::Delete) => Desired::Delete,
                    Some(WriteOp::Put(_)) => Desired::Put,
                    None => Desired::Read,
                };
                let key = point.key.clone();
                (key.clone(), (key, desired))
            })
            .collect()
    };
    // Route with index nodes served from cache (ADR-031 hot-path invariant):
    // a stale index misroute self-corrects via right-links, and the leaf's own
    // coordination CAS revalidates at the revision, so neither the root `_r` nor
    // the terminal leaf needs a separate validation read.
    let grouped = match router
        .route_keys_checking_leaf(items(), Requirement::ANY)
        .await
    {
        // For a missing route, route again at the barrier of the policy. The
        // caller captures it after the body, which learned the collection
        // after its creation, so an absence at it proves the drop.
        Err(StorageError::NotFound | StorageError::StaleCollection) => {
            router
                .route_keys_checking_leaf(items(), scan_requirement)
                .await
        }
        grouped => grouped,
    }
    .map_err(|error| TransError::from(error).context("grouping keys by leaf"))?;

    let mut groups: BTreeMap<ObjectPath, RoutedLockGroup> = BTreeMap::new();
    for group in grouped {
        let path = group.path().clone();
        let leaf = leaf_ref(&path)?;
        let mut intents: Vec<KeyIntent> = group
            .keys
            .into_iter()
            .map(|(raw_key, (key, desired))| KeyIntent {
                key,
                raw_key,
                desired,
            })
            .collect();
        intents.sort_by(|a, b| a.raw_key.cmp(&b.raw_key));
        groups.insert(
            path.clone(),
            RoutedLockGroup {
                path,
                leaf,
                intents,
                membership: LockType::None,
            },
        );
    }
    // Proof: later validation. The cached cover can miss a leaf of a recent
    // split, so `scans_locked` checks the cover at the barrier while the locks
    // are held. A leaf that it finds is locked after the others, which can
    // break the order of serial acquisition (ADR-065). So serial acquisition
    // finds the cover at the barrier first.
    let cover_requirement = if serial {
        scan_requirement
    } else {
        Requirement::ANY
    };
    for scan in accesses.range_scans() {
        let cover = match scan_cover(router, scan, cover_requirement).await {
            // As for the point keys above.
            Err(StorageError::NotFound | StorageError::StaleCollection) => {
                scan_cover(router, scan, scan_requirement).await
            }
            cover => cover,
        };
        for leaf in cover? {
            let group = groups
                .entry(leaf.path.clone())
                .or_insert_with(|| RoutedLockGroup {
                    leaf: leaf_ref(&leaf.path).expect("router returned a physical leaf path"),
                    path: leaf.path,
                    intents: Vec::new(),
                    membership: LockType::None,
                });
            if group.membership == LockType::None {
                group.membership = LockType::Read;
            }
        }
    }
    Ok(groups)
}

/// Returns the leaves that `scan` covers now, from states that meet
/// `requirement`.
async fn scan_cover(
    router: &TreeRouter,
    scan: &ScanAccess,
    requirement: Requirement,
) -> Result<Vec<RoutedLeaf>, StorageError> {
    if scan.range().is_empty() {
        return Ok(Vec::new());
    }
    router
        .leaves_through(
            scan.collection(),
            &scan.range().start,
            scan.frontier(),
            requirement,
        )
        .await
        .map_err(|error| error.classify_collection_absence(scan.collection()))
}

/// Reports whether `groups` ask for a scan lock on every leaf that the scans
/// of `accesses` cover now.
///
/// While the locks are held, no split can extend a complete cover. The lock
/// CASes also make the cached leaves current, so this normally reads nothing
/// from the backend.
async fn scans_locked(
    router: &TreeRouter,
    accesses: &AccessSet,
    groups: &BTreeMap<ObjectPath, RoutedLockGroup>,
    requirement: Requirement,
) -> Result<bool, TransError> {
    for scan in accesses.range_scans() {
        for leaf in scan_cover(router, scan, requirement).await? {
            // The planned membership lock, not the held one: a key create also
            // holds a write membership lock, which other creates can share
            // (ADR-119).
            if groups
                .get(&leaf.path)
                .is_none_or(|group| group.membership == LockType::None)
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn leaf_ref(path: &ObjectPath) -> Result<LeafRef, TransError> {
    match path {
        ObjectPath::TreeRoot { collection } => Ok(LeafRef::root(collection.clone())),
        ObjectPath::Node { collection, id } => Ok(LeafRef::node(collection.clone(), *id)),
        _ => Err(TransError::other("router returned a non-leaf object path")),
    }
}

// --- LeafBody operations (the locking policy the Locker supplies, ADR-028) -----

/// Acquires locks on its keys: resolve every key's holders (help-forward
/// committed, drop abort-side, wound-wait the live pending ones) and install this
/// transaction's lock (ADR-024).
struct AcquireOperation {
    id: TxId,
    path: ObjectPath,
    intents: Arc<Vec<KeyIntent>>,
    membership: LockType,
    // Dependent reads and no-change completion still need this bound, even
    // though the coordinator can use an older leaf as its CAS precondition.
    requirement: Requirement,
}

#[async_trait]
impl MemberPolicy for AcquireOperation {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let mut draft = staged.draft();
        // Read before this member changes the draft.
        let prior_generation = draft.locks().membership_generation();
        let reconciler = NodeLockReconciler::new(ctx.key_state, ctx.tmon, &self.id);
        if let Some(holder) = reconciler.admit_non_structural(draft.locks_mut()).await? {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Wait(holder),
            });
        }
        let mut membership = self.membership;
        let mut admission = StageAdmission::ExistingKeys;
        // The holders that this stage removed from its own entries.
        let mut removed = BTreeSet::new();
        for intent in self.intents.iter() {
            let cur = staged.entry(&intent.raw_key).cloned();
            // The lock of an absent key needs a new entry, also for a read or
            // a delete (ADR-093).
            let adds_entry = cur.as_ref().is_none_or(LeafEntry::is_vestigial);
            let before: Vec<TxId> = cur
                .as_ref()
                .map(|entry| entry.lock_holders().to_vec())
                .unwrap_or_default();
            match resolve_and_lock(ctx, &self.id, intent, cur).await? {
                EntryResolution::Locked(entry, changes_membership) => {
                    removed.extend(
                        before
                            .into_iter()
                            .filter(|holder| !entry.is_locked_by(holder)),
                    );
                    if changes_membership {
                        membership = LockType::Write;
                    }
                    if adds_entry || (changes_membership && intent.desired == Desired::Put) {
                        admission = StageAdmission::AddsEntries;
                    }
                    draft.put(intent.raw_key.clone(), entry);
                }
                // A member stages all its keys or none (member atomicity): the
                // moment a key must wait, stage nothing and return Wait.
                EntryResolution::Wait(holder) => {
                    return Ok(Step::Skip {
                        outcome: MemberOutcome::Wait(holder),
                    });
                }
            }
        }

        if membership != LockType::None {
            let collection = leaf_collection(&self.path)?;
            // A group scans the leaf when it asks for the read lock.
            let access = match (self.membership == LockType::Read, membership) {
                (true, LockType::Write) => MembershipAccess::ReadWrite,
                (false, LockType::Write) => MembershipAccess::Write,
                _ => MembershipAccess::Read,
            };
            if let Some(holder) = reconciler
                .acquire_membership(&mut draft, access, collection, ctx.requirement)
                .await?
            {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Wait(holder),
                });
            }
            membership = draft.locks().membership().lock_type();
        }
        let outcome = MemberOutcome::Locked {
            typ: key_lock_type(&self.intents),
            membership,
            prior_generation,
        };
        if draft.is_unchanged() {
            return Ok(Step::Skip { outcome });
        }
        sweep_aborted_holders(ctx.tmon, &removed, &mut draft);
        Ok(draft.stage(admission, outcome))
    }

    fn reorderable(&self) -> bool {
        self.intents
            .iter()
            .all(|i| matches!(i.desired, Desired::Read))
    }

    fn adds_holders(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("the lock CAS can still land".into())
        } else {
            MemberOutcome::Conflict
        }
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        // Acquiring a lock may create the key's entry, so it must land on the
        // routed leaf; re-route (release and re-lock) if a split moved a key
        // after routing (ADR-031).
        self.intents.iter().map(|i| i.raw_key.as_slice()).collect()
    }
}

impl LeafOperation for AcquireOperation {
    type Output = AcquireOutcome;

    fn path(&self) -> &ObjectPath {
        &self.path
    }

    fn id(&self) -> &TxId {
        &self.id
    }

    fn requirement(&self) -> Requirement {
        self.requirement
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError> {
        let Some(coordinated) = outcome else {
            return Err(TransError::other(
                "coordinator shut down while locking leaf",
            ));
        };
        let CoordinatedOutcome { outcome, evidence } = coordinated;
        match outcome {
            MemberOutcome::Locked {
                typ,
                membership,
                prior_generation,
            } => {
                let held = HeldLeaf {
                    key_lock: typ,
                    membership,
                    prior_generation,
                };
                evidence
                    .map(|evidence| AcquireOutcome::Locked(LeafHoldProof { evidence, held }))
                    .ok_or_else(|| TransError::other("lock round returned no hold proof"))
            }
            MemberOutcome::Wait(holder) => Ok(AcquireOutcome::Wait(holder)),
            MemberOutcome::LeafFull => Ok(AcquireOutcome::LeafFull),
            MemberOutcome::InDoubt(_) => Ok(AcquireOutcome::InDoubt),
            MemberOutcome::Oversized => Err(TransError::InvalidInput(
                "new keys in one leaf exceed the coordination node size limit".into(),
            )),
            // A result from another operation kind is not proof that this lock
            // landed. The safe response is the ordinary release-and-relock path.
            MemberOutcome::Conflict
            | MemberOutcome::Released { .. }
            | MemberOutcome::Reroute
            | MemberOutcome::Landed
            | MemberOutcome::Marked
            | MemberOutcome::Moved
            | MemberOutcome::Replay => Ok(AcquireOutcome::Conflict),
        }
    }
}

/// The lock type recorded for a leaf hold: its strongest intention, so the
/// diagnostic snapshot distinguishes read-only from write holders.
fn key_lock_type(intents: &[KeyIntent]) -> LockType {
    if intents.iter().any(|i| i.desired.is_write()) {
        LockType::Write
    } else if intents.is_empty() {
        LockType::None
    } else {
        LockType::Read
    }
}

/// Publishes its committed writes on its keys and drops its holds (ADR-020).
/// A gated leaf is mutated only after the current routed state proves this
/// transaction still has a holder that needs publishing.
struct WriteBackOperation {
    id: TxId,
    path: ObjectPath,
    intents: Arc<Vec<KeyIntent>>,
    /// The writes of every lock group of the transaction in the collection of
    /// the leaf, including the writes of `intents`. A merge can move the keys
    /// of another group into this leaf.
    writes: CollectionWrites,
    /// The backup side of the commit, if the owner knows it.
    side: KnownSide,
}

#[async_trait]
impl MemberPolicy for WriteBackOperation {
    fn backup_side(&self) -> KnownSide {
        self.side
    }

    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let owns_entry = self.intents.iter().any(|intent| {
            staged
                .entry(&intent.raw_key)
                .is_some_and(|entry| entry.is_locked_by(&self.id))
        });
        let owns_membership = staged.locks().membership().contains(&self.id);
        let mut draft = staged.draft();
        if let Some(holder) = NodeLockReconciler::new(ctx.key_state, ctx.tmon, &self.id)
            .admit_non_structural(draft.locks_mut())
            .await?
        {
            if !owns_entry && !owns_membership {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Released {
                        superseded: Vec::new(),
                    },
                });
            }
            return Ok(Step::Skip {
                outcome: MemberOutcome::Wait(holder),
            });
        }
        let superseded = writeback_changes(&self.id, &self.writes, &mut draft);
        let outcome = MemberOutcome::Released { superseded };
        let locks_changed = draft.locks_mut().remove_membership_holder(&self.id);
        if !draft.changes_entries() && !locks_changed {
            Ok(Step::Skip { outcome })
        } else {
            Ok(draft.stage(StageAdmission::ExistingKeys, outcome))
        }
    }

    fn reorderable(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        // Exhaustion proves neither publication nor that gate acquisition
        // removed our holder. Re-descend and keep converging from current
        // routing state.
        MemberOutcome::Reroute
    }

    fn reroute_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        MemberOutcome::Reroute
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        self.intents
            .iter()
            .map(|intent| intent.raw_key.as_slice())
            .collect()
    }

    fn publication_keys(&self) -> Vec<&[u8]> {
        // The write-back can publish a write of another group in this leaf.
        self.writes.keys().map(Vec::as_slice).collect()
    }
}

impl LeafOperation for WriteBackOperation {
    type Output = WriteBackOutcome;

    fn path(&self) -> &ObjectPath {
        &self.path
    }

    fn id(&self) -> &TxId {
        &self.id
    }

    fn requirement(&self) -> Requirement {
        // Proof: shared local knowledge (same cache, one acquisition). Locking
        // used this cache,
        // so it cannot serve a state from before the installed hold. A split
        // resolves committed holders before it moves entries. Each remaining
        // write is a conditional mutation.
        Requirement::ANY
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError> {
        match outcome {
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Released { superseded },
                ..
            }) => Ok(WriteBackOutcome::Released(superseded)),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Reroute,
                ..
            }) => Ok(WriteBackOutcome::Reroute),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Wait(_),
                ..
            }) => {
                // The committed record makes later publication and write-back
                // recoverable, so a live structural gate need not delay commit.
                Ok(WriteBackOutcome::Deferred)
            }
            Some(_) => Err(TransError::other(
                "write-back produced an unexpected coordinated outcome",
            )),
            None => Err(TransError::other("coordinator shut down during write-back")),
        }
    }
}

/// Drops every hold this transaction has in one recovery-selected leaf,
/// publishing nothing.
#[derive(Clone)]
struct ReleaseOperation {
    id: TxId,
    path: ObjectPath,
    requirement: Requirement,
}

#[async_trait]
impl MemberPolicy for ReleaseOperation {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let owns_entry = staged
            .entries()
            .values()
            .any(|entry| entry.is_locked_by(&self.id));
        let owns_membership = staged.locks().membership().contains(&self.id);
        let mut draft = staged.draft();
        if let Some(holder) = NodeLockReconciler::new(ctx.key_state, ctx.tmon, &self.id)
            .admit_non_structural(draft.locks_mut())
            .await?
        {
            if !owns_entry && !owns_membership {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Released {
                        superseded: Vec::new(),
                    },
                });
            }
            return Ok(Step::Skip {
                outcome: MemberOutcome::Wait(holder),
            });
        }
        release_changes(&self.id, &mut draft);
        let outcome = MemberOutcome::Released {
            superseded: Vec::new(),
        };
        let locks_changed = draft.locks_mut().remove_membership_holder(&self.id);
        if !draft.changes_entries() && !locks_changed {
            Ok(Step::Skip { outcome })
        } else {
            Ok(draft.stage(StageAdmission::ExistingKeys, outcome))
        }
    }

    fn reorderable(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        // Exhaustion proves nothing about the holds this transaction still has
        // in the leaf. Reporting a release the round never made would let the
        // caller retire a transaction record its holders still point at.
        MemberOutcome::Conflict
    }

    fn reroute_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        // Proof: stable fact (one-way states). The submitted object is no
        // longer a leaf, so it has none of the holds of this transaction.
        // A retry of the same path cannot find a leaf again.
        MemberOutcome::Released {
            superseded: Vec::new(),
        }
    }
}

impl LeafOperation for ReleaseOperation {
    type Output = ReleaseOutcome;

    fn path(&self) -> &ObjectPath {
        &self.path
    }

    fn id(&self) -> &TxId {
        &self.id
    }

    fn requirement(&self) -> Requirement {
        self.requirement
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError> {
        match outcome {
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Released { .. },
                evidence,
            }) => Ok(match evidence {
                Some(CoordinationEvidence::Installed(_)) => ReleaseOutcome::Released(true),
                Some(CoordinationEvidence::Observed(observed)) => {
                    ReleaseOutcome::Observed(observed)
                }
                // Only index rerouting releases without leaf evidence. Proof:
                // stable fact (one-way states), so none of its holds can
                // return.
                None => ReleaseOutcome::Released(false),
            }),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Wait(holder),
                ..
            }) => Ok(ReleaseOutcome::Wait(holder)),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Conflict | MemberOutcome::LeafFull,
                ..
            }) => Ok(ReleaseOutcome::Contended),
            Some(_) => Err(TransError::other(
                "release produced an unexpected coordinated outcome",
            )),
            None => Err(TransError::other("coordinator shut down during release")),
        }
    }
}

/// Per-key resolution within a leaf CAS attempt.
enum EntryResolution {
    /// The lock is installed in `entry`. The boolean is true when the intent
    /// creates or deletes a visible key, requiring a membership write lock.
    Locked(LeafEntry, bool),
    /// A live pending holder this transaction does not outrank: wait for it.
    Wait(TxId),
}

enum WriteBackOutcome {
    Released(Vec<TxId>),
    Reroute,
    Deferred,
}

enum AcquireOutcome {
    Locked(LeafHoldProof),
    Wait(TxId),
    Conflict,
    LeafFull,
    /// The round ended while the lock CAS can still land.
    InDoubt,
}

enum ReleaseOutcome {
    Released(bool),
    Observed(LeafObservation),
    Wait(TxId),
    /// The round ended without proving the holds were released. Re-submit.
    Contended,
}

/// Resolves the holders of an entry (help-forward committed, drop aborted,
/// wound-wait the live pending ones) and installs `id`'s lock. Returns
/// [`EntryResolution::Locked`] with the new entry; or [`EntryResolution::Wait`]
/// if a live holder this transaction cannot wound must be waited on
/// (hold-and-wait, ADR-024).
///
/// Read-writer validation is not done here — the engine validates reads after
/// every lock is held (ADR-024).
async fn resolve_and_lock(
    ctx: &ResolveCtx<'_>,
    id: &TxId,
    intent: &KeyIntent,
    entry: Option<LeafEntry>,
) -> Result<EntryResolution, TransError> {
    let mut e = entry.unwrap_or_else(|| LeafEntry::new(intent.raw_key.clone()));

    // Resolve existing holders other than us via the shared resolver: a
    // committed exclusive holder is help-forwarded (its value becomes the
    // effective one), aborted/missing holders are removed, and the live pending
    // ones come back as conflicts to wound-wait. The monitor accounts for lease expiry
    // and the unknown-tx grace period in `tx_status`, so a holder still seen
    // as `Pending` here is genuinely live (ADR-021).
    let resolved = ctx
        .key_state
        .resolve_holders(&intent.key, Some(&e), Some(id), ctx.requirement)
        .await?;
    e.current = resolved.resolved_current(Some(&e));
    let mut pending = resolved.pending;

    let exists_before = e.current.exists();

    // Read locks share with other read holders; everything else is exclusive and
    // must clear the live pending holders via wound-wait: wound the ones we
    // outrank, and wait for the first one we do not (hold-and-wait, ADR-024) —
    // keeping every lock already acquired elsewhere.
    let compatible = matches!(intent.desired, Desired::Read)
        && !matches!(e.lock_type(), LockType::Write | LockType::Create);
    if !compatible {
        let holders = ctx.tmon.holder_wait().of(id);
        for holder in &pending {
            match holders.wound(holder).await? {
                Reclaim::Wounded => {}
                Reclaim::Wait => return Ok(EntryResolution::Wait(*holder)),
            }
        }
        pending.clear();
    }

    match intent.desired {
        Desired::Read => {
            let mut lock = KeyLockState::read(*id);
            for holder in pending {
                lock.acquire_read(holder);
            }
            e.replace_lock(lock);
        }
        Desired::Put | Desired::Delete => {
            if !exists_before && matches!(intent.desired, Desired::Put) {
                e.replace_create_lock(*id);
            } else {
                e.replace_write_lock(*id);
            }
        }
    }
    let changes_membership = match intent.desired {
        Desired::Put => !exists_before,
        Desired::Delete => exists_before,
        Desired::Read => false,
    };
    Ok(EntryResolution::Locked(e, changes_membership))
}

/// Removes from the entries that `draft` does not change the locks of each
/// holder in `removed` whose aborted or wounded status this instance already
/// knows, from a final record or from a local owner that cannot commit
/// (closed owner, `docs/guides/caching.md`). A holder in `removed` left an entry of the stage, so the stage
/// writes the leaf anyway, and this adds no request. A committed holder keeps
/// its other locks, because write-back or help-forward still needs them.
fn sweep_aborted_holders(tmon: &Monitor, removed: &BTreeSet<TxId>, draft: &mut StageDraft<'_>) {
    let aborted: Vec<&TxId> = removed
        .iter()
        .filter(|holder| {
            matches!(
                tmon.known_final_status(holder),
                // The stage CAS checks that the entries are current.
                Some(
                    TxCommitStatus::Aborted
                        | TxCommitStatus::Wounded
                        | TxCommitStatus::BlindWounded
                )
            )
        })
        .collect();
    if aborted.is_empty() {
        return;
    }
    for (key, entry) in draft.staged().entries() {
        if draft.drafts(key) {
            continue;
        }
        let mut swept = entry.clone();
        let mut changed = false;
        for holder in &aborted {
            changed |= swept.release_lock(holder);
        }
        if changed {
            draft.put(key.clone(), swept);
        }
    }
}

/// Drafts `id`'s write-back on one leaf: for each key that it still holds,
/// publish the committed current state (`current_writer` / tombstone) if
/// `writes` names the key, and remove its hold (ADR-020). Puts one changed
/// entry per affected key into `draft`; keys `id` no longer holds are skipped,
/// so re-running is a no-op (idempotent, ADR-009). Publishing only `id`'s own
/// monotonic current state, this never conflicts with another member. Returns
/// the transaction-object references that the changes superseded (GC
/// candidates, ADR-022).
///
/// `writes` covers every lock group of `id`, because a merge can move a key
/// of another group into the leaf. A hold on a key that `id` did not write in
/// the end, from an earlier commit pass, goes too: a membership writer leaves
/// the membership lock only with all of its key locks (ADR-077).
fn writeback_changes(
    id: &TxId,
    writes: &BTreeMap<Vec<u8>, Desired>,
    draft: &mut StageDraft<'_>,
) -> Vec<TxId> {
    let mut superseded = Vec::new();
    for (key, entry) in draft.staged().entries() {
        if entry.is_locked_by(id) {
            let mut entry = entry.clone();
            let desired = writes.get(key).copied().unwrap_or(Desired::Read);
            write_back_entry(id, desired, &mut entry, &mut superseded);
            draft.put(key.clone(), entry);
        }
    }
    superseded
}

/// Removes the hold of `id` on `entry`. For a [`Desired::Put`] or a
/// [`Desired::Delete`], it first publishes the committed current state of
/// `id`, and adds the transaction-object reference that the write superseded
/// to `superseded`. A [`Desired::Read`] only releases the hold.
fn write_back_entry(
    id: &TxId,
    desired: Desired,
    entry: &mut LeafEntry,
    superseded: &mut Vec<TxId>,
) {
    match desired {
        Desired::Put | Desired::Delete => {
            if let CurrentState::External { writer: prev } = &entry.current
                && prev != id
            {
                superseded.push(*prev);
            }
            // Replaying a write-back must not demote an authoritative
            // direct-commit value. A value newly published in the
            // transaction record becomes an external value instead (ADR-054).
            if entry.current.writer() != Some(id) {
                entry.current = if matches!(desired, Desired::Delete) {
                    CurrentState::Tombstone { writer: *id }
                } else {
                    CurrentState::External { writer: *id }
                };
            }
        }
        Desired::Read => {}
    }
    entry.release_lock(id);
}

/// Drafts `id`'s release: remove its hold from **every** entry in the leaf,
/// publishing nothing. Release does not know the tx's keys (it runs from the
/// per-tx bookkeeping, ADR-024), so it sweeps the staged entries. Idempotent —
/// entries `id` does not hold are untouched.
fn release_changes(id: &TxId, draft: &mut StageDraft<'_>) {
    for (k, e) in draft.staged().entries() {
        if !e.is_locked_by(id) {
            continue;
        }
        let mut e = e.clone();
        e.release_lock(id);
        draft.put(k.clone(), e);
    }
}

/// Final outcome of acquiring every lock a transaction needs.
pub(crate) enum LockOutcome {
    /// All locks held; drives write-back on commit.
    Locked(LockedTx),
    /// Lost a CAS-contention race, reached the absolute object limit without
    /// adding a user key, found a scanned leaf that it did not lock, or this
    /// instance knows the transaction as final.
    /// The caller retains landed same-identity holds and retries the complete
    /// access set. Sustained parallel contention requests
    /// owner-level renewal before sorted serial acquisition.
    Conflict,
    /// A stage that adds leaf entries does not fit the leaf now. The caller
    /// releases its locks and backs off without serial escalation, so that the
    /// background split can run, and then retries (ADR-135).
    LeafFull {
        /// This acquisition can have locked other leaves.
        others_locked: bool,
    },
    /// A lock CAS can still land, because the round ended before a later CAS
    /// fenced it. The owner operation must stay unresolved, so that the
    /// identity is pinned and GC keeps its record (ADR-105).
    InDoubt,
}

/// Outcome of acquiring locks across all touched leaves.
enum LeafSetOutcome {
    Locked(BTreeMap<ObjectPath, LeafHoldProof>),
    Conflict,
    LeafFull {
        /// This acquisition can have locked other leaves.
        others_locked: bool,
    },
    InDoubt,
}

/// Outcome of acquiring locks on a single leaf (after any hold-and-wait).
enum LeafOutcome {
    Locked(LeafHoldProof),
    Conflict,
    LeafFull,
    InDoubt,
}

/// Exposes data-node and collection locking through separate views.
///
/// The key view hides routing, waits, wound-wait, and CAS retries behind a
/// policy layer over the shared [`LeafCoordinator`] (ADR-028). The collection
/// view coordinates collection records independently from B-link nodes.
/// [`Self::release`] also releases the structural gates that a record lists
/// (ADR-117). The locker owns the admission limits of the database instance:
/// both views take locks only for an identity with a lock admission, and they
/// report its waits (ADR-125, ADR-130).
#[derive(Clone)]
pub struct Locker {
    keys: KeyLocker,
    collections: CollectionLocker,
    gates: GateLocker,
    admission: AdmissionLimit,
}

/// Coordinates locks and committed effects on data leaves.
#[derive(Clone)]
pub(crate) struct KeyLocker {
    /// The shared leaf-mutation mechanism: dedup + resolve + CAS. Also held by
    /// the commit algorithm, so both drive one dedup.
    coord: LeafCoordinator,
    /// Routes a transaction's keys to their owning leaves by descent (ADR-031).
    router: TreeRouter,
    /// Used to park on a conflicting holder during hold-and-wait.
    tmon: Monitor,
    /// The re-poll cadence of hold-and-wait, and the retries of contended
    /// releases.
    retry: RetryTiming,
    /// Maximum incomplete leaf operations in one transaction phase.
    parallelism: NonZeroUsize,
    /// Reports the waits of hold-and-wait to the admission limits.
    waits: WaitReporter,
    /// Count of lock-acquisition calls (one per `lock()` attempt). Shared across
    /// clones. The coordinator cannot
    /// compute it — it only sees per-leaf submissions — so the locker owns it.
    calls: Arc<AtomicU64>,
}

impl Locker {
    /// Creates data and collection locking over their shared coordination
    /// dependencies.
    pub fn new(
        coord: LeafCoordinator,
        router: TreeRouter,
        gates: GateLocker,
        collection_state: CollectionStateResolver,
        tmon: Monitor,
        retry: RetryTiming,
        parallelism: NonZeroUsize,
    ) -> Self {
        let admission = AdmissionLimit::new();
        Locker {
            keys: KeyLocker::new(
                coord,
                router,
                tmon.clone(),
                retry,
                parallelism,
                admission.waits(),
            ),
            collections: CollectionLocker::new(collection_state, parallelism, admission.waits()),
            gates,
            admission,
        }
    }

    /// Returns and resets distributed-locker activity counters.
    pub fn stats_and_reset(&self) -> LockerStats {
        self.keys.stats_and_reset()
    }

    /// Releases recorded entry, membership, directory, and structural-gate
    /// locks held by `id`.
    ///
    /// The caller must establish that these locks can be released safely.
    /// Topology participants require separate structural recovery checks and
    /// are left in place. Returns whether any recorded lock was removed.
    pub(crate) async fn release(
        &self,
        id: &TxId,
        locks: &[TxLock],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let keys_released = self.keys.release(id, locks, requirement).await?;
        let coll_released = self.collections.release(id, locks, requirement).await?;
        let gates_released = self.gates.release(id, locks, requirement).await?;
        Ok(keys_released || coll_released || gates_released)
    }

    /// Waits until the transaction identity `id`, which holds no locks and no
    /// lock admission, can lock the leaves of the keys that `accesses` writes.
    /// Only a transaction that writes a hot leaf waits.
    ///
    /// The leaves come from the cached routes at this call. A lock on a leaf
    /// that a later split or body replay adds needs no lock admission of that
    /// leaf: the identity can already hold locks then, so it must not wait.
    pub(crate) async fn admit_leaves(
        &self,
        id: &TxId,
        accesses: &AccessSet,
    ) -> Result<LeafAdmission, TransError> {
        let leaves = self.keys.written_leaves(accesses).await?;
        Ok(self.admission.admit_leaves(*id, leaves).await)
    }

    /// Waits until the transaction identity `id`, which holds no locks, can
    /// take locks within the admission limit of this database instance. The
    /// identity keeps the lock admission while it is engaged, until its commit
    /// point or its renewal.
    pub(crate) async fn admit(&self, id: &TxId) -> LockAdmission {
        self.admission.admit(*id).await
    }

    /// Admits the transaction identity `id` at once, outside the admission
    /// limit, for a transaction that did not wait for a lock holder yet.
    pub(crate) fn admit_outside_limit(&self, id: &TxId) -> LockAdmission {
        self.admission.admit_outside_limit(*id)
    }

    /// Returns the data-leaf locking interface.
    pub(crate) fn keys(&self) -> &KeyLocker {
        &self.keys
    }

    /// Returns the collection locking interface.
    pub(crate) fn collections(&self) -> &CollectionLocker {
        &self.collections
    }
}

impl KeyLocker {
    /// Acquires the locks of the identity of `admission` while resolving
    /// predicate-lock coverage against the supplied pre-lock requirement
    /// barrier.
    ///
    /// The lock admission must come from the [`Locker`] of this instance. The
    /// caller keeps it while the identity is engaged, until its commit point
    /// or its renewal, so that the admission limit counts the waits of the
    /// identity. Its locks can outlive it: write-back and release need no lock
    /// admission.
    ///
    /// A missing route ends the acquisition only at `scan_requirement`. For a
    /// proven absence, its barrier must follow the body, which learned the
    /// collections of the keys.
    pub(crate) async fn lock_at(
        &self,
        admission: &LockAdmission,
        accesses: &AccessSet,
        serial: bool,
        scan_requirement: Requirement,
    ) -> Result<LockOutcome, TransError> {
        debug_assert!(
            self.waits.issued(admission),
            "the lock admission comes from the locker of this instance"
        );
        let id = admission.id();
        let groups = build_groups(&self.router, accesses, serial, scan_requirement).await?;
        let proofs = match self
            .lock_leaves_at(id, &groups, serial, scan_requirement)
            .await?
        {
            LeafSetOutcome::Locked(proofs) => proofs,
            LeafSetOutcome::Conflict => return Ok(LockOutcome::Conflict),
            LeafSetOutcome::LeafFull { others_locked } => {
                return Ok(LockOutcome::LeafFull { others_locked });
            }
            LeafSetOutcome::InDoubt => return Ok(LockOutcome::InDoubt),
        };
        if !scans_locked(&self.router, accesses, &groups, scan_requirement).await? {
            return Ok(LockOutcome::Conflict);
        }
        Ok(LockOutcome::Locked(LockedTx::from_proofs(groups, proofs)?))
    }

    /// Returns the leaves of the keys that `accesses` writes, from cached
    /// routes.
    async fn written_leaves(&self, accesses: &AccessSet) -> Result<Vec<ObjectPath>, TransError> {
        let keys = accesses
            .final_writes()
            .iter()
            .map(|write| (write.key().clone(), ()))
            .collect::<Vec<_>>();
        // A stale route only changes for which limits the identity waits, so a
        // stale result can only delay work.
        let groups = self
            .router
            .route_keys_checking_leaf(keys, Requirement::ANY)
            .await?;
        Ok(groups.iter().map(|group| group.path().clone()).collect())
    }

    /// Publishes current states and tombstones and releases this
    /// transaction's locks across the leaves it touched. Every CAS is
    /// idempotent; errors are best-effort (a failure leaves the locks to be
    /// reclaimed lazily by the next contender or lease expiry), so this never
    /// fails an already-committed transaction. A live structural holder defers
    /// the affected leaf rather than making post-commit write-back wait.
    /// Cancellation can leave a partial pass, but the committed record remains
    /// authoritative and every landed CAS is safe to repeat.
    ///
    /// `locked` must come from this locker's database instance. Locking and
    /// write-back share cache knowledge, so write-back reads at `ANY`, also on
    /// rerouted leaves. A cached state without the holder shows that the holder
    /// is resolved, and a stale state with the holder loses its CAS. This is
    /// not a recovery interface for another instance's locks, and its result
    /// does not allow GC to delete the transaction record.
    ///
    /// Returns displaced external transaction-record references as GC candidates.
    /// Inline values and tombstones can have direct-commit writers; GC scans discover
    /// any transaction records behind those states.
    pub(crate) async fn write_back(&self, id: &TxId, locked: &LockedTx) -> Vec<TxId> {
        // A cancelled partial pass may lose these hints; GC's paged scan is
        // complete without them.
        let writes = locked.writes();
        let mut operations = Vec::with_capacity(locked.groups.len());
        for group in locked.groups.values() {
            let writes = writes
                .get(group.leaf.collection())
                .cloned()
                .unwrap_or_default();
            operations.push(async move {
                self.write_back_routed(
                    id,
                    &group.path,
                    Arc::new(group.intents.clone()),
                    writes,
                    locked.side,
                )
                .await
            });
        }
        let results = join_all_bounded(operations, self.parallelism).await;
        let mut superseded = results.into_iter().flatten().collect::<Vec<_>>();
        superseded.sort();
        superseded.dedup();
        superseded
    }

    /// Releases `id` from one exact leaf path.
    ///
    /// Read-based completion must satisfy `requirement`. `ANY` is sufficient
    /// when the caller shares the cache knowledge from acquiring these holds.
    pub(crate) async fn release_leaf(
        &self,
        id: &TxId,
        path: &ObjectPath,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let mut operation = ReleaseOperation {
            id: *id,
            path: path.clone(),
            requirement: Requirement::ANY,
        };
        let wait = self.tmon.holder_wait();
        let mut contention = self.retry.contention.backoff();
        let mut contended = 0;
        loop {
            match self.coord.coordinate(operation.clone()).await? {
                ReleaseOutcome::Released(changed) => return Ok(changed),
                ReleaseOutcome::Observed(observed) => {
                    if observed.satisfies(requirement) {
                        return Ok(false);
                    }
                    // A cached no-holder state can predate a recovered hold.
                    // Reuse the caller's bound only if no CAS or observation
                    // already proves completion. Check each returned observation
                    // because a round can absorb this member after its load.
                    if operation.requirement != requirement {
                        operation.requirement = requirement;
                        continue;
                    }
                }
                ReleaseOutcome::Wait(holder) => {
                    wait.final_status(&holder).await?;
                    continue;
                }
                ReleaseOutcome::Contended => {}
            }
            // Failed CASes or repeatedly insufficient observations cannot
            // establish completion. Keep the transaction record for a later cleanup attempt.
            contended += 1;
            if contended == RELEASE_CONTENTION_ROUNDS {
                return Err(TransError::Retry);
            }
            rt::sleep(contention.next_delay()).await;
        }
    }

    /// Releases recorded entry and membership locks without changing committed values.
    /// A missing tree or leaf holds none of the locks.
    async fn release(
        &self,
        id: &TxId,
        locks: &[TxLock],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let mut by_collection = BTreeMap::new();
        let mut leaf_paths = BTreeSet::new();
        for lock in locks {
            match lock {
                TxLock::Key { key, .. } => {
                    by_collection
                        .entry(key.collection().clone())
                        .or_insert_with(Vec::new)
                        .push((key.clone(), ()));
                }
                TxLock::Membership { leaf, .. } => {
                    leaf_paths.insert(leaf.object_path());
                }
                TxLock::Directory { .. }
                | TxLock::TopologyParticipant { .. }
                | TxLock::StructuralGate { .. } => {}
            }
        }
        for items in by_collection.into_values() {
            // Cached indexes are routing hints. Right links and the bounded
            // leaf read correct stale split placement; splits resolve holds
            // before moving entries.
            // Proof for a missing route or leaf: publication and lifecycle
            // (created before seen, nodes outlive links). Reclamation removes
            // every holder with the nodes. GC releases locks only after commit
            // or acknowledged abort, so the identity cannot acquire a lock
            // later under a missing prepared root.
            match self
                .router
                .route_keys_checking_leaf(items, requirement)
                .await
            {
                Ok(groups) => {
                    leaf_paths.extend(groups.into_iter().map(|group| group.path().clone()));
                }
                Err(StorageError::NotFound | StorageError::StaleCollection) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let results = map_all_bounded(leaf_paths, self.parallelism, |path| async move {
            self.release_leaf(id, &path, requirement).await
        })
        .await;
        let mut changed = false;
        for result in results {
            match result {
                Ok(released) => changed |= released,
                // A missing leaf, as a missing route above.
                Err(TransError::Storage(
                    StorageError::NotFound | StorageError::StaleCollection,
                )) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(changed)
    }

    fn new(
        coord: LeafCoordinator,
        router: TreeRouter,
        tmon: Monitor,
        retry: RetryTiming,
        parallelism: NonZeroUsize,
        waits: WaitReporter,
    ) -> Self {
        Self {
            coord,
            router,
            tmon,
            retry,
            parallelism,
            waits,
            calls: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Returns and resets distributed-locker activity counters.
    fn stats_and_reset(&self) -> LockerStats {
        LockerStats {
            calls: self.calls.swap(0, Ordering::Relaxed),
        }
    }

    async fn lock_leaves_at(
        &self,
        id: &TxId,
        groups: &BTreeMap<ObjectPath, RoutedLockGroup>,
        serial: bool,
        requirement: Requirement,
    ) -> Result<LeafSetOutcome, TransError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        // The first lock for this transaction starts the background refresh so a
        // long-lived holder's pending record is written lazily, keeping its
        // lease alive (the transaction record is otherwise written only at commit).
        if !groups.is_empty() {
            self.tmon.add_tx_locks(id, planned_locks(groups));
            self.tmon.start_refresh_tx(id);
        }

        let mut proofs = BTreeMap::new();
        if serial {
            // Ascending leaf-path order is the global lock order: the BTreeMap
            // already iterates sorted by leaf path.
            for group in groups.values() {
                match self.lock_leaf(id, group, requirement).await? {
                    LeafOutcome::Locked(proof) => {
                        proofs.insert(group.path.clone(), proof);
                    }
                    LeafOutcome::Conflict => return Ok(LeafSetOutcome::Conflict),
                    LeafOutcome::LeafFull => {
                        return Ok(LeafSetOutcome::LeafFull {
                            others_locked: !proofs.is_empty(),
                        });
                    }
                    LeafOutcome::InDoubt => return Ok(LeafSetOutcome::InDoubt),
                }
            }
        } else {
            let mut operations = Vec::with_capacity(groups.len());
            for group in groups.values() {
                operations.push(self.lock_leaf(id, group, requirement));
            }
            let outcomes = join_all_bounded(operations, self.parallelism).await;
            // A lock CAS that can still land decides the outcome before any
            // conflict, so that the owner learns it.
            if outcomes
                .iter()
                .any(|outcome| matches!(outcome, Ok(LeafOutcome::InDoubt)))
            {
                return Ok(LeafSetOutcome::InDoubt);
            }
            let others_locked = outcomes
                .iter()
                .any(|outcome| !matches!(outcome, Ok(LeafOutcome::LeafFull)));
            for (group, outcome) in groups.values().zip(outcomes) {
                match outcome? {
                    LeafOutcome::Locked(proof) => {
                        proofs.insert(group.path.clone(), proof);
                    }
                    LeafOutcome::Conflict => return Ok(LeafSetOutcome::Conflict),
                    LeafOutcome::LeafFull => {
                        return Ok(LeafSetOutcome::LeafFull { others_locked });
                    }
                    LeafOutcome::InDoubt => unreachable!("checked before"),
                }
            }
        }
        Ok(LeafSetOutcome::Locked(proofs))
    }

    /// Publishes a group and re-descends when a split moved any of its keys.
    async fn write_back_routed(
        &self,
        id: &TxId,
        path: &ObjectPath,
        intents: Arc<Vec<KeyIntent>>,
        writes: CollectionWrites,
        side: KnownSide,
    ) -> Vec<TxId> {
        let mut pending = VecDeque::from([(path.clone(), intents)]);
        let mut superseded = Vec::new();
        while let Some((path, intents)) = pending.pop_front() {
            let outcome = match self
                .write_back_leaf(id, &path, intents.clone(), writes.clone(), side)
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    tracing::warn!(
                        target: "glassdb::write_back",
                        tx_id = %id,
                        path = %path,
                        error = %error,
                        "committed leaf write-back failed"
                    );
                    continue;
                }
            };
            match outcome {
                WriteBackOutcome::Released(mut ids) => superseded.append(&mut ids),
                WriteBackOutcome::Reroute => {
                    let items: Vec<(LogicalKey, KeyIntent)> = intents
                        .iter()
                        .cloned()
                        .map(|intent| (intent.key.clone(), intent))
                        .collect();
                    // Splits publish committed holders before moving entries,
                    // so a rerouted leaf has no inherited hold to overlook.
                    let groups = match self
                        .router
                        .route_keys_checking_leaf(items, Requirement::ANY)
                        .await
                    {
                        Ok(groups) => groups,
                        // Proof for a missing route: publication and
                        // lifecycle (nodes outlive links). The collection was
                        // reclaimed, so no leaf is left to write back. Other
                        // errors are best effort, as for `write_back`.
                        Err(error) => {
                            tracing::warn!(
                                target: "glassdb::write_back",
                                tx_id = %id,
                                path = %path,
                                error = %error,
                                "committed leaf write-back rerouting failed"
                            );
                            continue;
                        }
                    };
                    pending.extend(groups.into_iter().map(|group| {
                        let path = group.path().clone();
                        let intents = group.keys.into_iter().map(|(_, intent)| intent).collect();
                        (path, Arc::new(intents))
                    }));
                }
                // A gate on one routed leaf does not prevent independent leaves
                // from completing their best-effort cleanup in this pass.
                WriteBackOutcome::Deferred => tracing::warn!(
                    target: "glassdb::write_back",
                    tx_id = %id,
                    path = %path,
                    "committed leaf write-back was deferred"
                ),
            }
        }
        superseded
    }

    /// Coordinates this transaction's write-back on one routed leaf.
    async fn write_back_leaf(
        &self,
        id: &TxId,
        path: &ObjectPath,
        intents: Arc<Vec<KeyIntent>>,
        writes: CollectionWrites,
        side: KnownSide,
    ) -> Result<WriteBackOutcome, TransError> {
        let operation = WriteBackOperation {
            id: *id,
            path: path.clone(),
            intents,
            writes,
            side,
        };
        self.coord.coordinate(operation).await
    }

    /// Installs this transaction's locks on every key it touches in one leaf,
    /// through the shared [`LeafCoordinator`] (ADR-025/028): the submission
    /// merges with other transactions contending the same leaf whenever they
    /// do not exclusively conflict, so one owner-driven load + CAS serves the
    /// whole batch.
    async fn lock_leaf(
        &self,
        id: &TxId,
        group: &RoutedLockGroup,
        requirement: Requirement,
    ) -> Result<LeafOutcome, TransError> {
        let intents = Arc::new(group.intents.clone());
        // Paces the hold-and-wait re-poll. It advances across successive blind
        // polls of a holder that will not budge, and resets whenever a holder
        // finalizes — real progress. The leaf waits for a lock holder from the
        // first wait until it is locked: a wait for the next holder after a
        // poll is the same wait.
        let waits = self.waits.on_leaf(&group.path);
        let wait = self.tmon.holder_wait().of(id).reporting(&waits);
        loop {
            let operation = AcquireOperation {
                id: *id,
                path: group.path.clone(),
                intents: intents.clone(),
                membership: group.membership,
                requirement,
            };
            // A leaf object is absent only when its collection was
            // durably dropped: identities are never reused, so the handle this
            // acquire addresses is stale rather than the object merely missing.
            let coordinated = self
                .coord
                .coordinate(operation)
                .await
                .map_err(|error| error.classify_collection_absence(group.leaf.collection()));
            match coordinated? {
                AcquireOutcome::Locked(proof) => return Ok(LeafOutcome::Locked(proof)),
                // Hold-and-wait (ADR-024): if the coordinated acquire reports
                // [`AcquireOutcome::Wait`] — a key is held by a live holder this
                // transaction cannot wound — it **waits** for that holder to
                // finalize (keeping every lock already acquired on other
                // nodes) then re-submits. The wait is *not* charged to the
                // bounded CAS-contention budget; the algo-level deadlock
                // timeout bounds the total wait and escalates to the
                // cannot-deadlock serial order.
                AcquireOutcome::Wait(holder) => {
                    let _phase = probe::time!("lock.holder_wait");
                    let status = wait.pending(&holder).await?;
                    tracing::debug!(
                        target: "glassdb::lock",
                        tx = %id,
                        %holder,
                        path = %group.path,
                        ?status,
                        "waited for holder"
                    );
                }
                AcquireOutcome::LeafFull => return Ok(LeafOutcome::LeafFull),
                AcquireOutcome::Conflict => return Ok(LeafOutcome::Conflict),
                AcquireOutcome::InDoubt => return Ok(LeafOutcome::InDoubt),
            }
        }
    }
}

#[cfg(test)]
mod tests;
