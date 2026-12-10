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
    Requirement, StorageError, TreeRouter,
};

use crate::access::{AccessSet, WriteOp};
use crate::collection_coordination::{CollectionLocker, CollectionStateResolver};
use crate::error::TransError;
use crate::leaf_coord::{
    CoordinatedOutcome, CoordinationEvidence, LeafCoordinator, LeafOperation, MemberOutcome,
    MemberPolicy, ResolveCtx, StageAdmission, StageDraft, StagedLeaf, Step,
};
use crate::monitor::Monitor;
use crate::node_locking::{GateLocker, MembershipAccess, NodeLockReconciler, leaf_collection};
use crate::retry_timing::RetryTiming;
use crate::wound_wait::{Reclaim, try_reclaim};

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
}

impl LockedTx {
    /// Returns the writes of all groups, by collection.
    fn writes(&self) -> BTreeMap<CollectionAddress, CollectionWrites> {
        let mut writes: BTreeMap<CollectionAddress, BTreeMap<Vec<u8>, Desired>> = BTreeMap::new();
        for group in self.groups.values() {
            for intent in &group.intents {
                if intent.desired != Desired::Read {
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
        Ok(Self { groups: locked })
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
    // Lock the current cover, not the body's earlier cover. If a split moved
    // the range before locking, validation reconciles the logical page while
    // the new leaves are protected.
    for scan in accesses.range_scans() {
        if scan.range().is_empty() {
            continue;
        }
        for leaf in router
            .leaves_through(
                scan.collection(),
                &scan.range().start,
                scan.frontier(),
                scan_requirement,
            )
            .await
            .map_err(|error| error.classify_collection_absence(scan.collection()))?
        {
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
        // Read locks change no key, so a leaf freeze lets them land
        // (ADR-122).
        let changes_keys = !self.reorderable() || self.membership == LockType::Write;
        if changes_keys && let Some(holder) = reconciler.admit_key_change(draft.locks_mut()).await?
        {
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
            | MemberOutcome::Moved
            | MemberOutcome::Replay => Ok(AcquireOutcome::Conflict),
        }
    }
}

/// The lock type recorded for a leaf hold: its strongest intention, so the
/// diagnostic snapshot distinguishes read-only from write holders.
fn key_lock_type(intents: &[KeyIntent]) -> LockType {
    if intents.iter().any(|i| !matches!(i.desired, Desired::Read)) {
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
}

#[async_trait]
impl MemberPolicy for WriteBackOperation {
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
                outcome: MemberOutcome::Conflict,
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
        for holder in &pending {
            match try_reclaim(ctx.tmon, id, holder).await? {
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
/// knows. A holder in `removed` left an entry of the stage, so the stage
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
    /// adding a user key, or this instance knows the transaction as final.
    /// The caller retains landed same-identity holds and retries the complete
    /// access set. Sustained parallel contention requests
    /// owner-level renewal before sorted serial acquisition.
    Conflict,
    /// A stage that adds leaf entries does not fit the leaf now. The caller
    /// retains other leaf holds, backs off without serial escalation, and
    /// retries after the background split has had an opportunity to run.
    LeafFull,
    /// A lock CAS can still land, because the round ended before a later CAS
    /// fenced it. The owner operation must stay unresolved, so that the
    /// identity is pinned and GC keeps its record (ADR-105).
    InDoubt,
}

/// Outcome of acquiring locks across all touched leaves.
enum LeafSetOutcome {
    Locked(BTreeMap<ObjectPath, LeafHoldProof>),
    Conflict,
    LeafFull,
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
/// (ADR-117).
#[derive(Clone)]
pub struct Locker {
    keys: KeyLocker,
    collections: CollectionLocker,
    gates: GateLocker,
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
        Locker {
            keys: KeyLocker::new(coord, router, tmon.clone(), retry, parallelism),
            collections: CollectionLocker::new(collection_state, parallelism),
            gates,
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
    /// Acquires a transaction's locks while resolving predicate-lock coverage
    /// against the supplied pre-lock requirement barrier.
    ///
    /// A missing route ends the acquisition only at `scan_requirement`. For a
    /// proven absence, its barrier must follow the body, which learned the
    /// collections of the keys.
    pub(crate) async fn lock_at(
        &self,
        id: &TxId,
        accesses: &AccessSet,
        serial: bool,
        scan_requirement: Requirement,
    ) -> Result<LockOutcome, TransError> {
        let groups = build_groups(&self.router, accesses, scan_requirement).await?;
        let proofs = match self
            .lock_leaves_at(id, &groups, serial, scan_requirement)
            .await?
        {
            LeafSetOutcome::Locked(proofs) => proofs,
            LeafSetOutcome::Conflict => return Ok(LockOutcome::Conflict),
            LeafSetOutcome::LeafFull => return Ok(LockOutcome::LeafFull),
            LeafSetOutcome::InDoubt => return Ok(LockOutcome::InDoubt),
        };
        Ok(LockOutcome::Locked(LockedTx::from_proofs(groups, proofs)?))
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
                self.write_back_routed(id, &group.path, Arc::new(group.intents.clone()), writes)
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
                | TxLock::StructuralGate { .. }
                | TxLock::BackupFreeze { .. }
                | TxLock::LeafFreezes { .. } => {}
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
    ) -> Self {
        Self {
            coord,
            router,
            tmon,
            retry,
            parallelism,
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
                    LeafOutcome::LeafFull => return Ok(LeafSetOutcome::LeafFull),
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
            for (group, outcome) in groups.values().zip(outcomes) {
                match outcome? {
                    LeafOutcome::Locked(proof) => {
                        proofs.insert(group.path.clone(), proof);
                    }
                    LeafOutcome::Conflict => return Ok(LeafSetOutcome::Conflict),
                    LeafOutcome::LeafFull => return Ok(LeafSetOutcome::LeafFull),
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
    ) -> Vec<TxId> {
        let mut pending = VecDeque::from([(path.clone(), intents)]);
        let mut superseded = Vec::new();
        while let Some((path, intents)) = pending.pop_front() {
            let outcome = match self
                .write_back_leaf(id, &path, intents.clone(), writes.clone())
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
    ) -> Result<WriteBackOutcome, TransError> {
        let operation = WriteBackOperation {
            id: *id,
            path: path.clone(),
            intents,
            writes,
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
        // finalizes — real progress.
        let wait = self.tmon.holder_wait();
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
                    let status = wait.final_status(&holder).await?;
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
mod tests {
    use super::*;
    use crate::collection_coordination::CollectionStateResolver;
    use crate::engine::{AssemblyFixture, EngineConfig};
    use crate::key_state_resolver::KeyStateResolver;
    use crate::leaf_coord::{CoordinatorConfig, NoStructuralHints};
    use crate::monitor::{ProtocolTiming, TxFinalStatus};
    use crate::parallelism::Parallelism;
    use futures::future::poll_fn;
    use glassdb_backend::middleware::{
        BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend,
    };
    use glassdb_backend::{Backend, memory::MemoryBackend};
    use glassdb_concurr::RetrySchedule;
    use glassdb_data::{CollectionAddress, CollectionId, CollectionName, DbPrefix, ObjectPath};
    use glassdb_storage::{
        CollectionRecord, LeafBody, LeafEntry, Node, NodeSizePolicy, NodeStore, Timeline,
        TreeRouter,
    };
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Poll;
    use std::time::Duration;
    use tokio::sync::Notify;

    struct TlCtx {
        nodes: NodeStore,
        timeline: Timeline,
        monitor: Monitor,
        coord: LeafCoordinator,
        _foundation: AssemblyFixture,
    }

    async fn new_test_locker(b: Arc<dyn Backend>) -> (Locker, TlCtx) {
        new_test_locker_with_policy(b, NodeSizePolicy::default()).await
    }

    async fn new_test_locker_with_policy(
        b: Arc<dyn Backend>,
        policy: NodeSizePolicy,
    ) -> (Locker, TlCtx) {
        new_test_locker_with_parallelism(b, policy, NonZeroUsize::MIN).await
    }

    async fn new_test_locker_with_parallelism(
        b: Arc<dyn Backend>,
        policy: NodeSizePolicy,
        parallelism: NonZeroUsize,
    ) -> (Locker, TlCtx) {
        new_test_locker_with_window(
            b,
            policy,
            parallelism,
            crate::leaf_coord::DEFAULT_BATCHING_WINDOW,
        )
        .await
    }

    async fn new_test_locker_with_window(
        b: Arc<dyn Backend>,
        policy: NodeSizePolicy,
        parallelism: NonZeroUsize,
        batching_window: Duration,
    ) -> (Locker, TlCtx) {
        let mut config = EngineConfig::default();
        config.set_cache_size(1 << 20);
        config.set_protocol_timing(ProtocolTiming::simulation());
        config.set_parallelism(Parallelism {
            transaction_leaf: parallelism,
            ..Parallelism::default()
        });
        let foundation = AssemblyFixture::new(b, DbPrefix::try_from("test").unwrap(), &config);
        let timeline = foundation.timeline.clone();
        let tx_records = foundation.tx_records.clone();
        let mon = foundation.monitor.clone();
        let records = foundation.records.clone();
        let nodes = foundation.nodes.clone();
        assert!(
            records
                .create_record(&collection(), &CollectionRecord::new())
                .await
                .unwrap()
        );
        assert!(
            nodes
                .create_root(&collection(), &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        let key_state = KeyStateResolver::new(mon.clone());
        let router = TreeRouter::new(nodes.clone(), parallelism);
        let coord = LeafCoordinator::with_hinter(
            nodes.clone(),
            foundation.yield_requests.clone(),
            key_state,
            mon.clone(),
            CoordinatorConfig {
                batching_window,
                node_size_policy: policy,
                ..CoordinatorConfig::default()
            },
            Arc::new(NoStructuralHints),
        );
        let gates = GateLocker::new(
            nodes.clone(),
            coord.clone(),
            KeyStateResolver::new(mon.clone()),
            mon.clone(),
        );
        let locker = Locker::new(
            coord.clone(),
            router,
            gates,
            CollectionStateResolver::new(
                records,
                tx_records,
                timeline.clone(),
                mon.clone(),
                RetrySchedule::default(),
            ),
            mon.clone(),
            RetryTiming::default(),
            parallelism,
        );
        (
            locker,
            TlCtx {
                nodes,
                timeline,
                monitor: mon,
                coord,
                _foundation: foundation,
            },
        )
    }

    async fn init_tl_test() -> (Locker, TlCtx) {
        new_test_locker(Arc::new(MemoryBackend::new())).await
    }

    // Builds a deterministic, valid transaction identity. A smaller `order` yields an
    // older (higher-priority) transaction under the wound-wait rule.
    fn mk_tid(order: u64, name: &str) -> TxId {
        TxId::with_priority(order * 1_000_000_000, name.as_bytes())
    }

    fn collection() -> CollectionAddress {
        CollectionAddress::root("test")
    }

    fn root_path() -> ObjectPath {
        ObjectPath::TreeRoot {
            collection: collection(),
        }
    }

    fn logical_key(key: &[u8]) -> LogicalKey {
        LogicalKey::new(collection(), key)
    }

    fn read_intent(key: &[u8]) -> KeyIntent {
        KeyIntent {
            raw_key: key.to_vec(),
            key: logical_key(key),
            desired: Desired::Read,
        }
    }

    // The writes of one group, as `LockedTx::writes` builds them for its
    // collection.
    fn writes_of(intents: &[KeyIntent]) -> CollectionWrites {
        Arc::new(
            intents
                .iter()
                .filter(|intent| intent.desired != Desired::Read)
                .map(|intent| (intent.raw_key.clone(), intent.desired))
                .collect(),
        )
    }

    fn put_intent(key: &[u8]) -> KeyIntent {
        KeyIntent {
            raw_key: key.to_vec(),
            key: logical_key(key),
            desired: Desired::Put,
        }
    }

    #[test]
    fn exhausted_write_back_requires_rerouting() {
        let policy = WriteBackOperation {
            id: mk_tid(1, "writer"),
            path: root_path(),
            intents: Arc::new(vec![put_intent(b"key")]),
            writes: Arc::default(),
        };

        assert!(matches!(
            policy.exhausted_outcome(false),
            MemberOutcome::Reroute
        ));
        assert!(matches!(
            policy.exhausted_outcome(true),
            MemberOutcome::Reroute
        ));
    }

    // Routes an intent to the collection's single leaf `_r` (ADR-031: with split
    // deferred, every key coordinates on the root leaf). The `key` is carried by
    // the intent itself, so it is only used for readability at call sites.
    fn group_of(_key: &[u8], intent: KeyIntent) -> BTreeMap<ObjectPath, RoutedLockGroup> {
        group_of_intents(vec![intent])
    }

    // Several intents held by one transaction on that same leaf.
    fn group_of_intents(intents: Vec<KeyIntent>) -> BTreeMap<ObjectPath, RoutedLockGroup> {
        let path = root_path();
        let mut g = BTreeMap::new();
        g.insert(
            path.clone(),
            RoutedLockGroup {
                path,
                leaf: LeafRef::root(collection()),
                intents,
                membership: LockType::None,
            },
        );
        g
    }

    async fn entry_of(ctx: &TlCtx, key: &[u8]) -> Option<LeafEntry> {
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        loaded.entries().lookup(key).cloned()
    }

    async fn replace_root(ctx: &TlCtx, root: &Node) {
        let (_, observed) = ctx
            .nodes
            .load_root(
                &collection(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(
            ctx.nodes
                .store_root(&collection(), root, &observed)
                .await
                .unwrap()
        );
    }

    // Acquires leaf locks with parallel acquisition, asserting success.
    async fn lock_ok(
        locker: &Locker,
        id: &TxId,
        groups: &BTreeMap<ObjectPath, RoutedLockGroup>,
    ) -> BTreeMap<ObjectPath, LeafHoldProof> {
        lock_ok_at(locker, id, groups, Requirement::ANY).await
    }

    // Acquires leaf locks against an explicit pre-lock requirement.
    async fn lock_ok_at(
        locker: &Locker,
        id: &TxId,
        groups: &BTreeMap<ObjectPath, RoutedLockGroup>,
        requirement: Requirement,
    ) -> BTreeMap<ObjectPath, LeafHoldProof> {
        match locker
            .keys()
            .lock_leaves_at(id, groups, false, requirement)
            .await
            .unwrap()
        {
            LeafSetOutcome::Locked(proofs) => proofs,
            LeafSetOutcome::Conflict => panic!("expected lock acquisition to succeed"),
            LeafSetOutcome::LeafFull => panic!("expected leaf to have capacity"),
            LeafSetOutcome::InDoubt => panic!("expected no lock CAS in doubt"),
        }
    }

    #[tokio::test]
    async fn lock_write_creates_entry() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);

        let groups = group_of(key, put_intent(key));
        lock_ok(&locker, &tx, &groups).await;

        // A create installs the key lock and membership-W while proving the
        // structural gate open in the same leaf CAS.
        let e = entry_of(&ctx, key).await.expect("entry installed");
        assert_eq!(e.lock_type(), LockType::Create);
        assert_eq!(e.lock_holders(), std::slice::from_ref(&tx));
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(loaded.node().locks().structural_gate().holders().is_empty());
        assert_eq!(
            loaded.node().locks().membership().lock_type(),
            LockType::Write
        );
        assert!(loaded.node().locks().membership().contains(&tx));
        assert_eq!(loaded.node().locks().membership_generation(), 1);
    }

    #[tokio::test]
    async fn complete_retained_hold_needs_no_second_cas() {
        let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);
        let path = root_path().to_string();
        let one_key = group_of_intents(vec![put_intent(b"apple")]);

        log.lock().unwrap().clear();
        let proofs = lock_ok(&locker, &tx, &one_key).await;
        assert!(matches!(
            proofs[&root_path()],
            LeafHoldProof {
                evidence: CoordinationEvidence::Installed(_),
                ..
            }
        ));
        assert_eq!(count_stores(&log, &path), 1);

        log.lock().unwrap().clear();
        let proofs = lock_ok(&locker, &tx, &one_key).await;
        assert!(matches!(
            proofs[&root_path()],
            LeafHoldProof {
                evidence: CoordinationEvidence::Observed(_),
                ..
            }
        ));
        assert_eq!(count_stores(&log, &path), 0);

        let two_keys = group_of_intents(vec![put_intent(b"apple"), put_intent(b"mango")]);
        log.lock().unwrap().clear();
        let proofs = lock_ok(&locker, &tx, &two_keys).await;
        assert!(matches!(
            proofs[&root_path()],
            LeafHoldProof {
                evidence: CoordinationEvidence::Installed(_),
                ..
            }
        ));
        assert_eq!(count_stores(&log, &path), 1);
    }

    #[tokio::test]
    async fn bounded_acquisition_checks_only_a_retained_hold() {
        let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);
        let groups = group_of_intents(vec![put_intent(b"apple")]);
        let leaf_calls = || {
            log.lock()
                .unwrap()
                .iter()
                .filter(|op| op.path == root_path().to_string())
                .map(|op| op.op)
                .collect::<Vec<_>>()
        };

        let installed_at = ctx.timeline.currentness_barrier();
        log.lock().unwrap().clear();
        let installed = lock_ok_at(&locker, &tx, &groups, Requirement::after(installed_at)).await;
        assert_eq!(leaf_calls(), ["write_if"]);
        let proof = &installed[&root_path()];
        assert!(matches!(
            proof,
            LeafHoldProof {
                evidence: CoordinationEvidence::Installed(_),
                ..
            }
        ));
        let CoordinationEvidence::Installed(receipt) = &proof.evidence else {
            panic!("first acquisition must install its locks");
        };
        assert!(receipt.installed().is_current_after(installed_at));

        let observed_at = ctx.timeline.currentness_barrier();
        log.lock().unwrap().clear();
        let observed = lock_ok_at(&locker, &tx, &groups, Requirement::after(observed_at)).await;
        assert_eq!(leaf_calls(), ["read_if_modified"]);
        let proof = &observed[&root_path()];
        assert!(matches!(
            proof,
            LeafHoldProof {
                evidence: CoordinationEvidence::Observed(_),
                ..
            }
        ));
        let CoordinationEvidence::Observed(observation) = &proof.evidence else {
            panic!("repeated acquisition must retain its read observation");
        };
        assert!(observation.is_current_after(observed_at));
    }

    // Under contention, most wounds are blind, because a short transaction
    // writes no pending record. A lock CAS fences the decision to drop such a
    // holder, so a writer whose cached leaf is current takes the lock with one
    // CAS and no reload (ADR-104).
    #[tokio::test]
    async fn a_writer_drops_a_blind_wounded_holder_without_a_reload() {
        use glassdb_storage::transaction::{TxRecord, TxRecordStore};
        let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let recorder = Arc::new(RecordingBackend::new(memory.clone()));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        let holder = mk_tid(1, "holder");
        let mut held = LeafEntry::new(b"apple");
        held.replace_write_lock(holder);
        install_entries(&ctx, [held]).await;
        TxRecordStore::new(
            glassdb_storage::CachedStore::new(memory, 1 << 20, Timeline::new(), None),
            DbPrefix::try_from("test").unwrap(),
        )
        .set(&TxRecord::new(holder, TxCommitStatus::BlindWounded))
        .await
        .unwrap();

        let tx = mk_tid(2, "tx");
        ctx.monitor.begin_tx(&tx);
        log.lock().unwrap().clear();
        lock_ok_at(
            &locker,
            &tx,
            &group_of_intents(vec![put_intent(b"apple")]),
            Requirement::ANY,
        )
        .await;

        let calls = log
            .lock()
            .unwrap()
            .iter()
            .filter(|op| op.path == root_path().to_string())
            .map(|op| op.op)
            .collect::<Vec<_>>();
        assert_eq!(calls, ["write_if"]);
    }

    #[tokio::test]
    async fn bounded_acquisition_retries_a_stale_cached_leaf() {
        let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let recorder = Arc::new(RecordingBackend::new(memory.clone()));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        let peer = NodeStore::new(
            glassdb_storage::CachedStore::new(memory, 1 << 20, Timeline::new(), None),
            NonZeroUsize::MIN,
        );
        let current = glassdb_storage::CurrentState::Inline {
            writer: mk_tid(1, "peer"),
            value: Arc::from(b"peer-value".as_slice()),
        };
        let mut edit = peer
            .load_leaf(&root_path(), Requirement::ANY)
            .await
            .unwrap()
            .into_edit();
        edit.set_entries(LeafBody::from_entries([
            LeafEntry::new(b"apple").with_current(current.clone())
        ]));
        let mut locks = edit.locks().clone();
        locks.advance_membership_generation();
        edit.set_locks(locks);
        assert!(peer.commit_leaf(edit).await.unwrap().is_applied());

        let tx = mk_tid(2, "tx");
        ctx.monitor.begin_tx(&tx);
        let barrier = ctx.timeline.currentness_barrier();
        log.lock().unwrap().clear();
        let proofs = lock_ok_at(
            &locker,
            &tx,
            &group_of_intents(vec![put_intent(b"apple")]),
            Requirement::after(barrier),
        )
        .await;

        let calls = log
            .lock()
            .unwrap()
            .iter()
            .filter(|op| op.path == root_path().to_string())
            .map(|op| op.op)
            .collect::<Vec<_>>();
        assert_eq!(calls, ["write_if", "read", "write_if"]);
        let CoordinationEvidence::Installed(receipt) = &proofs[&root_path()].evidence else {
            panic!("acquisition must install its locks after the conflict");
        };
        assert!(receipt.installed().is_current_after(barrier));
        let node = receipt.installed().value().unwrap();
        let entry = node.as_leaf().unwrap().lookup(b"apple").unwrap();
        assert_eq!(entry.current, current);
        assert_eq!(entry.lock_type(), LockType::Write);
        assert_eq!(entry.lock_holders(), std::slice::from_ref(&tx));
        assert_eq!(node.locks().membership_generation(), 1);
        assert!(!node.locks().membership().contains(&tx));
    }

    #[tokio::test]
    async fn stable_mutation_does_not_resolve_unrelated_entry_holders() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let recorder = Arc::new(RecordingBackend::new(backend));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        let unrelated = mk_tid(1, "unrelated");
        let tx = mk_tid(2, "tx");
        let mut other = LeafEntry::new(b"other");
        other.replace_write_lock(unrelated);
        let root = Node::leaf(LeafBody::from_entries([other]));
        replace_root(&ctx, &root).await;
        log.lock().unwrap().clear();
        ctx.monitor.begin_tx(&tx);

        lock_ok(&locker, &tx, &group_of(b"target", put_intent(b"target"))).await;

        let unrelated_path = ObjectPath::Transaction {
            db_prefix: DbPrefix::try_from("test").unwrap(),
            id: unrelated,
        }
        .to_string();
        assert!(
            log.lock()
                .unwrap()
                .iter()
                .all(|op| op.path != unrelated_path),
            "a disjoint mutation must not inspect an unrelated holder"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn mutation_waits_for_a_live_structural_gate() {
        let (locker, ctx) = init_tl_test().await;
        let gate = mk_tid(1, "gate");
        let tx = mk_tid(2, "tx");
        ctx.monitor.begin_tx(&gate);
        ctx.monitor.begin_tx(&tx);
        let mut node = Node::leaf(LeafBody::new());
        node.locks_mut().set_structural_gate(gate);
        replace_root(&ctx, &node).await;

        let waiting_locker = locker.clone();
        let waiting_tx = tx;
        let waiting = tokio::spawn(async move {
            waiting_locker
                .keys()
                .lock_leaves_at(
                    &waiting_tx,
                    &group_of(b"target", put_intent(b"target")),
                    false,
                    Requirement::ANY,
                )
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());

        ctx.monitor
            .commit_tx(glassdb_storage::transaction::TxRecord::new(
                gate,
                TxCommitStatus::Committed,
            ))
            .await
            .unwrap();
        assert!(matches!(
            waiting.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(loaded.node().locks().structural_gate().holders().is_empty());
        assert_eq!(
            loaded.entries().lookup(b"target").unwrap().lock_holders(),
            std::slice::from_ref(&tx)
        );
    }

    #[tokio::test]
    async fn create_at_content_cap_reports_leaf_full_without_staging() {
        let writer = mk_tid(0, "seed");
        let tx = mk_tid(1, "tx");
        // Two existing entries, so that a split can make room for the create.
        let existing = [b"a", b"m"]
            .map(|key| LeafEntry::new(key).with_current(CurrentState::External { writer }));
        let mut created = LeafEntry::new(b"z");
        created.replace_create_lock(tx);
        let [first, second] = existing;
        let mut node = Node::leaf(LeafBody::from_entries([first, second, created]));
        node.locks_mut().add_membership_writer(tx);
        let content_limit = node.content_encoded_len() - 1;
        let node_max_bytes = node.encoded_len() + 64;
        let policy = NodeSizePolicy::builder()
            .node_max_bytes(node_max_bytes)
            .split_headroom_bytes(node_max_bytes - content_limit)
            .build()
            .unwrap();

        let (locker, ctx) =
            new_test_locker_with_policy(Arc::new(MemoryBackend::new()), policy).await;
        seed_committed(&ctx, b"a", b"old").await;
        seed_committed(&ctx, b"m", b"old").await;
        ctx.monitor.begin_tx(&tx);

        let outcome = locker
            .keys()
            .lock_leaves_at(
                &tx,
                &group_of(b"z", put_intent(b"z")),
                false,
                Requirement::ANY,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, LeafSetOutcome::LeafFull));
        assert!(entry_of(&ctx, b"z").await.is_none());
        // A CAS of a failed pass can still land, so the identity records the
        // lock before the pass (ADR-095).
        assert_eq!(
            ctx.monitor.add_tx_locks(&tx, []),
            vec![TxLock::Key {
                key: logical_key(b"z"),
                typ: LockType::Write,
            }]
        );
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(loaded.node().locks().structural_gate().holders().is_empty());
        assert!(!loaded.node().locks().membership().contains(&tx));
    }

    #[tokio::test]
    async fn overwrite_does_not_take_membership_lock() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);

        lock_ok(&locker, &tx, &group_of(key, put_intent(key))).await;
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(loaded.node().locks().structural_gate().holders().is_empty());
        assert!(loaded.node().locks().membership().holders().is_empty());
        assert_eq!(loaded.node().locks().membership_generation(), 0);
    }

    #[tokio::test]
    async fn scan_membership_reader_does_not_bump_membership_generation() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;
        let tx = mk_tid(1, "scan");
        ctx.monitor.begin_tx(&tx);

        let mut groups = group_of(key, put_intent(key));
        groups.get_mut(&root_path()).unwrap().membership = LockType::Read;
        lock_ok(&locker, &tx, &groups).await;

        let path = root_path();
        let loaded = ctx
            .nodes
            .load_leaf(
                &path,
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(
            loaded.node().locks().membership().lock_type(),
            LockType::Read
        );
        assert!(loaded.node().locks().membership().contains(&tx));
        assert_eq!(loaded.node().locks().membership_generation(), 0);

        locker
            .keys()
            .release_leaf(&tx, &path, Requirement::ANY)
            .await
            .unwrap();
        let loaded = ctx
            .nodes
            .load_leaf(
                &path,
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(loaded.node().locks().membership().holders().is_empty());
        assert_eq!(loaded.node().locks().membership_generation(), 0);
    }

    // A lock CAS that can still land when its round ends must reach the owner
    // as in doubt, not as a conflict, so that the owner keeps the identity
    // pinned (ADR-105). The round ends this way when each CAS and each fence
    // stays in doubt, or when a load fails after an in-doubt CAS.
    #[tokio::test(start_paused = true)]
    async fn a_lock_cas_that_can_still_land_reports_in_doubt() {
        for failing_reads in [false, true] {
            let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
            let (locker, ctx) = new_test_locker(backend.clone()).await;
            let key = b"key";
            seed_committed(&ctx, key, b"old").await;
            let tx = mk_tid(1, "holder");
            ctx.monitor.begin_tx(&tx);
            let leaf_path = root_path().to_string();
            backend.set_before(move |op| {
                let fail = match op {
                    BackendOp::WriteIf { path, .. } => *path == leaf_path,
                    BackendOp::Read { path } | BackendOp::ReadIfModified { path, .. } => {
                        failing_reads && *path == leaf_path
                    }
                    _ => false,
                };
                let future: HookFuture = Box::pin(async move {
                    if fail {
                        return Err(glassdb_backend::BackendError::Unavailable(
                            "simulated in-doubt leaf operation".into(),
                        ));
                    }
                    Ok(())
                });
                future
            });

            let outcome = locker
                .keys()
                .lock_leaves_at(
                    &tx,
                    &group_of(key, put_intent(key)),
                    false,
                    Requirement::ANY,
                )
                .await
                .unwrap();
            assert!(
                matches!(outcome, LeafSetOutcome::InDoubt),
                "failing reads: {failing_reads}"
            );
        }
    }

    // ADR-026: a release is complete only when the current node proves the
    // holder is gone. A spent CAS budget proves nothing, so the release must
    // keep converging — a caller that took exhaustion for a removal would
    // retire a transaction record the leaf still points at.
    #[tokio::test(start_paused = true)]
    async fn a_release_that_spends_its_cas_budget_keeps_converging() {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let (locker, ctx) = new_test_locker(backend.clone()).await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;
        let tx = mk_tid(1, "holder");
        ctx.monitor.begin_tx(&tx);
        lock_ok(&locker, &tx, &group_of(key, put_intent(key))).await;

        // Deny exactly one round's worth of CAS attempts, so the round ends
        // exhausted and the next one can land.
        let budget = Arc::new(AtomicU64::new(crate::leaf_coord::CAS_RETRIES as u64));
        let leaf_path = root_path().to_string();
        backend.set_before({
            let budget = budget.clone();
            move |op| {
                let deny = matches!(op, BackendOp::WriteIf { path, .. } if *path == leaf_path)
                    && budget
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                            left.checked_sub(1)
                        })
                        .is_ok();
                let future: HookFuture = Box::pin(async move {
                    if deny {
                        return Err(glassdb_backend::BackendError::Precondition);
                    }
                    Ok(())
                });
                future
            }
        });

        assert!(
            locker
                .keys()
                .release_leaf(&tx, &root_path(), Requirement::ANY)
                .await
                .unwrap(),
            "the release reports the removal it made, not the round that ended"
        );
        assert_eq!(
            budget.load(Ordering::SeqCst),
            0,
            "the first round spent its whole CAS budget"
        );
        assert!(
            !entry_of(&ctx, key).await.unwrap().is_locked_by(&tx),
            "the released transaction holds nothing in the leaf"
        );
    }

    // A leaf that never admits a CAS must return the release to its caller. The
    // sweep that asked for it revisits the transaction later, where a release
    // that reported success would leave the holder behind for good.
    #[tokio::test(start_paused = true)]
    async fn a_release_that_cannot_land_reports_no_release() {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let (locker, ctx) = new_test_locker(backend.clone()).await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;
        let tx = mk_tid(1, "holder");
        ctx.monitor.begin_tx(&tx);
        lock_ok(&locker, &tx, &group_of(key, put_intent(key))).await;

        let leaf_path = root_path().to_string();
        backend.set_before(move |op| {
            let deny = matches!(op, BackendOp::WriteIf { path, .. } if *path == leaf_path);
            let future: HookFuture = Box::pin(async move {
                if deny {
                    return Err(glassdb_backend::BackendError::Precondition);
                }
                Ok(())
            });
            future
        });

        assert!(matches!(
            locker
                .keys()
                .release_leaf(&tx, &root_path(), Requirement::ANY)
                .await,
            Err(TransError::Retry)
        ));
        assert!(
            entry_of(&ctx, key).await.unwrap().is_locked_by(&tx),
            "the holder the release could not remove is still recorded"
        );
    }

    #[tokio::test]
    async fn shared_read_locks() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        let tx1 = mk_tid(1, "tx1");
        let tx2 = mk_tid(2, "tx2");
        ctx.monitor.begin_tx(&tx1);
        ctx.monitor.begin_tx(&tx2);

        lock_ok(&locker, &tx1, &group_of(key, read_intent(key))).await;
        lock_ok(&locker, &tx2, &group_of(key, read_intent(key))).await;

        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(e.lock_type(), LockType::Read);
        let mut holders = e.lock_holders().to_vec();
        holders.sort_by_key(|t| t.to_string());
        let mut expected = vec![tx1, tx2];
        expected.sort_by_key(|t| t.to_string());
        assert_eq!(holders, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn older_wounds_younger_write_holder() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";

        // Seed a committed value so the key exists (write lock, not create).
        seed_committed(&ctx, key, b"v0").await;

        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&young);
        lock_ok(&locker, &young, &group_of(key, put_intent(key))).await;

        let old = mk_tid(1, "old");
        ctx.monitor.begin_tx(&old);
        // The older tx wounds the younger holder and takes the lock immediately.
        lock_ok(&locker, &old, &group_of(key, put_intent(key))).await;

        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(e.lock_holders(), std::slice::from_ref(&old));
        assert_eq!(
            ctx.monitor.tx_status(&young).await.unwrap(),
            TxCommitStatus::BlindWounded
        );
    }

    // In one round, an older member drops the key and membership locks of a
    // holder that this instance knows as wounded, and then the member of that
    // holder resolves against the stage. The member must stage no key lock,
    // because its membership lock is gone (ADR-077).
    #[tokio::test(start_paused = true)]
    async fn a_wounded_member_stages_nothing_after_an_older_member_drops_its_locks() {
        let window = Duration::from_millis(10);
        let (locker, ctx) = new_test_locker_with_window(
            Arc::new(MemoryBackend::new()),
            NodeSizePolicy::default(),
            NonZeroUsize::MIN,
            window,
        )
        .await;
        seed_committed(&ctx, b"k0", b"v0").await;
        seed_committed(&ctx, b"k1", b"v0").await;
        let wounded = mk_tid(2, "wounded");
        ctx.monitor.begin_tx(&wounded);
        let delete = || KeyIntent {
            desired: Desired::Delete,
            ..put_intent(b"k0")
        };
        lock_ok(&locker, &wounded, &group_of(b"k0", delete())).await;
        assert_eq!(
            ctx.monitor.preempt_tx(&wounded).await.unwrap(),
            TxFinalStatus::Aborted
        );
        let older = mk_tid(1, "older");
        ctx.monitor.begin_tx(&older);
        ctx.coord.stats_and_reset();

        let keys = locker.keys();
        let (deletes, writes) = (
            group_of(b"k0", delete()),
            group_of(b"k1", put_intent(b"k1")),
        );
        let (deleted, write) = tokio::join!(
            keys.lock_leaves_at(&older, &deletes, false, Requirement::ANY),
            keys.lock_leaves_at(&wounded, &writes, false, Requirement::ANY),
        );

        assert_eq!(ctx.coord.stats_and_reset().rounds, 1);
        assert!(matches!(deleted.unwrap(), LeafSetOutcome::Locked(_)));
        assert!(matches!(write.unwrap(), LeafSetOutcome::Conflict));
        let k1 = entry_of(&ctx, b"k1").await.unwrap();
        assert!(k1.lock_holders().is_empty());
        let k0 = entry_of(&ctx, b"k0").await.unwrap();
        assert_eq!(k0.lock_holders(), std::slice::from_ref(&older));
        let root = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let membership = root.node().locks().membership();
        assert!(membership.contains(&older) && !membership.contains(&wounded));
    }

    // A writer that drops an aborted or wounded holder also removes the other
    // locks of that holder in the same leaf, in the CAS that it writes anyway.
    // A committed holder keeps its other locks.
    #[tokio::test(start_paused = true)]
    async fn writer_sweeps_the_other_locks_of_dead_holders() {
        use glassdb_storage::transaction::{TxRecord, TxWrite};
        let (locker, ctx) = init_tl_test().await;
        // Existing keys take write locks, so no stage needs the membership
        // lock, whose removal of a dead writer already clears its key locks.
        seed_inline(&ctx, &[b"j", b"k", b"m", b"n", b"p", b"q"]).await;

        let young = mk_tid(3, "young");
        ctx.monitor.begin_tx(&young);
        lock_ok(
            &locker,
            &young,
            &group_of_intents(vec![put_intent(b"k"), put_intent(b"n")]),
        )
        .await;
        let done = mk_tid(2, "done");
        ctx.monitor.begin_tx(&done);
        lock_ok(
            &locker,
            &done,
            &group_of_intents(vec![put_intent(b"j"), read_intent(b"m")]),
        )
        .await;
        let mut record = TxRecord::new(done, TxCommitStatus::Committed);
        record.writes = vec![TxWrite {
            key: logical_key(b"j"),
            value: Arc::from(&b"v"[..]),
            deleted: false,
        }];
        record.locks = vec![
            TxLock::Key {
                key: logical_key(b"j"),
                typ: LockType::Write,
            },
            TxLock::Key {
                key: logical_key(b"m"),
                typ: LockType::Read,
            },
        ];
        ctx.monitor.commit_tx(record).await.unwrap();
        let aborted = mk_tid(4, "aborted");
        ctx.monitor.begin_tx(&aborted);
        lock_ok(
            &locker,
            &aborted,
            &group_of_intents(vec![put_intent(b"p"), put_intent(b"q")]),
        )
        .await;
        assert_eq!(
            ctx.monitor.abort_owned_tx(&aborted).await.unwrap(),
            crate::monitor::OwnerAbortOutcome::Acknowledged
        );

        // `old` wounds `young` on `k`, help-forwards `done` on `j`, and drops
        // `aborted` on `p`.
        let old = mk_tid(1, "old");
        ctx.monitor.begin_tx(&old);
        lock_ok(
            &locker,
            &old,
            &group_of_intents(vec![put_intent(b"j"), put_intent(b"k"), put_intent(b"p")]),
        )
        .await;

        for key in [b"j", b"k", b"p"] {
            let entry = entry_of(&ctx, key).await.unwrap();
            assert_eq!(entry.lock_holders(), std::slice::from_ref(&old));
        }
        for key in [b"n", b"q"] {
            assert!(
                entry_of(&ctx, key)
                    .await
                    .is_none_or(|entry| entry.lock_holders().is_empty()),
                "a dead holder keeps no lock in the leaf"
            );
        }
        assert_eq!(
            entry_of(&ctx, b"m").await.unwrap().lock_holders(),
            std::slice::from_ref(&done),
            "a committed holder keeps its other locks"
        );
    }

    // Hold-and-wait (ADR-024): a younger transaction cannot wound an older
    // holder, so it *waits* for it (keeping any other locks) and proceeds once
    // the holder finalizes — it never aborts on the conflict.
    #[tokio::test(start_paused = true)]
    async fn younger_waits_for_older_holder() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        seed_committed(&ctx, key, b"v0").await;

        let old = mk_tid(1, "old");
        ctx.monitor.begin_tx(&old);
        lock_ok(&locker, &old, &group_of(key, put_intent(key))).await;

        // Drive the younger lock concurrently; it must block while `old` holds.
        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&young);
        let locker2 = locker.clone();
        let young2 = young;
        let groups = group_of(key, put_intent(key));
        let waiting = tokio::spawn(async move {
            locker2
                .keys()
                .lock_leaves_at(&young2, &groups, false, Requirement::ANY)
                .await
        });

        // Under paused time the sleep only auto-advances once every task is
        // idle, so it lands with `young` parked waiting on `old`.
        rt::sleep(Duration::from_millis(50)).await;
        assert!(
            !waiting.is_finished(),
            "younger must wait for the older holder, not conflict"
        );

        // Finalizing `old` releases `young`, which reloads and takes the lock.
        ctx.monitor.abort_owned_tx(&old).await.unwrap();
        let outcome = waiting.await.unwrap().unwrap();
        assert!(
            matches!(outcome, LeafSetOutcome::Locked(_)),
            "younger proceeds once the holder finalizes"
        );

        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(e.lock_holders(), std::slice::from_ref(&young));
    }

    // ADR-024: after waiting, a younger transaction help-forwards a holder that
    // *commits* (rather than aborts) — taking the lock over the holder's now
    // committed value.
    #[tokio::test(start_paused = true)]
    async fn younger_proceeds_after_older_holder_commits() {
        use glassdb_storage::transaction::{TxRecord, TxWrite};
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        seed_committed(&ctx, key, b"v0").await;

        let old = mk_tid(1, "old");
        ctx.monitor.begin_tx(&old);
        let old_groups = group_of(key, put_intent(key));
        let old_proofs = lock_ok(&locker, &old, &old_groups).await;
        let old_locked = LockedTx::from_proofs(old_groups, old_proofs).unwrap();

        // Younger contender blocks waiting for `old`.
        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&young);
        let locker2 = locker.clone();
        let young2 = young;
        let groups = group_of(key, put_intent(key));
        let waiting = tokio::spawn(async move {
            locker2
                .keys()
                .lock_leaves_at(&young2, &groups, false, Requirement::ANY)
                .await
        });

        rt::sleep(Duration::from_millis(50)).await;
        assert!(
            !waiting.is_finished(),
            "younger must wait for the older holder"
        );

        // `old` commits its write, then publishes the current state and releases.
        let mut record = TxRecord::new(old, TxCommitStatus::Committed);
        record.writes = vec![TxWrite {
            key: logical_key(key),
            value: Arc::from(&b"v1"[..]),
            deleted: false,
        }];
        ctx.monitor.commit_tx(record).await.unwrap();
        locker.keys().write_back(&old, &old_locked).await;

        let outcome = waiting.await.unwrap().unwrap();
        assert!(
            matches!(outcome, LeafSetOutcome::Locked(_)),
            "younger proceeds once the holder commits"
        );

        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(e.lock_holders(), std::slice::from_ref(&young));
        // The committed writer was help-forwarded as the effective value.
        assert_eq!(e.current.writer(), Some(&old));
    }

    #[tokio::test]
    async fn write_back_publishes_and_releases() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);

        let groups = group_of(key, put_intent(key));
        let proofs = lock_ok(&locker, &tx, &groups).await;
        let locked = LockedTx::from_proofs(groups, proofs).unwrap();
        // First writer of a fresh key overwrites no current state: no GC hint.
        let superseded = locker.keys().write_back(&tx, &locked).await;
        assert!(superseded.is_empty());

        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(e.lock_type(), LockType::None);
        assert!(e.lock_holders().is_empty());
        assert_eq!(e.current, CurrentState::External { writer: tx });
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(loaded.node().locks().structural_gate().holders().is_empty());
        assert!(loaded.node().locks().membership().holders().is_empty());
        assert_eq!(loaded.node().locks().membership_generation(), 2);
    }

    #[tokio::test]
    async fn warm_write_back_needs_only_its_cas_and_replay_needs_no_io() {
        let backend = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = backend.log();
        let (locker, ctx) = new_test_locker(backend).await;
        let key = b"key";
        let writer = mk_tid(1, "writer");
        let locked = lock_commit(&locker, &ctx, &writer, key).await;

        // Warm the leaf before measuring the cached write-back path.
        let held = ctx
            .nodes
            .load_leaf(&root_path(), Requirement::ANY)
            .await
            .unwrap();
        assert!(held.entries().lookup(key).unwrap().is_locked_by(&writer));
        log.lock().unwrap().clear();

        assert!(locker.keys().write_back(&writer, &locked).await.is_empty());
        let leaf_path = root_path().to_string();
        let operations: Vec<_> = log
            .lock()
            .unwrap()
            .iter()
            .filter(|operation| operation.path == leaf_path)
            .map(|operation| operation.op)
            .collect();
        assert_eq!(
            operations,
            ["write_if"],
            "write-back must reuse the cached hold"
        );

        log.lock().unwrap().clear();
        assert!(locker.keys().write_back(&writer, &locked).await.is_empty());
        assert!(
            log.lock().unwrap().is_empty(),
            "a completed write-back needs no I/O"
        );

        let published = entry_of(&ctx, key).await.unwrap();
        assert_eq!(published.current, CurrentState::External { writer });
        assert!(published.lock_holders().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn write_back_defers_at_a_live_structural_gate() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;

        let writer = mk_tid(2, "writer");
        let locked = lock_commit(&locker, &ctx, &writer, key).await;
        let gate = mk_tid(1, "gate");
        ctx.monitor.begin_tx(&gate);
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut node = loaded.node().clone();
        node.locks_mut().set_structural_gate(gate);
        replace_root(&ctx, &node).await;

        let superseded = tokio::time::timeout(
            Duration::from_secs(1),
            locker.keys().write_back(&writer, &locked),
        )
        .await
        .expect("post-commit write-back waited on a structural gate");
        assert!(superseded.is_empty());

        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(loaded.node().locks().structural_gate().holders(), &[gate]);
        let entry = loaded.entries().lookup(key).unwrap();
        assert_eq!(entry.lock_holders(), std::slice::from_ref(&writer));
        assert_eq!(entry.current.writer(), Some(&mk_tid(0, "seed")));
    }

    // Write-back over an existing key returns the `current_writer` it overwrote:
    // that transaction identity lost its reference and is the GC candidate hint (ADR-022).
    #[tokio::test]
    async fn write_back_returns_superseded_writer() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";

        // First committer publishes the current state for `key`; it supersedes nothing.
        let old = mk_tid(1, "old");
        let lt_old = lock_commit(&locker, &ctx, &old, key).await;
        assert!(locker.keys().write_back(&old, &lt_old).await.is_empty());
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().current.writer(),
            Some(&old)
        );

        // A second committer overwrites the same key; its write-back reports the
        // current state it replaced.
        let new = mk_tid(2, "new");
        let lt_new = lock_commit(&locker, &ctx, &new, key).await;
        assert_eq!(locker.keys().write_back(&new, &lt_new).await, vec![old]);
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().current.writer(),
            Some(&new)
        );
    }

    // A later acquisition help-forwards committed holders as external values.
    // Values in the transaction record are not copied into leaf entries
    // (ADR-054).
    #[tokio::test]
    async fn committed_record_values_are_help_forwarded_as_external() {
        use glassdb_storage::transaction::{TxRecord, TxWrite};
        let (locker, ctx) = init_tl_test().await;
        let first = b"key-a".to_vec();
        let second = same_leaf_sibling(&first);

        // A committed writer whose write-back never ran, so the next acquisition
        // must help-forward both of its keys.
        let writer = mk_tid(1, "writer");
        ctx.monitor.begin_tx(&writer);
        lock_ok(
            &locker,
            &writer,
            &group_of_intents(vec![put_intent(&first), put_intent(&second)]),
        )
        .await;
        let mut record = TxRecord::new(writer, TxCommitStatus::Committed);
        record.writes = [(&first, b"aaaaa"), (&second, b"bbbbb")]
            .into_iter()
            .map(|(key, value)| TxWrite {
                key: logical_key(key),
                value: Arc::from(&value[..]),
                deleted: false,
            })
            .collect();
        ctx.monitor.commit_tx(record).await.unwrap();

        let reader = mk_tid(2, "reader");
        ctx.monitor.begin_tx(&reader);
        lock_ok(
            &locker,
            &reader,
            &group_of_intents(vec![read_intent(&first), read_intent(&second)]),
        )
        .await;

        assert_eq!(
            entry_of(&ctx, &first).await.unwrap().current,
            CurrentState::External { writer }
        );
        assert_eq!(
            entry_of(&ctx, &second).await.unwrap().current,
            CurrentState::External { writer }
        );
    }

    // Existing inline values are grandfathered: a later lock acquisition
    // republishes the entry's own state rather than demoting it. An inline value
    // may be its key's only copy.
    #[tokio::test]
    async fn an_acquisition_preserves_an_existing_inline_value() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        let inlined = CurrentState::Inline {
            writer: mk_tid(1, "writer"),
            value: Arc::from(b"kept".as_slice()),
        };
        replace_root(
            &ctx,
            &Node::leaf(LeafBody::from_entries([
                LeafEntry::new(key).with_current(inlined.clone())
            ])),
        )
        .await;

        let reader = mk_tid(2, "reader");
        ctx.monitor.begin_tx(&reader);
        lock_ok(&locker, &reader, &group_of(key, read_intent(key))).await;

        assert_eq!(
            entry_of(&ctx, key).await.unwrap().current,
            inlined,
            "the existing inline value survives lock reconciliation"
        );
    }

    #[tokio::test]
    async fn write_back_does_not_report_inline_or_tombstone_writers() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        let previous = mk_tid(1, "previous");
        let writer = mk_tid(2, "writer");
        for current in [
            CurrentState::Inline {
                writer: previous,
                value: Arc::from(b"value".as_slice()),
            },
            CurrentState::Tombstone { writer: previous },
        ] {
            let mut entry = LeafEntry::new(key).with_current(current);
            entry.replace_write_lock(writer);
            replace_root(&ctx, &Node::leaf(LeafBody::from_entries([entry]))).await;
            let group = group_of(key, put_intent(key)).remove(&root_path()).unwrap();
            let hints = locker
                .keys()
                .write_back_routed(
                    &writer,
                    &group.path,
                    Arc::new(group.intents.clone()),
                    writes_of(&group.intents),
                )
                .await;
            assert!(hints.is_empty());
            assert_eq!(
                entry_of(&ctx, key).await.unwrap().current,
                CurrentState::External { writer }
            );
        }
    }

    // The write-back of each group must know the writes of every group in its
    // collection, and only those.
    #[tokio::test]
    async fn locked_writes_collect_the_writes_of_every_group_by_collection() {
        let (locker, ctx) = init_tl_test().await;
        let tx = mk_tid(1, "writer");
        ctx.monitor.begin_tx(&tx);
        let mut groups = groups_on_distinct_leaves(&ctx, 2).await;
        let mut collections = Vec::new();
        for (index, group) in groups.values_mut().enumerate() {
            let collection = group.leaf.collection().clone();
            let intent = |raw: &[u8], desired| KeyIntent {
                raw_key: raw.to_vec(),
                key: LogicalKey::new(collection.clone(), raw),
                desired,
            };
            group.intents = if index == 0 {
                vec![intent(b"key", Desired::Put), intent(b"read", Desired::Read)]
            } else {
                vec![intent(b"key", Desired::Delete)]
            };
            collections.push(collection);
        }
        let proofs = lock_ok(&locker, &tx, &groups).await;
        let locked = LockedTx::from_proofs(groups, proofs).unwrap();

        let writes = locked.writes();
        assert_eq!(writes.len(), 2);
        let first: Vec<_> = writes[&collections[0]].iter().collect();
        assert!(matches!(first.as_slice(), [(key, Desired::Put)] if key.as_slice() == b"key"));
        let second: Vec<_> = writes[&collections[1]].iter().collect();
        assert!(matches!(second.as_slice(), [(key, Desired::Delete)] if key.as_slice() == b"key"));
    }

    // A merge can move a key of one lock group into the leaf of another group
    // of the same transaction. If the write-back of the group that wrote the
    // key failed, the write-back of the other group finds the hold. It must
    // publish the write, not only release the hold: otherwise the leaf loses
    // the committed write. A deep PCT sweep of
    // `pct_seed_breadth_holds_exact_history_of_increments_while_leaves_merge`
    // found it.
    #[tokio::test]
    async fn write_back_publishes_a_write_of_another_group_in_its_leaf() {
        let (locker, ctx) = init_tl_test().await;
        let tx = mk_tid(1, "writer");
        let old = mk_tid(2, "old");
        let mut read = LeafEntry::new(b"read");
        read.acquire_read_lock(tx);
        let mut written =
            LeafEntry::new(b"written").with_current(CurrentState::External { writer: old });
        written.replace_write_lock(tx);
        replace_root(&ctx, &Node::leaf(LeafBody::from_entries([read, written]))).await;

        let group = group_of(b"read", read_intent(b"read"))
            .remove(&root_path())
            .unwrap();
        let writes = Arc::new(BTreeMap::from([(b"written".to_vec(), Desired::Put)]));
        let superseded = locker
            .keys()
            .write_back_routed(&tx, &group.path, Arc::new(group.intents), writes)
            .await;

        let entry = entry_of(&ctx, b"written").await.unwrap();
        assert_eq!(entry.current, CurrentState::External { writer: tx });
        assert!(entry.lock_holders().is_empty());
        assert_eq!(superseded, vec![old]);
        // The read hold goes too, and the entry without a value goes with it.
        assert!(entry_of(&ctx, b"read").await.is_none());
    }

    // A replayed write-back for the same writer must likewise preserve an inline
    // value: it may be the only durable copy.
    #[tokio::test]
    async fn replayed_write_back_preserves_its_existing_inline_value() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        let tx = mk_tid(1, "writer");
        let inlined = CurrentState::Inline {
            writer: tx,
            value: Arc::from(b"kept".as_slice()),
        };
        let mut entry = LeafEntry::new(key).with_current(inlined.clone());
        entry.replace_write_lock(tx);
        replace_root(&ctx, &Node::leaf(LeafBody::from_entries([entry]))).await;

        let group = group_of(key, put_intent(key)).remove(&root_path()).unwrap();
        locker
            .keys()
            .write_back_routed(
                &tx,
                &group.path,
                Arc::new(group.intents.clone()),
                writes_of(&group.intents),
            )
            .await;

        let entry = entry_of(&ctx, key).await.unwrap();
        assert_eq!(entry.current, inlined);
        assert!(entry.lock_holders().is_empty());
    }

    // The node's hard cap is no licence to demote either: an acquisition whose
    // staged entry no longer fits is refused rather than republishing the value
    // it carries forward as an external value. That value may be the key's only copy —
    // a direct-commit writer (ADR-051) has no transaction record to restore it from.
    #[tokio::test]
    async fn a_full_leaf_refuses_a_lock_rather_than_dropping_an_inline_value() {
        let key = b"key";
        let writer = mk_tid(1, "writer");
        let reader = mk_tid(2, "reader");
        let inlined = CurrentState::Inline {
            writer,
            value: Arc::from(b"kept".as_slice()),
        };
        let seeded = LeafEntry::new(key).with_current(inlined.clone());
        // A cap with room for the read lock over an external value, but not over the
        // inline bytes the entry actually carries: demoting the payload is the
        // only way this acquisition could fit.
        let mut demoted = LeafEntry::new(key).with_current(CurrentState::External { writer });
        demoted.acquire_read_lock(reader);
        let policy = NodeSizePolicy::builder()
            .node_max_bytes(Node::leaf(LeafBody::from_entries([demoted])).encoded_len())
            .split_headroom_bytes(0)
            .build()
            .unwrap();
        assert!(
            Node::leaf(LeafBody::from_entries([seeded.clone()])).encoded_len()
                <= policy.node_max_bytes(),
            "the seeded leaf must fit, so only the acquisition can overflow it"
        );
        let (locker, ctx) =
            new_test_locker_with_policy(Arc::new(MemoryBackend::new()), policy).await;
        replace_root(&ctx, &Node::leaf(LeafBody::from_entries([seeded]))).await;

        ctx.monitor.begin_tx(&reader);
        let outcome = locker
            .keys()
            .lock_leaves_at(
                &reader,
                &group_of(key, read_intent(key)),
                false,
                Requirement::ANY,
            )
            .await
            .unwrap();

        assert!(
            matches!(outcome, LeafSetOutcome::Conflict),
            "a leaf with no room for the lock conflicts"
        );
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().current,
            inlined,
            "the inline value the acquisition carried forward is intact"
        );
    }

    // Helper: commit a value for `key` so the leaf records a `current_writer`,
    // making the key exist (so subsequent writes take a Write, not Create, lock).
    async fn seed_committed(ctx: &TlCtx, key: &[u8], value: &[u8]) {
        use glassdb_storage::transaction::{TxRecord, TxWrite};
        let writer = mk_tid(0, "seed");
        ctx.monitor.begin_tx(&writer);
        let mut record = TxRecord::new(writer, TxCommitStatus::Committed);
        record.writes = vec![TxWrite {
            key: logical_key(key),
            value: Arc::from(value),
            deleted: false,
        }];
        ctx.monitor.commit_tx(record).await.unwrap();

        // Install the committed current state directly in the collection's leaf `_r`.
        install_entries(
            ctx,
            [LeafEntry::new(key).with_current(CurrentState::External { writer })],
        )
        .await;
    }

    // Installs an inline committed value for each key in the root leaf.
    async fn seed_inline(ctx: &TlCtx, keys: &[&[u8]]) {
        let writer = mk_tid(0, "seed");
        install_entries(
            ctx,
            keys.iter().map(|key| {
                LeafEntry::new(*key).with_current(CurrentState::Inline {
                    writer,
                    value: Arc::from(&b"v0"[..]),
                })
            }),
        )
        .await;
    }

    // Replaces the root leaf entries with the same keys as `installed`.
    async fn install_entries(ctx: &TlCtx, installed: impl IntoIterator<Item = LeafEntry>) {
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut entries: BTreeMap<Vec<u8>, LeafEntry> = loaded
            .entries()
            .entries()
            .cloned()
            .map(|e| (e.key.clone(), e))
            .collect();
        for entry in installed {
            entries.insert(entry.key.clone(), entry);
        }
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::from_entries(entries.into_values()));
        assert!(ctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
    }

    // --- ADR-025: cross-transaction lock-acquisition deduplication ----------

    /// Test hook that, while **armed**, blocks the next configured backend
    /// operation until released. Every other call passes through. Arming is
    /// deferred so setup can finish before the phase under test is gated.
    #[derive(Clone, Copy)]
    enum GateKind {
        Read,
        Write,
    }

    struct Gate {
        gate: Arc<Notify>,
        armed: AtomicBool,
        kind: GateKind,
    }

    impl Gate {
        fn wrap(inner: Arc<dyn Backend>, armed: bool) -> (Arc<HookBackend>, Arc<Self>) {
            Self::wrap_kind(inner, armed, GateKind::Read)
        }

        fn wrap_writes(inner: Arc<dyn Backend>, armed: bool) -> (Arc<HookBackend>, Arc<Self>) {
            Self::wrap_kind(inner, armed, GateKind::Write)
        }

        fn wrap_kind(
            inner: Arc<dyn Backend>,
            armed: bool,
            kind: GateKind,
        ) -> (Arc<HookBackend>, Arc<Self>) {
            let gate = Arc::new(Gate {
                gate: Arc::new(Notify::new()),
                armed: AtomicBool::new(armed),
                kind,
            });
            let backend = HookBackend::new(inner);
            backend.set_before({
                let gate = gate.clone();
                move |op| {
                    let matches = match gate.kind {
                        GateKind::Read => matches!(
                            op,
                            BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                        ),
                        GateKind::Write => matches!(op, BackendOp::WriteIf { .. }),
                    };
                    let wait = matches && gate.armed.swap(false, Ordering::SeqCst);
                    let notify = gate.gate.clone();
                    let future: HookFuture = Box::pin(async move {
                        if wait {
                            notify.notified().await;
                        }
                        Ok(())
                    });
                    future
                }
            });
            (backend, gate)
        }
        /// Gates the next configured operation until [`Self::release`].
        fn arm(&self) {
            self.armed.store(true, Ordering::SeqCst);
        }
        /// Wakes the operation parked by the gate.
        fn release(&self) {
            self.gate.notify_one();
        }
    }

    /// Holds matching backend operations while it is armed.
    struct BatchGate {
        armed: AtomicBool,
        parked: AtomicUsize,
        released: AtomicUsize,
    }

    impl BatchGate {
        fn install(backend: &Arc<HookBackend>, kind: GateKind) -> Arc<Self> {
            let gate = Arc::new(Self {
                armed: AtomicBool::new(false),
                parked: AtomicUsize::new(0),
                released: AtomicUsize::new(0),
            });
            backend.set_before({
                let gate = gate.clone();
                move |operation| {
                    let gate = gate.clone();
                    let matches = match kind {
                        GateKind::Read => matches!(
                            operation,
                            BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                        ),
                        GateKind::Write => matches!(operation, BackendOp::WriteIf { .. }),
                    };
                    let wait = gate.armed.load(Ordering::SeqCst) && matches;
                    let future: HookFuture = Box::pin(async move {
                        if wait {
                            gate.park().await;
                        }
                        Ok(())
                    });
                    future
                }
            });
            gate
        }

        fn arm(&self) {
            self.armed.store(true, Ordering::SeqCst);
        }

        async fn park(&self) {
            let ticket = self.parked.fetch_add(1, Ordering::SeqCst);
            while self.released.load(Ordering::SeqCst) <= ticket {
                rt::yield_now().await;
            }
        }

        fn release_parked(&self) -> usize {
            let parked = self.parked.load(Ordering::SeqCst);
            parked - self.released.swap(parked, Ordering::SeqCst)
        }
    }

    async fn operation_widths<F: Future>(
        operation: F,
        gate: &BatchGate,
    ) -> (F::Output, Vec<usize>) {
        let mut operation = std::pin::pin!(operation);
        let mut widths = Vec::new();
        loop {
            let mut stable = 0;
            let mut seen = gate.parked.load(Ordering::SeqCst);
            let settled = loop {
                if let Poll::Ready(output) =
                    poll_fn(|cx| Poll::Ready(operation.as_mut().poll(cx))).await
                {
                    break Some(output);
                }
                let parked = gate.parked.load(Ordering::SeqCst);
                if parked == seen {
                    stable += 1;
                    if stable == 8 {
                        break None;
                    }
                } else {
                    seen = parked;
                    stable = 0;
                }
                rt::yield_now().await;
            };
            match settled {
                Some(output) => return (output, widths),
                None => {
                    let width = gate.release_parked();
                    assert!(width > 0, "work stopped without a gated backend operation");
                    widths.push(width);
                }
            }
        }
    }

    async fn batch_gated_locker(parallelism: NonZeroUsize) -> (Locker, TlCtx, Arc<BatchGate>) {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let gate = BatchGate::install(&backend, GateKind::Write);
        // `operation_widths` counts the gated backend operations that run at
        // once, and it takes a pause with none of them as the end of a wave.
        // The rounds of one wave can end their batching windows on different
        // ticks, so a window would split a wave.
        let (locker, ctx) = new_test_locker_with_window(
            backend,
            NodeSizePolicy::default(),
            parallelism,
            Duration::ZERO,
        )
        .await;
        (locker, ctx, gate)
    }

    async fn groups_on_distinct_leaves(
        ctx: &TlCtx,
        count: usize,
    ) -> BTreeMap<ObjectPath, RoutedLockGroup> {
        let mut groups = BTreeMap::new();
        for index in 0..count {
            let id = CollectionId::from_bytes([index as u8 + 1; 16]);
            let collection = CollectionAddress::new("test", id);
            ctx.nodes
                .create_root(&collection, &Node::leaf(LeafBody::new()))
                .await
                .unwrap();
            let path = ObjectPath::TreeRoot {
                collection: collection.clone(),
            };
            groups.insert(
                path.clone(),
                RoutedLockGroup {
                    path,
                    leaf: LeafRef::root(collection.clone()),
                    intents: vec![KeyIntent {
                        raw_key: b"key".to_vec(),
                        key: LogicalKey::new(collection, b"key"),
                        desired: Desired::Put,
                    }],
                    membership: LockType::None,
                },
            );
        }
        groups
    }

    /// A locker whose backend records ops and gates the first read.
    async fn gated_locker() -> (Locker, TlCtx, OpLog, Arc<Gate>) {
        gated_locker_with(true).await
    }

    /// As [`gated_locker`], but `armed` chooses whether the gate is active from
    /// the start (gate acquisition) or deferred until `arm` (gate a later phase,
    /// e.g. write-back, after un-gated setup).
    async fn gated_locker_with(armed: bool) -> (Locker, TlCtx, OpLog, Arc<Gate>) {
        gated_locker_for(armed, GateKind::Read).await
    }

    async fn write_gated_locker() -> (Locker, TlCtx, OpLog, Arc<Gate>) {
        gated_locker_for(false, GateKind::Write).await
    }

    async fn gated_locker_for(armed: bool, kind: GateKind) -> (Locker, TlCtx, OpLog, Arc<Gate>) {
        let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let (backend, gate) = match kind {
            GateKind::Read => Gate::wrap(mem, armed),
            GateKind::Write => Gate::wrap_writes(mem, armed),
        };
        let recorder = Arc::new(RecordingBackend::new(backend));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        log.lock().unwrap().clear();
        (locker, ctx, log, gate)
    }

    /// Counts the CASes issued against `path`.
    fn count_stores(log: &OpLog, path: &str) -> usize {
        log.lock()
            .unwrap()
            .iter()
            .filter(|r| r.path == path && (r.op == "write_if" || r.op == "write_if_not_exists"))
            .count()
    }

    async fn seed_directory_locks(
        ctx: &TlCtx,
        id: &TxId,
    ) -> (Vec<TxLock>, Vec<crate::collections::CollectionChange>) {
        use crate::collections::{CollectionChange, CollectionOp};
        let mut locks = Vec::new();
        let mut changes = Vec::new();
        for index in 1..=5 {
            let parent = CollectionAddress::new("test", CollectionId::from_bytes([index; 16]));
            let child = CollectionAddress::new("test", CollectionId::from_bytes([index + 10; 16]));
            let mut record = CollectionRecord::new();
            record.set_directory_writer(*id);
            assert!(
                ctx._foundation
                    .records
                    .create_record(&parent, &record)
                    .await
                    .unwrap()
            );
            locks.push(TxLock::Directory {
                collection: parent.clone(),
                typ: LockType::Write,
            });
            changes.push(CollectionChange {
                parent,
                name: CollectionName::new("child").unwrap(),
                collection: child,
                expected: None,
                op: CollectionOp::Create,
            });
        }
        // Repeated metadata must not create competing operations on one record.
        locks.extend(locks.clone());
        (locks, changes)
    }

    #[tokio::test]
    async fn directory_release_and_write_back_obey_the_bound() {
        use glassdb_storage::transaction::TxRecord;
        for write_back in [false, true] {
            let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
            let id = mk_tid(1, "directory");
            let (locks, changes) = seed_directory_locks(&ctx, &id).await;
            let mut record = TxRecord::new(
                id,
                if write_back {
                    TxCommitStatus::Committed
                } else {
                    TxCommitStatus::Aborted
                },
            );
            record.locks = locks.clone();
            ctx._foundation.tx_records.set(&record).await.unwrap();
            gate.arm();
            let (changed, widths) = operation_widths(
                async {
                    if write_back {
                        locker
                            .collections()
                            .write_back(&id, &changes, &locks, Requirement::ANY)
                            .await
                            .map(|removed| !removed.is_empty())
                    } else {
                        locker
                            .collections()
                            .release(&id, &locks, Requirement::ANY)
                            .await
                    }
                },
                &gate,
            )
            .await;
            assert!(changed.unwrap());
            assert_eq!(widths, vec![2, 2, 1]);
            for change in &changes {
                let (record, _) = ctx
                    ._foundation
                    .records
                    .load_record(
                        &change.parent,
                        Requirement::after(ctx.timeline.currentness_barrier()),
                    )
                    .await
                    .unwrap();
                assert!(!record.directory_lock().contains(&id));
                assert_eq!(
                    record.child(&change.name),
                    write_back.then_some(change.collection.id())
                );
            }
        }
    }

    #[tokio::test]
    async fn directory_write_back_completion_reads_obey_the_bound() {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let gate = BatchGate::install(&backend, GateKind::Read);
        let (locker, ctx) = new_test_locker_with_parallelism(
            backend,
            NodeSizePolicy::default(),
            NonZeroUsize::new(2).unwrap(),
        )
        .await;
        let id = mk_tid(1, "directory");
        let (locks, changes) = seed_directory_locks(&ctx, &id).await;
        locker
            .collections()
            .write_back(&id, &changes, &locks, Requirement::ANY)
            .await
            .unwrap();
        gate.arm();
        let (removed, widths) = operation_widths(
            locker.collections().write_back(
                &id,
                &changes,
                &locks,
                Requirement::after(ctx.timeline.currentness_barrier()),
            ),
            &gate,
        )
        .await;
        assert!(removed.unwrap().is_empty());
        assert_eq!(widths, vec![2, 2, 1]);
    }

    #[tokio::test]
    async fn directory_write_back_read_failure_is_not_completion() {
        use glassdb_backend::BackendError;
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let (locker, ctx) = new_test_locker_with_parallelism(
            backend.clone(),
            NodeSizePolicy::default(),
            NonZeroUsize::new(2).unwrap(),
        )
        .await;
        let id = mk_tid(1, "directory");
        let (locks, changes) = seed_directory_locks(&ctx, &id).await;
        locker
            .collections()
            .write_back(&id, &changes, &locks, Requirement::ANY)
            .await
            .unwrap();
        backend.set_before(|operation| {
            let fail = matches!(
                operation,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            );
            Box::pin(async move {
                if fail {
                    Err(BackendError::Unavailable("record unavailable".into()))
                } else {
                    Ok(())
                }
            })
        });
        let result = locker
            .collections()
            .write_back(
                &id,
                &changes,
                &locks,
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await;
        assert!(matches!(
            result,
            Err(TransError::Storage(StorageError::Unavailable(_)))
        ));
    }

    // A collection ID is never reused, so a leaf the acquire cannot
    // load means a peer dropped that collection. The acquire must report the
    // handle as stale, which replays the body, instead of a bare absence that
    // escapes to the caller as a missing object.
    #[tokio::test]
    async fn an_acquire_without_a_leaf_reports_a_dropped_collection_as_stale() {
        let (locker, ctx) = init_tl_test().await;
        let dropped = CollectionAddress::new("test", CollectionId::from_bytes([7; 16]));
        ctx.nodes
            .create_root(&dropped, &Node::leaf(LeafBody::new()))
            .await
            .unwrap();
        let path = ObjectPath::TreeRoot {
            collection: dropped.clone(),
        };
        let mut groups = BTreeMap::new();
        groups.insert(
            path.clone(),
            RoutedLockGroup {
                path,
                leaf: LeafRef::root(dropped.clone()),
                intents: vec![KeyIntent {
                    raw_key: b"value".to_vec(),
                    key: LogicalKey::new(dropped.clone(), b"value"),
                    desired: Desired::Read,
                }],
                membership: LockType::None,
            },
        );
        let tx = mk_tid(1, "reader");
        ctx.monitor.begin_tx(&tx);

        // Dropping the collection deletes its only leaf.
        let root = ctx
            .nodes
            .reads()
            .load_root_state(&dropped, Requirement::ANY)
            .await
            .unwrap();
        ctx.nodes.delete_node(&root).await.unwrap();

        assert!(matches!(
            locker
                .keys()
                .lock_leaves_at(&tx, &groups, false, Requirement::ANY)
                .await,
            Err(TransError::Storage(StorageError::StaleCollection))
        ));
    }

    #[tokio::test]
    async fn parallel_lock_acquisition_obeys_the_leaf_bound() {
        let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
        let groups = groups_on_distinct_leaves(&ctx, 5).await;
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);

        gate.arm();
        let (outcome, widths) = operation_widths(
            locker
                .keys()
                .lock_leaves_at(&tx, &groups, false, Requirement::ANY),
            &gate,
        )
        .await;

        assert!(matches!(outcome.unwrap(), LeafSetOutcome::Locked(_)));
        assert_eq!(widths, vec![2, 2, 1]);
    }

    #[tokio::test]
    async fn recorded_lock_release_obeys_the_leaf_bound() {
        let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
        let groups = groups_on_distinct_leaves(&ctx, 5).await;
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);
        let proofs = lock_ok(&locker, &tx, &groups).await;
        let paths: Vec<_> = groups.keys().cloned().collect();
        let locked = LockedTx::from_proofs(groups, proofs).unwrap();
        ctx.monitor.preempt_tx(&tx).await.unwrap();
        let locks = locked.locked_paths();

        gate.arm();
        let (changed, widths) = operation_widths(
            locker.release(
                &tx,
                &locks,
                Requirement::after(ctx.timeline.currentness_barrier()),
            ),
            &gate,
        )
        .await;

        assert!(changed.unwrap());
        assert_eq!(widths, vec![2, 2, 1]);
        for path in &paths {
            let leaf = ctx
                .nodes
                .load_leaf(path, Requirement::after(ctx.timeline.currentness_barrier()))
                .await
                .unwrap();
            assert!(leaf.entries().lookup(b"key").is_none());
        }
    }

    // ADR-087: the next lock of a client on the leaf of its previous commit
    // shares the round of that commit's write-back, when the lock arrives
    // during the batching window.
    #[tokio::test(start_paused = true)]
    async fn lock_during_a_write_back_window_shares_its_round() {
        use glassdb_storage::transaction::{TxRecord, TxWrite};

        let window = Duration::from_millis(10);
        let (locker, ctx) = new_test_locker_with_window(
            Arc::new(MemoryBackend::new()),
            NodeSizePolicy::default(),
            NonZeroUsize::MIN,
            window,
        )
        .await;
        let first = mk_tid(1, "first");
        ctx.monitor.begin_tx(&first);
        let groups = group_of(b"a", put_intent(b"a"));
        let proofs = lock_ok(&locker, &first, &groups).await;
        let locked = LockedTx::from_proofs(groups, proofs).unwrap();
        let mut record = TxRecord::new(first, TxCommitStatus::Committed);
        record.writes = vec![TxWrite {
            key: logical_key(b"a"),
            value: Arc::from(b"value".as_slice()),
            deleted: false,
        }];
        ctx.monitor.commit_tx(record).await.unwrap();
        ctx.coord.stats_and_reset();

        // The write-back runs after the commit returns, and the next
        // transaction locks the same leaf during its window.
        let write_back = {
            let locker = locker.clone();
            tokio::spawn(async move { locker.keys().write_back(&first, &locked).await })
        };
        rt::sleep(window / 2).await;
        let next = mk_tid(2, "next");
        ctx.monitor.begin_tx(&next);
        lock_ok(&locker, &next, &group_of(b"b", put_intent(b"b"))).await;

        assert!(write_back.await.unwrap().is_empty());
        assert_eq!(ctx.coord.stats_and_reset().rounds, 1);
    }

    #[tokio::test]
    async fn committed_write_back_obeys_the_leaf_bound() {
        use glassdb_storage::transaction::{TxRecord, TxWrite};

        let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
        let groups = groups_on_distinct_leaves(&ctx, 5).await;
        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);
        let writes = groups
            .values()
            .flat_map(|group| &group.intents)
            .map(|intent| TxWrite {
                key: intent.key.clone(),
                value: Arc::from(b"value".as_slice()),
                deleted: false,
            })
            .collect();
        let proofs = lock_ok(&locker, &tx, &groups).await;
        let locked = LockedTx::from_proofs(groups, proofs).unwrap();
        let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
        record.writes = writes;
        ctx.monitor.commit_tx(record).await.unwrap();

        gate.arm();
        let (superseded, widths) =
            operation_widths(locker.keys().write_back(&tx, &locked), &gate).await;

        assert!(superseded.is_empty());
        assert_eq!(widths, vec![2, 2, 1]);
    }

    /// A distinct key that shares the same leaf as `base`, for exercising
    /// disjoint-key contention within a single leaf object. With split deferred,
    /// every key lives in the collection's single leaf `_r` (ADR-031), so any
    /// distinct key qualifies.
    fn same_leaf_sibling(base: &[u8]) -> Vec<u8> {
        let sib = b"sibling".to_vec();
        assert_ne!(sib, base, "sibling must differ from the base key");
        sib
    }

    // Two concurrent read-lockers on one key merge into a single CAS round: one
    // load + one store serves both, and both end up holding the shared read lock.
    #[tokio::test(start_paused = true)]
    async fn concurrent_readers_share_one_cas() {
        let (locker, ctx, log, gate) = gated_locker().await;
        let key = b"key";
        let tx1 = mk_tid(1, "r1");
        let tx2 = mk_tid(2, "r2");
        ctx.monitor.begin_tx(&tx1);
        ctx.monitor.begin_tx(&tx2);

        let (l1, l2) = (locker.clone(), locker.clone());
        let (t1, t2) = (tx1, tx2);
        let g1 = group_of(key, read_intent(key));
        let g2 = group_of(key, read_intent(key));
        let h1 = tokio::spawn(async move {
            l1.keys()
                .lock_leaves_at(&t1, &g1, false, Requirement::ANY)
                .await
        });
        let h2 = tokio::spawn(async move {
            l2.keys()
                .lock_leaves_at(&t2, &g2, false, Requirement::ANY)
                .await
        });

        // Under paused time this sleep only fires once both tasks are parked (the
        // driver in the gated load, the second queued); then release the load.
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();

        assert!(matches!(
            h1.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        assert!(matches!(
            h2.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));

        let leaf_path = root_path().to_string();
        assert_eq!(
            count_stores(&log, &leaf_path),
            1,
            "two readers must share a single CAS"
        );
        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(e.lock_type(), LockType::Read);
        assert_eq!(
            e.lock_holders().len(),
            2,
            "both readers hold the shared lock"
        );
    }

    // Two concurrent writers on *disjoint* keys of the same leaf do not conflict,
    // so they batch into one CAS round rather than each doing its own load+store.
    #[tokio::test(start_paused = true)]
    async fn concurrent_disjoint_writers_share_one_cas() {
        let (locker, ctx, log, gate) = gated_locker_with(false).await;
        let ka = b"key-a".to_vec();
        let kb = same_leaf_sibling(&ka);
        seed_committed(&ctx, &ka, b"a").await;
        seed_committed(&ctx, &kb, b"b").await;
        log.lock().unwrap().clear();
        gate.arm();
        let tx1 = mk_tid(1, "w1");
        let tx2 = mk_tid(2, "w2");
        ctx.monitor.begin_tx(&tx1);
        ctx.monitor.begin_tx(&tx2);

        let (l1, l2) = (locker.clone(), locker.clone());
        let (t1, t2) = (tx1, tx2);
        let g1 = group_of(&ka, put_intent(&ka));
        let g2 = group_of(&kb, put_intent(&kb));
        let h1 = tokio::spawn(async move {
            l1.keys()
                .lock_leaves_at(&t1, &g1, false, Requirement::ANY)
                .await
        });
        let h2 = tokio::spawn(async move {
            l2.keys()
                .lock_leaves_at(&t2, &g2, false, Requirement::ANY)
                .await
        });

        rt::sleep(Duration::from_millis(50)).await;
        gate.release();

        assert!(matches!(
            h1.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        assert!(matches!(
            h2.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));

        let leaf_path = root_path().to_string();
        assert_eq!(
            count_stores(&log, &leaf_path),
            1,
            "disjoint writers batch into one CAS"
        );
        assert_eq!(
            entry_of(&ctx, &ka).await.unwrap().lock_holders(),
            std::slice::from_ref(&tx1)
        );
        assert_eq!(
            entry_of(&ctx, &kb).await.unwrap().lock_holders(),
            std::slice::from_ref(&tx2)
        );
    }

    // A group that scans the leaf and creates a key in it holds the
    // membership lock exclusively (ADR-119). A creator of another key waits
    // for it, and then shares the lock as a plain writer.
    #[tokio::test(start_paused = true)]
    async fn a_creator_waits_for_a_scanning_creator() {
        let (locker, ctx) = init_tl_test().await;
        let ka = b"key-a".to_vec();
        let kb = same_leaf_sibling(&ka);
        let old = mk_tid(1, "old");
        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&old);
        ctx.monitor.begin_tx(&young);

        let mut scanning = group_of(&ka, put_intent(&ka));
        scanning.get_mut(&root_path()).unwrap().membership = LockType::Read;
        lock_ok(&locker, &old, &scanning).await;
        let membership =
            |lock: &glassdb_storage::GroupLock| (lock.holders().to_vec(), lock.is_exclusive());
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(
            membership(loaded.node().locks().membership()),
            (vec![old], true)
        );

        let (waiting_locker, waiting_id) = (locker.clone(), young);
        let waiting_group = group_of(&kb, put_intent(&kb));
        let waiting = tokio::spawn(async move {
            waiting_locker
                .keys()
                .lock_leaves_at(&waiting_id, &waiting_group, false, Requirement::ANY)
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());

        ctx.monitor.abort_owned_tx(&old).await.unwrap();
        assert!(matches!(
            waiting.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(
            membership(loaded.node().locks().membership()),
            (vec![young], false)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn disjoint_creates_share_the_membership_write_lock() {
        let (locker, ctx) = init_tl_test().await;
        let ka = b"key-a".to_vec();
        let kb = same_leaf_sibling(&ka);
        let old = mk_tid(1, "old");
        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&old);
        ctx.monitor.begin_tx(&young);

        lock_ok(&locker, &old, &group_of(&ka, put_intent(&ka))).await;
        // The live creator of another key does not block this create (ADR-119).
        lock_ok(&locker, &young, &group_of(&kb, put_intent(&kb))).await;

        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let membership = loaded.node().locks().membership();
        assert_eq!(membership.lock_type(), LockType::Write);
        let mut expected = vec![old, young];
        expected.sort();
        assert_eq!(membership.holders(), expected.as_slice());
        assert_eq!(entry_of(&ctx, &ka).await.unwrap().lock_holders(), &[old]);
        assert_eq!(entry_of(&ctx, &kb).await.unwrap().lock_holders(), &[young]);
    }

    // Locks + commits `key` for `tx`, leaving the leaf entry holding the write
    // lock, so a later `write_back` publishes it. Returns the acquired handle.
    async fn lock_commit(locker: &Locker, ctx: &TlCtx, tx: &TxId, key: &[u8]) -> LockedTx {
        use glassdb_storage::transaction::{TxRecord, TxWrite};
        ctx.monitor.begin_tx(tx);
        let groups = group_of(key, put_intent(key));
        let proofs = lock_ok(locker, tx, &groups).await;
        let locked = LockedTx::from_proofs(groups, proofs).unwrap();
        let mut record = TxRecord::new(*tx, TxCommitStatus::Committed);
        record.writes = vec![TxWrite {
            key: logical_key(key),
            value: Arc::from(&b"v"[..]),
            deleted: false,
        }];
        ctx.monitor.commit_tx(record).await.unwrap();
        locked
    }

    // Two committed transactions writing *disjoint* keys of one leaf write back
    // concurrently. Write-backs never lock-conflict, so they merge into a single
    // CAS round (ADR-026) that publishes both current states and drops both holds.
    #[tokio::test(start_paused = true)]
    async fn concurrent_write_backs_share_one_cas() {
        // Gate is deferred so the un-gated lock+commit setup runs first.
        let (locker, ctx, log, gate) = gated_locker_with(false).await;
        let ka = b"key-a".to_vec();
        let kb = same_leaf_sibling(&ka);
        let leaf_path = root_path().to_string();

        let tx1 = mk_tid(1, "w1");
        let tx2 = mk_tid(2, "w2");
        seed_committed(&ctx, &ka, b"a").await;
        seed_committed(&ctx, &kb, b"b").await;
        let lt1 = lock_commit(&locker, &ctx, &tx1, &ka).await;
        let lt2 = lock_commit(&locker, &ctx, &tx2, &kb).await;

        // Gate only the write-back phase and count the stores it adds.
        let before = count_stores(&log, &leaf_path);
        gate.arm();
        let (l1, l2) = (locker.clone(), locker.clone());
        let (t1, t2) = (tx1, tx2);
        let h1 = tokio::spawn(async move { l1.keys().write_back(&t1, &lt1).await });
        let h2 = tokio::spawn(async move { l2.keys().write_back(&t2, &lt2).await });
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();
        h1.await.unwrap();
        h2.await.unwrap();

        assert_eq!(
            count_stores(&log, &leaf_path) - before,
            1,
            "two write-backs on one leaf share a single CAS"
        );
        let ea = entry_of(&ctx, &ka).await.unwrap();
        assert_eq!(ea.current.writer(), Some(&tx1));
        assert!(ea.lock_holders().is_empty());
        let eb = entry_of(&ctx, &kb).await.unwrap();
        assert_eq!(eb.current.writer(), Some(&tx2));
        assert!(eb.lock_holders().is_empty());
    }

    // A write-back reorders into a concurrent acquire round for the same leaf on
    // a disjoint key (ADR-026): one CAS both publishes the committer's current state and
    // installs the new acquirer's lock.
    #[tokio::test(start_paused = true)]
    async fn write_back_joins_acquire_round() {
        let (locker, ctx, log, gate) = gated_locker_with(false).await;
        let ka = b"key-a".to_vec();
        let kb = same_leaf_sibling(&ka);
        let leaf_path = root_path().to_string();

        let tx1 = mk_tid(1, "w1");
        let lt1 = lock_commit(&locker, &ctx, &tx1, &ka).await;
        let tx2 = mk_tid(2, "w2");
        ctx.monitor.begin_tx(&tx2);
        let g2 = group_of(&kb, put_intent(&kb));

        let before = count_stores(&log, &leaf_path);
        gate.arm();
        let (l1, l2) = (locker.clone(), locker.clone());
        let (t1, t2) = (tx1, tx2);
        // The write-back is the driver (parks in the gated load); the acquire
        // queues and is absorbed once the load returns.
        let hw = tokio::spawn(async move { l1.keys().write_back(&t1, &lt1).await });
        let ha = tokio::spawn(async move {
            l2.keys()
                .lock_leaves_at(&t2, &g2, false, Requirement::ANY)
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();
        hw.await.unwrap();
        assert!(matches!(
            ha.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));

        assert_eq!(
            count_stores(&log, &leaf_path) - before,
            1,
            "the write-back joins the acquire's CAS round"
        );
        assert_eq!(
            entry_of(&ctx, &ka).await.unwrap().current.writer(),
            Some(&tx1)
        );
        assert_eq!(
            entry_of(&ctx, &kb).await.unwrap().lock_holders(),
            std::slice::from_ref(&tx2)
        );
    }

    // Cancelling the inline write-back driver must hand a merged live acquire
    // to a new dedup owner. The committed write remains recoverable and a later
    // idempotent write-back can finish it.
    #[tokio::test(start_paused = true)]
    async fn cancelled_write_back_hands_off_a_merged_acquire() {
        let (locker, ctx, _log, gate) = write_gated_locker().await;
        let written_key = b"key-a".to_vec();
        let acquired_key = same_leaf_sibling(&written_key);
        seed_committed(&ctx, &written_key, b"old-a").await;
        seed_committed(&ctx, &acquired_key, b"old-b").await;

        let writer = mk_tid(1, "writer");
        let locked = Arc::new(lock_commit(&locker, &ctx, &writer, &written_key).await);
        let acquirer = mk_tid(2, "acquirer");
        ctx.monitor.begin_tx(&acquirer);
        let acquire_group = group_of(&acquired_key, put_intent(&acquired_key));

        gate.arm();
        let write_locker = locker.clone();
        let write_id = writer;
        let write_locked = locked.clone();
        let write_back = tokio::spawn(async move {
            write_locker
                .keys()
                .write_back(&write_id, &write_locked)
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        assert!(
            !write_back.is_finished(),
            "write-back must be the gated driver"
        );

        let acquire_locker = locker.clone();
        let acquire_id = acquirer;
        let acquire = tokio::spawn(async move {
            acquire_locker
                .keys()
                .lock_leaves_at(&acquire_id, &acquire_group, false, Requirement::ANY)
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        assert!(
            !acquire.is_finished(),
            "the acquire must be queued behind write-back"
        );

        write_back.abort();
        assert!(write_back.await.unwrap_err().is_cancelled());
        gate.release();

        let acquired = tokio::time::timeout(Duration::from_secs(1), acquire)
            .await
            .expect("cancelling write-back orphaned the merged acquire")
            .unwrap()
            .unwrap();
        assert!(matches!(acquired, LeafSetOutcome::Locked(_)));

        let written = entry_of(&ctx, &written_key).await.unwrap();
        assert_eq!(written.lock_holders(), std::slice::from_ref(&writer));
        assert_ne!(written.current.writer(), Some(&writer));
        assert_eq!(
            entry_of(&ctx, &acquired_key).await.unwrap().lock_holders(),
            std::slice::from_ref(&acquirer)
        );

        locker.keys().write_back(&writer, &locked).await;
        let written = entry_of(&ctx, &written_key).await.unwrap();
        assert!(written.lock_holders().is_empty());
        assert_eq!(written.current.writer(), Some(&writer));
    }

    // A write-back CAS can land immediately before its future is cancelled.
    // CachedStore must discard uncertain local knowledge, and replaying the
    // idempotent write-back must converge on the landed committed state.
    #[tokio::test]
    async fn cancelled_landed_write_back_is_recoverable() {
        let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let hook = HookBackend::new(memory);
        let (locker, ctx) = new_test_locker(hook.clone()).await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;

        let writer = mk_tid(1, "writer");
        let locked = Arc::new(lock_commit(&locker, &ctx, &writer, key).await);
        let landed = Arc::new(Notify::new());
        let leaf_path = root_path().to_string();
        hook.set_after({
            let landed = landed.clone();
            move |operation, outcome| {
                let park = matches!(operation, BackendOp::WriteIf { path, .. }
                    if *path == leaf_path)
                    && outcome.is_success();
                let landed = landed.clone();
                Box::pin(async move {
                    if park {
                        landed.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                })
            }
        });

        let task_locker = locker.clone();
        let task_writer = writer;
        let task_locked = locked.clone();
        let write_back = tokio::spawn(async move {
            task_locker
                .keys()
                .write_back(&task_writer, &task_locked)
                .await
        });
        landed.notified().await;
        write_back.abort();
        assert!(write_back.await.unwrap_err().is_cancelled());
        hook.clear_after();

        let entry = entry_of(&ctx, key).await.unwrap();
        assert!(entry.lock_holders().is_empty());
        assert_eq!(entry.current.writer(), Some(&writer));

        locker.keys().write_back(&writer, &locked).await;
        let entry = entry_of(&ctx, key).await.unwrap();
        assert!(entry.lock_holders().is_empty());
        assert_eq!(entry.current.writer(), Some(&writer));
    }

    // Two recovery releases for disjoint keys of one leaf batch into one CAS
    // round (ADR-026); neither publishes a value.
    #[tokio::test(start_paused = true)]
    async fn concurrent_releases_share_one_cas() {
        let (locker, ctx, log, gate) = gated_locker_with(false).await;
        let ka = b"key-a".to_vec();
        let kb = same_leaf_sibling(&ka);
        let leaf_path = root_path().to_string();

        let tx1 = mk_tid(1, "r1");
        let tx2 = mk_tid(2, "r2");
        ctx.monitor.begin_tx(&tx1);
        ctx.monitor.begin_tx(&tx2);
        seed_committed(&ctx, &ka, b"a").await;
        seed_committed(&ctx, &kb, b"b").await;
        lock_ok(&locker, &tx1, &group_of(&ka, put_intent(&ka))).await;
        lock_ok(&locker, &tx2, &group_of(&kb, put_intent(&kb))).await;

        let before = count_stores(&log, &leaf_path);
        gate.arm();
        let (l1, l2) = (locker.clone(), locker.clone());
        let (t1, t2) = (tx1, tx2);
        let path1 = root_path();
        let path2 = root_path();
        let h1 =
            tokio::spawn(
                async move { l1.keys().release_leaf(&t1, &path1, Requirement::ANY).await },
            );
        let h2 =
            tokio::spawn(
                async move { l2.keys().release_leaf(&t2, &path2, Requirement::ANY).await },
            );
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();
        h1.await.unwrap().unwrap();
        h2.await.unwrap().unwrap();

        assert_eq!(
            count_stores(&log, &leaf_path) - before,
            1,
            "two releases on one leaf share a single CAS"
        );
        // Both locks are gone; the seeded committed current states remain unchanged.
        assert!(
            entry_of(&ctx, &ka).await.unwrap().lock_holders().is_empty(),
            "first lock released"
        );
        assert!(
            entry_of(&ctx, &kb).await.unwrap().lock_holders().is_empty(),
            "second lock released"
        );
    }

    // ADR-028: two writers on the *same* key now share one CAS round. The
    // member evaluation visits the older first — it stages its lock — and the
    // younger, observing that live staged holder it cannot wound, emits `Wait`
    // and blocks (hold-and-wait). One store serves the round; the younger is not
    // wounded, it simply waits its turn.
    #[tokio::test(start_paused = true)]
    async fn same_key_writers_share_one_cas() {
        let (locker, ctx, log, gate) = gated_locker().await;
        let key = b"key";
        let old = mk_tid(1, "old");
        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&old);
        ctx.monitor.begin_tx(&young);

        let (lo, ly) = (locker.clone(), locker.clone());
        let (to, ty) = (old, young);
        let go = group_of(key, put_intent(key));
        let gy = group_of(key, put_intent(key));
        let ho = tokio::spawn(async move {
            lo.keys()
                .lock_leaves_at(&to, &go, false, Requirement::ANY)
                .await
        });
        let hy = tokio::spawn(async move {
            ly.keys()
                .lock_leaves_at(&ty, &gy, false, Requirement::ANY)
                .await
        });

        // Once both tasks are parked (driver in the gated load, the other queued),
        // release the load so the round evaluates both members.
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();

        // The older locks; the younger is left waiting on it, not wounded.
        assert!(matches!(
            ho.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        rt::sleep(Duration::from_millis(50)).await;
        assert!(!hy.is_finished(), "the younger waits for the older holder");

        let leaf_path = root_path().to_string();
        assert_eq!(
            count_stores(&log, &leaf_path),
            1,
            "same-key writers share a single CAS round"
        );
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().lock_holders(),
            std::slice::from_ref(&old)
        );
        assert_eq!(
            ctx.monitor.tx_status(&young).await.unwrap(),
            TxCommitStatus::Pending,
            "the younger is not wounded, only waiting"
        );

        // Drain the still-waiting younger so the test's spawned task does not leak.
        hy.abort();
        let _ = hy.await;
    }

    // ADR-028 regression (oldest-first planning): after the older releases its same-key
    // lock, the waiting younger makes progress and acquires — the member order
    // guarantees liveness without either transaction being wounded.
    #[tokio::test(start_paused = true)]
    async fn same_key_younger_proceeds_after_older_releases() {
        let (locker, ctx, log, gate) = gated_locker().await;
        let key = b"key";
        let old = mk_tid(1, "old");
        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&old);
        ctx.monitor.begin_tx(&young);

        let (lo, ly) = (locker.clone(), locker.clone());
        let (to, ty) = (old, young);
        let go = group_of(key, put_intent(key));
        let gy = group_of(key, put_intent(key));
        let ho = tokio::spawn(async move {
            lo.keys()
                .lock_leaves_at(&to, &go, false, Requirement::ANY)
                .await
        });
        let hy = tokio::spawn(async move {
            ly.keys()
                .lock_leaves_at(&ty, &gy, false, Requirement::ANY)
                .await
        });

        rt::sleep(Duration::from_millis(50)).await;
        gate.release();
        assert!(matches!(
            ho.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));

        // The older releases; the younger's hold-and-wait loop then re-acquires.
        locker
            .keys()
            .release_leaf(&old, &root_path(), Requirement::ANY)
            .await
            .unwrap();
        assert!(matches!(
            hy.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().lock_holders(),
            std::slice::from_ref(&young)
        );

        // A load per poll, but only three CAS stores: the older's acquire, the
        // older's release, then the younger's acquire. The younger's waiting
        // rounds stage nothing, so they add no stores.
        let leaf_path = root_path().to_string();
        assert_eq!(count_stores(&log, &leaf_path), 3);
    }

    // ADR-028 regression (equal priority): two same-priority writers on one key
    // never wound each other (that would livelock across renews). The
    // coordinator's round-local byte tiebreak picks one deterministic winner.
    // The loser waits until the winner releases, then proceeds. Both make progress.
    #[tokio::test(start_paused = true)]
    async fn equal_priority_same_key_one_winner_no_livelock() {
        let (locker, ctx, log, gate) = gated_locker().await;
        let key = b"key";
        // Same priority (order 1), distinct prefixes: `aaaa` < `bbbb` by the
        // coordinator's byte tiebreak, so `a` is the deterministic round winner.
        let a = mk_tid(1, "aaaa");
        let b = mk_tid(1, "bbbb");
        assert!(
            !a.older(&b) && !b.older(&a),
            "the two must be equal priority"
        );
        ctx.monitor.begin_tx(&a);
        ctx.monitor.begin_tx(&b);

        let (la, lb) = (locker.clone(), locker.clone());
        let (ta, tb) = (a, b);
        let ga = group_of(key, put_intent(key));
        let gb = group_of(key, put_intent(key));
        let ha = tokio::spawn(async move {
            la.keys()
                .lock_leaves_at(&ta, &ga, false, Requirement::ANY)
                .await
        });
        let hb = tokio::spawn(async move {
            lb.keys()
                .lock_leaves_at(&tb, &gb, false, Requirement::ANY)
                .await
        });

        rt::sleep(Duration::from_millis(50)).await;
        gate.release();

        // The tiebreak winner locks; the loser waits (not wounded).
        assert!(matches!(
            ha.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        rt::sleep(Duration::from_millis(50)).await;
        assert!(!hb.is_finished(), "the loser waits without being wounded");
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().lock_holders(),
            std::slice::from_ref(&a)
        );
        assert_eq!(
            ctx.monitor.tx_status(&b).await.unwrap(),
            TxCommitStatus::Pending
        );

        // After the winner releases, the loser proceeds: progress, no livelock.
        locker
            .keys()
            .release_leaf(&a, &root_path(), Requirement::ANY)
            .await
            .unwrap();
        assert!(matches!(
            hb.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().lock_holders(),
            std::slice::from_ref(&b)
        );

        // Three CAS stores: the winner's acquire, its release, then the loser's
        // acquire. The loser's waiting rounds stage nothing.
        let leaf_path = root_path().to_string();
        assert_eq!(count_stores(&log, &leaf_path), 3);
    }

    // ADR-028 regression (commute): a committed holder's write-back and another
    // transaction's acquire of the *same* key join one coordinator round with the
    // same result regardless of wound-wait member order — the write-back publishes
    // the committed current state and drops its hold, the acquirer ends holding the
    // lock over the help-forwarded value. Run both orderings to show it commutes.
    #[tokio::test(start_paused = true)]
    async fn release_and_acquire_same_key_commute() {
        for (wb_order, acq_order) in [(1u64, 2u64), (2u64, 1u64)] {
            let (locker, ctx, log, gate) = gated_locker_with(false).await;
            let key = b"key";
            let leaf_path = root_path().to_string();

            // A committed holder leaves its write lock held pending write-back.
            let committer = mk_tid(wb_order, "wb");
            let lt = lock_commit(&locker, &ctx, &committer, key).await;
            let acquirer = mk_tid(acq_order, "acq");
            ctx.monitor.begin_tx(&acquirer);
            let g = group_of(key, put_intent(key));

            let before = count_stores(&log, &leaf_path);
            gate.arm();
            let (lw, la) = (locker.clone(), locker.clone());
            let (cw, ca) = (committer, acquirer);
            let hw = tokio::spawn(async move { lw.keys().write_back(&cw, &lt).await });
            let ha = tokio::spawn(async move {
                la.keys()
                    .lock_leaves_at(&ca, &g, false, Requirement::ANY)
                    .await
            });
            rt::sleep(Duration::from_millis(50)).await;
            gate.release();
            hw.await.unwrap();
            assert!(matches!(
                ha.await.unwrap().unwrap(),
                LeafSetOutcome::Locked(_)
            ));

            assert_eq!(
                count_stores(&log, &leaf_path) - before,
                1,
                "write-back and acquire share one CAS (order {wb_order}/{acq_order})"
            );
            let e = entry_of(&ctx, key).await.unwrap();
            assert_eq!(
                e.lock_holders(),
                std::slice::from_ref(&acquirer),
                "the acquirer holds the lock (order {wb_order}/{acq_order})"
            );
            assert_eq!(
                e.current.writer(),
                Some(&committer),
                "the committed value is published (order {wb_order}/{acq_order})"
            );
        }
    }

    // One coordinated round publishes every member's staged change in a single
    // CAS (ADR-028), so the receipt of the lock CAS proves only the state that
    // round started from. A peer's create carried by that same CAS changes the
    // leaf's membership, which ADR-032 condition (a) must still catch.
    #[tokio::test(start_paused = true)]
    async fn a_peer_create_in_one_round_cannot_certify_a_scan() {
        let (locker, ctx, log, gate) = gated_locker_with(false).await;
        let leaf_path = root_path().to_string();
        let scanner = mk_tid(1, "scanner");
        let peer = mk_tid(2, "peer");
        ctx.monitor.begin_tx(&scanner);
        ctx.monitor.begin_tx(&peer);

        // The membership a scan of this leaf would have recorded.
        let loaded = ctx
            .nodes
            .load_leaf(&root_path(), Requirement::ANY)
            .await
            .unwrap();
        let observed = loaded.observation().clone();
        let observed_membership = loaded.node().locks().membership_generation();
        let barrier = ctx.timeline.currentness_barrier();

        // The gated leaf load keeps the round open, so the peer's create and
        // the scanner's own lock land in one CAS.
        let before = count_stores(&log, &leaf_path);
        gate.arm();
        let peer_lock = tokio::spawn({
            let (locker, peer) = (locker.clone(), peer);
            async move {
                let mut groups = group_of(b"phantom", put_intent(b"phantom"));
                for group in groups.values_mut() {
                    group.membership = LockType::Write;
                }
                locker
                    .keys()
                    .lock_leaves_at(&peer, &groups, false, Requirement::ANY)
                    .await
            }
        });
        let scanner_lock = tokio::spawn({
            let (locker, scanner) = (locker.clone(), scanner);
            async move {
                let groups = group_of(b"read", read_intent(b"read"));
                locker
                    .keys()
                    .lock_leaves_at(&scanner, &groups, false, Requirement::ANY)
                    .await
            }
        });
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();
        assert!(matches!(
            peer_lock.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        let LeafSetOutcome::Locked(proofs) = scanner_lock.await.unwrap().unwrap() else {
            panic!("the scanner's read lock must be acquired");
        };
        assert_eq!(
            count_stores(&log, &leaf_path) - before,
            1,
            "both transactions must share one leaf CAS"
        );

        let locked =
            LockedTx::from_proofs(group_of(b"read", read_intent(b"read")), proofs).unwrap();
        assert!(
            locked
                .groups
                .values()
                .any(|group| group.proof.evidence.validates(&observed, barrier)),
            "the shared CAS started from exactly the observed leaf state"
        );
        assert!(
            !locked.certifies_membership(&observed, observed_membership, barrier),
            "a create published by the same CAS leaves a membership the scan never saw"
        );
    }

    // `close` cancels new submissions; the dedup snapshot tracks only live
    // coordination, so it is empty while idle and after an uncontended lock.
    #[tokio::test]
    async fn close_cancels_new_locks_and_snapshot_tracks_idle() {
        let (locker, ctx) = init_tl_test().await;
        assert!(
            ctx.coord.dedup_snapshot().is_empty(),
            "no coordination while idle"
        );

        let tx = mk_tid(1, "tx");
        ctx.monitor.begin_tx(&tx);
        lock_ok(&locker, &tx, &group_of(b"key", put_intent(b"key"))).await;
        assert!(
            ctx.coord.dedup_snapshot().is_empty(),
            "an uncontended lock leaves no dedup key behind"
        );

        ctx.coord.close().await;
        let err = locker
            .keys()
            .lock_leaves_at(
                &tx,
                &group_of(b"key2", put_intent(b"key2")),
                false,
                Requirement::ANY,
            )
            .await;
        assert!(err.is_err(), "locking after close is cancelled");
    }

    // Dropping a waiting lock future mid-wait (the deadlock-timeout analog) must
    // not wedge the locker: the holder can still release and a fresh transaction
    // acquires the key without hanging.
    #[tokio::test(start_paused = true)]
    async fn dropped_waiter_leaves_locker_usable() {
        let (locker, ctx) = init_tl_test().await;
        let key = b"key";
        seed_committed(&ctx, key, b"v0").await;

        let old = mk_tid(1, "old");
        ctx.monitor.begin_tx(&old);
        lock_ok(&locker, &old, &group_of(key, put_intent(key))).await;

        let young = mk_tid(2, "young");
        ctx.monitor.begin_tx(&young);
        let l = locker.clone();
        let y = young;
        let g = group_of(key, put_intent(key));
        let waiting = tokio::spawn(async move {
            l.keys()
                .lock_leaves_at(&y, &g, false, Requirement::ANY)
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "younger blocks on the older holder");
        waiting.abort();
        let _ = waiting.await;

        locker
            .keys()
            .release_leaf(&old, &root_path(), Requirement::ANY)
            .await
            .unwrap();
        let other = mk_tid(3, "other");
        ctx.monitor.begin_tx(&other);
        lock_ok(&locker, &other, &group_of(key, put_intent(key))).await;
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().lock_holders(),
            std::slice::from_ref(&other)
        );
    }

    /// Stores the root leaf with `holders` as membership readers, and their
    /// records with `status` through a store that the locker's monitor does
    /// not share, so that the monitor knows none of these statuses.
    async fn seed_membership_readers(
        ctx: &TlCtx,
        backend: Arc<dyn Backend>,
        holders: &[TxId],
        status: TxCommitStatus,
    ) {
        use glassdb_storage::transaction::TxRecord;
        let peer = AssemblyFixture::new(
            backend,
            DbPrefix::try_from("test").unwrap(),
            &EngineConfig::default(),
        );
        let mut root = Node::leaf(LeafBody::new());
        for holder in holders {
            root.locks_mut().add_membership_reader(*holder);
            peer.tx_records
                .set(&TxRecord::new(*holder, status))
                .await
                .unwrap();
        }
        replace_root(ctx, &root).await;
    }

    fn reader_ids(count: u64) -> Vec<TxId> {
        (0..count)
            .map(|index| mk_tid(10 + index, &format!("r{index}")))
            .collect()
    }

    fn tx_record_reads(log: &OpLog) -> usize {
        log.lock()
            .unwrap()
            .iter()
            .filter(|op| op.op == "read" && op.path.contains("/_t/"))
            .count()
    }

    // Scans that are wounded and replay leave their old identities as
    // membership readers. A membership writer must give each one a final
    // status before its CAS, so it reads their records in parallel, with a
    // bound. Read sequentially, hundreds of them made the CAS lose to new
    // readers every time.
    #[tokio::test]
    async fn a_membership_writer_resolves_stale_readers_in_bounded_waves() {
        let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let hooked = HookBackend::new(memory.clone());
        let gate = BatchGate::install(&hooked, GateKind::Read);
        // See `batch_gated_locker` for the zero window.
        let (locker, ctx) = new_test_locker_with_window(
            hooked,
            NodeSizePolicy::default(),
            NonZeroUsize::MIN,
            Duration::ZERO,
        )
        .await;
        let readers = reader_ids(40);
        seed_membership_readers(&ctx, memory, &readers, TxCommitStatus::BlindWounded).await;
        let writer = mk_tid(1, "writer");
        ctx.monitor.begin_tx(&writer);

        gate.arm();
        let groups = group_of(b"new", put_intent(b"new"));
        let (outcome, widths) = operation_widths(
            locker
                .keys()
                .lock_leaves_at(&writer, &groups, false, Requirement::ANY),
            &gate,
        )
        .await;

        gate.armed.store(false, Ordering::SeqCst);

        assert!(matches!(outcome.unwrap(), LeafSetOutcome::Locked(_)));
        assert_eq!(widths, vec![16, 16, 8]);
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(loaded.node().locks().membership().holders(), &[writer]);
    }

    // The holders of a membership read lock leave it only when a membership
    // writer removes them. A new reader removes the ones that it already
    // knows to be final in its own CAS, without a record read, so that the
    // lock does not grow while no writer gets in.
    #[tokio::test]
    async fn a_new_membership_reader_removes_holders_known_to_be_final() {
        let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let recorder = Arc::new(RecordingBackend::new(memory.clone()));
        let log = recorder.log();
        let (locker, ctx) = new_test_locker(recorder).await;
        let stale = reader_ids(3);
        let live = mk_tid(20, "live");
        let mut holders = stale.clone();
        holders.push(live);
        seed_membership_readers(&ctx, memory, &stale, TxCommitStatus::BlindWounded).await;
        let mut root = Node::leaf(LeafBody::new());
        for holder in &holders {
            root.locks_mut().add_membership_reader(*holder);
        }
        replace_root(&ctx, &root).await;
        for holder in &stale {
            assert!(ctx.monitor.tx_status(holder).await.unwrap().is_final());
        }
        let reader = mk_tid(1, "reader");
        ctx.monitor.begin_tx(&reader);
        log.lock().unwrap().clear();

        let mut groups = group_of_intents(Vec::new());
        groups.get_mut(&root_path()).unwrap().membership = LockType::Read;
        lock_ok(&locker, &reader, &groups).await;

        assert_eq!(tx_record_reads(&log), 0);
        let loaded = ctx
            .nodes
            .load_leaf(
                &root_path(),
                Requirement::after(ctx.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let mut expected = vec![live, reader];
        expected.sort();
        assert_eq!(loaded.node().locks().membership().holders(), expected);
    }

    // While a membership writer must wait for an older reader, wounding a
    // younger reader gains nothing: the wait makes the writer resolve all
    // readers again, and the younger one can finish in the meantime.
    #[tokio::test(start_paused = true)]
    async fn a_membership_writer_that_must_wait_wounds_no_reader() {
        let (locker, ctx) = init_tl_test().await;
        let older = mk_tid(1, "older");
        let writer = mk_tid(2, "writer");
        let younger = mk_tid(3, "younger");
        for id in [older, writer, younger] {
            ctx.monitor.begin_tx(&id);
        }
        let mut scan = group_of_intents(Vec::new());
        scan.get_mut(&root_path()).unwrap().membership = LockType::Read;
        lock_ok(&locker, &older, &scan).await;
        lock_ok(&locker, &younger, &scan).await;

        let waiting = tokio::spawn({
            let locker = locker.clone();
            let groups = group_of(b"new", put_intent(b"new"));
            async move {
                locker
                    .keys()
                    .lock_leaves_at(&writer, &groups, false, Requirement::ANY)
                    .await
            }
        });
        // Wait less than the first lease refresh (half the pending timeout),
        // so that the readers still have no pending record and the wound of
        // the younger one is blind.
        rt::sleep(ProtocolTiming::simulation().pending_timeout() / 4).await;

        assert!(!waiting.is_finished());
        assert_eq!(
            ctx.monitor.tx_status(&younger).await.unwrap(),
            TxCommitStatus::Pending
        );
        ctx.monitor.abort_owned_tx(&older).await.unwrap();
        assert!(matches!(
            waiting.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));
        assert_eq!(
            ctx.monitor.tx_status(&younger).await.unwrap(),
            TxCommitStatus::BlindWounded
        );
    }
}
