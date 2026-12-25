//! Shared node-lock policy for leaf mutations and structural operations.
//!
//! The leaf coordinator owns the shared transaction mutation protocol. This
//! module owns the wound-wait transitions applied to membership locks, the
//! full-node quiescing sequence required before a split or a merge closes the
//! structural gate, and the acquisition and release of structural gates.

use std::collections::BTreeMap;
use std::future::ready;

use async_trait::async_trait;
use glassdb_concurr::{join_all_bounded, map_all_bounded};
use glassdb_data::{CollectionAddress, LogicalKey, NodeId, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxLock};
use glassdb_storage::{
    CasRetries, Converged, CurrentState, Decision, Fenced, LeafEntry, LeafObservation, LockType,
    Node, NodeLocks, NodeStore, Requirement, StorageError,
};

use crate::error::TransError;
use crate::holder_wait::{Reclaim, RequesterWait};
use crate::key_state_resolver::HOLDER_RESOLUTION_PARALLELISM;
use crate::key_state_resolver::KeyStateResolver;
use crate::leaf_coord::{
    CoordinatedOutcome, LeafCoordinator, LeafOperation, MemberOutcome, MemberPolicy, OwnedLeaf,
    ResolveCtx, StageAdmission, StageDraft, StagedLeaf, Step,
};
use crate::monitor::Monitor;

/// Bounded compare-and-swap attempts on one contended structural node. When
/// they run out, the caller stops its step, and a later sweep, recovery
/// attempt, or GC pass tries again.
pub(crate) const NODE_CAS_ATTEMPTS: usize = 8;

/// Wound-wait policy over one node's structural gate and membership lock.
pub(crate) struct NodeLockReconciler<'a> {
    key_state: &'a KeyStateResolver,
    monitor: &'a Monitor,
    holders: RequesterWait<'a>,
    id: &'a TxId,
    acquisition: GateAcquisition,
}

/// How an operation treats live holders of the node locks that block it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GateAcquisition {
    /// Wounds younger holders and waits for older ones (ADR-044).
    WoundWait,
    /// Neither waits nor wounds: any live holder stops the operation. Merges
    /// are optional maintenance and must not abort transactions (ADR-073). A
    /// direct commit leaves live holders to the locked commit (ADR-061).
    Polite,
}

/// What a transaction does with the key membership of one leaf.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MembershipAccess {
    /// Reads the key membership with a scan. Shares the lock with readers.
    Read,
    /// Creates or deletes keys. Shares the lock with writers (ADR-119).
    Write,
    /// Scans and creates or deletes keys. Holds the lock exclusively, so that
    /// no other writer changes the key membership that the scan read.
    ReadWrite,
}

/// What keeps a structural gate from being installed.
pub(crate) enum GateBlocker {
    /// A live holder that the operation must wait for.
    Holder(TxId),
    /// A merge reservation, which only its structural intent can remove
    /// (ADR-073).
    MergeReservation,
}

impl<'a> NodeLockReconciler<'a> {
    pub(crate) fn new(key_state: &'a KeyStateResolver, monitor: &'a Monitor, id: &'a TxId) -> Self {
        Self::with_acquisition(key_state, monitor, id, GateAcquisition::WoundWait)
    }

    pub(crate) fn with_acquisition(
        key_state: &'a KeyStateResolver,
        monitor: &'a Monitor,
        id: &'a TxId,
        acquisition: GateAcquisition,
    ) -> Self {
        Self {
            key_state,
            monitor,
            holders: monitor.holder_wait().of(id),
            id,
            acquisition,
        }
    }

    /// Quiesces the staged leaf of `draft` and closes its structural gate.
    /// The result and `draft` are as after [`Self::quiesce_leaf`].
    pub(crate) async fn gate_leaf(
        &self,
        draft: &mut StageDraft<'_>,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<GateBlocker>, TransError> {
        let blocker = self.quiesce_leaf(draft, collection, requirement).await?;
        if blocker.is_none() {
            draft.locks_mut().set_structural_gate(*self.id);
        }
        Ok(blocker)
    }

    /// Quiesces the staged leaf of `draft`: help-forwards or removes each
    /// foreign holder of its entries and node locks. `draft` gets the changed
    /// entries and locks. When the result is a blocker, `draft` can hold part
    /// of these changes, and the caller must discard it.
    ///
    /// The entries and the locks change together, because a membership writer
    /// leaves the membership lock only with its key locks (ADR-077).
    ///
    /// The draft is a candidate for CAS against the staged observation, not
    /// proof that the stored node is quiescent. With `ANY`, a stale Pending
    /// status must lead to waiting or a durable wound; final decisions are
    /// stable.
    async fn quiesce_leaf(
        &self,
        draft: &mut StageDraft<'_>,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<GateBlocker>, TransError> {
        let staged = draft.staged();
        let entries = match self
            .quiesce_entries(collection, staged.entries(), requirement)
            .await?
        {
            QuiescedEntries::Ready(entries) => entries,
            QuiescedEntries::Wait(holder) => return Ok(Some(GateBlocker::Holder(holder))),
        };
        for (key, entry) in entries {
            if staged.entry(&key) != Some(&entry) {
                draft.put(key, entry);
            }
        }
        self.quiesce_locks(draft.locks_mut()).await
    }

    /// Resolves every entry and removes holders this structural operation can
    /// reclaim before closing the node's structural gate.
    async fn quiesce_entries(
        &self,
        collection: &CollectionAddress,
        entries: &BTreeMap<Vec<u8>, LeafEntry>,
        requirement: Requirement,
    ) -> Result<QuiescedEntries, TransError> {
        let mut resolved_entries = BTreeMap::new();
        let entries: Vec<_> = entries.iter().collect();
        // The other operations on the leaf wait meanwhile, and a leaf can have
        // a holder on each of its many entries, so the entries resolve in
        // parallel. A group ends before the next one starts, so that a holder
        // to wait for stops the work early.
        for group in entries.chunks(HOLDER_RESOLUTION_PARALLELISM.get()) {
            let resolving: Vec<_> = group
                .iter()
                .map(|(key, entry)| {
                    let key = LogicalKey::new(collection.clone(), key);
                    async move {
                        self.key_state
                            .resolve_holders(&key, Some(entry), Some(self.id), requirement)
                            .await
                    }
                })
                .collect();
            let resolutions = join_all_bounded(resolving, HOLDER_RESOLUTION_PARALLELISM).await;
            for ((key, entry), resolved) in group.iter().copied().zip(resolutions) {
                let resolved = resolved?;
                for holder in &resolved.pending {
                    if matches!(self.reclaim(holder).await?, Reclaim::Wait) {
                        return Ok(QuiescedEntries::Wait(*holder));
                    }
                }
                let mut quiesced = entry.clone();
                quiesced.current = resolved.resolved_current(Some(entry));
                for holder in quiesced.lock_holders().to_vec() {
                    if &holder != self.id {
                        quiesced.release_lock(&holder);
                    }
                }
                resolved_entries.insert(key.clone(), quiesced);
            }
        }
        Ok(QuiescedEntries::Ready(resolved_entries))
    }

    /// Admits an ordinary node rewrite by proving the gate absent in the state
    /// that will be conditionally replaced.
    ///
    /// A live gate has priority over new traffic. A gate whose holder has a final status can be
    /// removed by this same CAS: if its structural write was still in flight,
    /// only one of the two CASes can land.
    pub(crate) async fn admit_non_structural(
        &self,
        locks: &mut NodeLocks,
    ) -> Result<Option<TxId>, TransError> {
        if let Some(holder) = self.reconcile_drop_intent(locks).await? {
            return Ok(Some(holder));
        }
        let Some(holder) = locks.structural_gate().holders().first().cloned() else {
            return Ok(None);
        };
        if &holder == self.id {
            return Ok(Some(holder));
        }
        if self.monitor.tx_status(&holder).await?.is_final() {
            locks.remove_structural_gate(&holder);
            return Ok(None);
        }
        Ok(Some(holder))
    }

    /// Closes the structural gate in `locks` after quiescing membership
    /// holders. An index node needs only this. For a leaf, use
    /// [`Self::gate_leaf`]: its quiesced entries have no key lock of the
    /// membership holders removed here.
    ///
    /// Returns what blocks the gate, or leaves both node-lock scopes free of
    /// foreign holders with a final status, with a structural gate installed
    /// for this operation.
    pub(crate) async fn gate_locks(
        &self,
        locks: &mut NodeLocks,
    ) -> Result<Option<GateBlocker>, TransError> {
        let blocker = self.quiesce_locks(locks).await?;
        if blocker.is_none() {
            locks.set_structural_gate(*self.id);
        }
        Ok(blocker)
    }

    /// Removes the holders in `locks` that block a structural gate of this
    /// operation, or returns what still blocks it.
    async fn quiesce_locks(
        &self,
        locks: &mut NodeLocks,
    ) -> Result<Option<GateBlocker>, TransError> {
        if let Some(holder) = self.reconcile_drop_intent(locks).await? {
            return Ok(Some(GateBlocker::Holder(holder)));
        }
        if locks.merge_reservation().is_some() {
            return Ok(Some(GateBlocker::MergeReservation));
        }
        if locks.structural_gate().contains(self.id) {
            self.prune_final_membership(locks).await?;
            return Ok(None);
        }
        for holder in locks.structural_gate().holders().to_vec() {
            match self.monitor.tx_status(&holder).await? {
                TxCommitStatus::Pending => {
                    if matches!(self.reclaim(&holder).await?, Reclaim::Wait) {
                        return Ok(Some(GateBlocker::Holder(holder)));
                    }
                }
                // The CAS on the node checks that the gate is current.
                TxCommitStatus::Committed
                | TxCommitStatus::Aborted
                | TxCommitStatus::Wounded
                | TxCommitStatus::BlindWounded => {}
            }
            locks.remove_structural_gate(&holder);
        }
        locks.remove_membership_holder(self.id);
        let holders = self.foreign_membership_holders(locks);
        if let Reclaimed::Wait(holder) = self.reclaim_holders(&holders).await? {
            return Ok(Some(GateBlocker::Holder(holder)));
        }
        for holder in &holders {
            locks.remove_membership_holder(holder);
        }
        Ok(None)
    }

    async fn reconcile_drop_intent(
        &self,
        locks: &mut NodeLocks,
    ) -> Result<Option<TxId>, TransError> {
        let Some(holder) = locks.drop_intent().cloned() else {
            return Ok(None);
        };
        if &holder == self.id {
            return Ok(None);
        }
        match self.monitor.tx_status(&holder).await? {
            TxCommitStatus::Committed => Err(TransError::StaleCollection),
            // The CAS on the node checks that it is current. GC deletes the
            // nodes of a dropped collection before the record of the drop, so a
            // current node holds no committed drop of a blind-wounded holder.
            TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded => {
                locks.release_drop_intent(&holder);
                Ok(None)
            }
            TxCommitStatus::Pending => match self.reclaim(&holder).await? {
                Reclaim::Wounded => {
                    locks.release_drop_intent(&holder);
                    Ok(None)
                }
                Reclaim::Wait => Ok(Some(holder)),
            },
        }
    }

    /// Acquires the requested membership lock in `draft`, returning a holder
    /// to wait for.
    ///
    /// A membership writer that this removes puts the release of its key
    /// locks into `draft` (see [`Self::remove_membership_writers`]). The keys
    /// of `collection` resolve at `requirement`.
    pub(crate) async fn acquire_membership(
        &self,
        draft: &mut StageDraft<'_>,
        access: MembershipAccess,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<TxId>, TransError> {
        let membership = draft.locks().membership();
        let writers = membership.lock_type() == LockType::Write;
        let writer = writers && membership.contains(self.id);
        let exclusive = writer && membership.is_exclusive();
        let access = match access {
            // A writer that also reads the key membership must exclude the
            // other writers (ADR-119).
            MembershipAccess::Read if writer => MembershipAccess::ReadWrite,
            access => access,
        };
        match access {
            MembershipAccess::Read => {
                if writers
                    && let Some(holder) = self
                        .clear_membership(draft, collection, requirement)
                        .await?
                {
                    return Ok(Some(holder));
                }
                let locks = draft.locks_mut();
                self.prune_known_final_readers(locks);
                locks.add_membership_reader(*self.id);
            }
            MembershipAccess::Write if writer => {}
            MembershipAccess::Write => {
                if let Some(holder) = self
                    .admit_membership_writer(draft, collection, requirement)
                    .await?
                {
                    return Ok(Some(holder));
                }
                draft.locks_mut().add_membership_writer(*self.id);
            }
            MembershipAccess::ReadWrite if exclusive => {}
            MembershipAccess::ReadWrite => {
                if let Some(holder) = self
                    .clear_membership(draft, collection, requirement)
                    .await?
                {
                    return Ok(Some(holder));
                }
                draft.locks_mut().set_membership_exclusive(*self.id);
            }
        }
        Ok(None)
    }

    /// Prepares `draft` for a change of the key membership by this
    /// transaction, or returns a holder to wait for.
    ///
    /// Writers share the membership lock (ADR-119), so only foreign readers
    /// and a foreign exclusive holder block the change. The foreign writers
    /// with a final status leave the lock in the same CAS, with their key
    /// locks. The live ones stay.
    async fn admit_membership_writer(
        &self,
        draft: &mut StageDraft<'_>,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<TxId>, TransError> {
        let membership = draft.locks().membership();
        if membership.lock_type() != LockType::Write || membership.is_exclusive() {
            return self.clear_membership(draft, collection, requirement).await;
        }
        let holders = self.foreign_membership_holders(draft.locks());
        let statuses = self.holder_statuses(&holders).await?;
        let removed: Vec<(TxId, bool)> = holders
            .into_iter()
            .zip(statuses)
            .filter(|(_, status)| status.is_final())
            .map(|(holder, status)| (holder, status == TxCommitStatus::Committed))
            .collect();
        self.remove_membership_writers(&removed, draft, collection, requirement)
            .await?;
        Ok(None)
    }

    /// Admits a publication that takes no node lock, returning a holder that
    /// blocks it. The caller admits it first with `admit_non_structural`.
    ///
    /// It removes holders with a final status from the node locks of `draft`.
    /// When the publication changes the key membership, the membership lock
    /// must have no live reader and no live exclusive holder. Live writers
    /// share the lock with it (ADR-119), and a membership writer that this
    /// removes puts the release of its key locks into `draft`. Otherwise, the publication does not wait
    /// for readers, and its own CAS removes the ones known to be final. The
    /// keys of `collection` resolve at `requirement`.
    pub(crate) async fn admit_publication(
        &self,
        draft: &mut StageDraft<'_>,
        collection: &CollectionAddress,
        requirement: Requirement,
        changes_membership: bool,
    ) -> Result<Option<TxId>, TransError> {
        if changes_membership {
            return self
                .admit_membership_writer(draft, collection, requirement)
                .await;
        }
        self.prune_known_final_readers(draft.locks_mut());
        Ok(None)
    }

    /// Removes each `(holder, committed)`, which has a final status, from the
    /// membership lock of `draft`, and puts into `draft` the release of its
    /// write locks and create locks in the staged leaf. A committed holder is
    /// help-forwarded on these keys. Keys that `draft` already changes no
    /// longer name the holder.
    ///
    /// A holder leaves the membership write lock only together with these key
    /// locks, so that a key lock outside the membership lock never changes the
    /// key membership (ADR-077). The leaf write rejects any other removal. The
    /// committed states resolve in parallel.
    async fn remove_membership_writers(
        &self,
        removed: &[(TxId, bool)],
        draft: &mut StageDraft<'_>,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<(), TransError> {
        let mut releases = Vec::new();
        if draft.locks().membership().lock_type() == LockType::Write {
            for (holder, committed) in removed {
                for (key, entry) in draft.staged().entries() {
                    if matches!(entry.lock_type(), LockType::Write | LockType::Create)
                        && entry.is_locked_by(holder)
                        && !draft.drafts(key)
                    {
                        releases.push((*holder, *committed, key.clone(), entry.clone()));
                    }
                }
            }
        }
        let released = map_all_bounded(
            releases,
            HOLDER_RESOLUTION_PARALLELISM,
            |(holder, committed, key, entry)| async move {
                let mut released = entry.clone();
                if committed {
                    released.current = self
                        .committed_current(&holder, &key, &entry, collection, requirement)
                        .await?;
                }
                released.release_lock(&holder);
                Ok::<_, TransError>((key, released))
            },
        )
        .await;
        for result in released {
            let (key, entry) = result?;
            draft.put(key, entry);
        }
        for (holder, _) in removed {
            draft.locks_mut().remove_membership_holder(holder);
        }
        Ok(())
    }

    /// Reads the status of each holder, in order, with bounded parallelism.
    async fn holder_statuses(&self, holders: &[TxId]) -> Result<Vec<TxCommitStatus>, TransError> {
        let monitor = self.monitor;
        map_all_bounded(
            holders.iter().copied(),
            HOLDER_RESOLUTION_PARALLELISM,
            |holder| async move { monitor.tx_status(&holder).await },
        )
        .await
        .into_iter()
        .collect()
    }

    /// Returns the current state that the committed `holder` leaves in `entry`.
    async fn committed_current(
        &self,
        holder: &TxId,
        key: &[u8],
        entry: &LeafEntry,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<CurrentState, TransError> {
        let resolved = self
            .key_state
            .resolve_holders(
                &LogicalKey::new(collection.clone(), key),
                Some(entry),
                Some(self.id),
                requirement,
            )
            .await?;
        // A committed status is final, so a pending result means the holder
        // was not the one resolved. Releasing its lock then would lose its
        // write.
        if !resolved.pending.is_empty() {
            return Err(TransError::other(format!(
                "committed membership holder {holder} resolved as pending"
            )));
        }
        Ok(resolved.resolved_current(Some(entry)))
    }

    /// Removes membership holders with a final status after their entry state was
    /// reconciled. A holder with a missing record stays pending until the
    /// monitor wounds it after the missing-transaction grace period.
    async fn prune_final_membership(&self, locks: &mut NodeLocks) -> Result<(), TransError> {
        let holders = self.foreign_membership_holders(locks);
        let statuses = self.holder_statuses(&holders).await?;
        for (holder, status) in holders.iter().zip(statuses) {
            if status.is_final() {
                locks.remove_membership_holder(holder);
            }
        }
        Ok(())
    }

    /// Removes the shared membership holders whose final status this database
    /// instance already knows, without backend I/O. A shared holder cannot
    /// change the key membership, so its removal needs no help-forward. The
    /// holders stay otherwise, so that a reader does not resolve the holders of
    /// other readers, but the CAS that adds this reader also removes stale ones.
    fn prune_known_final_readers(&self, locks: &mut NodeLocks) {
        if locks.membership().lock_type() != LockType::Read {
            return;
        }
        for holder in self.foreign_membership_holders(locks) {
            if self.monitor.known_final_status(&holder).is_some() {
                locks.remove_membership_holder(&holder);
            }
        }
    }

    fn foreign_membership_holders(&self, locks: &NodeLocks) -> Vec<TxId> {
        locks
            .membership()
            .holders()
            .iter()
            .filter(|holder| *holder != self.id)
            .copied()
            .collect()
    }

    /// Removes every foreign membership holder, reclaiming live ones under
    /// [`GateAcquisition`], or returns a holder to wait for.
    async fn clear_membership(
        &self,
        draft: &mut StageDraft<'_>,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<TxId>, TransError> {
        let holders = self.foreign_membership_holders(draft.locks());
        let statuses = match self.reclaim_holders(&holders).await? {
            Reclaimed::Final(statuses) => statuses,
            Reclaimed::Wait(holder) => return Ok(Some(holder)),
        };
        let removed: Vec<(TxId, bool)> = holders.into_iter().zip(statuses).collect();
        self.remove_membership_writers(&removed, draft, collection, requirement)
            .await?;
        Ok(None)
    }

    /// Gives every holder a final status, or returns a holder to wait for.
    ///
    /// It does not wound live holders when it must wait for another one,
    /// because the wait makes the caller resolve all holders again. A status
    /// read can still wound a holder whose lease expired.
    async fn reclaim_holders(&self, holders: &[TxId]) -> Result<Reclaimed, TransError> {
        let statuses = self.holder_statuses(holders).await?;
        let mut pending = Vec::new();
        for (holder, status) in holders.iter().zip(&statuses) {
            match status {
                TxCommitStatus::Pending if !self.may_wound(holder) => {
                    return Ok(Reclaimed::Wait(*holder));
                }
                TxCommitStatus::Pending => pending.push(*holder),
                TxCommitStatus::Committed
                | TxCommitStatus::Aborted
                | TxCommitStatus::Wounded
                | TxCommitStatus::BlindWounded => {}
            }
        }
        let reclaimed = map_all_bounded(
            pending,
            HOLDER_RESOLUTION_PARALLELISM,
            |holder| async move { (holder, self.reclaim(&holder).await) },
        )
        .await;
        for (holder, reclaimed) in reclaimed {
            match reclaimed? {
                // The holder committed before the wound landed.
                Reclaim::Wait => return Ok(Reclaimed::Wait(holder)),
                // The wound fences a later commit of the holder. A blind wound
                // can follow a reclaimed commit, but the node CAS proves that
                // the node is current, and GC deleted that record only after no
                // current object referred to the holder (ADR-104).
                Reclaim::Wounded => {}
            }
        }
        Ok(Reclaimed::Final(
            statuses
                .into_iter()
                .map(|status| status == TxCommitStatus::Committed)
                .collect(),
        ))
    }

    fn may_wound(&self, holder: &TxId) -> bool {
        self.acquisition == GateAcquisition::WoundWait && self.id.older(holder)
    }

    async fn reclaim(&self, holder: &TxId) -> Result<Reclaim, TransError> {
        match self.acquisition {
            GateAcquisition::WoundWait => self.holders.wound(holder).await,
            GateAcquisition::Polite => Ok(Reclaim::Wait),
        }
    }
}

/// Acquires and releases the structural gates of leaves and index nodes.
#[derive(Clone)]
pub(crate) struct GateLocker {
    nodes: NodeStore,
    /// The shared leaf-mutation mechanism, which gates a leaf in a
    /// coordinator round.
    coord: LeafCoordinator,
    key_state: KeyStateResolver,
    monitor: Monitor,
}

impl GateLocker {
    pub(crate) fn new(
        nodes: NodeStore,
        coord: LeafCoordinator,
        key_state: KeyStateResolver,
        monitor: Monitor,
    ) -> Self {
        Self {
            nodes,
            coord,
            key_state,
            monitor,
        }
    }

    /// Acquires a source node's structural gate. A leaf, including the fixed
    /// root while it is a leaf, joins the shared coordinator round. An index
    /// uses the direct structural CAS path.
    pub(crate) async fn acquire_gate(
        &self,
        collection: &CollectionAddress,
        node_id: Option<&NodeId>,
        id: &TxId,
        acquisition: GateAcquisition,
    ) -> Result<Option<(Node, LeafObservation)>, TransError> {
        let path = ObjectPath::tree_node(collection, node_id);
        // This read only selects the acquisition path. A missing root only
        // delays the work, so it needs no proof. Publication still needs the
        // gated observation and a source CAS.
        let (node, _) = match self.nodes.load_node_at(&path, Requirement::ANY).await {
            Ok(loaded) => loaded,
            Err(StorageError::NotFound) if node_id.is_none() => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if node.as_leaf().is_some() {
            return self.acquire_leaf_gate(&path, id, acquisition).await;
        }
        self.acquire_index_gate(&path, id, acquisition).await
    }

    /// Runs `work` alone in the queue of the leaf at `path`, on the leaf that
    /// `id` could gate now (ADR-128).
    ///
    /// `work` gets the leaf without foreign holders, and with the membership
    /// generation that a gate gives it. These changes are not stored. `work`
    /// stores them with its CAS, and must not store a gate.
    ///
    /// Returns `None`, without a start of `work`, if a holder or a merge
    /// reservation blocks the gate, if the stored leaf has a gate, or if the
    /// coordinator shut down. Recovery reads a gate at the revision that an
    /// intent records as the gate of the worker of that intent.
    pub(crate) async fn with_quiet_leaf<T, Fut>(
        &self,
        path: &ObjectPath,
        id: &TxId,
        work: impl FnOnce(OwnedLeaf) -> Fut,
    ) -> Result<Option<T>, TransError>
    where
        Fut: Future<Output = T>,
    {
        let alone = self.coord.run_alone(path, |leaf| async {
            match self.quiet_leaf(leaf, id).await? {
                Some(leaf) => Ok(Some(work(leaf).await)),
                None => Ok(None),
            }
        });
        alone.await?.unwrap_or(Ok(None))
    }

    /// Clears the holders of `leaf` for `id`, in memory only. The leaf can be
    /// stale, but a `None` only delays the work of the caller.
    async fn quiet_leaf(
        &self,
        mut leaf: OwnedLeaf,
        id: &TxId,
    ) -> Result<Option<OwnedLeaf>, TransError> {
        let reconciler = NodeLockReconciler::new(&self.key_state, &self.monitor, id);
        let mut requirement = Requirement::ANY;
        for _ in 0..NODE_CAS_ATTEMPTS {
            let staged = leaf.staged();
            if !staged.locks().structural_gate().holders().is_empty() {
                return Ok(None);
            }
            let mut draft = staged.draft();
            let collection = leaf_collection(leaf.observation().path())?;
            match reconciler
                .quiesce_leaf(&mut draft, collection, requirement)
                .await
            {
                Ok(None) => {
                    // As a gate does, so that an absorb that recorded the
                    // earlier generation stops (ADR-073).
                    draft.locks_mut().advance_membership_generation();
                    leaf.apply(draft);
                    return Ok(Some(leaf));
                }
                Ok(Some(_)) => return Ok(None),
                // As in a round with members: the leaf is older than a
                // transaction record that it refers to.
                Err(TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    leaf = leaf.reload(requirement).await?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    /// Removes the structural gate of `id` from the node `node_id` of
    /// `collection`. Returns whether a CAS removed it.
    ///
    /// A state without the gate ends the release only if it satisfies
    /// `proof`. [`Requirement::ANY`] is enough when this cache holds a state
    /// with the gate: the caller acquired it here, or completed a read through
    /// this cache that showed it. A worker must not acquire the gate again
    /// after its release.
    pub(crate) async fn release_gate(
        &self,
        collection: &CollectionAddress,
        node_id: Option<&NodeId>,
        id: &TxId,
        proof: Requirement,
    ) -> Result<bool, TransError> {
        let released = self
            .nodes
            .converge(
                &ObjectPath::tree_node(collection, node_id),
                proof,
                CasRetries::Bounded(NODE_CAS_ATTEMPTS),
                |mut node, _| {
                    ready(Ok::<_, TransError>(
                        if node.locks_mut().remove_structural_gate(id) {
                            Decision::Write(node, ())
                        } else {
                            Decision::Done(())
                        },
                    ))
                },
            )
            .await?
            .or_unavailable()?;
        match released {
            Converged::Written { .. } => Ok(true),
            Converged::Done(()) => Ok(false),
            Converged::Missing => Err(StorageError::NotFound.into()),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    /// Removes each structural gate in `locks` that `id` holds, with
    /// `requirement` as proof (ADR-117). Returns whether a CAS removed a gate.
    pub(crate) async fn release(
        &self,
        id: &TxId,
        locks: &[TxLock],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let mut released = false;
        // Each holder lists at most one gate, so the gates need no parallel
        // release.
        for lock in locks {
            let TxLock::StructuralGate { collection, node } = lock else {
                continue;
            };
            released |= match self
                .release_gate(collection, node.as_ref(), id, requirement)
                .await
            {
                // A missing node holds no gate.
                Err(TransError::Storage(StorageError::NotFound)) => false,
                result => result?,
            };
        }
        Ok(released)
    }

    async fn acquire_leaf_gate(
        &self,
        path: &ObjectPath,
        id: &TxId,
        acquisition: GateAcquisition,
    ) -> Result<Option<(Node, LeafObservation)>, TransError> {
        let outcome = self
            .coord
            .coordinate(StructuralGateOperation::new(*id, path.clone(), acquisition))
            .await?;
        let StructuralGateOutcome::Acquired(observation) = outcome else {
            return Ok(None);
        };
        // Keep the state paired with the gate proof even if a peer changes the
        // node before this caller resumes. The next mutation checks its revision.
        let node = observation
            .value()
            .ok_or(StorageError::NotFound)?
            .as_ref()
            .clone();
        if node.locks().structural_gate().lock_type() == LockType::Write
            && node.locks().structural_gate().contains(id)
        {
            Ok(Some((node, observation)))
        } else {
            Ok(None)
        }
    }

    /// Acquires the structural gate of the index node at `path` with a direct
    /// CAS. An index node has no entries, so only its node locks change.
    async fn acquire_index_gate(
        &self,
        path: &ObjectPath,
        id: &TxId,
        acquisition: GateAcquisition,
    ) -> Result<Option<(Node, LeafObservation)>, TransError> {
        let reconciler =
            NodeLockReconciler::with_acquisition(&self.key_state, &self.monitor, id, acquisition);
        let reconciler = &reconciler;
        let gated = self
            .nodes
            .converge(
                path,
                // Proof: conditional mutation. A cached gate of `id` can be
                // stale, because `fence_source_writer` can remove it. The next
                // CAS of the source then rejects the stale state.
                Requirement::ANY,
                CasRetries::Bounded(NODE_CAS_ATTEMPTS),
                move |mut node, observation| async move {
                    let gate = node.locks().structural_gate();
                    if gate.lock_type() == LockType::Write && gate.contains(id) {
                        return Ok(Decision::Done(Some((node, observation))));
                    }
                    // The read that selected this path showed an index node, and
                    // an index node never becomes a leaf again.
                    if node.as_index().is_none() {
                        return Err(TransError::other(
                            "an index node became a leaf before its structural gate",
                        ));
                    }
                    let mut locks = node.locks().clone();
                    if reconciler.gate_locks(&mut locks).await?.is_some() {
                        return Ok(Decision::Stop(None));
                    }
                    node.set_locks(locks);
                    Ok::<_, TransError>(Decision::Write(node, None))
                },
            )
            .await?;
        // The gate adds a holder, so its owner must know whether it can still
        // land (ADR-117).
        let gated = match gated {
            Fenced::Converged(gated) => gated,
            Fenced::InDoubt => {
                return Err(TransError::MutationInDoubt(format!(
                    "structural gate of {id} on {path}"
                )));
            }
        };
        Ok(match gated {
            // The CAS receipt holds the gated state itself. A re-read reports
            // whatever revision this database knows of by then, which the caller
            // would then pair with the body it gated.
            Converged::Written {
                state, observation, ..
            } => Some((state, observation)),
            Converged::Done(acquired) | Converged::Stop(acquired) => acquired,
            // A missing root defers the work, as in the read that selected
            // this path.
            Converged::Missing if matches!(path, ObjectPath::TreeRoot { .. }) => None,
            Converged::Missing => return Err(StorageError::NotFound.into()),
            Converged::Exhausted => None,
        })
    }
}

/// Acquires a leaf structural gate through the shared leaf-mutation engine.
pub(crate) struct StructuralGateOperation {
    id: TxId,
    path: ObjectPath,
    acquisition: GateAcquisition,
}

/// Result of one coordinated structural-gate acquisition attempt.
pub(crate) enum StructuralGateOutcome {
    /// The exact state in which this operation acquired the gate.
    Acquired(LeafObservation),
    /// The gate did not land in this attempt.
    Deferred,
}

impl StructuralGateOperation {
    pub(crate) fn new(id: TxId, path: ObjectPath, acquisition: GateAcquisition) -> Self {
        Self {
            id,
            path,
            acquisition,
        }
    }
}

#[async_trait]
impl MemberPolicy for StructuralGateOperation {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let reconciler = NodeLockReconciler::with_acquisition(
            ctx.key_state,
            ctx.tmon,
            &self.id,
            self.acquisition,
        );
        let mut draft = staged.draft();
        let prior_generation = draft.locks().membership_generation();
        match reconciler
            .gate_leaf(&mut draft, leaf_collection(&self.path)?, ctx.requirement)
            .await?
        {
            None => {}
            Some(GateBlocker::Holder(holder)) => {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Wait(holder),
                });
            }
            Some(GateBlocker::MergeReservation) => {
                return Ok(Step::Skip {
                    outcome: MemberOutcome::Conflict,
                });
            }
        }
        Ok(draft.stage(
            StageAdmission::ExistingKeys,
            MemberOutcome::Locked {
                typ: LockType::Write,
                membership: LockType::None,
                prior_generation,
            },
        ))
    }

    fn adds_holders(&self) -> bool {
        true
    }

    fn reorderable(&self) -> bool {
        false
    }

    /// A gate CAS that can still land adds a holder, so its owner must know
    /// it (ADR-117).
    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("the structural gate CAS can still land".into())
        } else {
            MemberOutcome::Conflict
        }
    }

    /// The structural change that takes the gate checks the node again
    /// itself. A signal from the gate would queue a change of the same node,
    /// such as a merge that undoes the split that takes the gate. A member
    /// that shares the CAS of the gate still makes the write a signal.
    fn signals_topology(&self) -> bool {
        false
    }
}

impl LeafOperation for StructuralGateOperation {
    type Output = StructuralGateOutcome;

    fn path(&self) -> &ObjectPath {
        &self.path
    }

    fn id(&self) -> &TxId {
        &self.id
    }

    fn requirement(&self) -> Requirement {
        // Proof: conditional mutation for the acquisition. A wait or a
        // conflict only delays the structural change.
        Requirement::ANY
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError> {
        if let Some(CoordinatedOutcome {
            outcome: MemberOutcome::InDoubt(reason),
            ..
        }) = &outcome
        {
            return Err(TransError::MutationInDoubt(format!(
                "structural gate of {} on {}: {reason}",
                self.id, self.path
            )));
        }
        let Some(CoordinatedOutcome {
            outcome:
                MemberOutcome::Locked {
                    typ: LockType::Write,
                    ..
                },
            evidence,
        }) = outcome
        else {
            return Ok(StructuralGateOutcome::Deferred);
        };
        let evidence =
            evidence.ok_or_else(|| TransError::other("acquired gate has no evidence"))?;
        Ok(StructuralGateOutcome::Acquired(evidence.into_observation()))
    }
}

/// Returns the collection of a leaf path.
pub(crate) fn leaf_collection(path: &ObjectPath) -> Result<&CollectionAddress, TransError> {
    match path {
        ObjectPath::TreeRoot { collection } | ObjectPath::Node { collection, .. } => Ok(collection),
        _ => Err(TransError::other("lock target is not a leaf")),
    }
}

/// Result of giving every holder of a node lock a final status.
enum Reclaimed {
    /// Whether each holder committed, in order. Every holder has a final
    /// status.
    Final(Vec<bool>),
    /// A live holder that the operation must wait for.
    Wait(TxId),
}

/// Result of reconciling all entry holders before gate installation.
enum QuiescedEntries {
    Ready(BTreeMap<Vec<u8>, LeafEntry>),
    Wait(TxId),
}
