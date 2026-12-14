//! Backups of a database at one instant (ADR-122).
//!
//! A backup has two identities. The freeze identity is the oldest priority.
//! It holds the backup freezes, the directory read locks, and the leaf
//! freezes, and it commits at the backup instant. The copy identity stays
//! pending while the backup reads values, and the backup registry lists it,
//! so GC keeps the committed records that the frozen leaves name.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, UNIX_EPOCH};

use glassdb_backend::Backend;
use glassdb_concurr::{Background, RetrySchedule, map_all_bounded, probe, rt};
use glassdb_data::{CollectionAddress, CollectionId, DbPrefix, LogicalKey, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecordStore};
use glassdb_storage::{
    BackupCollection, BackupEntry, BackupManifest, BackupObjects, BackupRegistryStore, CasRetries,
    CollectionStore, Converged, CurrentState, Decision, Fenced, LockType, Node, NodeStore,
    Requirement, StorageError, Timeline,
};

use crate::collection_coordination::DirectoryLocks;
use crate::collections::TopologySettler;
use crate::error::TransError;
use crate::key_state_resolver::HOLDER_RESOLUTION_PARALLELISM;
use crate::monitor::{CommittedValue, Monitor, TxFinalStatus, TxRecoveryManifest};
use crate::tlocker::Locker;
use crate::wound_wait::{Reclaim, resolve_tx_conflict, try_reclaim};

/// The freezes that a backup tries before it fails when writers wound its
/// freeze identity.
const FREEZE_ATTEMPTS: u32 = 3;

/// The encoded size after which a backup starts a new chunk.
const CHUNK_BYTES: usize = 4 << 20;

/// The leaf freeze releases of one collection that GC writes at once. GC
/// shares the backend with the foreground, so this stays small.
const RELEASE_PARALLELISM: NonZeroUsize = NonZeroUsize::new(8).unwrap();

/// What one backup did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupStats {
    /// The collections in the backup, with the root collection.
    pub collections: u64,
    /// The keys in the backup.
    pub keys: u64,
    /// The bytes of the keys and values in the backup.
    pub bytes: u64,
    /// The leaves that the backup froze.
    pub leaves: u64,
    /// The time from the first leaf freeze to the backup instant. A write
    /// that waits for a leaf freeze continues after the backup instant, when
    /// its next status poll sees the commit, so its wait can be longer.
    pub freeze: Duration,
    /// The time of the whole backup.
    pub duration: Duration,
}

/// The holders of a leaf that a backup resolves.
#[derive(Clone, Copy)]
enum Holders {
    /// The structural gate, which can write the leaf after a freeze.
    Gate,
    /// The key locks and the membership writers. After a freeze, they change
    /// the leaf only to write back or release.
    Keys,
}

/// One collection of the backup, with its frozen leaves.
struct FrozenCollection {
    address: CollectionAddress,
    entry: BackupCollection,
    /// The bodies of the leaves at the backup instant, in key order.
    leaves: Vec<Arc<Node>>,
}

/// Takes backups of one database.
#[derive(Clone)]
pub(crate) struct Backups {
    db_prefix: DbPrefix,
    records: CollectionStore,
    nodes: NodeStore,
    tx_records: TxRecordStore,
    registry: BackupRegistryStore,
    /// Takes the directory read locks of the freeze identity.
    locker: Locker,
    topology: Arc<dyn TopologySettler>,
    monitor: Monitor,
    timeline: Timeline,
    retry: RetrySchedule,
    parallelism: NonZeroUsize,
    // Runs the cleanup of a cancelled backup.
    background: Weak<Background>,
}

impl Backups {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        db_prefix: DbPrefix,
        records: CollectionStore,
        nodes: NodeStore,
        tx_records: TxRecordStore,
        registry: BackupRegistryStore,
        locker: Locker,
        topology: Arc<dyn TopologySettler>,
        monitor: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
        parallelism: NonZeroUsize,
        background: Weak<Background>,
    ) -> Self {
        Self {
            db_prefix,
            records,
            nodes,
            tx_records,
            registry,
            locker,
            topology,
            monitor,
            timeline,
            retry,
            parallelism,
            background,
        }
    }

    /// Reports whether a backup can still read the committed records that
    /// its frozen leaves name: the registry lists a copy identity with no
    /// final status. It removes the listed identities with a final status.
    ///
    /// Call it after the check that no current leaf names a record, so that
    /// a backup that registers later cannot freeze a leaf that names it.
    pub(crate) async fn copy_in_progress(&self) -> Result<bool, TransError> {
        // Barrier: fresh state. A registry from before the reference check can
        // miss a backup that froze a leaf before that check.
        let requirement = self.fresh();
        let registry = self.registry.read(&self.db_prefix, requirement).await?;
        let mut in_progress = false;
        let mut finished = BTreeSet::new();
        for id in registry.copy_identities() {
            // A status read of an expired lease wounds the identity, so the
            // copy identity of a backup that stopped does not stay.
            if self.monitor.tx_status_at(id, requirement).await?.is_final() {
                finished.insert(*id);
            } else {
                in_progress = true;
            }
        }
        if !finished.is_empty() {
            self.registry
                .change(&self.db_prefix, |registry| {
                    let stale = registry.copy_identities().any(|id| finished.contains(id));
                    stale.then(|| registry.without(|id| finished.contains(id)))
                })
                .await?;
        }
        Ok(in_progress)
    }

    /// Releases the backup claims among `locks` that `id` holds. Returns
    /// the number of objects that a release wrote. A present object without
    /// a freeze of `id` must satisfy `requirement`.
    pub(crate) async fn release(
        &self,
        id: &TxId,
        locks: &[TxLock],
        requirement: Requirement,
    ) -> Result<u64, TransError> {
        let mut writes = 0;
        for lock in locks {
            match lock {
                TxLock::BackupFreeze { collection } => {
                    writes += u64::from(self.release_record(collection, id, requirement).await?);
                }
                TxLock::LeafFreezes { collection } => {
                    let mut paths = vec![ObjectPath::tree_node(collection, None)];
                    // Proof: publication and lifecycle (created before seen).
                    // A node created after the listing never had this freeze.
                    for node in self.nodes.list_node_ids(collection).await? {
                        paths.push(ObjectPath::tree_node(collection, Some(&node)));
                    }
                    let released = map_all_bounded(paths, RELEASE_PARALLELISM, |path| async move {
                        self.release_node(&path, id, requirement).await
                    })
                    .await;
                    for wrote in released {
                        writes += u64::from(wrote?);
                    }
                }
                _ => {}
            }
        }
        Ok(writes)
    }

    /// Writes a backup of the database to `dest`, which must be empty.
    ///
    /// Cancellation stops the backup. Its identities then get a final status
    /// in waited background work, as a transaction retirement does, so writers
    /// do not wait for a lease to expire.
    pub(crate) async fn backup(&self, dest: BackupObjects) -> Result<BackupStats, TransError> {
        let started = rt::Instant::now();
        if !dest.is_empty().await? {
            return Err(TransError::InvalidInput(
                "the backup destination is not empty".to_string(),
            ));
        }
        let copy = TxId::new_at(rt::system_now());
        let mut retirement = Retirement {
            backups: self.clone(),
            copy,
            freeze: Arc::default(),
            armed: true,
        };
        self.monitor
            .begin_persisted_tx(&copy, TxRecoveryManifest::default())
            .await?;
        self.monitor.start_refresh_tx(&copy);
        let registered = self
            .registry
            .change(&self.db_prefix, |registry| Some(registry.with(copy)))
            .await;
        let result = match registered {
            Ok(()) => self.copy(&copy, &dest, &retirement.freeze).await,
            Err(error) => Err(error.into()),
        };
        // The guard stays armed until `retire` returns, because a drop can stop
        // it. A second run of `retire` is idempotent.
        let freeze = *retirement.freeze.lock().unwrap();
        self.retire(&copy, freeze).await;
        retirement.armed = false;
        let mut stats = result?;
        stats.duration = started.elapsed();
        Ok(stats)
    }

    /// Gives the identities of a backup a final status: the freeze identity
    /// `freeze` that has none yet, and the copy identity `copy`. It also
    /// removes `copy` from the registry.
    async fn retire(&self, copy: &TxId, freeze: Option<TxId>) {
        if let Some(freeze) = freeze {
            self.abort(&freeze).await;
        }
        let unregistered = self
            .registry
            .change(&self.db_prefix, |registry| {
                let listed = registry.copy_identities().any(|id| id == copy);
                listed.then(|| registry.without(|id| id == copy))
            })
            .await;
        if let Err(error) = unregistered {
            tracing::debug!(target: "glassdb::backup", %error, "unregistering a copy identity failed");
        }
        // An abort ends the pin of GC. The registry entry of an identity
        // with a final status does not pin GC, so a failed removal above
        // leaves only a stale entry.
        if let Err(error) = self.monitor.abort_owned_tx(copy).await {
            tracing::debug!(target: "glassdb::backup", %error, "abort of a copy identity failed");
        }
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a holder that can have left the object).
        Requirement::after(self.timeline.currentness_barrier())
    }

    async fn release_record(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let released = self
            .records
            .converge(
                collection,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut record, _| async move {
                    Ok::<_, TransError>(if record.remove_backup_freeze(id) {
                        Decision::Write(record, true)
                    } else {
                        Decision::Done(false)
                    })
                },
            )
            .await?
            .or_unavailable()?;
        Ok(matches!(released, Converged::Written { value: true, .. }))
    }

    async fn release_node(
        &self,
        path: &ObjectPath,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let released = self
            .nodes
            .converge(
                path,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut node, _| async move {
                    Ok::<_, TransError>(if node.locks_mut().release_leaf_freeze(id) {
                        Decision::Write(node, true)
                    } else {
                        Decision::Done(false)
                    })
                },
            )
            .await?
            .or_unavailable()?;
        Ok(matches!(released, Converged::Written { value: true, .. }))
    }

    /// Freezes the database, then writes its state at the backup instant.
    /// The registry must list `copy`.
    async fn copy(
        &self,
        copy: &TxId,
        dest: &BackupObjects,
        freeze: &Mutex<Option<TxId>>,
    ) -> Result<BackupStats, TransError> {
        let mut attempts = 0;
        let (collections, freeze) = loop {
            attempts += 1;
            match self.freeze(freeze).await {
                // A lease that expired in an outage lets writers wound the
                // freeze identity. As a transaction does, the freeze starts
                // again with a new identity.
                Err(TransError::Wounded) if attempts < FREEZE_ATTEMPTS => {}
                result => break result?,
            }
        };
        let mut stats = BackupStats {
            collections: collections.len() as u64,
            leaves: collections.iter().map(|c| c.leaves.len() as u64).sum(),
            freeze,
            ..BackupStats::default()
        };
        let mut manifest = BackupManifest::default();
        for collection in collections {
            let chunks = match self.write_collection(&collection, dest, &mut stats).await {
                Ok(chunks) => chunks,
                // A read of a record that GC deleted after a wound of `copy`
                // fails. The wound is the cause.
                Err(error) => {
                    self.check_copy_pending(copy).await?;
                    return Err(error);
                }
            };
            manifest.collections.push(BackupCollection {
                chunks,
                ..collection.entry
            });
        }
        // A wound is final. So if `copy` is still pending now, it was pending
        // during each value read above, and GC kept each record that a
        // frozen leaf names.
        self.check_copy_pending(copy).await?;
        dest.write_manifest(&manifest).await?;
        Ok(stats)
    }

    /// Returns [`TransError::Wounded`] if the copy identity `copy` is no
    /// longer pending.
    async fn check_copy_pending(&self, copy: &TxId) -> Result<(), TransError> {
        let status = self.tx_records.commit_status_at(copy, self.fresh()).await?;
        if status.status() != Some(TxCommitStatus::Pending) {
            // Its lease expired, so GC can have deleted a record of a value.
            return Err(TransError::Wounded);
        }
        Ok(())
    }

    /// Freezes every leaf and commits the freeze identity at the backup
    /// instant. Returns the frozen collections, parents first, and the time
    /// from the first leaf freeze to the backup instant. `slot` holds the
    /// freeze identity while it has no final status.
    async fn freeze(
        &self,
        slot: &Mutex<Option<TxId>>,
    ) -> Result<(Vec<FrozenCollection>, Duration), TransError> {
        // The oldest priority: the freeze identity wounds each writer, and
        // two backups wait for each other.
        let id = TxId::new_at(UNIX_EPOCH);
        *slot.lock().unwrap() = Some(id);
        let result = self.freeze_as(&id).await;
        // `freeze_as` commits or aborts `id` before it returns, after its
        // record exists.
        *slot.lock().unwrap() = None;
        result
    }

    async fn freeze_as(&self, id: &TxId) -> Result<(Vec<FrozenCollection>, Duration), TransError> {
        let id = *id;
        let manifest = TxRecoveryManifest::default();
        self.monitor.begin_persisted_tx(&id, manifest).await?;
        let owner = match self.monitor.begin_owner_operation(&id) {
            Ok(owner) => owner,
            Err(error) => {
                self.abort(&id).await;
                return Err(error);
            }
        };
        self.monitor.start_refresh_tx(&id);
        let result = self.freeze_all(&id).await.map_err(wound);
        let may_land = result.as_ref().is_err_and(TransError::write_may_land);
        owner.settle(may_land);
        let (collections, first_freeze) = match result {
            Ok(frozen) => frozen,
            Err(error) => {
                self.abort(&id).await;
                return Err(error);
            }
        };
        // The backup instant. Each writer that waits for a leaf freeze
        // continues after this commit.
        let _commit = probe::time!("backup.commit");
        match self.monitor.finish_persisted_tx(&id).await {
            Ok(TxFinalStatus::Committed) => Ok((collections, first_freeze.elapsed())),
            // A writer wounded the freeze identity.
            Ok(TxFinalStatus::Aborted) => Err(TransError::Wounded),
            Err(error) => {
                self.abort(&id).await;
                Err(error)
            }
        }
    }

    async fn abort(&self, id: &TxId) {
        if let Err(error) = self.monitor.abort_owned_tx(id).await {
            tracing::debug!(target: "glassdb::backup", %error, "abort of a freeze identity failed");
        }
    }

    async fn freeze_all(
        &self,
        id: &TxId,
    ) -> Result<(Vec<FrozenCollection>, rt::Instant), TransError> {
        let directories = probe::time!("backup.directories");
        let collections = self.freeze_directories(id).await?;
        drop(directories);
        let listing = probe::time!("backup.list");
        let mut paths = Vec::new();
        for (address, _) in &collections {
            paths.push(ObjectPath::tree_node(address, None));
            // Proof: publication and lifecycle (created before seen, nodes
            // outlive links). The backup freeze settled the topology
            // participants, so a node that the listing does not show can only
            // be an unreachable orphan.
            for node in self.nodes.list_node_ids(address).await? {
                paths.push(ObjectPath::tree_node(address, Some(&node)));
            }
        }
        drop(listing);
        let first_freeze = rt::Instant::now();
        let leaves = probe::time!("backup.leaves");
        let bodies = map_all_bounded(paths, self.parallelism, |path| async move {
            let _leaf = probe::time!("backup.leaf");
            let node = self.freeze_node(&path, id).await?;
            Ok::<_, TransError>((path, node))
        })
        .await
        .into_iter()
        .collect::<Result<BTreeMap<_, _>, _>>()?;
        drop(leaves);
        let _chain = probe::time!("backup.chain");
        let bodies = &bodies;
        // Owned items keep the future `Send` for every lifetime.
        let addresses: Vec<_> = collections
            .iter()
            .map(|(address, _)| address.clone())
            .collect();
        let chains = map_all_bounded(addresses, self.parallelism, |address| async move {
            self.chain(&address, id, bodies).await
        })
        .await;
        let frozen = collections
            .into_iter()
            .zip(chains)
            .map(|((address, entry), leaves)| {
                Ok(FrozenCollection {
                    address,
                    entry,
                    leaves: leaves?,
                })
            })
            .collect::<Result<_, TransError>>()?;
        Ok((frozen, first_freeze))
    }

    /// Takes the directory read lock and the backup freeze of each
    /// collection, one level of the hierarchy at a time, parents first.
    /// Returns the collections in that order.
    ///
    /// Each backup starts at the root collection, so two backups cannot wait
    /// for each other in a cycle.
    async fn freeze_directories(
        &self,
        id: &TxId,
    ) -> Result<Vec<(CollectionAddress, BackupCollection)>, TransError> {
        let root = CollectionAddress::from_db_prefix(self.db_prefix.clone(), CollectionId::root());
        let mut level = vec![(
            root,
            BackupCollection {
                id: 0,
                parent: 0,
                name: Vec::new(),
                chunks: 0,
            },
        )];
        let mut collections = Vec::new();
        let mut last_id = 0;
        // The freeze identity is not a transaction of a client. Its lock
        // admission is outside the limit, so that a backup does not queue
        // behind the transactions that it freezes.
        let admission = self.locker.admit_outside_limit(id);
        while !level.is_empty() {
            // A claim is durable before the object that it names changes
            // (ADR-117). One manifest write covers the whole level.
            let claims: Vec<_> = level
                .iter()
                .flat_map(|(address, _)| {
                    [
                        TxLock::Directory {
                            collection: address.clone(),
                            typ: LockType::Read,
                        },
                        TxLock::BackupFreeze {
                            collection: address.clone(),
                        },
                        TxLock::LeafFreezes {
                            collection: address.clone(),
                        },
                    ]
                })
                .collect();
            self.monitor
                .update_pending_tx(id, |manifest| manifest.locks.extend(claims))
                .await?;
            let addresses: Vec<_> = level.iter().map(|(address, _)| address.clone()).collect();
            self.locker
                .collections()
                .lock(&admission, &DirectoryLocks::reads(addresses.clone()))
                .await?;
            let children = map_all_bounded(addresses, self.parallelism, |address| async move {
                self.freeze_record(&address, id).await?;
                // Proof: shared local knowledge (same cache). The read lock
                // keeps the children as the lock acquisition resolved them.
                let (record, _) = self.records.load_record(&address, Requirement::ANY).await?;
                let mut children: Vec<_> = record
                    .children()
                    .map(|(name, child)| (name.as_bytes().to_vec(), child))
                    .collect();
                children.sort();
                Ok::<_, TransError>(children)
            })
            .await;
            let mut next = Vec::new();
            for ((address, entry), children) in level.into_iter().zip(children) {
                for (name, child) in children? {
                    last_id += 1;
                    next.push((
                        CollectionAddress::from_db_prefix(self.db_prefix.clone(), child),
                        BackupCollection {
                            id: last_id,
                            parent: entry.id,
                            name,
                            chunks: 0,
                        },
                    ));
                }
                collections.push((address, entry));
            }
            level = next;
        }
        Ok(collections)
    }

    /// Installs the backup freeze of `id` on the record of `collection` and
    /// settles each topology participant.
    async fn freeze_record(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError> {
        let wait = self.monitor.holder_wait();
        let wait = &wait;
        let frozen = self
            .records
            .converge(
                collection,
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut record, _| async move {
                    if record.backup_freeze() != Some(id)
                        && let Some(holder) = record.backup_freeze().cloned()
                    {
                        if resolve_tx_conflict(wait, id, &holder).await?.is_none() {
                            // The holder can have left the record (ADR-024).
                            return Ok(Decision::Reload(self.fresh()));
                        }
                        record.remove_backup_freeze(&holder);
                    }
                    if record.backup_freeze().is_none() {
                        assert!(record.set_backup_freeze(*id));
                        return Ok(Decision::Advance(record));
                    }
                    let Some(participant) = record.topology_participants().next().cloned() else {
                        // Proof: shared local knowledge (same cache). This
                        // cache includes our freeze CAS. While this identity
                        // can still commit, the freeze prevents admission, so
                        // participants can only leave.
                        return Ok(Decision::Done(()));
                    };
                    if resolve_tx_conflict(wait, id, &participant).await?.is_none() {
                        return Ok(Decision::Reload(self.fresh()));
                    }
                    match self
                        .topology
                        .settle_topology_participant(collection, &participant)
                        .await
                    {
                        // A step of the recovery failed, for example in an
                        // outage. The settle starts again after the wait.
                        Ok(()) | Err(TransError::Retry) => {}
                        Err(error) => return Err(error),
                    }
                    Ok::<_, TransError>(Decision::Wait(Requirement::ANY))
                },
            )
            .await?;
        // A freeze adds a holder, so its owner must know whether it can still
        // land (ADR-117).
        match frozen {
            Fenced::Converged(Converged::Done(())) => Ok(()),
            Fenced::Converged(Converged::Missing) => Err(StorageError::NotFound.into()),
            Fenced::Converged(_) => Err(TransError::Retry),
            Fenced::InDoubt => Err(TransError::MutationInDoubt(format!(
                "backup freeze of {id} on {collection:?}"
            ))),
        }
    }

    /// Installs the leaf freeze of `id` on the node at `path`, and returns the
    /// node. An index node and a drained node get no freeze. Returns `None`
    /// for a missing node.
    async fn freeze_node(
        &self,
        path: &ObjectPath,
        id: &TxId,
    ) -> Result<Option<Arc<Node>>, TransError> {
        let wait = self.monitor.holder_wait();
        let wait = &wait;
        let frozen = self
            .nodes
            .converge(
                path,
                // Proof: shared local knowledge (same cache, final before
                // foreign removal) for an installed freeze of `id`. One-way
                // states for the others: a drained leaf stays drained, and an
                // index node stays an index node. The chain reads index nodes
                // again before their use.
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut node, _| async move {
                    probe::count!("backup.leaf_decide");
                    if node.as_leaf().is_none()
                        || node.is_drained()
                        || node.locks().leaf_freeze() == Some(id)
                    {
                        return Ok(Decision::Done(Arc::new(node)));
                    }
                    if let Some(holder) = node.locks().leaf_freeze().cloned() {
                        if resolve_tx_conflict(wait, id, &holder).await?.is_none() {
                            // The holder can have left the node (ADR-024).
                            return Ok(Decision::Reload(self.fresh()));
                        }
                        node.locks_mut().release_leaf_freeze(&holder);
                    }
                    // A gate holder can write the leaf after the freeze, so
                    // it is resolved first. A wound changes no leaf, so the
                    // CAS goes on this same body.
                    if !self.resolve_writers(&node, id, Holders::Gate).await? {
                        // A holder can have left the leaf (ADR-024).
                        return Ok(Decision::Reload(self.fresh()));
                    }
                    assert!(node.locks_mut().install_leaf_freeze(*id));
                    let written = Arc::new(node.clone());
                    Ok::<_, TransError>(Decision::Write(node, written))
                },
            )
            .await?;
        let node = match frozen {
            Fenced::Converged(Converged::Written { value, .. }) => value,
            Fenced::Converged(Converged::Done(node)) => node,
            Fenced::Converged(Converged::Missing) => return Ok(None),
            Fenced::Converged(Converged::Stop(_) | Converged::Exhausted) => {
                return Err(TransError::Retry);
            }
            Fenced::InDoubt => {
                return Err(TransError::MutationInDoubt(format!(
                    "leaf freeze of {id} on {path}"
                )));
            }
        };
        // After the freeze, no operation adds a key lock or a membership
        // writer to the leaf, so the frozen body lists every such holder.
        // Each one is final before the backup instant: a holder that commits
        // first is in the backup, and a wounded one is not.
        if node.as_leaf().is_some() && !node.is_drained() {
            while !self.resolve_writers(&node, id, Holders::Keys).await? {}
        }
        Ok(Some(node))
    }

    /// Wounds each holder of `node` of the kind `kind` that has no final
    /// status. Read locks change no key, so they stay. Returns whether every
    /// such holder has a final status, after at most one step of a wait for
    /// each.
    async fn resolve_writers(
        &self,
        node: &Node,
        own: &TxId,
        kind: Holders,
    ) -> Result<bool, TransError> {
        let mut holders = BTreeSet::new();
        match kind {
            Holders::Gate => {
                holders.extend(node.locks().structural_gate().holders().iter().cloned())
            }
            Holders::Keys => {
                let membership = node.locks().membership();
                if membership.lock_type() != LockType::Read {
                    holders.extend(membership.holders().iter().cloned());
                }
                if let Some(leaf) = node.as_leaf() {
                    for entry in leaf.entries() {
                        if matches!(entry.lock_type(), LockType::Write | LockType::Create) {
                            holders.extend(entry.lock_holders().iter().cloned());
                        }
                    }
                }
            }
        }
        holders.remove(own);
        let resolved = map_all_bounded(
            holders,
            HOLDER_RESOLUTION_PARALLELISM,
            |holder| async move {
                if !matches!(
                    self.monitor.tx_status(&holder).await?,
                    TxCommitStatus::Pending
                ) {
                    return Ok(true);
                }
                probe::count!("backup.leaf_writer");
                Ok::<_, TransError>(match try_reclaim(&self.monitor, own, &holder).await? {
                    Reclaim::Wounded => true,
                    Reclaim::Wait => {
                        probe::count!("backup.leaf_wait");
                        let wait = self.monitor.holder_wait();
                        wait.final_status(&holder).await?.is_some()
                    }
                })
            },
        )
        .await;
        resolved
            .into_iter()
            .try_fold(true, |all, result| Ok(all & result?))
    }

    /// Returns the frozen leaves of `collection` in key order. It follows the
    /// right siblings from the leftmost leaf, and checks that the leaves
    /// cover the whole key range with no gap.
    async fn chain(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
        bodies: &BTreeMap<ObjectPath, Option<Arc<Node>>>,
    ) -> Result<Vec<Arc<Node>>, TransError> {
        let mut path = self.leftmost_leaf(collection).await?;
        let mut leaves = Vec::new();
        let mut high: Option<Vec<u8>> = Some(Vec::new());
        // A chain longer than the listed nodes has a cycle.
        for _ in 0..=bodies.len() {
            let node = match bodies.get(&path) {
                Some(Some(node)) => node.clone(),
                Some(None) => return Err(TransError::Retry),
                // The listing did not show the node.
                None => self
                    .freeze_node(&path, id)
                    .await?
                    .ok_or(TransError::Retry)?,
            };
            if !node.is_drained() {
                if node.as_leaf().is_none() || Some(node.low_key()) != high.as_deref() {
                    return Err(TransError::other(format!(
                        "backup found a gap in the leaves of {collection:?}"
                    )));
                }
                high = node.high_key().map(<[u8]>::to_vec);
                leaves.push(node.clone());
            }
            match node.right_sibling() {
                Some(next) => path = ObjectPath::tree_node(collection, Some(&next)),
                None if high.is_none() => return Ok(leaves),
                None => break,
            }
        }
        Err(TransError::other(format!(
            "backup found a gap in the leaves of {collection:?}"
        )))
    }

    /// Returns the path of the leftmost leaf of `collection`.
    async fn leftmost_leaf(
        &self,
        collection: &CollectionAddress,
    ) -> Result<ObjectPath, TransError> {
        let mut path = ObjectPath::tree_node(collection, None);
        loop {
            // Barrier: fresh state. The backup freeze settled the topology, so
            // the index nodes do not change after this read. An older cached
            // index node can name a leaf that is no longer leftmost.
            let observed = self
                .nodes
                .reads()
                .load_node_at_state(&path, self.fresh())
                .await?;
            let node = observed.value().ok_or(StorageError::NotFound)?;
            let Some(index) = node.as_index() else {
                return Ok(path);
            };
            let (_, child) = index
                .children()
                .next()
                .ok_or_else(|| TransError::other("index node has no child"))?;
            path = ObjectPath::tree_node(collection, Some(&child));
        }
    }

    /// Writes the keys of `collection` at the backup instant, and returns the
    /// number of chunks.
    async fn write_collection(
        &self,
        collection: &FrozenCollection,
        dest: &BackupObjects,
        stats: &mut BackupStats,
    ) -> Result<u64, TransError> {
        let parallelism = self.parallelism;
        let mut chunk: Vec<BackupEntry> = Vec::new();
        let mut chunk_bytes = 0;
        let mut chunks = 0;
        for batch in collection.leaves.chunks(parallelism.get()) {
            // Owned items keep the future `Send` for every lifetime.
            let values = map_all_bounded(batch.iter().cloned(), parallelism, |leaf| async move {
                self.leaf_entries(&collection.address, &leaf).await
            })
            .await;
            for entries in values {
                for (key, value) in entries? {
                    stats.keys += 1;
                    stats.bytes += (key.len() + value.len()) as u64;
                    chunk_bytes += key.len() + value.len();
                    chunk.push((key, value));
                    if chunk_bytes >= CHUNK_BYTES {
                        dest.write_chunk(collection.entry.id, chunks, &chunk)
                            .await?;
                        chunks += 1;
                        chunk.clear();
                        chunk_bytes = 0;
                    }
                }
            }
        }
        if !chunk.is_empty() {
            dest.write_chunk(collection.entry.id, chunks, &chunk)
                .await?;
            chunks += 1;
        }
        Ok(chunks)
    }

    /// Returns the keys of `leaf` and their values at the backup instant.
    ///
    /// Each writer of the leaf has a final status at the backup instant, so a
    /// status read after that instant is final. The freeze CAS proves the leaf
    /// current at the backup instant, so a blind-wounded holder held no value
    /// at that instant (ADR-104).
    async fn leaf_entries(
        &self,
        collection: &CollectionAddress,
        leaf: &Node,
    ) -> Result<Vec<BackupEntry>, TransError> {
        let Some(body) = leaf.as_leaf() else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();
        for entry in body.entries() {
            let key = LogicalKey::new(collection.clone(), &entry.key);
            let holder = match entry.lock_type() {
                LockType::Write | LockType::Create => entry.lock_holders().first(),
                _ => None,
            };
            if let Some(holder) = holder
                && let Some(value) = self.written_value(&key, holder).await?
            {
                if let Some(value) = value {
                    entries.push((entry.key.clone(), value.to_vec()));
                }
                continue;
            }
            let value = match &entry.current {
                CurrentState::Absent | CurrentState::Tombstone { .. } => continue,
                CurrentState::Inline { value, .. } => value.clone(),
                CurrentState::External { writer } => {
                    match self.written_value(&key, writer).await? {
                        Some(Some(value)) => value,
                        _ => {
                            return Err(TransError::other(
                                "the writer of a backup value did not commit it",
                            ));
                        }
                    }
                }
            };
            entries.push((entry.key.clone(), value.to_vec()));
        }
        Ok(entries)
    }

    /// Returns the value of `key` that `writer` committed: `Some(None)` for a
    /// delete, and `None` if `writer` did not commit a write of `key`.
    async fn written_value(
        &self,
        key: &LogicalKey,
        writer: &TxId,
    ) -> Result<Option<Option<Arc<[u8]>>>, TransError> {
        // Proof: shared local knowledge (same cache) for a final status. A
        // cached record can be older than the final status of its writer.
        let mut requirement = Requirement::ANY;
        loop {
            match self
                .monitor
                .committed_value(key, writer, requirement)
                .await?
            {
                CommittedValue::Known(committed) => match committed.status {
                    TxCommitStatus::Committed if committed.value.not_written => return Ok(None),
                    TxCommitStatus::Committed if committed.value.deleted => return Ok(Some(None)),
                    TxCommitStatus::Committed => return Ok(Some(Some(committed.value.value))),
                    TxCommitStatus::Aborted | TxCommitStatus::Wounded => return Ok(None),
                    TxCommitStatus::Pending if requirement == Requirement::ANY => {
                        // Barrier: fresh state. Each writer of a frozen leaf
                        // has a final status before the backup instant.
                        requirement = self.fresh();
                    }
                    status => {
                        return Err(TransError::other(format!(
                            "a writer of a frozen leaf has the status {status:?}"
                        )));
                    }
                },
                CommittedValue::NoValueAfter {
                    status: TxCommitStatus::BlindWounded,
                    ..
                } => return Ok(None),
                // GC kept each record that a frozen leaf names, so a record that
                // is gone is a broken backup, not a stale read.
                CommittedValue::NoValueAfter { .. } => {
                    return Err(TransError::other(
                        "a record that holds a value of the backup instant is gone",
                    ));
                }
            }
        }
    }
}

/// Hands the identities of a cancelled backup to waited background work.
struct Retirement {
    backups: Backups,
    copy: TxId,
    /// The freeze identity that has no final status yet.
    freeze: Arc<Mutex<Option<TxId>>>,
    armed: bool,
}

impl Drop for Retirement {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // After shutdown, the leases of the identities expire instead.
        let Some(background) = self.backups.background.upgrade() else {
            return;
        };
        let backups = self.backups.clone();
        let copy = self.copy;
        let freeze = self.freeze.lock().unwrap().take();
        background.spawn_waited(|_| async move { backups.retire(&copy, freeze).await });
    }
}

/// Parses the name of a backup at its destination.
pub(crate) fn backup_name(name: &str) -> Result<DbPrefix, TransError> {
    DbPrefix::try_from(name)
        .map_err(|error| TransError::InvalidInput(format!("invalid backup name: {error}")))
}

/// Classifies the loss of an identity of the backup as a wound.
fn wound(error: TransError) -> TransError {
    match error {
        TransError::AlreadyFinalized => TransError::Wounded,
        error => error,
    }
}

/// The objects of a backup, for a restore.
pub struct BackupSource {
    objects: BackupObjects,
}

impl BackupSource {
    /// Addresses the backup `name` at `backend`. An outage is retried with
    /// `retry`.
    pub(crate) fn new(
        backend: Arc<dyn Backend>,
        name: &str,
        retry: RetrySchedule,
    ) -> Result<Self, TransError> {
        Ok(Self {
            objects: BackupObjects::new(backend, backup_name(name)?, retry),
        })
    }

    /// Reads the manifest. A backup without a manifest is not complete.
    pub async fn manifest(&self) -> Result<BackupManifest, TransError> {
        Ok(self.objects.read_manifest().await?)
    }

    /// Reads chunk `chunk` of the collection `collection` of the manifest.
    pub async fn chunk(&self, collection: u64, chunk: u64) -> Result<Vec<BackupEntry>, TransError> {
        Ok(self.objects.read_chunk(collection, chunk).await?)
    }
}
