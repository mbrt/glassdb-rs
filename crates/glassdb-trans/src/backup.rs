//! Backups of a database at one instant, while writers continue (ADR-126).
//!
//! A backup has two identities. The copy identity stays pending while the
//! backup runs, and the backup registry lists it, so GC keeps the records that
//! the backup reads. The backup puts a mark on each
//! collection record and each leaf, and then commits the instant identity: that
//! commit is the backup instant. Writers keep the state of a marked object at
//! the instant when they change it after the instant, and the copy reads that
//! state.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures::StreamExt;
use glassdb_backend::Backend;
use glassdb_concurr::{Background, RetrySchedule, map_all_bounded, probe, rt};
use glassdb_data::{
    CollectionAddress, CollectionId, CollectionName, DbPrefix, InstantObject, LogicalKey, NodeId,
    ObjectPath, TxId,
};
use glassdb_storage::transaction::{TxCollectionOp, TxCommitStatus, TxRecord, TxRecordStore};
use glassdb_storage::{
    BackupCollection, BackupEntry, BackupManifest, BackupMark, BackupObjects, BackupRegistry,
    BackupRegistryStore, CasRetries, CollectionRecord, CollectionStore, Converged, CurrentState,
    Decision, Fenced, InstantBody, InstantBodyStore, LeafBody, LeafEntry, LockType, Node,
    NodeStore, Requirement, SharedExclusiveLock, StorageError, Timeline,
};

use crate::backup_marks::{BackupMarks, LeafMarker, MarkIds, MarkState};
use crate::error::TransError;
use crate::holder_wait::Reclaim;
use crate::monitor::{CommittedValue, Monitor, TxFinalStatus, TxRecoveryManifest};
use crate::tlocker::Locker;

/// The backup instants that a backup tries before it fails, when the lease of
/// its instant identity expires before the commit, or when a participant does
/// not acknowledge its wound.
const INSTANT_ATTEMPTS: u32 = 3;

/// The time between two checks for the acknowledgement of a participant. It is
/// about one round trip to an object store.
const ACKNOWLEDGEMENT_POLL: Duration = Duration::from_millis(50);

/// The attempts of a change of the backup registry after a transient error. A
/// few attempts cover a short failure, and an outage still ends the backup.
const REGISTRY_ATTEMPTS: u32 = 8;

/// The encoded size after which a backup starts a new chunk.
const CHUNK_BYTES: usize = 4 << 20;
/// The entries of the copied leaves that the copy collects before it reads
/// their values. More entries than the parallelism of the backup keep its
/// reads in flight while the slowest reads end. The entries hold only inline
/// values, and the copy writes each value that it reads at once, so the
/// memory of the copy holds at most the parallelism of the backup in read
/// values.
const PENDING_ENTRIES: usize = 4096;

/// What one backup did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupStats {
    /// The collections in the backup, with the root collection.
    pub collections: u64,
    /// The keys in the backup.
    pub keys: u64,
    /// The bytes of the keys and values in the backup.
    pub bytes: u64,
    /// The leaves that the backup copied.
    pub leaves: u64,
    /// The time from the first mark to the backup instant. Writers do not wait
    /// for it.
    pub mark: Duration,
    /// The time of the whole backup.
    pub duration: Duration,
}

/// One collection of the backup.
struct CopiedCollection {
    address: CollectionAddress,
    entry: BackupCollection,
}

/// The state of a leaf at the backup instant.
enum InstantView<'a> {
    /// The instant body that a change after the instant kept.
    Kept(Arc<InstantBody>),
    /// The current node, which no change after the instant changed.
    Current(&'a Node),
}

impl InstantView<'_> {
    fn high_key(&self) -> Option<&[u8]> {
        match self {
            Self::Kept(body) => match body.as_ref() {
                InstantBody::Leaf(leaf) => leaf.high_key.as_deref(),
                InstantBody::Directory(_) => None,
            },
            Self::Current(node) => node.high_key(),
        }
    }

    fn right_sibling(&self) -> Option<NodeId> {
        match self {
            Self::Kept(body) => match body.as_ref() {
                InstantBody::Leaf(leaf) => leaf.right_sibling,
                InstantBody::Directory(_) => None,
            },
            Self::Current(node) => node.right_sibling(),
        }
    }

    /// Returns the entries, or `None` if the state is not a leaf.
    fn leaf(&self) -> Option<&LeafBody> {
        match self {
            Self::Kept(body) => match body.as_ref() {
                InstantBody::Leaf(leaf) => Some(&leaf.leaf),
                InstantBody::Directory(_) => None,
            },
            Self::Current(node) => node.as_leaf(),
        }
    }
}

/// The children of an index node that the copy visits, in order. The copy
/// loads them in batches of the parallelism of the backup, and loads a batch
/// only when it visited the batch before. Each load ends before the copy
/// goes down a level, so no request waits for the copy of a subtree.
struct Frame {
    paths: std::vec::IntoIter<ObjectPath>,
    loaded: VecDeque<Loaded>,
}

/// A node that the copy loaded, with the instant body that its mark names.
type Loaded = (ObjectPath, Arc<Node>, Option<Arc<InstantBody>>);

impl Frame {
    fn new(paths: Vec<ObjectPath>) -> Self {
        Self {
            paths: paths.into_iter(),
            loaded: VecDeque::new(),
        }
    }
}

/// Takes backups of one database.
#[derive(Clone)]
pub(crate) struct Backups {
    db_prefix: DbPrefix,
    records: CollectionStore,
    /// Puts the marks on the leaves.
    marker: LeafMarker,
    marks: BackupMarks,
    nodes: NodeStore,
    tx_records: TxRecordStore,
    registry: BackupRegistryStore,
    bodies: InstantBodyStore,
    /// Writes back the committed directory changes that a mark waits for.
    locker: Locker,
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
        bodies: InstantBodyStore,
        marks: BackupMarks,
        marker: LeafMarker,
        locker: Locker,
        monitor: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
        parallelism: NonZeroUsize,
        background: Weak<Background>,
    ) -> Self {
        Self {
            db_prefix,
            records,
            marker,
            marks,
            nodes,
            tx_records,
            registry,
            bodies,
            locker,
            monitor,
            timeline,
            retry,
            parallelism,
            background,
        }
    }

    /// Reports whether the registry lists a copy identity with no final
    /// status. A listed identity with a final status stays, because the marks
    /// of its backup can exist until the instant of a later backup.
    ///
    /// Call it after the check that no current object names a record, so that
    /// a backup that registers later cannot find a body that names it.
    pub(crate) async fn copy_in_progress(&self) -> Result<bool, TransError> {
        // Barrier: fresh state. A registry from before the reference check can
        // miss a backup that marked an object before that check.
        let requirement = self.fresh();
        let registry = self.registry.read(&self.db_prefix, requirement).await?;
        for id in registry.copy_identities() {
            // A status read of an expired lease wounds the identity, so the
            // copy identity of a backup that stopped does not stay pending.
            if !self.monitor.tx_status_at(id, requirement).await?.is_final() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Writes a backup of the database to `dest`, which must be empty.
    ///
    /// Cancellation stops the backup. Its identities then get a final status
    /// in waited background work, as a transaction retirement does, so writers
    /// do not keep instant bodies until a lease expires.
    pub(crate) async fn backup(&self, dest: BackupObjects) -> Result<BackupStats, TransError> {
        let started = rt::Instant::now();
        if !dest.is_empty().await? {
            return Err(TransError::InvalidInput(
                "the backup destination is not empty".to_string(),
            ));
        }
        // Two backups that start together both register. Then the marks of
        // one of them stop the other.
        if self.copy_in_progress().await? {
            return Err(TransError::BackupInProgress);
        }
        let copy = TxId::new_at(rt::WallTime::now());
        let mut retirement = Retirement {
            backups: self.clone(),
            copy,
            instant: Arc::default(),
            armed: true,
        };
        let recovery = TxRecoveryManifest {
            backup_copy: Some(copy),
            ..TxRecoveryManifest::default()
        };
        self.monitor.begin_persisted_tx(&copy, recovery).await?;
        self.monitor.start_refresh_tx(&copy);
        let registered = self
            .registry
            .change(&self.db_prefix, |registry| registry.add(copy))
            .await;
        let result = match registered {
            Ok(_) => self.run(&copy, &dest, &retirement.instant).await,
            Err(error) => Err(error.into()),
        };
        // The guard stays armed until `retire` returns, because a drop can stop
        // it. A second run of `retire` is idempotent.
        let instant = *retirement.instant.lock().unwrap();
        self.retire(&copy, instant).await;
        retirement.armed = false;
        let mut stats = result?;
        stats.duration = started.elapsed();
        Ok(stats)
    }

    /// Gives the identities of a backup a final status: the instant identity
    /// `instant` that has none yet, and the copy identity `copy`. It also
    /// deletes the instant bodies.
    async fn retire(&self, copy: &TxId, instant: Option<TxId>) {
        if let Some(instant) = instant {
            self.abort(&instant).await;
        }
        // An abort ends the effect of the marks and the pin of the committed
        // records with writes. The registry keeps the entry, because the marks
        // stay until the instant of a later backup replaces them.
        self.abort(copy).await;
        // After the abort, writers stop to create instant bodies once they
        // read the status of `copy`. The next backup or a full GC deletes a
        // body that one creates later, or that a failed delete leaves.
        if let Err(error) = self.delete_instant_bodies().await {
            tracing::debug!(target: "glassdb::backup", %error, "deleting instant bodies failed");
        }
    }

    /// Deletes the instant bodies of the database, if no copy identity in the
    /// registry is pending. Returns the number of bodies that it deleted.
    ///
    /// It lists each page of bodies before it reads the registry. A backup
    /// that registers after the read creates its bodies after it, so the page
    /// does not have them.
    pub(crate) async fn delete_instant_bodies(&self) -> Result<usize, TransError> {
        let store = &self.bodies;
        let prefix = ObjectPath::instant_bodies_prefix(&self.db_prefix);
        let mut cursor = None;
        let mut deleted = 0;
        loop {
            let page = store.list(&prefix, cursor.as_ref()).await?;
            if page.paths.is_empty() || self.copy_in_progress().await? {
                return Ok(deleted);
            }
            deleted += page.paths.len();
            let fresh = self.fresh();
            map_all_bounded(page.paths, self.parallelism, |path| {
                store.delete(path, fresh)
            })
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(deleted),
            }
        }
    }

    async fn abort(&self, id: &TxId) {
        if let Err(error) = self.monitor.abort_owned_tx(id).await {
            tracing::debug!(target: "glassdb::backup", %error, "abort of a backup identity failed");
        }
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a holder that can have left the object).
        Requirement::after(self.timeline.currentness_barrier())
    }

    /// Takes the backup instant, then writes the state at that instant.
    /// `slot` holds the instant identity while it has no final status.
    async fn run(
        &self,
        copy: &TxId,
        dest: &BackupObjects,
        slot: &Mutex<Option<TxId>>,
    ) -> Result<BackupStats, TransError> {
        let mut attempts = 0;
        let (ids, mark) = loop {
            attempts += 1;
            // The last attempt has no participants, so an instance that stops
            // cannot make it fail (ADR-132).
            let participants = attempts < INSTANT_ATTEMPTS;
            match self.take_instant(copy, slot, participants).await {
                // The lease of the instant identity expired, for example in an
                // outage, or a participant did not acknowledge its wound. The
                // marks of that identity have no effect, so the backup marks
                // again with a new identity. Each new mark is a CAS, which
                // fences the direct commits of the old participants.
                Err(TransError::Wounded) if attempts < INSTANT_ATTEMPTS => {}
                result => break result?,
            }
        };
        let mut stats = BackupStats {
            mark,
            ..BackupStats::default()
        };
        let collections = match self.instant_collections(&ids).await {
            Ok(collections) => collections,
            Err(error) => {
                self.check_copy_pending(copy).await?;
                return Err(error);
            }
        };
        stats.collections = collections.len() as u64;
        let mut manifest = BackupManifest::default();
        for collection in collections {
            let chunks = match self
                .copy_collection(&collection, &ids, dest, &mut stats)
                .await
            {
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
        // during each read above: each mark had its effect, and GC kept each
        // record that the copy read.
        self.check_copy_pending(copy).await?;
        dest.write_manifest(&manifest).await?;
        Ok(stats)
    }

    /// Returns [`TransError::Wounded`] if the copy identity `copy` is no
    /// longer pending.
    async fn check_copy_pending(&self, copy: &TxId) -> Result<(), TransError> {
        let status = self.tx_records.commit_status_at(copy, self.fresh()).await?;
        if status.status() != Some(TxCommitStatus::Pending) {
            return Err(TransError::Wounded);
        }
        Ok(())
    }

    /// Marks each object and commits a new instant identity: the backup
    /// instant. Returns the identities of the marks and the time from the
    /// first mark to the instant. `slot` holds the instant identity while it
    /// has no final status. `participants` tells whether other instances can
    /// join as backup participants, so that their direct commits stay direct.
    async fn take_instant(
        &self,
        copy: &TxId,
        slot: &Mutex<Option<TxId>>,
        participants: bool,
    ) -> Result<(MarkIds, Duration), TransError> {
        let instant = TxId::new_at(rt::WallTime::now());
        *slot.lock().unwrap() = Some(instant);
        let ids = MarkIds {
            instant,
            copy: *copy,
        };
        // The record names the copy identity, so GC keeps it while marks can
        // name it, and writers can read its status.
        let recovery = TxRecoveryManifest {
            backup_copy: Some(*copy),
            ..TxRecoveryManifest::default()
        };
        self.monitor.begin_persisted_tx(&instant, recovery).await?;
        self.monitor.start_refresh_tx(&instant);
        let first_mark = rt::Instant::now();
        let ready = async {
            if participants {
                self.change_registry(|registry| registry.open(copy, instant))
                    .await?;
            }
            self.mark_all(&ids).await?;
            if participants {
                self.stop_participants(copy).await?;
            }
            Ok(())
        };
        if let Err(error) = ready.await {
            self.abort(&instant).await;
            *slot.lock().unwrap() = None;
            return Err(error);
        }
        let _commit = probe::time!("backup.commit");
        let committed = self.monitor.finish_persisted_tx(&instant).await;
        if committed.is_err() {
            self.abort(&instant).await;
        }
        *slot.lock().unwrap() = None;
        match committed? {
            TxFinalStatus::Committed => {
                self.forget_replaced(copy).await;
                Ok((ids, first_mark.elapsed()))
            }
            TxFinalStatus::Aborted => Err(TransError::Wounded),
        }
    }

    /// Lets no further participant join the backup of `copy`, wounds each one
    /// that joined, and waits until all of them acknowledge. After that, no
    /// direct commit from before the instant is in flight (ADR-132). Returns
    /// [`TransError::Wounded`] if one does not acknowledge in time.
    async fn stop_participants(&self, copy: &TxId) -> Result<(), TransError> {
        let _stop = probe::time!("backup.participants");
        let registry = self
            .change_registry(|registry| registry.close(copy))
            .await?;
        let participants: Vec<TxId> = registry.participants(copy).copied().collect();
        map_all_bounded(participants, self.parallelism, |participant| async move {
            self.stop_participant(&participant).await
        })
        .await
        .into_iter()
        .collect()
    }

    /// Wounds `participant` and waits until it acknowledges, for at most one
    /// pending timeout: a longer silence is the same as an expired lease.
    async fn stop_participant(&self, participant: &TxId) -> Result<(), TransError> {
        let started = rt::Instant::now();
        let timeout = self.monitor.protocol_timing().pending_timeout();
        // Every direct commit on a marked leaf waits for this answer, so the
        // interval does not grow.
        let poll = ACKNOWLEDGEMENT_POLL.min(timeout / 8);
        loop {
            // A wound of a wounded identity changes nothing. A transient error
            // uses only a part of the time.
            let status = match self.monitor.preempt_tx(participant).await {
                Ok(_) => {
                    let read = self.tx_records.commit_status_at(participant, self.fresh());
                    read.await.ok().and_then(|status| status.status())
                }
                Err(_) => None,
            };
            // Only the owner writes this status, after its last CAS (ADR-059).
            if status == Some(TxCommitStatus::Aborted) {
                return Ok(());
            }
            if started.elapsed() >= timeout {
                tracing::debug!(
                    target: "glassdb::backup",
                    %participant,
                    "a backup participant did not acknowledge"
                );
                return Err(TransError::Wounded);
            }
            rt::sleep(poll).await;
        }
    }

    /// Changes the backup registry with the idempotent `change`, and returns
    /// its new state. It tries again after a transient error, because the marks
    /// before it can have taken hours.
    async fn change_registry(
        &self,
        change: impl Fn(&mut BackupRegistry),
    ) -> Result<BackupRegistry, TransError> {
        let mut backoff = self.retry.backoff();
        for _ in 1..REGISTRY_ATTEMPTS {
            match self.registry.change(&self.db_prefix, &change).await {
                Err(StorageError::Unavailable(_)) => rt::sleep(backoff.next_delay()).await,
                result => return Ok(result?),
            }
        }
        Ok(self.registry.change(&self.db_prefix, &change).await?)
    }

    /// Removes from the registry each other backup whose copy identity is
    /// final, after the instant of the backup of `copy` committed. Each object
    /// now has the mark of this backup, which replaced the marks of the ended
    /// backups, so GC can delete their records (ADR-126). A backup that is
    /// still pending stays listed. A failed change only keeps records longer.
    async fn forget_replaced(&self, copy: &TxId) {
        let forgotten = async {
            let registry = self.registry.read(&self.db_prefix, self.fresh()).await?;
            let mut ended = BTreeSet::new();
            for id in registry.copy_identities().filter(|id| *id != copy) {
                if self.monitor.tx_status(id).await?.is_final() {
                    ended.insert(*id);
                }
            }
            if ended.is_empty() {
                return Ok(());
            }
            self.registry
                .change(&self.db_prefix, |registry| {
                    registry.remove(|id| ended.contains(id));
                })
                .await?;
            Ok::<_, TransError>(())
        };
        if let Err(error) = forgotten.await {
            tracing::debug!(target: "glassdb::backup", %error, "removing replaced backups failed");
        }
    }

    /// Reports whether a mark can name an identity of the backup of the copy
    /// identity `copy`. See [`BackupMarks::listed`].
    pub(crate) async fn marks_can_name(&self, copy: &TxId) -> Result<bool, TransError> {
        self.marks.listed(copy).await
    }

    /// Puts the marks of `ids` on each collection record, parents first, and
    /// then on each leaf.
    async fn mark_all(&self, ids: &MarkIds) -> Result<(), TransError> {
        let records = probe::time!("backup.records");
        let collections = self.mark_records(ids).await?;
        drop(records);
        let _leaves = probe::time!("backup.leaves");
        let mut paths = Vec::new();
        for collection in &collections {
            paths.push(ObjectPath::tree_node(collection, None));
            // Proof: publication and lifecycle (created before seen, nodes
            // outlive links). A node that the listing does not show is new:
            // the mark of the node that links it finds it.
            for node in self.nodes.list_node_ids(collection).await? {
                paths.push(ObjectPath::tree_node(collection, Some(&node)));
            }
        }
        let mut seen: BTreeSet<ObjectPath> = paths.iter().cloned().collect();
        // A split that the listing does not show links its new node from a
        // node that the listing shows, or from another new node.
        while !paths.is_empty() {
            let linked = map_all_bounded(paths, self.parallelism, |path| async move {
                let _leaf = probe::time!("backup.leaf");
                self.marker.mark_node(&path, ids).await
            })
            .await;
            paths = Vec::new();
            for linked in linked {
                for path in linked? {
                    if seen.insert(path.clone()) {
                        paths.push(path);
                    }
                }
            }
        }
        Ok(())
    }

    /// Marks the record of each collection, one level of the hierarchy at a
    /// time, parents first. Returns the collections.
    async fn mark_records(&self, ids: &MarkIds) -> Result<Vec<CollectionAddress>, TransError> {
        let root = CollectionAddress::from_db_prefix(self.db_prefix.clone(), CollectionId::root());
        let mut level = vec![root];
        let mut collections = Vec::new();
        while !level.is_empty() {
            let children = map_all_bounded(level.clone(), self.parallelism, |address| async move {
                self.mark_record(&address, ids).await
            })
            .await;
            let mut next = Vec::new();
            for children in children {
                next.extend(
                    children?.into_iter().map(|child| {
                        CollectionAddress::from_db_prefix(self.db_prefix.clone(), child)
                    }),
                );
            }
            collections.extend(level);
            level = next;
        }
        Ok(collections)
    }

    /// Puts the mark of `ids` on the record of `collection`, and returns the
    /// children of the record. It first waits for each pending writer of the
    /// directory, and writes back each committed one: a writer that locked
    /// the record before the mark does not mark the collections that it
    /// creates.
    async fn mark_record(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<Vec<CollectionId>, TransError> {
        let wait = self.monitor.holder_wait().of(&ids.copy);
        let wait = &wait;
        let rules = &self.marks;
        loop {
            let marked = self
                .records
                .converge(
                    collection,
                    // Proof: conditional mutation for a mark.
                    Requirement::ANY,
                    CasRetries::Unbounded(self.retry),
                    |mut record, _| async move {
                        if !self.replace_record_mark(&mut record, ids, rules).await? {
                            return Ok(Decision::Done(children(&record)));
                        }
                        if record.directory_lock().lock_type() == LockType::Write {
                            for holder in record.directory_lock().holders().to_vec() {
                                match self.monitor.tx_status(&holder).await? {
                                    TxCommitStatus::Pending => {
                                        wait.final_status(&holder).await?;
                                        return Ok(Decision::Reload(self.fresh()));
                                    }
                                    TxCommitStatus::Committed => {
                                        self.write_back_directory(&holder).await?;
                                        return Ok(Decision::Reload(self.fresh()));
                                    }
                                    // The lock of a writer that did not commit
                                    // changes no child.
                                    _ => {}
                                }
                            }
                        }
                        assert!(record.install_backup_mark(BackupMark::new(ids.instant, ids.copy)));
                        let children = children(&record);
                        Ok::<_, TransError>(Decision::Write(record, children))
                    },
                )
                .await?;
            return match marked {
                Fenced::Converged(Converged::Written { value, .. } | Converged::Done(value)) => {
                    Ok(value)
                }
                // GC reclaimed the record of a dropped collection. The drop
                // committed before the instant, because the instant commits
                // after this mark, so the backup has no state of it.
                Fenced::Converged(Converged::Missing) => Ok(Vec::new()),
                Fenced::Converged(Converged::Stop(_) | Converged::Exhausted) => {
                    Err(TransError::Retry)
                }
                // The next load shows whether the mark landed.
                Fenced::InDoubt => continue,
            };
        }
    }

    /// Removes from `record` a mark of another backup that has no effect.
    /// Returns whether the record needs the mark of `ids`.
    async fn replace_record_mark(
        &self,
        record: &mut CollectionRecord,
        ids: &MarkIds,
        rules: &BackupMarks,
    ) -> Result<bool, TransError> {
        let Some(found) = record.backup_mark().map(MarkIds::of) else {
            return Ok(true);
        };
        if found == *ids {
            return Ok(false);
        }
        if rules.refreshed(&found).await? != MarkState::Ended {
            return Err(TransError::BackupInProgress);
        }
        record.remove_backup_mark(&found.instant);
        Ok(true)
    }

    /// Writes back the directory changes of the committed transaction `id`.
    async fn write_back_directory(&self, id: &TxId) -> Result<(), TransError> {
        // Proof: stable fact (final committed contents).
        let observed = match self.tx_records.get_at(id, Requirement::ANY).await {
            Ok(observed) => observed,
            // GC reclaims the record only after no record names it.
            Err(StorageError::NotFound) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let Some(record) = observed.value() else {
            return Ok(());
        };
        self.locker
            .collections()
            .recover_write_back(id, &record.collection_changes, &record.locks, self.fresh())
            .await?;
        Ok(())
    }

    /// Returns the collections at the backup instant, parents first.
    async fn instant_collections(
        &self,
        ids: &MarkIds,
    ) -> Result<Vec<CopiedCollection>, TransError> {
        let root = CollectionAddress::from_db_prefix(self.db_prefix.clone(), CollectionId::root());
        let mut level = vec![CopiedCollection {
            address: root,
            entry: BackupCollection {
                id: 0,
                parent: 0,
                name: Vec::new(),
                chunks: 0,
            },
        }];
        let mut collections = Vec::new();
        let mut last_id = 0;
        while !level.is_empty() {
            let addresses: Vec<_> = level.iter().map(|c| c.address.clone()).collect();
            let children = map_all_bounded(addresses, self.parallelism, |address| async move {
                self.instant_children(&address, ids).await
            })
            .await;
            let mut next = Vec::new();
            for (collection, children) in level.into_iter().zip(children) {
                for (name, child) in children? {
                    last_id += 1;
                    next.push(CopiedCollection {
                        address: CollectionAddress::from_db_prefix(self.db_prefix.clone(), child),
                        entry: BackupCollection {
                            id: last_id,
                            parent: collection.entry.id,
                            name: name.as_bytes().to_vec(),
                            chunks: 0,
                        },
                    });
                }
                collections.push(collection);
            }
            level = next;
        }
        Ok(collections)
    }

    /// Returns the children of `collection` at the backup instant, in name
    /// order.
    async fn instant_children(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<BTreeMap<CollectionName, CollectionId>, TransError> {
        // Barrier: fresh state. A cached record can miss the instant body of
        // a change after the instant.
        let (record, _) = self.records.load_record(collection, self.fresh()).await?;
        let Some(mark) = record
            .backup_mark()
            .filter(|mark| MarkIds::of(mark) == *ids)
        else {
            return Err(TransError::other(format!(
                "a collection of the backup instant has no mark: {collection:?}"
            )));
        };
        let (mut children, lock): (BTreeMap<_, _>, SharedExclusiveLock) = match mark.instant_body()
        {
            Some(sequence) => {
                let body = self
                    .read_instant_body(collection, InstantObject::Record, ids, sequence)
                    .await?;
                let InstantBody::Directory(directory) = body.as_ref() else {
                    return Err(TransError::other(
                        "an instant body of a record is not a directory",
                    ));
                };
                (directory.children.clone(), directory.directory_lock.clone())
            }
            None => (
                record
                    .children()
                    .map(|(name, id)| (name.clone(), id))
                    .collect(),
                record.directory_lock().clone(),
            ),
        };
        if lock.lock_type() != LockType::Write {
            return Ok(children);
        }
        for holder in lock.holders() {
            self.settle(holder, &ids.copy).await?;
            let Some(record) = self.before_instant(holder, ids).await? else {
                continue;
            };
            for change in record
                .collection_changes
                .iter()
                .filter(|change| &change.parent == collection)
            {
                match change.op {
                    TxCollectionOp::Create => {
                        children.insert(change.name.clone(), change.collection.id());
                    }
                    TxCollectionOp::Drop => {
                        children.remove(&change.name);
                    }
                }
            }
        }
        Ok(children)
    }

    /// Returns the record of `holder`, if it committed before the backup
    /// instant of `ids`. The holder has a final status.
    async fn before_instant(
        &self,
        holder: &TxId,
        ids: &MarkIds,
    ) -> Result<Option<TxRecord>, TransError> {
        if self.monitor.tx_status(holder).await? != TxCommitStatus::Committed {
            return Ok(None);
        }
        // Proof: stable fact (final committed contents).
        let observed = self.tx_records.get_at(holder, Requirement::ANY).await?;
        let record = observed
            .value()
            .ok_or_else(|| TransError::other("a record of the backup instant is gone"))?;
        Ok((record.after_instant != Some(ids.instant)).then(|| record.as_ref().clone()))
    }

    /// Writes the keys of `collection` at the backup instant, and returns the
    /// number of chunks.
    ///
    /// It walks the current index nodes in key order and reads the children
    /// of each in parallel. The leaves at the instant follow each other in
    /// that order. A node with a low key below the high key of the last leaf
    /// is new since the instant: a split keeps the state of its keys in the
    /// instant body of its source. A leaf that the index nodes do not link
    /// yet is read through the right sibling at the instant.
    async fn copy_collection(
        &self,
        collection: &CopiedCollection,
        ids: &MarkIds,
        dest: &BackupObjects,
        stats: &mut BackupStats,
    ) -> Result<u64, TransError> {
        let address = &collection.address;
        let mut chunks = ChunkWriter::new(dest, collection.entry.id);
        let mut chain = Chain::default();
        let mut pending = Vec::new();
        let root = ObjectPath::tree_node(address, None);
        let mut stack = vec![Frame::new(vec![root])];
        while let Some(frame) = stack.last_mut() {
            let Some((path, node, kept)) = self.next_in_order(frame, ids).await? else {
                stack.pop();
                continue;
            };
            // A root that a split made an index after the instant keeps the
            // whole leaf at the instant as its instant body.
            if let Some(index) = node.as_index()
                && !names_instant_body(&node, ids)
            {
                let children = index
                    .children()
                    .map(|(_, child)| ObjectPath::tree_node(address, Some(&child)))
                    .collect();
                stack.push(Frame::new(children));
                continue;
            }
            let mut copy = LeafCopy {
                chain: &mut chain,
                ids,
                collection: address,
                chunks: &mut chunks,
                pending: &mut pending,
                stats,
            };
            self.visit(&mut copy, &path, &node, kept).await?;
        }
        // The leaves that no index node links yet.
        while let Some(next) = chain.expected.clone() {
            let node = self.load_fresh(&next).await?;
            let kept = self.kept_body(&next, &node, ids).await?;
            let mut copy = LeafCopy {
                chain: &mut chain,
                ids,
                collection: address,
                chunks: &mut chunks,
                pending: &mut pending,
                stats,
            };
            self.visit(&mut copy, &next, &node, kept).await?;
        }
        if chain.high.is_some() {
            return Err(gap(address));
        }
        self.write_entries(address, ids, &mut pending, &mut chunks, stats)
            .await?;
        chunks.finish().await
    }

    /// Copies `node` if it is the next leaf of the chain at the backup
    /// instant. First it copies the leaves of the chain that the walk did not
    /// reach yet.
    async fn visit(
        &self,
        copy: &mut LeafCopy<'_, '_>,
        path: &ObjectPath,
        node: &Node,
        kept: Option<Arc<InstantBody>>,
    ) -> Result<(), TransError> {
        // A node that a merge drained before the marks.
        if node.is_drained() {
            if copy.chain.expected.as_ref() == Some(path) {
                copy.chain.expected = node
                    .right_sibling()
                    .map(|next| ObjectPath::tree_node(copy.collection, Some(&next)));
            }
            return Ok(());
        }
        loop {
            let Some(high) = copy.chain.high.as_deref() else {
                // The chain ended: each later node is new since the instant.
                return Ok(());
            };
            match node.low_key().cmp(high) {
                // The next leaf of the chain starts at its end while merges
                // wait. After the backup loses its lease, the last leaf can
                // merge into the next one, and the chain is lost.
                std::cmp::Ordering::Less if copy.chain.expected.as_ref() == Some(path) => {
                    return Err(gap(copy.collection));
                }
                std::cmp::Ordering::Less => return Ok(()),
                std::cmp::Ordering::Equal => {
                    // After a merge, the last leaf can still link the drained
                    // leaf, while the index nodes link only the merge target.
                    let Some(next) = copy.chain.expected.as_ref().filter(|next| *next != path)
                    else {
                        break;
                    };
                    let skipped = self.load_fresh(next).await?;
                    if !skipped.is_drained() {
                        return Err(gap(copy.collection));
                    }
                    copy.chain.expected = skipped
                        .right_sibling()
                        .map(|next| ObjectPath::tree_node(copy.collection, Some(&next)));
                }
                std::cmp::Ordering::Greater => {
                    // The index nodes do not link the next leaf yet.
                    let next = copy
                        .chain
                        .expected
                        .clone()
                        .ok_or_else(|| gap(copy.collection))?;
                    let skipped = self.load_fresh(&next).await?;
                    let kept = self.kept_body(&next, &skipped, copy.ids).await?;
                    Box::pin(self.visit(copy, &next, &skipped, kept)).await?;
                }
            }
        }
        let view = instant_view(node, copy.ids, kept);
        let leaf = view.as_ref().and_then(InstantView::leaf).ok_or_else(|| {
            TransError::other(format!("a leaf of the backup instant has no mark: {path}"))
        })?;
        copy.pending.extend(leaf.entries().cloned());
        if copy.pending.len() >= PENDING_ENTRIES {
            self.write_entries(
                copy.collection,
                copy.ids,
                copy.pending,
                copy.chunks,
                copy.stats,
            )
            .await?;
        }
        copy.stats.leaves += 1;
        let view = view.expect("a view with a leaf");
        copy.chain.high = view.high_key().map(<[u8]>::to_vec);
        copy.chain.expected = view
            .right_sibling()
            .map(|next| ObjectPath::tree_node(copy.collection, Some(&next)));
        if copy.chain.high.is_none() && copy.chain.expected.is_some() {
            return Err(gap(copy.collection));
        }
        Ok(())
    }

    /// Returns the next node of `frame`, with the instant body that its mark
    /// of `ids` names, or `None` after the last node. The copy keeps in
    /// memory only one batch of nodes for each level.
    async fn next_in_order(
        &self,
        frame: &mut Frame,
        ids: &MarkIds,
    ) -> Result<Option<Loaded>, TransError> {
        if frame.loaded.is_empty() {
            let batch: Vec<_> = frame.paths.by_ref().take(self.parallelism.get()).collect();
            let nodes = map_all_bounded(batch, self.parallelism, |path| async move {
                let node = self.load_fresh(&path).await?;
                let kept = self.kept_body(&path, &node, ids).await?;
                Ok::<_, TransError>((path, node, kept))
            })
            .await;
            for loaded in nodes {
                frame.loaded.push_back(loaded?);
            }
        }
        Ok(frame.loaded.pop_front())
    }

    /// Reads the instant body that the mark of `ids` on the node at `path`
    /// names, if it names one.
    async fn kept_body(
        &self,
        path: &ObjectPath,
        node: &Node,
        ids: &MarkIds,
    ) -> Result<Option<Arc<InstantBody>>, TransError> {
        let Some(sequence) = node
            .locks()
            .backup_mark()
            .filter(|mark| MarkIds::of(mark) == *ids)
            .and_then(BackupMark::instant_body)
        else {
            return Ok(None);
        };
        let (collection, id) = match path {
            ObjectPath::TreeRoot { collection } => (collection, None),
            ObjectPath::Node { collection, id } => (collection, Some(*id)),
            _ => return Err(TransError::other("a backup mark target is not a tree node")),
        };
        let body = self
            .read_instant_body(collection, InstantObject::Node(id), ids, sequence)
            .await?;
        Ok(Some(body))
    }

    /// Reads the instant body of `object` of `collection` that a mark of
    /// `ids` names with `sequence`.
    async fn read_instant_body(
        &self,
        collection: &CollectionAddress,
        object: InstantObject,
        ids: &MarkIds,
        sequence: u32,
    ) -> Result<Arc<InstantBody>, TransError> {
        let path = ObjectPath::InstantBody {
            collection: collection.clone(),
            instant: ids.instant,
            object,
            sequence,
        };
        // Barrier: fresh state, for a body that this instance saw absent.
        Ok(self.bodies.read(path, self.fresh()).await?)
    }

    async fn load_fresh(&self, path: &ObjectPath) -> Result<Arc<Node>, TransError> {
        // Barrier: fresh state. A cached node can miss the instant body of a
        // change after the instant.
        let observed = self
            .nodes
            .reads()
            .load_node_at_state(path, self.fresh())
            .await?;
        Ok(observed.value().ok_or(StorageError::NotFound)?.clone())
    }

    /// Writes the keys of the `pending` entries and their values at the
    /// backup instant to `chunks`, in order, with at most the parallelism of
    /// the backup in flight. It writes each value when its read and the reads
    /// before it end.
    async fn write_entries(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
        pending: &mut Vec<LeafEntry>,
        chunks: &mut ChunkWriter<'_>,
        stats: &mut BackupStats,
    ) -> Result<(), TransError> {
        let entries = std::mem::take(pending);
        let mut values = futures::stream::iter(entries)
            .map(|entry| async move {
                let key = LogicalKey::new(collection.clone(), &entry.key);
                let value = self.instant_value(&key, &entry, ids).await?;
                Ok::<_, TransError>(value.map(|value| (entry.key, value.to_vec())))
            })
            .buffered(self.parallelism.get());
        while let Some(value) = values.next().await {
            let Some((key, value)) = value? else {
                continue;
            };
            stats.keys += 1;
            stats.bytes += (key.len() + value.len()) as u64;
            chunks.push(key, value).await?;
        }
        Ok(())
    }

    /// Returns the value of `entry` of `key` at the backup instant, or `None`
    /// for an absent key.
    async fn instant_value(
        &self,
        key: &LogicalKey,
        entry: &LeafEntry,
        ids: &MarkIds,
    ) -> Result<Option<Arc<[u8]>>, TransError> {
        let holder = match entry.lock_type() {
            LockType::Write | LockType::Create => entry.lock_holders().first(),
            _ => None,
        };
        if let Some(holder) = holder {
            self.settle(holder, &ids.copy).await?;
            if let Some(value) = self.written_value(key, holder, ids).await? {
                return Ok(value);
            }
        }
        match &entry.current {
            CurrentState::Absent | CurrentState::Tombstone { .. } => Ok(None),
            CurrentState::Inline { value, .. } => Ok(Some(value.clone())),
            CurrentState::External { writer } => {
                match self.written_value(key, writer, ids).await? {
                    Some(value) => Ok(value),
                    None => Err(TransError::other(
                        "the writer of a backup value did not commit it",
                    )),
                }
            }
        }
    }

    /// Gives `holder` a final status: the copy identity `copy` wounds it, or
    /// waits for it.
    async fn settle(&self, holder: &TxId, copy: &TxId) -> Result<(), TransError> {
        let wait = self.monitor.holder_wait().of(copy);
        loop {
            if self.monitor.tx_status(holder).await?.is_final() {
                return Ok(());
            }
            probe::count!("backup.leaf_writer");
            match wait.wound(holder).await? {
                Reclaim::Wounded => return Ok(()),
                Reclaim::Wait => {
                    if wait.final_status(holder).await?.is_some() {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Returns the value of `key` that `writer` committed before the backup
    /// instant: `Some(None)` for a delete, and `None` if `writer` did not
    /// commit a write of `key` before the instant. `writer` has a final
    /// status.
    async fn written_value(
        &self,
        key: &LogicalKey,
        writer: &TxId,
        ids: &MarkIds,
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
                    TxCommitStatus::Committed
                        if committed.value.not_written
                            || committed.after_instant == Some(ids.instant) =>
                    {
                        return Ok(None);
                    }
                    TxCommitStatus::Committed if committed.value.deleted => return Ok(Some(None)),
                    TxCommitStatus::Committed => return Ok(Some(Some(committed.value.value))),
                    TxCommitStatus::Aborted | TxCommitStatus::Wounded => return Ok(None),
                    TxCommitStatus::Pending if requirement == Requirement::ANY => {
                        // Barrier: fresh state. The writer has a final status.
                        requirement = self.fresh();
                    }
                    status => {
                        return Err(TransError::other(format!(
                            "a writer of the backup instant has the status {status:?}"
                        )));
                    }
                },
                CommittedValue::NoValueAfter {
                    status: TxCommitStatus::BlindWounded,
                    ..
                } => return Ok(None),
                // GC keeps each record with writes while the copy runs, so a
                // record that is gone is a broken backup, not a stale read.
                CommittedValue::NoValueAfter { .. } => {
                    return Err(TransError::other(
                        "a record that holds a value of the backup instant is gone",
                    ));
                }
            }
        }
    }
}

/// The position of the copy in the chain of leaves at the backup instant.
struct Chain {
    /// The low key of the next leaf. `None` means that the chain ended.
    high: Option<Vec<u8>>,
    /// The next leaf, when a leaf before it named it.
    expected: Option<ObjectPath>,
}

impl Default for Chain {
    fn default() -> Self {
        Self {
            high: Some(Vec::new()),
            expected: None,
        }
    }
}

/// The state of the copy of one collection.
struct LeafCopy<'c, 'd> {
    chain: &'c mut Chain,
    ids: &'c MarkIds,
    collection: &'c CollectionAddress,
    chunks: &'c mut ChunkWriter<'d>,
    /// The entries of the copied leaves whose values the copy did not read yet.
    pending: &'c mut Vec<LeafEntry>,
    stats: &'c mut BackupStats,
}

/// Collects the keys of one collection into chunks.
struct ChunkWriter<'a> {
    dest: &'a BackupObjects,
    collection: u64,
    chunk: Vec<BackupEntry>,
    bytes: usize,
    chunks: u64,
}

impl<'a> ChunkWriter<'a> {
    fn new(dest: &'a BackupObjects, collection: u64) -> Self {
        Self {
            dest,
            collection,
            chunk: Vec::new(),
            bytes: 0,
            chunks: 0,
        }
    }

    async fn push(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), TransError> {
        self.bytes += key.len() + value.len();
        self.chunk.push((key, value));
        if self.bytes >= CHUNK_BYTES {
            self.write().await?;
        }
        Ok(())
    }

    async fn write(&mut self) -> Result<(), TransError> {
        self.dest
            .write_chunk(self.collection, self.chunks, &self.chunk)
            .await?;
        self.chunks += 1;
        self.chunk.clear();
        self.bytes = 0;
        Ok(())
    }

    /// Writes the last chunk, and returns the number of chunks.
    async fn finish(mut self) -> Result<u64, TransError> {
        if !self.chunk.is_empty() {
            self.write().await?;
        }
        Ok(self.chunks)
    }
}

/// Returns the state at the backup instant of `node`, which has the mark of
/// `ids`: `kept`, the instant body that the mark names, or else the current
/// node. A node without that mark has none.
fn instant_view<'a>(
    node: &'a Node,
    ids: &MarkIds,
    kept: Option<Arc<InstantBody>>,
) -> Option<InstantView<'a>> {
    node.locks()
        .backup_mark()
        .filter(|mark| MarkIds::of(mark) == *ids)?;
    Some(match kept {
        Some(body) => InstantView::Kept(body),
        None => InstantView::Current(node),
    })
}

/// Reports whether `node` has the mark of `ids` with an instant body.
fn names_instant_body(node: &Node, ids: &MarkIds) -> bool {
    node.locks()
        .backup_mark()
        .is_some_and(|mark| MarkIds::of(mark) == *ids && mark.instant_body().is_some())
}

/// Returns the children of `record`.
fn children(record: &CollectionRecord) -> Vec<CollectionId> {
    record.children().map(|(_, child)| child).collect()
}

fn gap(collection: &CollectionAddress) -> TransError {
    TransError::other(format!(
        "backup found a gap in the leaves of {collection:?}"
    ))
}

/// Hands the identities of a cancelled backup to waited background work.
struct Retirement {
    backups: Backups,
    copy: TxId,
    /// The instant identity that has no final status yet.
    instant: Arc<Mutex<Option<TxId>>>,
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
        let instant = self.instant.lock().unwrap().take();
        background.spawn_waited(|_| async move { backups.retire(&copy, instant).await });
    }
}

/// Parses the name of a backup at its destination.
pub(crate) fn backup_name(name: &str) -> Result<DbPrefix, TransError> {
    DbPrefix::try_from(name)
        .map_err(|error| TransError::InvalidInput(format!("invalid backup name: {error}")))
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

#[cfg(test)]
mod tests;
