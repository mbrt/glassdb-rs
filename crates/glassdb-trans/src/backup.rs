//! Backups of a database at one instant, while writers continue (ADR-126).
//!
//! A backup has two identities. The copy identity stays pending while the
//! backup runs, and the backup registry lists it, so GC keeps the records that
//! the backup reads. The backup puts a mark on each
//! collection record and each leaf, and then commits the instant identity: that
//! commit is the backup instant. Writers keep the state of a marked object at
//! the instant when they change it after the instant, and the copy reads that
//! state.

mod copy;
mod listed;

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_concurr::{Background, RetrySchedule, map_all_bounded, probe, rt};
use glassdb_data::{CollectionAddress, CollectionId, DbPrefix, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{
    BackupEntry, BackupManifest, BackupMark, BackupObjects, CasRetries, CollectionRecord,
    CollectionStore, Converged, Decision, Fenced, InstantBodyStore, LockType, NodeStore,
    Requirement, StorageError, Timeline,
};

use crate::backup_marks::{BackupMarks, LeafMarker, MarkIds, MarkState};
use crate::error::TransError;
use crate::monitor::{Monitor, TxFinalStatus, TxRecoveryManifest};
use crate::tlocker::Locker;
use copy::CopyStores;
pub(crate) use listed::ListedBackups;
// Fixture: see `listed_fixture`.
#[cfg(test)]
pub(crate) use listed::listed_fixture;

/// The backup instants that a backup tries before it fails, when the lease of
/// its instant identity expires before the commit, or when a participant does
/// not acknowledge its wound.
const INSTANT_ATTEMPTS: u32 = 3;

/// The time between two checks for the acknowledgement of a participant. It is
/// about one round trip to an object store.
const ACKNOWLEDGEMENT_POLL: Duration = Duration::from_millis(50);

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

/// Takes backups of one database.
#[derive(Clone)]
pub(crate) struct Backups {
    db_prefix: DbPrefix,
    records: CollectionStore,
    /// Puts the marks on the leaves.
    marker: LeafMarker,
    marks: BackupMarks,
    copy: CopyStores,
    nodes: NodeStore,
    tx_records: TxRecordStore,
    listed: ListedBackups,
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
        listed: ListedBackups,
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
            copy: CopyStores {
                db_prefix: db_prefix.clone(),
                records: records.clone(),
                nodes: nodes.clone(),
                tx_records: tx_records.clone(),
                bodies,
                monitor: monitor.clone(),
                timeline: timeline.clone(),
                parallelism,
            },
            db_prefix,
            records,
            marker,
            marks,
            nodes,
            tx_records,
            listed,
            locker,
            monitor,
            timeline,
            retry,
            parallelism,
            background,
        }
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
        if self.listed.copy_in_progress().await? {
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
        let result = match self.listed.add(copy).await {
            Ok(()) => self.run(&copy, &dest, &retirement.instant).await,
            Err(error) => Err(error),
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
        if let Err(error) = self.listed.delete_instant_bodies().await {
            tracing::debug!(target: "glassdb::backup", %error, "deleting instant bodies failed");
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
        let mut stats = self.copy.of(ids).write_to(dest).await?;
        stats.mark = mark;
        Ok(stats)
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
                self.listed.open(&ids).await?;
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
                self.listed.forget_replaced(copy).await;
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
        let participants = self.listed.close(copy).await?;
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
}

/// Returns the children of `record`.
fn children(record: &CollectionRecord) -> Vec<CollectionId> {
    record.children().map(|(_, child)| child).collect()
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
