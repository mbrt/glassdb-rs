//! Backups of a database at one instant, while writers continue (ADR-126).
//!
//! A backup has two identities. The copy identity stays pending while the
//! backup runs, and the backup registry lists it, so GC keeps the records that
//! the backup reads. The backup puts a mark on each
//! collection record and each leaf, and then commits the instant identity: that
//! commit is the backup instant. Writers keep the state of a marked object at
//! the instant when they change it after the instant, and the copy reads that
//! state.

mod body_cleanup;
mod copy;
mod instant;
mod leaf_marker;
mod record_marker;

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_concurr::{Background, RetrySchedule, rt};
use glassdb_data::{DbPrefix, TxId};
use glassdb_storage::transaction::TxRecordStore;
use glassdb_storage::{
    BackupEntry, BackupManifest, BackupObjects, CollectionStore, InstantBodyStore, NodeStore,
    Timeline,
};

use crate::backup_marks::BackupMarks;
use crate::error::TransError;
use crate::listed_backups::{ListedBackups, RunningBackup};
use crate::monitor::{Monitor, TxRecoveryManifest};
use crate::tlocker::Locker;
pub(crate) use body_cleanup::InstantBodyCleanup;
use copy::CopyStores;
use instant::BackupInstants;
pub(crate) use leaf_marker::LeafMarker;
use record_marker::RecordMarker;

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
    listed: ListedBackups,
    cleanup: InstantBodyCleanup,
    instants: BackupInstants,
    copy: CopyStores,
    monitor: Monitor,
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
        cleanup: InstantBodyCleanup,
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
        let copy = CopyStores {
            db_prefix: db_prefix.clone(),
            records: records.clone(),
            nodes: nodes.clone(),
            tx_records: tx_records.clone(),
            bodies,
            monitor: monitor.clone(),
            timeline: timeline.clone(),
            parallelism,
        };
        let record_marker = RecordMarker {
            records,
            marks,
            tx_records: tx_records.clone(),
            locker,
            monitor: monitor.clone(),
            timeline: timeline.clone(),
            retry,
        };
        let instants = BackupInstants {
            db_prefix,
            nodes,
            record_marker,
            leaf_marker: marker,
            tx_records,
            monitor: monitor.clone(),
            timeline,
            parallelism,
        };
        Self {
            listed,
            cleanup,
            instants,
            copy,
            monitor,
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
        let result = match self.listed.register(copy).await {
            Ok(backup) => self.run(&backup, &dest, &retirement.instant).await,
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
    ///
    /// After a cancellation, a write of the backup can still land. The abort is
    /// clean (`Aborted`, so GC can delete the record) because each late write
    /// is harmless to the database:
    ///
    /// - A mark has no effect, because `copy` is final. GC keeps the record that
    ///   shows this while the registry lists the backup (ADR-126).
    /// - No object has a mark when the registry entry can land late. If GC
    ///   already deleted the record, an instance that reads the entry wounds the
    ///   identity one pending timeout after its first read. No other backup
    ///   starts before that.
    /// - No participant joins a list that opens late, because `copy` is final. A
    ///   late close only stops participants.
    /// - A late removal of replaced backups removes only backups that ended and
    ///   whose marks were replaced.
    /// - A pending record can land only after GC deleted the final one. It
    ///   stays, but nothing depends on its status.
    ///
    /// The commit of the instant identity is an exception: if it is in flight,
    /// the abort keeps its result. If it lands late, the marks still have no
    /// effect. If it never lands, the record stays pending, and GC keeps it.
    async fn retire(&self, copy: &TxId, instant: Option<TxId>) {
        if let Some(instant) = instant {
            abort(&self.monitor, &instant).await;
        }
        // An abort ends the effect of the marks and the pin of the committed
        // records with writes. The registry keeps the entry, because the marks
        // stay until the instant of a later backup replaces them.
        abort(&self.monitor, copy).await;
        // After the abort, writers stop to create instant bodies once they
        // read the status of `copy`. The next backup or a full GC deletes a
        // body that one creates later, or that a failed delete leaves.
        if let Err(error) = self.cleanup.delete_all().await {
            tracing::debug!(target: "glassdb::backup", %error, "deleting instant bodies failed");
        }
    }

    /// Takes the backup instant, then writes the state at that instant.
    /// `slot` holds the instant identity while it has no final status.
    async fn run(
        &self,
        backup: &RunningBackup,
        dest: &BackupObjects,
        slot: &Mutex<Option<TxId>>,
    ) -> Result<BackupStats, TransError> {
        let (ids, mark) = self.instants.take(backup, slot).await?;
        let mut stats = self.copy.of(ids).write_to(dest).await?;
        stats.mark = mark;
        Ok(stats)
    }
}

/// Gives the identity `id` of a backup a final status.
async fn abort(monitor: &Monitor, id: &TxId) {
    if let Err(error) = monitor.abort_owned_tx(id).await {
        tracing::debug!(target: "glassdb::backup", %error, "abort of a backup identity failed");
    }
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
