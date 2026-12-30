//! The backups that the backup registry lists (ADR-126).

use std::collections::BTreeSet;

use futures::FutureExt;
use glassdb_concurr::{RetrySchedule, rt};
use glassdb_data::{DbPrefix, TxId};
use glassdb_storage::{
    BackupMark, BackupRegistry, BackupRegistryStore, Requirement, StorageError, Timeline,
};

use crate::error::TransError;
use crate::monitor::Monitor;

/// The attempts of a change of the backup registry, and of a wait for a final
/// status, after a transient error. A few attempts cover a short failure, and
/// an outage still ends the backup.
const BACKUP_ATTEMPTS: u32 = 8;

/// The identities that a mark names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct MarkIds {
    pub(crate) instant: TxId,
    pub(crate) copy: TxId,
}

impl MarkIds {
    pub(crate) fn of(mark: &BackupMark) -> Self {
        Self {
            instant: *mark.instant(),
            copy: *mark.copy(),
        }
    }
}

/// The backups of one database that the backup registry lists.
///
/// The registry lists a backup from before its first mark until the instant of
/// a later backup replaces its marks.
#[derive(Clone)]
pub(crate) struct ListedBackups {
    db_prefix: DbPrefix,
    registry: BackupRegistryStore,
    monitor: Monitor,
    timeline: Timeline,
    retry: RetrySchedule,
}

impl ListedBackups {
    pub(crate) fn new(
        db_prefix: DbPrefix,
        registry: BackupRegistryStore,
        monitor: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
    ) -> Self {
        Self {
            db_prefix,
            registry,
            monitor,
            timeline,
            retry,
        }
    }

    /// Reports whether a mark can name an identity of the backup of the copy
    /// identity `copy`.
    pub(crate) async fn lists(&self, copy: &TxId) -> Result<bool, TransError> {
        Ok(self.read().await?.lists(copy))
    }

    /// Reports whether a backup participant can join the instant identity of
    /// `ids` (ADR-132).
    pub(crate) async fn accepts_participants(&self, ids: &MarkIds) -> Result<bool, TransError> {
        Ok(self.read().await?.is_open(&ids.copy, &ids.instant))
    }

    /// Adds the backup participant `participant` to the instant identity of
    /// `ids`. Returns `false` if the backup accepts no participant for it. The
    /// participant can be listed after an error.
    pub(crate) async fn add_participant(
        &self,
        ids: &MarkIds,
        participant: TxId,
    ) -> Result<bool, TransError> {
        let registry = self
            .registry
            .change(&self.db_prefix, |registry| {
                registry.join(&ids.copy, &ids.instant, participant)
            })
            .await?;
        Ok(registry.is_open(&ids.copy, &ids.instant))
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
        let requirement = Requirement::after(self.timeline.currentness_barrier());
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

    /// Lists the backup of the copy identity `copy`, before its first mark.
    pub(crate) async fn register(&self, copy: TxId) -> Result<RunningBackup, TransError> {
        self.registry
            .change(&self.db_prefix, |registry| registry.add(copy))
            .await?;
        Ok(RunningBackup {
            listed: self.clone(),
            copy,
        })
    }

    /// Changes the backup registry with the idempotent `change`, and returns
    /// its new state. It tries again after a transient error, because the marks
    /// before it can have taken hours.
    async fn change(
        &self,
        change: impl Fn(&mut BackupRegistry),
    ) -> Result<BackupRegistry, TransError> {
        let mut backoff = self.retry.backoff();
        for _ in 1..BACKUP_ATTEMPTS {
            match self.registry.change(&self.db_prefix, &change).await {
                Err(StorageError::Unavailable(_)) => rt::sleep(backoff.next_delay()).await,
                result => return Ok(result?),
            }
        }
        Ok(self.registry.change(&self.db_prefix, &change).await?)
    }

    /// Waits for the final status of `id`, which a backup or a commit waits
    /// for before it goes on (ADR-134). It tries again after a transient error,
    /// as [`Self::change`] does.
    pub(crate) async fn await_final(&self, id: &TxId) -> Result<(), TransError> {
        let mut backoff = self.retry.backoff();
        for _ in 1..BACKUP_ATTEMPTS {
            match self.monitor.await_tx_final(id).await {
                Err(TransError::Storage(StorageError::Unavailable(_))) => {
                    rt::sleep(backoff.next_delay()).await;
                }
                result => return result.map(drop),
            }
        }
        self.monitor.await_tx_final(id).await.map(drop)
    }

    async fn read(&self) -> Result<BackupRegistry, TransError> {
        // Barrier: fresh state. The registry lists a backup before its first
        // mark, and a stale state can miss the entry.
        let requirement = Requirement::after(self.timeline.currentness_barrier());
        // The box hides the type of the registry read. Without it, the futures
        // of a commit nest too deep for the compiler to prove that they are
        // `Send`.
        Ok(self
            .registry
            .read(&self.db_prefix, requirement)
            .boxed()
            .await?)
    }
}

/// A backup that the registry lists, for the code that runs it. Only
/// [`ListedBackups::register`] makes one.
///
/// A drop does not end the backup: the registry lists it until the instant of a
/// later backup.
pub(crate) struct RunningBackup {
    listed: ListedBackups,
    copy: TxId,
}

impl RunningBackup {
    /// Returns the copy identity.
    pub(crate) fn copy(&self) -> &TxId {
        &self.copy
    }

    /// Lets participants join the instant identity `instant`, and forgets those
    /// of an earlier instant identity of the same backup.
    pub(crate) async fn open(&self, instant: TxId) -> Result<(), TransError> {
        self.listed
            .change(|registry| registry.open(&self.copy, instant))
            .await?;
        Ok(())
    }

    /// Lets no further participant join the backup. Returns each one that joined.
    pub(crate) async fn close(&self) -> Result<Vec<TxId>, TransError> {
        let registry = self
            .listed
            .change(|registry| registry.close(&self.copy))
            .await?;
        Ok(registry.participants(&self.copy).copied().collect())
    }

    /// Removes from the registry each other backup whose copy identity is
    /// final, after the instant of this backup committed. Each object now has
    /// the mark of this backup, which replaced the marks of the ended backups,
    /// so GC can delete their records (ADR-126). A backup that is still pending
    /// stays listed. A failed change only keeps records longer.
    pub(crate) async fn forget_replaced(&self) {
        let listed = &self.listed;
        let forgotten = async {
            let registry = listed.read().await?;
            let mut ended = BTreeSet::new();
            for id in registry.copy_identities().filter(|id| **id != self.copy) {
                if listed.monitor.tx_status(id).await?.is_final() {
                    ended.insert(*id);
                }
            }
            if ended.is_empty() {
                return Ok(());
            }
            listed
                .registry
                .change(&listed.db_prefix, |registry| {
                    registry.remove(|id| ended.contains(id));
                })
                .await?;
            Ok::<_, TransError>(())
        };
        if let Err(error) = forgotten.await {
            tracing::debug!(target: "glassdb::backup", %error, "removing replaced backups failed");
        }
    }
}

// Fixture: the listed backups of the database `db` over the stores of a unit
// test.
#[cfg(test)]
pub(crate) fn listed_fixture(
    monitor: &Monitor,
    objects: &glassdb_storage::CachedStore,
    timeline: &Timeline,
) -> ListedBackups {
    ListedBackups::new(
        DbPrefix::try_from("db").unwrap(),
        BackupRegistryStore::new(objects.clone()),
        monitor.clone(),
        timeline.clone(),
        RetrySchedule::default(),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use glassdb_backend::memory::MemoryBackend;
    use glassdb_storage::transaction::{TxCommitStatus, TxRecord};

    use super::*;
    use crate::engine::{AssemblyFixture, EngineConfig};

    fn db() -> DbPrefix {
        DbPrefix::try_from("db").unwrap()
    }

    fn id(byte: u8) -> TxId {
        TxId::from_bytes([byte; 16])
    }

    // After its instant commits, a backup removes from the registry each other
    // backup that ended, because its marks replaced theirs. A backup that is
    // still pending, for example one that started at the same time, stays listed:
    // its copy can still run, and its marks can still have an effect (ADR-126).
    #[tokio::test]
    async fn an_instant_keeps_the_pending_backups_listed() {
        let config = EngineConfig::default();
        let fixture = AssemblyFixture::new(Arc::new(MemoryBackend::new()), db(), &config);
        let (ended, pending, current) = (id(1), id(2), id(3));
        for (copy, status) in [
            (ended, TxCommitStatus::Aborted),
            (pending, TxCommitStatus::Pending),
            (current, TxCommitStatus::Pending),
        ] {
            let mut record = TxRecord::new(copy, status);
            record.timestamp = Some(rt::WallTime::now());
            fixture.tx_records.set(&record).await.unwrap();
        }
        let registry = BackupRegistryStore::new(fixture.objects.clone());
        for copy in [ended, pending] {
            registry
                .change(&db(), |listed| listed.add(copy))
                .await
                .unwrap();
        }

        fixture
            .listed_backups
            .register(current)
            .await
            .unwrap()
            .forget_replaced()
            .await;

        let listed: BTreeSet<TxId> = registry
            .read(
                &db(),
                Requirement::after(fixture.timeline.currentness_barrier()),
            )
            .await
            .unwrap()
            .copy_identities()
            .copied()
            .collect();
        assert_eq!(listed, BTreeSet::from([pending, current]));
    }
}
