//! The marks of a backup on collection records (ADR-126).

use glassdb_concurr::RetrySchedule;
use glassdb_data::{CollectionAddress, CollectionId, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{
    BackupMark, CasRetries, CollectionRecord, CollectionStore, Converged, Decision, Fenced,
    LockType, Requirement, StorageError, Timeline,
};

use crate::backup_marks::{BackupMarks, MarkState};
use crate::backup_retry::retry_transient;
use crate::error::TransError;
use crate::listed_backups::MarkIds;
use crate::monitor::Monitor;
use crate::tlocker::Locker;

/// Puts the marks of a backup on collection records.
#[derive(Clone)]
pub(super) struct RecordMarker {
    pub(super) records: CollectionStore,
    pub(super) marks: BackupMarks,
    pub(super) tx_records: TxRecordStore,
    /// Writes back the committed directory changes that a mark waits for.
    pub(super) locker: Locker,
    pub(super) monitor: Monitor,
    pub(super) timeline: Timeline,
    pub(super) retry: RetrySchedule,
}

impl RecordMarker {
    /// Puts the mark of `ids` on the record of `collection`, and returns the
    /// children of the record. It first waits for each pending writer of the
    /// directory, and writes back each committed one: a writer that locked
    /// the record before the mark does not mark the collections that it
    /// creates.
    pub(super) async fn mark(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<Vec<CollectionId>, TransError> {
        retry_transient(self.retry, || self.try_mark(collection, ids)).await
    }

    async fn try_mark(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<Vec<CollectionId>, TransError> {
        let wait = self.monitor.holder_wait().of(&ids.copy);
        let wait = &wait;
        loop {
            let marked = self
                .records
                .converge(
                    collection,
                    // Proof: conditional mutation for a mark.
                    Requirement::ANY,
                    CasRetries::Unbounded(self.retry),
                    |mut record, _| async move {
                        if !self.replace_mark(&mut record, ids).await? {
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
    async fn replace_mark(
        &self,
        record: &mut CollectionRecord,
        ids: &MarkIds,
    ) -> Result<bool, TransError> {
        let Some(found) = record.backup_mark().map(MarkIds::of) else {
            return Ok(true);
        };
        if found == *ids {
            return Ok(false);
        }
        if self.marks.refreshed(&found).await? != MarkState::Ended {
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

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a holder that can have left the record).
        Requirement::after(self.timeline.currentness_barrier())
    }
}

/// Returns the children of `record`.
fn children(record: &CollectionRecord) -> Vec<CollectionId> {
    record.children().map(|(_, child)| child).collect()
}
