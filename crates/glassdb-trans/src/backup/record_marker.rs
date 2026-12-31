//! The marks of a backup on collection records (ADR-126).

use glassdb_concurr::RetrySchedule;
use glassdb_data::{CollectionAddress, CollectionId, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{
    CasRetries, CollectionRecord, CollectionStore, Converged, Decision, Fenced, InstantMark,
    LockType, MarkIds, Requirement, StorageError, Timeline,
};

use crate::error::TransError;
use crate::mark_rules::MarkRules;
use crate::monitor::Monitor;
use crate::tlocker::Locker;

/// Puts the marks of a backup on collection records.
#[derive(Clone)]
pub(super) struct RecordMarker {
    pub(super) records: CollectionStore,
    pub(super) marks: MarkRules,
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
                        if record.marks().get(&ids.instant).is_some() {
                            return Ok(Decision::Done(children(&record)));
                        }
                        let Some(removable) =
                            self.marks.ended_marks_for_room(record.marks(), ids).await?
                        else {
                            return Err(TransError::BackupInProgress);
                        };
                        for ended in &removable {
                            record.marks_mut().remove(ended);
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
                        assert!(record.marks_mut().install(InstantMark::new(*ids)));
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
