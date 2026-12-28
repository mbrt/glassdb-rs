//! The side of a backup instant that a locked commit is on (ADR-126).

use glassdb_data::TxId;

use super::acquisition::HeldLocks;
use crate::backup_marks::{BackupMarks, LeafMarker, MarkState};
use crate::collection_coordination::DirectoryLocks;
use crate::collections::{CatalogAccesses, CollectionLifecycle, CollectionOp};
use crate::error::TransError;
use crate::tlocker::Locker;

/// Decides which side of a backup instant a locked commit is on, and marks the
/// collections that the commit creates while a backup marks.
#[derive(Clone)]
pub(crate) struct CommitBackup {
    locker: Locker,
    lifecycle: CollectionLifecycle,
    marker: LeafMarker,
    marks: BackupMarks,
}

impl CommitBackup {
    pub(crate) fn new(
        locker: Locker,
        lifecycle: CollectionLifecycle,
        marker: LeafMarker,
        marks: BackupMarks,
    ) -> Self {
        Self {
            locker,
            lifecycle,
            marker,
            marks,
        }
    }

    /// Takes the backup side of a locked commit that holds all its locks,
    /// before its validation (ADR-126). Returns the instant identity of the
    /// backup instant that the commit is after, which the write-back of the
    /// keys in `held` also uses. `directories` are the directory locks of the
    /// commit, and `catalog` its directory accesses.
    ///
    /// The locks keep the commit in its place from this read to its commit. A
    /// commit that locked no marked object took each lock before the last
    /// mark, so it is before the instant.
    pub(super) async fn take_side(
        &self,
        held: &mut HeldLocks,
        directories: &DirectoryLocks,
        catalog: &CatalogAccesses,
    ) -> Result<Option<TxId>, TransError> {
        let records = self.locker.collections().backup_marks(directories).await?;
        let mut marks = held.keys.backup_marks();
        marks.extend(records.values().copied());
        // A collection that a commit creates below a marked record gets the
        // mark too, before the commit makes it visible. A collection that the
        // commit creates below such a collection gets it in turn, because a
        // create of a child follows the create of its parent.
        let mut marked = records;
        for change in &catalog.changes {
            if change.op == CollectionOp::Create
                && let Some(ids) = marked.get(&change.parent).copied()
                && self.marks.known(&ids) != MarkState::Ended
            {
                self.lifecycle
                    .mark_created(&change.collection, &ids)
                    .await?;
                // A split can make the fresh root an index before this, while
                // this transaction fills the root with its locks.
                self.marker.mark_tree(&change.collection, &ids).await?;
                marked.insert(change.collection.clone(), ids);
            }
        }
        let after_instant = self.marks.side(marks).await?;
        held.keys.set_after_instant(after_instant);
        Ok(after_instant)
    }
}
