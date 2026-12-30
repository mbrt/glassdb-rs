//! The side of a backup instant that a locked commit is on (ADR-126).

use glassdb_data::TxId;

use crate::backup::LeafMarker;
use crate::backup_marks::{BackupMarks, MarkState};
use crate::collection_coordination::DirectoryLocks;
use crate::collections::{CatalogAccesses, CollectionLifecycle, CollectionOp};
use crate::error::TransError;
use crate::tlocker::{LockedTx, Locker};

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

    /// Takes the backup side of a locked commit that holds all its locks and
    /// drop intents (ADR-126). Returns the instant identity of the backup
    /// instant that the commit is after. `locked` and `directories` are its key
    /// and directory locks, and `catalog` its directory accesses.
    ///
    /// The locks and the intents keep the commit from following a writer that
    /// takes its side later. Before its intents land, a drop can still follow a
    /// writer of its collection that is after the instant. A read-only
    /// transaction that does not wait for a pending create or drop (ADR-120,
    /// ADR-127) can still order such a writer before this commit.
    ///
    /// A commit that locked no marked object took each lock before the last
    /// mark, so it is before the instant. A drop that locked the parent record
    /// before its mark ends before that mark lands.
    pub(super) async fn take_side(
        &self,
        locked: &LockedTx,
        directories: &DirectoryLocks,
        catalog: &CatalogAccesses,
    ) -> Result<Option<TxId>, TransError> {
        let records = self.locker.collections().backup_marks(directories).await?;
        let mut marks = locked.backup_marks();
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
        self.marks.side(marks).await
    }
}
