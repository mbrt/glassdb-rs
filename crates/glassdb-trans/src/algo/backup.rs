//! The side of a backup instant that a locked commit is on (ADR-126,
//! ADR-134).

use glassdb_data::TxId;

use crate::backup::LeafMarker;
use crate::backup_marks::{BackupMarks, MarkState};
use crate::backup_participants::{Admitted, BackupParticipants, CommitPermit, PermittedCommit};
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
    participants: BackupParticipants,
}

/// The backup side of a locked commit.
#[derive(Default)]
pub(super) struct BackupSide {
    /// The instant identity of the backup instant that the commit is after.
    pub(super) after_instant: Option<TxId>,
    /// The permits for the pending instants that the commit is before.
    permits: Vec<CommitPermit>,
}

impl BackupSide {
    /// Ends the side with the result of the write of the committed record.
    pub(super) fn end<T>(self, committed: &Result<T, TransError>) {
        // After any other error, the record can still land. The dropped permits
        // then make the participant fence it.
        if matches!(committed, Ok(_) | Err(TransError::Wounded)) {
            for permit in self.permits {
                permit.settle();
            }
        }
    }
}

impl CommitBackup {
    pub(crate) fn new(
        locker: Locker,
        lifecycle: CollectionLifecycle,
        marker: LeafMarker,
        marks: BackupMarks,
        participants: BackupParticipants,
    ) -> Self {
        Self {
            locker,
            lifecycle,
            marker,
            marks,
            participants,
        }
    }

    /// Takes the backup side of the locked commit `id`, which holds all its
    /// locks and drop intents. `locked` and `directories` are its key and
    /// directory locks, and `catalog` its directory accesses.
    ///
    /// A commit is before an instant only if its committed record lands before
    /// it (ADR-134). A read-only transaction that does not wait for the commit
    /// can order it after each transaction that committed before it, so no later
    /// rule keeps it before the instant. The caller writes the committed record
    /// while it holds the returned side.
    ///
    /// A commit that locked no marked object is before the instant: the marks
    /// wait for the writers that hold locks when they land. A commit without
    /// writes is on no side: a backup holds nothing of it, and its locks prove
    /// that it read the current state.
    pub(super) async fn take_side(
        &self,
        id: &TxId,
        locked: &LockedTx,
        directories: &DirectoryLocks,
        catalog: &CatalogAccesses,
    ) -> Result<BackupSide, TransError> {
        if !locked.has_writes() && !catalog.has_writes() {
            return Ok(BackupSide::default());
        }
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
        // The permits come last, because the backup waits for them.
        let commit = PermittedCommit::Locked(*id);
        let (mut after, mut permits) = (Vec::new(), Vec::new());
        for ids in marks {
            match self.participants.admit_locked(&ids, &commit).await? {
                Admitted::Unaffected => {}
                Admitted::Before(permit) => permits.push(permit),
                Admitted::After => after.push(ids),
            }
        }
        Ok(BackupSide {
            after_instant: self.marks.running(after).await?,
            permits,
        })
    }
}
