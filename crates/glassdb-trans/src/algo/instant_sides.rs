//! The side of each instant that a locked commit is on (ADR-126, ADR-134).

use glassdb_data::TxId;

use crate::backup_participants::{Admitted, BackupParticipants, CommitPermit};
use crate::collection_coordination::DirectoryLocks;
use crate::collections::{CatalogAccesses, CollectionLifecycle, CollectionOp};
use crate::error::TransError;
use crate::leaf_marker::LeafMarker;
use crate::mark_rules::{MarkRules, MarkState};
use crate::tlocker::{LockedTx, Locker};

/// Decides which side of each instant a locked commit is on, and marks the
/// collections that the commit creates while a backup marks.
#[derive(Clone)]
pub(crate) struct CommitSides {
    locker: Locker,
    lifecycle: CollectionLifecycle,
    marker: LeafMarker,
    marks: MarkRules,
    participants: BackupParticipants,
}

/// The sides of the instants that a locked commit is on.
#[derive(Default)]
pub(super) struct InstantSides {
    /// The instant identities of the instants that the commit is after.
    pub(super) after_instants: Vec<TxId>,
    /// The permits for the pending backup instants that the commit is before.
    permits: Vec<CommitPermit>,
}

impl InstantSides {
    /// Ends the sides with the result of the write of the committed record.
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

impl CommitSides {
    pub(crate) fn new(
        locker: Locker,
        lifecycle: CollectionLifecycle,
        marker: LeafMarker,
        marks: MarkRules,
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

    /// Takes the sides of the locked commit `id`, which holds all its locks and
    /// drop intents. `locked` and `directories` are its key and directory locks,
    /// and `catalog` its directory accesses.
    ///
    /// A commit is before an instant only if its committed record lands before
    /// it (ADR-134). A read-only transaction that does not wait for the commit
    /// can order it after each transaction that committed before it, so no later
    /// rule keeps it before the instant. The caller writes the committed record
    /// while it holds the returned sides.
    ///
    /// A commit that locked no marked object is before the instant: the marks
    /// wait for the writers that hold locks when they land. A commit without
    /// writes is on no side: an instant shows nothing of it, and its locks prove
    /// that it read the current state.
    pub(super) async fn take(
        &self,
        id: &TxId,
        locked: &LockedTx,
        directories: &DirectoryLocks,
        catalog: &CatalogAccesses,
    ) -> Result<InstantSides, TransError> {
        if !locked.has_writes() && !catalog.has_writes() {
            return Ok(InstantSides::default());
        }
        let mut marked = self.locker.collections().marks(directories).await?;
        let mut marks = locked.marks();
        marks.extend(marked.values().flatten().copied());
        // A collection that a commit creates below a marked record gets the
        // marks too, before the commit makes it visible. A collection that the
        // commit creates below such a collection gets them in turn, because a
        // create of a child follows the create of its parent.
        for change in &catalog.changes {
            if change.op != CollectionOp::Create {
                continue;
            }
            let mut inherited = marked.get(&change.parent).cloned().unwrap_or_default();
            inherited.retain(|ids| self.marks.known(ids) != MarkState::Ended);
            for ids in &inherited {
                self.lifecycle.mark_created(&change.collection, ids).await?;
                // A split can make the fresh root an index before this, while
                // this transaction fills the root with its locks.
                self.marker.mark_tree(&change.collection, ids).await?;
            }
            marked.insert(change.collection.clone(), inherited);
        }
        // The permits come last, because the backup waits for them.
        let mut sides = InstantSides::default();
        for ids in marks {
            match self.participants.admit_locked(&ids, id).await? {
                Admitted::Unaffected => {}
                Admitted::Before(permit) => sides.permits.push(permit),
                Admitted::After => sides.after_instants.push(ids.instant),
            }
        }
        Ok(sides)
    }
}
