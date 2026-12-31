//! The side of each instant that a locked commit is on (ADR-126, ADR-133,
//! ADR-134).

use futures::future::try_join_all;
use glassdb_data::TxId;
use glassdb_storage::MarkKind;

use crate::backup_participants::{Admitted, BackupParticipants, CommitPermit};
use crate::collection_coordination::DirectoryLocks;
use crate::collections::{CatalogAccesses, CollectionLifecycle, CollectionOp};
use crate::error::TransError;
use crate::instant::{MarkRules, MarkState};
use crate::leaf_marker::LeafMarker;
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
        let mut marked = self
            .locker
            .collections()
            .marks(directories.collections())
            .await?;
        let mut marks = locked.marks();
        marks.extend(marked.values().flatten().copied());
        // A snapshot of a dropped collection marks the record of the
        // collection, and can leave the record of the parent without a mark
        // (ADR-133).
        let dropped = self.locker.collections().marks(catalog.dropped()).await?;
        marks.extend(dropped.into_values().flatten());
        // A collection that a commit creates below a record with the mark of a
        // backup gets the mark too, before the commit makes it visible. A
        // collection that the commit creates below such a collection gets it in
        // turn, because a create of a child follows the create of its parent.
        for change in &catalog.changes {
            if change.op != CollectionOp::Create {
                continue;
            }
            let backup = marked.get(&change.parent).and_then(|marks| {
                marks
                    .iter()
                    .find(|ids| ids.kind == MarkKind::Backup)
                    .copied()
            });
            if let Some(ids) = backup
                && self.marks.known(&ids) != MarkState::Ended
            {
                self.lifecycle
                    .mark_created(&change.collection, &ids)
                    .await?;
                // A split can make the fresh root an index before this, while
                // this transaction fills the root with its locks.
                self.marker.mark_tree(&change.collection, &ids).await?;
                marked.insert(change.collection.clone(), vec![ids]);
            }
        }
        // The permits come last, because the backup waits for them. So the
        // commit first waits for the pending snapshots, together: a wait for an
        // older one must not delay the wound of a younger one, which can wait
        // for the locks of this commit.
        let (snapshots, backups): (Vec<_>, Vec<_>) = marks
            .into_iter()
            .partition(|ids| ids.kind == MarkKind::Snapshot);
        let mut sides = InstantSides::default();
        for marks in [snapshots, backups] {
            let admitted = marks
                .iter()
                .map(|ids| self.participants.admit_locked(ids, id));
            for (ids, admitted) in marks.iter().zip(try_join_all(admitted).await?) {
                match admitted {
                    Admitted::Unaffected => {}
                    Admitted::Before(permit) => sides.permits.push(permit),
                    Admitted::After => sides.after_instants.push(ids.instant),
                }
            }
        }
        Ok(sides)
    }
}
