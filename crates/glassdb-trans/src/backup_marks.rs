//! What the writers of a database do with backup marks (ADR-126).
//!
//! A mark has an effect while its copy identity has no final status and its
//! instant identity did not end without a commit. The status of the instant
//! identity puts each writer on one side of the backup instant:
//!
//! - A locked commit that locked a marked object reads the status after its
//!   last lock. A committed instant identity puts it after the instant.
//! - A direct commit lands on a marked leaf before the instant only with a
//!   permit of a backup participant (ADR-132), and else only after it knows that
//!   the instant identity committed.
//! - A change of a value on a marked object after the instant creates the
//!   instant body of the object, and its CAS names the body in the mark.

use glassdb_data::{CollectionAddress, InstantObject, ObjectPath, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    BackupMark, CollectionRecord, InstantBody, InstantBodyStore, Node, NodeLocks,
};

use crate::error::TransError;
use crate::listed_backups::{ListedBackups, MarkIds};
use crate::monitor::Monitor;

/// What this database instance knows of a mark, without backend I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkState {
    /// The mark has no effect: the copy ended, or the backup ended before its
    /// instant. A CAS can remove it.
    Ended,
    /// The instant identity committed, and the copy can still run.
    AfterInstant,
    /// The instant identity has no known final status.
    Unknown,
}

/// What a writer knows of its backup side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KnownSide {
    /// The writer does not know its side, for example a helper that applies
    /// the value of another transaction.
    Unknown,
    /// The side that the locked commit of the writer took: after the instant
    /// of `after_instant`, and before each other instant.
    Known { after_instant: Option<TxId> },
}

impl KnownSide {
    /// Reports whether the writer is known to be before the instant of the
    /// instant identity `instant`.
    pub(crate) fn before(&self, instant: &TxId) -> bool {
        matches!(self, Self::Known { after_instant } if after_instant.as_ref() != Some(instant))
    }
}

/// The backup marks of one database instance: what a mark means for a
/// writer, and the instant bodies that writers keep (ADR-126).
#[derive(Clone)]
pub(crate) struct BackupMarks {
    monitor: Monitor,
    bodies: InstantBodyStore,
    backups: ListedBackups,
}

impl BackupMarks {
    pub(crate) fn new(monitor: Monitor, bodies: InstantBodyStore, backups: ListedBackups) -> Self {
        Self {
            monitor,
            bodies,
            backups,
        }
    }

    /// Returns what this instance knows of the mark `ids`, without I/O.
    pub(crate) fn known(&self, ids: &MarkIds) -> MarkState {
        if self.monitor.known_final_status(&ids.copy).is_some() {
            return MarkState::Ended;
        }
        match self.monitor.known_final_status(&ids.instant) {
            Some(TxCommitStatus::Committed) => MarkState::AfterInstant,
            Some(_) => MarkState::Ended,
            None => MarkState::Unknown,
        }
    }

    /// Reports whether the instant identity of `ids` committed, and its
    /// backup can still have an effect. It reads at a fresh barrier unless
    /// this instance knows a final status.
    pub(crate) async fn instant_committed(&self, ids: &MarkIds) -> Result<bool, TransError> {
        Ok(self.can_have_effect(ids).await?
            && self.monitor.tx_status(&ids.instant).await? == TxCommitStatus::Committed)
    }

    /// Reports whether the backup of `ids` ended. It reads at a fresh barrier
    /// unless this instance knows a final status.
    pub(crate) async fn copy_ended(&self, ids: &MarkIds) -> Result<bool, TransError> {
        Ok(
            !self.can_have_effect(ids).await?
                || self.monitor.tx_status(&ids.copy).await?.is_final(),
        )
    }

    /// Reports whether the mark `ids` can have an effect: this instance does
    /// not know that its copy identity is final, and the registry lists its
    /// backup. A later backup instant replaces the marks of an ended backup on
    /// each object that the later backup visits, but the records of dropped
    /// collections, index nodes, and drained leaves can keep an old mark. GC
    /// keeps the records of a listed backup, so the status reads after a
    /// `true` find them (ADR-126).
    async fn can_have_effect(&self, ids: &MarkIds) -> Result<bool, TransError> {
        if self.monitor.known_final_status(&ids.copy).is_some() {
            return Ok(false);
        }
        self.backups.lists(&ids.copy).await
    }

    /// Returns the state of the mark `ids`. It reads at a fresh barrier the
    /// status of each identity that this instance does not know as final.
    pub(crate) async fn refreshed(&self, ids: &MarkIds) -> Result<MarkState, TransError> {
        if self.known(ids) == MarkState::Ended || self.copy_ended(ids).await? {
            return Ok(MarkState::Ended);
        }
        Ok(match self.monitor.tx_status(&ids.instant).await? {
            TxCommitStatus::Committed => MarkState::AfterInstant,
            TxCommitStatus::Pending => MarkState::Unknown,
            _ => MarkState::Ended,
        })
    }

    /// Returns the instant identity of the backup instant that a locked
    /// commit is after, from the marks of the objects that it locked. `None`
    /// means that it is before each instant.
    pub(crate) async fn side(
        &self,
        marks: impl IntoIterator<Item = MarkIds>,
    ) -> Result<Option<TxId>, TransError> {
        let mut after = Vec::new();
        for ids in marks {
            let committed = match self.known(&ids) {
                MarkState::Ended => false,
                MarkState::AfterInstant => true,
                MarkState::Unknown => self.instant_committed(&ids).await?,
            };
            if committed {
                after.push(ids);
            }
        }
        // A mark stays on an object that nobody changed until the next backup,
        // so an old mark can name a committed instant whose copy ended. Only
        // one copy runs at a time, so at most one of these marks has a copy
        // that can still run.
        if after.len() > 1 {
            let mut running = Vec::new();
            for ids in after {
                if !self.copy_ended(&ids).await? {
                    running.push(ids);
                }
            }
            after = running;
        }
        Ok(after.first().map(|ids| ids.instant))
    }

    /// Removes from `locks` a leaf mark that this instance knows has ended.
    /// Returns the mark that has an effect or can have one.
    pub(crate) fn prune_leaf(&self, locks: &mut NodeLocks) -> Option<(MarkIds, MarkState)> {
        let ids = MarkIds::of(locks.backup_mark()?);
        match self.known(&ids) {
            MarkState::Ended => {
                locks.remove_backup_mark(&ids.instant);
                None
            }
            state => Some((ids, state)),
        }
    }

    /// Decides what a CAS does with `mark`. `changes_values` tells whether the
    /// CAS changes a value or a child of the object, and `writers` are the
    /// sides of the writers whose values it applies.
    async fn decide(
        &self,
        mark: &BackupMark,
        changes_values: bool,
        mut writers: impl Iterator<Item = KnownSide>,
    ) -> Result<MarkChange, TransError> {
        let ids = MarkIds::of(mark);
        let state = self.known(&ids);
        if state == MarkState::Ended {
            return Ok(MarkChange::Remove);
        }
        if mark.instant_body().is_some() || !changes_values {
            return Ok(MarkChange::Keep);
        }
        // A writer after the instant read the commit of the instant identity
        // before its own commit, so a fresh read sees that commit too. A
        // pending status means that each change of this CAS is before the
        // instant, also if the CAS lands after it. A writer before the instant
        // keeps nothing: the instant body holds its lock, which the copy
        // resolves.
        if state == MarkState::Unknown
            && (writers.all(|side| side.before(&ids.instant))
                || !self.instant_committed(&ids).await?)
        {
            return Ok(MarkChange::Keep);
        }
        Ok(MarkChange::KeepInstantBody(ids))
    }
}

// Fixture: backup marks over the stores of a unit test.
#[cfg(test)]
pub(crate) fn marks_fixture(
    monitor: &Monitor,
    objects: &glassdb_storage::CachedStore,
    timeline: &glassdb_storage::Timeline,
) -> BackupMarks {
    BackupMarks::new(
        monitor.clone(),
        InstantBodyStore::new(objects.clone()),
        crate::listed_backups::listed_fixture(monitor, objects, timeline),
    )
}

/// What a CAS does with the mark of the object that it changes.
enum MarkChange {
    /// It leaves the mark as it is.
    Keep,
    /// It removes the mark, which has no effect.
    Remove,
    /// It names a new instant body of the mark.
    KeepInstantBody(MarkIds),
}

impl BackupMarks {
    /// Prepares the mark in `locks` for a CAS of the node at `path` that
    /// expects `observed`. It removes a mark that has no effect. If the CAS
    /// changes values after the backup instant, it creates the instant body
    /// from `observed` before the CAS, and names it in the mark.
    ///
    /// `changes_values` tells whether the CAS changes a value, and `writers`
    /// are the sides of the writers whose values it applies.
    pub(crate) async fn prepare_node(
        &self,
        path: &ObjectPath,
        observed: &Node,
        locks: &mut NodeLocks,
        changes_values: bool,
        writers: impl Iterator<Item = KnownSide>,
    ) -> Result<(), TransError> {
        let Some(mark) = locks.backup_mark().copied() else {
            return Ok(());
        };
        let ids = match self.decide(&mark, changes_values, writers).await? {
            MarkChange::Keep => return Ok(()),
            MarkChange::Remove => {
                locks.remove_backup_mark(mark.instant());
                return Ok(());
            }
            MarkChange::KeepInstantBody(ids) => ids,
        };
        // An index has no values at the instant.
        let Some(leaf) = observed.instant_leaf() else {
            return Ok(());
        };
        let (collection, id) = match path {
            ObjectPath::TreeRoot { collection } => (collection, None),
            ObjectPath::Node { collection, id } => (collection, Some(*id)),
            _ => return Err(TransError::other(format!("not a tree node: {path}"))),
        };
        let sequence = observed.node_sequence();
        let body = ObjectPath::InstantBody {
            collection: collection.clone(),
            instant: ids.instant,
            object: InstantObject::Node(id),
            sequence,
        };
        if self.keep(&ids, body, InstantBody::Leaf(leaf)).await? {
            locks.keep_instant_body(sequence);
        } else {
            locks.remove_backup_mark(&ids.instant);
        }
        Ok(())
    }

    /// Prepares the mark of `record` for a CAS of the record of `collection`
    /// that expects `observed`, as [`Self::prepare_node`] does for a node. A
    /// change of the children of the record is a change of its values.
    pub(crate) async fn prepare_record(
        &self,
        collection: &CollectionAddress,
        observed: &CollectionRecord,
        record: &mut CollectionRecord,
        writers: impl Iterator<Item = KnownSide>,
    ) -> Result<(), TransError> {
        let Some(mark) = record.backup_mark().copied() else {
            return Ok(());
        };
        let changes_values = !record.children().eq(observed.children());
        let ids = match self.decide(&mark, changes_values, writers).await? {
            MarkChange::Keep => return Ok(()),
            MarkChange::Remove => {
                record.remove_backup_mark(mark.instant());
                return Ok(());
            }
            MarkChange::KeepInstantBody(ids) => ids,
        };
        let sequence = observed.record_sequence();
        let body = ObjectPath::InstantBody {
            collection: collection.clone(),
            instant: ids.instant,
            object: InstantObject::Record,
            sequence,
        };
        let directory = InstantBody::Directory(observed.instant_directory());
        if self.keep(&ids, body, directory).await? {
            record.keep_instant_body(sequence);
        } else {
            record.remove_backup_mark(&ids.instant);
        }
        Ok(())
    }

    /// Creates the instant body `body` at `path`. Returns `false` if the copy
    /// of `ids` ended, so the CAS removes the mark instead. The status read
    /// lets each instance learn that a copy ended, and it runs together with
    /// the create, so it adds no round trip. A body of an ended copy is left
    /// for GC.
    async fn keep(
        &self,
        ids: &MarkIds,
        path: ObjectPath,
        body: InstantBody,
    ) -> Result<bool, TransError> {
        let (created, ended) = futures::join!(self.bodies.create(path, body), self.copy_ended(ids));
        created?;
        Ok(!ended?)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use glassdb_backend::memory::MemoryBackend;
    use glassdb_concurr::{Background, RetrySchedule, rt};
    use glassdb_data::DbPrefix;
    use glassdb_storage::transaction::{TxRecord, TxRecordStore};
    use glassdb_storage::{BackupRegistryStore, CachedStore, Requirement, StorageError, Timeline};

    use super::*;
    use crate::gc_hints::GcHints;
    use crate::monitor::ProtocolTiming;
    use crate::retry_timing::RetryTiming;

    struct Ctx {
        marks: BackupMarks,
        tx_records: TxRecordStore,
        registry: BackupRegistryStore,
        _background: Arc<Background>,
    }

    fn ctx() -> Ctx {
        let timeline = Timeline::new();
        let objects = CachedStore::new(
            Arc::new(MemoryBackend::new()),
            1 << 20,
            timeline.clone(),
            None,
        );
        let registry = BackupRegistryStore::new(objects.clone());
        let tx_records = TxRecordStore::new(objects.clone(), DbPrefix::try_from("db").unwrap());
        let background = Arc::new(Background::new());
        let monitor = Monitor::with_config(
            tx_records.clone(),
            timeline.clone(),
            Arc::downgrade(&background),
            RetryTiming::uniform(RetrySchedule::default()),
            ProtocolTiming::default(),
            GcHints::default(),
        );
        let marks = marks_fixture(&monitor, &objects, &timeline);
        Ctx {
            marks,
            tx_records,
            registry,
            _background: background,
        }
    }

    async fn list(ctx: &Ctx, copy: TxId) {
        ctx.registry
            .change(&DbPrefix::try_from("db").unwrap(), |registry| {
                registry.add(copy);
            })
            .await
            .unwrap();
    }

    fn id(byte: u8) -> TxId {
        TxId::from_bytes([byte; 16])
    }

    async fn store(ctx: &Ctx, id: TxId, status: TxCommitStatus) {
        let mut record = TxRecord::new(id, status);
        record.timestamp = Some(rt::WallTime::now());
        ctx.tx_records.set(&record).await.unwrap();
    }

    // A mark stays on a leaf that nobody changed, so a locked commit can
    // lock objects with the marks of two backups. An instance can know that
    // the old instant committed and not know that its copy ended. The commit
    // must take its side from the backup whose copy runs, whatever the order
    // of the marks.
    #[tokio::test]
    async fn the_side_ignores_an_old_mark_whose_copy_ended() {
        let ctx = ctx();
        let old = MarkIds {
            instant: id(1),
            copy: id(2),
        };
        let new = MarkIds {
            instant: id(3),
            copy: id(4),
        };
        store(&ctx, old.instant, TxCommitStatus::Committed).await;
        store(&ctx, old.copy, TxCommitStatus::Aborted).await;
        store(&ctx, new.instant, TxCommitStatus::Committed).await;
        store(&ctx, new.copy, TxCommitStatus::Pending).await;
        list(&ctx, old.copy).await;
        list(&ctx, new.copy).await;
        let rules = &ctx.marks;
        // The instance learns that the old instant committed, but it does
        // not read the old copy.
        assert!(rules.instant_committed(&old).await.unwrap());
        assert_eq!(rules.known(&old), MarkState::AfterInstant);
        assert!(old < new, "the old mark comes first");

        assert_eq!(rules.side([old, new]).await.unwrap(), Some(new.instant));
        // The read of the old copy tells the instance that the old mark ended.
        assert_eq!(rules.known(&old), MarkState::Ended);
    }

    // An old mark can stay on an object that a later backup does not visit,
    // after GC deleted the records of its backup. The registry no longer
    // lists the backup, so the mark has no effect, and its reads write no
    // record.
    #[tokio::test]
    async fn the_mark_of_an_unlisted_backup_has_ended() {
        let ctx = ctx();
        let ids = MarkIds {
            instant: id(1),
            copy: id(2),
        };
        let rules = &ctx.marks;

        assert!(rules.copy_ended(&ids).await.unwrap());
        assert!(!rules.instant_committed(&ids).await.unwrap());
        assert_eq!(rules.refreshed(&ids).await.unwrap(), MarkState::Ended);
        for id in [ids.instant, ids.copy] {
            assert!(
                matches!(
                    ctx.tx_records.get_at(&id, Requirement::ANY).await,
                    Err(StorageError::NotFound)
                ),
                "the read wrote a record"
            );
        }
    }
}
