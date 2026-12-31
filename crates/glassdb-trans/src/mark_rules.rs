//! What the writers of a database do with the marks of backups and snapshots
//! (ADR-126, ADR-133).
//!
//! A mark has an effect while its copy identity has no final status and its
//! instant identity did not end without a commit. The status of the instant
//! identity puts each writer on one side of the instant:
//!
//! - A commit that locks an object with the mark of a backup, or lands on it
//!   directly, is before the instant only with a permit of a backup participant
//!   (ADR-132, ADR-134). Then it lands before the instant.
//! - Each other commit on a marked object lands only after its instance knows
//!   that the instant identity committed, and is after the instant.
//! - A change of a value on a marked object after the instant creates the
//!   instant body of the object, and its CAS names the body in the mark.
//!
//! An object can have several marks, and each one is independent of the others.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::try_join_all;
use glassdb_data::{CollectionAddress, InstantObject, ObjectPath, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    CollectionRecord, InstantBody, InstantBodyStore, InstantMark, InstantMarks, MarkIds, MarkKind,
    Node, NodeLocks,
};

use crate::error::TransError;
use crate::listed_backups::ListedBackups;
use crate::monitor::Monitor;

/// What this database instance knows of a mark, without backend I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkState {
    /// The mark has no effect: the copy ended, or the backup or snapshot ended
    /// before its instant. A CAS can remove it.
    Ended,
    /// The instant identity committed, and the copy can still run.
    AfterInstant,
    /// The instant identity has no known final status.
    Unknown,
}

/// What a writer knows of its sides of the instants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KnownSide {
    /// The writer does not know its side, for example a helper that applies
    /// the value of another transaction.
    Unknown,
    /// The writer is before the instant of this instant identity. It does not
    /// know its side of others.
    Before(TxId),
    /// The sides that the locked commit of the writer took: after the instants
    /// of these instant identities, and before each other instant.
    After(Arc<[TxId]>),
}

impl KnownSide {
    /// Reports whether the writer is known to be before the instant of the
    /// instant identity `instant`.
    fn is_before(&self, instant: &TxId) -> bool {
        match self {
            Self::Unknown => false,
            Self::Before(known) => known == instant,
            Self::After(after) => !after.contains(instant),
        }
    }
}

/// The rules of the marks for one database instance: what a mark means for a
/// writer, and the instant bodies that writers keep (ADR-126, ADR-133).
#[derive(Clone)]
pub(crate) struct MarkRules {
    monitor: Monitor,
    bodies: InstantBodyStore,
    backups: ListedBackups,
}

impl MarkRules {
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

    /// Returns the state of the mark `ids`. It reads at a fresh barrier the
    /// status of each identity that this instance does not know as final.
    pub(crate) async fn refreshed(&self, ids: &MarkIds) -> Result<MarkState, TransError> {
        if self.known(ids) == MarkState::Ended {
            return Ok(MarkState::Ended);
        }
        let instant = match ids.kind {
            MarkKind::Backup => {
                if self.copy_ended(ids).await? {
                    return Ok(MarkState::Ended);
                }
                Some(self.monitor.tx_status(&ids.instant).await?)
            }
            // Commits wait for this answer, so the two reads run together.
            MarkKind::Snapshot => {
                let (ended, instant) =
                    futures::try_join!(self.copy_ended(ids), self.snapshot_status(&ids.instant))?;
                if ended {
                    return Ok(MarkState::Ended);
                }
                instant
            }
        };
        Ok(match instant {
            Some(TxCommitStatus::Committed) => MarkState::AfterInstant,
            Some(TxCommitStatus::Pending) => MarkState::Unknown,
            _ => MarkState::Ended,
        })
    }

    /// Reports whether the backup or snapshot with the copy identity `copy`
    /// ended. A missing record means that it ended, because GC keeps the records
    /// of a backup that the registry lists.
    pub(crate) async fn copy_identity_ended(&self, copy: &TxId) -> Result<bool, TransError> {
        let status = self.snapshot_status(copy).await?;
        Ok(status.is_none_or(TxCommitStatus::is_final))
    }

    /// Reports whether a mark in `marks` can still have an effect.
    pub(crate) async fn any_running(&self, marks: &InstantMarks) -> Result<bool, TransError> {
        for mark in marks.iter() {
            if self.refreshed(mark.ids()).await? != MarkState::Ended {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Removes from `marks` the marks that this instance knows have ended.
    /// Returns the state of each other one.
    pub(crate) fn prune(&self, marks: &mut InstantMarks) -> Vec<(MarkIds, MarkState)> {
        let mut effective = Vec::new();
        let found: Vec<_> = marks.iter().map(|mark| *mark.ids()).collect();
        for ids in found {
            match self.known(&ids) {
                MarkState::Ended => {
                    marks.remove(&ids.instant);
                }
                state => effective.push((ids, state)),
            }
        }
        effective
    }

    /// Makes room in `marks` for a mark of `ids`: it removes the marks that have
    /// no effect, and reads the state of the others of the same kind only if
    /// that is not enough. Returns whether `marks` has room.
    pub(crate) async fn make_room(
        &self,
        marks: &mut InstantMarks,
        ids: &MarkIds,
    ) -> Result<bool, TransError> {
        let mark = InstantMark::new(*ids);
        let same_kind = self.prune(marks);
        if marks.clone().install(mark) {
            return Ok(true);
        }
        let same_kind = same_kind.iter().filter(|(other, _)| other.kind == ids.kind);
        let states = try_join_all(same_kind.map(|(other, _)| async move {
            let state = self.refreshed(other).await?;
            Ok::<_, TransError>((other.instant, state))
        }))
        .await?;
        for (instant, state) in states {
            if state == MarkState::Ended {
                marks.remove(&instant);
            }
        }
        Ok(marks.clone().install(mark))
    }

    /// Prepares the marks in `locks` for a CAS of the node at `path` that
    /// expects `observed`. It removes the marks that have no effect. If the CAS
    /// changes values after an instant, it creates the instant body for that
    /// instant from `observed` before the CAS, and names it in the mark.
    ///
    /// `writers` are the sides of the writers whose values the CAS applies. A
    /// CAS without them changes no value.
    pub(crate) async fn prepare_node(
        &self,
        path: &ObjectPath,
        observed: &Node,
        locks: &mut NodeLocks,
        writers: &[KnownSide],
    ) -> Result<(), TransError> {
        let needing = self.without_body(locks.marks_mut(), writers).await?;
        // An index has no values at the instant.
        let (false, Some(leaf)) = (needing.is_empty(), observed.instant_leaf()) else {
            return Ok(());
        };
        let (collection, id) = match path {
            ObjectPath::TreeRoot { collection } => (collection, None),
            ObjectPath::Node { collection, id } => (collection, Some(*id)),
            _ => return Err(TransError::other(format!("not a tree node: {path}"))),
        };
        let kept = KeptBody {
            collection,
            object: InstantObject::Node(id),
            sequence: observed.node_sequence(),
            body: InstantBody::Leaf(leaf),
        };
        self.keep(locks.marks_mut(), needing, kept).await
    }

    /// Prepares the marks of `record` for a CAS of the record of `collection`
    /// that expects `observed`, as [`Self::prepare_node`] does for a node. A
    /// change of the children of the record is a change of its values.
    pub(crate) async fn prepare_record(
        &self,
        collection: &CollectionAddress,
        observed: &CollectionRecord,
        record: &mut CollectionRecord,
    ) -> Result<(), TransError> {
        let writers: &[KnownSide] = if record.children().eq(observed.children()) {
            &[]
        } else {
            &[KnownSide::Unknown]
        };
        let needing = self.without_body(record.marks_mut(), writers).await?;
        if needing.is_empty() {
            return Ok(());
        }
        let kept = KeptBody {
            collection,
            object: InstantObject::Record,
            sequence: observed.record_sequence(),
            body: InstantBody::Directory(observed.instant_directory()),
        };
        self.keep(record.marks_mut(), needing, kept).await
    }

    /// Reports whether the instant identity of `ids` committed, and its
    /// backup or snapshot can still have an effect. It reads at a fresh barrier
    /// unless this instance knows a final status.
    async fn instant_committed(&self, ids: &MarkIds) -> Result<bool, TransError> {
        let status = match ids.kind {
            MarkKind::Backup => {
                if !self.can_have_effect(ids).await? {
                    return Ok(false);
                }
                Some(self.monitor.tx_status(&ids.instant).await?)
            }
            MarkKind::Snapshot => self.snapshot_status(&ids.instant).await?,
        };
        Ok(status == Some(TxCommitStatus::Committed))
    }

    /// Reports whether the backup or snapshot of `ids` ended. It reads at a
    /// fresh barrier unless this instance knows a final status.
    async fn copy_ended(&self, ids: &MarkIds) -> Result<bool, TransError> {
        match ids.kind {
            MarkKind::Backup => Ok(!self.can_have_effect(ids).await?
                || self.monitor.tx_status(&ids.copy).await?.is_final()),
            MarkKind::Snapshot => self.copy_identity_ended(&ids.copy).await,
        }
    }

    /// Returns the status of `id`, an identity of a snapshot, or `None` if its
    /// record is gone. The record exists before the first mark of the snapshot,
    /// so GC reclaimed it after the identity ended (ADR-133).
    async fn snapshot_status(&self, id: &TxId) -> Result<Option<TxCommitStatus>, TransError> {
        let status = self.monitor.recorded_status(id).await?;
        if status.is_none() {
            self.monitor.remember_ended(id);
        }
        Ok(status)
    }

    /// Reports whether the mark `ids` of a backup can have an effect: this
    /// instance does not know that its copy identity is final, and the registry
    /// lists its backup. A later backup instant replaces the marks of an ended
    /// backup on each object that the later backup visits, but the records of
    /// dropped collections, index nodes, and drained leaves can keep an old
    /// mark. GC keeps the records of a listed backup, so the status reads after
    /// a `true` find them (ADR-126).
    async fn can_have_effect(&self, ids: &MarkIds) -> Result<bool, TransError> {
        if self.monitor.known_final_status(&ids.copy).is_some() {
            return Ok(false);
        }
        self.backups.lists(&ids.copy).await
    }

    /// Removes from `marks` the marks that have no effect. Returns the marks
    /// that need the instant body of the object in a CAS that applies the
    /// values of `writers`.
    async fn without_body(
        &self,
        marks: &mut InstantMarks,
        writers: &[KnownSide],
    ) -> Result<Vec<MarkIds>, TransError> {
        let mut needing = Vec::new();
        for (ids, state) in self.prune(marks) {
            let has_body = marks
                .get(&ids.instant)
                .and_then(InstantMark::instant_body)
                .is_some();
            if has_body || writers.is_empty() {
                continue;
            }
            // A writer after the instant read the commit of the instant
            // identity before its own commit, so a fresh read sees that commit
            // too. A pending status means that each change of this CAS is before
            // the instant, also if the CAS lands after it. A writer before the
            // instant keeps nothing: the instant body holds its lock, which the
            // copy resolves.
            if state == MarkState::Unknown
                && (writers.iter().all(|side| side.is_before(&ids.instant))
                    || !self.instant_committed(&ids).await?)
            {
                continue;
            }
            needing.push(ids);
        }
        Ok(needing)
    }

    /// Creates the instant body `kept` for each of `needing`, and names it in
    /// `marks`. If the copy of a mark ended, it removes that mark instead. The
    /// status read lets each instance learn that a copy ended, and it runs
    /// together with the create, so it adds no round trip. A body of an ended
    /// copy is left for GC.
    async fn keep(
        &self,
        marks: &mut InstantMarks,
        needing: Vec<MarkIds>,
        kept: KeptBody<'_>,
    ) -> Result<(), TransError> {
        let ended = try_join_all(needing.iter().map(|ids| {
            let created = self
                .bodies
                .create(kept.path(&ids.instant), kept.body.clone())
                // Without the box, the futures of a commit nest too deep for the
                // compiler to prove that they are `Send`.
                .boxed();
            async move {
                let (created, ended) = futures::join!(created, self.copy_ended(ids));
                created?;
                ended
            }
        }))
        .await?;
        for (ids, ended) in needing.iter().zip(ended) {
            if ended {
                marks.remove(&ids.instant);
            } else {
                marks.keep_instant_body(&ids.instant, kept.sequence);
            }
        }
        Ok(())
    }
}

/// The state of an object that a change replaces after an instant.
struct KeptBody<'a> {
    collection: &'a CollectionAddress,
    object: InstantObject,
    sequence: u32,
    body: InstantBody,
}

impl KeptBody<'_> {
    /// Returns the path of the instant body for the instant identity `instant`.
    fn path(&self, instant: &TxId) -> ObjectPath {
        ObjectPath::InstantBody {
            collection: self.collection.clone(),
            instant: *instant,
            object: self.object,
            sequence: self.sequence,
        }
    }
}

// Fixture: the mark rules over the stores of a unit test.
#[cfg(test)]
pub(crate) fn marks_fixture(
    monitor: &Monitor,
    objects: &glassdb_storage::CachedStore,
    timeline: &glassdb_storage::Timeline,
) -> MarkRules {
    MarkRules::new(
        monitor.clone(),
        InstantBodyStore::new(objects.clone()),
        crate::listed_backups::listed_fixture(monitor, objects, timeline),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use glassdb_backend::memory::MemoryBackend;
    use glassdb_concurr::{Background, RetrySchedule, rt};
    use glassdb_data::DbPrefix;
    use glassdb_storage::transaction::{TxRecord, TxRecordStore};
    use glassdb_storage::{
        BackupRegistryStore, CachedStore, LeafBody, Requirement, StorageError, Timeline,
    };

    use super::*;
    use crate::gc_hints::GcHints;
    use crate::monitor::ProtocolTiming;
    use crate::retry_timing::RetryTiming;

    struct Ctx {
        marks: MarkRules,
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

    fn ids(kind: MarkKind, instant: u8, copy: u8) -> MarkIds {
        MarkIds {
            kind,
            instant: id(instant),
            copy: id(copy),
        }
    }

    fn marked_leaf(marks: impl IntoIterator<Item = MarkIds>) -> Node {
        let mut node = Node::leaf(LeafBody::new());
        for ids in marks {
            let installed = node.locks_mut().marks_mut().install(InstantMark::new(ids));
            assert!(installed);
        }
        node
    }

    fn leaf_path() -> ObjectPath {
        ObjectPath::TreeRoot {
            collection: CollectionAddress::root("db"),
        }
    }

    // Each mark is independent (ADR-133): a CAS can be after one instant and
    // before another, and it keeps a body only for the first.
    #[tokio::test]
    async fn a_change_keeps_a_body_for_each_instant_that_it_is_after() {
        let ctx = ctx();
        let backup = ids(MarkKind::Backup, 1, 2);
        let after = ids(MarkKind::Snapshot, 3, 4);
        let pending = ids(MarkKind::Snapshot, 5, 6);
        list(&ctx, backup.copy).await;
        for id in [backup.instant, after.instant] {
            store(&ctx, id, TxCommitStatus::Committed).await;
        }
        for id in [backup.copy, after.copy, pending.copy, pending.instant] {
            store(&ctx, id, TxCommitStatus::Pending).await;
        }
        let observed = marked_leaf([backup, after, pending]);
        let mut locks = observed.locks().clone();
        let writers = [KnownSide::After([backup.instant, after.instant].into())];

        ctx.marks
            .prepare_node(&leaf_path(), &observed, &mut locks, &writers)
            .await
            .unwrap();

        let body = |ids: MarkIds| locks.marks().get(&ids.instant).unwrap().instant_body();
        let kept = Some(observed.node_sequence());
        assert_eq!(body(backup), kept);
        assert_eq!(body(after), kept);
        assert_eq!(body(pending), None);
    }

    // GC keeps the instant record of a snapshot until its reads end, so a
    // missing record means that the snapshot ended (ADR-133). The status read
    // must not wait for the record, and must not replace it with a wound.
    #[tokio::test]
    async fn the_mark_of_a_snapshot_without_records_has_ended() {
        let ctx = ctx();
        let ids = ids(MarkKind::Snapshot, 1, 2);

        assert_eq!(ctx.marks.refreshed(&ids).await.unwrap(), MarkState::Ended);

        assert_eq!(ctx.marks.known(&ids), MarkState::Ended);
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

    // The marks of ended snapshots stay on a leaf, so a new snapshot must
    // read their status before it finds that the leaf has no room.
    #[tokio::test]
    async fn a_mark_makes_room_only_from_ended_marks() {
        let ctx = ctx();
        let found: Vec<_> = (1..5)
            .map(|i| ids(MarkKind::Snapshot, 2 * i, 2 * i + 1))
            .collect();
        for ids in &found {
            store(&ctx, ids.instant, TxCommitStatus::Committed).await;
            store(&ctx, ids.copy, TxCommitStatus::Pending).await;
        }
        let mut marks = marked_leaf(found.iter().copied()).locks().marks().clone();
        let new = ids(MarkKind::Snapshot, 20, 21);
        assert!(!ctx.marks.make_room(&mut marks, &new).await.unwrap());
        assert_eq!(marks.iter().count(), 4);

        let ended = found[2];
        let pending = ctx
            .tx_records
            .get_at(&ended.copy, Requirement::ANY)
            .await
            .unwrap();
        let aborted = TxRecord::new(ended.copy, TxCommitStatus::Aborted);
        ctx.tx_records.set_if(&aborted, &pending).await.unwrap();
        assert!(ctx.marks.make_room(&mut marks, &new).await.unwrap());
        assert!(marks.get(&ended.instant).is_none());
        assert_eq!(marks.iter().count(), 3);
    }

    // An old mark can stay on an object that a later backup does not visit,
    // after GC deleted the records of its backup. The registry no longer
    // lists the backup, so the mark has no effect, and its reads write no
    // record.
    #[tokio::test]
    async fn the_mark_of_an_unlisted_backup_has_ended() {
        let ctx = ctx();
        let ids = ids(MarkKind::Backup, 1, 2);
        let rules = &ctx.marks;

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
