//! How an instance takes a snapshot: it marks the objects, settles the writers
//! that the marks find, commits the instant, and reads the objects at the
//! instant into the cache (ADR-133).

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};

use futures::FutureExt;
use glassdb_concurr::{Background, RetrySchedule, join_all_bounded, map_all_bounded, probe, rt};
use glassdb_data::{CollectionAddress, InstantObject, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCollectionOp, TxCommitStatus, TxRecord, TxRecordStore};
use glassdb_storage::{
    CasRetries, CollectionStore, Converged, CurrentState, Decision, Fenced, InstantBody,
    InstantDirectory, InstantLeaf, InstantMark, LeafBody, LeafEntry, LockType, MarkIds, MarkKind,
    NodeStore, Requirement, SharedExclusiveLock, SnapshotObjectStore, StorageError, Timeline,
    TreeRouter,
};
use tokio::sync::oneshot;

use super::Snapshot;
use super::objects::{LeafRange, SnapshotObjects};
use super::state::{CachedLeaf, CachedObject, InstantCollection, SnapshotState, has_writer};
use crate::error::TransError;
use crate::instant::{InstantBodyCleanup, InstantReader, MarkRules, node_object};
use crate::leaf_marker::{LeafMarker, Marking, key_writers};
use crate::monitor::{Monitor, TxFinalStatus, TxRecoveryManifest};

/// Takes snapshots.
#[derive(Clone)]
pub(crate) struct SnapshotTaker {
    pub(crate) records: CollectionStore,
    pub(crate) nodes: NodeStore,
    pub(crate) router: TreeRouter,
    pub(crate) tx_records: TxRecordStore,
    pub(crate) marker: LeafMarker,
    pub(crate) rules: MarkRules,
    pub(crate) reader: InstantReader,
    /// Where the snapshots put their objects.
    pub(crate) objects: SnapshotObjectStore,
    pub(crate) cleanup: InstantBodyCleanup,
    pub(crate) monitor: Monitor,
    pub(crate) timeline: Timeline,
    pub(crate) background: Weak<Background>,
    pub(crate) retry: RetrySchedule,
    pub(crate) parallelism: NonZeroUsize,
}

/// The writers that the marks of a snapshot found, and that committed. They
/// committed before the instant. Each other holder at the instant is after it,
/// or aborted.
type Committed = BTreeSet<TxId>;

/// What the marks of a snapshot found.
#[derive(Default)]
struct Marked {
    committed: Committed,
    /// The collections of the marked records, and whether each one exists at
    /// the instant.
    collections: BTreeMap<CollectionAddress, bool>,
    /// The first marked leaf of each range.
    leaves: Vec<(ObjectPath, LeafRange)>,
}

/// The holders of a collection record when its mark landed.
#[derive(Default)]
struct RecordHolders {
    /// The writers of the directory.
    writers: BTreeSet<TxId>,
    /// The drop of the collection.
    drop: Option<TxId>,
}

/// The result of the mark of a record.
enum RecordMark {
    Marked(RecordHolders),
    /// GC reclaimed the record of a dropped collection.
    Missing,
    NoRoom,
}

/// The leaves that a snapshot read, by collection and low key.
type CachedLeaves = BTreeMap<CollectionAddress, BTreeMap<Vec<u8>, CachedLeaf>>;

impl SnapshotTaker {
    /// Takes a snapshot of `objects` with the wound-wait priority of
    /// `priority`. Returns `None` if there can be none, because an object has no
    /// room for the mark.
    ///
    /// Returns [`TransError::Wounded`] if a writer wounded the snapshot or its
    /// lease expired, and [`TransError::Retry`] if the result of a writer is
    /// not known. The caller can then take another one.
    pub(super) async fn take(
        &self,
        objects: &SnapshotObjects,
        priority: &TxId,
    ) -> Result<Option<Snapshot>, TransError> {
        let _take = probe::time!("snapshot.take");
        let begun = rt::Instant::now();
        let ids = &MarkIds {
            kind: MarkKind::Snapshot,
            instant: priority.renew(),
            copy: priority.renew(),
        };
        let end = self.clean_up_after(ids)?;
        // Both records exist before the first mark, so a missing record means
        // that the snapshot ended.
        let recovery = || TxRecoveryManifest {
            copy_identity: Some(ids.copy),
            ..TxRecoveryManifest::default()
        };
        futures::try_join!(
            self.monitor.begin_persisted_tx(&ids.instant, recovery()),
            self.monitor.begin_persisted_tx(&ids.copy, recovery()),
        )?;
        let Some(marked) = self.mark(objects, ids).await? else {
            return Ok(None);
        };
        // Barrier: after the work (the marks). The commit of the instant
        // starts after it.
        let started = self.timeline.currentness_barrier();
        self.finish(&ids.instant).await?;
        let state = self.read(&marked, ids).await?;
        // Barrier: after the work (the reads).
        let ended = self.timeline.currentness_barrier();
        // A final status is final. So if the copy identity commits now, it was
        // pending during each read: each writer kept the state at the instant.
        self.finish(&ids.copy).await?;
        // The task is gone only if the instance is.
        let _ = end.send(());
        Ok(Some(Snapshot {
            state: Arc::new(state),
            started,
            ended,
            begun,
            took: begun.elapsed(),
        }))
    }

    /// Returns `snapshot` with a new point, if its objects did not change. It
    /// leaves no marks.
    pub(super) async fn revalidate(
        &self,
        snapshot: &Snapshot,
    ) -> Result<Option<Snapshot>, TransError> {
        let begun = rt::Instant::now();
        // Barrier: fresh state (a commit after the last snapshot).
        let barrier = self.timeline.currentness_barrier();
        let fresh = Requirement::after(barrier);
        // Without the boxes, the compiler cannot prove that the futures are
        // `Send`.
        let leaves = snapshot.state.leaves().map(|(_, low, leaf)| {
            async move {
                let reads = self.nodes.reads();
                let after = reads.load_node_at_state(&leaf.path, fresh).await?;
                Ok::<_, StorageError>(match after.value() {
                    Some(after) => leaf.is_same(low, after).await,
                    None => false,
                })
            }
            .boxed()
        });
        let records = snapshot.state.directories().map(|(collection, directory)| {
            async move {
                let after = self.records.load_record_state(collection, fresh).await?;
                Ok::<_, StorageError>(match after.value() {
                    Some(after) => directory.is_same_directory(after).await,
                    None => false,
                })
            }
            .boxed()
        });
        let checks: Vec<_> = leaves.chain(records).collect();
        for same in join_all_bounded(checks, self.parallelism).await {
            if !same? {
                return Ok(None);
            }
        }
        Ok(Some(Snapshot {
            state: snapshot.state.clone(),
            started: barrier,
            ended: barrier,
            begun,
            took: begun.elapsed(),
        }))
    }

    /// Starts the work after a snapshot with the identities `ids`: it deletes
    /// its instant bodies, and first aborts the identities unless both
    /// committed. It starts when the caller reports that they did, or drops the
    /// sender. The task exists before the identities do, so a shutdown that
    /// stops the snapshot also waits for its end.
    fn clean_up_after(&self, ids: &MarkIds) -> Result<oneshot::Sender<()>, TransError> {
        let (end, ended) = oneshot::channel();
        let (taker, ids) = (self.clone(), *ids);
        let task = self.background.upgrade().and_then(|background| {
            background.spawn_waited(|stop| async move {
                if ended.await.is_err() {
                    for id in [ids.instant, ids.copy] {
                        if let Err(error) = taker.monitor.abort_owned_tx(&id).await {
                            tracing::debug!(
                                target: "glassdb::snapshot",
                                %error,
                                "abort of a snapshot identity failed"
                            );
                        }
                    }
                }
                let delete = async {
                    taker.cleanup.delete_of(&ids.instant).await?;
                    // A late create or a stopped instance can leave a body. A
                    // shutdown does not wait for this pass.
                    tokio::select! {
                        biased;
                        () = stop.raised() => Ok(()),
                        deleted = taker.cleanup.delete_ended_if_due() => deleted,
                    }
                };
                if let Err(error) = delete.await {
                    tracing::debug!(
                        target: "glassdb::snapshot",
                        %error,
                        "deleting instant bodies failed"
                    );
                }
            })
        });
        match task {
            Some(_) => Ok(end),
            None => Err(TransError::other("the database is shut down")),
        }
    }

    /// Commits the identity `id` of a snapshot.
    async fn finish(&self, id: &TxId) -> Result<(), TransError> {
        match self.monitor.finish_persisted_tx(id).await? {
            TxFinalStatus::Committed => Ok(()),
            TxFinalStatus::Aborted => {
                probe::count!("snapshot.wounded");
                Err(TransError::Wounded)
            }
        }
    }

    /// Puts the marks of `ids` on `objects`, and settles the writers that they
    /// find. Returns `None` if an object has no room for the mark.
    async fn mark(
        &self,
        objects: &SnapshotObjects,
        ids: &MarkIds,
    ) -> Result<Option<Marked>, TransError> {
        let _mark = probe::time!("snapshot.mark");
        let records = map_all_bounded(
            objects.records.clone(),
            self.parallelism,
            |collection| async move {
                let holders = match self.mark_record(&collection, ids).await? {
                    RecordMark::Marked(holders) => holders,
                    RecordMark::Missing => return Ok(Some((Committed::new(), false))),
                    RecordMark::NoRoom => return Ok(None),
                };
                let committed = self.settle_all(holders.writers, ids).await?;
                let exists = match holders.drop {
                    Some(drop) => self.settle(&drop, ids).await? != TxFinalStatus::Committed,
                    None => true,
                };
                Ok::<_, TransError>(Some((committed, exists)))
            },
        );
        let leaves = map_all_bounded(
            objects.leaves.values().cloned(),
            self.parallelism,
            |range| async move {
                let Some((first, writers)) = self.mark_range(&range, ids).await? else {
                    return Ok(None);
                };
                let committed = self.settle_all(writers, ids).await?;
                Ok::<_, TransError>(Some((first, committed)))
            },
        );
        let (records, leaves) = futures::join!(records, leaves);
        let mut marked = Marked::default();
        for (collection, record) in objects.records.iter().zip(records) {
            let Some((committed, exists)) = record? else {
                return Ok(None);
            };
            marked.committed.extend(committed);
            marked.collections.insert(collection.clone(), exists);
        }
        for (range, leaf) in objects.leaves.values().zip(leaves) {
            let Some((first, committed)) = leaf? else {
                return Ok(None);
            };
            marked.committed.extend(committed);
            if marked.collections[&range.collection] {
                let first = first.map(|first| (first, range.clone()));
                marked.leaves.extend(first);
            }
        }
        Ok(Some(marked))
    }

    /// Puts the mark of `ids` on the record of `collection`.
    async fn mark_record(
        &self,
        collection: &CollectionAddress,
        ids: &MarkIds,
    ) -> Result<RecordMark, TransError> {
        loop {
            let marked = self
                .records
                .converge(
                    collection,
                    // Proof: conditional mutation for a mark.
                    Requirement::ANY,
                    CasRetries::Unbounded(self.retry),
                    |mut record, _| async move {
                        let mut holders = RecordHolders {
                            drop: record.topology_freeze().copied(),
                            ..RecordHolders::default()
                        };
                        if record.directory_lock().lock_type() == LockType::Write {
                            let writers = record.directory_lock().holders();
                            holders.writers.extend(writers.iter().copied());
                        }
                        let marked = RecordMark::Marked(holders);
                        if record.marks().get(&ids.instant).is_some() {
                            return Ok(Decision::Done(marked));
                        }
                        let removable = self.rules.ended_marks_for_room(record.marks(), ids);
                        let Some(removable) = removable.await? else {
                            return Ok(Decision::Stop(RecordMark::NoRoom));
                        };
                        for ended in &removable {
                            record.marks_mut().remove(ended);
                        }
                        assert!(record.marks_mut().install(InstantMark::new(*ids)));
                        Ok::<_, TransError>(Decision::Write(record, marked))
                    },
                )
                .await?;
            return match marked {
                Fenced::Converged(
                    Converged::Written { value, .. }
                    | Converged::Done(value)
                    | Converged::Stop(value),
                ) => Ok(value),
                Fenced::Converged(Converged::Missing) => Ok(RecordMark::Missing),
                Fenced::Converged(Converged::Exhausted) => Err(TransError::Retry),
                // The next load shows whether the mark landed.
                Fenced::InDoubt => continue,
            };
        }
    }

    /// Puts the mark of `ids` on each leaf that covers a key of `range`.
    /// Returns the first leaf, and the writers that held a key lock when the
    /// marks landed. The first leaf is `None` if the collection has no leaves
    /// any more. Returns `None` if a leaf has no room.
    async fn mark_range(
        &self,
        range: &LeafRange,
        ids: &MarkIds,
    ) -> Result<Option<(Option<ObjectPath>, BTreeSet<TxId>)>, TransError> {
        let mut path = range.path.clone();
        let mut next = range.low.clone();
        let mut first = None;
        let mut writers = BTreeSet::new();
        loop {
            let Marking::Marked(node) = self.marker.mark_node(&path, ids).await? else {
                return Ok(None);
            };
            let leaf = node.filter(|node| node.as_leaf().is_some() && node.covers(&next));
            let Some(leaf) = leaf.filter(|leaf| !leaf.is_below_range(&next)) else {
                // A split of the root or a merge moved the range.
                let routed =
                    self.router
                        .route_key_checking_leaf(&range.collection, &next, self.fresh());
                path = match routed.await {
                    Ok(routed) => routed.path,
                    // The collection does not exist any more.
                    Err(StorageError::StaleCollection | StorageError::NotFound) => {
                        return Ok(Some((None, writers)));
                    }
                    Err(error) => return Err(error.into()),
                };
                continue;
            };
            writers.extend(key_writers(&leaf));
            first.get_or_insert_with(|| path.clone());
            match (leaf.high_key(), leaf.right_sibling()) {
                (Some(high), Some(right))
                    if range.high.as_deref().is_none_or(|wanted| high < wanted) =>
                {
                    next = high.to_vec();
                    path = ObjectPath::tree_node(&range.collection, Some(&right));
                }
                _ => return Ok(Some((first, writers))),
            }
        }
    }

    /// Settles `writers`, and returns the ones that committed.
    async fn settle_all(
        &self,
        writers: BTreeSet<TxId>,
        ids: &MarkIds,
    ) -> Result<Committed, TransError> {
        let settled = map_all_bounded(writers, self.parallelism, |writer| async move {
            Ok::<_, TransError>((writer, self.settle(&writer, ids).await?))
        });
        let settled: Result<Vec<_>, _> = settled.await.into_iter().collect();
        Ok(settled?
            .into_iter()
            .filter(|(_, status)| *status == TxFinalStatus::Committed)
            .map(|(writer, _)| writer)
            .collect())
    }

    /// Waits for the final status of `writer`, or wounds it if it has no
    /// priority over the snapshot. `writer` locked an object before the mark,
    /// so it does not know that it must wait for the instant.
    async fn settle(&self, writer: &TxId, ids: &MarkIds) -> Result<TxFinalStatus, TransError> {
        let wait = self.monitor.holder_wait();
        loop {
            match self.monitor.tx_status(writer).await? {
                TxCommitStatus::Committed => return Ok(TxFinalStatus::Committed),
                TxCommitStatus::Pending => {}
                // A state at the instant that still names a blind-wounded
                // holder shows that it did not commit (ADR-104).
                _ => return Ok(TxFinalStatus::Aborted),
            }
            // With equal priority, the snapshot goes first.
            if !writer.older(&ids.instant) {
                probe::count!("snapshot.wounds_writer");
                return self.monitor.preempt_tx(writer).await;
            }
            probe::count!("snapshot.waits_for_writer");
            if let Some(status) = wait.final_status(writer).await? {
                return Ok(status);
            }
            if self.monitor.is_wounded(&ids.instant).await? {
                return Err(TransError::Wounded);
            }
        }
    }

    /// Reads the `marked` objects at the instant into the cache.
    async fn read(&self, marked: &Marked, ids: &MarkIds) -> Result<SnapshotState, TransError> {
        let _read = probe::time!("snapshot.read");
        let committed = &marked.committed;
        let directories = map_all_bounded(
            marked.collections.clone(),
            self.parallelism,
            |(collection, exists)| async move {
                if !exists {
                    return Ok(None);
                }
                let read = self.read_directory(&collection, &ids.instant, committed);
                Ok::<_, TransError>(Some(read.await?))
            },
        );
        let cached = &Mutex::new(CachedLeaves::new());
        let leaves = map_all_bounded(
            marked.leaves.clone(),
            self.parallelism,
            |(first, range)| async move {
                self.read_range(&first, &range, &ids.instant, committed, cached)
                    .await
            },
        );
        let (directories, leaves) = futures::join!(directories, leaves);
        leaves.into_iter().collect::<Result<(), _>>()?;

        let mut cached = std::mem::take(&mut *cached.lock().unwrap());
        let mut collections = BTreeMap::new();
        for (address, directory) in marked.collections.keys().zip(directories) {
            let collection = directory?.map(|directory| InstantCollection {
                directory,
                leaves: cached.remove(address).unwrap_or_default(),
            });
            collections.insert(address.clone(), collection);
        }
        Ok(SnapshotState::new(collections))
    }

    /// Reads the directory of `collection` at the instant of `instant` into the
    /// cache.
    async fn read_directory(
        &self,
        collection: &CollectionAddress,
        instant: &TxId,
        committed: &Committed,
    ) -> Result<CachedObject, TransError> {
        let loaded = self.reader.load_directory(collection, instant).await;
        // Without the mark, the copy identity ended.
        let directory = missing_ends(loaded)?.flatten().ok_or(TransError::Retry)?;
        let mut children = directory.children;
        let lock = directory.directory_lock;
        let writers = lock
            .holders()
            .iter()
            .filter(|holder| lock.lock_type() == LockType::Write && committed.contains(holder));
        for writer in writers {
            let record = self.committed_record(writer).await?;
            let changes = record.collection_changes.iter();
            for change in changes.filter(|change| &change.parent == collection) {
                match change.op {
                    TxCollectionOp::Create => {
                        children.insert(change.name.clone(), change.collection.id());
                    }
                    TxCollectionOp::Drop => {
                        children.remove(&change.name);
                    }
                }
            }
        }
        let body = InstantBody::Directory(InstantDirectory {
            children,
            directory_lock: SharedExclusiveLock::default(),
        });
        let object = self
            .objects
            .insert(collection, instant, InstantObject::Record, body)?;
        Ok(CachedObject::new(object, directory.generation))
    }

    /// Reads the leaves of `range` at the instant of `instant` into the cache,
    /// from its first marked leaf `first`, and adds them to `cached`.
    async fn read_range(
        &self,
        first: &ObjectPath,
        range: &LeafRange,
        instant: &TxId,
        committed: &Committed,
        cached: &Mutex<CachedLeaves>,
    ) -> Result<(), TransError> {
        let mut path = first.clone();
        let mut next = range.low.clone();
        loop {
            let loaded = self.reader.load_node(&path, instant).await;
            let loaded = missing_ends(loaded)?.ok_or(TransError::Retry)?;
            let node = loaded.node();
            let Some(view) = loaded.at_instant() else {
                // A root that a split made an index before the instant.
                let child = node.as_index().and_then(|index| index.child_for(&next));
                // Without the mark, the copy identity ended.
                let child = child.ok_or(TransError::Retry)?;
                path = ObjectPath::tree_node(&range.collection, Some(&child));
                continue;
            };
            let high = view.high_key.map(<[u8]>::to_vec);
            let right = view.right_sibling;
            let is_past = high.as_ref().is_some_and(|high| high <= &next);
            if !is_past {
                // Merges wait for the mark.
                if node.is_below_range(&next) {
                    return Err(TransError::Retry);
                }
                let values = self.read_values(&range.collection, view.leaf, committed);
                let body = InstantBody::Leaf(InstantLeaf {
                    high_key: high.clone(),
                    right_sibling: right,
                    leaf: values.await?,
                });
                let mut cached = cached.lock().unwrap();
                let leaves = cached.entry(range.collection.clone()).or_default();
                // Two ranges can end in the same leaf, for example after a split
                // of a leaf that the body read before and after it.
                if let Entry::Vacant(entry) = leaves.entry(node.low_key().to_vec()) {
                    let (collection, object) = node_object(&path)?;
                    let object = self.objects.insert(collection, instant, object, body)?;
                    entry.insert(CachedLeaf {
                        path: path.clone(),
                        high: high.clone(),
                        object: CachedObject::new(object, loaded.generation()),
                    });
                }
            }
            match (high, right) {
                (Some(high), Some(right))
                    if range.high.as_ref().is_none_or(|wanted| &high < wanted) =>
                {
                    next = next.max(high);
                    path = ObjectPath::tree_node(&range.collection, Some(&right));
                }
                _ => return Ok(()),
            }
        }
    }

    /// Returns the values of the keys of `leaf`, a state at the instant, each
    /// one inline. A value can be in the record of its writer, or of a holder
    /// that committed.
    async fn read_values(
        &self,
        collection: &CollectionAddress,
        leaf: &LeafBody,
        committed: &Committed,
    ) -> Result<LeafBody, TransError> {
        let mut values = Vec::new();
        let mut add = |key: Vec<u8>, writer, value| {
            let value = CurrentState::Inline { writer, value };
            values.push(LeafEntry::new(key).with_current(value));
        };
        let mut held: BTreeMap<TxId, Vec<LeafEntry>> = BTreeMap::new();
        let mut settled = Vec::new();
        for entry in leaf.entries().cloned() {
            let mut holders = entry.lock_holders().iter().copied();
            let holder = holders.find(|holder| has_writer(&entry) && committed.contains(holder));
            match holder {
                Some(holder) => held.entry(holder).or_default().push(entry),
                None => settled.push(entry),
            }
        }
        for (writer, entry, value) in self.values_in_records(collection, held).await? {
            match value {
                Written::Value(value) => add(entry.key, writer, value),
                Written::Deleted => {}
                // The holder kept the lock from an earlier body execution.
                Written::Nothing => settled.push(entry),
            }
        }
        let mut external: BTreeMap<TxId, Vec<LeafEntry>> = BTreeMap::new();
        for entry in settled {
            match &entry.current {
                CurrentState::Inline { writer, value } => {
                    add(entry.key, *writer, value.clone());
                }
                CurrentState::External { writer } => {
                    external.entry(*writer).or_default().push(entry.clone());
                }
                CurrentState::Absent | CurrentState::Tombstone { .. } => {}
            }
        }
        for (writer, entry, value) in self.values_in_records(collection, external).await? {
            if let Written::Value(value) = value {
                add(entry.key, writer, value);
            }
        }
        Ok(LeafBody::from_entries(values))
    }

    /// Returns what each writer of `entries` wrote to the keys of its entries.
    async fn values_in_records(
        &self,
        collection: &CollectionAddress,
        entries: BTreeMap<TxId, Vec<LeafEntry>>,
    ) -> Result<Vec<(TxId, LeafEntry, Written)>, TransError> {
        let read = map_all_bounded(entries, self.parallelism, |(writer, entries)| async move {
            let record = self.committed_record(&writer).await?;
            let writes: BTreeMap<_, _> = record
                .writes
                .iter()
                .filter(|write| write.key.collection() == collection)
                .map(|write| (write.key.key(), write))
                .collect();
            let written = entries.into_iter().map(|entry| {
                let written = match writes.get(entry.key.as_slice()) {
                    None => Written::Nothing,
                    Some(write) if write.deleted => Written::Deleted,
                    Some(write) => Written::Value(write.value.clone()),
                };
                (writer, entry, written)
            });
            Ok::<_, TransError>(written.collect::<Vec<_>>())
        });
        let read: Result<Vec<_>, _> = read.await.into_iter().collect();
        Ok(read?.into_iter().flatten().collect())
    }

    /// Returns the record of `writer`, which committed. GC does not keep it for
    /// a snapshot. If it is gone, or replaced after that, the result of the
    /// writer is not known, and this returns [`TransError::Retry`].
    async fn committed_record(&self, writer: &TxId) -> Result<Arc<TxRecord>, TransError> {
        // Proof: stable fact (final committed contents). A cached record can
        // still be pending.
        for requirement in [Requirement::ANY, self.fresh()] {
            let record = missing_ends(self.tx_records.get_at(writer, requirement).await)?;
            let record = record.and_then(|observed| observed.value().cloned());
            if let Some(record) = record.filter(|r| r.status == TxCommitStatus::Committed) {
                return Ok(record);
            }
        }
        probe::count!("snapshot.unknown_writer");
        Err(TransError::Retry)
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a holder, a split, or a merge that a cached
        // state can miss).
        Requirement::after(self.timeline.currentness_barrier())
    }
}

/// What a writer wrote to a key.
enum Written {
    Value(Arc<[u8]>),
    Deleted,
    Nothing,
}

/// Returns `None` for an object that is gone.
fn missing_ends<T, E: Into<TransError>>(loaded: Result<T, E>) -> Result<Option<T>, TransError> {
    match loaded.map_err(Into::into) {
        Ok(loaded) => Ok(Some(loaded)),
        Err(TransError::Storage(StorageError::NotFound)) => Ok(None),
        Err(error) => Err(error),
    }
}
