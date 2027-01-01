//! The effect of the writers that held a lock at the instant of a snapshot, and
//! that committed before it (ADR-133).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb_concurr::{map_all_bounded, probe};
use glassdb_data::{CollectionAddress, CollectionId, CollectionName, TxId};
use glassdb_storage::transaction::{TxCollectionOp, TxCommitStatus, TxRecord, TxRecordStore};
use glassdb_storage::{
    CurrentState, LeafBody, LeafEntry, LockType, Requirement, StorageError, Timeline,
};

use crate::instant::InstantDirectoryView;

/// The writers that the marks of a snapshot found, and that committed. They
/// committed before the instant. Each other holder in a state at the instant is
/// after it, or did not commit.
pub(super) struct CommittedWriters {
    writers: BTreeSet<TxId>,
    records: TxRecordStore,
    timeline: Timeline,
    parallelism: NonZeroUsize,
}

/// What a holder wrote to a key.
pub(super) struct Written {
    pub(super) writer: TxId,
    /// `None` if it deleted the key.
    pub(super) value: Option<Arc<[u8]>>,
}

/// What the holders of some entries wrote, by key. A holder can have written
/// nothing to a key, if it kept the lock from an earlier body execution.
pub(super) type HeldWrites = BTreeMap<Vec<u8>, Written>;

impl CommittedWriters {
    pub(super) fn new(
        writers: BTreeSet<TxId>,
        records: TxRecordStore,
        timeline: Timeline,
        parallelism: NonZeroUsize,
    ) -> Self {
        Self {
            writers,
            records,
            timeline,
            parallelism,
        }
    }

    /// Returns these writers for states that name no holder.
    pub(super) fn without_writers(&self) -> Self {
        Self {
            writers: BTreeSet::new(),
            records: self.records.clone(),
            timeline: self.timeline.clone(),
            parallelism: self.parallelism,
        }
    }

    /// Loads the records that the values of `leaf` need, so that the reads of
    /// them do not wait. Reports whether the result of each writer is known.
    pub(super) async fn load(&self, leaf: &LeafBody) -> Result<bool, StorageError> {
        let mut writers = BTreeSet::new();
        for entry in leaf.entries() {
            writers.extend(self.holder(entry));
            if let CurrentState::External { writer } = &entry.current {
                writers.insert(*writer);
            }
        }
        Ok(self.records(writers).await?.is_some())
    }

    /// Returns the holder of `entry` that is before the instant and can have
    /// changed its value.
    fn holder(&self, entry: &LeafEntry) -> Option<TxId> {
        let mut holders = entry.lock_holders().iter().filter(|_| has_writer(entry));
        holders
            .find(|holder| self.writers.contains(holder))
            .copied()
    }

    /// Returns what the writers that hold a lock of `entries` wrote to their
    /// keys, or `None` if the result of one is not known any more.
    pub(super) async fn held_writes(
        &self,
        collection: &CollectionAddress,
        entries: impl IntoIterator<Item = &LeafEntry>,
    ) -> Result<Option<HeldWrites>, StorageError> {
        let mut held: BTreeMap<TxId, BTreeSet<&[u8]>> = BTreeMap::new();
        for entry in entries {
            if let Some(holder) = self.holder(entry) {
                held.entry(holder).or_default().insert(&entry.key);
            }
        }
        let mut written = HeldWrites::new();
        let Some(records) = self.records(held.keys().copied()).await? else {
            return Ok(None);
        };
        for ((writer, keys), record) in held.into_iter().zip(records) {
            for write in &record.writes {
                if write.key.collection() == collection && keys.contains(write.key.key()) {
                    let value = (!write.deleted).then(|| write.value.clone());
                    written.insert(write.key.key().to_vec(), Written { writer, value });
                }
            }
        }
        Ok(Some(written))
    }

    /// Returns the value of `entry`, whose holder wrote nothing, or an outer
    /// `None` if it is not known any more.
    #[allow(clippy::option_option)]
    pub(super) async fn settled_value(
        &self,
        collection: &CollectionAddress,
        entry: &LeafEntry,
    ) -> Result<Option<Option<Arc<[u8]>>>, StorageError> {
        let writer = match &entry.current {
            CurrentState::Absent | CurrentState::Tombstone { .. } => return Ok(Some(None)),
            CurrentState::Inline { value, .. } => return Ok(Some(Some(value.clone()))),
            CurrentState::External { writer } => writer,
        };
        let record = self.record(writer).await?;
        Ok(record.map(|record| {
            let mut writes = record.writes.iter();
            let write = writes
                .find(|write| write.key.collection() == collection && write.key.key() == entry.key);
            write
                .filter(|write| !write.deleted)
                .map(|write| write.value.clone())
        }))
    }

    /// Returns the children of `directory`, the state of `collection` at the
    /// instant, or `None` if the result of a writer is not known any more.
    pub(super) async fn children(
        &self,
        collection: &CollectionAddress,
        directory: InstantDirectoryView,
    ) -> Result<Option<BTreeMap<CollectionName, CollectionId>>, StorageError> {
        let mut children = directory.children;
        let lock = directory.directory_lock;
        if lock.lock_type() != LockType::Write {
            return Ok(Some(children));
        }
        let holders = lock.holders().iter().copied();
        let holders = holders.filter(|holder| self.writers.contains(holder));
        let Some(records) = self.records(holders).await? else {
            return Ok(None);
        };
        for record in records {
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
        Ok(Some(children))
    }

    /// Returns the record of each of `writers`, in their order, or `None` if the
    /// result of one is not known any more.
    async fn records(
        &self,
        writers: impl IntoIterator<Item = TxId>,
    ) -> Result<Option<Vec<Arc<TxRecord>>>, StorageError> {
        let records = map_all_bounded(writers, self.parallelism, |writer| async move {
            self.record(&writer).await
        });
        records.await.into_iter().collect()
    }

    /// Returns the record of `writer`, which committed. GC does not keep it for
    /// a snapshot. If it is gone, or replaced after that, the result of the
    /// writer is not known, and this returns `None`.
    async fn record(&self, writer: &TxId) -> Result<Option<Arc<TxRecord>>, StorageError> {
        // Barrier: fresh state (a cached record can still be pending).
        let fresh = Requirement::after(self.timeline.currentness_barrier());
        // Proof: stable fact (final committed contents).
        for requirement in [Requirement::ANY, fresh] {
            let record = lost(self.records.get_at(writer, requirement).await)?;
            let record = record.and_then(|observed| observed.value().cloned());
            if let Some(record) = record.filter(|r| r.status == TxCommitStatus::Committed) {
                return Ok(Some(record));
            }
        }
        probe::count!("snapshot.unknown_writer");
        Ok(None)
    }
}

/// Reports whether a transaction holds a lock of `entry` that lets it change
/// the value of the key.
pub(super) fn has_writer(entry: &LeafEntry) -> bool {
    matches!(entry.lock_type(), LockType::Write | LockType::Create)
}

/// Returns `None` for an object that is gone, or that the backend cannot supply
/// now. The transaction then does not use the snapshot.
pub(super) fn lost<T>(loaded: Result<T, StorageError>) -> Result<Option<T>, StorageError> {
    match loaded {
        Ok(loaded) => Ok(Some(loaded)),
        Err(StorageError::NotFound | StorageError::Unavailable(_)) => Ok(None),
        Err(error) => Err(error),
    }
}
