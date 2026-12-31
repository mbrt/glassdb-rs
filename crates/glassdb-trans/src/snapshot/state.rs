//! The objects of a snapshot, and the reads of them.
//!
//! The cache has the state of each object that holds its values at the instant
//! (ADR-133). This keeps the list of these states, with the key ranges of the
//! leaves, so it knows which objects the snapshot had after the cache loses one.

use std::collections::BTreeMap;
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use glassdb_data::{CollectionAddress, CollectionId, CollectionName, LogicalKey, ObjectPath, TxId};
use glassdb_storage::{
    CollectionRecord, InstantBodyStore, KeptState, LeafEntry, LockType, Node, Observation,
    Requirement, StorageError,
};

use super::objects::{LeafRange, SnapshotObjects};
use super::writers::{CommittedWriters, has_writer, lost};
use crate::access::ScanRange;
use crate::collections::{DirectoryEvidence, DirectorySnapshot};
use crate::instant::InstantState;

/// The objects of a snapshot, as they were at its instant.
pub(super) struct SnapshotState {
    /// The marked collections. One that did not exist at the instant has no
    /// state.
    collections: BTreeMap<CollectionAddress, Option<InstantCollection>>,
    /// The holders in the states of the objects that are before the instant.
    pub(super) writers: CommittedWriters,
}

/// The marked objects of one collection.
pub(super) struct InstantCollection {
    pub(super) directory: SnapshotObject<CollectionRecord>,
    /// The marked leaves, by low key.
    pub(super) leaves: BTreeMap<Vec<u8>, SnapshotLeaf>,
}

/// One leaf of a snapshot.
pub(super) struct SnapshotLeaf {
    pub(super) path: ObjectPath,
    /// The exclusive upper bound. `None` means +infinity.
    pub(super) high: Option<Vec<u8>>,
    pub(super) object: SnapshotObject<Node>,
}

/// One object of a snapshot, of type `V`.
pub(super) struct SnapshotObject<V> {
    state: KeptObject<V>,
    is_lost: AtomicBool,
}

/// The state that holds the values of an object at the instant, as
/// [`InstantState`].
pub(super) enum KeptObject<V> {
    Current(KeptState<V>),
    Body {
        bodies: InstantBodyStore,
        path: ObjectPath,
    },
}

/// The result of a read on a snapshot.
pub(super) enum Lookup<T> {
    /// The value, and the leaves that the read used.
    Found(T, Vec<LeafRange>),
    /// The snapshot does not have each object of the read.
    Missing,
    /// The value is not available any more, because the cache lost an object of
    /// the read, or GC deleted the record of a writer.
    Lost,
}

impl SnapshotState {
    pub(super) fn new(
        collections: BTreeMap<CollectionAddress, Option<InstantCollection>>,
        writers: CommittedWriters,
    ) -> Self {
        Self {
            collections,
            writers,
        }
    }

    /// Returns the value of `key`, with `None` for an absent key.
    pub(super) async fn value(
        &self,
        key: &LogicalKey,
    ) -> Result<Lookup<Option<Arc<[u8]>>>, StorageError> {
        let Some((low, leaf)) = self
            .collection(key.collection())?
            .and_then(|collection| collection.leaf_at(key.key()))
        else {
            return Ok(Lookup::Missing);
        };
        let Some(value) = self.value_in(leaf, key).await? else {
            return Ok(leaf.object.lose());
        };
        let leaves = vec![leaf.range(key.collection(), low)];
        Ok(Lookup::Found(value, leaves))
    }

    /// Returns the value of `key` in `leaf`, or an outer `None` if it is lost.
    #[allow(clippy::option_option)]
    async fn value_in(
        &self,
        leaf: &SnapshotLeaf,
        key: &LogicalKey,
    ) -> Result<Option<Option<Arc<[u8]>>>, StorageError> {
        let Some(state) = leaf.object.load().await? else {
            return Ok(None);
        };
        let Some(view) = state.leaf() else {
            return Ok(None);
        };
        let Some(entry) = view.leaf.lookup(key.key()) else {
            return Ok(Some(None));
        };
        let held = self.writers.held_writes(key.collection(), [entry]).await?;
        let Some(mut held) = held else {
            return Ok(None);
        };
        match held.remove(key.key()) {
            Some(written) => Ok(Some(written.value)),
            None => self.writers.settled_value(key.collection(), entry).await,
        }
    }

    /// Returns the keys of a page of `range`.
    pub(super) async fn scan(
        &self,
        address: &CollectionAddress,
        range: &ScanRange,
    ) -> Result<Lookup<Vec<Vec<u8>>>, StorageError> {
        let Some(collection) = self.collection(address)? else {
            return Ok(Lookup::Missing);
        };
        let (mut leaves, mut keys) = (Vec::new(), Vec::new());
        if range.is_empty() {
            return Ok(Lookup::Found(keys, leaves));
        }
        let mut next = range.start.as_slice();
        loop {
            let Some((low, leaf)) = collection.leaf_at(next) else {
                return Ok(Lookup::Missing);
            };
            let Some(written) = self.written_keys(address, leaf).await? else {
                return Ok(leaf.object.lose());
            };
            leaves.push(leaf.range(address, low));
            for (key, _) in written {
                if !range.contains(&key) {
                    continue;
                }
                keys.push(key);
                if range.limit.is_some_and(|limit| keys.len() == limit) {
                    return Ok(Lookup::Found(keys, leaves));
                }
            }
            match &leaf.high {
                Some(high) if range.end.as_ref().is_none_or(|end| high < end) => next = high,
                _ => return Ok(Lookup::Found(keys, leaves)),
            }
        }
    }

    /// Returns the directory of `address`.
    pub(super) async fn directory(
        &self,
        address: &CollectionAddress,
    ) -> Result<Lookup<DirectorySnapshot>, StorageError> {
        let Some(collection) = self.collection(address)? else {
            return Ok(Lookup::Missing);
        };
        let Some(children) = self.children(address, &collection.directory).await? else {
            return Ok(collection.directory.lose());
        };
        let directory = DirectorySnapshot {
            children: children.into_iter().collect(),
            // Nothing validates a read on a snapshot.
            generation: 0,
            evidence: DirectoryEvidence::default(),
        };
        Ok(Lookup::Found(directory, Vec::new()))
    }

    /// Returns the keys of `leaf` that exist at the instant, each with the
    /// writer of its value, or `None` if they are lost.
    async fn written_keys(
        &self,
        collection: &CollectionAddress,
        leaf: &SnapshotLeaf,
    ) -> Result<Option<Vec<(Vec<u8>, TxId)>>, StorageError> {
        let Some(state) = leaf.object.load().await? else {
            return Ok(None);
        };
        let Some(view) = state.leaf() else {
            return Ok(None);
        };
        let held = self.writers.held_writes(collection, view.leaf.entries());
        let Some(held) = held.await? else {
            return Ok(None);
        };
        let written = view.leaf.entries().filter_map(|entry| {
            let writer = match held.get(&entry.key) {
                Some(written) => written.value.is_some().then_some(written.writer),
                None => existing_writer(entry),
            };
            Some((entry.key.clone(), writer?))
        });
        Ok(Some(written.collect()))
    }

    /// Returns the children in `directory`, the one of `collection`, or `None`
    /// if they are lost.
    async fn children(
        &self,
        collection: &CollectionAddress,
        directory: &SnapshotObject<CollectionRecord>,
    ) -> Result<Option<BTreeMap<CollectionName, CollectionId>>, StorageError> {
        let state = directory.load().await?;
        match state.and_then(|state| state.directory()) {
            Some(directory) => self.writers.children(collection, directory).await,
            None => Ok(None),
        }
    }

    /// Reports whether `after`, a later state of `leaf`, shows the values at the
    /// instant, and no commit changed them in between. A holder in `after` can
    /// have committed. A state that is lost gives `false`.
    pub(super) async fn is_same_leaf(
        &self,
        (collection, low, leaf): (&CollectionAddress, &[u8], &SnapshotLeaf),
        after: &Observation<Node>,
    ) -> Result<bool, StorageError> {
        let Some(node) = after.value() else {
            return Ok(false);
        };
        let Some(entries) = node.as_leaf() else {
            return Ok(false);
        };
        if entries.entries().any(has_writer) {
            return Ok(false);
        }
        let KeptObject::Current(state) = &leaf.object.state else {
            return Ok(false);
        };
        if state.is_state_of(after) {
            return Ok(true);
        }
        if node.is_drained() || node.low_key() != low || node.high_key() != leaf.high.as_deref() {
            return Ok(false);
        }
        // A key can come and go, and leave no entry.
        let generation = node.locks().membership_generation();
        let before = lost(state.load().await)?.flatten();
        let before = before.as_ref().and_then(|before| before.value());
        if before.is_none_or(|before| before.locks().membership_generation() != generation) {
            return Ok(false);
        }
        // The writer identifies a value.
        let now = entries
            .entries()
            .filter_map(|entry| Some((entry.key.clone(), existing_writer(entry)?)));
        let before = self.written_keys(collection, leaf).await?;
        Ok(before.is_some_and(|before| before.into_iter().eq(now)))
    }

    /// Reports whether `after`, a later state of the record of `collection`,
    /// shows `directory`, as [`Self::is_same_leaf`] does.
    pub(super) async fn is_same_directory(
        &self,
        collection: &CollectionAddress,
        directory: &SnapshotObject<CollectionRecord>,
        after: &Observation<CollectionRecord>,
    ) -> Result<bool, StorageError> {
        let (Some(record), KeptObject::Current(state)) = (after.value(), &directory.state) else {
            return Ok(false);
        };
        if record.directory_lock().lock_type() == LockType::Write
            || record.topology_freeze().is_some()
        {
            return Ok(false);
        }
        if state.is_state_of(after) {
            return Ok(true);
        }
        let generation = record.directory_generation();
        let before = lost(state.load().await)?.flatten();
        let before = before.as_ref().and_then(|before| before.value());
        if before.is_none_or(|before| before.directory_generation() != generation) {
            return Ok(false);
        }
        let children = self.children(collection, directory).await?;
        Ok(children.is_some_and(|children| {
            let children = children.iter().map(|(name, id)| (name, *id));
            children.eq(record.children())
        }))
    }

    /// Returns the objects of the snapshot, also the ones that are lost. A collection that did not exist stays, so that a renewal still
    /// shows that.
    pub(super) fn objects(&self) -> SnapshotObjects {
        let mut objects = SnapshotObjects::default();
        for address in self.collections.keys() {
            objects.add_record(address.clone());
        }
        for (address, low, leaf) in self.leaves() {
            objects.add(leaf.range(address, low));
        }
        objects
    }

    /// Reports whether the snapshot has each of `objects`, except for one that is
    /// lost and that no read found yet.
    pub(super) fn has(&self, objects: &SnapshotObjects) -> bool {
        let is_present = |address| match self.collections.get(address) {
            None => false,
            Some(None) => true,
            Some(Some(collection)) => !collection.directory.is_lost(),
        };
        let covers = |leaf: &LeafRange| match self.collections.get(&leaf.collection) {
            None => false,
            Some(None) => true,
            Some(Some(collection)) => collection.covers(&leaf.low, leaf.high.as_deref()),
        };
        objects.records.iter().all(is_present) && objects.leaves.values().all(covers)
    }

    /// Returns the leaves, with their collections and their low keys.
    pub(super) fn leaves(
        &self,
    ) -> impl Iterator<Item = (&CollectionAddress, &[u8], &SnapshotLeaf)> {
        self.present().flat_map(|(address, collection)| {
            let leaves = collection.leaves.iter();
            leaves.map(move |(low, leaf)| (address, low.as_slice(), leaf))
        })
    }

    /// Returns the directories of the collections that existed at the instant.
    pub(super) fn directories(
        &self,
    ) -> impl Iterator<Item = (&CollectionAddress, &SnapshotObject<CollectionRecord>)> {
        self.present()
            .map(|(address, collection)| (address, &collection.directory))
    }

    /// Returns the collections that did not exist at the instant.
    pub(super) fn missing(&self) -> impl Iterator<Item = &CollectionAddress> {
        let collections = self.collections.iter();
        collections.filter_map(|(address, collection)| collection.is_none().then_some(address))
    }

    fn present(&self) -> impl Iterator<Item = (&CollectionAddress, &InstantCollection)> {
        self.collections
            .iter()
            .filter_map(|(address, collection)| Some((address, collection.as_ref()?)))
    }

    /// Returns the collection at `address`, or `None` if the snapshot does not
    /// have it. A collection that did not exist at the instant is an error, as
    /// it is outside a snapshot.
    fn collection(
        &self,
        address: &CollectionAddress,
    ) -> Result<Option<&InstantCollection>, StorageError> {
        match self.collections.get(address) {
            None => Ok(None),
            Some(None) => Err(StorageError::StaleCollection),
            Some(Some(collection)) => Ok(Some(collection)),
        }
    }
}

impl InstantCollection {
    /// Returns the leaf that covers `key`, with its low key.
    fn leaf_at(&self, key: &[u8]) -> Option<(&[u8], &SnapshotLeaf)> {
        let (low, leaf) = self
            .leaves
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()?;
        leaf.high
            .as_deref()
            .is_none_or(|high| key < high)
            .then_some((low, leaf))
    }

    /// Reports whether the leaves that are not lost cover the keys from `low`
    /// to the exclusive `high`.
    fn covers(&self, low: &[u8], high: Option<&[u8]>) -> bool {
        let mut next = low;
        loop {
            let leaf = self.leaf_at(next);
            let Some((_, leaf)) = leaf.filter(|(_, leaf)| !leaf.object.is_lost()) else {
                return false;
            };
            match (leaf.high.as_deref(), high) {
                (None, _) => return true,
                (Some(covered), Some(high)) if covered >= high => return true,
                (Some(covered), _) => next = covered,
            }
        }
    }
}

impl SnapshotLeaf {
    fn range(&self, collection: &CollectionAddress, low: &[u8]) -> LeafRange {
        LeafRange {
            collection: collection.clone(),
            path: self.path.clone(),
            low: low.to_vec(),
            high: self.high.clone(),
        }
    }
}

impl<V: Send + Sync + 'static> SnapshotObject<V> {
    pub(super) fn new(state: KeptObject<V>) -> Self {
        Self {
            state,
            is_lost: AtomicBool::new(false),
        }
    }

    /// Records that a read found that the values of the object are lost.
    fn lose<T>(&self) -> Lookup<T> {
        self.is_lost.store(true, Ordering::SeqCst);
        Lookup::Lost
    }

    fn is_lost(&self) -> bool {
        self.is_lost.load(Ordering::SeqCst)
    }

    /// Returns the state at the instant, or `None` if it is lost.
    async fn load(&self) -> Result<Option<InstantState<V>>, StorageError> {
        Ok(match &self.state {
            KeptObject::Current(state) => lost(state.load().await)?
                .flatten()
                .map(InstantState::Current),
            KeptObject::Body { bodies, path } => {
                // Proof: stable fact (a body never changes after its create). A
                // stale absence only makes the call take a new snapshot.
                let body = bodies.read(path.clone(), Requirement::ANY).await;
                let path = path.clone();
                lost(body)?
                    .flatten()
                    .map(|body| InstantState::Body { path, body })
            }
        })
    }
}

/// Returns the writer of the value of `entry`, if its key exists.
fn existing_writer(entry: &LeafEntry) -> Option<TxId> {
    entry.current.writer().copied().filter(|_| entry.exists())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::NonZeroUsize;

    use glassdb_backend::memory::MemoryBackend;
    use glassdb_data::{DbPrefix, InstantObject, NodeId};
    use glassdb_storage::transaction::TxRecordStore;
    use glassdb_storage::{
        CachedStore, CurrentState, InstantBody, InstantDirectory, InstantLeaf, LeafBody,
        SharedExclusiveLock, Timeline,
    };

    use super::*;

    fn collection() -> CollectionAddress {
        CollectionAddress::root("db")
    }

    fn entry(key: &str) -> LeafEntry {
        LeafEntry::new(key).with_current(CurrentState::Inline {
            writer: TxId::from_bytes([1; 16]),
            value: Arc::from(key.as_bytes()),
        })
    }

    /// A state with the leaves `[b, f)` and `[f, m)`, in a cache of
    /// `cache_bytes`. Like after the end of a snapshot, the backend does not
    /// have the instant bodies.
    async fn state(cache_bytes: usize) -> SnapshotState {
        let backend = Arc::new(MemoryBackend::new());
        let timeline = Timeline::new();
        let cache = CachedStore::new(backend, cache_bytes, timeline.clone(), None);
        let bodies = &InstantBodyStore::new(cache.clone());
        let create = |object, body| async move {
            let path = ObjectPath::InstantBody {
                collection: collection(),
                instant: TxId::from_bytes([2; 16]),
                object,
                sequence: 0,
            };
            bodies.create(path.clone(), body).await.unwrap();
            bodies.delete(path.clone()).await.unwrap();
            path
        };
        let mut leaves = BTreeMap::new();
        for (id, low, high, keys) in [(1, "b", "f", ["b", "c"].as_slice()), (2, "f", "m", &["g"])] {
            let id = NodeId::from_bytes([id; 16]);
            let body = InstantBody::Leaf(InstantLeaf {
                high_key: Some(high.into()),
                right_sibling: None,
                leaf: LeafBody::from_entries(keys.iter().map(|key| entry(key))),
            });
            let leaf = SnapshotLeaf {
                path: ObjectPath::tree_node(&collection(), Some(&id)),
                high: Some(high.into()),
                object: SnapshotObject::new(KeptObject::Body {
                    path: create(InstantObject::Node(Some(id)), body).await,
                    bodies: bodies.clone(),
                }),
            };
            leaves.insert(low.into(), leaf);
        }
        let directory = InstantBody::Directory(InstantDirectory {
            children: BTreeMap::new(),
            directory_lock: SharedExclusiveLock::default(),
        });
        let directory = KeptObject::Body {
            path: create(InstantObject::Record, directory).await,
            bodies: bodies.clone(),
        };
        let present = InstantCollection {
            directory: SnapshotObject::new(directory),
            leaves,
        };
        let records = TxRecordStore::new(cache, DbPrefix::try_from("db").unwrap());
        let writers = CommittedWriters::new(BTreeSet::new(), records, timeline, NonZeroUsize::MIN);
        SnapshotState::new([(collection(), Some(present))].into(), writers)
    }

    async fn cached() -> SnapshotState {
        state(1 << 20).await
    }

    async fn scan(start: &str, end: Option<&str>, limit: Option<usize>) -> Option<Vec<String>> {
        let range = ScanRange {
            start: start.into(),
            start_exclusive: false,
            end: end.map(Into::into),
            limit,
        };
        match cached().await.scan(&collection(), &range).await.unwrap() {
            Lookup::Found(keys, _) => Some(
                keys.into_iter()
                    .map(|key| String::from_utf8(key).unwrap())
                    .collect(),
            ),
            Lookup::Missing => None,
            Lookup::Lost => panic!("the cache lost a leaf"),
        }
    }

    fn range(low: &str, high: Option<&str>) -> SnapshotObjects {
        let mut objects = SnapshotObjects::default();
        objects.add(LeafRange {
            collection: collection(),
            path: ObjectPath::tree_node(&collection(), None),
            low: low.into(),
            high: high.map(Into::into),
        });
        objects
    }

    #[tokio::test]
    async fn a_read_of_an_absent_key_differs_from_a_read_of_a_missing_leaf() {
        let state = &cached().await;
        let value = |key: &'static [u8]| async move {
            let key = LogicalKey::new(collection(), key);
            match state.value(&key).await.unwrap() {
                Lookup::Found(value, _) => Some(value.is_some()),
                Lookup::Missing => None,
                Lookup::Lost => panic!("the cache lost a leaf"),
            }
        };
        assert_eq!(value(b"c").await, Some(true));
        assert_eq!(value(b"d").await, Some(false));
        assert_eq!(value(b"a").await, None);
        assert_eq!(value(b"m").await, None);
    }

    #[tokio::test]
    async fn a_scan_needs_each_leaf_of_its_page() {
        assert_eq!(scan("b", Some("m"), None).await.unwrap(), ["b", "c", "g"]);
        assert_eq!(scan("b", None, Some(2)).await.unwrap(), ["b", "c"]);
        assert_eq!(scan("b", None, None).await, None);
        assert_eq!(scan("a", Some("c"), None).await, None);
    }

    #[tokio::test]
    async fn a_state_has_a_range_that_its_leaves_cover_together() {
        let state = cached().await;
        assert!(state.has(&range("c", Some("m"))));
        assert!(!state.has(&range("c", Some("n"))));
        assert!(!state.has(&range("c", None)));
        assert!(!state.has(&range("a", Some("c"))));
    }

    #[tokio::test]
    async fn a_lost_leaf_is_not_part_of_the_state_any_more() {
        // This cache keeps nothing.
        let state = state(0).await;
        let key = LogicalKey::new(collection(), b"c");
        assert!(matches!(state.value(&key).await, Ok(Lookup::Lost)));
        assert!(!state.has(&range("c", Some("d"))));
        // No read found that the other leaf is gone.
        assert!(state.has(&range("f", Some("m"))));
        // A renewal takes both again.
        assert_eq!(state.objects().leaves.len(), 2);
    }
}
