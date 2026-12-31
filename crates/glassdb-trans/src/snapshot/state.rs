//! The objects of a snapshot, and the reads of them.
//!
//! The cache holds the state of each object at the instant (ADR-133). This
//! keeps the list of the objects, with the key ranges of the leaves, so it knows
//! which objects the snapshot had after the cache evicts them.

use std::collections::BTreeMap;
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use glassdb_data::{CollectionAddress, LogicalKey, ObjectPath};
use glassdb_storage::{
    CollectionRecord, InstantBody, LeafEntry, LockType, Node, SnapshotObject, StorageError,
};

use super::objects::{LeafRange, SnapshotObjects};
use crate::access::ScanRange;
use crate::collections::{DirectoryEvidence, DirectorySnapshot};

/// The objects of a snapshot, as they were at its instant.
#[derive(Default)]
pub(super) struct SnapshotState {
    /// The marked collections. One that did not exist at the instant has no
    /// state.
    collections: BTreeMap<CollectionAddress, Option<InstantCollection>>,
}

/// The marked objects of one collection.
pub(super) struct InstantCollection {
    pub(super) directory: CachedObject,
    /// The marked leaves, by low key.
    pub(super) leaves: BTreeMap<Vec<u8>, CachedLeaf>,
}

/// One leaf of a snapshot.
pub(super) struct CachedLeaf {
    pub(super) path: ObjectPath,
    /// The exclusive upper bound. `None` means +infinity.
    pub(super) high: Option<Vec<u8>>,
    /// The state. Each entry has an inline value and no lock.
    pub(super) object: CachedObject,
}

/// One object of a snapshot in the cache.
pub(super) struct CachedObject {
    state: SnapshotObject,
    /// The membership generation or the directory generation of the current
    /// object, if it still held this state when the snapshot read it. A renewal
    /// without marks compares it with a newer one.
    generation: Option<u64>,
    is_evicted: AtomicBool,
}

/// The result of a read on a snapshot.
pub(super) enum Lookup<T> {
    /// The value, and the leaves that the read used.
    Found(T, Vec<LeafRange>),
    /// The snapshot does not have each object of the read.
    Missing,
    /// The cache evicted an object of the read.
    Evicted,
}

impl SnapshotState {
    pub(super) fn new(collections: BTreeMap<CollectionAddress, Option<InstantCollection>>) -> Self {
        Self { collections }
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
        let body = leaf.object.load().await;
        let Some(InstantBody::Leaf(state)) = body.as_deref() else {
            return Ok(Lookup::Evicted);
        };
        let entry = state.leaf.lookup(key.key());
        let value = entry.and_then(|entry| entry.current.inline()).cloned();
        Ok(Lookup::Found(
            value,
            vec![leaf.range(key.collection(), low)],
        ))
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
            let body = leaf.object.load().await;
            let Some(InstantBody::Leaf(state)) = body.as_deref() else {
                return Ok(Lookup::Evicted);
            };
            leaves.push(leaf.range(address, low));
            for entry in state.leaf.entries() {
                if !range.contains(&entry.key) {
                    continue;
                }
                keys.push(entry.key.clone());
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
        let body = collection.directory.load().await;
        let Some(InstantBody::Directory(state)) = body.as_deref() else {
            return Ok(Lookup::Evicted);
        };
        let children = state.children.iter().map(|(name, id)| (name.clone(), *id));
        let directory = DirectorySnapshot {
            children: children.collect(),
            // Nothing validates a read on a snapshot.
            generation: 0,
            evidence: DirectoryEvidence::default(),
        };
        Ok(Lookup::Found(directory, Vec::new()))
    }

    /// Returns the objects of the snapshot, also the ones that the cache
    /// evicted. A collection that did not exist stays, so that a renewal still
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

    /// Reports whether the snapshot has each of `objects`, except for one that
    /// the cache evicted and no read found yet.
    pub(super) fn has(&self, objects: &SnapshotObjects) -> bool {
        let is_present = |address| match self.collections.get(address) {
            None => false,
            Some(None) => true,
            Some(Some(collection)) => !collection.directory.is_evicted(),
        };
        let covers = |leaf: &LeafRange| match self.collections.get(&leaf.collection) {
            None => false,
            Some(None) => true,
            Some(Some(collection)) => collection.covers(&leaf.low, leaf.high.as_deref()),
        };
        objects.records.iter().all(is_present) && objects.leaves.values().all(covers)
    }

    /// Returns the leaves, with their collections and their low keys.
    pub(super) fn leaves(&self) -> impl Iterator<Item = (&CollectionAddress, &[u8], &CachedLeaf)> {
        self.present().flat_map(|(address, collection)| {
            let leaves = collection.leaves.iter();
            leaves.map(move |(low, leaf)| (address, low.as_slice(), leaf))
        })
    }

    /// Returns the directories of the collections that existed at the instant.
    pub(super) fn directories(&self) -> impl Iterator<Item = (&CollectionAddress, &CachedObject)> {
        self.present()
            .map(|(address, collection)| (address, &collection.directory))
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
    fn leaf_at(&self, key: &[u8]) -> Option<(&[u8], &CachedLeaf)> {
        let (low, leaf) = self
            .leaves
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()?;
        leaf.high
            .as_deref()
            .is_none_or(|high| key < high)
            .then_some((low, leaf))
    }

    /// Reports whether the leaves that the cache has cover the keys from `low`
    /// to the exclusive `high`.
    fn covers(&self, low: &[u8], high: Option<&[u8]>) -> bool {
        let mut next = low;
        loop {
            let leaf = self.leaf_at(next);
            let Some((_, leaf)) = leaf.filter(|(_, leaf)| !leaf.object.is_evicted()) else {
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

impl CachedLeaf {
    fn range(&self, collection: &CollectionAddress, low: &[u8]) -> LeafRange {
        LeafRange {
            collection: collection.clone(),
            path: self.path.clone(),
            low: low.to_vec(),
            high: self.high.clone(),
        }
    }

    /// Reports whether `after`, a later state of the leaf, shows the values at
    /// the instant, and no commit changed them in between. A holder in `after`
    /// can have committed. A state that the cache evicted gives `false`.
    pub(super) async fn is_same(&self, low: &[u8], after: &Node) -> bool {
        let Some(entries) = after.as_leaf() else {
            return false;
        };
        if after.is_drained()
            || after.low_key() != low
            || after.high_key() != self.high.as_deref()
            // A key can come and go, and leave no entry.
            || self.object.generation != Some(after.locks().membership_generation())
            || entries.entries().any(has_writer)
        {
            return false;
        }
        let body = self.object.load().await;
        let Some(InstantBody::Leaf(state)) = body.as_deref() else {
            return false;
        };
        // The writer identifies a value.
        let written = |entry: &LeafEntry| (entry.key.clone(), entry.current.writer().copied());
        let now = entries.entries().filter(|entry| entry.exists());
        state.leaf.entries().map(written).eq(now.map(written))
    }
}

impl CachedObject {
    /// `generation` is the one of the current object, if it still held this
    /// state after the instant.
    pub(super) fn new(state: SnapshotObject, generation: Option<u64>) -> Self {
        Self {
            state,
            generation,
            is_evicted: AtomicBool::new(false),
        }
    }

    /// Reports whether `after`, a later state of the record, shows the
    /// directory at the instant, as [`CachedLeaf::is_same`] does.
    pub(super) async fn is_same_directory(&self, after: &CollectionRecord) -> bool {
        self.generation == Some(after.directory_generation())
            && after.directory_lock().lock_type() != LockType::Write
            && after.topology_freeze().is_none()
            && self.load().await.is_some_and(|body| match body.as_ref() {
                InstantBody::Directory(state) => {
                    let children = state.children.iter().map(|(name, id)| (name, *id));
                    children.eq(after.children())
                }
                InstantBody::Leaf(_) => false,
            })
    }

    /// Returns the state at the instant, or `None` if the cache evicted it.
    async fn load(&self) -> Option<Arc<InstantBody>> {
        let state = self.state.load().await;
        if state.is_none() {
            self.is_evicted.store(true, Ordering::SeqCst);
        }
        state
    }

    /// Reports whether a read found that the cache evicted the state.
    fn is_evicted(&self) -> bool {
        self.is_evicted.load(Ordering::SeqCst)
    }
}

/// Reports whether a transaction holds a lock of `entry` that lets it change
/// the value of the key.
pub(super) fn has_writer(entry: &LeafEntry) -> bool {
    matches!(entry.lock_type(), LockType::Write | LockType::Create)
}

#[cfg(test)]
mod tests {
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_data::{InstantObject, NodeId, TxId};
    use glassdb_storage::{
        CachedStore, CurrentState, InstantDirectory, InstantLeaf, LeafBody, SharedExclusiveLock,
        SnapshotObjectStore, Timeline,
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

    /// A state with the leaves `[b, f)` and `[f, m)`, in a cache of `cache_bytes`.
    fn state(cache_bytes: usize) -> SnapshotState {
        let backend = Arc::new(MemoryBackend::new());
        let cache = CachedStore::new(backend, cache_bytes, Timeline::new(), None);
        let store = SnapshotObjectStore::new(cache);
        let instant = TxId::from_bytes([2; 16]);
        let insert = |object, body| {
            let object = store.insert(&collection(), &instant, object, body);
            CachedObject::new(object.unwrap(), Some(0))
        };
        let leaf = |id: u8, low: &str, high: &str, keys: &[&str]| {
            let id = NodeId::from_bytes([id; 16]);
            let body = InstantBody::Leaf(InstantLeaf {
                high_key: Some(high.into()),
                right_sibling: None,
                leaf: LeafBody::from_entries(keys.iter().map(|key| entry(key))),
            });
            let leaf = CachedLeaf {
                path: ObjectPath::tree_node(&collection(), Some(&id)),
                high: Some(high.into()),
                object: insert(InstantObject::Node(Some(id)), body),
            };
            (low.as_bytes().to_vec(), leaf)
        };
        let directory = InstantBody::Directory(InstantDirectory {
            children: BTreeMap::new(),
            directory_lock: SharedExclusiveLock::default(),
        });
        let present = InstantCollection {
            directory: insert(InstantObject::Record, directory),
            leaves: [leaf(1, "b", "f", &["b", "c"]), leaf(2, "f", "m", &["g"])].into(),
        };
        SnapshotState::new([(collection(), Some(present))].into())
    }

    fn cached() -> SnapshotState {
        state(1 << 20)
    }

    async fn scan(start: &str, end: Option<&str>, limit: Option<usize>) -> Option<Vec<String>> {
        let range = ScanRange {
            start: start.into(),
            start_exclusive: false,
            end: end.map(Into::into),
            limit,
        };
        match cached().scan(&collection(), &range).await.unwrap() {
            Lookup::Found(keys, _) => Some(
                keys.into_iter()
                    .map(|key| String::from_utf8(key).unwrap())
                    .collect(),
            ),
            Lookup::Missing => None,
            Lookup::Evicted => panic!("the cache evicted a leaf"),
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
        let state = &cached();
        let value = |key: &'static [u8]| async move {
            let key = LogicalKey::new(collection(), key);
            match state.value(&key).await.unwrap() {
                Lookup::Found(value, _) => Some(value.is_some()),
                Lookup::Missing => None,
                Lookup::Evicted => panic!("the cache evicted a leaf"),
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
        let state = cached();
        assert!(state.has(&range("c", Some("m"))));
        assert!(!state.has(&range("c", Some("n"))));
        assert!(!state.has(&range("c", None)));
        assert!(!state.has(&range("a", Some("c"))));
    }

    #[tokio::test]
    async fn an_evicted_leaf_is_not_part_of_the_state_any_more() {
        // This cache keeps nothing.
        let state = state(0);
        let key = LogicalKey::new(collection(), b"c");
        assert!(matches!(state.value(&key).await, Ok(Lookup::Evicted)));
        assert!(!state.has(&range("c", Some("d"))));
        // No read found that the other leaf is gone.
        assert!(state.has(&range("f", Some("m"))));
        // A renewal takes both again.
        assert_eq!(state.objects().leaves.len(), 2);
    }
}
