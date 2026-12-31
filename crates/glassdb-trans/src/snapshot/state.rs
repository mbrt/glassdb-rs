//! The objects of a snapshot in memory.

use std::collections::BTreeMap;
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;

use glassdb_data::{CollectionAddress, CollectionId, CollectionName, LogicalKey, ObjectPath};
use glassdb_storage::{CollectionRecord, LeafEntry, LockType, Node, StorageError};

use super::objects::{LeafRange, SnapshotObjects};
use crate::access::ScanRange;
use crate::collections::{DirectoryEvidence, DirectorySnapshot};

/// The objects of a snapshot, as they were at its instant.
#[derive(Default)]
pub(super) struct SnapshotState {
    /// The marked collections. One that did not exist at the instant has no
    /// state.
    pub(super) collections: BTreeMap<CollectionAddress, Option<InstantCollection>>,
    /// The current objects that hold this state, if each object still has one.
    pub(super) current: Option<CurrentObjects>,
    /// The bytes of the keys and values.
    pub(super) size: usize,
}

/// The current objects that held the state of a snapshot after its instant. A
/// renewal without marks compares them with newer ones.
#[derive(Default)]
pub(super) struct CurrentObjects {
    pub(super) leaves: Vec<(ObjectPath, Arc<Node>)>,
    pub(super) records: Vec<(CollectionAddress, Arc<CollectionRecord>)>,
}

/// Reports whether no commit changed what a snapshot shows of a leaf between
/// `before` and `after`, two states of the leaf in this order. A holder in
/// `after` can have committed.
pub(super) fn same_leaf(before: &Node, after: &Node) -> bool {
    let (Some(old), Some(new)) = (before.as_leaf(), after.as_leaf()) else {
        return false;
    };
    let current = |entry: &LeafEntry| (entry.key.clone(), entry.current.clone());
    !after.is_drained()
        && before.low_key() == after.low_key()
        && before.high_key() == after.high_key()
        // A key can come and go, and leave no entry.
        && before.locks().membership_generation() == after.locks().membership_generation()
        && !new.entries().any(has_writer)
        && old.entries().map(current).eq(new.entries().map(current))
}

/// Reports whether no commit changed what a snapshot shows of a collection
/// record between `before` and `after`, as [`same_leaf`] does.
pub(super) fn same_record(before: &CollectionRecord, after: &CollectionRecord) -> bool {
    before.directory_generation() == after.directory_generation()
        && before.children().eq(after.children())
        && after.directory_lock().lock_type() != LockType::Write
        && after.topology_freeze().is_none()
}

/// Reports whether a transaction holds a lock of `entry` that lets it change
/// the value of the key.
pub(super) fn has_writer(entry: &LeafEntry) -> bool {
    matches!(entry.lock_type(), LockType::Write | LockType::Create)
}

/// The marked objects of one collection.
#[derive(Default)]
pub(super) struct InstantCollection {
    pub(super) children: BTreeMap<CollectionName, CollectionId>,
    /// The marked leaves, by low key.
    pub(super) leaves: BTreeMap<Vec<u8>, InstantLeafValues>,
}

/// The keys of one leaf.
pub(super) struct InstantLeafValues {
    pub(super) path: ObjectPath,
    pub(super) high: Option<Vec<u8>>,
    pub(super) values: BTreeMap<Vec<u8>, Arc<[u8]>>,
}

impl SnapshotState {
    /// Returns the value of `key` and its leaf, or `None` if the snapshot does
    /// not have the leaf.
    #[allow(clippy::type_complexity)]
    pub(super) fn value(
        &self,
        key: &LogicalKey,
    ) -> Result<Option<(LeafRange, Option<Arc<[u8]>>)>, StorageError> {
        let Some(collection) = self.collection(key.collection())? else {
            return Ok(None);
        };
        Ok(collection.leaf_at(key.key()).map(|(low, leaf)| {
            let value = leaf.values.get(key.key()).cloned();
            (leaf.range(key.collection(), low), value)
        }))
    }

    /// Returns the keys of a page of `range` and the leaves of the page, or
    /// `None` if the snapshot does not have each of these leaves.
    #[allow(clippy::type_complexity)]
    pub(super) fn scan(
        &self,
        address: &CollectionAddress,
        range: &ScanRange,
    ) -> Result<Option<(Vec<LeafRange>, Vec<Vec<u8>>)>, StorageError> {
        let Some(collection) = self.collection(address)? else {
            return Ok(None);
        };
        let (mut leaves, mut keys) = (Vec::new(), Vec::new());
        if range.is_empty() {
            return Ok(Some((leaves, keys)));
        }
        let mut next = range.start.clone();
        loop {
            let Some((low, leaf)) = collection.leaf_at(&next) else {
                return Ok(None);
            };
            leaves.push(leaf.range(address, low));
            for (key, _) in leaf.values.range(next..) {
                if !range.contains(key) {
                    continue;
                }
                keys.push(key.clone());
                if range.limit.is_some_and(|limit| keys.len() == limit) {
                    return Ok(Some((leaves, keys)));
                }
            }
            match &leaf.high {
                Some(high) if range.end.as_ref().is_none_or(|end| high < end) => {
                    next = high.clone();
                }
                _ => return Ok(Some((leaves, keys))),
            }
        }
    }

    /// Returns the directory of `address`, or `None` if the snapshot does not
    /// have its record.
    pub(super) fn directory(
        &self,
        address: &CollectionAddress,
    ) -> Result<Option<DirectorySnapshot>, StorageError> {
        Ok(self
            .collection(address)?
            .map(|collection| DirectorySnapshot {
                children: collection
                    .children
                    .iter()
                    .map(|(name, id)| (name.clone(), *id))
                    .collect(),
                // Nothing validates a read on a snapshot.
                generation: 0,
                evidence: DirectoryEvidence::default(),
            }))
    }

    /// Returns the objects of the snapshot. A collection that did not exist
    /// stays, so that a renewal still shows that.
    pub(super) fn objects(&self) -> SnapshotObjects {
        let mut objects = SnapshotObjects::default();
        for (address, collection) in &self.collections {
            objects.add_record(address.clone());
            for (low, leaf) in collection.iter().flat_map(|collection| &collection.leaves) {
                objects.add(leaf.range(address, low));
            }
        }
        objects
    }

    /// Reports whether the snapshot has each of `objects`.
    pub(super) fn has(&self, objects: &SnapshotObjects) -> bool {
        objects
            .records
            .iter()
            .all(|record| self.collections.contains_key(record))
            && objects
                .leaves
                .values()
                .all(|leaf| match self.collections.get(&leaf.collection) {
                    None => false,
                    Some(None) => true,
                    Some(Some(collection)) => collection.covers(&leaf.low, leaf.high.as_deref()),
                })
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
    fn leaf_at(&self, key: &[u8]) -> Option<(&[u8], &InstantLeafValues)> {
        let (low, leaf) = self
            .leaves
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()?;
        leaf.high
            .as_deref()
            .is_none_or(|high| key < high)
            .then_some((low, leaf))
    }

    /// Reports whether the leaves cover the keys from `low` to the exclusive
    /// `high`.
    fn covers(&self, low: &[u8], high: Option<&[u8]>) -> bool {
        let mut next = low;
        loop {
            let Some((_, leaf)) = self.leaf_at(next) else {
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

impl InstantLeafValues {
    fn range(&self, collection: &CollectionAddress, low: &[u8]) -> LeafRange {
        LeafRange {
            collection: collection.clone(),
            path: self.path.clone(),
            low: low.to_vec(),
            high: self.high.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collection() -> CollectionAddress {
        CollectionAddress::root("db")
    }

    /// A state with the leaves `[b, f)` and `[f, m)`.
    fn state() -> SnapshotState {
        let leaf = |high: &str, keys: &[&str]| InstantLeafValues {
            path: ObjectPath::tree_node(&collection(), None),
            high: Some(high.into()),
            values: keys
                .iter()
                .map(|key| (key.as_bytes().to_vec(), Arc::from(key.as_bytes())))
                .collect(),
        };
        let leaves = [
            (b"b".to_vec(), leaf("f", &["b", "c"])),
            (b"f".to_vec(), leaf("m", &["g"])),
        ];
        let present = InstantCollection {
            children: BTreeMap::new(),
            leaves: leaves.into(),
        };
        SnapshotState {
            collections: [(collection(), Some(present))].into(),
            ..SnapshotState::default()
        }
    }

    fn scan(start: &str, end: Option<&str>, limit: Option<usize>) -> Option<Vec<String>> {
        let range = ScanRange {
            start: start.into(),
            start_exclusive: false,
            end: end.map(Into::into),
            limit,
        };
        let page = state().scan(&collection(), &range).unwrap()?;
        Some(
            page.1
                .into_iter()
                .map(|key| String::from_utf8(key).unwrap())
                .collect(),
        )
    }

    #[test]
    fn a_read_of_an_absent_key_differs_from_a_read_of_a_missing_leaf() {
        let state = state();
        let value = |key: &[u8]| {
            let key = LogicalKey::new(collection(), key);
            state.value(&key).unwrap().map(|(_, value)| value.is_some())
        };
        assert_eq!(value(b"c"), Some(true));
        assert_eq!(value(b"d"), Some(false));
        assert_eq!(value(b"a"), None);
        assert_eq!(value(b"m"), None);
    }

    #[test]
    fn a_scan_needs_each_leaf_of_its_page() {
        assert_eq!(scan("b", Some("m"), None).unwrap(), ["b", "c", "g"]);
        assert_eq!(scan("b", None, Some(2)).unwrap(), ["b", "c"]);
        assert_eq!(scan("b", None, None), None);
        assert_eq!(scan("a", Some("c"), None), None);
    }

    #[test]
    fn a_state_has_a_range_that_its_leaves_cover_together() {
        let has = |low: &str, high: Option<&str>| {
            let mut objects = SnapshotObjects::default();
            objects.add(LeafRange {
                collection: collection(),
                path: ObjectPath::tree_node(&collection(), None),
                low: low.into(),
                high: high.map(Into::into),
            });
            state().has(&objects)
        };
        assert!(has("c", Some("m")));
        assert!(!has("c", Some("n")));
        assert!(!has("c", None));
        assert!(!has("a", Some("c")));
    }
}
