//! The objects that a snapshot must have.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use glassdb_data::{CollectionAddress, ObjectPath};
use glassdb_storage::LeafObservation;

use crate::access::AccessSet;
use crate::collections::CatalogAccesses;

/// The key range of a leaf that a body read, and the node that covered it then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LeafRange {
    pub(super) collection: CollectionAddress,
    pub(super) path: ObjectPath,
    pub(super) low: Vec<u8>,
    /// The exclusive upper bound. `None` means +infinity.
    pub(super) high: Option<Vec<u8>>,
}

/// The leaves and the collection records that a snapshot must have. It always
/// has the record of the collection of each leaf, because the record orders the
/// drop of the collection.
#[derive(Debug, Clone, Default)]
pub(super) struct SnapshotObjects {
    pub(super) leaves: BTreeMap<ObjectPath, LeafRange>,
    pub(super) records: BTreeSet<CollectionAddress>,
}

impl SnapshotObjects {
    /// Returns the objects that a body execution read outside a snapshot.
    pub(super) fn of(accesses: &AccessSet, catalog: &CatalogAccesses) -> Self {
        let mut objects = Self::default();
        for read in accesses.point_reads() {
            objects.add_observed(read.observation());
        }
        for scan in accesses.range_scans() {
            objects.add_record(scan.collection().clone());
            for coverage in scan.covered() {
                objects.add_observed(&coverage.observation);
            }
        }
        for read in &catalog.reads {
            objects.add_record(read.parent.clone());
        }
        objects
    }

    /// Adds the leaf of `observed`.
    pub(super) fn add_observed(&mut self, observed: &LeafObservation) {
        let (ObjectPath::TreeRoot { collection } | ObjectPath::Node { collection, .. }) =
            observed.path()
        else {
            return;
        };
        self.records.insert(collection.clone());
        let Some(node) = observed
            .value()
            .filter(|node| node.as_leaf().is_some() && !node.is_drained())
        else {
            return;
        };
        self.add(LeafRange {
            collection: collection.clone(),
            path: observed.path().clone(),
            low: node.low_key().to_vec(),
            high: node.high_key().map(<[u8]>::to_vec),
        });
    }

    /// Adds `leaf`. If its path is already present, it keeps each key of both
    /// ranges, because a split between two reads makes the range smaller.
    pub(super) fn add(&mut self, leaf: LeafRange) {
        self.records.insert(leaf.collection.clone());
        match self.leaves.entry(leaf.path.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(leaf);
            }
            Entry::Occupied(mut entry) => {
                let known = entry.get_mut();
                known.low = std::mem::take(&mut known.low).min(leaf.low);
                known.high = known.high.take().zip(leaf.high).map(|(a, b)| a.max(b));
            }
        }
    }

    pub(super) fn add_record(&mut self, collection: CollectionAddress) {
        self.records.insert(collection);
    }

    pub(super) fn extend(&mut self, other: Self) {
        other.leaves.into_values().for_each(|leaf| self.add(leaf));
        self.records.extend(other.records);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.leaves.is_empty() && self.records.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leaf_keeps_the_range_from_before_its_split() {
        let collection = CollectionAddress::root("db");
        let leaf = |high: Option<&str>| LeafRange {
            collection: collection.clone(),
            path: ObjectPath::tree_node(&collection, None),
            low: b"a".to_vec(),
            high: high.map(Into::into),
        };
        // (one range, the other range, the kept high key)
        let cases = [
            (Some("z"), Some("m"), Some("z")),
            (None, Some("m"), None),
            (Some("m"), Some("m"), Some("m")),
        ];
        for (one, other, kept) in cases {
            for (first, second) in [(one, other), (other, one)] {
                let (mut objects, mut later) =
                    (SnapshotObjects::default(), SnapshotObjects::default());
                objects.add(leaf(first));
                later.add(leaf(second));
                objects.extend(later);
                assert_eq!(
                    objects.leaves.into_values().collect::<Vec<_>>(),
                    [leaf(kept)]
                );
            }
        }
    }
}
