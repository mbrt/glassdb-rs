//! The objects that a snapshot must have.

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

    pub(super) fn add(&mut self, leaf: LeafRange) {
        self.records.insert(leaf.collection.clone());
        self.leaves.insert(leaf.path.clone(), leaf);
    }

    pub(super) fn add_record(&mut self, collection: CollectionAddress) {
        self.records.insert(collection);
    }

    pub(super) fn extend(&mut self, other: Self) {
        self.leaves.extend(other.leaves);
        self.records.extend(other.records);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.leaves.is_empty() && self.records.is_empty()
    }
}
