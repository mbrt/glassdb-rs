//! The snapshots of a database instance for its stale views (ADR-133).
//!
//! A snapshot is the state of some leaves and collection records at one
//! instant, in memory. [`taker`] takes one, [`shared`] keeps the snapshots in
//! use for all views of the instance and renews them, and [`view_order`] says
//! which views can use one.

mod objects;
mod shared;
mod state;
mod taker;
mod view_order;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb_concurr::rt;
use glassdb_data::{CollectionAddress, LogicalKey};
use glassdb_storage::{CurrentnessBarrier, StorageError};

use crate::access::ScanRange;
use crate::collections::DirectorySnapshot;
use objects::SnapshotObjects;
pub(crate) use shared::{Execution, SnapshotUse, Snapshots};
use state::SnapshotState;
pub(crate) use taker::SnapshotTaker;
pub(crate) use view_order::ViewOrder;

/// The state of some leaves and collection records at one instant.
struct Snapshot {
    state: Arc<SnapshotState>,
    /// The start of the commit of the instant. The state includes each
    /// transaction that committed before it.
    started: CurrentnessBarrier,
    /// The end of the reads. Each transaction that the state includes
    /// committed before it.
    ended: CurrentnessBarrier,
    /// When the work for the snapshot started, and how long it took.
    begun: rt::Instant,
    took: Duration,
}

/// The reads of one body execution on a snapshot.
pub(crate) struct SnapshotReads {
    snapshot: Arc<Snapshot>,
    /// The objects of the snapshot that the execution read.
    used: Mutex<SnapshotObjects>,
    found: AtomicBool,
    missed: AtomicBool,
}

impl SnapshotReads {
    fn new(snapshot: Arc<Snapshot>) -> Self {
        Self {
            snapshot,
            used: Mutex::default(),
            found: AtomicBool::new(false),
            missed: AtomicBool::new(false),
        }
    }

    /// Returns the value of `key`, with `None` for an absent key. The outer
    /// `None` means that the snapshot does not have the leaf of the key.
    #[allow(clippy::type_complexity)]
    pub(crate) fn value(
        &self,
        key: &LogicalKey,
    ) -> Result<Option<Option<Arc<[u8]>>>, StorageError> {
        self.read(key.collection(), |state, used| {
            let found = state.value(key)?;
            Ok(found.map(|(leaf, value)| {
                used.add(leaf);
                value
            }))
        })
    }

    /// Returns the keys of a page of `range`. `None` means that the snapshot
    /// does not have each leaf of the page.
    pub(crate) fn scan(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageError> {
        self.read(collection, |state, used| {
            let found = state.scan(collection, range)?;
            Ok(found.map(|(leaves, keys)| {
                leaves.into_iter().for_each(|leaf| used.add(leaf));
                keys
            }))
        })
    }

    /// Returns the directory of `collection`. `None` means that the snapshot
    /// does not have its record.
    pub(crate) fn directory(
        &self,
        collection: &CollectionAddress,
    ) -> Result<Option<DirectorySnapshot>, StorageError> {
        self.read(collection, |state, _| state.directory(collection))
    }

    fn read<T>(
        &self,
        collection: &CollectionAddress,
        read: impl FnOnce(&SnapshotState, &mut SnapshotObjects) -> Result<Option<T>, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        let mut used = self.used.lock().unwrap();
        let result = read(&self.snapshot.state, &mut used);
        if matches!(result, Ok(None)) {
            self.missed.store(true, Ordering::SeqCst);
        } else {
            used.add_record(collection.clone());
            self.found.store(true, Ordering::SeqCst);
        }
        result
    }

    /// Reports whether the execution read an object that the snapshot does not
    /// have.
    fn missed(&self) -> bool {
        self.missed.load(Ordering::SeqCst)
    }

    /// Reports whether the execution read an object of the snapshot.
    fn found(&self) -> bool {
        self.found.load(Ordering::SeqCst)
    }

    /// Returns the objects of the snapshot that the execution read.
    fn used(&self) -> SnapshotObjects {
        self.used.lock().unwrap().clone()
    }
}
