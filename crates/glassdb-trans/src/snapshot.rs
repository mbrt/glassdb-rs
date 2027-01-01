//! The snapshots of a database instance for its stale views (ADR-133).
//!
//! A snapshot is the state of some leaves and collection records at one
//! instant, which the cache can lose. [`taker`] takes one, [`shared`] keeps the snapshots in
//! use for all views of the instance and renews them, and [`view_order`] says
//! which views can use one.

mod objects;
mod shared;
mod state;
mod taker;
mod view_order;
mod writers;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb_concurr::rt;
use glassdb_data::{CollectionAddress, LogicalKey};
use glassdb_storage::{CurrentnessBarrier, StorageError};

use crate::access::ScanRange;
use crate::collections::DirectorySnapshot;
use objects::SnapshotObjects;
pub(crate) use shared::{Execution, SnapshotUse, Snapshots};
use state::{Lookup, SnapshotState};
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
    seen: Mutex<Seen>,
}

/// What the reads of one body execution on a snapshot found.
#[derive(Clone, Default)]
struct Seen {
    /// The objects of the snapshot that the execution read.
    used: SnapshotObjects,
    /// Whether the execution read an object of the snapshot.
    found: bool,
    /// Whether it read an object that the snapshot never had.
    missed: bool,
    /// Whether it read an object of the snapshot that is lost.
    lost: bool,
}

impl SnapshotReads {
    fn new(snapshot: Arc<Snapshot>) -> Self {
        Self {
            snapshot,
            seen: Mutex::default(),
        }
    }

    /// Returns the value of `key`, with `None` for an absent key. The outer
    /// `None` means that the snapshot does not have the leaf of the key.
    #[allow(clippy::type_complexity)]
    pub(crate) async fn value(
        &self,
        key: &LogicalKey,
    ) -> Result<Option<Option<Arc<[u8]>>>, StorageError> {
        let read = self.snapshot.state.value(key).await;
        self.record(key.collection(), read)
    }

    /// Returns the keys of a page of `range`. `None` means that the snapshot
    /// does not have each leaf of the page.
    pub(crate) async fn scan(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
    ) -> Result<Option<Vec<Vec<u8>>>, StorageError> {
        let read = self.snapshot.state.scan(collection, range).await;
        self.record(collection, read)
    }

    /// Returns the directory of `collection`. `None` means that the snapshot
    /// does not have its record.
    pub(crate) async fn directory(
        &self,
        collection: &CollectionAddress,
    ) -> Result<Option<DirectorySnapshot>, StorageError> {
        let read = self.snapshot.state.directory(collection).await;
        self.record(collection, read)
    }

    /// Records `read`, a read of an object of `collection`.
    fn record<T>(
        &self,
        collection: &CollectionAddress,
        read: Result<Lookup<T>, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        let mut seen = self.seen.lock().unwrap();
        let found = match read {
            Ok(Lookup::Missing) => {
                seen.missed = true;
                return Ok(None);
            }
            Ok(Lookup::Lost) => {
                seen.lost = true;
                return Ok(None);
            }
            Ok(Lookup::Found(value, leaves)) => {
                leaves.into_iter().for_each(|leaf| seen.used.add(leaf));
                Ok(Some(value))
            }
            Err(error) => Err(error),
        };
        seen.found = true;
        seen.used.add_record(collection.clone());
        found
    }

    fn seen(&self) -> Seen {
        self.seen.lock().unwrap().clone()
    }
}
