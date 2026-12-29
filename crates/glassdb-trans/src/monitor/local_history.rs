//! What one database instance remembers of its identities apart from their
//! runtime entries: most of it matters only after an identity ends.

use glassdb_concurr::{rt, shard};
use glassdb_data::TxId;
use glassdb_storage::transaction::TxLock;
use hashlink::{LinkedHashMap, LinkedHashSet};

use super::LOCAL_RETENTION;

/// The recent local identities that one database instance keeps. At a rate of
/// owner operations that fills it before [`LOCAL_RETENTION`], the oldest
/// identities stop being local early. Read-only identities fill it too, but no
/// leaf entry names them as its writer.
const MAX_RECENT_LOCAL: usize = 65_536;

/// The retired identities without a record that one database instance keeps.
/// When it is full, the oldest identity loses its retirement proof, and a
/// wound of it stays pinned.
const MAX_RETIRED_WITHOUT_RECORD: usize = 65_536;

/// The number of lock sets of identities that one database instance pinned as
/// wounded and keeps until GC releases them. A set is the lock set of an
/// identity that this instance owned and pinned, or the lock list of the
/// pending record of an identity that it wounded after its lease expired. That
/// list can be older than the lock set of its owner. The limit is on the count
/// of sets, not on their size. When it is full, the oldest set is dropped, and
/// its locks stay until a writer on the same key removes them.
const MAX_PINNED_LOCK_SETS: usize = 4_096;

/// The history of the identities of one shard of [`super::local_txs::LocalTxs`].
/// It has no lock of its own: the lock of the shard covers it together with the
/// runtime entries, so an identity never ends without its history.
#[derive(Default)]
pub(super) struct LocalHistory {
    // The identities of the recent owner operations, oldest first, with the
    // instant of their last operation (ADR-085).
    recent_local: LinkedHashMap<TxId, rt::Instant>,
    // The identities that retired without a record and with a retirement
    // proof, oldest first. GC acknowledges a later wound of one of them.
    retired_without_record: LinkedHashSet<TxId>,
    // The lock sets of the identities that this instance pinned as wounded,
    // oldest first. GC releases each set until one release completes.
    pinned_locks: LinkedHashMap<TxId, Vec<TxLock>>,
}

impl LocalHistory {
    /// Makes `tid` the newest recent local identity.
    pub(super) fn note_operation(&mut self, tid: TxId) {
        let now = rt::Instant::now();
        self.recent_local.remove(&tid);
        self.recent_local.insert(tid, now);
        while let Some((_, at)) = self.recent_local.front()
            && (self.recent_local.len() > shard_limit(MAX_RECENT_LOCAL)
                || now.saturating_duration_since(*at) >= LOCAL_RETENTION)
        {
            self.recent_local.pop_front();
        }
    }

    /// Adds `locks` to the pinned lock set of `tid`, for GC. The wound of `tid`
    /// must be durable. Two paths can pin the same wound, and one of them can
    /// know fewer locks (ADR-095).
    pub(super) fn pin_locks(&mut self, tid: &TxId, locks: Vec<TxLock>) {
        if locks.is_empty() {
            return;
        }
        let mut pinned = self.pinned_locks.remove(tid).unwrap_or_default();
        for lock in locks {
            if !pinned.contains(&lock) {
                pinned.push(lock);
            }
        }
        self.pinned_locks.insert(*tid, pinned);
        while self.pinned_locks.len() > shard_limit(MAX_PINNED_LOCK_SETS) {
            self.pinned_locks.pop_front();
        }
    }

    /// Keeps the retirement proof of `tid`.
    pub(super) fn note_retired_without_record(&mut self, tid: TxId) {
        self.retired_without_record.insert(tid);
        while self.retired_without_record.len() > shard_limit(MAX_RETIRED_WITHOUT_RECORD) {
            self.retired_without_record.pop_front();
        }
    }

    /// See [`super::Monitor::is_recent_local`].
    pub(super) fn is_recent_local(&self, tid: &TxId) -> bool {
        self.recent_local
            .get(tid)
            .is_some_and(|at| rt::Instant::now().saturating_duration_since(*at) < LOCAL_RETENTION)
    }

    /// Reports whether this instance has the retirement proof of an identity
    /// that wrote no record. The proof stays until eviction, so a later wound
    /// of the same identity is acknowledged too.
    pub(super) fn retired_without_record(&self, tid: &TxId) -> bool {
        self.retired_without_record.contains(tid)
    }

    /// See [`super::Monitor::pinned_locks`].
    pub(super) fn pinned_locks(&self, tid: &TxId) -> Option<Vec<TxLock>> {
        self.pinned_locks.get(tid).cloned()
    }

    /// See [`super::Monitor::forget_pinned_locks`].
    pub(super) fn forget_pinned_locks(&mut self, tid: &TxId) {
        self.pinned_locks.remove(tid);
    }
}

/// The share of one shard in a limit of the database instance.
fn shard_limit(limit: usize) -> usize {
    (limit / shard::count()).max(1)
}

#[cfg(test)]
mod tests {
    use glassdb_data::{CollectionAddress, NodeId};

    use super::*;

    #[test]
    fn pins_of_one_wound_keep_every_lock() {
        let tid = TxId::with_priority(0, b"pinned");
        let lock = |node| TxLock::StructuralGate {
            collection: CollectionAddress::root("test"),
            node: Some(NodeId::from_bytes([node; 16])),
        };
        let mut history = LocalHistory::default();
        history.pin_locks(&tid, vec![lock(1), lock(2)]);
        history.pin_locks(&tid, vec![lock(1)]);
        history.pin_locks(&tid, vec![lock(3)]);
        assert_eq!(
            history.pinned_locks(&tid).unwrap(),
            vec![lock(1), lock(2), lock(3)]
        );
    }
}
