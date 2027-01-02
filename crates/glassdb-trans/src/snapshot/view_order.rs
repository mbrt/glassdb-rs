//! The place of the calls of a stale view in one order (ADR-102, ADR-133).

use std::sync::{Arc, Mutex};

use glassdb_storage::{CurrentnessBarrier, MonotonicFloor, StalenessCutoff};

use super::Snapshot;

/// The point of the last call of a stale view: its monotonic floor, and the
/// snapshot that the call used, if it used one. Clones share it.
///
/// The floor alone does not order a snapshot: a cut point at the end of a
/// snapshot can show a writer that the snapshot does not have, and it does not
/// move the floor.
#[derive(Clone)]
pub(crate) struct ViewOrder {
    floor: MonotonicFloor,
    /// The start of the snapshot of the last recorded point. No two snapshots
    /// of an instance have the same one.
    last: Arc<Mutex<Option<CurrentnessBarrier>>>,
}

impl ViewOrder {
    pub(crate) fn new(floor: MonotonicFloor) -> Self {
        Self {
            floor,
            last: Arc::default(),
        }
    }

    pub(crate) fn floor(&self) -> &MonotonicFloor {
        &self.floor
    }

    /// Reports whether a call with the staleness cutoff `cutoff` starts on a
    /// snapshot, if it can use one. A call whose view has a recent cut point
    /// reads at that point, because it needs no marks (ADR-103).
    pub(super) fn prefers_snapshot(&self, cutoff: StalenessCutoff) -> bool {
        self.last.lock().unwrap().is_some() || !self.floor.is_within(cutoff)
    }

    /// Reports whether the last call of the view used a snapshot.
    pub(super) fn last_used_snapshot(&self) -> bool {
        self.last.lock().unwrap().is_some()
    }

    /// Reports whether a call that starts now, with the staleness cutoff
    /// `cutoff`, can use `snapshot`.
    pub(super) fn can_use(&self, snapshot: &Snapshot, cutoff: StalenessCutoff) -> bool {
        let last = self.last.lock().unwrap();
        cutoff.accepts(snapshot.started)
            && (*last == Some(snapshot.started) || !self.floor.is_after(snapshot.started))
    }

    /// Records that a call used a point that is not a snapshot. Call it before
    /// the call returns, after its point raised the floor.
    pub(crate) fn record_cut(&self) {
        *self.last.lock().unwrap() = None;
    }

    /// Records that a call used `snapshot`. Call it before the call returns.
    pub(super) fn record_snapshot(&self, snapshot: &Snapshot) {
        let mut last = self.last.lock().unwrap();
        if *last == Some(snapshot.started) {
            return;
        }
        if !self.floor.is_after(snapshot.started) {
            *last = Some(snapshot.started);
        } else if last.is_some_and(|last| !last.is_after(snapshot.ended)) {
            // Another call recorded a point while this one ran, and it is not
            // after the whole snapshot. The next call must be after both.
            *last = None;
        }
        self.floor.raise_to_barrier(snapshot.ended);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use glassdb_concurr::rt;
    use std::collections::{BTreeMap, BTreeSet};

    use glassdb_backend::memory::MemoryBackend;
    use glassdb_data::DbPrefix;
    use glassdb_storage::transaction::TxRecordStore;
    use glassdb_storage::{CachedStore, MonotonicFloor, Timeline};

    use super::super::state::SnapshotState;
    use super::super::writers::CommittedWriters;
    use super::*;

    struct Fixture {
        timeline: Timeline,
        view: ViewOrder,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                timeline: Timeline::new(),
                view: ViewOrder::new(MonotonicFloor::new(std::num::NonZeroUsize::MIN)),
            }
        }

        fn snapshot(&self) -> Snapshot {
            let cache = CachedStore::new(
                Arc::new(MemoryBackend::new()),
                0,
                self.timeline.clone(),
                None,
            );
            let records = TxRecordStore::new(cache, DbPrefix::try_from("db").unwrap());
            let writers = CommittedWriters::new(
                BTreeSet::new(),
                records,
                self.timeline.clone(),
                std::num::NonZeroUsize::MIN,
            );
            Snapshot {
                state: Arc::new(SnapshotState::new(BTreeMap::new(), writers)),
                started: self.timeline.currentness_barrier(),
                ended: self.timeline.currentness_barrier(),
                begun: rt::Instant::now(),
                took: Duration::ZERO,
            }
        }

        fn can_use(&self, snapshot: &Snapshot) -> bool {
            self.view.can_use(snapshot, StalenessCutoff::ANY)
        }
    }

    #[tokio::test]
    async fn a_view_uses_a_snapshot_again_until_another_point() {
        let f = Fixture::new();
        let snapshot = f.snapshot();
        f.view.record_snapshot(&snapshot);
        assert!(f.can_use(&snapshot));

        // A cut point at the floor does not move it.
        f.view.record_cut();
        assert!(!f.can_use(&snapshot));
        assert!(f.can_use(&f.snapshot()));
    }

    #[tokio::test]
    async fn a_late_call_does_not_make_an_old_snapshot_usable_again() {
        let f = Fixture::new();
        let (old, new) = (f.snapshot(), f.snapshot());
        f.view.record_snapshot(&old);
        f.view.record_snapshot(&new);
        f.view.record_snapshot(&old);
        assert!(!f.can_use(&old));
        assert!(f.can_use(&new));
    }

    // The state of the snapshot can have a writer that the cut point does not
    // show, so the next call must be after both.
    #[tokio::test]
    async fn a_cut_point_during_a_snapshot_ends_its_use() {
        let f = Fixture::new();
        let started = f.timeline.currentness_barrier();
        let cut = f.timeline.currentness_barrier();
        let snapshot = Snapshot {
            started,
            ..f.snapshot()
        };
        f.view.floor().raise_to_barrier(cut);
        f.view.record_cut();
        f.view.record_snapshot(&snapshot);
        assert!(!f.can_use(&snapshot));
        assert!(f.view.floor().is_after(cut));
    }

    #[tokio::test]
    async fn a_cutoff_after_the_instant_rejects_a_snapshot() {
        let f = Fixture::new();
        let snapshot = f.snapshot();
        f.view.record_snapshot(&snapshot);
        let cutoff = f.timeline.staleness_cutoff(Duration::ZERO);
        assert!(!f.view.can_use(&snapshot, cutoff));
    }
}
