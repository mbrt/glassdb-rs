//! The monotonic floors of the stale views of one database instance, and how
//! one stale read-only transaction of a view reads at its floor (ADR-102,
//! ADR-103).
//!
//! A floor point orders the calls of a view and selects the states that a
//! read uses. It is not currentness evidence: do not convert it to a barrier
//! or a requirement.
//!
//! Changes to this module require the review in
//! `docs/guides/storage-consistency.md` (E1, E5).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use glassdb_data::ObjectPath;

use crate::timeline::{SequencePoint, StalenessCutoff};

/// The earliest cut point that the next stale read-only transaction of a
/// stale view can use (ADR-097, ADR-102), and the recent leaves of the view
/// (ADR-113). Clones share one floor.
///
/// It only rises. Use it only with the timeline of the database instance of
/// its view.
#[derive(Debug, Clone)]
pub struct MonotonicFloor(Arc<FloorState>);

#[derive(Debug)]
struct FloorState {
    point: AtomicU64,
    /// The leaves that calls of the view used since the floor last moved,
    /// the most recent last.
    recent: Mutex<Vec<ObjectPath>>,
    /// The most leaves in `recent`.
    recent_limit: NonZeroUsize,
}

impl MonotonicFloor {
    /// Creates the floor of a new stale view, which keeps at most
    /// `recent_limit` recent leaves (ADR-113). It admits every cut point.
    pub fn new(recent_limit: NonZeroUsize) -> Self {
        Self(Arc::new(FloorState {
            point: AtomicU64::default(),
            recent: Mutex::default(),
            recent_limit,
        }))
    }

    /// Captures how one stale read-only transaction reads: at the floor, if an
    /// earlier transaction raised it and it is not older than `cutoff`
    /// (ADR-103).
    pub fn view_read(&self, cutoff: StalenessCutoff) -> ViewRead {
        ViewRead(self.is_within(cutoff).then(|| FloorPoint(self.get())))
    }

    /// Reports whether an earlier transaction raised the floor and it is not
    /// older than `cutoff`.
    pub fn is_within(&self, cutoff: StalenessCutoff) -> bool {
        let floor = self.get();
        floor != SequencePoint::default() && floor >= cutoff.point()
    }

    pub(crate) fn get(&self) -> SequencePoint {
        SequencePoint::from_raw(self.0.point.load(Ordering::SeqCst))
    }

    /// Reports whether an earlier transaction raised the floor, and the floor
    /// is older than `cutoff` (ADR-113).
    pub(crate) fn is_expired(&self, cutoff: StalenessCutoff) -> bool {
        let floor = self.get();
        floor != SequencePoint::default() && floor < cutoff.point()
    }

    /// Raises the floor. A move of the floor clears the recent leaves.
    pub(crate) fn raise(&self, point: SequencePoint) {
        let before = self.0.point.fetch_max(point.raw(), Ordering::SeqCst);
        if point.raw() > before {
            self.0.recent.lock().unwrap().clear();
        }
    }

    /// The leaves that calls of the view used since the floor last moved
    /// (ADR-113).
    pub fn recent_leaves(&self) -> Vec<ObjectPath> {
        self.0.recent.lock().unwrap().clone()
    }

    /// Adds `paths` to the recent leaves, and keeps the most recent ones.
    pub fn add_recent_leaves<'a>(&self, paths: impl IntoIterator<Item = &'a ObjectPath>) {
        let mut recent = self.0.recent.lock().unwrap();
        for path in paths {
            if let Some(index) = recent.iter().position(|recent| recent == path) {
                let path = recent.remove(index);
                recent.push(path);
            } else {
                recent.push(path.clone());
            }
        }
        let excess = recent.len().saturating_sub(self.0.recent_limit.get());
        recent.drain(..excess);
    }
}

/// How the reads of one stale read-only transaction of a stale view use the
/// decoded cache (ADR-103). Only storage modules see its point.
#[derive(Debug, Clone, Copy)]
pub struct ViewRead(Option<FloorPoint>);

impl ViewRead {
    /// Returns how a replay of the body reads: at the latest states, because
    /// the replay follows a cut that the floor could not give. The reads still
    /// mark the leaves that they read (ADR-103).
    pub fn for_replay(self) -> Self {
        Self(None)
    }

    /// The floor at which the reads use the state that was current, when the
    /// floor is within the staleness bound of the transaction.
    pub(crate) fn point(self) -> Option<FloorPoint> {
        self.0
    }
}

/// The monotonic floor of a stale view, as one stale read-only transaction
/// captured it within its staleness bound (ADR-103). A read at this point uses
/// the state that was current at it, when the decoded cache has one.
///
/// Do not convert it to a barrier or a requirement.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FloorPoint(SequencePoint);

impl FloorPoint {
    pub(crate) fn point(self) -> SequencePoint {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::timeline::Timeline;

    #[test]
    fn a_floor_gives_a_read_point_only_within_the_cutoff() {
        let timeline = Timeline::new();
        let floor = MonotonicFloor::new(NonZeroUsize::MIN);
        assert!(floor.view_read(StalenessCutoff::ANY).point().is_none());
        floor.raise(timeline.now());
        assert!(floor.view_read(StalenessCutoff::ANY).point().is_some());
        let zero = timeline.staleness_cutoff(Duration::ZERO);
        assert!(floor.view_read(zero).point().is_none());
    }

    #[test]
    fn a_move_of_the_floor_clears_the_recent_leaves() {
        let floor = MonotonicFloor::new(NonZeroUsize::new(2).unwrap());
        let paths: Vec<ObjectPath> = (1..=3)
            .map(|byte| ObjectPath::Node {
                collection: glassdb_data::CollectionAddress::root("c"),
                id: glassdb_data::NodeId::from_bytes([byte; 16]),
            })
            .collect();
        floor.add_recent_leaves(&paths);
        assert_eq!(floor.recent_leaves(), paths[1..]);
        floor.add_recent_leaves(&paths[1..2]);
        assert_eq!(floor.recent_leaves(), [paths[2].clone(), paths[1].clone()]);

        floor.raise(SequencePoint::from_raw(4));
        assert!(floor.recent_leaves().is_empty());
        floor.add_recent_leaves(&paths[..1]);
        floor.raise(SequencePoint::from_raw(4));
        assert_eq!(floor.recent_leaves(), paths[..1]);
    }
}
