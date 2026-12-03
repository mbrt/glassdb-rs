//! Cut-point search over the currentness intervals of retained observations
//! (ADR-097), of the keys that they show (ADR-103), and of the key membership
//! of the leaves that scans covered (ADR-114).
//!
//! Changes to this module require the review in
//! `docs/guides/storage-consistency.md` (E5).

use std::collections::BTreeMap;

use glassdb_data::ObjectPath;

use super::Observation;
use crate::stale_view::MonotonicFloor;
use crate::timeline::{CurrentnessBarrier, SequencePoint, StalenessCutoff, Timeline};

/// The currentness intervals of the states that one stale read-only
/// transaction depends on.
///
/// Add the observations of each typed store, then [`plan`](Self::plan) a cut.
pub struct CutSearch {
    timeline: Timeline,
    latest_start: SequencePoint,
    states: usize,
    unknown_start: bool,
}

/// The interval of one part of a leaf state in a cut search: of a read key
/// (ADR-103), or of the key membership of a covered leaf (ADR-114). It spans
/// every known state of the leaf that shows the part unchanged.
#[derive(Debug, Clone, Copy)]
pub struct CutPart {
    watermark: SequencePoint,
    cached_changed: bool,
}

impl CutPart {
    /// The interval of a part of `observed` when the part has no interval of
    /// its own: the interval of the state.
    pub(super) fn of_state<V>(observed: &Observation<V>) -> Self {
        Self {
            watermark: observed.current_after(),
            cached_changed: false,
        }
    }

    /// Reports whether the cached state of the leaf already shows the part
    /// changed. Then a part that does not reach a target cannot reach it.
    pub(crate) fn cached_changed(&self) -> bool {
        self.cached_changed
    }
}

/// A planned cut point and the barrier for the checks that reach it.
///
/// A state whose watermark is before the target needs a check after the
/// barrier. When every state reaches the target, the target is a cut point.
#[derive(Debug, Clone, Copy)]
pub struct CutTarget {
    target: SequencePoint,
    barrier: CurrentnessBarrier,
    latest_start: SequencePoint,
    floor_stays_expired: bool,
}

impl CutSearch {
    pub(super) fn new(timeline: Timeline) -> Self {
        Self {
            timeline,
            latest_start: SequencePoint::default(),
            states: 0,
            unknown_start: false,
        }
    }

    /// Adds the distinct states among `observations`.
    pub(super) fn add<V>(&mut self, observations: &[Observation<V>]) {
        // Only observations of one path can be the same state.
        let mut by_path = BTreeMap::<&ObjectPath, Vec<&Observation<V>>>::new();
        for observation in observations {
            let states = by_path.entry(observation.path()).or_default();
            if states.iter().any(|state| state.same_state(observation)) {
                continue;
            }
            states.push(observation);
            self.states += 1;
            // An absence has no revision, so a later absence of the same path
            // shares its evidence even when the object existed in between. Its
            // span is not a currentness interval.
            match observation.evidence.start() {
                Some(start) if observation.exists() => {
                    self.latest_start = self.latest_start.max(start);
                }
                _ => self.unknown_start = true,
            }
        }
    }

    /// Adds the interval of one part, with the start and the watermark
    /// that [`EarlierStates::part_interval`](super::earlier::EarlierStates::part_interval)
    /// found.
    pub(super) fn add_part(
        &mut self,
        start: SequencePoint,
        watermark: SequencePoint,
        cached_changed: bool,
    ) -> CutPart {
        self.states += 1;
        self.latest_start = self.latest_start.max(start);
        CutPart {
            watermark,
            cached_changed,
        }
    }

    /// Plans a cut point not before `cutoff` and not before `floor`, if there
    /// is one, or returns `None` when no state can supply one.
    ///
    /// Call it after the body completes: its barrier is also the validation
    /// barrier when the target does not become a cut point, so it must follow
    /// every read of the body.
    ///
    /// Several states need a point inside every interval, so the target is
    /// at or after their latest start. One state needs no interval: it was
    /// current when its read took effect, which is after its watermark.
    pub fn plan(
        &self,
        cutoff: StalenessCutoff,
        floor: Option<&MonotonicFloor>,
    ) -> Option<CutTarget> {
        if self.unknown_start {
            return None;
        }
        let bound = floor.map_or(cutoff.point(), |floor| floor.get().max(cutoff.point()));
        let target = if self.states > 1 {
            bound.max(self.latest_start)
        } else {
            bound
        };
        Some(CutTarget {
            target,
            // Barrier: after the work (the body).
            barrier: self.timeline.currentness_barrier(),
            latest_start: self.latest_start,
            floor_stays_expired: floor.is_some_and(|floor| floor.is_expired(cutoff))
                && self.latest_start < cutoff.point(),
        })
    }
}

impl CutTarget {
    /// The barrier that a check of a lagging state must reach. It follows
    /// the target, because the target is never in the future. It is captured
    /// after the body and before the checks, so it is also a validation
    /// barrier when the target does not become a cut point.
    pub fn barrier(&self) -> CurrentnessBarrier {
        self.barrier
    }

    /// Reports whether a part already covers the target without a check.
    pub(crate) fn is_reached_by_part(&self, part: &CutPart) -> bool {
        part.watermark >= self.target
    }

    /// Reports whether a state already covers the target without a check.
    pub(crate) fn is_reached_by<V>(&self, observation: &Observation<V>) -> bool {
        observation.current_after() >= self.target
    }

    /// Reports whether the floor of the stale view was raised and is older
    /// than the staleness cutoff of the plan, and every interval of the cut
    /// started before the cutoff. A raise to the latest start then leaves the
    /// floor older than the bound (ADR-113).
    pub(crate) fn floor_stays_expired(&self) -> bool {
        self.floor_stays_expired
    }

    /// Raises `floor` after the target became a cut point, so that a later cut
    /// point follows every commit that the states show.
    pub(crate) fn raise_floor(&self, floor: &MonotonicFloor) {
        floor.raise(self.latest_start);
    }
}
