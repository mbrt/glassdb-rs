//! The earlier states of the paths that the stale views (ADR-103) and the
//! snapshots (ADR-133) can use.
//!
//! Changes to this module require the review in
//! `docs/guides/storage-consistency.md` (E5).

use std::sync::Arc;

use crate::error::StorageError;
use crate::stale_view::{FloorPoint, ViewFloors};
use crate::timeline::SequencePoint;

use super::entry::{
    DecodedCache, EarlierState, ErasedValue, LatestState, PathEarlierStates, downcast, encoder,
};
use super::kept::KeptRevisions;
use super::{Codec, Evidence, ObjectKey, Observation, Requirement, Revision};

/// The interval over which one part of a state kept the value that it has in
/// an observation, across the known states of the path (ADR-103).
pub(super) struct PartInterval {
    pub(super) start: SequencePoint,
    pub(super) watermark: SequencePoint,
    /// Whether the latest state of the path already has another value of the
    /// part.
    pub(super) cached_changed: bool,
}

/// Keeps, in the decoded cache, the replaced states that the floors of the
/// live stale views and the snapshots can use.
#[derive(Clone)]
pub(super) struct EarlierStates {
    cache: DecodedCache,
    /// The floors of the live stale views, which decide the earlier states to
    /// keep.
    views: ViewFloors,
    /// The states that snapshots use, which stay also without a floor.
    kept: KeptRevisions,
}

impl EarlierStates {
    pub(super) fn new(cache: DecodedCache, views: ViewFloors, kept: KeptRevisions) -> Self {
        Self { cache, views, kept }
    }

    pub(super) fn view_floors(&self) -> ViewFloors {
        self.views.clone()
    }

    /// Makes the cache keep the replaced states of `key`, by giving the path
    /// an entry of earlier states, empty at first. The cache captures a
    /// replaced state only for a path with that entry, so only for an object
    /// that a stale view read, or if a snapshot uses the state.
    pub(super) fn keep(&self, key: &ObjectKey) {
        if self.earlier(key).is_some() {
            return;
        }
        self.cache.update_earlier(key, |old| {
            old.or_else(|| Some(PathEarlierStates(Arc::from([]))))
        });
    }

    /// Removes the earlier states of `key` and its mark, except for the states
    /// that snapshots use.
    pub(super) fn drop(&self, key: &ObjectKey) {
        self.cache.update_earlier(key, |old| {
            let mut used = old?.0.to_vec();
            used.retain(|state| self.kept.has(key, &state.revision));
            (!used.is_empty()).then(|| PathEarlierStates(used.into()))
        });
    }

    /// Removes the earlier states of `key` that nothing uses, after a snapshot
    /// stops using one. An empty entry stays, because it is the mark of a view.
    pub(super) fn drop_unused(&self, key: &ObjectKey) {
        self.cache.update_earlier(key, |old| {
            let old = old?;
            if old.0.is_empty() {
                return Some(old);
            }
            let used = self.used(key, old.0.to_vec());
            (!used.0.is_empty()).then_some(used)
        });
    }

    /// Adds `observed`, a state that a snapshot starts to use, to the earlier
    /// states of its path, unless it is still the latest state.
    pub(super) fn add_kept<C: Codec>(&self, observed: &Observation<C::Value>) {
        let Some(state) = earlier_state::<C>(observed) else {
            return;
        };
        self.cache.update_both(&observed.key, |latest, earlier| {
            let is_latest = matches!(
                &latest,
                Some(LatestState::Present { revision: latest, .. }) if *latest == state.revision
            );
            let states = (!is_latest).then(|| insert(earlier, state));
            (latest, states, ())
        });
    }

    /// Puts back `observed`, an evicted state that a snapshot uses and that the
    /// persistent cache supplied.
    pub(super) fn restore<C: Codec>(&self, observed: &Observation<C::Value>) {
        if let Some(state) = earlier_state::<C>(observed) {
            self.cache
                .update_earlier(&observed.key, |earlier| Some(insert(earlier, state)));
        }
    }

    /// Returns the earlier states of `key` after `removed` stops being its
    /// latest state because no newer state is known, or `None` to leave them as
    /// they are. Only a snapshot can use such a state.
    pub(super) fn after_remove(
        &self,
        key: &ObjectKey,
        removed: LatestState,
        earlier: Option<PathEarlierStates>,
    ) -> Option<PathEarlierStates> {
        self.is_kept(key, &removed)
            .then(|| self.after_replace(key, removed, earlier))
            .flatten()
    }

    fn is_kept(&self, key: &ObjectKey, state: &LatestState) -> bool {
        matches!(state, LatestState::Present { revision, .. } if self.kept.has(key, revision))
    }

    /// Returns the earlier states of `key` after `replaced` stops being its
    /// latest state, from `earlier`, the earlier states that the path had.
    /// Returns `None` if no view marked the path and no snapshot uses
    /// `replaced`.
    ///
    /// The path keeps each state that a snapshot uses. For each floor of the
    /// live views, it also keeps the newest state that
    /// started at or before it, and the next newer state. The first covers the
    /// floor when the cache has a state that covers it, and gives the key
    /// intervals of the floor their earliest start. The second ends the
    /// interval of a key that the write after the floor did not change, also
    /// when the first has no confirmation after the floor. While a floor is
    /// raised, the path also keeps its newest earlier state: a call that read
    /// it can still raise its floor to a point that only that state covers.
    /// The result can be empty: the path then still keeps its next replaced
    /// state.
    pub(super) fn after_replace(
        &self,
        key: &ObjectKey,
        replaced: LatestState,
        earlier: Option<PathEarlierStates>,
    ) -> Option<PathEarlierStates> {
        if earlier.is_none() && !self.is_kept(key, &replaced) {
            return None;
        }
        let earlier = earlier.map_or_else(|| Arc::from([]), |earlier| earlier.0);
        let mut states = Vec::with_capacity(earlier.len() + 1);
        if let LatestState::Present {
            value,
            size,
            revision,
            evidence,
            encode,
        } = replaced
        {
            states.push(EarlierState {
                value,
                size,
                revision,
                evidence,
                encode,
            });
        }
        // A state that a mutation in doubt removed can be the latest one again.
        let is_new = |state: &&EarlierState| states.iter().all(|s| s.revision != state.revision);
        let earlier: Vec<_> = earlier.iter().filter(is_new).cloned().collect();
        states.extend(earlier);
        Some(self.used(key, states))
    }

    /// Returns the ones of `states`, the earlier states of `key` with the newest
    /// first, that a view or a snapshot can use, as [`Self::after_replace`]
    /// describes.
    fn used(&self, key: &ObjectKey, mut states: Vec<EarlierState>) -> PathEarlierStates {
        let floors = self.views.raised();
        let mut keep: Vec<_> = states
            .iter()
            .map(|state| self.kept.has(key, &state.revision))
            .collect();
        if let Some(newest) = keep.first_mut() {
            *newest |= !floors.is_empty();
        }
        for floor in floors {
            if let Some(newest) = states
                .iter()
                .position(|state| state.evidence.start().is_some_and(|start| start <= floor))
            {
                keep[newest] = true;
                // States are newest first, so the next newer state comes
                // before it.
                if let Some(next) = newest.checked_sub(1) {
                    keep[next] = true;
                }
            }
        }
        let mut keep = keep.into_iter();
        states.retain(|_| keep.next().unwrap_or(false));
        PathEarlierStates(states.into())
    }

    /// Returns the earlier state of `key` with `revision`.
    pub(super) fn state_with<C: Codec>(
        &self,
        key: &ObjectKey,
        revision: &Revision,
    ) -> Result<Option<Observation<C::Value>>, StorageError> {
        let Some(states) = self.earlier(key) else {
            return Ok(None);
        };
        let state = states.0.iter().find(|state| &state.revision == revision);
        state.map(|state| observe::<C>(key, state)).transpose()
    }

    /// Returns the earlier state of `key` whose currentness interval covers
    /// `point` and that satisfies `req`. Returns `None` when the latest state
    /// started at or before `point`, or when no earlier state covers it: then
    /// the latest state serves the read.
    pub(super) fn state_at<C: Codec>(
        &self,
        key: &ObjectKey,
        req: Requirement,
        point: FloorPoint,
    ) -> Result<Option<Observation<C::Value>>, StorageError> {
        let point = point.point();
        if let Some(LatestState::Present { evidence, .. }) = self.latest(key)
            && evidence.start().is_some_and(|start| start <= point)
        {
            return Ok(None);
        }
        let Some(states) = self.earlier(key) else {
            return Ok(None);
        };
        let Some(state) = states.0.iter().find(|state| {
            state.evidence.start().is_some_and(|start| start <= point)
                && state.evidence.get() >= point
                && req.is_satisfied_by(state.evidence.get())
        }) else {
            return Ok(None);
        };
        observe::<C>(key, state).map(Some)
    }

    /// Returns the interval over which the part of the state that `part`
    /// selects kept the value that it has in `observed`, from `observed`, the
    /// latest state, and the earlier states of its path. `part` returns the
    /// value of the part in a state and its slot there. The interval spans
    /// every known state with the same value of the part, also across states
    /// with another value or none, so `part` must select a value that never
    /// comes back after it changes. Each of these states also gives the
    /// carried start of the part (ADR-115). Returns `None` for an absence,
    /// for a state with no known start of the part, and when `part` selects
    /// nothing in `observed`.
    pub(super) fn part_interval<C: Codec, S: PartialEq>(
        &self,
        observed: &Observation<C::Value>,
        part: impl Fn(&C::Value) -> Option<(S, usize)>,
    ) -> Result<Option<PartInterval>, StorageError> {
        let Some(value) = observed.value() else {
            return Ok(None);
        };
        let Some((mine, slot)) = part(value) else {
            return Ok(None);
        };
        let Some(mut start) = observed.evidence.part_start(slot) else {
            return Ok(None);
        };
        let mut watermark = observed.evidence.get();
        let mut extend = |value: &ErasedValue, evidence: &Evidence| -> Result<bool, StorageError> {
            let value = downcast::<C>(observed.key.object_path(), value.clone())?;
            let Some((_, slot)) = part(&value).filter(|(theirs, _)| *theirs == mine) else {
                return Ok(false);
            };
            if let Some(earlier) = evidence.part_start(slot) {
                start = start.min(earlier);
            }
            watermark = watermark.max(evidence.get());
            Ok(true)
        };
        let cached_changed = match self.latest(&observed.key) {
            Some(LatestState::Present {
                value, evidence, ..
            }) => !extend(&value, &evidence)?,
            Some(LatestState::Absent { .. }) => true,
            None => false,
        };
        if let Some(states) = self.earlier(&observed.key) {
            for state in states.0.iter() {
                extend(&state.value, &state.evidence)?;
            }
        }
        Ok(Some(PartInterval {
            start,
            watermark,
            cached_changed,
        }))
    }

    fn latest(&self, key: &ObjectKey) -> Option<LatestState> {
        self.cache.latest(key.object_path())
    }

    fn earlier(&self, key: &ObjectKey) -> Option<PathEarlierStates> {
        self.cache.earlier(key.object_path())
    }
}

fn observe<C: Codec>(
    key: &ObjectKey,
    state: &EarlierState,
) -> Result<Observation<C::Value>, StorageError> {
    Ok(Observation {
        key: key.clone(),
        value: Some(downcast::<C>(key.object_path(), state.value.clone())?),
        revision: Some(state.revision.clone()),
        evidence: state.evidence.clone(),
    })
}

fn earlier_state<C: Codec>(observed: &Observation<C::Value>) -> Option<EarlierState> {
    let value = observed.value.clone()?;
    Some(EarlierState {
        size: C::size(&value),
        value,
        revision: observed.revision.clone()?,
        evidence: observed.evidence.clone(),
        encode: encoder::<C>(),
    })
}

/// Returns `earlier` with `state`, the newest state first. The currentness
/// intervals of two states of a path do not overlap, but a CAS of this instance
/// gives the replaced state and the new one the same watermark.
fn insert(earlier: Option<PathEarlierStates>, state: EarlierState) -> PathEarlierStates {
    let mut states = earlier.map_or_else(Vec::new, |earlier| earlier.0.to_vec());
    if states.iter().all(|other| other.revision != state.revision) {
        let age = |state: &EarlierState| (state.evidence.get(), state.evidence.start());
        let index = states.partition_point(|other| age(other) > age(&state));
        states.insert(index, state);
    }
    PathEarlierStates(states.into())
}
