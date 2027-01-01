//! The earlier states of the paths that the stale views (ADR-103) and the
//! snapshots (ADR-133) can use.
//!
//! Changes to this module require the review in
//! `docs/guides/storage-consistency.md` (E5).

use std::cmp::Ordering;
use std::ops::ControlFlow;

use crate::error::StorageError;
use crate::stale_view::FloorPoint;
use crate::timeline::SequencePoint;

use super::entry::{CachedState, DecodedCache, ErasedValue, downcast, encoder};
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

/// Finds the earlier states of the paths in the decoded cache. They stay there
/// until the cache evicts them.
#[derive(Clone)]
pub(super) struct EarlierStates(DecodedCache);

impl EarlierStates {
    pub(super) fn new(cache: DecodedCache) -> Self {
        Self(cache)
    }

    /// Puts back `observed`, an evicted state that the persistent cache
    /// supplied.
    pub(super) fn restore<C: Codec>(&self, observed: &Observation<C::Value>) {
        let (Some(value), Some(revision)) = (&observed.value, &observed.revision) else {
            return;
        };
        let state = CachedState::Present {
            size: C::size(value),
            value: value.clone(),
            revision: revision.clone(),
            evidence: observed.evidence.clone(),
            encode: encoder::<C>(),
        };
        // The currentness intervals of two states of a path do not overlap, but
        // a CAS of this instance gives the replaced state and the new one the
        // same watermark.
        let age = |evidence: &Evidence| (evidence.get(), evidence.start());
        let restored = age(&observed.evidence);
        self.0
            .add_earlier(&observed.key, state, |other| match other {
                // Another load of the same state can end first.
                CachedState::Present {
                    revision: other, ..
                } if other == revision => Ordering::Equal,
                CachedState::Present { evidence, .. } if age(evidence) > restored => {
                    Ordering::Greater
                }
                _ => Ordering::Less,
            });
    }

    /// Returns the earlier state of `key` with `revision`.
    pub(super) fn state_with<C: Codec>(
        &self,
        key: &ObjectKey,
        revision: &Revision,
    ) -> Result<Option<Observation<C::Value>>, StorageError> {
        let found = self.0.find_earlier(key.object_path(), |state| match state {
            CachedState::Present {
                revision: other, ..
            } if other == revision => ControlFlow::Break(Some(state.clone())),
            _ => ControlFlow::Continue(()),
        });
        found.map(|state| observe::<C>(key, state)).transpose()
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
        if let Some(CachedState::Present { evidence, .. }) = self.0.latest(key.object_path())
            && evidence.start().is_some_and(|start| start <= point)
        {
            return Ok(None);
        }
        let found = self.0.find_earlier(key.object_path(), |state| {
            let CachedState::Present { evidence, .. } = state else {
                return ControlFlow::Continue(());
            };
            if evidence.start().is_none_or(|start| start > point) {
                return ControlFlow::Continue(());
            }
            // An older state was replaced before this one started.
            let covers = evidence.get() >= point && req.is_satisfied_by(evidence.get());
            ControlFlow::Break(covers.then(|| state.clone()))
        });
        found.map(|state| observe::<C>(key, state)).transpose()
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
        // Returns whether the state shows the part with the same value, or
        // `None` if it does not show the part.
        let mut extend = |value: &ErasedValue, evidence: &Evidence, start: &mut SequencePoint| {
            let value = downcast::<C>(observed.key.object_path(), value.clone())?;
            let Some((theirs, slot)) = part(&value) else {
                return Ok::<_, StorageError>(None);
            };
            if theirs != mine {
                return Ok(Some(false));
            }
            if let Some(earlier) = evidence.part_start(slot) {
                *start = earlier.min(*start);
            }
            watermark = watermark.max(evidence.get());
            Ok(Some(true))
        };
        let cached_changed = match self.0.latest(observed.key.object_path()) {
            Some(CachedState::Present {
                value, evidence, ..
            }) => extend(&value, &evidence, &mut start)? != Some(true),
            Some(CachedState::Absent { .. }) => true,
            None => false,
        };
        // The newest state with the same value has the latest watermark. After
        // it, a state that started at or after `start` extends nothing.
        let mut has_end = !cached_changed;
        let failed = self.0.find_earlier(observed.key.object_path(), |state| {
            let CachedState::Present {
                value, evidence, ..
            } = state
            else {
                return ControlFlow::Continue(());
            };
            let is_older = evidence.start().is_none_or(|other| other < start);
            if has_end && !is_older {
                return ControlFlow::Continue(());
            }
            match extend(value, evidence, &mut start) {
                // The value never comes back, so no older state shows it.
                Ok(Some(false)) if is_older => ControlFlow::Break(None),
                Ok(same) => {
                    has_end |= same == Some(true);
                    ControlFlow::Continue(())
                }
                Err(error) => ControlFlow::Break(Some(error)),
            }
        });
        match failed {
            Some(error) => Err(error),
            None => Ok(Some(PartInterval {
                start,
                watermark,
                cached_changed,
            })),
        }
    }
}

fn observe<C: Codec>(
    key: &ObjectKey,
    state: CachedState,
) -> Result<Observation<C::Value>, StorageError> {
    let (value, revision, evidence) = match state {
        CachedState::Present {
            value,
            revision,
            evidence,
            ..
        } => (
            Some(downcast::<C>(key.object_path(), value)?),
            Some(revision),
            evidence,
        ),
        CachedState::Absent { evidence } => (None, None, evidence),
    };
    Ok(Observation {
        key: key.clone(),
        value,
        revision,
        evidence,
    })
}
