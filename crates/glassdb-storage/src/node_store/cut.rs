//! The leaf states of one cut search (ADR-097, ADR-103, ADR-112).

use crate::cached_store::{CutPart, CutSearch, CutTarget, Requirement};
use crate::error::StorageError;
use crate::node::Node;

use super::{LeafObservation, LeafObservationCheck, NodeStore, key_state, membership_state};

/// The leaf states that a cut search uses, and the part of each state that
/// must not change until the cut point.
///
/// A leaf state can stand for one key (ADR-103), for the key membership of a
/// leaf that a range scan covered (ADR-112), or for the whole state.
pub struct NodeCut<'a> {
    store: &'a NodeStore,
    parts: Vec<(LeafObservation, Part)>,
}

/// The part of a leaf state that a cut needs unchanged, with the interval of
/// the part.
enum Part {
    Key(Vec<u8>, CutPart),
    Membership(CutPart),
    State,
}

impl Part {
    /// Reports whether the part of `observed` reaches `target` with no check.
    fn reaches(&self, observed: &LeafObservation, target: &CutTarget) -> bool {
        match self {
            Self::Key(_, cut) | Self::Membership(cut) => target.is_reached_by_part(cut),
            Self::State => target.is_reached_by(observed),
        }
    }

    /// Reports whether the cached state of the leaf already shows the part
    /// changed after its interval.
    fn cached_changed(&self) -> bool {
        match self {
            Self::Key(_, cut) | Self::Membership(cut) => cut.cached_changed(),
            Self::State => false,
        }
    }

    /// Reports whether `current` shows the same part as `observed`.
    fn same_in(&self, observed: &Node, current: &Node) -> bool {
        match self {
            Self::Key(key, _) => key_state(observed, key)
                .is_some_and(|before| key_state(current, key) == Some(before)),
            Self::Membership(_) => membership_state(observed)
                .is_some_and(|before| membership_state(current) == Some(before)),
            Self::State => false,
        }
    }
}

impl<'a> NodeCut<'a> {
    pub(super) fn new(store: &'a NodeStore) -> Self {
        Self {
            store,
            parts: Vec::new(),
        }
    }

    /// Adds the interval of `key` to `search`, from the leaf states of the
    /// path of `observed` that show the key unchanged (ADR-103).
    pub fn add_key(
        &mut self,
        search: &mut CutSearch,
        observed: &LeafObservation,
        key: &[u8],
    ) -> Result<(), StorageError> {
        let cut = self
            .store
            .nodes
            .add_part_to_cut(search, observed, |node| key_state(node, key))?;
        self.parts
            .push((observed.clone(), Part::Key(key.to_vec(), cut)));
        Ok(())
    }

    /// Adds the membership interval of a leaf that a range scan covered to
    /// `search`, from the leaf states of the path of `observed` that show the
    /// same key membership (ADR-112).
    pub fn add_coverage(
        &mut self,
        search: &mut CutSearch,
        observed: &LeafObservation,
    ) -> Result<(), StorageError> {
        let cut = self
            .store
            .nodes
            .add_part_to_cut(search, observed, membership_state)?;
        self.parts.push((observed.clone(), Part::Membership(cut)));
        Ok(())
    }

    /// Adds the intervals of the distinct leaf states among `observations`
    /// to `search` (ADR-097). One state needs no interval, so a cut of equal
    /// states can need no check.
    pub fn add_leaves(
        &mut self,
        search: &mut CutSearch,
        observations: &[LeafObservation],
    ) -> Result<(), StorageError> {
        self.store.nodes.add_to_cut(search, observations)?;
        self.parts.extend(
            observations
                .iter()
                .map(|observed| (observed.clone(), Part::State)),
        );
        Ok(())
    }

    /// Reports whether a part that does not reach `target` already has a
    /// cached state that shows it changed after its interval. Then no check
    /// can make the part reach the target.
    pub fn cached_changed(&self, target: &CutTarget) -> bool {
        self.lagging(target).any(|(_, part)| part.cached_changed())
    }

    /// Checks the leaf states whose parts do not reach `target`, in one batch.
    /// Reports whether every part reaches the target: its state is still
    /// current after the barrier of the target, or the current state shows
    /// the same part.
    pub async fn refresh(&self, target: &CutTarget) -> Result<bool, StorageError> {
        let lagging: Vec<_> = self.lagging(target).collect();
        let observations: Vec<_> = lagging
            .iter()
            .map(|(observed, _)| observed.clone())
            .collect();
        let checks = self
            .store
            .check_leaves_current(&observations, Requirement::after(target.barrier()))
            .await;
        for ((observed, part), check) in lagging.into_iter().zip(checks) {
            if let LeafObservationCheck::Changed(current) = check? {
                let same = match (observed.value(), current.value()) {
                    (Some(before), Some(after)) => part.same_in(before, after),
                    _ => false,
                };
                if !same {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn lagging<'b>(
        &'b self,
        target: &'b CutTarget,
    ) -> impl Iterator<Item = &'b (LeafObservation, Part)> + 'b {
        self.parts
            .iter()
            .filter(|(observed, part)| !part.reaches(observed, target))
    }
}
