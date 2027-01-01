//! The cut of a read-only transaction: whether one cut point covers the states
//! that its reads depend on (ADR-097, ADR-103, ADR-114).
//!
//! Changes to this module require the review in
//! `docs/guides/storage-consistency.md` (E5).

use std::num::NonZeroUsize;

use crate::cached_store::{
    CachedStore, CutPart, CutTarget, Observation, Requirement, TypedCachedStore,
};
use crate::collection_store::CollectionRecord;
use crate::error::StorageError;
use crate::node::Node;
use crate::node_store::{
    LeafObservation, LeafObservationCheck, LeafParts, key_state, membership_state,
};
use crate::stale_view::MonotonicFloor;
use crate::timeline::{CurrentnessBarrier, StalenessCutoff};

/// Searches the cuts of read-only transactions over the shared decoded-object
/// cache.
#[derive(Clone)]
pub struct ReadCuts {
    nodes: TypedCachedStore<Node>,
    records: TypedCachedStore<CollectionRecord>,
    parallelism: NonZeroUsize,
}

/// The states that the reads of one read-only transaction depend on.
///
/// Add each read, then [`plan`](Self::plan) the cut.
pub struct ReadCut<'a> {
    cuts: &'a ReadCuts,
    floor: Option<&'a MonotonicFloor>,
    keys: Vec<(LeafObservation, Vec<u8>)>,
    coverage: Vec<LeafObservation>,
    records: Vec<Observation<CollectionRecord>>,
}

/// A cut with its target.
///
/// A leaf state can stand for one key (ADR-103), for the key membership of a
/// leaf that a range scan covered (ADR-114), or for the whole state.
pub struct PlannedCut<'a> {
    cuts: &'a ReadCuts,
    floor: Option<&'a MonotonicFloor>,
    target: CutTarget,
    parts: Vec<(LeafObservation, Part)>,
    records: Vec<Observation<CollectionRecord>>,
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

impl ReadCuts {
    /// Creates a search over the nodes and the collection records of
    /// `objects`. A cut runs at most `parallelism` checks of each kind at a
    /// time.
    pub fn new(objects: &CachedStore, parallelism: NonZeroUsize) -> Self {
        Self {
            nodes: objects.typed(),
            records: objects.typed(),
            parallelism,
        }
    }

    /// Starts the cut of one transaction, for the stale view of `floor` if
    /// there is one.
    pub fn start<'a>(&'a self, floor: Option<&'a MonotonicFloor>) -> ReadCut<'a> {
        ReadCut {
            cuts: self,
            floor,
            keys: Vec::new(),
            coverage: Vec::new(),
            records: Vec::new(),
        }
    }
}

impl<'a> ReadCut<'a> {
    /// Adds the leaf state where a point read found `key`.
    pub fn add_key(&mut self, observed: LeafObservation, key: &[u8]) {
        self.keys.push((observed, key.to_vec()));
    }

    /// Adds the state of a leaf that a range scan covered.
    pub fn add_coverage(&mut self, observed: LeafObservation) {
        self.coverage.push(observed);
    }

    /// Adds the collection record of a directory read.
    pub fn add_record(&mut self, observed: Observation<CollectionRecord>) {
        self.records.push(observed);
    }

    /// Plans a cut point not before `cutoff` and not before the floor of the
    /// view, or returns `None` when no state can supply one. Call it after the
    /// body completes, because its barrier must follow every read of the body.
    ///
    /// A stale view cuts a point read with the interval of its key, which spans
    /// the writes of the other keys of the leaf (ADR-103), and a covered leaf
    /// with the interval of its key membership, which spans the writes that do
    /// not create or delete keys (ADR-114). Without a view, the cut uses the
    /// intervals of the whole states. One state then needs no interval, so a
    /// cut of equal states can need no check.
    pub fn plan(self, cutoff: StalenessCutoff) -> Result<Option<PlannedCut<'a>>, StorageError> {
        let Self {
            cuts,
            floor,
            keys,
            coverage,
            records,
        } = self;
        let nodes = &cuts.nodes;
        let mut search = nodes.cut_search();
        let mut parts = Vec::with_capacity(keys.len() + coverage.len());
        if floor.is_some() {
            for (observed, key) in keys {
                let part =
                    nodes.add_part_to_cut(&mut search, &observed, |n| LeafParts::key(n, &key))?;
                parts.push((observed, Part::Key(key, part)));
            }
            for observed in coverage {
                let part = nodes.add_part_to_cut(&mut search, &observed, LeafParts::membership)?;
                parts.push((observed, Part::Membership(part)));
            }
        } else {
            let mut leaves = coverage;
            leaves.extend(keys.into_iter().map(|(observed, _)| observed));
            nodes.add_to_cut(&mut search, &leaves)?;
            parts.extend(leaves.into_iter().map(|observed| (observed, Part::State)));
        }
        cuts.records.add_to_cut(&mut search, &records)?;
        Ok(search.plan(cutoff, floor).map(|target| PlannedCut {
            cuts,
            floor,
            target,
            parts,
            records,
        }))
    }
}

impl PlannedCut<'_> {
    /// The barrier of the checks of this cut. It follows the body, so it is
    /// also a validation barrier when the target does not become a cut point.
    pub fn barrier(&self) -> CurrentnessBarrier {
        self.target.barrier()
    }

    /// Reports whether a part that does not reach the target already has a
    /// cached state that shows it changed after its interval. Then no check
    /// can make the part reach the target.
    pub fn cached_changed(&self) -> bool {
        self.lagging().any(|(_, part)| part.cached_changed())
    }

    /// Checks the states that do not reach the target, and reports whether the
    /// target is now a cut point for every state.
    pub async fn refresh(&self) -> Result<bool, StorageError> {
        let (leaves_reach, records_reach) = futures::future::join(
            self.refresh_leaves(),
            self.cuts
                .records
                .refresh_for_cut(&self.records, &self.target, self.cuts.parallelism),
        )
        .await;
        Ok(leaves_reach? && records_reach?)
    }

    /// Raises the floor of the stale view, if there is one, after the target
    /// became a cut point, and adds the leaves of the cut to the recent leaves
    /// of the view. After a batch that caught up the recent leaves, the floor
    /// rises to the barrier of the target (ADR-113). It follows the target, so
    /// a later cut point still follows every commit that the states show.
    pub fn raise_floor(&self) {
        let Some(floor) = self.floor else {
            return;
        };
        if self.catches_up() {
            floor.raise_to_barrier(self.target.barrier());
        } else {
            self.target.raise_floor(floor);
        }
        floor.add_recent_leaves(self.parts.iter().map(|(observed, _)| observed.path()));
    }

    /// Checks the leaf states whose parts do not reach the target, in one
    /// batch. Reports whether every part reaches the target: its state is still
    /// current after the barrier of the target, or the current state shows
    /// the same part.
    ///
    /// When the floor of the stale view would stay older than the bound and a
    /// part lags, the batch also checks the other leaf states of the cut and
    /// the recent leaves of the view (ADR-113). Their checks only update the
    /// decoded cache, so that they reach the floor that
    /// [`raise_floor`](Self::raise_floor) then sets.
    async fn refresh_leaves(&self) -> Result<bool, StorageError> {
        let lagging: Vec<_> = self.lagging().collect();
        let mut observations: Vec<_> = lagging
            .iter()
            .map(|(observed, _)| observed.clone())
            .collect();
        if let Some(floor) = self.floor.filter(|_| self.catches_up()) {
            observations.extend(self.catch_up_states(floor)?);
        }
        let checks = self
            .cuts
            .nodes
            .check_many_current(
                &observations,
                Requirement::after(self.target.barrier()),
                self.cuts.parallelism,
            )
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

    /// Reports whether the floor of the view would stay older than the bound
    /// and a part lags, so that the call checks a leaf anyway and can bring
    /// the recent leaves of the view to its barrier in the same batch. The
    /// parts of the cut of a view keep the intervals that the search found, so
    /// the checks do not change the answer.
    fn catches_up(&self) -> bool {
        self.target.floor_stays_expired() && self.lagging().next().is_some()
    }

    /// The leaf states that a catch-up checks beside the lagging parts: the
    /// other states of the cut, and the cached state of each recent leaf that
    /// is not in the cut. A state that is already current at the barrier needs
    /// no backend read.
    fn catch_up_states(
        &self,
        floor: &MonotonicFloor,
    ) -> Result<Vec<LeafObservation>, StorageError> {
        let mut states: Vec<_> = self
            .parts
            .iter()
            .filter(|(observed, part)| part.reaches(observed, &self.target))
            .map(|(observed, _)| observed.clone())
            .collect();
        for path in floor.recent_leaves() {
            if self
                .parts
                .iter()
                .any(|(observed, _)| observed.path() == &path)
            {
                continue;
            }
            states.extend(self.cuts.nodes.peek(path)?.filter(Observation::exists));
        }
        Ok(states)
    }

    fn lagging(&self) -> impl Iterator<Item = &(LeafObservation, Part)> {
        self.parts
            .iter()
            .filter(|(observed, part)| !part.reaches(observed, &self.target))
    }
}

#[cfg(test)]
mod tests;
