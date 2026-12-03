//! Exact observations, revisions, and conditional-mutation evidence.
//!
//! Changes to this module require the review in
//! `docs/guides/storage-consistency.md` (E3, E4, E5). Fields and evidence
//! operations use `pub(super)` only for the parent cached-store
//! implementation. Do not widen them to the storage crate or add
//! transformations for typed stores.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use glassdb_backend as backend;
use glassdb_data::ObjectPath;

use super::ObjectKey;
use crate::disk_cache::PersistedEvidence;
use crate::timeline::{CurrentnessBarrier, PartStarts, Requirement, SequencePoint};

/// The cached store's opaque content revision, wrapping the backend revision.
///
/// Higher layers may retain, compare, and pass a revision (and, where recovery
/// requires it, serialize the underlying backend revision), but do not interpret
/// or manufacture one.
/// Keep the backend revision private. Do not add public constructors, `Default`,
/// conversions, or mutable backend access.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Revision(backend::Revision);

impl Revision {
    /// Returns the provider token for durable recovery metadata.
    pub fn serialize(&self) -> &str {
        self.0.token()
    }

    /// Retains the token of an exact backend state.
    ///
    /// The token must come from a backend result or that state's persistent
    /// cache entry. It supplies no currentness evidence by itself.
    pub(super) fn from_backend(revision: backend::Revision) -> Self {
        Self(revision)
    }

    /// Borrows the token for a conditional backend operation.
    pub(super) fn backend(&self) -> &backend::Revision {
        &self.0
    }
}

/// The outcome of a CAS (a conditional create or replace).
#[derive(Debug)]
pub enum CasResult<V> {
    /// The mutation definitively took effect; the receipt retains its precondition
    /// and installed state. This does not establish a transaction commit or
    /// promise that the installed state is still current.
    Applied(CasReceipt<V>),
    /// The precondition failed: the starting revision or cached absence was
    /// obsolete. The exact starting entry has been invalidated.
    Rejected,
}

impl<V> CasResult<V> {
    /// Reports whether the conditional mutation definitively took effect.
    pub fn is_applied(&self) -> bool {
        matches!(self, CasResult::Applied(_))
    }

    /// Returns the successful mutation's receipt, or `None` when the mutation was rejected.
    pub fn into_receipt(self) -> Option<CasReceipt<V>> {
        match self {
            CasResult::Applied(receipt) => Some(receipt),
            CasResult::Rejected => None,
        }
    }
}

/// Proof of one applied CAS.
///
/// Only the storage mutation implementation may construct a receipt, after a
/// definitive backend success. Reads, rejections, plans with no staged changes, and in-doubt
/// results must not be converted into receipts. Round-member participation is
/// separate from this storage proof and belongs to the coordinator.
///
/// The expected revision identifies the precondition; `None` means absence for
/// a conditional create. It must not be paired with the installed body to make
/// an observation. The installed observation retains the exact state written by
/// this mutation, even if a peer replaces it before the reply arrives.
/// Its invocation point is fixed: advancing the installed observation's
/// watermark must never make the precondition qualify for a later barrier.
///
/// State evidence is available only through explicit accessors. Do not add
/// `Deref`, `AsRef`, `From`, payload mapping, or methods that expose a sequence
/// point. A receipt does not establish a currentness barrier after the mutation.
#[derive(Debug, Clone)]
pub struct CasReceipt<V> {
    pub(super) expected_revision: Option<Revision>,
    pub(super) installed: Observation<V>,
    pub(super) invoked: SequencePoint,
}

impl<V> CasReceipt<V> {
    /// Returns the exact state installed by the successful mutation.
    pub fn installed(&self) -> &Observation<V> {
        &self.installed
    }

    /// Consumes the receipt and retains only its installed-state observation.
    pub fn into_installed(self) -> Observation<V> {
        self.installed
    }

    /// Reports whether this mutation confirmed the observation's state at or
    /// after `barrier`. It does not prove continuous currentness since the read.
    pub fn confirms_expected(
        &self,
        observed: &Observation<V>,
        barrier: CurrentnessBarrier,
    ) -> bool {
        barrier.is_reached_by(self.invoked)
            && self.installed.key == observed.key
            && self.expected_revision == observed.revision
    }
}

/// The outcome of checking whether a retained observation is still current.
#[derive(Debug, Clone)]
pub enum ObservationCheck<V> {
    /// The observed state is still current after the required bound; its
    /// watermark has been advanced if a backend round-trip confirmed it.
    Current,
    /// The state changed; here is the current observation.
    Changed(Observation<V>),
}

/// The shared cell of one observed state: its currentness evidence, and what
/// the persistent cache has of it.
///
/// Observations of one state and that state's current cache entry hold clones
/// of the same cell, so a check advances the evidence that every holder sees.
/// An `Arc` held by a caller outlives eviction of the corresponding cache
/// entry. The cell is the only thing that identifies the state across cache
/// entries: when a state that L1 evicted comes back from a retained
/// observation, its new entry gets this cell.
/// Keep the counters private so updates cannot bypass monotonic advancement.
#[derive(Debug, Clone)]
pub(super) struct Evidence(Arc<StateCell>);

#[derive(Debug)]
struct StateCell {
    /// The currentness watermark: the invocation point of the newest
    /// operation that confirmed the state.
    watermark: AtomicU64,
    /// The start of the currentness interval (ADR-097): the completion of the
    /// first operation that observed the state. The state was current at
    /// every point from the start to the watermark. The persistent cache
    /// keeps the start, so it can come from an earlier open of the same
    /// cache. It is unknown for a state that the persistent cache supplied
    /// without one.
    start: AtomicU64,
    /// The carried start of each part of the state (ADR-115). The install
    /// that makes the state the latest state of its path sets them once,
    /// from the state that it replaces, or the persistent cache restores
    /// them. They are not set for a state that replaced no known state.
    parts: OnceLock<PartStarts>,
    /// The newest watermark that the persistent copy of the state has, or
    /// that queued work writes there. It is not evidence. It lets eviction
    /// and shutdown skip a persistent write that would not advance the copy,
    /// which L2 can only find out with disk reads. It is here and not in the
    /// cache entry because it describes the state, and so must survive a
    /// return of the state from a retained observation.
    persisted: AtomicU64,
}

const UNKNOWN_START: u64 = u64::MAX;
// The timeline never allocates point 0.
const NOT_PERSISTED: u64 = 0;

impl Evidence {
    pub(super) fn new(t: SequencePoint) -> Self {
        Evidence(Arc::new(StateCell {
            watermark: AtomicU64::new(t.raw()),
            start: AtomicU64::new(UNKNOWN_START),
            parts: OnceLock::new(),
            persisted: AtomicU64::new(NOT_PERSISTED),
        }))
    }

    /// The evidence of a state that the persistent cache supplied. The load
    /// is not an observation of this open, so it records no completion: the
    /// state keeps the start and the carried starts that earlier
    /// observations gave it, and the persistent cache has a copy of it.
    pub(super) fn from_persisted(persisted: PersistedEvidence) -> Self {
        let PersistedEvidence {
            current_after,
            start,
            parts,
        } = persisted;
        // A state with no stored carried starts can still carry them from the
        // state that it replaces.
        let parts = if parts.len() > 0 {
            OnceLock::from(parts)
        } else {
            OnceLock::new()
        };
        Evidence(Arc::new(StateCell {
            watermark: AtomicU64::new(current_after.raw()),
            start: AtomicU64::new(start.map_or(UNKNOWN_START, SequencePoint::raw)),
            parts,
            persisted: AtomicU64::new(current_after.raw()),
        }))
    }

    /// The evidence of this state that the persistent cache stores with its
    /// body, with watermark `current_after`.
    pub(super) fn to_persisted(&self, current_after: SequencePoint) -> PersistedEvidence {
        PersistedEvidence {
            current_after,
            start: self.start(),
            parts: self.part_starts(),
        }
    }

    pub(super) fn get(&self) -> SequencePoint {
        SequencePoint::from_raw(self.0.watermark.load(Ordering::SeqCst))
    }

    /// Reports whether both handles share currentness updates.
    pub(super) fn is_shared_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Advances the watermark to at least `t`, never regressing it.
    pub(super) fn advance(&self, t: SequencePoint) {
        self.0.watermark.fetch_max(t.raw(), Ordering::SeqCst);
    }

    /// Records that an operation which observed this state completed at
    /// `completed`. Only the earliest completion is the start.
    pub(super) fn observed_by_completion(&self, completed: SequencePoint) {
        self.0.start.fetch_min(completed.raw(), Ordering::SeqCst);
    }

    /// The start of the currentness interval, if an operation of this open
    /// observed the state.
    pub(super) fn start(&self) -> Option<SequencePoint> {
        let start = self.0.start.load(Ordering::SeqCst);
        (start != UNKNOWN_START).then(|| SequencePoint::from_raw(start))
    }

    /// Carries the starts of the parts of this state from `replaced`, the
    /// state that it replaces (ADR-115). `same` gives, for each part slot of
    /// this state, the slot of the part of `replaced` with the same value.
    /// Such a part did not change from the start of `replaced` until this
    /// state, because its value never comes back after it changes. The
    /// starts that the state already has stay.
    ///
    /// The decoded cache weighs an entry with its carried starts, so the
    /// starts of a state that an entry already holds must not change. Only a
    /// cell with no other holder, which is a new state, takes them.
    pub(super) fn carry_parts(&self, replaced: &Self, same: &[Option<usize>]) {
        if same.is_empty() || Arc::strong_count(&self.0) != 1 {
            return;
        }
        self.0.parts.get_or_init(|| {
            PartStarts::from_fn(same.len(), |slot| replaced.part_start(same[slot]?))
        });
    }

    /// The carried starts of the parts of this state.
    pub(super) fn part_starts(&self) -> PartStarts {
        self.0.parts.get().cloned().unwrap_or_default()
    }

    /// The earliest known start of the part in `slot`: its carried start, or
    /// the start of the state.
    pub(super) fn part_start(&self, slot: usize) -> Option<SequencePoint> {
        let carried = self.0.parts.get().and_then(|parts| parts.get(slot));
        match (self.start(), carried) {
            (Some(start), Some(carried)) => Some(start.min(carried)),
            (start, carried) => start.or(carried),
        }
    }

    /// Records that the persistent cache has a copy of this state with
    /// watermark `t`, or that work to write `t` is queued.
    pub(super) fn persisted_at(&self, t: SequencePoint) {
        self.0.persisted.fetch_max(t.raw(), Ordering::SeqCst);
    }

    /// Reports whether the persistent cache has a copy of this state, or
    /// queued work writes one.
    pub(super) fn is_persisted(&self) -> bool {
        self.0.persisted.load(Ordering::SeqCst) != NOT_PERSISTED
    }

    /// The watermark, when the persistent cache has a copy of this state with
    /// an older watermark.
    pub(super) fn unpersisted_watermark(&self) -> Option<SequencePoint> {
        let persisted = self.0.persisted.load(Ordering::SeqCst);
        let watermark = self.0.watermark.load(Ordering::SeqCst);
        (persisted != NOT_PERSISTED && watermark > persisted)
            .then(|| SequencePoint::from_raw(watermark))
    }
}

/// An exact observed state of one object, returned by a successful read or
/// mutation. It carries the decoded value (or absence), the [`Revision`], and a
/// reference to shared currentness evidence. It remains inspectable after the
/// state is evicted or invalidated as the current cache entry.
///
/// Keep the state, revision, path, and evidence together. Do not add public
/// constructors, payload transformations, sequence-point accessors, or
/// conversions to requirements or barriers. The invocation point cannot
/// prove that another operation follows the completed observation.
/// Raw evidence access is restricted to the parent `cached_store` implementation.
/// Other storage modules must use the currentness-check interface.
#[derive(Debug, Clone)]
pub struct Observation<V> {
    pub(super) key: ObjectKey,
    pub(super) value: Option<Arc<V>>,
    pub(super) revision: Option<Revision>,
    pub(super) evidence: Evidence,
}

impl<V> Observation<V> {
    /// The decoded value, or `None` for an observed absence.
    pub fn value(&self) -> Option<&Arc<V>> {
        self.value.as_ref()
    }

    /// Consumes the observation, yielding the decoded value (or `None`).
    pub fn into_value(self) -> Option<Arc<V>> {
        self.value
    }

    /// Reports whether the observed state has a value (is not an absence).
    pub fn exists(&self) -> bool {
        self.value.is_some()
    }

    /// Reports whether the observed state is absent.
    pub fn is_absent(&self) -> bool {
        self.value.is_none()
    }

    /// The observed revision, or `None` for an absence.
    pub fn revision(&self) -> Option<&Revision> {
        self.revision.as_ref()
    }

    /// Reports whether this state has currentness evidence at or after `barrier`.
    pub fn is_current_after(&self, barrier: CurrentnessBarrier) -> bool {
        barrier.is_reached_by(self.evidence.get())
    }

    /// Reports whether the retained evidence satisfies the freshness requirement.
    pub fn satisfies(&self, requirement: Requirement) -> bool {
        requirement.is_satisfied_by(self.evidence.get())
    }

    /// The parsed physical object path this observation refers to.
    pub fn path(&self) -> &ObjectPath {
        self.key.object_path()
    }

    /// Reports whether two observations refer to the same exact state.
    ///
    /// Observations of one state normally share the same evidence cell, so
    /// pointer identity is the fast path. But a cache eviction and reload mint a
    /// fresh evidence cell for the very same committed revision, so two
    /// observations of the same path and revision are still the same state.
    pub fn same_state(&self, other: &Self) -> bool {
        if self.evidence.is_shared_with(&other.evidence) {
            return true;
        }
        match (&self.revision, &other.revision) {
            (Some(mine), Some(theirs)) => self.key == other.key && mine == theirs,
            _ => false,
        }
    }

    pub(super) fn current_after(&self) -> SequencePoint {
        self.evidence.get()
    }
}
