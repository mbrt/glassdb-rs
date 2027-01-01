//! The entries of the shared decoded cache: the latest state of a path, and
//! its earlier states (ADR-103).

use std::any::Any;
use std::cmp::Ordering;
use std::ops::ControlFlow;
use std::sync::Arc;

use glassdb_data::ObjectPath;

use crate::cache::{Cache, EvictedVersion, EvictionHook, Weighable};
use crate::error::StorageError;

use super::{Codec, Evidence, ObjectKey, Revision};

pub(super) type ErasedValue = Arc<dyn Any + Send + Sync>;

/// Encodes a cached value into its object body, with the codec of its path.
pub(super) type Encoder = fn(&ObjectPath, &ErasedValue) -> Option<Vec<u8>>;

/// Returns the [`Encoder`] of `C`.
pub(super) fn encoder<C: Codec>() -> Encoder {
    |path, value| C::encode(path, value.downcast_ref::<C::Value>()?).ok()
}

/// Receives each latest present state that the decoded cache evicts for capacity,
/// so that the persistent cache can keep its newest watermark (ADR-097), or
/// the state itself when it has no copy of it (ADR-116).
pub(super) trait EvictionSink: Send + Sync {
    fn evicted(&self, state: &EvictedState<'_>);

    /// Receives an earlier state that was read after its replacement.
    fn evicted_earlier(&self, state: &EvictedState<'_>);
}

/// A present state that the decoded cache evicted for capacity.
pub(super) struct EvictedState<'a> {
    key: &'a ObjectKey,
    value: &'a ErasedValue,
    revision: &'a Revision,
    evidence: &'a Evidence,
    encode: Encoder,
}

impl EvictedState<'_> {
    pub(super) fn key(&self) -> &ObjectKey {
        self.key
    }

    pub(super) fn revision(&self) -> &Revision {
        self.revision
    }

    pub(super) fn evidence(&self) -> &Evidence {
        self.evidence
    }

    /// Encodes the state with the codec that installed it.
    pub(super) fn body(&self) -> Option<Vec<u8>> {
        (self.encode)(self.key.object_path(), self.value)
    }
}

/// A known state of a path: either a present decoded value or a confirmed
/// absence. A missing object has no entry at all. The earlier states of a path
/// are present ones. Their evidence keeps growing: a CAS of this instance
/// advances the watermark of the state that it replaces.
#[derive(Clone)]
pub(super) enum CachedState {
    Present {
        value: ErasedValue,
        size: usize,
        revision: Revision,
        evidence: Evidence,
        encode: Encoder,
    },
    Absent {
        evidence: Evidence,
    },
}

impl Weighable for CachedState {
    fn size(&self) -> usize {
        // A present state weighs its decoded size plus the revision token and
        // its carried starts; an absent state costs a small fixed bookkeeping
        // amount.
        const OVERHEAD: usize = std::mem::size_of::<CachedState>();
        match self {
            CachedState::Present {
                size,
                revision,
                evidence,
                ..
            } => size + revision.serialize().len() + part_bytes(evidence) + OVERHEAD,
            CachedState::Absent { .. } => OVERHEAD,
        }
    }
}

/// The bytes that the carried starts of a state take (ADR-115).
fn part_bytes(evidence: &Evidence) -> usize {
    evidence.part_starts().len() * std::mem::size_of::<u64>()
}

/// The shared decoded cache: the latest state and the earlier states of each
/// path, each as an entry of its own, in one budget and one eviction order.
///
/// A lookup takes the path of an object, so that a hit formats no backend
/// name. A change takes its key, which the cache keeps.
#[derive(Clone)]
pub(super) struct DecodedCache(Arc<Cache<ObjectKey, CachedState>>);

impl DecodedCache {
    /// Creates the decoded cache. When `sink` is set, the cache passes to it
    /// the present states that it evicts for capacity, except for the earlier
    /// ones that nothing read.
    pub(super) fn new(max_size: usize, sink: Option<Arc<dyn EvictionSink>>) -> Self {
        let cache = match sink {
            Some(sink) => {
                let hook: EvictionHook<ObjectKey, CachedState> =
                    Box::new(move |version, key, state| {
                        let CachedState::Present {
                            value,
                            revision,
                            evidence,
                            encode,
                            ..
                        } = state
                        else {
                            return;
                        };
                        let state = EvictedState {
                            key,
                            value: &value,
                            revision: &revision,
                            evidence: &evidence,
                            encode,
                        };
                        match version {
                            EvictedVersion::Latest => sink.evicted(&state),
                            EvictedVersion::Earlier { was_read: true } => {
                                sink.evicted_earlier(&state)
                            }
                            EvictedVersion::Earlier { was_read: false } => {}
                        }
                    });
                Cache::with_eviction(max_size, hook)
            }
            None => Cache::new(max_size),
        };
        Self(Arc::new(cache))
    }

    /// Returns the latest state of `path`, and marks it as used.
    pub(super) fn latest(&self, path: &ObjectPath) -> Option<CachedState> {
        self.0.get(path)
    }

    /// Calls `f` for the earlier states of `path`, the newest first, until it
    /// breaks. A result marks the state as used.
    pub(super) fn find_earlier<R>(
        &self,
        path: &ObjectPath,
        f: impl FnMut(&CachedState) -> ControlFlow<Option<R>>,
    ) -> Option<R> {
        self.0.find_earlier(path, f)
    }

    /// Adds an earlier state of `path`. `compare` orders another state against
    /// it, and an equal one means that the cache has it already.
    pub(super) fn add_earlier(
        &self,
        path: &ObjectKey,
        state: CachedState,
        compare: impl Fn(&CachedState) -> Ordering,
    ) {
        self.0.add_earlier(path.clone(), state, compare);
    }

    /// Updates the latest state of `path` in one step. The closure returns the
    /// new state, the old one if it becomes an earlier state, and an auxiliary
    /// result.
    pub(super) fn update<R>(
        &self,
        path: &ObjectKey,
        f: impl FnOnce(Option<CachedState>) -> (Option<CachedState>, Option<CachedState>, R),
    ) -> R {
        self.0.update_with_result(path, |old| {
            let (new, replaced, result) = f(old);
            let replaced = replaced.filter(|state| matches!(state, CachedState::Present { .. }));
            (new, replaced, result)
        })
    }

    /// Returns a copy of the latest state of every path. Each shard is copied
    /// under its own lock, so the result is not one atomic snapshot.
    pub(super) fn latest_states(&self) -> Vec<(ObjectKey, CachedState)> {
        self.0.entries()
    }
}

/// Downcasts a type-erased cached value to the codec's decoded type. A mismatch
/// means a path was used through the wrong typed store, which is an internal
/// error.
pub(super) fn downcast<C: Codec>(
    path: &ObjectPath,
    value: ErasedValue,
) -> Result<Arc<C::Value>, StorageError> {
    value.downcast::<C::Value>().map_err(|_| {
        StorageError::other(format!(
            "cached object at {path} has a different decoded type than {}",
            C::name()
        ))
    })
}
