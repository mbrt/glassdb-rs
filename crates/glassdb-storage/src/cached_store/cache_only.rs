//! The states that only the cache has (ADR-133).
//!
//! No backend object holds such a state, so it never changes, and it has no
//! revision and no evidence. It shares the budget and the eviction of the
//! decoded cache with the other states, and the persistent cache keeps it after
//! an eviction. If both lost it, it is gone.

use std::marker::PhantomData;
use std::sync::Arc;

use super::entry::{CacheOnlyState, DecodedCache, encoder};
use super::persistent_bridge::PersistentBridge;
use super::{Codec, ObjectKey};
use crate::cache_stats::CacheMetrics;

/// The states of the cache tiers that no backend object holds.
#[derive(Clone)]
pub(super) struct CacheOnlyStates {
    cache: DecodedCache,
    persistent: PersistentBridge,
    metrics: Arc<CacheMetrics>,
}

/// A state that only the cache has. The state leaves the decoded cache when
/// this drops. The persistent cache overwrites its copy later, like any record
/// that no read uses.
pub(crate) struct CacheOnly<C: Codec> {
    states: CacheOnlyStates,
    key: ObjectKey,
    codec: PhantomData<fn() -> C>,
}

impl CacheOnlyStates {
    pub(super) fn new(
        cache: DecodedCache,
        persistent: PersistentBridge,
        metrics: Arc<CacheMetrics>,
    ) -> Self {
        Self {
            cache,
            persistent,
            metrics,
        }
    }

    /// Puts `value` in the cache as the state of `key`.
    pub(super) fn insert<C: Codec>(&self, key: ObjectKey, value: C::Value) -> CacheOnly<C> {
        self.set::<C>(&key, Arc::new(value), false);
        CacheOnly {
            states: self.clone(),
            key,
            codec: PhantomData,
        }
    }

    fn set<C: Codec>(&self, key: &ObjectKey, value: Arc<C::Value>, is_persisted: bool) {
        let state = CacheOnlyState {
            size: C::size(&value),
            value,
            encode: encoder::<C>(),
            is_persisted,
        };
        self.cache.set_cache_only(key, state);
    }
}

impl<C: Codec> CacheOnly<C> {
    /// Returns the state, or `None` if the cache lost it.
    pub(crate) async fn load(&self) -> Option<Arc<C::Value>> {
        let states = &self.states;
        if let Some(state) = states.cache.cache_only(self.key.object_path()) {
            states.metrics.l1_hit();
            states.persistent.record_cache_only_hit(&self.key);
            return state.value.downcast().ok();
        }
        states.metrics.l1_miss();
        let value = Arc::new(states.persistent.load_cache_only::<C>(&self.key).await?);
        states.set::<C>(&self.key, value.clone(), true);
        Some(value)
    }
}

impl<C: Codec> Drop for CacheOnly<C> {
    fn drop(&mut self) {
        self.states.cache.delete_cache_only(self.key.object_path());
    }
}
