//! The exact states that snapshots read (ADR-133).
//!
//! A snapshot names a state by its path and its revision. The latest state, an
//! earlier state, the persistent cache, and the backend can each supply it,
//! while one of them still has this revision.

use futures::future::BoxFuture;

use super::{CachedStore, Codec, ObjectKey, Observation, Requirement, Revision};
use crate::error::StorageError;

type Load<V> =
    for<'a> fn(&'a StateRef<V>) -> BoxFuture<'a, Result<Option<Observation<V>>, StorageError>>;

/// The name of an exact state of an object. The state can get lost, as each state
/// in the cache.
pub struct StateRef<V> {
    store: CachedStore,
    key: ObjectKey,
    revision: Revision,
    load: Load<V>,
}

impl<V: Send + Sync + 'static> StateRef<V> {
    /// Names the state of `observed`. Returns `None` for an absence.
    pub(super) fn new<C: Codec<Value = V>>(
        store: &CachedStore,
        observed: &Observation<V>,
    ) -> Option<Self> {
        let revision = observed.revision.clone()?;
        // The use admits the state to the persistent cache.
        let path = observed.key.encoded();
        let state = store.inner.coordinator.state(path);
        store.inner.persistent.record_present_hit(path, &state);
        Some(Self {
            store: store.clone(),
            key: observed.key.clone(),
            revision,
            load: |state| Box::pin(state.load_with::<C>()),
        })
    }

    /// Returns the state, or `None` if it is lost.
    pub async fn load(&self) -> Result<Option<Observation<V>>, StorageError> {
        (self.load)(self).await
    }

    /// Reports whether `observed` is this state.
    pub fn is_state_of(&self, observed: &Observation<V>) -> bool {
        observed.key == self.key && observed.revision.as_ref() == Some(&self.revision)
    }

    async fn load_with<C: Codec<Value = V>>(&self) -> Result<Option<Observation<V>>, StorageError> {
        let (store, inner) = (&self.store, &self.store.inner);
        // A state only moves from the latest to the earlier ones, so this order
        // does not miss it.
        // Proof: stable fact (one state for each revision).
        let latest = store.try_hit::<C>(&self.key, Requirement::ANY)?;
        if let Some(latest) = latest.filter(|latest| self.is_state_of(latest)) {
            inner.metrics.l1_hit();
            return Ok(Some(latest));
        }
        if let Some(earlier) = inner.earlier.state_with::<C>(&self.key, &self.revision)? {
            inner.metrics.l1_hit();
            return Ok(Some(earlier));
        }
        inner.metrics.l1_miss();
        let persisted = inner.persistent.load_state::<C>(&self.key, &self.revision);
        if let Some(restored) = persisted.await {
            inner.earlier.restore::<C>(&restored);
            return Ok(Some(restored));
        }
        // Proof: stable fact, as above.
        let fetched = store.fetch::<C>(&self.key, Requirement::ANY, None).await?;
        let current = inner
            .latest
            .to_observation::<C>(self.key.clone(), fetched)?;
        Ok(Some(current).filter(|current| self.is_state_of(current)))
    }
}
