//! The states that the cache keeps for snapshots (ADR-133).
//!
//! A kept state is an ordinary state of its path, which its revision names. So
//! the latest state, an earlier state, and the backend can each supply it, while
//! one of them still has this revision. A kept state that the decoded cache
//! evicts also gets a persistent record of its own, which no newer state of the
//! path replaces.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use futures::future::BoxFuture;

use super::{CachedStore, Codec, ObjectKey, Observation, Requirement, Revision};
use crate::error::StorageError;

/// The revisions that live [`KeptState`]s name.
#[derive(Clone, Default)]
pub(super) struct KeptRevisions(Arc<RwLock<HashMap<ObjectKey, Vec<KeptRevision>>>>);

struct KeptRevision {
    revision: Revision,
    /// The live [`KeptState`]s that name it.
    uses: usize,
    /// Whether the persistent cache got a record of the state.
    has_record: bool,
}

impl KeptRevisions {
    pub(super) fn has(&self, key: &ObjectKey, revision: &Revision) -> bool {
        self.has_record(key, revision).is_some()
    }

    /// Reports whether the persistent cache got a record of the state, or
    /// returns `None` if no [`KeptState`] names it.
    pub(super) fn has_record(&self, key: &ObjectKey, revision: &Revision) -> Option<bool> {
        let kept = self.0.read().unwrap();
        let mut kept = kept.get(key)?.iter();
        let kept = kept.find(|kept| &kept.revision == revision)?;
        Some(kept.has_record)
    }

    pub(super) fn set_has_record(&self, key: &ObjectKey, revision: &Revision, has_record: bool) {
        let mut kept = self.0.write().unwrap();
        let mut kept = kept.get_mut(key).into_iter().flatten();
        if let Some(kept) = kept.find(|kept| &kept.revision == revision) {
            kept.has_record = has_record;
        }
    }

    fn add(&self, key: &ObjectKey, revision: &Revision) {
        let mut kept = self.0.write().unwrap();
        let kept = kept.entry(key.clone()).or_default();
        match kept.iter_mut().find(|kept| &kept.revision == revision) {
            Some(kept) => kept.uses += 1,
            None => kept.push(KeptRevision {
                revision: revision.clone(),
                uses: 1,
                has_record: false,
            }),
        }
    }

    fn remove(&self, key: &ObjectKey, revision: &Revision) {
        let mut kept = self.0.write().unwrap();
        let Some(revisions) = kept.get_mut(key) else {
            return;
        };
        if let Some(kept) = revisions.iter_mut().find(|kept| &kept.revision == revision) {
            kept.uses -= 1;
        }
        revisions.retain(|kept| kept.uses > 0);
        if revisions.is_empty() {
            kept.remove(key);
        }
    }
}

type Load<V> =
    for<'a> fn(&'a KeptState<V>) -> BoxFuture<'a, Result<Option<Observation<V>>, StorageError>>;

/// An exact state of an object that the cache keeps after a newer state
/// replaces it, until this drops. The state shares the budget and the eviction
/// of the cache with all other states, so it can still get lost.
pub struct KeptState<V> {
    store: CachedStore,
    key: ObjectKey,
    revision: Revision,
    load: Load<V>,
}

impl<V: Send + Sync + 'static> KeptState<V> {
    /// Keeps the state of `observed`. Returns `None` for an absence.
    pub(super) fn new<C: Codec<Value = V>>(
        store: &CachedStore,
        observed: &Observation<V>,
    ) -> Option<Self> {
        let revision = observed.revision.clone()?;
        let inner = &store.inner;
        inner.kept.add(&observed.key, &revision);
        // A newer state can have replaced it before this call.
        inner.earlier.add_kept::<C>(observed);
        Some(Self {
            store: store.clone(),
            key: observed.key.clone(),
            revision,
            load: |kept| Box::pin(kept.load_with::<C>()),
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
        // Proof: stable fact (the revision names one state).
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
        let kept = inner.persistent.load_kept::<C>(&self.key, &self.revision);
        if let Some(kept) = kept.await {
            inner.earlier.restore::<C>(&kept);
            return Ok(Some(kept));
        }
        // Proof: stable fact, as above.
        let fetched = store.fetch::<C>(&self.key, Requirement::ANY, None).await?;
        let current = inner
            .latest
            .to_observation::<C>(self.key.clone(), fetched)?;
        Ok(Some(current).filter(|current| self.is_state_of(current)))
    }
}

impl<V> Drop for KeptState<V> {
    fn drop(&mut self) {
        let inner = &self.store.inner;
        inner.kept.remove(&self.key, &self.revision);
        inner.earlier.drop_unused(&self.key);
    }
}
