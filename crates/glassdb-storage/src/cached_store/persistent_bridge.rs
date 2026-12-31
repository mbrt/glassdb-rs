//! Persistent encoded-body cache policy and path-lifetime coordination.

use std::sync::Arc;
use std::time::Duration;

use glassdb_backend as backend;
use glassdb_concurr::rt;

use super::entry::{EvictedState, EvictionSink};
use super::kept::KeptRevisions;
use super::latest::{LatestStates, PresentSeed};
use super::path_lane::{PathCoordinator, PathState};
use super::{Codec, Evidence, ObjectKey, Observation, Revision};
use crate::cache_stats::CacheMetrics;
use crate::disk_cache::{
    EncodedBody, PathChangeOwner, PathChanges, PendingChange, PersistedEvidence, PersistentCache,
};

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Per-path persistent-cache state owned by the path lane.
#[derive(Default)]
pub(super) struct PersistentPath {
    path_changes: PathChanges,
}

/// The optional persistent tier behind the cached-store boundary.
#[derive(Clone)]
pub(super) struct PersistentBridge {
    cache: Option<PersistentCache>,
    /// The path lane of the cached store, for the changes that eviction and
    /// shutdown queue.
    coordinator: PathCoordinator,
    kept: KeptRevisions,
}

impl PersistentBridge {
    pub(super) fn new(
        cache: Option<PersistentCache>,
        coordinator: PathCoordinator,
        kept: KeptRevisions,
    ) -> Self {
        Self {
            cache,
            coordinator,
            kept,
        }
    }

    pub(super) fn metrics(&self) -> Option<Arc<CacheMetrics>> {
        self.cache.as_ref().map(PersistentCache::metrics)
    }

    pub(super) fn is_configured(&self) -> bool {
        self.cache.is_some()
    }

    /// Drains and syncs the persistent tier when one is configured.
    pub(super) async fn shutdown(&self) {
        if let Some(cache) = &self.cache {
            cache.shutdown().await;
        }
    }

    /// Records a present-value hit for the persistent admission filter.
    pub(super) fn record_present_hit(&self, path: &Arc<str>, state: &Arc<PathState>) {
        let Some(cache) = &self.cache else {
            return;
        };
        cache.record_present_hit(path, PathOwner::shared(state));
    }

    /// Queues the newer watermarks of the present states that L1 still has,
    /// as one work item, for a clean shutdown. Each state is a path, its
    /// revision, and its evidence. One work item for all states keeps a large
    /// L1 from exhausting the reservations for optional work.
    pub(super) fn persist_watermarks<'a>(
        &self,
        states: impl IntoIterator<Item = (&'a str, &'a Revision, &'a Evidence)>,
    ) {
        let Some(cache) = &self.cache else {
            return;
        };
        let mut queued = Vec::new();
        let mut advances = Vec::new();
        for (path, revision, evidence) in states {
            let Some(watermark) = evidence.unpersisted_watermark() else {
                continue;
            };
            let path = Arc::<str>::from(path);
            let owner: Arc<dyn PathChangeOwner> = PathOwner::shared(&self.coordinator.state(&path));
            advances.push((
                path,
                owner,
                revision.serialize().as_bytes().to_vec(),
                watermark,
            ));
            queued.push((evidence, watermark));
        }
        if cache.advance_watermarks(advances) {
            for (evidence, watermark) in queued {
                evidence.persisted_at(watermark);
            }
        }
    }

    /// Restores and decodes one usable persistent candidate into L1 knowledge.
    pub(super) async fn load<C: Codec>(
        &self,
        latest: &LatestStates,
        key: &ObjectKey,
        state: &Arc<PathState>,
    ) -> Option<PresentSeed> {
        let cache = self.cache.as_ref()?;
        let owner = PathOwner::shared(state);
        if owner.path_changes().is_pending() {
            return None;
        }
        let encoded = look_up(cache, key.encoded().clone()).await?;
        self.decode_candidate::<C>(latest, key, cache, owner, encoded)
    }

    /// Queues an evicted state that a snapshot uses as a record of its own,
    /// unless L2 got one. A newer state of the path does not replace this
    /// record.
    fn store_kept(&self, cache: &PersistentCache, state: &EvictedState<'_>) {
        let (key, revision, evidence) = (state.key(), state.revision(), state.evidence());
        if self.kept.has_record(key, revision) != Some(false) {
            return;
        }
        let Some(body) = state.body() else {
            return;
        };
        let path = kept_path(key, revision);
        let owner = PathOwner::shared(&self.coordinator.state(&path));
        let encoded = EncodedBody {
            revision: revision.serialize().as_bytes().to_vec(),
            body,
            evidence: evidence.to_persisted(evidence.get()),
        };
        if cache.store(path, owner, encoded) {
            self.kept.set_has_record(key, revision, true);
        }
    }

    /// Returns the state of `key` with `revision`, if L2 has a record of its own
    /// for it.
    pub(super) async fn load_kept<C: Codec>(
        &self,
        key: &ObjectKey,
        revision: &Revision,
    ) -> Option<Observation<C::Value>> {
        let cache = self.cache.as_ref()?;
        let path = kept_path(key, revision);
        let Some(encoded) = look_up(cache, path.clone()).await else {
            // L2 can evict it, and the state can come back from the backend.
            self.kept.set_has_record(key, revision, false);
            return None;
        };
        // The record stays while reads use it.
        self.record_present_hit(&path, &self.coordinator.state(&path));
        match C::decode(key.object_path(), &encoded.body) {
            Ok(value) => Some(Observation {
                key: key.clone(),
                value: Some(Arc::new(value)),
                revision: Some(revision.clone()),
                evidence: Evidence::from_persisted(encoded.evidence),
            }),
            Err(error) => {
                tracing::warn!(%path, %error, "undecodable persistent-cache body");
                None
            }
        }
    }

    /// Starts a path-changing L2 transition before its corresponding L1 change.
    pub(super) fn begin_change(&self, path: &str, state: &Arc<PathState>) -> PersistentChange {
        let active = self.cache.as_ref().and_then(|cache| {
            cache
                .begin_change(path, PathOwner::shared(state))
                .map(|change| ActiveChange {
                    cache: cache.clone(),
                    change,
                })
        });
        PersistentChange { active }
    }

    fn decode_candidate<C: Codec>(
        &self,
        latest: &LatestStates,
        key: &ObjectKey,
        cache: &PersistentCache,
        owner: Arc<PathOwner>,
        encoded: EncodedBody,
    ) -> Option<PresentSeed> {
        let token = match String::from_utf8(encoded.revision) {
            Ok(token) => token,
            Err(error) => {
                tracing::warn!(path = %key.as_str(), %error, "discarding invalid persistent-cache revision");
                cache.reject_corrupt_candidate(key.encoded().clone(), owner);
                return None;
            }
        };
        let decoded = match C::decode(key.object_path(), &encoded.body) {
            Ok(decoded) => decoded,
            Err(error) => {
                tracing::warn!(path = %key.as_str(), %error, "discarding undecodable persistent-cache body");
                cache.reject_corrupt_candidate(key.encoded().clone(), owner);
                return None;
            }
        };
        let size = C::size(&decoded);
        let value = Arc::new(decoded);
        let revision = Revision::from_backend(backend::Revision::new(token));
        let seed = latest.install_persistent::<C>(key, value, size, revision, encoded.evidence);
        cache.record_present_hit(key.encoded(), owner);
        Some(seed)
    }
}

/// A state that leaves L1 keeps its newest watermark in L2 (ADR-097), and a
/// state that L2 has no copy of goes there when reads use its path. A state
/// that a snapshot uses also gets a record of its own (ADR-133).
impl EvictionSink for PersistentBridge {
    /// Queues the watermark of an evicted state for its persistent copy, when
    /// the watermark is newer than the one that the copy has. The persistent
    /// cache writes it only if its current record of the path is this
    /// revision. When L2 has no copy of the state, it queues the state itself.
    fn evicted(&self, state: &EvictedState<'_>) {
        let Some(cache) = &self.cache else {
            return;
        };
        self.store_kept(cache, state);
        let (revision, evidence) = (state.revision(), state.evidence());
        let path = state.key().encoded().clone();
        if !evidence.is_persisted() {
            if !cache.wants(&path) {
                return;
            }
            let Some(body) = state.body() else {
                return;
            };
            let owner = PathOwner::shared(&self.coordinator.state(&path));
            let watermark = evidence.get();
            let encoded = EncodedBody {
                revision: revision.serialize().as_bytes().to_vec(),
                body,
                evidence: evidence.to_persisted(watermark),
            };
            if cache.store(path, owner, encoded) {
                evidence.persisted_at(watermark);
            }
            return;
        }
        let Some(watermark) = evidence.unpersisted_watermark() else {
            return;
        };
        let owner = PathOwner::shared(&self.coordinator.state(&path));
        if cache.advance_watermark(
            path,
            owner,
            revision.serialize().as_bytes().to_vec(),
            watermark,
        ) {
            evidence.persisted_at(watermark);
        }
    }

    fn evicted_earlier(&self, state: &EvictedState<'_>) {
        if let Some(cache) = &self.cache {
            self.store_kept(cache, state);
        }
    }
}

/// Returns the name of the persistent record of one state of `key`. The record of
/// the path itself holds the latest state.
fn kept_path(key: &ObjectKey, revision: &Revision) -> Arc<str> {
    Arc::from(format!("{}@{}", key.as_str(), revision.serialize()))
}

async fn look_up(cache: &PersistentCache, path: Arc<str>) -> Option<EncodedBody> {
    match rt::timeout(LOOKUP_TIMEOUT, cache.lookup(path)).await {
        Ok(encoded) => encoded,
        Err(_) => {
            cache.note_slow_lookup();
            None
        }
    }
}

struct PathOwner {
    state: Arc<PathState>,
}

impl PathOwner {
    fn shared(state: &Arc<PathState>) -> Arc<Self> {
        Arc::new(Self {
            state: state.clone(),
        })
    }
}

impl PathChangeOwner for PathOwner {
    fn path_changes(&self) -> &PathChanges {
        &self.state.persistent().path_changes
    }
}

struct ActiveChange {
    cache: PersistentCache,
    change: PendingChange,
}

/// An L2 path change started before its path-changing L1 transition.
#[must_use]
pub(super) struct PersistentChange {
    active: Option<ActiveChange>,
}

impl PersistentChange {
    /// Publishes a backend-read body as the result of this path change.
    /// Returns whether the body was queued for the persistent cache.
    pub(super) fn replace(
        mut self,
        path: Arc<str>,
        revision: &Revision,
        body: Vec<u8>,
        evidence: PersistedEvidence,
    ) -> bool {
        let Some(active) = self.active.take() else {
            return false;
        };
        let encoded = EncodedBody {
            revision: revision.serialize().as_bytes().to_vec(),
            body,
            evidence,
        };
        active.cache.replace(path, encoded, active.change)
    }

    /// Clears every persistent candidate for the changed path.
    pub(super) fn invalidate(mut self, path: Arc<str>) {
        let Some(active) = self.active.take() else {
            return;
        };
        active.cache.invalidate(path, active.change);
    }
}
