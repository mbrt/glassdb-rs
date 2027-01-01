//! Best-effort persistent encoded-body disk cache (ADR-045, ADR-048).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use glassdb_concurr::rt;
use glassdb_data::DatabaseId;
use tokio::sync::oneshot;

use crate::cache_stats::CacheMetrics;
use crate::timeline::{PartStarts, SequencePoint};

mod admission;
mod change;
mod dirty;
mod disk;
mod file_media;
mod format;
mod media;
#[cfg(all(feature = "sim", sim))]
pub(crate) mod sim_harness;
#[cfg(any(test, feature = "sim"))]
pub(crate) mod sim_media;
mod worker;

pub(crate) use change::{PathChangeOwner, PathChanges, PendingChange};
use file_media::FileMedia;
use format::{CacheGeometry, PRODUCTION_GEOMETRY};
use media::CacheMedia;
use worker::{CacheInner, WatermarkAdvance, Work};

const CACHE_FILE: &str = "l2.cache";

/// Configuration for the optional persistent encoded-body cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistentCacheConfig {
    /// Directory containing the cache's `l2.cache` file.
    pub directory: PathBuf,
    /// Maximum file size, rounded down to the cache block size. Production
    /// caches require at least 131 MiB; 512 MiB or more is recommended.
    pub capacity_bytes: u64,
    /// Time limit for the whole open, including the wait for the file lock.
    ///
    /// While another owner holds the lock, the open retries. When the limit
    /// passes, the cache is disabled. A live owner of the same directory
    /// therefore delays the open by the full limit.
    pub open_timeout: Duration,
    /// Time limit for a shutdown. When the limit passes, the cache is
    /// disabled and the worker is aborted without a clean-shutdown record.
    pub shutdown_timeout: Duration,
}

impl PersistentCacheConfig {
    /// Default value for [`Self::open_timeout`].
    pub const DEFAULT_OPEN_TIMEOUT: Duration = Duration::from_secs(20);
    /// Default value for [`Self::shutdown_timeout`].
    pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(20);
}

/// Opaque media selection for a persistent cache.
///
/// Callers normally omit this value to use native file media. Simulation media
/// constructs a handle carrying its compact cache geometry.
#[derive(Clone)]
pub struct PersistentCacheMedia {
    media: Arc<dyn CacheMedia>,
    geometry: CacheGeometry,
}

#[derive(Clone)]
pub struct PersistentCache {
    inner: Option<Arc<CacheInner>>,
    metrics: Arc<CacheMetrics>,
}

/// Result of opening a persistent cache.
pub struct OpenedPersistentCache {
    /// The opened cache, possibly disabled when initialization failed.
    pub cache: PersistentCache,
    /// The greatest sequence point recovered while opening the cache. The
    /// database timeline must start after this point before using `cache`.
    pub last_sequence_point: Option<SequencePoint>,
}

/// The currentness evidence that the persistent cache keeps for one state.
pub(crate) struct PersistedEvidence {
    pub(crate) current_after: SequencePoint,
    /// The start of the state's currentness interval, when this or an earlier
    /// open observed it.
    pub(crate) start: Option<SequencePoint>,
    /// The carried starts of the parts of the state (ADR-115).
    pub(crate) parts: PartStarts,
}

/// One state as the persistent cache keeps it.
pub(crate) struct EncodedBody {
    pub(crate) revision: Vec<u8>,
    pub(crate) body: Vec<u8>,
    pub(crate) evidence: PersistedEvidence,
}

impl EncodedBody {
    /// The record bytes that the state takes in `format`, if it fits a record.
    fn record_bytes(&self, format: &format::CacheFormat) -> Option<u64> {
        format
            .record_bytes(
                self.revision.len(),
                self.body.len(),
                self.evidence.parts.len(),
            )
            .filter(|size| *size <= format.maximum_record_bytes())
    }
}

impl PersistentCache {
    /// Opens a best-effort persistent cache and reports the sequence point
    /// recovered during initialization without blocking the async runtime.
    ///
    /// Initialization failures disable the returned cache and are reported
    /// through tracing and cache statistics.
    pub async fn open(
        config: PersistentCacheConfig,
        database_name: &str,
        database_id: DatabaseId,
        media: Option<PersistentCacheMedia>,
    ) -> OpenedPersistentCache {
        let media = media.unwrap_or_else(|| PersistentCacheMedia {
            media: Arc::new(FileMedia),
            geometry: PRODUCTION_GEOMETRY,
        });
        Self::open_on_media(
            config,
            database_name,
            database_id,
            media.geometry,
            media.media,
        )
        .await
    }

    // Fixture: opens a cache with a small geometry.
    #[cfg(test)]
    pub(crate) async fn open_with_test_geometry(
        config: PersistentCacheConfig,
        database_name: &str,
        database_id: DatabaseId,
    ) -> OpenedPersistentCache {
        Self::open_with_geometry(
            config,
            database_name,
            database_id,
            format::COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            Arc::new(FileMedia),
        )
        .await
    }

    // Fixture: opens a cache on simulated media.
    #[cfg(test)]
    pub(crate) async fn open_with_sim_media(
        config: PersistentCacheConfig,
        database_name: &str,
        database_id: DatabaseId,
        media: sim_media::SimMedia,
    ) -> OpenedPersistentCache {
        Self::open_with_geometry(
            config,
            database_name,
            database_id,
            format::COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            Arc::new(media),
        )
        .await
    }

    /// Reports whether the cache opened and did not start its shutdown.
    #[cfg(all(feature = "sim", sim))]
    pub(crate) fn is_enabled(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.shared.is_open())
    }

    pub(crate) fn metrics(&self) -> Arc<CacheMetrics> {
        self.metrics.clone()
    }

    pub(crate) async fn lookup(&self, path: Arc<str>) -> Option<EncodedBody> {
        self.look_up(path, None).await
    }

    /// Returns the record of `path` with `revision`, also after a newer record
    /// superseded it.
    pub(crate) async fn lookup_state(
        &self,
        path: Arc<str>,
        revision: Vec<u8>,
    ) -> Option<EncodedBody> {
        self.look_up(path, Some(revision)).await
    }

    async fn look_up(&self, path: Arc<str>, revision: Option<Vec<u8>>) -> Option<EncodedBody> {
        let inner = self.inner.as_ref()?;
        if u32::try_from(path.len()).is_err() || inner.shared.stalled.load(Ordering::Acquire) {
            self.metrics.l2_miss();
            return None;
        }
        let (completion, result) = oneshot::channel();
        inner
            .enqueue_optional(move |optional| Work::Lookup {
                path,
                revision,
                completion,
                optional,
            })
            .then_some(())?;
        result.await.unwrap_or_else(|_| {
            inner
                .shared
                .report_error("persistent-cache worker stopped during lookup");
            None
        })
    }

    /// Starts a change of `path`, before its L1 change becomes visible. When
    /// too many changes are pending, it marks the bucket of the path dirty
    /// and returns `None`.
    pub(crate) fn begin_change(
        &self,
        path: &str,
        owner: Arc<dyn PathChangeOwner>,
    ) -> Option<PendingChange> {
        let inner = self.inner.as_ref()?;
        if !inner.shared.is_open() {
            return None;
        }
        match inner.shared.change_limit.begin(owner.clone()) {
            Some(change) => Some(change),
            None => {
                // Queued work of the path must not write into the bucket after
                // the mark. The supersede comes first: work that checks the
                // path before it also started before the mark, so its write
                // does not mark the bucket clean.
                owner.path_changes().supersede();
                if u32::try_from(path.len()).is_ok() {
                    inner.shared.disk.mark_path_dirty(path);
                }
                inner
                    .shared
                    .report_error("persistent-cache pending-change capacity exhausted");
                None
            }
        }
    }

    /// Reports a lookup that timed out. Lookups miss at once until the worker
    /// finishes its current media call.
    pub(crate) fn note_slow_lookup(&self) {
        if let Some(inner) = &self.inner {
            inner.shared.stalled.store(true, Ordering::Release);
            inner
                .shared
                .report_error("persistent-cache lookup timed out");
        }
    }

    pub(crate) fn reject_corrupt_candidate(&self, path: Arc<str>, owner: Arc<dyn PathChangeOwner>) {
        self.metrics.l2_error();
        if let Some(change) = self.begin_change(&path, owner) {
            self.invalidate(path, change);
        }
    }

    /// Queues `encoded` as the record of `path`, at the end of `change`.
    /// Returns whether it was queued: otherwise the change clears the path.
    pub(crate) fn replace(
        &self,
        path: Arc<str>,
        encoded: EncodedBody,
        change: PendingChange,
    ) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        if u32::try_from(path.len()).is_err() {
            self.invalidate(path, change);
            return false;
        }
        let Some(size) = encoded.record_bytes(&inner.shared.disk.format) else {
            self.invalidate(path, change);
            return false;
        };
        let Some(payload) = inner.shared.admission.reserve_payload(size) else {
            self.invalidate(path, change);
            return false;
        };
        inner.enqueue_required(Work::Replace {
            path,
            encoded,
            change,
            payload,
        });
        true
    }

    pub(crate) fn invalidate(&self, path: Arc<str>, change: PendingChange) {
        let Some(inner) = &self.inner else {
            return;
        };
        if u32::try_from(path.len()).is_err() {
            return;
        }
        inner.enqueue_required(Work::Invalidate { path, change });
    }

    pub(crate) fn record_present_hit(&self, path: &Arc<str>, owner: Arc<dyn PathChangeOwner>) {
        let Some(inner) = &self.inner else {
            return;
        };
        let path_changes = owner.path_changes();
        if path_changes.is_pending() || u32::try_from(path.len()).is_err() {
            return;
        }
        let fingerprint = inner.shared.disk.path_fingerprint(path);
        if !inner.shared.admission.observe_hit(fingerprint) {
            return;
        }
        let (latest, pending) = path_changes.snapshot();
        if pending {
            return;
        }
        let Some(promotion) = inner.shared.admission.reserve_promotion(path) else {
            return;
        };
        let _ = inner.enqueue_optional(move |optional| Work::Promote {
            owner,
            latest,
            optional,
            promotion,
        });
    }

    /// Queues a newer watermark for the persistent copy of one state, given by
    /// its path and revision. The worker writes it only into the index slot of
    /// that exact record, and only when the latest path change at this call
    /// has ended and no later one started. Returns whether the work was
    /// queued; full queues drop it.
    pub(crate) fn advance_watermark(
        &self,
        path: Arc<str>,
        owner: Arc<dyn PathChangeOwner>,
        revision: Vec<u8>,
        current_after: SequencePoint,
    ) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        if u32::try_from(path.len()).is_err() {
            return false;
        }
        // A change that is pending now either has its work ahead of this one,
        // and ends before the worker takes it, or the worker skips this work.
        let (latest, _) = owner.path_changes().snapshot();
        inner.enqueue_optional(move |optional| Work::Advance {
            path,
            owner,
            latest,
            revision,
            current_after,
            optional,
        })
    }

    /// Reports whether an evicted state of `path` is worth a new record: reads
    /// hit the path (ADR-116).
    pub(crate) fn wants(&self, path: &str) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        u32::try_from(path.len()).is_ok()
            && inner
                .shared
                .admission
                .was_hit(inner.shared.disk.path_fingerprint(path))
    }

    /// Queues `encoded` as the record of `path`, when no change of the path is
    /// pending. The worker writes it only when no change of the path started
    /// since this call. Returns whether the work was queued.
    ///
    /// The caller makes sure that `encoded` is the latest knowledge of `path`
    /// at this call, and that the persistent cache has no copy of it. This
    /// call cannot see a change that ended before it.
    pub(crate) fn store(
        &self,
        path: Arc<str>,
        owner: Arc<dyn PathChangeOwner>,
        encoded: EncodedBody,
    ) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        if u32::try_from(path.len()).is_err() {
            return false;
        }
        let (latest, pending) = owner.path_changes().snapshot();
        if pending {
            return self.store_earlier(path, encoded);
        }
        let Some(size) = encoded.record_bytes(&inner.shared.disk.format) else {
            return false;
        };
        let Some(payload) = inner.shared.admission.reserve_payload(size) else {
            return false;
        };
        inner.enqueue_optional(move |optional| Work::Store {
            path,
            owner,
            latest,
            encoded,
            optional,
            payload,
        })
    }

    /// Queues `encoded` as a superseded record of `path`. Only a lookup of its
    /// revision finds it. Returns whether the work was queued.
    pub(crate) fn store_earlier(&self, path: Arc<str>, encoded: EncodedBody) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        if u32::try_from(path.len()).is_err() {
            return false;
        }
        let Some(size) = encoded.record_bytes(&inner.shared.disk.format) else {
            return false;
        };
        let Some(payload) = inner.shared.admission.reserve_payload(size) else {
            return false;
        };
        inner.enqueue_optional(move |optional| Work::StoreEarlier {
            path,
            encoded,
            optional,
            payload,
        })
    }

    /// Queues the newer watermarks of a clean shutdown as one work item, under
    /// the same rules as [`Self::advance_watermark`]. Returns whether it was
    /// queued.
    pub(crate) fn advance_watermarks(
        &self,
        advances: impl IntoIterator<Item = (Arc<str>, Arc<dyn PathChangeOwner>, Vec<u8>, SequencePoint)>,
    ) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        let advances = advances
            .into_iter()
            .filter(|(path, ..)| u32::try_from(path.len()).is_ok())
            .map(|(path, owner, revision, current_after)| {
                let (latest, _) = owner.path_changes().snapshot();
                WatermarkAdvance {
                    path,
                    owner,
                    latest,
                    revision,
                    current_after,
                }
            })
            .collect::<Vec<_>>();
        if advances.is_empty() {
            return true;
        }
        inner.enqueue_unreserved(Work::AdvanceBatch(advances))
    }

    pub(crate) async fn shutdown(&self) {
        let Some(inner) = &self.inner else {
            return;
        };
        if rt::timeout(inner.shutdown_timeout, inner.shutdown())
            .await
            .is_err()
        {
            self.metrics.l2_error();
            inner.abort_worker();
            tracing::warn!("persistent cache shutdown timed out; aborting its worker");
        }
    }

    async fn open_on_media(
        config: PersistentCacheConfig,
        database_name: &str,
        database_id: DatabaseId,
        geometry: CacheGeometry,
        media: Arc<dyn CacheMedia>,
    ) -> OpenedPersistentCache {
        let metrics = Arc::new(CacheMetrics::new());
        let fallback_metrics = metrics.clone();
        let open_timeout = config.open_timeout;
        let (completion, result) = oneshot::channel();
        let worker = Self::spawn_worker(
            config,
            database_name.to_owned(),
            database_id,
            geometry,
            metrics,
            media,
            completion,
        );

        match rt::timeout(open_timeout, result).await {
            Ok(Ok(opened)) => Self::attach_worker(opened, worker),
            Ok(Err(_)) => {
                worker.abort();
                fallback_metrics.l2_error();
                tracing::warn!("persistent-cache worker stopped during initialization");
                Self::disabled_open(fallback_metrics)
            }
            Err(_) => {
                worker.abort();
                fallback_metrics.l2_error();
                tracing::warn!("persistent-cache initialization timed out");
                Self::disabled_open(fallback_metrics)
            }
        }
    }

    // Fixture: the shared constructor of the test fixtures above.
    #[cfg(test)]
    async fn open_with_geometry(
        config: PersistentCacheConfig,
        database_name: &str,
        database_id: DatabaseId,
        geometry: CacheGeometry,
        metrics: Arc<CacheMetrics>,
        media: Arc<dyn CacheMedia>,
    ) -> OpenedPersistentCache {
        let fallback_metrics = metrics.clone();
        let (completion, result) = oneshot::channel();
        let worker = Self::spawn_worker(
            config,
            database_name.to_owned(),
            database_id,
            geometry,
            metrics,
            media,
            completion,
        );
        match result.await {
            Ok(opened) => Self::attach_worker(opened, worker),
            Err(_) => {
                worker.abort();
                fallback_metrics.l2_error();
                tracing::warn!("persistent-cache worker stopped during initialization");
                Self::disabled_open(fallback_metrics)
            }
        }
    }

    fn disabled(metrics: Arc<CacheMetrics>) -> Self {
        Self {
            inner: None,
            metrics,
        }
    }

    fn disabled_open(metrics: Arc<CacheMetrics>) -> OpenedPersistentCache {
        OpenedPersistentCache {
            cache: Self::disabled(metrics),
            last_sequence_point: None,
        }
    }
}

#[cfg(test)]
mod tests;
