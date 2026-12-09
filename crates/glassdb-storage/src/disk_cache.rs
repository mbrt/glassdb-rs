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
        let inner = self.inner.as_ref()?;
        if u32::try_from(path.len()).is_err() || inner.shared.stalled.load(Ordering::Acquire) {
            self.metrics.l2_miss();
            return None;
        }
        let (completion, result) = oneshot::channel();
        inner
            .enqueue_optional(move |optional| Work::Lookup {
                path,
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

    /// Reports whether the persistent cache would store a new record of
    /// `path`: reads hit the path (ADR-116). A caller uses it to skip the
    /// encoding of a record that [`Self::store`] refuses.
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

    /// Queues `encoded` as the record of `path`, when [`Self::wants`] the path
    /// and no change of it is pending. The worker writes it only when no
    /// change of the path started since this call. Returns whether the work
    /// was queued.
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
        if !self.wants(&path) {
            return false;
        }
        let (latest, pending) = owner.path_changes().snapshot();
        if pending {
            return false;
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
mod tests {
    use std::io;
    use std::path::Path;
    use std::sync::atomic::AtomicBool;

    use super::disk::{Slot, open_disk};
    use super::format::{COMPACT_GEOMETRY, CacheFormat};
    use super::media::CacheFile;
    use super::sim_media::{MediaFaultProfile, SimMedia};
    use super::*;
    use tempfile::TempDir;

    const TEST_CAPACITY: u64 = 2 * 1024 * 1024;
    // Tests that reopen the directory must not depend on disk speed: a timed-out
    // shutdown drops the clean-shutdown record and keeps the lock until the
    // blocked I/O returns.
    const TEST_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);
    // The corruption tests damage the first body byte of this record.
    const DAMAGED_REVISION: &[u8] = b"r1";
    const DAMAGED_BODY: &[u8] = b"body";

    fn body_offset(slot: &Slot) -> u64 {
        slot.record_offset + CacheFormat::record_prefix_bytes(DAMAGED_REVISION.len()) as u64
    }

    fn id(byte: u8) -> DatabaseId {
        DatabaseId::from_bytes([byte; 16])
    }

    async fn open(dir: &TempDir, database_id: DatabaseId) -> PersistentCache {
        open_result(dir, database_id).await.cache
    }

    async fn open_result(dir: &TempDir, database_id: DatabaseId) -> OpenedPersistentCache {
        open_result_within(
            dir,
            database_id,
            PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
        )
        .await
    }

    async fn open_result_within(
        dir: &TempDir,
        database_id: DatabaseId,
        open_timeout: Duration,
    ) -> OpenedPersistentCache {
        PersistentCache::open_with_geometry(
            PersistentCacheConfig {
                open_timeout,
                ..config(dir)
            },
            "db",
            database_id,
            COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            Arc::new(FileMedia),
        )
        .await
    }

    async fn open_sim_result(
        dir: &TempDir,
        database_id: DatabaseId,
        media: SimMedia,
    ) -> OpenedPersistentCache {
        PersistentCache::open_with_sim_media(config(dir), "db", database_id, media).await
    }

    fn config(dir: &TempDir) -> PersistentCacheConfig {
        PersistentCacheConfig {
            directory: dir.path().to_path_buf(),
            capacity_bytes: TEST_CAPACITY,
            open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
            shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
        }
    }

    fn point(value: u64) -> SequencePoint {
        SequencePoint::from_raw(value)
    }

    /// Carried starts with one known slot and one unknown slot.
    fn parts() -> PartStarts {
        PartStarts::from_fn(2, |slot| (slot == 0).then(|| point(21)))
    }

    fn assert_zero_padded_vector(label: &str, actual: &[u8], prefix: &[u8]) {
        assert_eq!(
            &actual[..prefix.len()],
            prefix,
            "{label} prefix drifted: {:02x?}",
            &actual[..prefix.len()]
        );
        assert!(
            actual[prefix.len()..].iter().all(|byte| *byte == 0),
            "{label} padding is not zero"
        );
    }

    fn publish(cache: &PersistentCache, path: &str, revision: &[u8], body: &[u8]) {
        publish_at(cache, path, revision, body, point(1));
    }

    fn publish_at(
        cache: &PersistentCache,
        path: &str,
        revision: &[u8],
        body: &[u8],
        current_after: SequencePoint,
    ) {
        publish_with_start(cache, path, revision, body, current_after, None);
    }

    fn publish_with_start(
        cache: &PersistentCache,
        path: &str,
        revision: &[u8],
        body: &[u8],
        current_after: SequencePoint,
        start: Option<SequencePoint>,
    ) {
        let path_changes = Arc::new(PathChanges::default());
        let change = cache.begin_change(path, path_changes).unwrap();
        cache.replace(
            Arc::from(path),
            EncodedBody {
                revision: revision.to_vec(),
                body: body.to_vec(),
                evidence: PersistedEvidence {
                    current_after,
                    start,
                    parts: PartStarts::default(),
                },
            },
            change,
        );
    }

    #[tokio::test]
    async fn lookup_is_ordered_with_worker_writes() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        publish(&cache, "db/object", b"r1", b"body");

        let record = cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.revision, b"r1");
        assert_eq!(record.body, b"body");

        cache.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_returns_when_media_operation_is_stalled() {
        let dir = TempDir::new().unwrap();
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
        let mut pause = media.pause_next_operation();
        publish(&cache, "db/object", b"r1", b"body");
        pause.wait_until_entered().await;

        cache.shutdown().await;
        assert!(
            cache
                .begin_change("db/object", Arc::new(PathChanges::default()))
                .is_none()
        );
        pause.resume();
    }

    #[tokio::test]
    async fn clean_reopen_preserves_record_and_identity_change_discards() {
        let dir = TempDir::new().unwrap();
        let first_id = id(1);
        let cache = open(&dir, first_id).await;
        publish_at(&cache, "db/object", b"r1", b"body", point(17));
        cache.shutdown().await;
        drop(cache);

        let opened = open_result(&dir, first_id).await;
        assert_eq!(opened.last_sequence_point, Some(point(17)));
        let reopened = opened.cache;
        let got = reopened.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(got.revision, b"r1");
        assert_eq!(got.body, b"body");
        assert_eq!(got.evidence.current_after, point(17));
        reopened.shutdown().await;
        drop(reopened);

        let different = open(&dir, id(2)).await;
        assert!(different.lookup(Arc::from("db/object")).await.is_none());
        different.shutdown().await;
    }

    // Golden vectors for the compact persistent format. The expected bytes and
    // offsets are deliberately independent of the format helpers so any on-disk
    // change is explicit.
    #[tokio::test]
    async fn persistent_format_bytes_and_clean_tail_are_golden() {
        const HEADER_PREFIX: [u8; 80] = [
            0x47, 0x4c, 0x32, 0x54, 0x45, 0x53, 0x54, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x37, 0xd7, 0xa4, 0x2b, 0x68, 0xb6, 0x6b, 0x29, 0xbd, 0xfc, 0x2d, 0xed,
            0x12, 0x62, 0x20, 0xf2, 0xcf, 0x1c, 0xd6, 0x64, 0x7d, 0x58, 0x6d, 0xa5, 0x36, 0xe9,
            0x9a, 0xa9, 0xbd, 0xd1, 0x61, 0x19, 0x5e, 0xdd, 0x10, 0x30, 0xf2, 0x40, 0xbf, 0x16,
            0xa4, 0x87, 0x25, 0x5b, 0x9a, 0x45, 0x6b, 0x18, 0xd2, 0x1c, 0x55, 0x42, 0x12, 0x8c,
            0x33, 0xd1, 0xd7, 0xaa, 0x58, 0xa0, 0x1e, 0xd0, 0x7a, 0x45,
        ];
        const SLOT: [u8; 56] = [
            0x9c, 0x9a, 0x09, 0x23, 0xc5, 0x92, 0x2a, 0x1a, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x13, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf7, 0xfd, 0xb2, 0x92, 0x19, 0xca, 0xe5, 0x47,
        ];
        const MARKER_PREFIX: [u8; 48] = [
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x0b, 0x42, 0x24, 0xad, 0x75, 0x04, 0x01, 0xe1, 0xa9, 0xf7, 0x99, 0xeb,
            0xbd, 0x65, 0xc6, 0x9b, 0x80, 0x09, 0x18, 0x70, 0x67, 0xbf, 0xd9, 0xff, 0x88, 0x09,
            0x07, 0x38, 0xf8, 0x32, 0xd0, 0x86,
        ];
        const RECORD_PREFIX: [u8; 86] = [
            0x02, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x13, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x2d, 0xbf, 0xff, 0x13, 0xa0, 0x36, 0xa6, 0x06, 0xc8, 0x2e,
            0x34, 0xf1, 0xaf, 0xc3, 0x47, 0x28, 0x52, 0x17, 0x17, 0xbc, 0xb3, 0x82, 0x71, 0xd5,
            0xa2, 0xcf, 0x46, 0x53, 0x7d, 0xa3, 0x5f, 0x03, 0x72, 0x31, 0x62, 0x6f, 0x64, 0x79,
            0x15, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ];
        const HEADER_OFFSET: usize = 0;
        const MARKER_OFFSET: usize = 4 * 1024;
        const SLOT_OFFSET: usize = 24 * 1024;
        const RECORD_OFFSET: usize = 45_056;
        const CLEAN_TAIL: u64 = 49_152;

        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let metrics = Arc::new(CacheMetrics::new());
        let (disk, mut writer, last_sequence_point) = open_disk(
            config(&dir),
            "db",
            database_id,
            COMPACT_GEOMETRY,
            metrics,
            Arc::new(media.clone()),
        )
        .await
        .unwrap();
        let block_bytes = disk.format.block_bytes() as usize;
        let minimum_record_bytes = disk.format.minimum_record_bytes() as usize;
        assert_eq!(last_sequence_point, None);
        let slot = writer
            .append(
                "db/object",
                &EncodedBody {
                    revision: b"r1".to_vec(),
                    body: b"body".to_vec(),
                    evidence: PersistedEvidence {
                        current_after: point(17),
                        start: Some(point(19)),
                        parts: parts(),
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(slot.record_offset, RECORD_OFFSET as u64);
        assert_eq!(slot.record_offset + slot.record_bytes, CLEAN_TAIL);
        writer.clean_shutdown().await.unwrap();

        let bytes = media.durable_bytes().unwrap();
        assert_zero_padded_vector(
            "persistent-cache header",
            &bytes[HEADER_OFFSET..HEADER_OFFSET + block_bytes],
            &HEADER_PREFIX,
        );
        assert_eq!(
            &bytes[SLOT_OFFSET..SLOT_OFFSET + SLOT.len()],
            SLOT,
            "persistent-cache slot drifted"
        );
        assert_zero_padded_vector(
            "persistent-cache clean-tail marker",
            &bytes[MARKER_OFFSET..MARKER_OFFSET + block_bytes],
            &MARKER_PREFIX,
        );
        assert_zero_padded_vector(
            "persistent-cache record",
            &bytes[RECORD_OFFSET..RECORD_OFFSET + minimum_record_bytes],
            &RECORD_PREFIX,
        );
        drop(writer);
        drop(disk);

        let metrics = Arc::new(CacheMetrics::new());
        let (disk, mut writer, last_sequence_point) = open_disk(
            config(&dir),
            "db",
            database_id,
            COMPACT_GEOMETRY,
            metrics,
            Arc::new(media),
        )
        .await
        .unwrap();
        assert_eq!(last_sequence_point, Some(point(19)));
        let record = disk.lookup("db/object").await.unwrap().unwrap();
        assert_eq!(record.encoded.revision, b"r1");
        assert_eq!(record.encoded.body, b"body");
        assert_eq!(record.encoded.evidence.current_after, point(17));
        assert_eq!(record.encoded.evidence.start, Some(point(19)));
        assert_eq!(record.encoded.evidence.parts, parts());
        let resumed = writer
            .append(
                "db/next",
                &EncodedBody {
                    revision: b"r2".to_vec(),
                    body: b"next".to_vec(),
                    evidence: PersistedEvidence {
                        current_after: point(20),
                        start: None,
                        parts: PartStarts::default(),
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(resumed.record_offset, CLEAN_TAIL);
    }

    #[tokio::test]
    async fn reopen_scans_the_maximum_persisted_sequence_point() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let cache = open(&dir, database_id).await;
        publish_at(&cache, "db/low", b"r1", b"low", point(8));
        publish_at(&cache, "db/high", b"r2", b"high", point(34));
        publish_at(&cache, "db/middle", b"r3", b"middle", point(21));
        cache.shutdown().await;
        drop(cache);

        let opened = open_result(&dir, database_id).await;
        assert_eq!(opened.last_sequence_point, Some(point(34)));
        let reopened = opened.cache;
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn record_keeps_its_start() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        publish_with_start(
            &cache,
            "db/observed",
            b"r1",
            b"a",
            point(17),
            Some(point(19)),
        );
        publish_at(&cache, "db/unknown", b"r2", b"b", point(18));

        let observed = cache.lookup(Arc::from("db/observed")).await.unwrap();
        assert_eq!(observed.evidence.current_after, point(17));
        assert_eq!(observed.evidence.start, Some(point(19)));
        let unknown = cache.lookup(Arc::from("db/unknown")).await.unwrap();
        assert_eq!(unknown.evidence.start, None);
        cache.shutdown().await;
    }

    fn advance(cache: &PersistentCache, path: &str, revision: &[u8], current_after: SequencePoint) {
        assert!(cache.advance_watermark(
            Arc::from(path),
            Arc::new(PathChanges::default()),
            revision.to_vec(),
            current_after,
        ));
    }

    #[tokio::test]
    async fn advance_updates_the_slot_watermark() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        publish_with_start(&cache, "db/object", b"r1", b"a", point(8), Some(point(10)));
        advance(&cache, "db/object", b"r1", point(30));

        let record = cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.body, b"a");
        assert_eq!(record.evidence.current_after, point(30));
        assert_eq!(record.evidence.start, Some(point(10)));

        // An older watermark never lowers the slot.
        advance(&cache, "db/object", b"r1", point(20));
        let record = cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.evidence.current_after, point(30));
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn a_stored_record_goes_in_only_while_its_path_does_not_change() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let encoded = || EncodedBody {
            revision: b"r1".to_vec(),
            body: b"body".to_vec(),
            evidence: PersistedEvidence {
                current_after: point(8),
                start: Some(point(10)),
                parts: parts(),
            },
        };
        let store = |path: &str, owner: &Arc<PathChanges>| {
            cache.store(Arc::from(path), owner.clone(), encoded())
        };
        let hit = |path: &str, owner: &Arc<PathChanges>| {
            cache.record_present_hit(&Arc::from(path), owner.clone());
        };

        let kept = Arc::new(PathChanges::default());
        hit("db/kept", &kept);
        assert!(cache.wants("db/kept"));
        assert!(store("db/kept", &kept));
        // A change of the path after the call can make the record obsolete.
        let changed = Arc::new(PathChanges::default());
        hit("db/changed", &changed);
        assert!(store("db/changed", &changed));
        drop(cache.begin_change("db/changed", changed.clone()).unwrap());
        // So can a change that is pending at the call.
        let pending = Arc::new(PathChanges::default());
        hit("db/pending", &pending);
        let change = cache.begin_change("db/pending", pending.clone()).unwrap();
        assert!(!store("db/pending", &pending));
        drop(change);

        let record = cache.lookup(Arc::from("db/kept")).await.unwrap();
        assert_eq!(record.body, b"body");
        assert_eq!(record.evidence.start, Some(point(10)));
        assert_eq!(record.evidence.parts, parts());
        assert!(cache.lookup(Arc::from("db/changed")).await.is_none());
        assert!(cache.lookup(Arc::from("db/pending")).await.is_none());

        // A path with no hit stays out.
        let unused = Arc::new(PathChanges::default());
        assert!(!cache.wants("db/unused"));
        assert!(!store("db/unused", &unused));
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_advances_need_no_optional_reservation() {
        let dir = TempDir::new().unwrap();
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
        // The worker stays in the media call of the publication, so single
        // advances fill the optional work, as a large shutdown flush of them
        // would.
        let mut pause = media.pause_next_operation();
        publish_with_start(&cache, "db/object", b"r1", b"a", point(8), Some(point(10)));
        pause.wait_until_entered().await;
        let single = || {
            cache.advance_watermark(
                Arc::from("db/object"),
                Arc::new(PathChanges::default()),
                b"r1".to_vec(),
                point(20),
            )
        };
        while single() {}
        assert!(cache.advance_watermarks([(
            Arc::<str>::from("db/object"),
            Arc::new(PathChanges::default()) as Arc<dyn PathChangeOwner>,
            b"r1".to_vec(),
            point(30),
        )]));
        pause.resume();
        // The shutdown drains the queue, so that lookups can reserve again.
        cache.shutdown().await;
        drop(cache);

        let reopened = open_sim_result(&dir, id(1), media).await.cache;
        let record = reopened.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.evidence.current_after, point(30));
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn advance_for_another_revision_is_ignored() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        publish_with_start(&cache, "db/object", b"r2", b"a", point(8), Some(point(10)));
        advance(&cache, "db/object", b"r1", point(30));
        advance(&cache, "db/other", b"r2", point(30));

        let record = cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.revision, b"r2");
        assert_eq!(record.evidence.current_after, point(8));
        assert!(cache.lookup(Arc::from("db/other")).await.is_none());
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn advance_during_a_path_change_is_ignored() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        publish_at(&cache, "db/object", b"r1", b"a", point(8));
        let path = Arc::<str>::from("db/object");

        // A change starts after the advance is queued.
        let owner = Arc::new(PathChanges::default());
        assert!(cache.advance_watermark(path.clone(), owner.clone(), b"r1".to_vec(), point(30)));
        let later = cache.begin_change(&path, owner.clone()).unwrap();
        assert_eq!(
            cache
                .lookup(path.clone())
                .await
                .unwrap()
                .evidence
                .current_after,
            point(8)
        );
        drop(later);

        // A change is still pending when the worker takes the advance.
        let owner = Arc::new(PathChanges::default());
        let pending = cache.begin_change(&path, owner.clone()).unwrap();
        assert!(cache.advance_watermark(path.clone(), owner.clone(), b"r1".to_vec(), point(40)));
        assert_eq!(
            cache
                .lookup(path.clone())
                .await
                .unwrap()
                .evidence
                .current_after,
            point(8)
        );
        drop(pending);
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn advance_after_a_queued_replace_of_the_same_state_applies() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let path = Arc::<str>::from("db/object");
        let owner = Arc::new(PathChanges::default());
        let change = cache.begin_change(&path, owner.clone()).unwrap();
        cache.replace(
            path.clone(),
            EncodedBody {
                revision: b"r1".to_vec(),
                body: b"a".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(8),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            change,
        );
        assert!(cache.advance_watermark(path.clone(), owner, b"r1".to_vec(), point(30)));
        assert_eq!(
            cache.lookup(path).await.unwrap().evidence.current_after,
            point(30)
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn corrupt_slot_watermark_is_a_miss() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        publish_at(&cache, "db/object", b"r1", b"a", point(8));
        advance(&cache, "db/object", b"r1", point(30));
        assert_eq!(
            cache
                .lookup(Arc::from("db/object"))
                .await
                .unwrap()
                .evidence
                .current_after,
            point(30)
        );

        let disk = &cache.inner.as_ref().unwrap().shared.disk;
        let slot = disk.current_slot("db/object").await.unwrap().unwrap();
        let encoded = disk.format.encode_slot(slot);
        let bucket = slot.fingerprint % disk.format.bucket_count();
        let bucket_offset = disk.format.metadata_bytes() + bucket * disk.format.block_bytes();
        let mut bytes = vec![0; disk.format.block_bytes() as usize];
        disk.file
            .read_exact_at(&mut bytes, bucket_offset)
            .await
            .unwrap();
        let slot_offset = bucket_offset
            + bytes
                .windows(encoded.len())
                .position(|window| window == encoded)
                .unwrap() as u64;
        // Claim a larger watermark than the advance wrote.
        let forged = Slot {
            current_after: point(1000),
            ..slot
        };
        disk.file
            .write_all_at(&disk.format.encode_slot(forged), slot_offset)
            .await
            .unwrap();

        assert!(cache.lookup(Arc::from("db/object")).await.is_none());
        advance(&cache, "db/object", b"r1", point(2000));
        assert!(cache.lookup(Arc::from("db/object")).await.is_none());
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn reopen_maximum_covers_an_advanced_watermark() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let cache = open(&dir, database_id).await;
        publish_with_start(&cache, "db/object", b"r1", b"a", point(8), Some(point(10)));
        publish_at(&cache, "db/high", b"r2", b"b", point(34));
        advance(&cache, "db/object", b"r1", point(50));
        cache.shutdown().await;
        drop(cache);

        let opened = open_result(&dir, database_id).await;
        assert_eq!(opened.last_sequence_point, Some(point(50)));
        let record = opened.cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.evidence.current_after, point(50));
        assert_eq!(record.evidence.start, Some(point(10)));
        opened.cache.shutdown().await;
    }

    #[tokio::test]
    async fn reopen_maximum_covers_a_start_after_the_watermark() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let cache = open(&dir, database_id).await;
        publish_with_start(
            &cache,
            "db/observed",
            b"r1",
            b"a",
            point(8),
            Some(point(40)),
        );
        publish_at(&cache, "db/high", b"r2", b"b", point(34));
        cache.shutdown().await;
        drop(cache);

        let opened = open_result(&dir, database_id).await;
        assert_eq!(opened.last_sequence_point, Some(point(40)));
        opened.cache.shutdown().await;
    }

    #[tokio::test]
    async fn concurrent_owner_is_disabled_without_disturbing_the_owner() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let owner = open(&dir, database_id).await;
        let contender = open_result_within(&dir, database_id, Duration::from_millis(200))
            .await
            .cache;

        assert!(
            contender
                .begin_change("db/object", Arc::new(PathChanges::default()))
                .is_none()
        );
        let stats = contender.metrics.snapshot_and_reset();
        assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");

        publish(&owner, "db/object", b"r1", b"body");
        owner.shutdown().await;
        drop(owner);
        let reopened = open(&dir, database_id).await;
        assert_eq!(
            reopened.lookup(Arc::from("db/object")).await.unwrap().body,
            b"body"
        );
        reopened.shutdown().await;
    }

    /// Media whose `sync_data` keeps its file alive after the caller is
    /// dropped while a gate is closed. It models a blocking system call that an
    /// aborted worker cannot interrupt.
    struct StallableMedia {
        inner: SimMedia,
        open: tokio::sync::watch::Receiver<bool>,
        blocked: Arc<tokio::sync::Notify>,
        stalled: Arc<tokio::sync::Notify>,
    }

    struct StallableFile {
        inner: Arc<dyn CacheFile>,
        open: tokio::sync::watch::Receiver<bool>,
        stalled: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl CacheMedia for StallableMedia {
        async fn open_exclusive(&self, directory: &Path) -> io::Result<Arc<dyn CacheFile>> {
            let inner = match self.inner.open_exclusive(directory).await {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.blocked.notify_one();
                    return Err(error);
                }
                result => result?,
            };
            Ok(Arc::new(StallableFile {
                inner,
                open: self.open.clone(),
                stalled: self.stalled.clone(),
            }))
        }
    }

    #[async_trait::async_trait]
    impl CacheFile for StallableFile {
        async fn len(&self) -> io::Result<u64> {
            self.inner.len().await
        }

        async fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len).await
        }

        async fn allocate(&self, len: u64) -> io::Result<()> {
            self.inner.allocate(len).await
        }

        async fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
            self.inner.read_exact_at(bytes, offset).await
        }

        async fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
            self.inner.write_all_at(bytes, offset).await
        }

        async fn sync_data(&self) -> io::Result<()> {
            if !*self.open.borrow() {
                self.stalled.notify_one();
            }
            let inner = self.inner.clone();
            let mut open = self.open.clone();
            rt::spawn(async move {
                let result = inner.sync_data().await;
                let _ = open.wait_for(|is_open| *is_open).await;
                result
            })
            .await
            .expect("detached sync task panicked")
        }

        async fn sync_all(&self) -> io::Result<()> {
            self.inner.sync_all().await
        }
    }

    #[tokio::test]
    async fn open_waits_for_an_aborted_worker_to_release_the_lock() {
        let dir = TempDir::new().unwrap();
        let (gate, open) = tokio::sync::watch::channel(true);
        let blocked = Arc::new(tokio::sync::Notify::new());
        let media = Arc::new(StallableMedia {
            inner: SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1),
            open,
            blocked: blocked.clone(),
            stalled: Arc::default(),
        });
        let open_cache = |config| {
            PersistentCache::open_with_geometry(
                config,
                "db",
                id(1),
                COMPACT_GEOMETRY,
                Arc::new(CacheMetrics::new()),
                media.clone(),
            )
        };
        let cache = open_cache(PersistentCacheConfig {
            shutdown_timeout: Duration::from_millis(100),
            ..config(&dir)
        })
        .await
        .cache;
        publish_at(&cache, "db/object", b"r1", b"body", point(17));

        // The sync of the clean shutdown stalls, so the shutdown times out and
        // aborts the worker. The detached sync still holds the file and its lock.
        gate.send(false).unwrap();
        cache.shutdown().await;
        assert!(
            cache
                .begin_change("db/object", Arc::new(PathChanges::default()))
                .is_none()
        );
        drop(cache);

        // The detached sync returns only after an open found the lock held.
        let release = async {
            blocked.notified().await;
            gate.send(true).unwrap();
        };
        let (opened, ()) = tokio::join!(open_cache(config(&dir)), release);

        assert!(
            opened
                .cache
                .begin_change("db/object", Arc::new(PathChanges::default()))
                .is_some()
        );
        opened.cache.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lookups_and_writes_do_not_wait_for_a_stalled_sync() {
        let dir = TempDir::new().unwrap();
        let (gate, open) = tokio::sync::watch::channel(true);
        let stalled = Arc::new(tokio::sync::Notify::new());
        let media = Arc::new(StallableMedia {
            inner: SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1),
            open,
            blocked: Arc::default(),
            stalled: stalled.clone(),
        });
        let cache = PersistentCache::open_with_geometry(
            config(&dir),
            "db",
            id(1),
            COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            media,
        )
        .await
        .cache;
        publish(&cache, "db/first", b"r1", b"first");

        // The worker starts the sync of the first write after its idle
        // interval, and the sync stalls.
        gate.send(false).unwrap();
        stalled.notified().await;
        publish(&cache, "db/second", b"r1", b"second");
        for path in ["db/first", "db/second"] {
            let found = rt::timeout(Duration::from_secs(1), cache.lookup(Arc::from(path)))
                .await
                .expect("the lookup waited for the stalled sync");
            assert_eq!(found.unwrap().revision, b"r1");
        }

        gate.send(true).unwrap();
        cache.shutdown().await;
        assert_eq!(cache.metrics.snapshot_and_reset().l2_errors, 0);
    }

    #[tokio::test]
    async fn damaged_record_is_a_miss() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let first = open(&dir, database_id).await;
        publish(&first, "db/object", DAMAGED_REVISION, DAMAGED_BODY);
        first.shutdown().await;
        drop(first);

        let reopened = open(&dir, database_id).await;
        let inner = reopened.inner.as_ref().unwrap();
        let slot = inner
            .shared
            .disk
            .current_slot("db/object")
            .await
            .unwrap()
            .unwrap();
        let mut damaged = [0u8; 1];
        inner
            .shared
            .disk
            .file
            .read_exact_at(&mut damaged, body_offset(&slot))
            .await
            .unwrap();
        assert_eq!(damaged[0], DAMAGED_BODY[0]);
        damaged[0] ^= 0xff;
        inner
            .shared
            .disk
            .file
            .write_all_at(&damaged, body_offset(&slot))
            .await
            .unwrap();

        assert!(reopened.lookup(Arc::from("db/object")).await.is_none());
        let stats = reopened.metrics.snapshot_and_reset();
        assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn simulated_crash_never_fabricates_a_partially_published_record() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let media = SimMedia::new(MediaFaultProfile::Healthy, (0..=255).collect(), 1);
        let cache = open_sim_result(&dir, database_id, media.clone())
            .await
            .cache;
        publish_at(&cache, "db/object", b"r1", b"body", point(17));
        assert_eq!(
            cache.lookup(Arc::from("db/object")).await.unwrap().body,
            b"body"
        );

        media.crash();
        drop(cache);
        rt::yield_now().await;

        let opened = open_sim_result(&dir, database_id, media).await;
        assert!(
            opened
                .last_sequence_point
                .is_none_or(|recovered| recovered == point(17)),
            "recovery invented a sequence point"
        );
        if let Some(record) = opened.cache.lookup(Arc::from("db/object")).await {
            assert_eq!(record.revision, b"r1");
            assert_eq!(record.body, b"body");
            assert_eq!(record.evidence.current_after, point(17));
        }
        opened.cache.shutdown().await;
    }

    #[tokio::test]
    async fn simulated_corruption_of_each_format_region_is_fail_open() {
        #[derive(Clone, Copy, Debug)]
        enum Region {
            Header,
            CleanTail,
            IndexSlot,
            SegmentHeader,
            Record,
        }

        for region in [
            Region::Header,
            Region::CleanTail,
            Region::IndexSlot,
            Region::SegmentHeader,
            Region::Record,
        ] {
            let dir = TempDir::new().unwrap();
            let database_id = id(1);
            let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
            let cache = open_sim_result(&dir, database_id, media.clone())
                .await
                .cache;
            publish_at(
                &cache,
                "db/object",
                DAMAGED_REVISION,
                DAMAGED_BODY,
                point(17),
            );
            let record = cache.lookup(Arc::from("db/object")).await.unwrap();
            assert_eq!(record.body, DAMAGED_BODY);
            let disk = &cache.inner.as_ref().unwrap().shared.disk;
            let slot = disk.current_slot("db/object").await.unwrap().unwrap();
            let segment = disk
                .segment_generations
                .iter()
                .position(|generation| generation.load(Ordering::Acquire) == slot.generation)
                .unwrap();
            let clean_tail_offset = disk.format.block_bytes();
            let encoded_slot = disk.format.encode_slot(slot);
            let segment_header_offset = disk.format.segment_start(segment);
            cache.shutdown().await;
            drop(cache);

            let offset = match region {
                Region::Header => 0,
                Region::CleanTail => clean_tail_offset,
                Region::IndexSlot => media
                    .durable_bytes()
                    .unwrap()
                    .windows(encoded_slot.len())
                    .position(|window| window == encoded_slot)
                    .expect("published index slot was not durable")
                    as u64,
                Region::SegmentHeader => segment_header_offset,
                Region::Record => {
                    let offset = body_offset(&slot);
                    let durable = media.durable_bytes().unwrap();
                    assert_eq!(durable[offset as usize], DAMAGED_BODY[0]);
                    offset
                }
            };
            assert!(media.corrupt(offset, 0x80), "could not corrupt {region:?}");

            let reopened = open_sim_result(&dir, database_id, media).await.cache;
            if let Some(record) = reopened.lookup(Arc::from("db/object")).await {
                assert_eq!(record.revision, DAMAGED_REVISION, "region: {region:?}");
                assert_eq!(record.body, DAMAGED_BODY, "region: {region:?}");
                assert_eq!(
                    record.evidence.current_after,
                    point(17),
                    "region: {region:?}"
                );
            }
            reopened.shutdown().await;
        }
    }

    #[tokio::test]
    async fn segment_ring_reuses_the_oldest_segment() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        for index in 0..450 {
            publish(&cache, &format!("db/object-{index}"), b"r1", b"body");
        }

        assert!(cache.lookup(Arc::from("db/object-0")).await.is_none());
        assert_eq!(
            cache.lookup(Arc::from("db/object-449")).await.unwrap().body,
            b"body"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn full_index_bucket_evicts_its_oldest_pointer() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let disk = &cache.inner.as_ref().unwrap().shared.disk;
        let bucket_count = disk.format.bucket_count();
        let mut paths = Vec::new();
        let mut candidate = 0;
        while paths.len() <= 128 {
            let path = format!("db/collision-{candidate}");
            if disk.path_fingerprint(&path).is_multiple_of(bucket_count) {
                paths.push(path);
            }
            candidate += 1;
        }
        for path in &paths {
            publish(&cache, path, b"r1", b"body");
        }

        assert!(cache.lookup(Arc::from(paths[0].as_str())).await.is_none());
        assert_eq!(
            cache
                .lookup(Arc::from(paths.last().unwrap().as_str()))
                .await
                .unwrap()
                .body,
            b"body"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn record_larger_than_a_segment_is_not_admitted() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let segment_bytes = cache
            .inner
            .as_ref()
            .unwrap()
            .shared
            .disk
            .format
            .segment_bytes() as usize;
        publish(&cache, "db/oversized", b"r1", &vec![0; segment_bytes]);

        assert!(cache.lookup(Arc::from("db/oversized")).await.is_none());
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn pending_change_retains_its_owner_until_release() {
        struct TestOwner {
            path_changes: PathChanges,
            dropped: Arc<AtomicBool>,
        }

        impl PathChangeOwner for TestOwner {
            fn path_changes(&self) -> &PathChanges {
                &self.path_changes
            }
        }

        impl Drop for TestOwner {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let dropped = Arc::new(AtomicBool::new(false));
        let owner = Arc::new(TestOwner {
            path_changes: PathChanges::default(),
            dropped: dropped.clone(),
        });
        let change = cache.begin_change("db/object", owner.clone()).unwrap();

        drop(owner);
        assert!(!dropped.load(Ordering::SeqCst));
        drop(change);
        assert!(dropped.load(Ordering::SeqCst));

        cache.shutdown().await;
    }

    #[tokio::test]
    async fn newer_path_change_cancels_an_older_admission() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let path_changes = Arc::new(PathChanges::default());
        let older = cache
            .begin_change("db/object", path_changes.clone())
            .unwrap();
        let newer = cache
            .begin_change("db/object", path_changes.clone())
            .unwrap();

        cache.replace(
            Arc::from("db/object"),
            EncodedBody {
                revision: b"r1".to_vec(),
                body: b"old".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(1),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            older,
        );
        cache.replace(
            Arc::from("db/object"),
            EncodedBody {
                revision: b"r2".to_vec(),
                body: b"new".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(2),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            newer,
        );

        let record = cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.revision, b"r2");
        assert_eq!(record.body, b"new");
        assert!(!path_changes.is_pending());
        cache.shutdown().await;
    }

    /// Media that fails the next write or the next sync on request.
    #[derive(Clone)]
    struct FailingMedia {
        inner: SimMedia,
        fail_write: Arc<AtomicBool>,
        fail_sync: Arc<AtomicBool>,
    }

    struct FailingFile {
        inner: Arc<dyn CacheFile>,
        media: FailingMedia,
    }

    impl FailingMedia {
        fn new() -> Self {
            Self {
                inner: SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1),
                fail_write: Arc::default(),
                fail_sync: Arc::default(),
            }
        }
    }

    fn injected() -> io::Error {
        io::Error::other("injected cache-media failure")
    }

    #[async_trait::async_trait]
    impl CacheMedia for FailingMedia {
        async fn open_exclusive(&self, directory: &Path) -> io::Result<Arc<dyn CacheFile>> {
            Ok(Arc::new(FailingFile {
                inner: self.inner.open_exclusive(directory).await?,
                media: self.clone(),
            }))
        }
    }

    #[async_trait::async_trait]
    impl CacheFile for FailingFile {
        async fn len(&self) -> io::Result<u64> {
            self.inner.len().await
        }

        async fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len).await
        }

        async fn allocate(&self, len: u64) -> io::Result<()> {
            self.inner.allocate(len).await
        }

        async fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
            self.inner.read_exact_at(bytes, offset).await
        }

        async fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
            if self.media.fail_write.swap(false, Ordering::SeqCst) {
                return Err(injected());
            }
            self.inner.write_all_at(bytes, offset).await
        }

        async fn sync_data(&self) -> io::Result<()> {
            if self.media.fail_sync.swap(false, Ordering::SeqCst) {
                return Err(injected());
            }
            self.inner.sync_data().await
        }

        async fn sync_all(&self) -> io::Result<()> {
            self.inner.sync_all().await
        }
    }

    async fn open_failing(dir: &TempDir, media: &FailingMedia) -> PersistentCache {
        PersistentCache::open_with_geometry(
            config(dir),
            "db",
            id(1),
            COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            Arc::new(media.clone()),
        )
        .await
        .cache
    }

    /// Returns `count` paths, each in a different index bucket of a cache that
    /// the test helpers open: compact geometry, [`config`] capacity, database
    /// `db` and [`id`]`(1)`.
    fn paths_in_different_buckets(count: usize) -> Vec<Arc<str>> {
        let format = CacheFormat::new(COMPACT_GEOMETRY, TEST_CAPACITY, "db", id(1)).unwrap();
        let mut buckets = Vec::new();
        let mut paths = Vec::new();
        for candidate in 0.. {
            let path = format!("db/object-{candidate}");
            let bucket = format.path_fingerprint(&path) % format.bucket_count();
            if !buckets.contains(&bucket) {
                buckets.push(bucket);
                paths.push(Arc::from(path));
            }
            if paths.len() == count {
                break;
            }
        }
        paths
    }

    async fn revision_of(cache: &PersistentCache, path: &Arc<str>) -> Option<Vec<u8>> {
        cache
            .lookup(path.clone())
            .await
            .map(|record| record.revision)
    }

    #[tokio::test]
    async fn failed_replace_makes_only_its_bucket_dirty_until_a_write_clears_it() {
        let dir = TempDir::new().unwrap();
        let media = FailingMedia::new();
        let cache = open_failing(&dir, &media).await;
        let [changed, other] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
        publish(&cache, &changed, b"r1", b"old");
        publish(&cache, &other, b"r1", b"other");
        assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r1");

        // The record write of the replace fails, so the index keeps the
        // pointer to the superseded record.
        media.fail_write.store(true, Ordering::SeqCst);
        publish(&cache, &changed, b"r2", b"new");
        assert_eq!(revision_of(&cache, &changed).await, None);
        assert_eq!(revision_of(&cache, &other).await.unwrap(), b"r1");
        let stats = cache.metrics.snapshot_and_reset();
        assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");

        publish(&cache, &changed, b"r3", b"newer");
        assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r3");
        cache.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn failed_sync_makes_every_bucket_dirty_until_writes_clear_them() {
        let dir = TempDir::new().unwrap();
        let media = FailingMedia::new();
        let cache = open_failing(&dir, &media).await;
        let [first, second] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
        publish(&cache, &first, b"r1", b"first");
        publish(&cache, &second, b"r1", b"second");
        assert_eq!(revision_of(&cache, &first).await.unwrap(), b"r1");

        // The worker syncs the unsynced writes after its idle interval.
        media.fail_sync.store(true, Ordering::SeqCst);
        rt::sleep(Duration::from_secs(6)).await;
        assert!(
            !media.fail_sync.load(Ordering::SeqCst),
            "no sync in 6 s: the worker sync interval is longer"
        );
        assert_eq!(revision_of(&cache, &first).await, None);
        assert_eq!(revision_of(&cache, &second).await, None);

        publish(&cache, &second, b"r2", b"second");
        assert_eq!(revision_of(&cache, &second).await.unwrap(), b"r2");
        assert_eq!(revision_of(&cache, &first).await, None);
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn slow_lookup_makes_lookups_miss_until_the_media_call_returns() {
        let dir = TempDir::new().unwrap();
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
        publish(&cache, "db/object", b"r1", b"body");
        let path = Arc::<str>::from("db/object");
        assert_eq!(revision_of(&cache, &path).await.unwrap(), b"r1");

        let mut pause = media.pause_next_operation();
        let slow = tokio::spawn({
            let cache = cache.clone();
            let path = path.clone();
            async move { cache.lookup(path).await }
        });
        pause.wait_until_entered().await;
        cache.note_slow_lookup();
        assert_eq!(revision_of(&cache, &path).await, None);

        pause.resume();
        assert!(slow.await.unwrap().is_some());
        assert_eq!(revision_of(&cache, &path).await.unwrap(), b"r1");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn exhausted_change_limit_makes_the_bucket_of_the_path_dirty() {
        let dir = TempDir::new().unwrap();
        let cache = open(&dir, id(1)).await;
        let [changed, other] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
        publish(&cache, &changed, b"r1", b"old");
        publish(&cache, &other, b"r1", b"other");
        assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r1");

        let held =
            std::iter::from_fn(|| cache.begin_change("db/held", Arc::new(PathChanges::default())))
                .collect::<Vec<_>>();
        let owner = Arc::new(PathChanges::default());
        assert!(cache.begin_change(&changed, owner.clone()).is_none());
        assert!(!owner.is_pending());
        drop(held);

        assert_eq!(revision_of(&cache, &changed).await, None);
        assert_eq!(revision_of(&cache, &other).await.unwrap(), b"r1");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn full_required_queue_makes_the_bucket_of_the_path_dirty() {
        let dir = TempDir::new().unwrap();
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
        let [changed, other] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
        publish(&cache, &changed, b"r1", b"old");
        publish(&cache, &other, b"r1", b"other");
        assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r1");

        // Hold the worker in one media call and fill its queue.
        let mut pause = media.pause_next_operation();
        let held = tokio::spawn({
            let cache = cache.clone();
            let path = other.clone();
            async move { cache.lookup(path).await }
        });
        pause.wait_until_entered().await;
        let advance = || {
            cache.advance_watermarks([(
                other.clone(),
                Arc::new(PathChanges::default()) as Arc<dyn PathChangeOwner>,
                b"r1".to_vec(),
                point(2),
            )])
        };
        while advance() {}
        let change = cache
            .begin_change(&changed, Arc::new(PathChanges::default()))
            .unwrap();
        cache.invalidate(changed.clone(), change);

        pause.resume();
        held.await.unwrap();
        assert_eq!(revision_of(&cache, &changed).await, None);
        assert_eq!(revision_of(&cache, &other).await.unwrap(), b"r1");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn exhausted_sequence_point_reinitializes_the_cache() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let first = open_sim_result(&dir, database_id, media.clone())
            .await
            .cache;
        publish_at(&first, "db/object", b"r1", b"body", point(u64::MAX));
        assert!(first.lookup(Arc::from("db/object")).await.is_some());
        first.shutdown().await;
        drop(first);

        let opened = open_sim_result(&dir, database_id, media).await;
        assert_eq!(opened.last_sequence_point, None);
        let cache = opened.cache;
        assert!(cache.lookup(Arc::from("db/object")).await.is_none());
        publish(&cache, "db/other", b"r1", b"other");
        assert_eq!(
            cache.lookup(Arc::from("db/other")).await.unwrap().body,
            b"other"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn a_write_during_a_sync_stays_for_the_next_sync() {
        let dir = TempDir::new().unwrap();
        let (_disk, mut writer, _) = open_disk(
            config(&dir),
            "db",
            id(1),
            COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            Arc::new(SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1)),
        )
        .await
        .unwrap();
        let encoded = |body: &[u8]| EncodedBody {
            revision: b"r1".to_vec(),
            body: body.to_vec(),
            evidence: PersistedEvidence {
                current_after: point(1),
                start: None,
                parts: PartStarts::default(),
            },
        };
        writer.append("db/first", &encoded(b"first")).await.unwrap();
        writer.start_sync(true);
        writer
            .append("db/second", &encoded(b"second"))
            .await
            .unwrap();
        writer.finish_sync().await.unwrap();

        writer.start_sync(true);
        assert!(
            writer.is_syncing(),
            "the first sync counted a write that came after its start"
        );
        writer.finish_sync().await.unwrap();
        writer.start_sync(true);
        assert!(!writer.is_syncing());
    }

    #[tokio::test]
    async fn unclean_reopen_keeps_completed_records_without_reusing_the_old_tail() {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let metrics = Arc::new(CacheMetrics::new());
        let (disk, mut writer, _) = open_disk(
            config(&dir),
            "db",
            database_id,
            COMPACT_GEOMETRY,
            metrics,
            Arc::new(media.clone()),
        )
        .await
        .unwrap();
        let old_slot = writer
            .append(
                "db/object",
                &EncodedBody {
                    revision: b"r1".to_vec(),
                    body: b"body".to_vec(),
                    evidence: PersistedEvidence {
                        current_after: point(1),
                        start: None,
                        parts: PartStarts::default(),
                    },
                },
            )
            .await
            .unwrap();
        writer.start_sync(true);
        assert!(writer.is_syncing());
        writer.finish_sync().await.unwrap();
        drop(writer);
        drop(disk);

        let metrics = Arc::new(CacheMetrics::new());
        let (disk, mut recovered, last_sequence_point) = open_disk(
            config(&dir),
            "db",
            database_id,
            COMPACT_GEOMETRY,
            metrics,
            Arc::new(media),
        )
        .await
        .unwrap();
        assert_eq!(last_sequence_point, Some(point(1)));
        assert_eq!(
            disk.lookup("db/object")
                .await
                .unwrap()
                .unwrap()
                .encoded
                .body,
            b"body"
        );
        let recovered_slot = recovered
            .append(
                "db/new",
                &EncodedBody {
                    revision: b"r2".to_vec(),
                    body: b"new".to_vec(),
                    evidence: PersistedEvidence {
                        current_after: point(2),
                        start: None,
                        parts: PartStarts::default(),
                    },
                },
            )
            .await
            .unwrap();
        let old_end = old_slot.record_offset + old_slot.record_bytes;
        // Recovery does not reuse the old tail.
        assert!(recovered_slot.record_offset > old_end);
        assert_eq!(
            disk.lookup("db/object")
                .await
                .unwrap()
                .unwrap()
                .encoded
                .body,
            b"body"
        );
    }
}
