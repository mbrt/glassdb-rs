use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use super::disk::{Slot, open_disk};
use super::format::{COMPACT_GEOMETRY, CacheFormat};
use super::media::CacheFile;
use super::sim_media::{MediaFaultProfile, SimMedia};
use super::*;
use tempfile::TempDir;

mod admission_tests;
mod dirty_bucket_tests;
mod format_tests;
mod lifecycle_tests;
mod watermark_tests;

const TEST_CAPACITY: u64 = 2 * 1024 * 1024;
// Tests that reopen the directory must not depend on disk speed: a timed-out
// shutdown drops the clean-shutdown record and keeps the lock until the
// blocked I/O returns.
const TEST_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);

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
