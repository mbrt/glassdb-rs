use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend};
use glassdb_data::DatabaseId;
use tempfile::TempDir;
use tokio::sync::Notify;

use super::*;
use crate::disk_cache::PersistentCacheConfig;
use crate::disk_cache::sim_media::{MediaFaultProfile, SimMedia};
use crate::timeline::StalenessCutoff;

mod cache_only_tests;
mod conditional_mutation_tests;
mod currentness_tests;
mod earlier_state_tests;
mod internal_error_tests;
mod mutation_protocol_tests;
mod path_lane_tests;
mod persistent_cache_tests;
mod read_protocol_tests;
#[cfg(sim)]
mod sim_tests;

// A trivial identity codec so the concurrency layer can be exercised in
// isolation from any real object type.
struct Bytes;

impl Codec for Bytes {
    type Value = Vec<u8>;
    type Parts = NoParts;
    fn decode(_path: &ObjectPath, bytes: &[u8]) -> Result<Vec<u8>, StorageError> {
        Ok(bytes.to_vec())
    }
    fn encode(_path: &ObjectPath, value: &Vec<u8>) -> Result<Vec<u8>, StorageError> {
        Ok(value.clone())
    }
    fn size(value: &Vec<u8>) -> usize {
        value.len()
    }
    fn accepts(_: &ObjectPath) -> bool {
        true
    }
    fn name() -> &'static str {
        "bytes"
    }
}

fn v(bytes: &[u8]) -> Arc<Vec<u8>> {
    Arc::new(bytes.to_vec())
}

fn ready(result: Result<(), BackendError>) -> HookFuture {
    Box::pin(async move { result })
}

// A store over a recording memory backend, plus the op log for counting
// backend traffic.
fn bytes_store(backend: Arc<dyn Backend>) -> TypedCachedStore<Bytes> {
    CachedStore::new(backend, 1 << 20, Timeline::new(), None).typed()
}

fn store_rec() -> (TypedCachedStore<Bytes>, OpLog) {
    let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = rec.log();
    let backend: Arc<dyn Backend> = rec;
    (bytes_store(backend), log)
}

fn count(log: &OpLog, op: &str) -> usize {
    log.lock().unwrap().iter().filter(|r| r.op == op).count()
}

fn clear(log: &OpLog) {
    log.lock().unwrap().clear();
}

fn cache_id() -> DatabaseId {
    DatabaseId::from_bytes([7; 16])
}

async fn persistent_store(
    directory: &TempDir,
    backend: Arc<dyn Backend>,
) -> (CachedStore, Timeline) {
    let (store, timeline, _) = persistent_store_sized(directory, backend, 1 << 20).await;
    (store, timeline)
}

async fn persistent_store_sized(
    directory: &TempDir,
    backend: Arc<dyn Backend>,
    max_size: usize,
) -> (CachedStore, Timeline, PersistentCache) {
    let opened = PersistentCache::open_with_test_geometry(
        PersistentCacheConfig {
            directory: directory.path().to_path_buf(),
            capacity_bytes: 2 * 1024 * 1024,
            open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
            shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
        },
        "db",
        cache_id(),
    )
    .await;
    let timeline = Timeline::starting_after(opened.last_sequence_point);
    let cache = opened.cache.clone();
    let store = CachedStore::new(backend, max_size, timeline.clone(), Some(opened.cache));
    (store, timeline, cache)
}

async fn simulated_persistent_store(
    directory: &TempDir,
    backend: Arc<dyn Backend>,
    media: SimMedia,
) -> (CachedStore, Timeline) {
    let opened = PersistentCache::open_with_sim_media(
        PersistentCacheConfig {
            directory: directory.path().to_path_buf(),
            capacity_bytes: 2 * 1024 * 1024,
            open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
            shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
        },
        "db",
        cache_id(),
        media,
    )
    .await;
    let timeline = Timeline::starting_after(opened.last_sequence_point);
    let store = CachedStore::new(backend, 1 << 20, timeline.clone(), Some(opened.cache));
    (store, timeline)
}

async fn create_value(
    store: &TypedCachedStore<Bytes>,
    path: &str,
    value: Arc<Vec<u8>>,
) -> Observation<Vec<u8>> {
    store
        .create(path, None, value)
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed()
}

async fn replace_value(
    store: &TypedCachedStore<Bytes>,
    expected: &Observation<Vec<u8>>,
    value: Arc<Vec<u8>>,
) -> Observation<Vec<u8>> {
    store
        .replace(expected, value)
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed()
}

// Tests that reopen the directory must not depend on disk speed: a timed-out
// shutdown drops the clean-shutdown record and keeps the lock until the
// blocked I/O returns.
const TEST_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);
const OLD_VALUE: &[u8] = b"old";
const PROPOSED_VALUE: &[u8] = b"proposed";
const WINNER_VALUE: &[u8] = b"winner";

struct ProtocolBackend {
    memory: Arc<MemoryBackend>,
    hook: Arc<HookBackend>,
    operations: OpLog,
    backend: Arc<dyn Backend>,
}

impl ProtocolBackend {
    fn new() -> Self {
        let memory = Arc::new(MemoryBackend::new());
        let inner: Arc<dyn Backend> = memory.clone();
        let hook = HookBackend::new(inner);
        // Record outside the hook so an injected error or a cancelled hook
        // still counts as one call across the CachedStore boundary.
        let hooked: Arc<dyn Backend> = hook.clone();
        let recording = Arc::new(RecordingBackend::new(hooked));
        let operations = recording.log();
        let backend: Arc<dyn Backend> = recording;
        Self {
            memory,
            hook,
            operations,
            backend,
        }
    }

    fn store(&self) -> TypedCachedStore<Bytes> {
        bytes_store(self.backend.clone())
    }

    fn clear_operations(&self) {
        clear(&self.operations);
    }

    fn assert_operations(&self, expected: &[&str], context: &str) {
        let operations = self.operations.lock().unwrap();
        let actual: Vec<_> = operations.iter().map(|operation| operation.op).collect();
        assert_eq!(actual, expected, "{context}: operations: {operations:?}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpectedValue {
    Absent,
    Old,
    Proposed,
    Winner,
}

impl ExpectedValue {
    fn bytes(self) -> Option<&'static [u8]> {
        match self {
            Self::Absent => None,
            Self::Old => Some(OLD_VALUE),
            Self::Proposed => Some(PROPOSED_VALUE),
            Self::Winner => Some(WINNER_VALUE),
        }
    }
}

fn assert_observation(observed: &Observation<Vec<u8>>, expected: ExpectedValue, context: &str) {
    assert_eq!(
        observed.value().map(|value| value.as_slice()),
        expected.bytes(),
        "{context}: value"
    );
}

/// Returns the latest start of the states and parts of `search`.
fn latest_start(store: &CachedStore, search: &CutSearch) -> SequencePoint {
    let floor = store.view_floors().new_floor(std::num::NonZeroUsize::MIN);
    search
        .plan(StalenessCutoff::ANY, None)
        .unwrap()
        .raise_floor(&floor);
    floor.get()
}

/// Returns the start of the currentness interval of `observed`.
fn state_start<C: Codec>(
    store: &CachedStore,
    typed: &TypedCachedStore<C>,
    observed: &Observation<C::Value>,
) -> SequencePoint {
    let mut search = typed.cut_search();
    typed
        .add_to_cut(&mut search, std::slice::from_ref(observed))
        .unwrap();
    latest_start(store, &search)
}

/// Returns a path that the decoded cache puts in the shard of `path`.
fn path_in_shard_of(path: &str) -> String {
    let shards = glassdb_concurr::shard::count();
    let shard = |path: &str| crate::cache::shard_index(ObjectKey::from(path).object_path(), shards);
    (0..)
        .map(|index| format!("q{index}"))
        .find(|candidate| shard(candidate) == shard(path))
        .unwrap()
}

/// The budget of each shard of the decoded cache in the eviction tests.
/// One [`large`] state fits in it, and two do not.
const SHARD_BUDGET: usize = 4096;

fn large(byte: u8) -> Arc<Vec<u8>> {
    Arc::new(vec![byte; SHARD_BUDGET / 2])
}

/// The decoded cache evicts within one shard, so the eviction tests use a
/// path in the shard of `p`, and [`SHARD_BUDGET`] for each shard.
fn one_state_cache_size() -> usize {
    SHARD_BUDGET * glassdb_concurr::shard::count()
}
