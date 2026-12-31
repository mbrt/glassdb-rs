use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::acquisition::{MAX_DEADLOCK_TIMEOUT, MAX_LEAF_FULL_WAIT, SERIAL_FALLBACK_AFTER};
use super::*;
use crate::access::{ReadAccess, ScanRange, WriteAccess};
use crate::collection_catalog::CollectionCatalog;
use crate::collection_coordination::CollectionStateResolver;
use crate::collections::{
    CollectionChange, CollectionOp, DirectoryEvidence, DirectoryRead, DirectoryReadKind,
};
use crate::engine::{AssemblyFixture, Engine, EngineConfig, EngineFixture, engine_fixture};
use crate::gc_hints::GcHints;
use crate::key_resolver::KeyResolver;
use crate::key_state_resolver::KeyStateResolver;
use crate::monitor::{Monitor, ProtocolTiming, TxRecoveryManifest};
use crate::reader::Reader;
use crate::tlocker::{LockOutcome, Locker};
use glassdb_backend::middleware::{
    BackendOp, HookBackend, HookFuture, OpLog, OpRecord, RecordingBackend,
};
use glassdb_backend::{Backend, BackendError, StatsBackend, memory::MemoryBackend};
use glassdb_concurr::{RetrySchedule, rt};
use glassdb_data::{
    CollectionAddress, CollectionId, CollectionName, DatabaseId, DbPrefix, LeafRef, LogicalKey,
    NodeId, ObjectPath, TxId,
};
use glassdb_storage::transaction::{TxCommitStatus, TxLock, TxRecord, TxRecordStore, TxWrite};
use glassdb_storage::{
    CachedStore, CollectionRecord, CollectionStore, CurrentState, InlinePolicy, LeafBody,
    LeafEntry, LockType, Node, NodeStore, Requirement, StorageError, Timeline, TreeRouter,
};
use tokio::sync::Notify;

mod admission_tests;
mod commit_tests;
mod drop_tests;
mod point_read_tests;
mod renewal_tests;
mod replay_tests;
mod retirement_tests;
mod scan_tests;
mod snapshot_mark_tests;
mod wound_tests;

const TEST_DB: &str = "testp";

pub(super) fn test_collection() -> CollectionAddress {
    CollectionAddress::root(TEST_DB)
}

fn test_db_prefix() -> DbPrefix {
    DbPrefix::try_from(TEST_DB).unwrap()
}

pub(super) fn test_node_id(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

pub(super) fn test_root_path() -> ObjectPath {
    ObjectPath::TreeRoot {
        collection: test_collection(),
    }
}

pub(super) fn logical_key(key: &[u8]) -> LogicalKey {
    LogicalKey::new(test_collection(), key)
}

pub(super) struct Tctx {
    pub(super) backend: Arc<dyn Backend>,
    pub(super) tx_records: TxRecordStore,
    pub(super) tmon: Monitor,
    pub(super) marks: crate::instant::MarkRules,
    pub(super) records: CollectionStore,
    pub(super) nodes: NodeStore,
    pub(super) timeline: Timeline,
    pub(super) locker: Locker,
    pub(super) gc: crate::gc::Gc,
    pub(super) gc_hints: GcHints,
    _engine: EngineFixture,
}

pub(super) async fn new_algo() -> (Algo, Tctx) {
    new_algo_from_backend(Arc::new(MemoryBackend::new())).await
}

pub(super) async fn new_algo_from_backend(b: Arc<dyn Backend>) -> (Algo, Tctx) {
    new_algo_from_backend_with_cache(b, 1024).await
}

async fn new_algo_from_backend_with_cache(b: Arc<dyn Backend>, cache_bytes: usize) -> (Algo, Tctx) {
    new_algo_from_backend_with_cache_and_policy(b, cache_bytes, NodeSizePolicy::default()).await
}

async fn new_algo_from_backend_with_cache_and_policy(
    b: Arc<dyn Backend>,
    cache_bytes: usize,
    node_size_policy: NodeSizePolicy,
) -> (Algo, Tctx) {
    new_algo_from_backend_with_cache_policy_and_retirement(b, cache_bytes, node_size_policy, false)
        .await
}

async fn new_algo_from_backend_with_cache_policy_and_retirement(
    b: Arc<dyn Backend>,
    cache_bytes: usize,
    node_size_policy: NodeSizePolicy,
    managed_retirement: bool,
) -> (Algo, Tctx) {
    let config = test_engine_config(cache_bytes, node_size_policy);
    new_algo_from_config(b, config, managed_retirement).await
}

/// Builds an algo whose leaves split on inline pressure (ADR-056).
pub(super) async fn new_writers_algo_from_backend(b: Arc<dyn Backend>) -> (Algo, Tctx) {
    let mut config = test_engine_config(1024, NodeSizePolicy::default());
    config.set_topology_policy(crate::structural::TopologyPolicy::Writers);
    new_algo_from_config(b, config, false).await
}

fn test_engine_config(cache_bytes: usize, node_size_policy: NodeSizePolicy) -> EngineConfig {
    let mut config = EngineConfig::default();
    config.set_cache_size(cache_bytes);
    config.set_node_size_policy(node_size_policy);
    config.set_protocol_timing(ProtocolTiming::simulation());
    config
}

async fn new_algo_from_config(
    b: Arc<dyn Backend>,
    config: EngineConfig,
    managed_retirement: bool,
) -> (Algo, Tctx) {
    let foundation = AssemblyFixture::new(b.clone(), test_db_prefix(), &config);

    // Create the tree root so the test collection exists up front.
    foundation
        .records
        .create_record(&test_collection(), &CollectionRecord::new())
        .await
        .unwrap();
    foundation
        .nodes
        .create_root(&test_collection(), &Node::leaf(LeafBody::new()))
        .await
        .unwrap();

    let engine = engine_fixture(&foundation, test_db_prefix(), config, managed_retirement);
    let algo = engine.algo.clone();
    (
        algo,
        Tctx {
            backend: b,
            tx_records: foundation.tx_records.clone(),
            tmon: foundation.monitor.clone(),
            marks: foundation.marks.clone(),
            records: foundation.records.clone(),
            nodes: foundation.nodes.clone(),
            timeline: foundation.timeline.clone(),
            locker: engine.locker.clone(),
            gc: engine.gc.clone(),
            gc_hints: foundation.gc_hints.clone(),
            _engine: engine,
        },
    )
}

pub(super) fn wa(key: &LogicalKey, val: &[u8]) -> WriteAccess {
    WriteAccess::put(key.clone(), Arc::from(val))
}

pub(super) fn wdel(key: &LogicalKey) -> WriteAccess {
    WriteAccess::delete(key.clone())
}

pub(super) async fn do_read(tctx: &Tctx, key: &LogicalKey) -> ReadAccess {
    let outcome = read_outcome(tctx, key).await;
    let (_, evidence) = outcome.into_parts();
    ReadAccess::new(key.clone(), evidence)
}

pub(super) async fn read_outcome(tctx: &Tctx, key: &LogicalKey) -> crate::reader::ReadOutcome {
    let reader = Reader::new(
        KeyResolver::new(
            TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
            KeyStateResolver::new(tctx.tmon.clone()),
            std::num::NonZeroUsize::MIN,
        ),
        tctx.timeline.clone(),
        RetrySchedule::default(),
    );
    match reader.read(key).await {
        Ok(outcome) => outcome,
        Err(e) => panic!("reading {key:?}: {e:?}"),
    }
}

pub(super) fn begin_accesses(tm: &Algo, accesses: AccessSet) -> Handle {
    tm.begin(accesses, CatalogAccesses::default())
}

/// Engages the identity of `handle` as its first locked pass does, without its
/// record.
fn engage(tctx: &Tctx, handle: &mut Handle) {
    assert!(handle.state.engage(), "the identity is new");
    handle
        .locks
        .set_admission(tctx.locker.admit_outside_limit(&handle.id));
}

/// Commits the record of the identity of `handle`, which does not know the
/// result: its commit point landed, but its owner did not see it.
async fn commit_record(tctx: &Tctx, handle: &Handle) {
    let mut record = TxRecord::new(handle.id, TxCommitStatus::Committed);
    handle
        .collections
        .committed_manifest(Vec::new())
        .apply_to(&mut record);
    tctx.tmon.commit_tx(record).await.unwrap();
}

pub(super) async fn commit_access(tm: &Algo, accesses: AccessSet) -> Handle {
    let mut h = begin_accesses(tm, accesses);
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();
    h
}

pub(super) async fn commit_writes(tm: &Algo, ws: Vec<WriteAccess>) -> Handle {
    commit_access(tm, AccessSet::new(Vec::new(), ws, Vec::new())).await
}

pub(super) async fn entry(tctx: &Tctx, key: &[u8]) -> Option<LeafEntry> {
    let loaded = tctx
        .nodes
        .load_leaf(
            &test_root_path(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    loaded.entries().lookup(key).cloned()
}

async fn await_tx_status(tctx: &Tctx, id: &TxId, expected: TxCommitStatus) {
    let mut status = None;
    for _ in 0..100 {
        let requirement = Requirement::after(tctx.timeline.currentness_barrier());
        status = tctx
            .tx_records
            .commit_status_at(id, requirement)
            .await
            .unwrap()
            .status();
        if status == Some(expected) {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("transaction {id} stayed {status:?}, expected {expected:?}");
}

// Builds an algo whose backend records every operation, so tests can prove
// whether direct commit or locked commit ran by counting the CAS writes it issued.
pub(super) async fn new_recording_algo() -> (Algo, Tctx, OpLog) {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let rec = Arc::new(RecordingBackend::new(mem));
    let log = rec.log();
    let (tm, tctx) = new_algo_from_backend(rec).await;
    (tm, tctx, log)
}

// CAS-write counts by object kind, the fingerprint of direct commit vs locked commit: a
// Direct commit (ADR-051) issues one leaf write and no transaction record at
// all; locked commit issues one transaction-record write and two leaf writes (the
// lock CAS then the write-back CAS that publishes the current state — run
// synchronously here because tests build the algo with no background
// executor). Node-level
// locks are included in those writes rather than adding another CAS (ADR-032).
#[derive(Debug, Default)]
pub(super) struct WriteCounts {
    // Writes to a leaf coordination object (ADR-031): a standalone node
    // `/_n/` or the tree root `/_r`, which holds the small collection's
    // single leaf entries. Key-lock and write-back CAS both land here and
    // cannot be told apart by path alone.
    pub(super) leaf: usize,
    pub(super) tx: usize,
}

pub(super) fn write_counts(log: &OpLog) -> WriteCounts {
    let mut c = WriteCounts::default();
    for o in log.lock().unwrap().iter() {
        if o.op != "write_if" && o.op != "write_if_not_exists" {
            continue;
        }
        if let Ok(path) = ObjectPath::try_from(o.path.as_str()) {
            match path {
                ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. } => c.leaf += 1,
                ObjectPath::Transaction { .. } => c.tx += 1,
                _ => {}
            }
        }
    }
    c
}

// Backend reads against leaf objects: `read` is a cold full read (cache
// miss), `read_if_modified` a revalidation of a cached copy.
pub(super) fn leaf_reads(log: &OpLog) -> (usize, usize) {
    let (mut full, mut revalidate) = (0, 0);
    for o in log.lock().unwrap().iter() {
        if !matches!(
            ObjectPath::try_from(o.path.as_str()),
            Ok(ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. })
        ) {
            continue;
        }
        if o.op == "read" {
            full += 1;
        } else if o.op == "read_if_modified" {
            revalidate += 1;
        }
    }
    (full, revalidate)
}

// A recording algo with a cache large enough that nothing is evicted, so a
// warm-cache op count is deterministic across executors.
pub(super) async fn new_recording_algo_big_cache() -> (Algo, Tctx, OpLog) {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let rec = Arc::new(RecordingBackend::new(mem));
    let log = rec.log();
    let (tm, tctx) = new_algo_from_backend_with_cache(rec, 1 << 20).await;
    (tm, tctx, log)
}
