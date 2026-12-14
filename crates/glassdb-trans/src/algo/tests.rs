use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::access::{ReadAccess, ScanRange, WriteAccess};
use crate::collections::{
    CollectionChange, CollectionOp, DirectoryEvidence, DirectoryRead, DirectoryReadKind,
};
use crate::engine::{AssemblyFixture, Engine, EngineConfig, EngineFixture, engine_fixture};
use crate::key_resolver::KeyResolver;
use crate::key_state_resolver::KeyStateResolver;
use crate::monitor::{ProtocolTiming, TxRecoveryManifest};
use crate::reader::Reader;
use glassdb_backend::middleware::{
    BackendOp, HookBackend, HookFuture, OpLog, OpRecord, RecordingBackend,
};
use glassdb_backend::{Backend, StatsBackend, memory::MemoryBackend};
use glassdb_concurr::RetrySchedule;
use glassdb_data::{
    CollectionAddress, CollectionId, CollectionName, DatabaseId, DbPrefix, LeafRef, LogicalKey,
    NodeId, ObjectPath,
};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{
    CachedStore, CollectionRecord, CollectionStore, CurrentState, LeafBody, LeafEntry, LockType,
    Node, NodeStore, StorageError, TreeRouter,
};
use tokio::sync::Notify;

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
    pub(super) records: CollectionStore,
    pub(super) nodes: NodeStore,
    pub(super) timeline: Timeline,
    pub(super) locker: Locker,
    pub(super) gc: crate::gc::Gc,
    _engine: EngineFixture,
}

pub(super) async fn new_algo() -> (Algo, Tctx) {
    new_algo_from_backend(Arc::new(MemoryBackend::new())).await
}

pub(super) async fn new_algo_from_backend(b: Arc<dyn Backend>) -> (Algo, Tctx) {
    new_algo_from_backend_with_cache(b, 1024).await
}

async fn new_algo_with_policy(policy: NodeSizePolicy) -> (Algo, Tctx) {
    new_algo_from_backend_with_cache_and_policy(Arc::new(MemoryBackend::new()), 1024, policy).await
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
            records: foundation.records.clone(),
            nodes: foundation.nodes.clone(),
            timeline: foundation.timeline.clone(),
            locker: engine.locker.clone(),
            gc: engine.gc.clone(),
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

#[tokio::test(start_paused = true)]
async fn interrupted_retirement_hands_off_local_locks_when_its_status_read_fails() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let fail_status_read = Arc::new(AtomicBool::new(false));
    let failure_reached = Arc::new(Notify::new());
    backend.set_before({
        let fail_status_read = fail_status_read.clone();
        let failure_reached = failure_reached.clone();
        move |op| {
            let fail = matches!(
                op,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && fail_status_read.swap(false, Ordering::SeqCst);
            let failure_reached = failure_reached.clone();
            let future: HookFuture = Box::pin(async move {
                if fail {
                    failure_reached.notify_one();
                    return Err(glassdb_backend::BackendError::other(
                        "injected retirement status-read failure",
                    ));
                }
                Ok(())
            });
            future
        }
    });
    let (algo, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        backend.clone(),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let key = logical_key(b"interrupted");
    let accesses = AccessSet::new(Vec::new(), vec![wa(&key, b"uncommitted")], Vec::new());
    let interrupted_handle = begin_accesses(&algo, accesses.clone());
    let interrupted = *interrupted_handle.id();
    tctx.tmon.begin_tx(&interrupted);
    let outcome = tctx
        .locker
        .keys()
        .lock_at(&interrupted, &accesses, false, Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(outcome, LockOutcome::Locked(_)));

    fail_status_read.store(true, Ordering::SeqCst);
    drop(interrupted_handle);
    tokio::time::timeout(Duration::from_secs(1), failure_reached.notified())
        .await
        .expect("retirement never attempted its status read");

    let (peer, peer_ctx) = new_algo_from_backend(backend).await;
    peer_ctx.tmon.preempt_tx(&interrupted).await.unwrap();
    let mut peer_handle = begin_accesses(&peer, accesses);
    tokio::time::timeout(Duration::from_secs(1), peer.commit(&mut peer_handle))
        .await
        .expect("protocol help-forward did not make progress")
        .unwrap();
    peer.end(&mut peer_handle).await.unwrap();
}

/// Builds an algo with `timing` and managed retirement, and locks a key
/// for an identity that it then drops. Returns the accesses of the
/// dropped identity, which a younger transaction can then commit. The
/// returned context keeps the background work alive.
async fn drop_locked_identity(
    backend: Arc<dyn Backend>,
    timing: ProtocolTiming,
    before_drop: impl FnOnce(&Tctx, TxId),
) -> (Algo, Tctx, AccessSet) {
    let mut config = test_engine_config(1024, NodeSizePolicy::default());
    config.set_protocol_timing(timing);
    let (algo, tctx) = new_algo_from_config(backend, config, true).await;
    let key = logical_key(b"interrupted");
    let accesses = AccessSet::new(Vec::new(), vec![wa(&key, b"uncommitted")], Vec::new());
    let interrupted_handle = begin_accesses(&algo, accesses.clone());
    let interrupted = *interrupted_handle.id();
    tctx.tmon.begin_tx(&interrupted);
    let outcome = tctx
        .locker
        .keys()
        .lock_at(&interrupted, &accesses, false, Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(outcome, LockOutcome::Locked(_)));
    before_drop(&tctx, interrupted);
    drop(interrupted_handle);
    (algo, tctx, accesses)
}

// The retirement abort of a dropped identity fails once. The monitor
// retries it, so a younger transaction of the same database instance
// does not wait for the lease of the dropped identity. The lease is
// longer than the test timeout, so only the retry can end the wait.
#[tokio::test]
async fn local_waiter_gets_a_retried_retirement_without_a_lease_wait() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let armed = Arc::new(AtomicBool::new(false));
    let failure_reached = Arc::new(Notify::new());
    backend.set_before({
        let armed = armed.clone();
        let failure_reached = failure_reached.clone();
        move |op| {
            let fail = matches!(
                op,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && armed.swap(false, Ordering::SeqCst);
            let failure_reached = failure_reached.clone();
            let future: HookFuture = Box::pin(async move {
                if fail {
                    failure_reached.notify_one();
                    return Err(glassdb_backend::BackendError::other(
                        "injected retirement status-read failure",
                    ));
                }
                Ok(())
            });
            future
        }
    });
    let (algo, _tctx, accesses) = drop_locked_identity(
        backend,
        ProtocolTiming::new(Duration::from_secs(60), Duration::from_millis(50)),
        |_, _| {
            armed.store(true, Ordering::SeqCst);
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(1), failure_reached.notified())
        .await
        .expect("retirement never reached the injected failure");

    let mut younger = begin_accesses(&algo, accesses);
    tokio::time::timeout(Duration::from_secs(5), algo.commit(&mut younger))
        .await
        .expect("the younger transaction still waits for the dropped identity")
        .unwrap();
    algo.end(&mut younger).await.unwrap();
}

// Every retirement abort of a dropped identity fails. At lease expiry the
// monitor drops the local owner state, so a younger transaction of the
// same database instance wounds the identity, as a peer does.
#[tokio::test(start_paused = true)]
async fn local_waiter_recovers_identity_after_retirement_abort_keeps_failing() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let failed = std::sync::Mutex::new(None);
    let (algo, _tctx, accesses) =
        drop_locked_identity(backend.clone(), ProtocolTiming::simulation(), |tctx, id| {
            *failed.lock().unwrap() = Some(
                crate::monitor::testing::fail_record_writes_while_owned(&backend, &tctx.tmon, id),
            );
        })
        .await;

    let mut younger = begin_accesses(&algo, accesses);
    tokio::time::timeout(Duration::from_secs(5), algo.commit(&mut younger))
        .await
        .expect("the younger transaction still waits for the dropped identity")
        .unwrap();
    algo.end(&mut younger).await.unwrap();
    let failed = failed.lock().unwrap().take().unwrap();
    assert!(failed.load(Ordering::SeqCst), "no retirement write failed");
}

// Every retirement abort of a dropped identity fails, and no other
// transaction waits for it. The monitor still gives the identity a final
// record and keeps its lock set, so that GC releases its lock.
#[tokio::test(start_paused = true)]
async fn a_dropped_identity_gets_a_final_record_when_its_abort_keeps_failing() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let dropped = std::sync::Mutex::new(None);
    let (_algo, tctx, _) =
        drop_locked_identity(backend.clone(), ProtocolTiming::simulation(), |tctx, id| {
            crate::monitor::testing::fail_record_writes_while_owned(&backend, &tctx.tmon, id);
            *dropped.lock().unwrap() = Some(id);
        })
        .await;
    let dropped = dropped.lock().unwrap().unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = tctx
                .tx_records
                .commit_status_at(
                    &dropped,
                    Requirement::after(tctx.timeline.currentness_barrier()),
                )
                .await
                .unwrap();
            if status.status().is_some_and(TxCommitStatus::is_final) {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dropped identity has no final record");

    let locked = entry(&tctx, b"interrupted")
        .await
        .is_some_and(|e| e.is_locked_by(&dropped));
    assert!(locked, "the dropped identity holds no lock before GC");
    tctx.gc.collect(std::num::NonZeroUsize::MIN).await.unwrap();
    // GC removes an entry that has neither a value nor a lock.
    let locked = entry(&tctx, b"interrupted")
        .await
        .is_some_and(|e| e.is_locked_by(&dropped));
    assert!(!locked, "GC left the lock of the dropped identity");
}

#[tokio::test]
async fn direct_write_new() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    let val = b"v";

    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, val)], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    let tid = *h.id();
    tm.end(&mut h).await.unwrap();

    let status = tctx
        .tx_records
        .commit_status_at(&tid, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(status.status(), None);
    assert!(
        matches!(
            tctx.tx_records.get_at(&tid, Requirement::ANY).await,
            Err(StorageError::NotFound)
        ),
        "a direct create has no transaction record"
    );

    // The leaf entry points at the committed writer and the lock is gone.
    let e = entry(&tctx, b"k").await.unwrap();
    assert_eq!(e.current.writer(), Some(&tid));
    assert!(e.lock_holders().is_empty());
}

// Regression (review 1.1 / ADR-022): the committed transaction record must
// record its full lock set, not just its writes, so the GC check
// and lock pruning operate on real records. A transaction that reads one
// key and creates another records both key locks plus the leaf's structural
// gate and membership scopes (ADR-032).
#[tokio::test]
async fn commit_records_locks() {
    let (tm, tctx) = new_algo().await;
    let readp = logical_key(b"r");
    let writep = logical_key(b"w");

    // Seed the read key so it resolves to a committed value.
    commit_writes(&tm, vec![wa(&readp, b"seed")]).await;

    let r = do_read(&tctx, &readp).await;
    let external = vec![b'v'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(vec![r], vec![wa(&writep, &external)], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    let tid = *h.id();
    tm.end(&mut h).await.unwrap();

    let record = tctx
        .tx_records
        .get_at(&tid, Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert!(record.locks.contains(&TxLock::Key {
        key: readp,
        typ: LockType::Read,
    }));
    assert!(record.locks.contains(&TxLock::Key {
        key: writep,
        typ: LockType::Write,
    }));
    let leaf = LeafRef::root(test_collection());
    assert!(record.locks.contains(&TxLock::Membership {
        leaf,
        typ: LockType::Write,
    }));
}

#[tokio::test]
async fn committed_manifest_preserves_prepared_roots_from_earlier_body_runs() {
    let (tm, tctx) = new_algo().await;
    let earlier = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([1; 16]));
    let active = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([2; 16]));
    let earlier_accesses = CatalogAccesses {
        reads: Vec::new(),
        changes: vec![CollectionChange {
            parent: test_collection(),
            name: CollectionName::new("earlier").unwrap(),
            collection: earlier.clone(),
            expected: None,
            op: CollectionOp::Create,
        }],
        missing_collection: false,
    };
    let active_accesses = CatalogAccesses {
        reads: Vec::new(),
        changes: vec![CollectionChange {
            parent: test_collection(),
            name: CollectionName::new("active").unwrap(),
            collection: active.clone(),
            expected: None,
            op: CollectionOp::Create,
        }],
        missing_collection: false,
    };
    let mut handle = tm.begin(AccessSet::default(), earlier_accesses);
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    handle.collections.replace_accesses(active_accesses);
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    let id = *handle.id();
    tm.mon.begin_tx(&id);

    tm.commit_writes(&AccessSet::default(), &handle.collections, Vec::new(), &id)
        .await
        .unwrap();

    let record = tctx.tx_records.get_at(&id, Requirement::ANY).await.unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.prepared_collections, vec![earlier, active.clone()]);
    assert_eq!(record.collection_changes.len(), 1);
    assert_eq!(record.collection_changes[0].collection, active);
}

#[tokio::test]
async fn pending_collection_manifest_update_preserves_existing_locks() {
    let (tm, tctx) = new_algo().await;
    let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    let handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("created").unwrap(),
                collection: created.clone(),
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        },
    );
    let id = *handle.id();
    let lock = TxLock::TopologyParticipant {
        collection: test_collection(),
    };
    tm.mon
        .begin_persisted_tx(
            &id,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();

    tm.collection_commit
        .persist_manifest(&id, false, &handle.collections)
        .await
        .unwrap();

    let record = tctx.tx_records.get_at(&id, Requirement::ANY).await.unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.status, TxCommitStatus::Pending);
    assert_eq!(record.locks, vec![lock]);
    assert_eq!(record.collection_changes.len(), 1);
    assert_eq!(record.collection_changes[0].collection, created.clone());
    assert_eq!(record.prepared_collections, vec![created]);
}

#[tokio::test]
async fn end_preserves_prepared_collection_when_commit_won() {
    let (tm, tctx) = new_algo().await;
    let prepared = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    let mut handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("prepared").unwrap(),
                collection: prepared.clone(),
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        },
    );
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    let id = *handle.id();
    tm.mon.begin_tx(&id);
    assert!(handle.engage());
    tm.commit_writes(&AccessSet::default(), &handle.collections, Vec::new(), &id)
        .await
        .unwrap();

    tm.end(&mut handle).await.unwrap();

    tctx.records
        .load_record(&prepared, Requirement::ANY)
        .await
        .expect("committed collection record must survive cleanup");
    tctx.nodes
        .load_root(&prepared, Requirement::ANY)
        .await
        .expect("committed collection tree root must survive cleanup");
}

#[tokio::test]
async fn a_replayed_body_clears_a_discarded_partial_drop() {
    let (tm, tctx) = new_algo().await;
    let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    assert!(
        tctx.records
            .create_record(&dropped, &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        tctx.nodes
            .create_root(&dropped, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let mut handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("dropped").unwrap(),
                collection: dropped.clone(),
                expected: Some(dropped.id()),
                op: CollectionOp::Drop,
            }],
            missing_collection: false,
        },
    );
    let id = *handle.id();
    tm.mon.begin_tx(&id);
    assert!(handle.engage());
    tm.collection_commit
        .fence(&id, &mut handle.collections)
        .await
        .unwrap();
    handle
        .collections
        .replace_accesses(CatalogAccesses::default());

    tm.commit(&mut handle).await.unwrap();

    let (root, _) = tctx
        .nodes
        .load_root(
            &dropped,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(root.locks().drop_intent(), None);
    let (record, _) = tctx
        .records
        .load_record(&dropped, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(record.topology_freeze(), None);
    tm.end(&mut handle).await.unwrap();
}

#[tokio::test]
async fn renewed_identity_keeps_accesses_without_old_physical_resources() {
    let mut config = test_engine_config(1024, NodeSizePolicy::default());
    config.set_collection_reservation_limit(1);
    let (tm, tctx) = new_algo_from_config(Arc::new(MemoryBackend::new()), config, false).await;
    let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([1; 16]));
    let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([2; 16]));
    assert!(
        tctx.records
            .create_record(&dropped, &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        tctx.nodes
            .create_root(&dropped, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let accesses = CatalogAccesses {
        reads: Vec::new(),
        changes: vec![
            CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("created").unwrap(),
                collection: created.clone(),
                expected: None,
                op: CollectionOp::Create,
            },
            CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("dropped").unwrap(),
                collection: dropped.clone(),
                expected: Some(dropped.id()),
                op: CollectionOp::Drop,
            },
        ],
        missing_collection: false,
    };
    let mut handle = tm.begin(AccessSet::default(), accesses.clone());
    let id = *handle.id();
    tm.mon.begin_tx(&id);
    assert!(handle.engage());
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    tm.collection_commit
        .fence(&id, &mut handle.collections)
        .await
        .unwrap();
    let parent = test_collection();
    let child = CollectionName::new("child").unwrap();
    let retired_reservations = handle.collection_reservations();
    let old_id = retired_reservations.reserve(&parent, &child).unwrap();
    // A won commit point leaves the physical resources in the handle, so
    // only the renewal can drop them.
    tm.commit_writes(&AccessSet::default(), &handle.collections, Vec::new(), &id)
        .await
        .unwrap();
    tm.end(&mut handle).await.unwrap();

    handle.renew();

    let reservations = handle.collection_reservations();
    assert_ne!(reservations.reserve(&parent, &child).unwrap(), old_id);
    assert_eq!(
        retired_reservations.reserve(&parent, &child).unwrap(),
        old_id
    );
    let other = CollectionName::new("other").unwrap();
    for reservations in [retired_reservations, reservations] {
        assert_eq!(reservations.reserve(&parent, &other).unwrap_err().limit, 1);
    }
    let kept = |accesses: &CatalogAccesses| {
        accesses
            .changes
            .iter()
            .map(|change| (change.collection.clone(), change.op))
            .collect::<Vec<_>>()
    };
    assert_eq!(kept(handle.collections.accesses()), kept(&accesses));
    // No `Handle` method shows the drop-intent targets, and the cleanup
    // after a commit reclaims every target that is left.
    tm.collection_commit
        .finish_committed(&handle.collections)
        .await;
    tctx.records
        .load_record(&dropped, Requirement::ANY)
        .await
        .expect("the renewed identity must not reclaim the old drop target");

    // An abort of the renewed identity must not roll back the physical
    // resources of the retired identity.
    let renewed = *handle.id();
    tm.mon.begin_tx(&renewed);
    assert!(handle.engage());
    tm.end(&mut handle).await.unwrap();
    tctx.records
        .load_record(&created, Requirement::ANY)
        .await
        .expect("the renewed identity must not reclaim the old prepared collection");
}

#[tokio::test]
async fn read_then_write_round_trips() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    let h = commit_writes(&tm, vec![wa(&keyp, b"init")]).await;
    let _ = h;

    let r = do_read(&tctx, &keyp).await;
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(vec![r], vec![wa(&keyp, b"v2")], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();

    let r = do_read(&tctx, &keyp).await;
    assert!(r.validates(Some(h.id()), 0));
}

// Full path (ADR-024): a read whose value moved before it was locked does not
// abort-and-renew; it replays the body in place (`Retry`) while holding its
// locks. The engine validates *after* locking, so unlike a pre-lock check the
// moved key is itself locked during the replay window — the v1 guarantee that
// the replay holds all its locks. An over-inline-budget output explicitly
// forces locked commit.
#[tokio::test]
async fn invalidated_read_write_retries_holding_locks() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"k");
    let kb = logical_key(b"k2");

    // Seed both keys so the writes are overwrites (not creates), keeping the
    // transaction on the read-write path rather than a membership change.
    commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
    commit_writes(&tm2, vec![wa(&kb, b"x1")]).await;
    let ra = do_read(&tctx, &ka).await;

    // Another database instance overwrites `k`, making `ra` stale.
    commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

    let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(
            vec![ra],
            vec![wa(&ka, b"v3"), wa(&kb, &external)],
            Vec::new(),
        ),
    );
    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);

    // The moved key is locked by us when the invalidated read is signalled: the
    // replay owns the lock and cannot lose it again to the same race.
    let e = entry(&tctx, b"k").await.expect("entry exists");
    assert_eq!(e.lock_holders(), std::slice::from_ref(h.id()));

    tm.end(&mut h).await.unwrap();
}

#[tokio::test]
async fn a_replay_that_drops_a_key_keeps_its_lock_in_the_record() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"k");
    let kb = logical_key(b"k2");
    commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
    commit_writes(&tm2, vec![wa(&kb, b"x1")]).await;
    let stale = do_read(&tctx, &ka).await;
    commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

    let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(
            vec![stale],
            vec![wa(&ka, b"v3"), wa(&kb, &external)],
            Vec::new(),
        ),
    );
    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);

    // The replay of the same identity no longer writes `k2`.
    let fresh = do_read(&tctx, &ka).await;
    h.accesses = AccessSet::new(vec![fresh], vec![wa(&ka, &external)], Vec::new());
    assert_eq!(
        tm.commit(&mut h).await.unwrap(),
        BodyDecision::ReturnOutcome
    );

    let record = tctx
        .tx_records
        .get_at(h.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.status, TxCommitStatus::Committed);
    assert!(record.locks.contains(&TxLock::Key {
        key: kb,
        typ: LockType::Write,
    }));
}

fn directory_read(parent: CollectionAddress) -> DirectoryRead {
    DirectoryRead {
        parent,
        kind: DirectoryReadKind::Entry {
            name: CollectionName::new("child").unwrap(),
            collection: None,
        },
        evidence: DirectoryEvidence::default(),
    }
}

async fn directory_holders(tctx: &Tctx, parent: &CollectionAddress) -> Vec<TxId> {
    let (record, _) = tctx
        .records
        .load_record(
            parent,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    record.directory_lock().holders().to_vec()
}

// An identity never releases a directory hold while it can still commit
// (ADR-090). Otherwise a peer that cached the hold of an earlier pass takes
// it for the hold of the committed pass, and finds bindings that changed
// between the passes. So an invalidated read keeps the directory hold for
// the body replay, as it keeps the key holds.
#[tokio::test]
async fn an_invalidated_read_keeps_its_directory_locks() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let key = logical_key(b"k");
    commit_writes(&tm2, vec![wa(&key, b"v1")]).await;
    let stale = do_read(&tctx, &key).await;
    commit_writes(&tm2, vec![wa(&key, b"v2")]).await;
    let catalog = || CatalogAccesses {
        reads: vec![directory_read(test_collection())],
        changes: Vec::new(),
        missing_collection: false,
    };

    let mut h = tm.begin(
        AccessSet::new(vec![stale], vec![wa(&key, b"v3")], Vec::new()),
        catalog(),
    );
    let id = *h.id();
    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
    assert_eq!(h.id(), &id);
    assert_eq!(directory_holders(&tctx, &test_collection()).await, vec![id]);

    let fresh = do_read(&tctx, &key).await;
    tm.reset_with_collections(
        &mut h,
        AccessSet::new(vec![fresh], vec![wa(&key, b"v3")], Vec::new()),
        catalog(),
    );
    assert_eq!(
        tm.commit(&mut h).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    assert_eq!(h.id(), &id);
    assert!(
        directory_holders(&tctx, &test_collection())
            .await
            .is_empty()
    );
}

// A body replay keeps its key locks (ADR-024), and a younger drop waits
// for them when it fences their node. So a body read must not wait for the
// drop intent that the drop installed on another node: the two would wait
// for each other, and neither wait wounds the other. The read sees the
// collection from before the pending drop, and validation checks it
// (ADR-118). A deep PCT sweep of
// `shared_collection_history_holds_under_contention_and_failures` found
// the cycle.
#[tokio::test(start_paused = true)]
async fn a_replayed_body_does_not_wait_for_a_pending_drop() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    assert!(
        tctx.records
            .create_record(&dropped, &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        tctx.nodes
            .create_root(&dropped, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    // The writes and the drop of the dropped collection use the instance
    // of the reads, so that its cache has the current leaf.
    let dropped_key = LogicalKey::new(dropped.clone(), b"d");
    commit_writes(&tm, vec![wa(&dropped_key, b"live")]).await;
    let key = logical_key(b"k");
    commit_writes(&tm2, vec![wa(&key, b"v1")]).await;

    // The older transaction fails validation and keeps its key lock for
    // the replay.
    let stale = do_read(&tctx, &key).await;
    commit_writes(&tm2, vec![wa(&key, b"v2")]).await;
    let mut replayed = begin_accesses(
        &tm,
        AccessSet::new(vec![stale], vec![wa(&key, b"v3")], Vec::new()),
    );
    assert_eq!(
        tm.commit(&mut replayed).await.unwrap(),
        BodyDecision::ReplayBody
    );

    // A younger drop fences the dropped collection and stays pending.
    let mut drop = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("dropped").unwrap(),
                collection: dropped.clone(),
                expected: Some(dropped.id()),
                op: CollectionOp::Drop,
            }],
            missing_collection: false,
        },
    );
    let drop_id = *drop.id();
    tm.mon.begin_tx(&drop_id);
    assert!(drop.engage());
    tm.collection_commit
        .fence(&drop_id, &mut drop.collections)
        .await
        .unwrap();

    let outcome = rt::timeout(Duration::from_secs(1), read_outcome(&tctx, &dropped_key))
        .await
        .expect("a body read waited for a pending drop");
    let (value, _) = outcome.into_parts();
    assert_eq!(value.unwrap().value.as_ref(), b"live");
    let resolver = KeyResolver::new(
        TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(tctx.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let page = rt::timeout(
        Duration::from_secs(1),
        resolver.scan_keys(&dropped, &ScanRange::all(), &[], None, None),
    )
    .await
    .expect("a body scan waited for a pending drop")
    .unwrap();
    assert_eq!(page.keys(), &[b"d".to_vec()]);
    assert_eq!(
        tctx.tmon.tx_status(&drop_id).await.unwrap(),
        TxCommitStatus::Pending
    );
    tm.end(&mut replayed).await.unwrap();
}

// A replay that needs a directory lock that its identity does not hold
// would take it after the kept key locks. Directory waits have no deadlock
// timeout, so that order could make a wait cycle. The replay renews its
// identity instead, and the renewed identity takes all its locks in order.
#[tokio::test(start_paused = true)]
async fn a_replay_that_needs_another_directory_renews_the_identity() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let other = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    assert!(
        tctx.records
            .create_record(&other, &CollectionRecord::new())
            .await
            .unwrap()
    );
    let key = logical_key(b"k");
    commit_writes(&tm2, vec![wa(&key, b"v1")]).await;
    let stale = do_read(&tctx, &key).await;
    commit_writes(&tm2, vec![wa(&key, b"v2")]).await;

    let mut h = tm.begin(
        AccessSet::new(vec![stale], vec![wa(&key, b"v3")], Vec::new()),
        CatalogAccesses {
            reads: vec![directory_read(test_collection())],
            changes: Vec::new(),
            missing_collection: false,
        },
    );
    let first = *h.id();
    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);

    let fresh = do_read(&tctx, &key).await;
    tm.reset_with_collections(
        &mut h,
        AccessSet::new(vec![fresh], vec![wa(&key, b"v3")], Vec::new()),
        CatalogAccesses {
            reads: vec![
                directory_read(test_collection()),
                directory_read(other.clone()),
            ],
            changes: Vec::new(),
            missing_collection: false,
        },
    );
    assert_eq!(
        tm.commit(&mut h).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    assert_ne!(h.id(), &first);
    await_tx_status(&tctx, &first, TxCommitStatus::Aborted).await;
}

// A locked replay keeps the key locks and the membership lock of its
// identity. A replayed body that fits a direct commit must still use the
// locked commit: a direct commit cannot release those locks, and the
// committed handle would never retire its pending record.
#[tokio::test]
async fn a_locked_replay_never_commits_direct() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"k");
    let kb = logical_key(b"new");
    let kc = logical_key(b"other");
    commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
    let ra = do_read(&tctx, &ka).await;
    commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

    // The over-inline-budget create takes key locks and the membership lock.
    let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(vec![ra], vec![wa(&kb, &external)], Vec::new()),
    );
    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
    let replayed = *h.id();

    // The replayed body creates another key in the same leaf.
    tm.reset(
        &mut h,
        AccessSet::new(Vec::new(), vec![wa(&kc, b"v")], Vec::new()),
    );
    assert_eq!(
        tm.commit(&mut h).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    tm.end(&mut h).await.unwrap();

    assert_eq!(*h.id(), replayed);
    assert_eq!(
        tctx.tmon.tx_status(&replayed).await.unwrap(),
        TxCommitStatus::Committed
    );
    let membership = tctx
        .nodes
        .load_leaf(
            &test_root_path(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
        .locks()
        .membership()
        .clone();
    assert!(!membership.contains(&replayed));
    for key in [b"new".as_slice(), b"other"] {
        if let Some(entry) = entry(&tctx, key).await {
            assert!(!entry.is_locked_by(&replayed));
        }
    }
}

#[tokio::test]
async fn wound_renews_the_identity_before_body_replay() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, &value)], Vec::new()),
    );
    let old_id = *h.id();
    assert!(h.engage());
    tctx.tmon.begin_tx(&old_id);
    tctx.tmon.preempt_tx(&old_id).await.unwrap();

    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
    assert_ne!(*h.id(), old_id);
    assert!(!h.id().older(&old_id));
    assert!(!old_id.older(h.id()));

    tm.end(&mut h).await.unwrap();
}

// A peer instance wounds the transaction. The replay must not wait for
// the owner's acknowledgement: the acknowledgement CAS stays blocked until
// the replay starts, and it lands later in the background.
#[tokio::test(start_paused = true)]
async fn a_wounded_transaction_replays_before_its_acknowledgement_lands() {
    let backend = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        backend.clone(),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let keyp = logical_key(b"k");
    let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, &value)], Vec::new()),
    );
    let old_id = *h.id();
    assert!(h.engage());
    tctx.tmon.begin_tx(&old_id);
    let (_peer, peer_ctx) = new_algo_from_backend(backend.clone()).await;
    peer_ctx.tmon.preempt_tx(&old_id).await.unwrap();
    let acknowledgement = Arc::new(tokio::sync::Semaphore::new(0));
    backend.set_before({
        let old_path = ObjectPath::Transaction {
            db_prefix: test_db_prefix(),
            id: old_id,
        }
        .to_string();
        let acknowledgement = acknowledgement.clone();
        move |op| {
            let blocked = matches!(op, BackendOp::WriteIf { path, .. } if *path == old_path);
            let acknowledgement = acknowledgement.clone();
            let future: HookFuture = Box::pin(async move {
                if blocked {
                    acknowledgement.acquire_owned().await.unwrap().forget();
                }
                Ok(())
            });
            future
        }
    });

    let decision = tokio::time::timeout(Duration::from_secs(1), tm.commit(&mut h))
        .await
        .expect("the replay waited for the wound acknowledgement")
        .unwrap();
    assert_eq!(decision, BodyDecision::ReplayBody);
    assert_ne!(*h.id(), old_id);
    assert_eq!(
        tctx.tx_records
            .commit_status_at(&old_id, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::BlindWounded)
    );

    acknowledgement.add_permits(1);
    await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
    tm.end(&mut h).await.unwrap();
}

// The background acknowledgement keeps the collection rollback of the
// synchronous one: the wounded identity's prepared collection is reclaimed
// after the abort is acknowledged.
#[tokio::test(start_paused = true)]
async fn a_background_wound_acknowledgement_reclaims_prepared_collections() {
    let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        Arc::new(MemoryBackend::new()),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let prepared = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    let mut handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("prepared").unwrap(),
                collection: prepared.clone(),
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        },
    );
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    let old_id = *handle.id();
    tm.mon.begin_tx(&old_id);
    assert!(handle.engage());
    tctx.tmon.preempt_tx(&old_id).await.unwrap();
    tctx.records
        .load_record(&prepared, Requirement::ANY)
        .await
        .expect("preparation creates the collection record");

    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody
    );

    await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
    let mut reclaimed = false;
    for _ in 0..100 {
        let requirement = Requirement::after(tctx.timeline.currentness_barrier());
        if tctx
            .records
            .load_record(&prepared, requirement)
            .await
            .is_err()
        {
            reclaimed = true;
            break;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    assert!(reclaimed, "the prepared collection was not reclaimed");
    tm.end(&mut handle).await.unwrap();
}

// ADR-106: a directory lock CAS whose fence is in doubt too can still
// land. The pass keeps its owner operation unresolved, so the identity
// ends pinned as wounded, and GC keeps its record.
#[tokio::test(start_paused = true)]
async fn an_in_doubt_directory_lock_pins_the_identity() {
    let backend = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        backend.clone(),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([4; 16]));
    let mut handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("created").unwrap(),
                collection: created,
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        },
    );
    let id = *handle.id();
    backend.set_before({
        let parent = ObjectPath::CollectionRecord {
            collection: test_collection(),
        }
        .to_string();
        move |op| {
            let refused = matches!(op, BackendOp::WriteIf { path, .. } if *path == parent);
            let future: HookFuture = Box::pin(async move {
                if refused {
                    Err(glassdb_backend::BackendError::Unavailable("refused".into()))
                } else {
                    Ok(())
                }
            });
            future
        }
    });

    let committed = tm.commit(&mut handle).await;
    assert!(
        matches!(committed, Err(TransError::MutationInDoubt(_))),
        "{committed:?}"
    );
    backend.clear_before();
    let _ = tm.end(&mut handle).await;

    await_tx_status(&tctx, &id, TxCommitStatus::Wounded).await;
}

// The background acknowledgement also clears the drop intents and the
// topology freeze that the wounded identity installed.
#[tokio::test(start_paused = true)]
async fn a_background_wound_acknowledgement_clears_drop_intents() {
    let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        Arc::new(MemoryBackend::new()),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    assert!(
        tctx.records
            .create_record(&dropped, &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        tctx.nodes
            .create_root(&dropped, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let mut handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("dropped").unwrap(),
                collection: dropped.clone(),
                expected: Some(dropped.id()),
                op: CollectionOp::Drop,
            }],
            missing_collection: false,
        },
    );
    let old_id = *handle.id();
    tm.mon.begin_tx(&old_id);
    assert!(handle.engage());
    tm.collection_commit
        .fence(&old_id, &mut handle.collections)
        .await
        .unwrap();
    tctx.tmon.preempt_tx(&old_id).await.unwrap();

    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody
    );

    await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
    let mut cleared = false;
    for _ in 0..100 {
        let requirement = Requirement::after(tctx.timeline.currentness_barrier());
        let (root, _) = tctx.nodes.load_root(&dropped, requirement).await.unwrap();
        let (record, _) = tctx
            .records
            .load_record(&dropped, requirement)
            .await
            .unwrap();
        if root.locks().drop_intent().is_none() && record.topology_freeze().is_none() {
            cleared = true;
            break;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    assert!(cleared, "the drop intent or the topology freeze remained");
    tm.end(&mut handle).await.unwrap();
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

// ADR-065: a timed-out parallel acquisition asks its owner to make the old
// identity durably abort-side before it renews for serial acquisition.
#[tokio::test(start_paused = true)]
async fn deadlock_timeout_renews_before_serial_acquisition() {
    use crate::tlocker::LockOutcome;
    use std::time::Duration;
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    // An older holder takes the key's write lock and does not finalize.
    let holder = TxId::with_priority(0, b"holder");
    tctx.tmon.begin_tx(&holder);
    let held = tctx
        .locker
        .keys()
        .lock_at(
            &holder,
            &AccessSet::new(Vec::new(), vec![wa(&keyp, b"h")], Vec::new()),
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(
        matches!(held, LockOutcome::Locked(_)),
        "older holder should acquire its lock"
    );

    // A younger transaction wants the same key; it cannot wound the holder.
    // Drive its commit concurrently so we can observe it parked waiting.
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, b"a")], Vec::new()),
    );
    let id_before = *h.id();
    let tm2 = tm.clone();
    let committing = tokio::spawn(async move {
        let res = tm2.commit(&mut h).await;
        (h, res)
    });

    // The parallel wait times out. The algorithm retires the old identity
    // and continues under a renewed identity with serial acquisition.
    rt::sleep(MAX_DEADLOCK_TIMEOUT + Duration::from_secs(1)).await;
    assert!(!committing.is_finished());

    let old_status = tctx
        .tx_records
        .commit_status_at(&id_before, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(old_status.status(), Some(TxCommitStatus::Wounded));

    // The replacement commits after the older holder becomes abort-side.
    tctx.tmon.abort_owned_tx(&holder).await.unwrap();
    let (mut h, res) = committing.await.unwrap();
    assert_eq!(
        res.expect("renewed identity commits once the holder releases"),
        BodyDecision::ReturnOutcome
    );
    let renewed_id = *h.id();
    assert_ne!(renewed_id, id_before);
    assert!(!renewed_id.older(&id_before));
    assert!(!id_before.older(&renewed_id));
    assert_eq!(*h.id(), renewed_id);
    tm.end(&mut h).await.unwrap();
}

// A database can contain an unsafe singleton written by an older database instance or
// admitted under a former policy. While a transaction holds a lock on it, the
// singleton can still get smaller, so a create next to it waits for capacity. If
// capacity remains unavailable while the restructurer cannot relieve it, lock
// acquisition must report the bounded wait instead of retrying forever.
#[tokio::test(start_paused = true)]
async fn leaf_capacity_retry_episode_is_bounded() {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(384)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let (tm, tctx) = new_algo_with_policy(policy).await;

    let mut low = 0;
    let mut high = policy.content_limit() + 1;
    while low + 1 < high {
        let middle = low + (high - low) / 2;
        if policy.key_fits(&vec![b'a'; middle]) {
            low = middle;
        } else {
            high = middle;
        }
    }
    let first = vec![b'a'; low];
    let second = vec![b'z'; low];
    assert!(policy.key_fits(&first));
    assert!(policy.key_fits(&second));

    let writer = TxId::with_priority(1, b"old");
    let creator = TxId::with_priority(2, b"new");
    let mut create_entry = LeafEntry::new(second.clone());
    create_entry.replace_create_lock(creator);
    // The holder never ends, so the lock stays for the whole test.
    let unsafe_entry = |value_len| {
        let mut entry = LeafEntry::new(first.clone()).with_current(CurrentState::Inline {
            writer,
            value: Arc::from(vec![b'v'; value_len]),
        });
        entry.replace_write_lock(TxId::with_priority(1, b"holder"));
        entry
    };
    // The value is the shortest one with which the accepted second key
    // gets LeafFull.
    let value_len = (0..)
        .find(|&len| {
            Node::leaf(LeafBody::from_entries([
                unsafe_entry(len),
                create_entry.clone(),
            ]))
            .content_encoded_len()
                > policy.content_limit()
        })
        .unwrap();
    let unsafe_entry = unsafe_entry(value_len);
    assert!(!policy.entry_fits_split_budget(&unsafe_entry));
    assert!(
        Node::leaf(LeafBody::from_entries([unsafe_entry.clone()])).encoded_len()
            <= policy.node_max_bytes(),
        "the grandfathered singleton itself must remain storable"
    );

    let path = test_root_path();
    let loaded = tctx
        .nodes
        .load_leaf(
            &path,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([unsafe_entry]));
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());

    let key = logical_key(&second);
    let mut handle = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&key, b"value")], Vec::new()),
    );
    let started = rt::Instant::now();
    let error = tokio::time::timeout(
        MAX_LEAF_FULL_WAIT + Duration::from_secs(10),
        tm.commit(&mut handle),
    )
    .await
    .expect("the unchanged full leaf must produce a final result")
    .unwrap_err();
    assert!(
        started.elapsed() >= MAX_LEAF_FULL_WAIT,
        "the error must come after the bounded wait"
    );
    assert!(
        matches!(error, TransError::Other { .. }),
        "expected a stalled-capacity error, got {error:?}"
    );
    tm.end(&mut handle).await.unwrap();
}

#[tokio::test]
async fn a_key_that_no_node_can_hold_is_rejected_before_any_write() {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(384)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let (tm, tctx) = new_algo_with_policy(policy).await;
    let oversized = vec![b'a'; policy.content_limit()];
    assert!(!policy.key_fits(&oversized));

    let mut handle = begin_accesses(
        &tm,
        AccessSet::new(
            Vec::new(),
            vec![wa(&logical_key(&oversized), b"value")],
            Vec::new(),
        ),
    );
    let error = tm.commit(&mut handle).await.unwrap_err();
    assert!(
        matches!(error, TransError::InvalidInput(_)),
        "expected InvalidInput, got {error:?}"
    );
    let id = *handle.id();
    tm.end(&mut handle).await.unwrap();
    assert!(entry(&tctx, &oversized).await.is_none());
    // The key is rejected before the transaction writes anything.
    let record = tctx
        .tx_records
        .commit_status_at(&id, Requirement::ANY)
        .await
        .unwrap();
    assert!(
        record.observation.is_absent(),
        "the rejected transaction wrote its record"
    );
}

/// Controls a hook that makes a bounded number of leaf CASes miss.
struct FlakyCas {
    path: String,
    armed: std::sync::atomic::AtomicBool,
    remaining: std::sync::atomic::AtomicUsize,
    attempts: std::sync::Mutex<Vec<rt::Instant>>,
}

impl FlakyCas {
    fn wrap(inner: Arc<dyn Backend>, path: String, budget: usize) -> (Arc<HookBackend>, Arc<Self>) {
        let flaky = Arc::new(Self {
            path,
            armed: std::sync::atomic::AtomicBool::new(false),
            remaining: std::sync::atomic::AtomicUsize::new(budget),
            attempts: std::sync::Mutex::new(Vec::new()),
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let flaky = flaky.clone();
            move |op| {
                use std::sync::atomic::Ordering::SeqCst;
                let targeted = match op {
                    BackendOp::WriteIf { path, value, .. } if path == &flaky.path => {
                        Node::decode(value)
                            .ok()
                            .and_then(|node| node.as_leaf().cloned())
                            .is_some_and(|leaf| {
                                leaf.entries().any(|entry| !entry.lock_holders().is_empty())
                            })
                    }
                    _ => false,
                };
                let armed = targeted && flaky.armed.load(SeqCst);
                if armed {
                    flaky.attempts.lock().unwrap().push(rt::Instant::now());
                }
                let fail = armed
                    && flaky
                        .remaining
                        .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                        .is_ok();
                let result = if fail {
                    Err(glassdb_backend::BackendError::Precondition)
                } else {
                    Ok(())
                };
                let future: HookFuture = Box::pin(async move { result });
                future
            }
        });
        (backend, flaky)
    }

    fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn remaining(&self) -> usize {
        self.remaining.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn attempts(&self) -> Vec<rt::Instant> {
        self.attempts.lock().unwrap().clone()
    }
}

#[tokio::test(start_paused = true)]
async fn invalidated_read_replay_reports_an_earlier_internal_renewal() {
    let (backend, flaky) = FlakyCas::wrap(
        Arc::new(MemoryBackend::new()),
        test_root_path().to_string(),
        SERIAL_FALLBACK_AFTER * crate::leaf_coord::CAS_RETRIES,
    );
    let (algo, context) = new_algo_from_backend(backend).await;
    let key = logical_key(b"key");
    let external = vec![1; InlinePolicy::default().max_value_bytes + 1];
    commit_writes(&algo, vec![wa(&key, &external)]).await;
    let stale = do_read(&context, &key).await;
    commit_writes(&algo, vec![wa(&key, b"changed")]).await;
    flaky.arm();
    let mut handle = begin_accesses(
        &algo,
        AccessSet::new(vec![stale], vec![wa(&key, &external)], Vec::new()),
    );
    let old_id = *handle.id();
    assert_eq!(
        algo.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody,
    );
    assert_ne!(handle.id(), &old_id);
    assert_eq!(flaky.remaining(), 0);
    algo.end(&mut handle).await.unwrap();
}

// ADR-065: sustained completed parallel conflicts renew once before sorted
// serial acquisition. They do not replay the transaction body.
//
// Direct publication is disabled explicitly so this test genuinely
// exercises locked commit's renewed serial-fallback behaviour.
#[tokio::test(start_paused = true)]
async fn cas_contention_renews_before_serial_acquisition() {
    let retry = RetrySchedule {
        initial_interval: Duration::from_millis(10),
        max_interval: Duration::from_millis(20),
    };
    const ACQUISITION_RETRIES: usize = 8;
    let failures = ACQUISITION_RETRIES * crate::leaf_coord::CAS_RETRIES;
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, flaky) = FlakyCas::wrap(mem, test_root_path().to_string(), failures);
    Engine::prepare_permanent_collection(backend.as_ref(), TEST_DB)
        .await
        .unwrap();
    let mut config = EngineConfig::default();
    config.set_cache_size(1024);
    config.set_retry_timing(crate::retry_timing::RetryTiming::uniform(retry));
    config.set_inline_policy(InlinePolicy::none());
    let status_backend = backend.clone();
    let engine = Engine::open(
        TEST_DB,
        DatabaseId::from_bytes([7; 16]),
        Arc::new(StatsBackend::new(backend)),
        config,
    )
    .await
    .unwrap();
    let keyp = logical_key(b"k");
    let keyp2 = logical_key(b"k2");

    // Seed the keys over a clean connection so their nodes exist (the lock
    // CAS is then a `write_if`, the thing we fault).
    let mut seed = engine.begin_transaction(
        AccessSet::new(
            Vec::new(),
            vec![wa(&keyp, b"v1"), wa(&keyp2, b"v1")],
            Vec::new(),
        ),
        CatalogAccesses::default(),
    );
    engine.commit(&mut seed).await.unwrap();
    engine.end(&mut seed).await.unwrap();

    flaky.arm();
    let mut h = engine.begin_transaction(
        AccessSet::new(
            Vec::new(),
            vec![wa(&keyp, b"v2"), wa(&keyp2, b"v2")],
            Vec::new(),
        ),
        CatalogAccesses::default(),
    );
    let id_before = *h.id();
    let outcome = engine
        .commit(&mut h)
        .await
        .expect("serial fallback commits after contention clears");
    assert_eq!(outcome, BodyDecision::ReturnOutcome);
    assert_ne!(*h.id(), id_before);
    let status_objects = CachedStore::new(status_backend.clone(), 1024, Timeline::new(), None);
    let status_records = TxRecordStore::new(status_objects.clone(), test_db_prefix());
    let old_status = status_records
        .commit_status_at(&id_before, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(old_status.status(), Some(TxCommitStatus::Aborted));
    engine.end(&mut h).await.unwrap();

    // The whole budget was consumed, so the transaction did exhaust the
    // serial CAS budget (the `Conflict` path), not merely time out in
    // parallel acquisition.
    assert_eq!(flaky.remaining(), 0, "expected sustained CAS contention");
    let attempts = flaky.attempts();
    assert!(attempts.len() > failures);
    let acquisition_gaps: Vec<_> = (1..=ACQUISITION_RETRIES)
        .map(|round| {
            let next = round * crate::leaf_coord::CAS_RETRIES;
            attempts[next].duration_since(attempts[next - 1])
        })
        .collect();
    assert!(
        acquisition_gaps[0] >= Duration::from_millis(5)
            && acquisition_gaps[0] <= Duration::from_millis(16),
        "configured initial acquisition delay was {:?}",
        acquisition_gaps[0]
    );
    for delay in &acquisition_gaps[ACQUISITION_RETRIES - 2..] {
        assert!(
            *delay >= Duration::from_millis(10) && *delay <= Duration::from_millis(31),
            "configured capped acquisition delay was {delay:?}"
        );
    }
    // It still committed: the nodes point at our writer with no live lock.
    // An engine with an empty cache reads them from the backend.
    let observer = Engine::open(
        TEST_DB,
        DatabaseId::from_bytes([8; 16]),
        Arc::new(StatsBackend::new(status_backend)),
        EngineConfig::default(),
    )
    .await
    .unwrap();
    for key in [&keyp, &keyp2] {
        let read = observer.body_reader(None).read(key).await.unwrap();
        assert_eq!(read.value.unwrap().value.as_ref(), b"v2");
    }
    observer.shutdown().await;
    engine.shutdown().await;
    status_objects.shutdown().await;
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

// Transaction nodes use two symbols from the same alphabet as path type
// markers. In particular, a transaction can live under `/_t/_/n/`; path
// substring checks would mistake its object create for a standalone-node
// write and make commit-path counts depend on random transaction entropy.
#[test]
fn write_counts_parses_transaction_prefix_named_like_node() {
    let id = TxId::with_priority(0, &[0x97, 0x30]);
    let path = ObjectPath::Transaction {
        db_prefix: test_db_prefix(),
        id,
    }
    .to_string();
    assert!(path.contains("/_t/_/n/"), "test id mapped to {path:?}");
    let log = Arc::new(std::sync::Mutex::new(vec![OpRecord {
        op: "write_if_not_exists",
        path,
        args: Vec::new(),
    }]));

    let counts = write_counts(&log);
    assert_eq!(counts.leaf, 0);
    assert_eq!(counts.tx, 1);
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

#[tokio::test]
async fn locked_rw_commit_reuses_cached_leaf() {
    let (tm, tctx, log) = new_recording_algo_big_cache().await;
    let key = logical_key(b"key");
    commit_writes(&tm, vec![wa(&key, b"initial")]).await;
    let read = do_read(&tctx, &key).await;
    // This value requires locked commit, including lock acquisition,
    // post-lock validation, and write-back.
    let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut handle = begin_accesses(
        &tm,
        AccessSet::new(vec![read], vec![wa(&key, &value)], Vec::new()),
    );

    log.lock().unwrap().clear();
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    tm.end(&mut handle).await.unwrap();
    let writes = write_counts(&log);
    assert_eq!(writes.leaf, 2);
    assert_eq!(writes.tx, 1);
    assert_eq!(leaf_reads(&log), (0, 0));
    let (actual, _) = read_outcome(&tctx, &key).await.into_parts();
    assert_eq!(actual.unwrap().value.as_ref(), value);
}

#[tokio::test]
async fn readonly_validates() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
    let r = do_read(&tctx, &keyp).await;

    let mut h = begin_accesses(&tm, AccessSet::new(vec![r], Vec::new(), Vec::new()));
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();
}

#[tokio::test]
async fn opaque_point_read_evidence_tracks_validation() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    commit_writes(&tm, vec![wa(&keyp, b"v1")]).await;

    let outcome = read_outcome(&tctx, &keyp).await;
    let (_, evidence) = outcome.into_parts();
    let accesses = AccessSet::new(
        vec![ReadAccess::new(keyp.clone(), evidence)],
        Vec::new(),
        Vec::new(),
    );

    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap(),
        "opaque evidence accepts its current value"
    );

    let (peer, _peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
    commit_writes(&peer, vec![wa(&keyp, b"v2")]).await;
    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        !tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap(),
        "opaque evidence rejects a superseded value"
    );
}

#[tokio::test]
async fn unmarked_absence_validates_representation_churn_but_not_membership_aba() {
    let (tm, tctx) = new_algo().await;
    let key = logical_key(b"missing");
    let read = do_read(&tctx, &key).await;
    assert!(read.validates(None, 0));
    assert!(!read.validates(None, 1));
    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());

    let barrier = tctx.timeline.currentness_barrier();
    let loaded = tctx
        .nodes
        .load_leaf(&test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([LeafEntry::new(b"other")
        .with_current(CurrentState::Tombstone {
            writer: TxId::with_priority(1, b"representation"),
        })]));
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
    assert!(
        tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap(),
        "representing an unrelated absence does not change membership"
    );

    let barrier = tctx.timeline.currentness_barrier();
    let loaded = tctx
        .nodes
        .load_leaf(&test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::new());
    let mut locks = edit.locks().clone();
    locks.advance_membership_generation();
    locks.advance_membership_generation();
    edit.set_locks(locks);
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
    assert!(
        !tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap(),
        "create-delete-reclaim returning to unmarked absence changes its generation"
    );
}

#[tokio::test]
async fn tombstone_read_is_invalidated_when_its_exact_marker_is_reclaimed() {
    let (tm, tctx) = new_algo().await;
    let key = logical_key(b"deleted");
    let writer = TxId::with_priority(1, b"deleter");
    let loaded = tctx
        .nodes
        .load_leaf(&test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([
        LeafEntry::new(b"deleted").with_current(CurrentState::Tombstone { writer })
    ]));
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());

    let read = do_read(&tctx, &key).await;
    assert!(read.validates(Some(&writer), 0));
    assert!(read.validates(Some(&writer), 1));
    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());
    let barrier = tctx.timeline.currentness_barrier();

    let external_timeline = Timeline::new();
    let external = NodeStore::new(
        CachedStore::new(
            tctx.backend.clone(),
            1 << 20,
            external_timeline.clone(),
            None,
        ),
        std::num::NonZeroUsize::MIN,
    );
    let loaded = external
        .load_leaf(
            &test_root_path(),
            Requirement::after(external_timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::new());
    assert!(external.commit_leaf(edit).await.unwrap().is_applied());

    assert!(
        !tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn readonly_replay_locks_its_complete_point_read_set() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"a");
    let kb = logical_key(b"b");

    commit_writes(&tm2, vec![wa(&ka, b"a1"), wa(&kb, b"b1")]).await;
    let ra = do_read(&tctx, &ka).await;
    let rb = do_read(&tctx, &kb).await;
    commit_writes(&tm2, vec![wa(&ka, b"a2")]).await;

    // Each failed optimistic validation leaves no lock. Only the last one
    // of the bound escalates the replays to locked validation.
    let mut h = begin_accesses(&tm, AccessSet::default());
    for failures in 1..=LOCKED_READS_AFTER {
        tm.reset(
            &mut h,
            AccessSet::new(vec![ra.clone(), rb.clone()], Vec::new(), Vec::new()),
        );
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
        assert_eq!(h.should_lock_reads(), failures == LOCKED_READS_AFTER);
        for key in [b"a".as_slice(), b"b"] {
            assert_eq!(
                entry(&tctx, key).await.unwrap().lock_type(),
                LockType::None,
                "failed optimistic validation must not lock"
            );
        }
    }

    // The replay re-reads, then its locked validation acquires locks for the
    // complete fresh read set before deciding whether it can commit.
    let ra = do_read(&tctx, &ka).await;
    let rb = do_read(&tctx, &kb).await;
    tm.reset(&mut h, AccessSet::new(vec![ra, rb], Vec::new(), Vec::new()));
    tm.commit(&mut h).await.unwrap();
    let record = tctx
        .tx_records
        .get_at(h.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    for key in [ka, kb] {
        assert!(record.locks.contains(&TxLock::Key {
            key,
            typ: LockType::Read,
        }));
    }
}

#[tokio::test]
async fn readonly_after_delete_not_found() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
    let deleted_by = *commit_writes(&tm, vec![wdel(&keyp)]).await.id();

    // A read now resolves to not-found.
    let r = do_read(&tctx, &keyp).await;
    assert!(r.validates(Some(&deleted_by), 0));
    let mut h = begin_accesses(&tm, AccessSet::new(vec![r], Vec::new(), Vec::new()));
    tm.commit(&mut h).await.unwrap();
}

#[tokio::test]
async fn delete_round_trips() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
    let r = do_read(&tctx, &keyp).await;
    let mut h = begin_accesses(&tm, AccessSet::new(vec![r], vec![wdel(&keyp)], Vec::new()));
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();

    let e = entry(&tctx, b"k").await.unwrap();
    assert!(e.current.is_tombstone());
    let r = do_read(&tctx, &keyp).await;
    assert!(r.validates(Some(h.id()), 0));
}

#[tokio::test]
async fn multi_key_commit() {
    let (tm, tctx) = new_algo().await;
    let k1 = logical_key(b"k1");
    let k2 = logical_key(b"k2");

    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&k1, b"v1"), wa(&k2, b"v2")], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();

    assert!(entry(&tctx, b"k1").await.unwrap().exists());
    assert!(entry(&tctx, b"k2").await.unwrap().exists());
}

// Installs live committed current states for `keys` directly in the collection's
// root leaf `_r` (no lock holders or pending write-back), giving scan tests a
// stable membership baseline.
async fn seed_live_keys(tctx: &Tctx, keys: &[&[u8]]) {
    let path = test_root_path();
    let loaded = tctx
        .nodes
        .load_leaf(
            &path,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: std::collections::BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|e| (e.key.clone(), e))
        .collect();
    for (i, k) in keys.iter().enumerate() {
        let w = TxId::with_priority((i as u64) + 1, b"seed");
        entries.insert(
            k.to_vec(),
            LeafEntry::new(*k).with_current(CurrentState::External { writer: w }),
        );
    }
    let leaf = LeafBody::from_entries(entries.into_values());
    let mut edit = loaded.into_edit();
    edit.set_entries(leaf);
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
}

// Builds a read-only listing transaction's [`AccessSet`] from a fresh scan of the
// test collection, returning the scan's live keys alongside so a test can
// assert on the snapshot and later re-validate the same coverage.
async fn scan_accesses_for_range(
    tctx: &Tctx,
    range: ScanRange,
    writes: Vec<WriteAccess>,
) -> (AccessSet, Vec<Vec<u8>>) {
    let resolver = KeyResolver::new(
        TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(tctx.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let scan = resolver
        .scan_keys(&test_collection(), &range, &[], None, None)
        .await
        .unwrap();
    let keys = scan.keys().to_vec();
    let access = scan.into_access(test_collection(), range, Vec::new());
    let accesses = AccessSet::new(Vec::new(), writes, vec![access]);
    (accesses, keys)
}

async fn scan_accesses(tctx: &Tctx) -> (AccessSet, Vec<Vec<u8>>) {
    scan_accesses_for_range(tctx, ScanRange::all(), Vec::new()).await
}

#[tokio::test]
async fn opaque_scan_evidence_tracks_validation() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"c"]).await;

    let range = ScanRange::all();
    let resolver = KeyResolver::new(
        TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(tctx.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let result = resolver
        .scan_keys(&test_collection(), &range, &[], None, None)
        .await
        .unwrap();
    let accesses = AccessSet::new(
        Vec::new(),
        Vec::new(),
        vec![result.into_access(test_collection(), range, Vec::new())],
    );

    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap(),
        "opaque evidence accepts its current membership"
    );

    commit_writes(&tm, vec![wa(&logical_key(b"b"), b"1")]).await;
    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        !tm.validator
            .validate(&accesses, ValidationContext::Optimistic, barrier)
            .await
            .unwrap(),
        "opaque evidence rejects a changed membership"
    );
}

// ADR-031 phantom prevention: a listing whose covered leaves are unchanged
// commits, but one whose leaf a concurrent create mutated (bumping the leaf
// generation) fails validation and must replay the body — so the create can never appear
// as a phantom inside an already-validated snapshot.
#[tokio::test]
async fn scan_detects_racing_create() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"c"]).await;

    let (accesses, keys) = scan_accesses(&tctx).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"c".to_vec()]);

    // No concurrent change: the listing validates and commits.
    tctx.locker.stats_and_reset();
    let mut h = begin_accesses(&tm, accesses.clone());
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();
    assert_eq!(tctx.locker.stats_and_reset().calls, 0);

    // A create between the scan and (re-)validation bumps the covered leaf.
    commit_writes(&tm, vec![wa(&logical_key(b"b"), b"1")]).await;

    let mut stale = begin_accesses(&tm, AccessSet::default());
    for failures in 1..=LOCKED_READS_AFTER {
        tm.reset(&mut stale, accesses.clone());
        assert_eq!(
            tm.commit(&mut stale).await.unwrap(),
            BodyDecision::ReplayBody
        );
        assert_eq!(
            stale.should_lock_reads(),
            failures == LOCKED_READS_AFTER,
            "scan body replays escalate to read locks at the bound"
        );
    }

    // The body replay computes a fresh page, then commits through locked commit.
    let (fresh, keys) = scan_accesses(&tctx).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    tm.reset(&mut stale, fresh);
    tctx.locker.stats_and_reset();
    tm.commit(&mut stale).await.unwrap();
    assert!(tctx.locker.stats_and_reset().calls >= 1);
    let record = tctx
        .tx_records
        .get_at(stale.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert!(record.locks.iter().any(|lock| matches!(
        lock,
        TxLock::Membership {
            typ: LockType::Read,
            ..
        }
    )));
    tm.end(&mut stale).await.unwrap();
}

#[tokio::test]
async fn scan_rechecks_pending_membership_holder_that_commits() {
    let (tm, tctx) = new_algo().await;
    let key_path = logical_key(b"new");
    let holder = TxId::with_priority(1, b"holder");
    tctx.tmon.begin_tx(&holder);
    let holder_data = AccessSet::new(Vec::new(), vec![wa(&key_path, b"value")], Vec::new());
    let locked = match tctx
        .locker
        .keys()
        .lock_at(
            &holder,
            &holder_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(locked) => locked,
        LockOutcome::Conflict => panic!("holder lock conflicted"),
        LockOutcome::LeafFull => panic!("holder leaf unexpectedly full"),
        LockOutcome::InDoubt => panic!("holder lock unexpectedly in doubt"),
    };

    // The scan observes the pending create as absent and records its
    // membership holder as a status dependency.
    let (scan, keys) = scan_accesses(&tctx).await;
    assert!(keys.is_empty());

    // Commit only the transaction record: membership_generation is unchanged
    // until write-back, so the dependency is what must reject validation.
    let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
    record.locks = locked.locked_paths();
    record.writes.push(TxWrite {
        key: key_path,
        value: Arc::from(b"value".as_slice()),
        deleted: false,
    });
    tctx.tmon.commit_tx(record).await.unwrap();

    let mut stale = begin_accesses(&tm, scan);
    assert_eq!(
        tm.commit(&mut stale).await.unwrap(),
        BodyDecision::ReplayBody
    );
}

#[tokio::test]
async fn scan_with_write_records_predicate_locks() {
    let (tm, tctx) = new_algo().await;
    let key_path = logical_key(b"a");
    seed_live_keys(&tctx, &[b"a"]).await;
    let (accesses, _) =
        scan_accesses_for_range(&tctx, ScanRange::all(), vec![wa(&key_path, b"updated")]).await;

    let mut handle = begin_accesses(&tm, accesses);
    tm.commit(&mut handle).await.unwrap();
    let record = tctx
        .tx_records
        .get_at(handle.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert!(record.locks.contains(&TxLock::Key {
        key: key_path,
        typ: LockType::Write,
    }));
    let leaf = LeafRef::root(test_collection());
    assert!(record.locks.contains(&TxLock::Membership {
        leaf,
        typ: LockType::Read,
    }));
}

#[tokio::test]
async fn limited_scan_retry_expands_its_locked_frontier() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"b", b"m", b"z"]).await;
    split_root_in_place(&tctx).await;

    let range = ScanRange {
        start: Vec::new(),
        start_exclusive: false,
        end: None,
        limit: Some(2),
    };
    let (stale, keys) = scan_accesses_for_range(
        &tctx,
        range.clone(),
        vec![wa(&logical_key(b"a"), b"updated")],
    )
    .await;
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(stale.range_scans()[0].frontier(), Some(b"b".as_slice()));

    // Removing the old frontier means the refreshed two-key page reaches
    // into S1. The first locked validation only owns S0 and must retry.
    commit_writes(&tm, vec![wdel(&logical_key(b"b"))]).await;
    let mut handle = begin_accesses(&tm, stale);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody
    );

    // The body replays while S0 stays locked. Its new frontier is `m`, so
    // the next validation adds S1 before committing.
    let (fresh, keys) =
        scan_accesses_for_range(&tctx, range, vec![wa(&logical_key(b"a"), b"updated")]).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"m".to_vec()]);
    assert_eq!(fresh.range_scans()[0].frontier(), Some(b"m".as_slice()));
    tm.reset(&mut handle, fresh);
    tm.commit(&mut handle).await.unwrap();

    let record = tctx
        .tx_records
        .get_at(handle.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    for node_id in [test_node_id(0), test_node_id(1)] {
        assert!(record.locks.contains(&TxLock::Membership {
            leaf: LeafRef::node(test_collection(), node_id),
            typ: LockType::Read,
        }));
    }
    tm.end(&mut handle).await.unwrap();
}

// ADR-032 phantom prevention: a delete bumps the covered leaf's membership
// generation, so an earlier scan fails re-validation.
#[tokio::test]
async fn scan_detects_racing_delete() {
    let (tm, tctx) = new_algo().await;
    let bp = logical_key(b"b");
    seed_live_keys(&tctx, &[b"a", b"b"]).await;

    let (accesses, keys) = scan_accesses(&tctx).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);

    commit_writes(&tm, vec![wdel(&bp)]).await;

    let mut stale = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut stale).await.unwrap(),
        BodyDecision::ReplayBody
    );
}

// A pure split changes physical coverage but not logical membership. The
// fallback re-resolves the page and accepts it without a false retry.
#[tokio::test]
async fn scan_accepts_concurrent_split_with_unchanged_membership() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"m"]).await;

    let (accesses, _keys) = scan_accesses(&tctx).await;

    // Grow the tree in place: rewrite `_r` from its single leaf into an index
    // root pointing at two fresh leaves (the shape the background
    // restructurer produces), so the covered leaf set is no longer just `_r`.
    split_root_in_place(&tctx).await;

    let mut stable = begin_accesses(&tm, accesses);
    tm.commit(&mut stable).await.unwrap();
    tm.end(&mut stable).await.unwrap();
}

#[tokio::test]
async fn locked_scan_uses_current_coverage_after_a_peer_split() {
    for insert in [false, true] {
        let (tm, tctx) =
            new_algo_from_backend_with_cache(Arc::new(MemoryBackend::new()), 1 << 20).await;
        commit_writes(
            &tm,
            vec![wa(&logical_key(b"a"), b"a0"), wa(&logical_key(b"m"), b"m0")],
        )
        .await;
        let (accesses, keys) = scan_accesses_for_range(
            &tctx,
            ScanRange::all(),
            vec![wa(&logical_key(b"a"), b"updated")],
        )
        .await;
        assert_eq!(keys, [b"a".to_vec(), b"m".to_vec()]);

        // The peer leaves this instance's cached root and the body's scan
        // coverage unchanged. Acquisition must discover both new leaves.
        let (peer, peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
        split_root_in_place(&peer_ctx).await;
        if insert {
            commit_writes(&peer, vec![wa(&logical_key(b"z"), b"new")]).await;
        }

        let mut handle = begin_accesses(&tm, accesses);
        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            if insert {
                BodyDecision::ReplayBody
            } else {
                BodyDecision::ReturnOutcome
            },
            "logical scan validation must distinguish a split from a phantom"
        );
        if !insert {
            let observed = tctx
                .tx_records
                .get_at(handle.id(), Requirement::ANY)
                .await
                .unwrap();
            let record = observed.value().unwrap();
            for node_id in [test_node_id(0), test_node_id(1)] {
                assert!(record.locks.contains(&TxLock::Membership {
                    leaf: LeafRef::node(test_collection(), node_id),
                    typ: LockType::Read,
                }));
            }
        }
        tm.end(&mut handle).await.unwrap();
        let (value, _) = read_outcome(&tctx, &logical_key(b"a")).await.into_parts();
        assert_eq!(
            value.unwrap().value.as_ref(),
            if insert {
                b"a0".as_slice()
            } else {
                b"updated".as_slice()
            }
        );
    }
}

// ADR-032 says a split is caught by the covered-leaf-set change, not by the
// membership generation, which a split never bumps. The locked shortcut compares
// the exact observed leaf state instead of that generation, and a split rewrites
// the leaf it shrinks. So a create in the leaf a split produced — a leaf no
// coverage entry names — still forces logical re-resolution of the page.
#[tokio::test]
async fn locked_scan_detects_a_create_in_a_leaf_a_peer_split_produced() {
    use glassdb_storage::Node;
    let (tm, tctx) = new_algo().await;
    let (_, s1_id) = seed_two_leaf_tree(&tctx).await;
    let s2_id = test_node_id(2);
    let seed = TxId::with_priority(1, b"seed");

    // The write makes commit validate the scan while holding its own locks.
    let (accesses, keys) = scan_accesses_for_range(
        &tctx,
        ScanRange::all(),
        vec![wa(&logical_key(b"a"), b"updated")],
    )
    .await;
    assert_eq!(
        keys,
        vec![b"a".to_vec(), b"c".to_vec(), b"m".to_vec(), b"p".to_vec()]
    );

    // A peer splits the covered leaf S1(m,p) into S1(m | high "p") -> S2(p).
    // S1 keeps its path, so it stays in this transaction's lock cover; only
    // its state changes. The parent separator may lag (ADR-031), because the
    // right-link carries the scan to S2 either way.
    let entry =
        |key: &[u8]| LeafEntry::new(key).with_current(CurrentState::External { writer: seed });
    tctx.nodes
        .store_node(
            &test_collection(),
            &s2_id,
            &Node::leaf(LeafBody::from_entries([entry(b"p")])),
            None,
        )
        .await
        .unwrap();
    let (_, s1_ver) = tctx
        .nodes
        .load_node(
            &test_collection(),
            &s1_id,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    tctx.nodes
        .store_node(
            &test_collection(),
            &s1_id,
            &Node::leaf(LeafBody::from_entries([entry(b"m")]))
                .with_high_key(Some(b"p".to_vec()))
                .with_right_sibling(Some(s2_id)),
            Some(&s1_ver),
        )
        .await
        .unwrap();

    // A peer then creates `z` in S2. It bumps only S2's membership generation,
    // which no coverage entry of the earlier scan carries.
    let (s2, s2_ver) = tctx
        .nodes
        .load_node(
            &test_collection(),
            &s2_id,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: Vec<LeafEntry> = s2.as_leaf().unwrap().entries().cloned().collect();
    let creator = TxId::with_priority(2, b"phantom");
    entries.push(LeafEntry::new(b"z").with_current(CurrentState::External { writer: creator }));
    let mut new_s2 = Node::leaf(LeafBody::from_entries(entries));
    new_s2.locks_mut().add_membership_writer(creator);
    new_s2.locks_mut().remove_membership_holder(&creator);
    tctx.nodes
        .store_node(&test_collection(), &s2_id, &new_s2, Some(&s2_ver))
        .await
        .unwrap();

    let mut handle = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody,
        "a create in the split's new leaf is a phantom the scan must not miss"
    );
    tm.end(&mut handle).await.unwrap();
}

// ADR-032 boundary protection: on a multi-leaf tree a full scan covers every
// leaf including the endpoints, so a membership change in the final leaf
// invalidates the scan.
#[tokio::test]
async fn scan_detects_boundary_membership_change() {
    let (tm, tctx) = new_algo().await;
    let (_, s1_id) = seed_two_leaf_tree(&tctx).await;

    let (accesses, keys) = scan_accesses(&tctx).await;
    assert_eq!(
        keys,
        vec![b"a".to_vec(), b"c".to_vec(), b"m".to_vec(), b"p".to_vec()]
    );

    // Append a key past the current maximum: it lands in the last covered
    // leaf S1, bumping its membership generation.
    let (s1, s1_observation) = tctx
        .nodes
        .load_node(
            &test_collection(),
            &s1_id,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: Vec<LeafEntry> = s1.as_leaf().unwrap().entries().cloned().collect();
    entries.push(LeafEntry::new(b"z").with_current(CurrentState::External {
        writer: TxId::with_priority(2, b"boundary"),
    }));
    let mut new_s1 = Node::leaf(LeafBody::from_entries(entries));
    let membership_writer = TxId::with_priority(2, b"membership");
    new_s1.locks_mut().add_membership_writer(membership_writer);
    new_s1
        .locks_mut()
        .remove_membership_holder(&membership_writer);
    tctx.nodes
        .store_node(&test_collection(), &s1_id, &new_s1, Some(&s1_observation))
        .await
        .unwrap();

    let mut stale = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut stale).await.unwrap(),
        BodyDecision::ReplayBody
    );
}

// Replaces the test collection's root leaf with a two-level tree: an index
// root over S0(a,c | high "m") -> S1(m,p), chained by right-sibling.
// Returns both leaf IDs.
async fn seed_two_leaf_tree(tctx: &Tctx) -> (NodeId, NodeId) {
    use glassdb_storage::{IndexNode, Node};
    let s0_id = test_node_id(0);
    let s1_id = test_node_id(1);

    let leaf = |ks: &[&[u8]], high: Option<&[u8]>, right: Option<NodeId>| {
        Node::leaf(LeafBody::from_entries(ks.iter().map(|k| {
            LeafEntry::new(*k).with_current(CurrentState::External {
                writer: TxId::with_priority(1, b"seed"),
            })
        })))
        .with_high_key(high.map(<[u8]>::to_vec))
        .with_right_sibling(right)
    };
    tctx.nodes
        .store_node(
            &test_collection(),
            &s0_id,
            &leaf(&[b"a", b"c"], Some(b"m"), Some(s1_id)),
            None,
        )
        .await
        .unwrap();
    tctx.nodes
        .store_node(
            &test_collection(),
            &s1_id,
            &leaf(&[b"m", b"p"], None, None),
            None,
        )
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([
        (b"".to_vec(), s0_id),
        (b"m".to_vec(), s1_id),
    ]));
    let cur = tctx
        .nodes
        .load_leaf(
            &test_root_path(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    tctx.nodes
        .store_root(&test_collection(), &root, cur.observation())
        .await
        .unwrap();
    (s0_id, s1_id)
}

// Rewrites the test collection's root `_r` (a single leaf holding `a`,`m`)
// into a two-level tree: an index root over leaf `S0` (a) and `S1` (m),
// chained by right-sibling. A CAS on `_r` makes this the topology-growth
// linearization point, mirroring the in-place root split (ADR-031).
async fn split_root_in_place(tctx: &Tctx) {
    use glassdb_storage::{IndexNode, Node};
    let s0_id = test_node_id(0);
    let s1_id = test_node_id(1);

    let loaded = tctx
        .nodes
        .load_leaf(
            &test_root_path(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let entries: Vec<LeafEntry> = loaded.entries().entries().cloned().collect();
    let (lower, upper): (Vec<_>, Vec<_>) = entries
        .into_iter()
        .partition(|e| e.key.as_slice() < b"m".as_slice());

    let s0 = Node::leaf(LeafBody::from_entries(lower))
        .with_high_key(Some(b"m".to_vec()))
        .with_right_sibling(Some(s1_id));
    tctx.nodes
        .store_node(&test_collection(), &s0_id, &s0, None)
        .await
        .unwrap();
    let s1 = Node::leaf(LeafBody::from_entries(upper));
    tctx.nodes
        .store_node(&test_collection(), &s1_id, &s1, None)
        .await
        .unwrap();

    let root = Node::index(IndexNode::from_children([
        (b"".to_vec(), s0_id),
        (b"m".to_vec(), s1_id),
    ]));
    assert!(
        tctx.nodes
            .store_root(&test_collection(), &root, loaded.observation())
            .await
            .unwrap(),
        "root split CAS must win"
    );
}

// Instance `b` caches the absence of four collections, and instance `a`
// then creates them. A commit, a point read, and a scan on `b` read past
// the cached absence, so they do not report a dropped collection.
#[tokio::test]
async fn transaction_path_reads_past_a_cached_absence() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    // The cache must keep the absences.
    let (algo, b) = new_algo_from_backend_with_cache(backend.clone(), 1 << 20).await;
    let collection = |byte| CollectionAddress::new(TEST_DB, CollectionId::from_bytes([byte; 16]));
    let (written, written_twice, read, scanned) =
        (collection(7), collection(8), collection(9), collection(10));
    let all = [&written, &written_twice, &read, &scanned];
    for collection in all {
        assert!(matches!(
            b.records.load_record(collection, Requirement::ANY).await,
            Err(StorageError::NotFound)
        ));
        let root = b
            .nodes
            .reads()
            .load_root_state(collection, Requirement::ANY)
            .await;
        assert!(root.unwrap().is_absent());
    }
    let (_creator, a) = new_algo_from_backend(backend).await;
    for collection in all {
        let record = CollectionRecord::new();
        assert!(a.records.create_record(collection, &record).await.unwrap());
        let root = Node::leaf(LeafBody::new());
        assert!(a.nodes.create_root(collection, &root).await.unwrap());
    }

    commit_writes(&algo, vec![wa(&LogicalKey::new(written, b"k"), b"v")]).await;
    commit_writes(
        &algo,
        vec![
            wa(&LogicalKey::new(written_twice.clone(), b"k1"), b"v"),
            wa(&LogicalKey::new(written_twice, b"k2"), b"v"),
        ],
    )
    .await;
    let outcome = read_outcome(&b, &LogicalKey::new(read, b"k")).await;
    assert!(outcome.value.is_none());
    let resolver = KeyResolver::new(
        TreeRouter::new(b.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(b.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let body =
        crate::reader::BodyReader::new(resolver, b.timeline.clone(), RetrySchedule::default());
    body.scan(&scanned, &ScanRange::all(), &[]).await.unwrap();
}
