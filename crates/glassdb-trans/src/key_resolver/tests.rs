use super::*;

use std::collections::BTreeMap;
use std::sync::Arc;

use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{OpLog, RecordingBackend};
use glassdb_concurr::{Background, RetrySchedule};
use glassdb_data::{CollectionId, DbPrefix, NodeId, ObjectPath};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{
    CachedStore, CurrentState, IndexNode, LeafBody, LeafEntry, Node, NodeStore, Timeline,
    TreeRouter,
};

use crate::RetryTiming;
use crate::monitor::Monitor;
use crate::reader::Reader;

const DB: &str = "db";
fn collection() -> CollectionAddress {
    CollectionAddress::root(DB)
}

fn root_path() -> ObjectPath {
    ObjectPath::TreeRoot {
        collection: collection(),
    }
}

fn logical_key(key: &[u8]) -> LogicalKey {
    LogicalKey::new(collection(), key)
}

fn missing_collection() -> CollectionAddress {
    CollectionAddress::new(DB, CollectionId::from_bytes([1; 16]))
}

// A resolver over `backend` with its own fresh cache, so it starts cold,
// paired with the monitor backing it (a clone, sharing its caches) so a test
// can commit holder values the resolver then help-forwards. The returned
// `Background` must be kept alive for the monitor's lifetime.
async fn resolver_over(
    backend: Arc<dyn Backend>,
) -> (KeyResolver, Monitor, Timeline, Arc<Background>) {
    let timeline = Timeline::new();
    let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
    let tx_records = TxRecordStore::new(objects.clone(), DbPrefix::try_from(DB).unwrap());
    let bg = Arc::new(Background::new());
    let mon = Monitor::with_config(
        tx_records,
        timeline.clone(),
        Arc::downgrade(&bg),
        RetryTiming::uniform(RetrySchedule::default()),
        crate::monitor::ProtocolTiming::default(),
        crate::gc_hints::GcHints::default(),
    );
    let nodes = NodeStore::new(objects, std::num::NonZeroUsize::MIN);
    nodes
        .create_root(&collection(), &Node::leaf(LeafBody::new()))
        .await
        .unwrap();
    let state = KeyStateResolver::new(mon.clone());
    (
        KeyResolver::new(
            TreeRouter::new(nodes.clone(), std::num::NonZeroUsize::MIN),
            state,
            std::num::NonZeroUsize::MIN,
        ),
        mon,
        timeline,
        bg,
    )
}

struct TestStore {
    nodes: NodeStore,
    timeline: Timeline,
}

impl std::ops::Deref for TestStore {
    type Target = NodeStore;

    fn deref(&self) -> &Self::Target {
        &self.nodes
    }
}

async fn store_over(backend: Arc<dyn Backend>) -> TestStore {
    let timeline = Timeline::new();
    let nodes = NodeStore::new(
        CachedStore::new(backend, 1 << 20, timeline.clone(), None),
        std::num::NonZeroUsize::MIN,
    );
    nodes
        .create_root(&collection(), &Node::leaf(LeafBody::new()))
        .await
        .unwrap();
    TestStore { nodes, timeline }
}

async fn effective_writer(resolver: &KeyResolver, key: &LogicalKey) -> Option<TxId> {
    resolver
        .resolve_key(key, Requirement::ANY)
        .await
        .unwrap()
        .0
        .writer
}

// Installs a committed current state for `key` directly in the collection's leaf
// `_r` (no lock holders), so the entry resolves to `writer` regardless of
// whether that writer recorded a live value or tombstone.
async fn seed_writer(store: &TestStore, key: &[u8], writer: &TxId, deleted: bool) {
    let path = root_path();
    let loaded = store
        .load_leaf(
            &path,
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|e| (e.key.clone(), e))
        .collect();
    let current = if deleted {
        CurrentState::Tombstone { writer: *writer }
    } else {
        CurrentState::External { writer: *writer }
    };
    entries.insert(key.to_vec(), LeafEntry::new(key).with_current(current));
    let new_leaf = LeafBody::from_entries(entries.into_values());
    let mut edit = loaded.into_edit();
    edit.set_entries(new_leaf);
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());
}

// Installs an inline committed value for `key` directly in the leaf (no lock
// holders): the ADR-051 state a reader must serve without any other object.
async fn seed_inline(store: &TestStore, key: &[u8], writer: &TxId, value: &[u8]) {
    seed_entry(
        store,
        key,
        LeafEntry::new(key).with_current(CurrentState::Inline {
            writer: *writer,
            value: Arc::from(value),
        }),
    )
    .await;
}

// Adds `holder` as the entry's exclusive lock holder, keeping whatever
// current value the entry already records.
async fn seed_hold(store: &TestStore, key: &[u8], holder: &TxId) {
    let existing = store
        .load_leaf(
            &root_path(),
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entry = existing.entries().lookup(key).cloned().unwrap();
    entry.replace_write_lock(*holder);
    seed_entry(store, key, entry).await;
}

// Replaces `key`'s entry in the collection's leaf `_r` with `entry`.
async fn seed_entry(store: &TestStore, key: &[u8], entry: LeafEntry) {
    let path = root_path();
    let loaded = store
        .load_leaf(
            &path,
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|e| (e.key.clone(), e))
        .collect();
    entries.insert(key.to_vec(), entry);
    let new_leaf = LeafBody::from_entries(entries.into_values());
    let mut edit = loaded.into_edit();
    edit.set_entries(new_leaf);
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());
}

// Commits `writer`'s value for `key` through the monitor (a tombstone when
// `deleted`), so a later help-forward of that holder observes it.
async fn commit_value(mon: &Monitor, key: &[u8], writer: &TxId, deleted: bool) {
    use glassdb_storage::transaction::{TxRecord, TxWrite};
    mon.begin_tx(writer);
    let mut record = TxRecord::new(*writer, TxCommitStatus::Committed);
    record.writes = vec![TxWrite {
        key: logical_key(key),
        value: Arc::from(b"v".as_slice()),
        deleted,
    }];
    mon.commit_tx(record).await.unwrap();
}

// Installs a write-locked entry for `key` whose only holder is `holder` and
// whose current state is not yet published — the help-forward case: the
// effective writer must be discovered from the committed holder, not the
// (stale, absent) current state.
async fn seed_locked(store: &TestStore, key: &[u8], holder: &TxId) {
    let path = root_path();
    let loaded = store
        .load_leaf(
            &path,
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|e| (e.key.clone(), e))
        .collect();
    let mut entry = LeafEntry::new(key);
    entry.replace_write_lock(*holder);
    entries.insert(key.to_vec(), entry);
    let new_leaf = LeafBody::from_entries(entries.into_values());
    let mut edit = loaded.into_edit();
    edit.set_entries(new_leaf);
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());
}

fn count_tx_reads(log: &OpLog) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|r| (r.op == "read" || r.op == "read_if_modified") && r.path.contains("/_t/"))
        .count()
}

fn count_leaf_reads(log: &OpLog) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|r| {
            (r.op == "read" || r.op == "read_if_modified")
                && (r.path.contains("/_n/") || r.path.ends_with("/_r"))
        })
        .count()
}

#[tokio::test]
async fn missing_bound_collection_is_classified_during_routing() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (resolver, _monitor, timeline, _background) = resolver_over(backend).await;
    let collection = missing_collection();
    let key = LogicalKey::new(collection.clone(), b"k");
    let range = ScanRange::all();

    assert!(matches!(
        resolver.resolve_key(&key, Requirement::ANY).await,
        Err(TransError::Storage(StorageError::StaleCollection))
    ));
    assert!(matches!(
        resolver
            .scan_keys(&collection, &range, &[], None, None)
            .await,
        Err(StorageError::StaleCollection)
    ));
    assert!(matches!(
        resolver
            .scan_coverage(&collection, &range, None, None, Requirement::ANY)
            .await,
        Err(StorageError::StaleCollection)
    ));
    assert!(matches!(
        resolver
            .effective_point_states(
                &[key],
                None,
                Requirement::after(timeline.currentness_barrier()),
            )
            .await,
        Err(StorageError::StaleCollection)
    ));
}

// With split deferred every key lives in the collection's single leaf `_r`
// (ADR-031), so a batch of keys resolves against that one leaf: a live
// current state, a tombstone, and an absent key each resolve to the right writer.
#[tokio::test]
async fn effective_point_states_resolve_against_the_single_leaf() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());

    // Seed through a separate cache so the resolver-under-test starts cold.
    let seed_store = store_over(backend.clone()).await;
    let a = b"apple".to_vec();
    let b = b"mango".to_vec();
    let c = b"lonely".to_vec();
    let live = TxId::with_priority(1, b"live");
    let tomb = TxId::with_priority(2, b"tomb");

    seed_writer(&seed_store, &a, &live, false).await;
    seed_writer(&seed_store, &b, &tomb, true).await;
    // `c` is deliberately left absent.

    let (resolver, _mon, timeline, _bg) = resolver_over(backend.clone()).await;

    let pa = logical_key(&a);
    let pb = logical_key(&b);
    let pc = logical_key(&c);
    let out = resolver
        .effective_point_states(
            &[pa.clone(), pb.clone(), pc.clone()],
            None,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();

    assert_eq!(out[0].writer, Some(live));
    assert_eq!(out[1].writer, Some(tomb), "a tombstone still has a writer");
    assert_eq!(out[2].writer, None, "an absent key resolves to no writer");
    assert!(out.iter().all(|state| state.membership_generation == 0));
}

#[tokio::test]
async fn effective_point_states_treats_own_exclusive_hold_as_protection() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed_store = store_over(backend.clone()).await;
    let key = b"held";
    let predecessor = TxId::with_priority(1, b"predecessor");
    let holder = TxId::with_priority(2, b"holder");
    seed_writer(&seed_store, key, &predecessor, false).await;
    seed_hold(&seed_store, key, &holder).await;

    let (resolver, monitor, timeline, _background) = resolver_over(backend).await;
    commit_value(&monitor, key, &holder, false).await;
    let key = logical_key(key);
    let requirement = Requirement::after(timeline.currentness_barrier());

    let foreign = resolver
        .effective_point_states(std::slice::from_ref(&key), None, requirement)
        .await
        .unwrap();
    assert_eq!(foreign[0].writer, Some(holder));

    let own = resolver
        .effective_point_states(std::slice::from_ref(&key), Some(&holder), requirement)
        .await
        .unwrap();
    assert_eq!(own[0].writer, Some(predecessor));
}

// `resolve_key` with `Any` reuses a leaf already in the resolver's
// cache without any backend read, while a current bound revalidates it with one
// conditional read (ADR-030). This lets a same-leaf direct candidate reuse
// the leaf the transaction body cached, adding no leaf load at commit.
#[tokio::test]
async fn resolve_key_any_reuses_cached_leaf() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);

    // Seed through a separate cache so the resolver-under-test starts cold.
    let seed_store = store_over(backend.clone()).await;
    let key = b"rmw-key";
    let writer = TxId::with_priority(1, b"w");
    seed_writer(&seed_store, key, &writer, false).await;

    let (resolver, _mon, timeline, _bg) = resolver_over(backend.clone()).await;
    let key_path = logical_key(key);

    // Warm the resolver's own cache with one cold load.
    resolver
        .resolve_key(&key_path, Requirement::ANY)
        .await
        .unwrap();
    log.lock().unwrap().clear();

    // `Any` serves the cached leaf: no backend read at all.
    let (resolved, _) = resolver
        .resolve_key(&key_path, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(resolved.writer, Some(writer), "still resolves");
    assert_eq!(
        count_leaf_reads(&log),
        0,
        "Any reuses the cached leaf without a backend read"
    );

    // A current bound revalidates the cached leaf with one conditional read.
    log.lock().unwrap().clear();
    resolver
        .resolve_key(
            &key_path,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        count_leaf_reads(&log),
        1,
        "a current bound revalidates the cached leaf"
    );
}

// The singular resolve mirrors the batched one for one key: live and
// tombstone current states yield their writer, while an absent key yields none.
#[tokio::test]
async fn effective_writer_resolves_single_key() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed_store = store_over(backend.clone()).await;
    let live = TxId::with_priority(1, b"live");
    let dead = TxId::with_priority(2, b"dead");
    seed_writer(&seed_store, b"live-key", &live, false).await;
    seed_writer(&seed_store, b"dead-key", &dead, true).await;

    let (resolver, _mon, _timeline, _bg) = resolver_over(backend).await;
    assert_eq!(
        effective_writer(&resolver, &logical_key(b"live-key")).await,
        Some(live)
    );
    assert_eq!(
        effective_writer(&resolver, &logical_key(b"dead-key")).await,
        Some(dead)
    );
    assert_eq!(
        effective_writer(&resolver, &logical_key(b"missing")).await,
        None
    );
}

// A committed exclusive holder that has not yet published its `current_writer`
// current state is help-forwarded: writer identity is resolved independently of
// whether the committed value is live or a tombstone.
#[tokio::test]
async fn effective_writer_help_forwards_committed_holder() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed_store = store_over(backend.clone()).await;
    let (resolver, mon, _timeline, _bg) = resolver_over(backend).await;

    let live = TxId::with_priority(1, b"live");
    commit_value(&mon, b"live-key", &live, false).await;
    seed_locked(&seed_store, b"live-key", &live).await;

    let tomb = TxId::with_priority(2, b"tomb");
    commit_value(&mon, b"dead-key", &tomb, true).await;
    seed_locked(&seed_store, b"dead-key", &tomb).await;

    assert_eq!(
        effective_writer(&resolver, &logical_key(b"live-key")).await,
        Some(live),
        "a committed exclusive holder is help-forwarded as the writer"
    );
    assert_eq!(
        effective_writer(&resolver, &logical_key(b"dead-key")).await,
        Some(tomb),
        "a help-forwarded tombstone still resolves its writer"
    );
}

// ADR-051: an inline value in the leaf is the writer's own authoritative
// evidence, so the read serves it without opening a transaction record.
#[tokio::test]
async fn inline_value_reads_without_a_transaction_object() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);

    let seed_store = store_over(backend.clone()).await;
    let writer = TxId::with_priority(1, b"inline");
    seed_inline(&seed_store, b"k", &writer, b"hello").await;

    let (resolver, _mon, timeline, _bg) = resolver_over(backend).await;
    let reader = Reader::new(resolver, timeline, RetrySchedule::default());
    log.lock().unwrap().clear();

    let out = reader.read(&logical_key(b"k")).await.unwrap();
    let value = out.value.expect("inline value is present");
    assert_eq!(value.value.as_ref(), b"hello");
    assert_eq!(value.writer, writer);
    assert_eq!(
        count_tx_reads(&log),
        0,
        "an inline value needs no transaction record"
    );
}

// Between the absorb and the drain of a merge (ADR-073), R holds copies of
// L's entries while L still covers them. A scan returns those keys once.
#[tokio::test]
async fn a_scan_ignores_merge_target_copies_of_the_previous_leaf() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = TxId::with_priority(1, b"inline");
    let inline = |key: &[u8]| {
        LeafEntry::new(key).with_current(CurrentState::Inline {
            writer,
            value: Arc::from(b"v".as_slice()),
        })
    };
    let source = NodeId::from_bytes([1; 16]);
    let target = NodeId::from_bytes([2; 16]);
    let nodes = NodeStore::new(
        CachedStore::new(backend.clone(), 1 << 20, Timeline::new(), None),
        std::num::NonZeroUsize::MIN,
    );
    let merging = [
        (
            &source,
            Node::leaf(LeafBody::from_entries([inline(b"grape")]))
                .with_high_key(Some(b"m".to_vec()))
                .with_right_sibling(Some(target)),
        ),
        (
            &target,
            Node::leaf(LeafBody::from_entries([inline(b"grape"), inline(b"pear")])),
        ),
    ];
    for (node_id, node) in merging {
        nodes
            .store_node(&collection(), node_id, &node, None)
            .await
            .unwrap();
    }
    nodes
        .create_root(
            &collection(),
            &Node::index(IndexNode::from_children([
                (Vec::new(), source),
                (b"m".to_vec(), target),
            ])),
        )
        .await
        .unwrap();
    let (resolver, _mon, _timeline, _bg) = resolver_over(backend).await;

    let scan = resolver
        .scan_keys(&collection(), &ScanRange::all(), &[], None, None)
        .await
        .unwrap();
    assert_eq!(scan.keys(), [b"grape".to_vec(), b"pear".to_vec()]);
}

const LEFT_LEAF: NodeId = NodeId::from_bytes([1; 16]);
const RIGHT_LEAF: NodeId = NodeId::from_bytes([2; 16]);

// Writes the two leaves of a split at `m`, and returns a store over its
// own cache, so that the caches of the resolvers under test stay as they
// were.
async fn seed_split_leaves(backend: Arc<dyn Backend>) -> NodeStore {
    let nodes = NodeStore::new(
        CachedStore::new(backend, 1 << 20, Timeline::new(), None),
        std::num::NonZeroUsize::MIN,
    );
    let leaves = [
        (
            &LEFT_LEAF,
            Node::leaf(LeafBody::new())
                .with_high_key(Some(b"m".to_vec()))
                .with_right_sibling(Some(RIGHT_LEAF)),
        ),
        (&RIGHT_LEAF, Node::leaf(LeafBody::new())),
    ];
    for (node_id, node) in leaves {
        nodes
            .store_node(&collection(), node_id, &node, None)
            .await
            .unwrap();
    }
    nodes
}

fn split_root() -> Node {
    Node::index(IndexNode::from_children([
        (Vec::new(), LEFT_LEAF),
        (b"m".to_vec(), RIGHT_LEAF),
    ]))
}

async fn validated_coverage(
    resolver: &KeyResolver,
    timeline: &Timeline,
) -> Result<Vec<LeafCoverage>, StorageError> {
    resolver
        .scan_coverage(
            &collection(),
            &ScanRange::all(),
            None,
            None,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
}

// Regression: the validation of a scan over a split tree read the root
// index node from the backend each time, which is about one backend round
// trip for each scan validation.
#[tokio::test]
async fn scan_coverage_checks_the_leaves_but_not_the_cached_index_nodes() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let nodes = seed_split_leaves(backend.clone()).await;
    nodes
        .create_root(&collection(), &split_root())
        .await
        .unwrap();
    let (resolver, _mon, timeline, _bg) = resolver_over(backend).await;
    resolver
        .scan_keys(&collection(), &ScanRange::all(), &[], None, None)
        .await
        .unwrap();
    log.lock().unwrap().clear();

    let covered = validated_coverage(&resolver, &timeline).await.unwrap();

    assert_eq!(covered.len(), 2);
    let reads = log.lock().unwrap().clone();
    assert!(
        reads.iter().all(|read| !read.path.ends_with("/_r")),
        "{reads:?}"
    );
    assert_eq!(count_leaf_reads(&log), 2);
}

// The cached root is still the leaf that the split rewrote into an index
// node, so only the check of the routed node finds both leaves.
#[tokio::test]
async fn scan_coverage_over_a_stale_index_finds_the_leaves_of_a_fresh_descent() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (stale, _mon, stale_timeline, _bg) = resolver_over(backend.clone()).await;
    stale
        .scan_keys(&collection(), &ScanRange::all(), &[], None, None)
        .await
        .unwrap();
    let nodes = seed_split_leaves(backend.clone()).await;
    let root = nodes
        .reads()
        .load_node_at_state(&root_path(), Requirement::ANY)
        .await
        .unwrap();
    nodes
        .store_node_at(&root_path(), &split_root(), &root)
        .await
        .unwrap()
        .unwrap();
    let (fresh, _fresh_mon, fresh_timeline, _fresh_bg) = resolver_over(backend).await;

    let from_stale = validated_coverage(&stale, &stale_timeline).await.unwrap();
    let from_fresh = validated_coverage(&fresh, &fresh_timeline).await.unwrap();

    let paths = |covered: &[LeafCoverage]| -> Vec<Arc<str>> {
        covered
            .iter()
            .map(|coverage| coverage.path.clone())
            .collect()
    };
    assert_eq!(from_stale.len(), 2);
    assert_eq!(paths(&from_stale), paths(&from_fresh));
}

// Only the reclamation of a dropped collection removes a node, so a
// removed node reports a missing collection, also through a cached route.
#[tokio::test]
async fn scan_coverage_reports_a_removed_leaf_as_not_found() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let nodes = seed_split_leaves(backend.clone()).await;
    nodes
        .create_root(&collection(), &split_root())
        .await
        .unwrap();
    let (resolver, _mon, timeline, _bg) = resolver_over(backend).await;
    resolver
        .scan_keys(&collection(), &ScanRange::all(), &[], None, None)
        .await
        .unwrap();
    let left = ObjectPath::Node {
        collection: collection(),
        id: LEFT_LEAF,
    };
    let observed = nodes
        .reads()
        .load_node_at_state(&left, Requirement::ANY)
        .await
        .unwrap();
    nodes.delete_node(&observed).await.unwrap();

    assert!(matches!(
        validated_coverage(&resolver, &timeline).await,
        Err(StorageError::NotFound)
    ));
}

// A tombstone is equally authoritative: absence is decided from the leaf.
#[tokio::test]
async fn tombstone_reads_absent_without_a_transaction_object() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);

    let seed_store = store_over(backend.clone()).await;
    let writer = TxId::with_priority(1, b"tomb");
    seed_writer(&seed_store, b"k", &writer, true).await;

    let (resolver, _mon, timeline, _bg) = resolver_over(backend).await;
    let reader = Reader::new(resolver, timeline, RetrySchedule::default());
    log.lock().unwrap().clear();

    let out = reader.read(&logical_key(b"k")).await.unwrap();
    assert!(out.value.is_none());
    let (_, evidence) = out.into_parts();
    assert!(evidence.validates(Some(&writer), 0));
    assert_eq!(
        count_tx_reads(&log),
        0,
        "a tombstone needs no transaction record"
    );
}

// A committed exclusive holder is ahead of the recorded inline predecessor,
// so the predecessor's bytes must never be served as the holder's value.
#[tokio::test]
async fn help_forwarded_holder_over_an_inline_predecessor_serves_its_own_value() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed_store = store_over(backend.clone()).await;
    let (resolver, mon, timeline, _bg) = resolver_over(backend).await;

    let old = TxId::with_priority(1, b"old");
    seed_inline(&seed_store, b"k", &old, b"old-value").await;
    let new = TxId::with_priority(2, b"new");
    commit_value(&mon, b"k", &new, false).await;
    seed_hold(&seed_store, b"k", &new).await;

    let reader = Reader::new(resolver, timeline, RetrySchedule::default());
    let out = reader.read(&logical_key(b"k")).await.unwrap();
    let value = out.value.expect("the holder committed a live value");
    // `commit_value` writes b"v"; the stale inline b"old-value" must not win.
    assert_eq!(value.value.as_ref(), b"v");
    assert_eq!(value.writer, new);
}

// Read validation is a writer-identity comparison, not a value comparison:
// two values holding identical bytes from different writers are still
// distinct values.
#[tokio::test]
async fn equal_inline_bytes_from_different_writers_are_distinct_values() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed_store = store_over(backend.clone()).await;
    let (resolver, _mon, timeline, _bg) = resolver_over(backend.clone()).await;
    let reader = Reader::new(resolver, timeline, RetrySchedule::default());

    let first = TxId::with_priority(1, b"first");
    seed_inline(&seed_store, b"k", &first, b"same").await;
    let before = reader.read(&logical_key(b"k")).await.unwrap();

    let second = TxId::with_priority(2, b"second");
    seed_inline(&seed_store, b"k", &second, b"same").await;
    // A reader with an empty cache observes the second writer.
    let (resolver, _mon, timeline, _bg) = resolver_over(backend).await;
    let after = Reader::new(resolver, timeline, RetrySchedule::default())
        .read(&logical_key(b"k"))
        .await
        .unwrap();

    assert_eq!(before.value.as_ref().unwrap().value.as_ref(), b"same");
    assert_eq!(after.value.as_ref().unwrap().value.as_ref(), b"same");
    assert_ne!(
        before.value.unwrap().writer,
        after.value.unwrap().writer,
        "equal bytes under different writers are different values"
    );
}
