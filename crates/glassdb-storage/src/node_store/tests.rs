use super::*;
use crate::cached_store::{Converged, Revision};
use crate::node::IndexNode;
use crate::timeline::StalenessCutoff;
use crate::{LeafEntry, Timeline};

use glassdb_backend::Backend;
use glassdb_backend::BackendError;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{
    BackendOp, HookBackend, HookFuture, HookOutcome, OpLog, RecordingBackend,
};
use glassdb_data::TxId;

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

fn store_over(backend: Arc<dyn Backend>) -> TestStore {
    let timeline = Timeline::new();
    let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
    let nodes = NodeStore::new(objects, std::num::NonZeroUsize::MIN);
    TestStore { nodes, timeline }
}

fn count(log: &OpLog, op: &str) -> usize {
    log.lock().unwrap().iter().filter(|r| r.op == op).count()
}

fn collection() -> CollectionAddress {
    CollectionAddress::root("coll")
}

fn node_id(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

fn node_path(byte: u8) -> ObjectPath {
    ObjectPath::Node {
        collection: collection(),
        id: node_id(byte),
    }
}

// Use a separate store so the reader begins cold. Creating directly avoids
// a seeding read, keeping the operation log limited to reader traffic.
async fn seed_empty_leaf(backend: &Arc<dyn Backend>, id: &NodeId) {
    let store = store_over(backend.clone());
    assert!(
        store
            .store_node(&collection(), id, &Node::leaf(LeafBody::new()), None)
            .await
            .unwrap()
    );
}

/// Writes a leaf, observes it twice, raises a view floor between the two
/// observations, and replaces the leaf. When `view_read` is set, the first
/// observation is a read through the view. Returns the first revision, the
/// reads of the view at the floor, the store, and the floor, which must
/// stay live while the test reads.
async fn replaced_after_a_floor(
    view_read: bool,
) -> (Option<Revision>, NodeReads, NodeStore, MonotonicFloor) {
    let timeline = Timeline::new();
    let objects = CachedStore::new(
        Arc::new(MemoryBackend::new()),
        1 << 20,
        timeline.clone(),
        None,
    );
    let floor = objects.view_floors().new_floor(std::num::NonZeroUsize::MIN);
    let store = NodeStore::new(objects, std::num::NonZeroUsize::MIN);
    let id = node_id(1);
    let empty = Node::leaf(LeafBody::new());
    assert!(
        store
            .store_node(&collection(), &id, &empty, None)
            .await
            .unwrap()
    );
    let fresh = Requirement::after(timeline.currentness_barrier());
    if view_read {
        NodeReads::for_view(&store, floor.view_read(StalenessCutoff::ANY))
            .load_node_state(&collection(), &id, fresh)
            .await
            .unwrap();
    } else {
        store
            .reads()
            .load_node_state(&collection(), &id, fresh)
            .await
            .unwrap();
    }
    // A point between two observations is in the interval of the state.
    let mid = timeline.now();
    let observed = store
        .reads()
        .load_node_state(
            &collection(),
            &id,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    floor.raise(mid);
    let written = Node::leaf(LeafBody::from_entries(vec![LeafEntry::new(b"a".to_vec())]));
    assert!(
        store
            .store_node(&collection(), &id, &written, Some(&observed))
            .await
            .unwrap()
    );
    let reads = NodeReads::for_view(&store, floor.view_read(StalenessCutoff::ANY));
    (observed.revision().cloned(), reads, store, floor)
}

#[tokio::test]
async fn a_view_reads_a_leaf_that_it_read_before_at_its_floor() {
    let (first, reads, store, _floor) = replaced_after_a_floor(true).await;
    let by_id = reads
        .load_node_state(&collection(), &node_id(1), Requirement::ANY)
        .await
        .unwrap();
    let by_path = reads
        .load_node_at_state(&node_path(1), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(by_id.revision(), first.as_ref());
    assert_eq!(by_path.revision(), first.as_ref());
    let latest = store
        .reads()
        .load_node_state(&collection(), &node_id(1), Requirement::ANY)
        .await
        .unwrap();
    assert_ne!(latest.revision(), first.as_ref());
}

#[tokio::test]
async fn the_cache_keeps_no_earlier_state_of_a_leaf_that_no_view_read() {
    let (first, reads, _store, _floor) = replaced_after_a_floor(false).await;
    let read = reads
        .load_node_state(&collection(), &node_id(1), Requirement::ANY)
        .await
        .unwrap();
    assert_ne!(read.revision(), first.as_ref());
}

#[tokio::test]
async fn a_tree_root_that_became_an_index_keeps_no_earlier_states() {
    let timeline = Timeline::new();
    let objects = CachedStore::new(
        Arc::new(MemoryBackend::new()),
        1 << 20,
        timeline.clone(),
        None,
    );
    let floor = objects.view_floors().new_floor(std::num::NonZeroUsize::MIN);
    let store = NodeStore::new(objects, std::num::NonZeroUsize::MIN);
    let c = collection();
    let fresh = || Requirement::after(timeline.currentness_barrier());
    let view = || NodeReads::for_view(&store, floor.view_read(StalenessCutoff::ANY));
    assert!(
        store
            .create_root(&c, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let leaf = view().load_root_state(&c, fresh()).await.unwrap();
    // A split turns the root into an index node in place.
    let index = |byte| Node::index(IndexNode::from_children([(b"".to_vec(), node_id(byte))]));
    assert!(store.store_root(&c, &index(1), &leaf).await.unwrap());
    view().load_root_state(&c, fresh()).await.unwrap();
    let mid = timeline.now();
    let first = store.reads().load_root_state(&c, fresh()).await.unwrap();
    floor.raise(mid);
    assert!(store.store_root(&c, &index(2), &first).await.unwrap());

    let read = view().load_root_state(&c, Requirement::ANY).await.unwrap();
    assert_ne!(read.revision(), first.revision());
}

// ADR-109: a root that is created again by another create request does not
// repeat the state of the first create, so a late CAS that expected that
// state cannot land.
#[tokio::test]
async fn a_root_created_again_does_not_repeat_its_first_state() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let c = collection();
    assert!(
        store
            .create_root(&c, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let (_, first) = store.load_root(&c, Requirement::ANY).await.unwrap();
    store.delete_node(&first).await.unwrap();
    assert!(
        store
            .create_root(&c, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );

    let index = Node::index(IndexNode::from_children([(b"".to_vec(), node_id(1))]));
    assert!(!store.store_root(&c, &index, &first).await.unwrap());
}

// ADR-109: the open creates the permanent root directly on the backend.
// That create also starts at a random sequence, so a late CAS that
// expected the state of an earlier create cannot land.
#[tokio::test]
async fn a_root_ensured_again_does_not_repeat_its_first_state() {
    let memory = MemoryBackend::new();
    let c = collection();
    let path = ObjectPath::TreeRoot {
        collection: c.clone(),
    }
    .to_string();
    NodeStore::ensure_root_on(&memory, &c).await.unwrap();
    let first = memory.read(&path).await.unwrap();
    memory.delete_if(&path, &first.revision).await.unwrap();
    NodeStore::ensure_root_on(&memory, &c).await.unwrap();

    let late = memory
        .write_if(&path, first.contents.clone(), &first.revision)
        .await;
    assert!(
        matches!(late, Err(backend::BackendError::Precondition)),
        "{late:?}"
    );
}

#[tokio::test]
async fn hot_reload_checks_current_without_full_read() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let path = node_path(1);
    seed_empty_leaf(&backend, &node_id(1)).await;

    let reader = store_over(backend);
    let first = reader
        .load_leaf(
            &path,
            Requirement::after(reader.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
        .observation()
        .clone();
    assert_eq!(count(&log, "read"), 1, "cold load full-reads");
    assert_eq!(count(&log, "read_if_modified"), 0);

    let second = reader
        .load_leaf(
            &path,
            Requirement::after(reader.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
        .observation()
        .clone();
    assert_eq!(count(&log, "read"), 1, "hot load must not full-read");
    assert_eq!(
        count(&log, "read_if_modified"),
        1,
        "hot load checks conditionally"
    );
    assert_eq!(first.revision(), second.revision());
}

#[tokio::test]
async fn any_serves_cached_without_backend_op() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let path = node_path(1);
    seed_empty_leaf(&backend, &node_id(1)).await;

    let reader = store_over(backend);
    reader
        .load_leaf(
            &path,
            Requirement::after(reader.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(count(&log, "read"), 1);

    reader.load_leaf(&path, Requirement::ANY).await.unwrap();
    assert_eq!(count(&log, "read"), 1, "cached Any must not read");
    assert_eq!(
        count(&log, "read_if_modified"),
        0,
        "cached Any must not check the backend"
    );

    assert!(matches!(
        reader.load_leaf(&node_path(2), Requirement::ANY).await,
        Err(StorageError::NotFound)
    ));
    assert_eq!(count(&log, "read"), 2, "uncached Any falls through");
}

#[tokio::test]
async fn batch_currentness_combines_exact_present_states_and_advances_all_evidence() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    seed_empty_leaf(&backend, &node_id(7)).await;

    let timeline = Timeline::new();
    // Separate caches model retained observations before and after
    // eviction, without mixing database-local timelines.
    let first_store = NodeStore::new(
        CachedStore::new(backend.clone(), 1 << 20, timeline.clone(), None),
        NonZeroUsize::MIN,
    );
    let second_store = NodeStore::new(
        CachedStore::new(backend, 1 << 20, timeline.clone(), None),
        NonZeroUsize::MIN,
    );
    let first = first_store
        .reads()
        .load_node_state(&collection(), &node_id(7), Requirement::ANY)
        .await
        .unwrap();
    let second = second_store
        .reads()
        .load_node_state(&collection(), &node_id(7), Requirement::ANY)
        .await
        .unwrap();
    log.lock().unwrap().clear();

    assert!(first.same_state(&second));
    let bound = timeline.currentness_barrier();
    let checks = first_store
        .check_leaves_current(&[first.clone(), second.clone()], Requirement::after(bound))
        .await;

    assert!(
        checks
            .iter()
            .all(|check| matches!(check, Ok(LeafObservationCheck::Current)))
    );
    assert!(first.is_current_after(bound));
    assert!(second.is_current_after(bound));
    // One check of the shared state proves both observations.
    assert!(log.lock().unwrap().len() < 2, "{:?}", log.lock().unwrap());
}

// ADR-097: one state needs no interval, also when a call reads it twice.
#[tokio::test]
async fn a_cut_of_one_leaf_state_read_twice_needs_no_check() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    seed_empty_leaf(&backend, &node_id(7)).await;
    let store = NodeStore::new(
        CachedStore::new(backend, 1 << 20, Timeline::new(), None),
        NonZeroUsize::MIN,
    );
    let observed = store
        .reads()
        .load_node_state(&collection(), &node_id(7), Requirement::ANY)
        .await
        .unwrap();
    log.lock().unwrap().clear();

    let mut search = store.cut_search();
    let mut cut = store.cut(None);
    cut.add_leaves(&mut search, &[observed.clone(), observed])
        .unwrap();
    let target = search
        .plan(crate::timeline::StalenessCutoff::ANY, None)
        .unwrap();
    assert!(cut.refresh(&target).await.unwrap());
    assert!(log.lock().unwrap().is_empty(), "{:?}", log.lock().unwrap());
}

#[tokio::test]
async fn batch_currentness_does_not_advance_a_changed_revision() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    seed_empty_leaf(&backend, &node_id(7)).await;
    let reader = store_over(backend.clone());
    let old = reader
        .reads()
        .load_node_state(&collection(), &node_id(7), Requirement::ANY)
        .await
        .unwrap();

    let peer = store_over(backend);
    let mut edit = peer
        .load_leaf(&node_path(7), Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    edit.set_entries(LeafBody::from_entries([LeafEntry::new(b"new".as_slice())]));
    assert!(peer.commit_leaf(edit).await.unwrap().is_applied());

    let requirement = Requirement::after(reader.timeline.currentness_barrier());
    let current = reader
        .reads()
        .load_node_state(&collection(), &node_id(7), requirement)
        .await
        .unwrap();
    assert!(!old.satisfies(requirement));

    let checks = reader
        .check_leaves_current(&[current.clone(), old.clone(), old.clone()], requirement)
        .await;
    assert!(matches!(checks[0], Ok(LeafObservationCheck::Current)));
    for result in &checks[1..] {
        let Ok(LeafObservationCheck::Changed(changed)) = result else {
            panic!("the old revision must be reported as changed");
        };
        assert!(changed.same_state(&current));
        assert!(changed.satisfies(requirement));
    }
    assert!(!old.satisfies(requirement));
}

#[tokio::test]
async fn batch_currentness_shares_evidence_between_independent_absences() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let timeline = Timeline::new();
    let first_store = NodeStore::new(
        CachedStore::new(backend.clone(), 0, timeline.clone(), None),
        NonZeroUsize::MIN,
    );
    let second_store = NodeStore::new(
        CachedStore::new(backend.clone(), 0, timeline.clone(), None),
        NonZeroUsize::MIN,
    );
    let validator = NodeStore::new(
        CachedStore::new(backend, 1 << 20, timeline.clone(), None),
        NonZeroUsize::new(16).unwrap(),
    );
    let first = first_store
        .reads()
        .load_node_at_state(&node_path(8), Requirement::ANY)
        .await
        .unwrap();
    let second = second_store
        .reads()
        .load_node_at_state(&node_path(8), Requirement::ANY)
        .await
        .unwrap();
    assert!(!first.same_state(&second));

    log.lock().unwrap().clear();
    let checks = validator
        .check_leaves_current(
            &[first, second],
            Requirement::after(timeline.currentness_barrier()),
        )
        .await;

    assert!(
        checks
            .iter()
            .all(|check| matches!(check, Ok(LeafObservationCheck::Current)))
    );
    // Exactly one: the barrier is fresh, so the first check needs a read,
    // and the second distinct check uses evidence from the first.
    let operations = log.lock().unwrap();
    assert_eq!(operations.len(), 1, "{operations:?}");
}

#[tokio::test]
async fn committed_edit_is_visible_to_the_next_cached_load() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let path = node_path(1);
    assert!(
        store
            .store_node(
                &collection(),
                &node_id(1),
                &Node::leaf(LeafBody::new()),
                None,
            )
            .await
            .unwrap()
    );

    let loaded = store.load_leaf(&path, Requirement::ANY).await.unwrap();
    let previous_revision = loaded.observation().revision().cloned();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([LeafEntry::new(b"new".as_slice())]));
    let installed = store
        .commit_leaf(edit)
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();

    let committed = store.load_leaf(&path, Requirement::ANY).await.unwrap();
    assert!(installed.same_state(committed.observation()));
    assert!(
        installed
            .value()
            .unwrap()
            .as_leaf()
            .unwrap()
            .lookup(b"new")
            .is_some()
    );
    assert!(committed.entries().lookup(b"new").is_some());
    assert_ne!(
        committed.observation().revision(),
        previous_revision.as_ref()
    );
}

#[tokio::test]
async fn leaf_edit_commits_bounded_changes_without_changing_topology() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let path = node_path(1);
    let original = Node::leaf(LeafBody::new())
        .with_high_key(Some(b"m".to_vec()))
        .with_right_sibling(Some(node_id(9)));
    assert!(
        store
            .store_node(&collection(), &node_id(1), &original, None)
            .await
            .unwrap()
    );

    let loaded = store.load_leaf(&path, Requirement::ANY).await.unwrap();
    let entries = LeafBody::from_entries([LeafEntry::new(b"key".as_slice())]);
    let mut locks = NodeLocks::default();
    let holder = TxId::with_priority(0, b"holder");
    locks.add_membership_writer(holder);

    let mut edit = loaded.into_edit();
    assert_eq!(edit.path(), &path);
    edit.set_entries(entries.clone());
    edit.set_locks(locks.clone());
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());

    let committed = store.load_leaf(&path, Requirement::ANY).await.unwrap();
    assert_eq!(committed.entries(), &entries);
    assert_eq!(committed.locks(), &locks);
    assert_eq!(committed.node().high_key(), Some(b"m".as_slice()));
    assert_eq!(committed.node().right_sibling(), Some(node_id(9)));
    assert_eq!(committed.node().locks().membership().holders(), &[holder]);
}

#[tokio::test]
async fn leaf_edit_is_bound_to_its_observed_path() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let left_path = node_path(1);
    let right_path = node_path(2);
    for id in [node_id(1), node_id(2)] {
        assert!(
            store
                .store_node(&collection(), &id, &Node::leaf(LeafBody::new()), None)
                .await
                .unwrap()
        );
    }

    let mut edit = store
        .load_leaf(&left_path, Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    edit.set_entries(LeafBody::from_entries([LeafEntry::new(
        b"left-key".as_slice(),
    )]));
    assert_eq!(edit.path(), &left_path);
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());

    let left = store.load_leaf(&left_path, Requirement::ANY).await.unwrap();
    let right = store
        .load_leaf(&right_path, Requirement::ANY)
        .await
        .unwrap();
    assert!(left.entries().lookup(b"left-key").is_some());
    assert!(right.entries().is_empty());
}

#[tokio::test]
async fn stale_leaf_edit_conflicts() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let path = node_path(1);
    assert!(
        store
            .store_node(
                &collection(),
                &node_id(1),
                &Node::leaf(LeafBody::new()),
                None,
            )
            .await
            .unwrap()
    );

    let mut winner = store
        .load_leaf(&path, Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    let mut stale = store
        .load_leaf(&path, Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    winner.set_entries(LeafBody::from_entries([LeafEntry::new(
        b"winner".as_slice(),
    )]));
    stale.set_entries(LeafBody::from_entries([LeafEntry::new(
        b"stale".as_slice(),
    )]));

    assert!(store.commit_leaf(winner).await.unwrap().is_applied());
    assert!(!store.commit_leaf(stale).await.unwrap().is_applied());

    let committed = store.load_leaf(&path, Requirement::ANY).await.unwrap();
    assert!(committed.entries().lookup(b"winner").is_some());
    assert!(committed.entries().lookup(b"stale").is_none());
}

#[tokio::test]
async fn node_listing_drains_backend_pages() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let expected: Vec<_> = (0..=NODE_LIST_PAGE_SIZE)
        .map(|index| node_id(index as u8))
        .collect();
    for id in &expected {
        assert!(
            store
                .store_node(&collection(), id, &Node::leaf(LeafBody::new()), None)
                .await
                .unwrap()
        );
    }

    let listed = store
        .list_nodes(&collection(), Requirement::ANY)
        .await
        .unwrap();

    assert_eq!(listed.len(), expected.len());
    for id in expected {
        assert!(listed.iter().any(|(listed, _)| listed == &id));
    }
}

// A leaf whose only membership writer holds a write lock on its key.
async fn leaf_with_membership_writer(store: &TestStore, writer: TxId) -> LeafEntry {
    let mut held = LeafEntry::new(b"deleted".to_vec());
    held.replace_write_lock(writer);
    let mut node = Node::leaf(LeafBody::from_entries([held.clone()]));
    node.locks_mut().add_membership_writer(writer);
    assert!(
        store
            .store_node(&collection(), &node_id(1), &node, None)
            .await
            .unwrap()
    );
    held
}

// ADR-077: a holder leaves the membership write lock of a leaf only with
// its write locks and create locks in that leaf, because scans decide the
// key membership from the leaf for the other key holders.
#[tokio::test]
#[cfg(debug_assertions)]
#[should_panic(expected = "no_key_lock_outlives_membership")]
async fn a_membership_writer_cannot_leave_without_its_key_locks() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let writer = TxId::with_priority(1, b"writer");
    leaf_with_membership_writer(&store, writer).await;
    let mut edit = store
        .load_leaf(&node_path(1), Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    let mut locks = edit.locks().clone();
    locks.remove_membership_holder(&writer);
    edit.set_locks(locks);

    let _ = store.commit_leaf(edit).await;
}

#[tokio::test]
async fn a_membership_writer_leaves_with_its_key_locks() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let writer = TxId::with_priority(1, b"writer");
    let mut released = leaf_with_membership_writer(&store, writer).await;
    let mut edit = store
        .load_leaf(&node_path(1), Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    let mut locks = edit.locks().clone();
    locks.remove_membership_holder(&writer);
    released.release_lock(&writer);
    edit.set_entries(LeafBody::from_entries([released]));
    edit.set_locks(locks);

    assert!(store.commit_leaf(edit).await.unwrap().is_applied());
}

// ADR-119: writers share the membership lock, and ADR-077 applies to each
// of them. One writer leaves with its key lock, and the other stays.
#[tokio::test]
async fn one_membership_writer_leaves_while_another_stays() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let leaving = TxId::with_priority(1, b"leaving");
    let staying = TxId::with_priority(2, b"staying");
    let mut left = LeafEntry::new(b"a".to_vec());
    left.replace_write_lock(leaving);
    let mut kept = LeafEntry::new(b"b".to_vec());
    kept.replace_write_lock(staying);
    let mut node = Node::leaf(LeafBody::from_entries([left.clone(), kept.clone()]));
    node.locks_mut().add_membership_writer(leaving);
    node.locks_mut().add_membership_writer(staying);
    assert!(
        store
            .store_node(&collection(), &node_id(1), &node, None)
            .await
            .unwrap()
    );

    let mut edit = store
        .load_leaf(&node_path(1), Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    let mut locks = edit.locks().clone();
    locks.remove_membership_holder(&leaving);
    left.release_lock(&leaving);
    edit.set_entries(LeafBody::from_entries([left, kept]));
    edit.set_locks(locks);
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());

    let loaded = store
        .load_leaf(&node_path(1), Requirement::ANY)
        .await
        .unwrap();
    let membership = loaded.node().locks().membership();
    assert_eq!(membership.lock_type(), LockType::Write);
    assert_eq!(membership.holders(), &[staying]);
}

/// The result of the drop-intent removal by `nodes` at `proof`.
async fn remove_intent(nodes: &NodeStore, owner: &TxId, proof: Requirement) -> Converged<Node, ()> {
    nodes
        .converge(
            &node_path(1),
            proof,
            CasRetries::Bounded(8),
            |mut node, _| {
                std::future::ready(Ok::<_, StorageError>(
                    if node.locks_mut().release_drop_intent(owner) {
                        Decision::Write(node, ())
                    } else {
                        Decision::Done(())
                    },
                ))
            },
        )
        .await
        .unwrap()
        .or_unavailable()
        .unwrap()
}

async fn drop_intent(store: &TestStore) -> Option<TxId> {
    let requirement = Requirement::after(store.timeline.currentness_barrier());
    let (node, _) = store
        .load_node(&collection(), &node_id(1), requirement)
        .await
        .unwrap();
    node.locks().drop_intent().copied()
}

/// Two stores with their own caches over one backend, as two database
/// instances. `local` has a cached state of the node without a drop
/// intent, and `peer` then writes the drop intent of `owner`.
async fn stale_without_intent(owner: &TxId) -> (TestStore, TestStore) {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let local = store_over(backend.clone());
    let peer = store_over(backend);
    let empty = Node::leaf(LeafBody::new());
    assert!(
        local
            .store_node(&collection(), &node_id(1), &empty, None)
            .await
            .unwrap()
    );
    let (mut node, observed) = peer
        .load_node(&collection(), &node_id(1), Requirement::ANY)
        .await
        .unwrap();
    assert!(node.locks_mut().install_drop_intent(*owner));
    assert!(
        peer.store_node(&collection(), &node_id(1), &node, Some(&observed))
            .await
            .unwrap()
    );
    (local, peer)
}

// The cached state has no intent to remove, so the change writes nothing
// and no CAS rejects the stale state. Only the freshness requirement `proof` makes the
// step see the intent.
#[tokio::test]
async fn converge_proves_a_change_that_writes_nothing() {
    let owner = TxId::with_priority(0, b"owner");
    let (local, peer) = stale_without_intent(&owner).await;

    let stale = remove_intent(&local, &owner, Requirement::ANY).await;
    assert!(matches!(stale, Converged::Done(())));
    assert_eq!(drop_intent(&peer).await, Some(owner));

    let proof = Requirement::after(local.timeline.currentness_barrier());
    let proven = remove_intent(&local, &owner, proof).await;
    assert!(matches!(proven, Converged::Written { .. }));
    assert_eq!(drop_intent(&peer).await, None);
}

/// Installs the drop intent of `owner` on node 1, as a holder does: an
/// intent that is already there needs no change.
async fn install_intent(nodes: &NodeStore, owner: &TxId) -> Fenced<Node, ()> {
    nodes
        .converge(
            &node_path(1),
            Requirement::ANY,
            CasRetries::Bounded(8),
            |mut node, _| {
                std::future::ready(Ok::<_, StorageError>(
                    if node.locks().drop_intent() == Some(owner) {
                        Decision::Done(())
                    } else {
                        assert!(node.locks_mut().install_drop_intent(*owner));
                        Decision::Write(node, ())
                    },
                ))
            },
        )
        .await
        .unwrap()
}

// ADR-117: a CAS that landed but whose result was lost is fenced. The
// convergence then decides again on the state that the CAS installed, and
// sees that the holder is in place.
#[tokio::test]
async fn a_landed_cas_with_a_lost_result_is_decided_again() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    seed_empty_leaf(&inner, &node_id(1)).await;
    let hook = HookBackend::new(inner.clone());
    let store = store_over(hook.clone());
    let lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
    hook.set_after({
        let lost = lost.clone();
        move |op, outcome: HookOutcome<'_>| {
            let lose = matches!(op, BackendOp::WriteIf { .. })
                && outcome.is_success()
                && !lost.swap(true, std::sync::atomic::Ordering::SeqCst);
            Box::pin(std::future::ready(if lose {
                Err(BackendError::Unavailable("ack lost".into()))
            } else {
                Ok(())
            })) as HookFuture
        }
    });
    let owner = TxId::with_priority(0, b"owner");

    assert!(matches!(
        install_intent(&store, &owner).await,
        Fenced::Converged(Converged::Done(()))
    ));
    assert!(lost.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(drop_intent(&store_over(inner)).await, Some(owner));
}

// ADR-117: when the fence of a CAS is in doubt too, the convergence
// reports that the CAS can still land.
#[tokio::test]
async fn a_cas_whose_fence_is_in_doubt_stays_in_doubt() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    seed_empty_leaf(&inner, &node_id(1)).await;
    let hook = HookBackend::new(inner);
    let store = store_over(hook.clone());
    hook.set_before(|op| {
        let refused = matches!(op, BackendOp::WriteIf { .. });
        Box::pin(std::future::ready(if refused {
            Err(BackendError::Unavailable("refused".into()))
        } else {
            Ok(())
        })) as HookFuture
    });
    let owner = TxId::with_priority(0, b"owner");

    assert!(matches!(
        install_intent(&store, &owner).await,
        Fenced::InDoubt
    ));
}

// A cached absence is a result without a write too. Only the proof
// requirement makes the step see the node that a peer created.
#[tokio::test]
async fn converge_proves_a_missing_node() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let local = store_over(backend.clone());
    let peer = store_over(backend);
    let absent = local
        .reads()
        .load_node_at_state(&node_path(1), Requirement::ANY)
        .await
        .unwrap();
    assert!(absent.is_absent());
    let empty = Node::leaf(LeafBody::new());
    assert!(
        peer.store_node(&collection(), &node_id(1), &empty, None)
            .await
            .unwrap()
    );
    let owner = TxId::with_priority(0, b"owner");
    let fence = async |proof| {
        local
            .converge(
                &node_path(1),
                proof,
                CasRetries::Bounded(8),
                |mut node, _| {
                    assert!(node.locks_mut().install_drop_intent(owner));
                    std::future::ready(Ok::<_, StorageError>(Decision::Write(node, ())))
                },
            )
            .await
            .unwrap()
            .or_unavailable()
            .unwrap()
    };

    assert!(matches!(fence(Requirement::ANY).await, Converged::Missing));
    let proof = Requirement::after(local.timeline.currentness_barrier());
    assert!(matches!(fence(proof).await, Converged::Written { .. }));
    assert_eq!(drop_intent(&peer).await, Some(owner));
}

// A change that writes needs no proof: the CAS on the stale state loses,
// and the step decides again on the state that the lost CAS loads.
#[tokio::test]
async fn converge_decides_again_after_a_lost_cas() {
    let owner = TxId::with_priority(0, b"owner");
    let (local, peer) = stale_without_intent(&owner).await;
    let other = TxId::with_priority(0, b"other");
    let mut decisions = 0;

    let result = local
        .converge(
            &node_path(1),
            Requirement::ANY,
            CasRetries::Bounded(8),
            |mut node, _| {
                decisions += 1;
                let decision = if node.locks().drop_intent().is_some() {
                    Decision::Stop(())
                } else {
                    assert!(node.locks_mut().install_drop_intent(other));
                    Decision::Write(node, ())
                };
                std::future::ready(Ok::<_, StorageError>(decision))
            },
        )
        .await
        .unwrap()
        .or_unavailable()
        .unwrap();

    assert!(matches!(result, Converged::Stop(())));
    assert_eq!(decisions, 2);
    assert_eq!(drop_intent(&peer).await, Some(owner));
}

// An advance writes and then decides on the state that its CAS installed,
// without a backend read in between.
#[tokio::test]
async fn converge_advances_on_the_installed_state() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let store = store_over(Arc::new(recorder));
    let empty = Node::leaf(LeafBody::new());
    assert!(
        store
            .store_node(&collection(), &node_id(1), &empty, None)
            .await
            .unwrap()
    );
    let reads = count(&log, "read") + count(&log, "read_if_modified");
    let first = TxId::with_priority(0, b"first");
    let mut seen = Vec::new();

    let result = store
        .converge(
            &node_path(1),
            Requirement::ANY,
            CasRetries::Bounded(8),
            |mut node, _| {
                seen.push(node.locks().drop_intent().copied());
                let decision = match node.locks().drop_intent() {
                    None => {
                        assert!(node.locks_mut().install_drop_intent(first));
                        Decision::Advance(node)
                    }
                    Some(_) => Decision::Done(()),
                };
                std::future::ready(Ok::<_, StorageError>(decision))
            },
        )
        .await
        .unwrap()
        .or_unavailable()
        .unwrap();

    assert!(matches!(result, Converged::Done(())));
    assert_eq!(seen, [None, Some(first)]);
    assert_eq!(
        count(&log, "read") + count(&log, "read_if_modified"),
        reads,
        "the second decision uses the installed state"
    );
}

// A reload at a requirement replaces a stale cached state with one that
// satisfies it.
#[tokio::test]
async fn converge_reloads_at_the_requirement_of_the_decision() {
    let owner = TxId::with_priority(0, b"owner");
    let (local, _peer) = stale_without_intent(&owner).await;
    let fresh = Requirement::after(local.timeline.currentness_barrier());
    let mut seen = Vec::new();

    let result = local
        .converge(
            &node_path(1),
            Requirement::ANY,
            CasRetries::Bounded(8),
            |node, observed| {
                seen.push(node.locks().drop_intent().copied());
                let decision = if observed.satisfies(fresh) {
                    Decision::Done(())
                } else {
                    Decision::Reload(fresh)
                };
                std::future::ready(Ok::<_, StorageError>(decision))
            },
        )
        .await
        .unwrap()
        .or_unavailable()
        .unwrap();

    assert!(matches!(result, Converged::Done(())));
    assert_eq!(seen, [None, Some(owner)]);
}

/// Decides `Wait(ANY)` once and then `Done`, and returns how long the step
/// took in paused time.
async fn wait_once(retries: CasRetries) -> std::time::Duration {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let empty = Node::leaf(LeafBody::new());
    assert!(
        store
            .store_node(&collection(), &node_id(1), &empty, None)
            .await
            .unwrap()
    );
    let mut waited = false;
    let started = tokio::time::Instant::now();
    let result = store
        .converge(&node_path(1), Requirement::ANY, retries, |_, _| {
            let decision = if waited {
                Decision::Done(())
            } else {
                waited = true;
                Decision::Wait(Requirement::ANY)
            };
            std::future::ready(Ok::<_, StorageError>(decision))
        })
        .await
        .unwrap()
        .or_unavailable()
        .unwrap();
    assert!(matches!(result, Converged::Done(())));
    started.elapsed()
}

// A wait uses the backoff of an unbounded step. A bounded step has none
// and loads again at once.
#[tokio::test(start_paused = true)]
async fn converge_waits_with_the_backoff_of_the_step() {
    let schedule = glassdb_concurr::RetrySchedule {
        initial_interval: std::time::Duration::from_secs(10),
        max_interval: std::time::Duration::from_secs(20),
    };
    // The first delay is the initial interval with a jitter of at most
    // one half.
    assert!(wait_once(CasRetries::Unbounded(schedule)).await >= schedule.initial_interval / 2);
    assert!(wait_once(CasRetries::Bounded(8)).await < schedule.initial_interval / 2);
}

// A lost advance counts toward the bound like a lost write.
#[tokio::test]
async fn converge_counts_a_lost_advance() {
    let owner = TxId::with_priority(0, b"owner");
    let (local, _peer) = stale_without_intent(&owner).await;
    let other = TxId::with_priority(0, b"other");
    let mut decisions = 0;

    let result = local
        .converge(
            &node_path(1),
            Requirement::ANY,
            CasRetries::Bounded(1),
            |mut node, _| {
                decisions += 1;
                assert!(node.locks_mut().install_drop_intent(other));
                std::future::ready(Ok::<_, StorageError>(Decision::<Node, ()>::Advance(node)))
            },
        )
        .await
        .unwrap()
        .or_unavailable()
        .unwrap();

    assert!(matches!(result, Converged::Exhausted));
    assert_eq!(decisions, 1);
}
