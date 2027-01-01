use super::*;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use futures::future::poll_fn;
use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, OpLog, RecordingBackend};
use glassdb_data::{CollectionAddress, CollectionId};

use crate::Timeline;
use crate::cached_store::CachedStore;
use crate::leaf::LeafBody;
use crate::leaf::LeafEntry;
use crate::node::{IndexNode, Node};
use crate::node_store::NodeStore;

#[derive(Clone)]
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

fn store() -> TestStore {
    store_over(Arc::new(MemoryBackend::new()))
}

fn store_over(backend: Arc<dyn Backend>) -> TestStore {
    let timeline = Timeline::new();
    let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
    let nodes = NodeStore::new(objects, std::num::NonZeroUsize::MIN);
    TestStore { nodes, timeline }
}

fn recording_backend() -> (Arc<dyn Backend>, OpLog) {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    (Arc::new(recorder), log)
}

fn hook_backend() -> Arc<HookBackend> {
    HookBackend::new(Arc::new(MemoryBackend::new()))
}

fn limit(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("test limits are nonzero")
}

fn take_reads(log: &OpLog) -> Vec<(String, String)> {
    let mut log = log.lock().unwrap();
    let reads = log
        .iter()
        .filter(|record| matches!(record.op, "read" | "read_if_modified"))
        .map(|record| (record.op.to_string(), record.path.clone()))
        .collect();
    log.clear();
    reads
}

fn read(op: &str, path: ObjectPath) -> (String, String) {
    (op.to_string(), path.to_string())
}

fn root_path() -> ObjectPath {
    ObjectPath::TreeRoot {
        collection: collection(),
    }
}

fn assert_current_after(locator: &RoutedLeaf, bound: crate::CurrentnessBarrier) {
    assert!(locator.observation.is_current_after(bound));
}

fn live(key: &[u8]) -> LeafEntry {
    LeafEntry::new(key).with_current(crate::CurrentState::External {
        writer: glassdb_data::TxId::with_priority(0, &[1]),
    })
}

fn collection() -> CollectionAddress {
    CollectionAddress::root("db")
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

fn leaf(entries: &[&[u8]], high_key: Option<&[u8]>, right: Option<&NodeId>) -> Node {
    Node::leaf(LeafBody::from_entries(entries.iter().map(|k| live(k))))
        .with_high_key(high_key.map(<[u8]>::to_vec))
        .with_right_sibling(right.copied())
}

async fn store_leaf(
    s: &NodeStore,
    byte: u8,
    entries: &[&[u8]],
    high_key: Option<&[u8]>,
    right: Option<u8>,
) {
    let right = right.map(node_id);
    s.store_node(
        &collection(),
        &node_id(byte),
        &leaf(entries, high_key, right.as_ref()),
        None,
    )
    .await
    .unwrap();
}

// Seeds a two-level tree: root index -> {L0 (apple,cat), L1 (mango,pear)},
// split at "m", with the leaves chained by right-sibling.
async fn seed_two_level(s: &NodeStore) {
    let left = node_id(0);
    let right = node_id(1);
    store_leaf(s, 0, &[b"apple", b"cat"], Some(b"m"), Some(1)).await;
    store_leaf(s, 1, &[b"mango", b"pear"], None, None).await;
    let root = Node::index(IndexNode::from_children([
        (b"".to_vec(), left),
        (b"m".to_vec(), right),
    ]));
    s.create_root(&collection(), &root).await.unwrap();
}

// Models a leaf split whose parent is stale: R still routes every key to
// L0, while L0's right-link moves keys at and above "m" to L1.
async fn seed_stale_leaf_parent(s: &NodeStore) {
    let left = node_id(0);
    store_leaf(s, 0, &[b"apple", b"cat"], Some(b"m"), Some(1)).await;
    store_leaf(s, 1, &[b"mango", b"pear"], None, None).await;
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), left)])),
    )
    .await
    .unwrap();
}

// One key takes a stale left route while another reaches the same right
// leaf directly, so their path batches converge after admission.
async fn seed_converging_leaf_paths(s: &NodeStore) {
    let left = node_id(0);
    let right = node_id(1);
    store_leaf(s, 0, &[b"apple"], Some(b"m"), Some(1)).await;
    store_leaf(s, 1, &[b"pear", b"zebra"], None, None).await;
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([
            (Vec::new(), left),
            (b"t".to_vec(), right),
        ])),
    )
    .await
    .unwrap();
}

// Three leaves behind one stale parent exercise both a bounded scan and
// the leaf-to-leaf interface without involving another descent shape.
async fn seed_three_leaf_chain(s: &NodeStore) {
    let first = node_id(0);
    store_leaf(s, 0, &[b"apple"], Some(b"m"), Some(1)).await;
    store_leaf(s, 1, &[b"mango"], Some(b"t"), Some(4)).await;
    store_leaf(s, 4, &[b"zebra"], None, None).await;
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), first)])),
    )
    .await
    .unwrap();
}

// Corrupt right-links: L0 and L1 point at each other and share a high-key,
// so neither ever covers a key above it and a walk never terminates.
async fn seed_right_link_cycle(s: &NodeStore) {
    store_leaf(s, 0, &[b"apple"], Some(b"m"), Some(1)).await;
    store_leaf(s, 1, &[b"cat"], Some(b"m"), Some(0)).await;
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), node_id(0))])),
    )
    .await
    .unwrap();
}

// Models a split of an index node whose parent is stale: R still routes to I0,
// whose right-link moves the lookup to I1 before descending to L1.
async fn seed_stale_index_parent(s: &NodeStore) {
    let index_left = node_id(2);
    let index_right = node_id(3);
    let leaf_left = node_id(0);
    let leaf_right = node_id(1);
    store_leaf(s, 0, &[b"apple"], Some(b"m"), Some(1)).await;
    store_leaf(s, 1, &[b"pear"], None, None).await;
    s.store_node(
        &collection(),
        &index_left,
        &Node::index(IndexNode::from_children([(Vec::new(), leaf_left)]))
            .with_high_key(Some(b"m".to_vec()))
            .with_right_sibling(Some(index_right)),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        &collection(),
        &index_right,
        &Node::index(IndexNode::from_children([(b"m".to_vec(), leaf_right)])),
        None,
    )
    .await
    .unwrap();
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), index_left)])),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn single_leaf_collection_resolves_to_root_without_parent() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries([live(b"only")]));
    s.create_root(&collection(), &root).await.unwrap();

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let requirement = Requirement::after(s.timeline.currentness_barrier());
    let loc = router
        .route_key(&collection(), b"only", requirement)
        .await
        .unwrap();
    assert_eq!(loc.path, root_path());
    assert!(!loc.observation.is_absent());
    assert!(loc.node().unwrap().as_leaf().unwrap().exists(b"only"));
    assert!(
        router
            .parent_of(&collection(), b"only", &node_id(9), requirement)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn absent_collection_is_not_a_writable_empty_leaf() {
    let s = store();
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    assert!(matches!(
        router
            .route_key(
                &collection(),
                b"k",
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await,
        Err(StorageError::NotFound)
    ));
    // Structural traversal can still model absence as no reachable leaves.
    assert!(
        router
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .is_empty()
    );
    let requirement = Requirement::after(s.timeline.currentness_barrier());
    assert!(
        !router
            .node_reachable_at_key(&collection(), b"k", &node_id(9), requirement)
            .await
            .unwrap()
    );
    assert!(
        router
            .parent_of(&collection(), b"k", &node_id(9), requirement)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn descends_index_to_correct_leaf() {
    let s = store();
    seed_two_level(&s).await;
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);

    for (key, want_leaf) in [
        (b"apple".as_slice(), node_path(0)),
        (b"cat", node_path(0)),
        (b"mango", node_path(1)),
        (b"pear", node_path(1)),
        (b"zebra", node_path(1)),
    ] {
        let loc = router
            .route_key(
                &collection(),
                key,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(loc.path, want_leaf, "wrong leaf for key {key:?}");
    }
}

#[tokio::test]
async fn stale_leaf_right_hop_preserves_trace_and_reuses_cached_nodes() {
    let (backend, log) = recording_backend();
    seed_stale_leaf_parent(&store_over(backend.clone())).await;
    take_reads(&log);

    let cold = store_over(backend.clone());
    let router = TreeRouter::new(cold.nodes.clone(), std::num::NonZeroUsize::MIN);
    let loc = router
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    assert!(loc.node().unwrap().as_leaf().unwrap().exists(b"pear"));
    assert_eq!(
        take_reads(&log),
        [
            read("read", root_path()),
            read("read", node_path(0)),
            read("read", node_path(1)),
        ]
    );

    let warm = router
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(warm.path, loc.path);
    assert!(warm.node().unwrap().as_leaf().unwrap().exists(b"pear"));
    assert!(take_reads(&log).is_empty());

    let terminal_warm = store_over(backend);
    terminal_warm
        .reads()
        .load_node_state(&collection(), &node_id(1), Requirement::ANY)
        .await
        .unwrap();
    take_reads(&log);
    let loc = TreeRouter::new(terminal_warm.nodes.clone(), std::num::NonZeroUsize::MIN)
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    assert_eq!(
        take_reads(&log),
        [read("read", root_path()), read("read", node_path(0))]
    );
}

#[tokio::test]
async fn terminal_freshness_checks_only_the_leaf() {
    let (backend, log) = recording_backend();
    seed_stale_leaf_parent(&store_over(backend.clone())).await;
    take_reads(&log);

    let s = store_over(backend.clone());
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    router
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();
    take_reads(&log);

    let bound = s.timeline.currentness_barrier();
    let loc = router
        .route_key_checking_leaf(&collection(), b"pear", Requirement::after(bound))
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    assert_current_after(&loc, bound);
    assert_eq!(take_reads(&log), [read("read_if_modified", node_path(1))]);

    let mixed = store_over(backend);
    for byte in [0, 1] {
        mixed
            .reads()
            .load_node_state(&collection(), &node_id(byte), Requirement::ANY)
            .await
            .unwrap();
    }
    take_reads(&log);
    let bound = mixed.timeline.currentness_barrier();
    let loc = TreeRouter::new(mixed.nodes.clone(), std::num::NonZeroUsize::MIN)
        .route_key_checking_leaf(&collection(), b"pear", Requirement::after(bound))
        .await
        .unwrap();
    assert_current_after(&loc, bound);
    assert_eq!(
        take_reads(&log),
        [
            read("read", root_path()),
            read("read_if_modified", node_path(1)),
        ]
    );
}

#[tokio::test]
async fn a_walk_reuses_a_warm_sibling() {
    let (backend, log) = recording_backend();
    seed_stale_leaf_parent(&store_over(backend.clone())).await;
    take_reads(&log);

    let s = store_over(backend);
    s.reads()
        .load_node_state(&collection(), &node_id(1), Requirement::ANY)
        .await
        .unwrap();
    take_reads(&log);

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let first = router
        .first_leaf_at(&collection(), b"apple", Requirement::ANY)
        .await
        .unwrap()
        .unwrap();
    take_reads(&log);
    let middle = router
        .walk_leaves(
            &collection(),
            None,
            WalkExtent::WholeRange,
            Requirement::ANY,
        )
        .next(&first)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(middle.path, node_path(1));
    assert!(take_reads(&log).is_empty());
}

#[tokio::test]
async fn bounded_scan_is_inclusive_without_prefetching() {
    let (backend, log) = recording_backend();
    seed_three_leaf_chain(&store_over(backend.clone())).await;
    take_reads(&log);

    let bounded = store_over(backend.clone());
    let leaves = TreeRouter::new(bounded.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves_through(&collection(), b"apple", Some(b"mango"), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(
        leaves.iter().map(|leaf| &leaf.path).collect::<Vec<_>>(),
        [&node_path(0), &node_path(1)]
    );
    assert_eq!(
        take_reads(&log),
        [
            read("read", root_path()),
            read("read", node_path(0)),
            read("read", node_path(1)),
        ],
        "the inclusive middle bound must not prefetch its successor"
    );

    let terminal_warm = store_over(backend);
    terminal_warm
        .reads()
        .load_node_state(&collection(), &node_id(4), Requirement::ANY)
        .await
        .unwrap();
    take_reads(&log);
    let leaves = TreeRouter::new(terminal_warm.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(&collection(), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(
        leaves.iter().map(|leaf| &leaf.path).collect::<Vec<_>>(),
        [&node_path(0), &node_path(1), &node_path(4)]
    );
    assert_eq!(
        take_reads(&log),
        [
            read("read", root_path()),
            read("read", node_path(0)),
            read("read", node_path(1)),
        ]
    );
}

#[tokio::test]
async fn index_right_hop_preserves_visit_order_and_topology() {
    let (backend, log) = recording_backend();
    seed_stale_index_parent(&store_over(backend.clone())).await;
    take_reads(&log);

    let s = store_over(backend);
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let loc = router
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    assert_eq!(
        take_reads(&log),
        [
            read("read", root_path()),
            read("read", node_path(2)),
            read("read", node_path(3)),
            read("read", node_path(1)),
        ]
    );

    assert!(
        router
            .node_reachable_at_key(&collection(), b"pear", &node_id(3), Requirement::ANY)
            .await
            .unwrap()
    );
    let parent = router
        .parent_of(&collection(), b"pear", &node_id(1), Requirement::ANY)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.path, node_path(3));
    assert!(matches!(parent.node().unwrap().body(), NodeBody::Index(_)));
    // The parent of an index node is one level higher.
    let parent = router
        .parent_of(&collection(), b"pear", &node_id(3), Requirement::ANY)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.path, root_path());
    assert!(take_reads(&log).is_empty());
}

// ADR-031 P0 regression: a reader that cached the root as a leaf must
// refresh it before routing after another reader rewrites it as an index.
#[tokio::test]
async fn leaf_observation_refreshes_a_stale_root_before_routing() {
    let (backend, log) = recording_backend();
    let reader = store_over(backend.clone());
    let writer = store_over(backend);

    writer
        .create_root(
            &collection(),
            &Node::leaf(LeafBody::from_entries([live(b"apple"), live(b"pear")])),
        )
        .await
        .unwrap();
    let router = TreeRouter::new(reader.nodes.clone(), std::num::NonZeroUsize::MIN);
    router
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();

    writer
        .store_node(
            &collection(),
            &node_id(0),
            &leaf(&[b"apple"], Some(b"m"), Some(&node_id(1))),
            None,
        )
        .await
        .unwrap();
    writer
        .store_node(
            &collection(),
            &node_id(1),
            &leaf(&[b"pear"], None, None),
            None,
        )
        .await
        .unwrap();
    let (_, observation) = writer
        .load_root(
            &collection(),
            Requirement::after(writer.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(
        writer
            .store_node_at(
                observation.path(),
                &Node::index(IndexNode::from_children([
                    (Vec::new(), node_id(0)),
                    (b"m".to_vec(), node_id(1)),
                ])),
                &observation
            )
            .await
            .unwrap()
            .is_some()
    );
    take_reads(&log);

    let bound = reader.timeline.currentness_barrier();
    let loc = router
        .route_key_checking_leaf(&collection(), b"pear", Requirement::after(bound))
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    assert_current_after(&loc, bound);
    assert!(loc.node().unwrap().as_leaf().unwrap().exists(b"pear"));
    assert_eq!(
        take_reads(&log),
        [
            read("read_if_modified", root_path()),
            read("read", node_path(1)),
        ]
    );
}

#[tokio::test]
async fn topology_queries_ignore_off_path_nodes_and_classify_dangling_links() {
    let (backend, log) = recording_backend();
    seed_two_level(&store_over(backend.clone())).await;
    take_reads(&log);
    let s = store_over(backend);
    assert!(
        !TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
            .node_reachable_at_key(&collection(), b"pear", &node_id(0), Requirement::ANY)
            .await
            .unwrap()
    );
    assert_eq!(
        take_reads(&log),
        [read("read", root_path()), read("read", node_path(1))],
        "reachability follows the key path and never reads the target directly"
    );

    let dangling = store();
    dangling
        .create_root(
            &collection(),
            &Node::index(IndexNode::from_children([(Vec::new(), node_id(9))])),
        )
        .await
        .unwrap();
    let router = TreeRouter::new(dangling.nodes.clone(), std::num::NonZeroUsize::MIN);
    assert!(
        !router
            .node_reachable_at_key(&collection(), b"pear", &node_id(8), Requirement::ANY)
            .await
            .unwrap()
    );
    assert!(matches!(
        router
            .parent_of(&collection(), b"pear", &node_id(8), Requirement::ANY)
            .await,
        Err(StorageError::NotFound)
    ));
}

#[tokio::test]
async fn group_keys_by_leaf_routes_and_preserves_order() {
    let s = store();
    seed_two_level(&s).await;
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);

    let groups = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(CollectionAddress::root("db"), b"cat"), 'c'),
                (
                    LogicalKey::new(CollectionAddress::root("db"), b"mango"),
                    'm',
                ),
                (
                    LogicalKey::new(CollectionAddress::root("db"), b"apple"),
                    'a',
                ),
            ],
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();

    assert_eq!(groups.len(), 2, "keys split across two leaves");
    let l0 = groups
        .iter()
        .find(|group| group.path() == &node_path(0))
        .unwrap();
    assert_eq!(
        l0.keys,
        vec![(b"cat".to_vec(), 'c'), (b"apple".to_vec(), 'a')],
        "same-leaf keys keep input order"
    );
    let l1 = groups
        .iter()
        .find(|group| group.path() == &node_path(1))
        .unwrap();
    assert_eq!(l1.keys, vec![(b"mango".to_vec(), 'm')]);
}

/// Holds backend reads until the test releases the current set.
struct ReadGate {
    parked: AtomicUsize,
    released: AtomicUsize,
}

impl ReadGate {
    fn install(backend: &Arc<HookBackend>) -> Arc<Self> {
        let gate = Arc::new(Self {
            parked: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
        });
        backend.set_before({
            let gate = gate.clone();
            move |operation| {
                if !matches!(
                    operation,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                ) {
                    return Box::pin(std::future::ready(Ok(())));
                }
                let gate = gate.clone();
                Box::pin(async move {
                    gate.park().await;
                    Ok(())
                })
            }
        });
        gate
    }

    async fn park(&self) {
        let ticket = self.parked.fetch_add(1, Ordering::SeqCst);
        while self.released.load(Ordering::SeqCst) <= ticket {
            tokio::task::yield_now().await;
        }
    }

    fn release_parked(&self) -> usize {
        let parked = self.parked.load(Ordering::SeqCst);
        parked - self.released.swap(parked, Ordering::SeqCst)
    }
}

async fn read_widths<F: Future>(routing: F, gate: &ReadGate) -> (F::Output, Vec<usize>) {
    let mut routing = std::pin::pin!(routing);
    let mut widths = Vec::new();
    loop {
        let mut stable = 0;
        let mut seen = gate.parked.load(Ordering::SeqCst);
        let settled = loop {
            if let Poll::Ready(output) = poll_fn(|cx| Poll::Ready(routing.as_mut().poll(cx))).await
            {
                break Some(output);
            }
            let parked = gate.parked.load(Ordering::SeqCst);
            if parked == seen {
                stable += 1;
                if stable == 8 {
                    break None;
                }
            } else {
                seen = parked;
                stable = 0;
            }
            tokio::task::yield_now().await;
        };
        match settled {
            Some(output) => return (output, widths),
            None => {
                let width = gate.release_parked();
                assert!(width > 0, "routing stopped without loading a node");
                widths.push(width);
            }
        }
    }
}

async fn seed_distinct_leaf_collections(store: &NodeStore, count: usize) -> Vec<CollectionAddress> {
    let mut collections = Vec::new();
    for index in 0..count {
        let id = CollectionId::from_bytes([index as u8 + 1; 16]);
        let collection = CollectionAddress::new("db", id);
        store
            .create_root(
                &collection,
                &Node::leaf(LeafBody::from_entries([live(b"k")])),
            )
            .await
            .unwrap();
        collections.push(collection);
    }
    collections
}

#[tokio::test]
async fn distinct_cold_leaves_obey_the_routing_bound() {
    for (leaves, expected) in [
        (1usize, vec![1usize]),
        (2, vec![2]),
        (8, vec![8]),
        (32, vec![16, 16]),
    ] {
        let backend = hook_backend();
        let collections =
            seed_distinct_leaf_collections(&store_over(backend.clone()).nodes, leaves).await;
        let gate = ReadGate::install(&backend);
        let cold = store_over(backend);
        let router = TreeRouter::new(cold.nodes.clone(), limit(16));
        let items = collections
            .into_iter()
            .map(|collection| (LogicalKey::new(collection, b"k"), ()));
        let (groups, widths) = read_widths(
            router.route_keys_checking_leaf(items, Requirement::ANY),
            &gate,
        )
        .await;

        assert_eq!(groups.unwrap().len(), leaves);
        assert_eq!(widths, expected);
    }
}

#[tokio::test]
async fn routing_bound_counts_paths_instead_of_keys() {
    let backend = hook_backend();
    seed_two_level(&store_over(backend.clone()).nodes).await;
    let gate = ReadGate::install(&backend);
    let cold = store_over(backend);
    let router = TreeRouter::new(cold.nodes.clone(), limit(2));
    let items = [b"cat".as_slice(), b"mango", b"apple", b"pear"]
        .into_iter()
        .map(|key| (LogicalKey::new(collection(), key), ()));
    let (groups, widths) = read_widths(
        router.route_keys_checking_leaf(items, Requirement::ANY),
        &gate,
    )
    .await;

    assert_eq!(widths, vec![1, 2]);
    let mut groups: Vec<_> = groups
        .unwrap()
        .iter()
        .map(|group| (group.path().clone(), group.keys.len()))
        .collect();
    // The order of the groups is not part of the contract.
    groups.sort();
    assert_eq!(groups, vec![(node_path(0), 2), (node_path(1), 2)]);
}

#[tokio::test]
async fn path_batched_grouping_loads_each_shared_path_once() {
    let (backend, log) = recording_backend();
    seed_two_level(&store_over(backend.clone())).await;
    take_reads(&log);
    let cold = store_over(backend);
    let router = TreeRouter::new(cold.nodes.clone(), NonZeroUsize::new(16).unwrap());

    let groups = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(collection(), b"pear"), 0),
                (LogicalKey::new(collection(), b"apple"), 1),
                (LogicalKey::new(collection(), b"mango"), 2),
                (LogicalKey::new(collection(), b"cat"), 3),
            ],
            Requirement::ANY,
        )
        .await
        .unwrap();

    assert_eq!(groups.len(), 2);
    let reads = take_reads(&log);
    assert_eq!(reads.len(), 3);
    assert_eq!(
        reads
            .iter()
            .filter(|read| read.1 == root_path().to_string())
            .count(),
        1
    );
    assert_eq!(
        reads
            .iter()
            .filter(|read| read.1 == node_path(0).to_string())
            .count(),
        1
    );
    assert_eq!(
        reads
            .iter()
            .filter(|read| read.1 == node_path(1).to_string())
            .count(),
        1
    );
}

#[tokio::test]
async fn converging_path_batches_reuse_the_loaded_leaf_and_preserve_order() {
    let (backend, log) = recording_backend();
    seed_converging_leaf_paths(&store_over(backend.clone())).await;
    take_reads(&log);
    let cold = store_over(backend);
    let router = TreeRouter::new(cold.nodes.clone(), NonZeroUsize::new(2).unwrap());

    let groups = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(collection(), b"pear"), 0),
                (LogicalKey::new(collection(), b"zebra"), 1),
            ],
            Requirement::ANY,
        )
        .await
        .unwrap();

    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].keys,
        vec![(b"pear".to_vec(), 0), (b"zebra".to_vec(), 1)]
    );
    let reads = take_reads(&log);
    assert_eq!(reads.len(), 3);
    assert_eq!(
        reads
            .iter()
            .filter(|read| read.1 == node_path(1).to_string())
            .count(),
        1,
        "a converged batch reuses the active path load"
    );
}

#[tokio::test]
async fn one_grouped_key_uses_the_direct_descent_sequence() {
    let (backend, log) = recording_backend();
    seed_two_level(&store_over(backend.clone())).await;
    take_reads(&log);
    let cold = store_over(backend);

    let groups = TreeRouter::new(cold.nodes.clone(), NonZeroUsize::new(16).unwrap())
        .route_keys_checking_leaf(
            [(LogicalKey::new(collection(), b"pear"), ())],
            Requirement::ANY,
        )
        .await
        .unwrap();

    assert_eq!(groups.len(), 1);
    assert_eq!(
        take_reads(&log),
        [read("read", root_path()), read("read", node_path(1))]
    );
}

// Instance `b` caches the absence of the root and of a leaf, and instance
// `a` then creates the tree. A route at `ANY` gives the cached absence. A
// route at a bound after the creation finds the leaf, also in a batch.
#[tokio::test]
async fn a_bounded_route_reads_past_a_cached_absence() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let a = store_over(backend.clone());
    let b = store_over(backend);
    for path in [root_path(), node_path(1)] {
        let cached = b
            .nodes
            .reads()
            .load_node_at_state(&path, Requirement::ANY)
            .await;
        assert!(cached.unwrap().is_absent());
    }
    seed_two_level(&a.nodes).await;
    let router = TreeRouter::new(b.nodes.clone(), NonZeroUsize::new(2).unwrap());
    let key = |raw: &[u8]| (LogicalKey::new(collection(), raw), ());

    assert!(matches!(
        router
            .route_key_checking_leaf(&collection(), b"pear", Requirement::ANY)
            .await,
        Err(StorageError::NotFound)
    ));
    assert!(matches!(
        router
            .route_keys_checking_leaf([key(b"apple"), key(b"pear")], Requirement::ANY)
            .await,
        Err(StorageError::NotFound)
    ));

    let bound = Requirement::after(b.timeline.currentness_barrier());
    let routed = router
        .route_key_checking_leaf(&collection(), b"pear", bound)
        .await
        .unwrap();
    assert_eq!(routed.path, node_path(1));
    let groups = router
        .route_keys_checking_leaf([key(b"apple"), key(b"pear")], bound)
        .await
        .unwrap();
    let mut paths: Vec<_> = groups.iter().map(|group| group.path().clone()).collect();
    paths.sort();
    assert_eq!(paths, [node_path(0), node_path(1)]);
}

#[tokio::test]
async fn grouped_routing_classifies_the_collection_that_failed() {
    let s = store();
    let router = TreeRouter::new(s.nodes.clone(), NonZeroUsize::new(2).unwrap());
    let root = CollectionAddress::root("db");
    let child = CollectionAddress::new("db", CollectionId::from_bytes([1; 16]));
    let requirement = Requirement::after(s.timeline.currentness_barrier());

    let root_error = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(root.clone(), b"root"), ()),
                (LogicalKey::new(child.clone(), b"child"), ()),
            ],
            requirement,
        )
        .await;
    assert!(matches!(root_error, Err(StorageError::NotFound)));

    let child_error = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(child, b"child"), ()),
                (LogicalKey::new(root, b"root"), ()),
            ],
            requirement,
        )
        .await;
    assert!(matches!(child_error, Err(StorageError::StaleCollection)));
}

#[tokio::test]
async fn leaf_at_reads_the_named_child_without_self_correcting() {
    let s = store();
    seed_stale_leaf_parent(&s).await;
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let requirement = Requirement::after(s.timeline.currentness_barrier());

    // Routing steps right off L0, which no longer covers "pear".
    let routed = router
        .route_key(&collection(), b"pear", requirement)
        .await
        .unwrap();
    assert_eq!(routed.path, node_path(1));

    let named = router
        .leaf_at(&collection(), &node_id(0), requirement)
        .await
        .unwrap();
    assert_eq!(named.path, node_path(0));
    assert!(
        !named.node().unwrap().covers(b"pear"),
        "naming a child must not follow its right-link"
    );
    assert!(matches!(
        router
            .leaf_at(&collection(), &node_id(9), requirement)
            .await,
        Err(StorageError::NotFound)
    ));
}

#[tokio::test]
async fn grouped_routing_bounds_right_link_walks() {
    let s = store();
    let first = NodeId::from_bytes(0_u128.to_le_bytes());
    for hop in 0..=MAX_SELF_CORRECTING_HOPS {
        let id = NodeId::from_bytes((hop as u128).to_le_bytes());
        let next = NodeId::from_bytes((hop as u128 + 1).to_le_bytes());
        let node = if hop == MAX_SELF_CORRECTING_HOPS {
            leaf(&[b"pear", b"zebra"], None, None)
        } else {
            leaf(&[], Some(b"m"), Some(&next))
        };
        s.store_node(&collection(), &id, &node, None).await.unwrap();
    }
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), first)])),
    )
    .await
    .unwrap();

    // A finite overlong walk must fail before the cyclic batch can hang
    // if its correction bound is removed.
    for s in [s, {
        let cyclic = store();
        seed_right_link_cycle(&cyclic).await;
        cyclic
    }] {
        let router = TreeRouter::new(s.nodes.clone(), limit(2));
        let result = router
            .route_keys_checking_leaf(
                [
                    (LogicalKey::new(collection(), b"pear"), ()),
                    (LogicalKey::new(collection(), b"zebra"), ()),
                ],
                Requirement::ANY,
            )
            .await;
        let error = result
            .err()
            .expect("an excessive right-link walk must fail");
        assert!(
            error.to_string().contains("right-link hop bound"),
            "unexpected routing error: {error}"
        );
    }
}

#[tokio::test]
async fn grouped_routing_counts_right_hops_per_key_and_level() {
    let s = store();
    let hops = MAX_SELF_CORRECTING_HOPS / 2 + 1;
    let leaf_start = hops + 1;
    let last = leaf_start + hops;
    let id_at = |index: usize| NodeId::from_bytes((index as u128).to_le_bytes());
    for index in 0..=last {
        let node = if index < leaf_start {
            Node::index(IndexNode::from_children([(Vec::new(), id_at(leaf_start))]))
        } else if index == last {
            leaf(&[b"pear", b"zebra"], None, None)
        } else {
            leaf(&[], None, None)
        };
        let node = if index == hops || index == last {
            node
        } else {
            node.with_high_key(Some(b"m".to_vec()))
                .with_right_sibling(Some(id_at(index + 1)))
        };
        s.store_node(&collection(), &id_at(index), &node, None)
            .await
            .unwrap();
    }
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), id_at(0))])),
    )
    .await
    .unwrap();

    let router = TreeRouter::new(s.nodes.clone(), limit(2));
    let groups = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(collection(), b"pear"), ()),
                (LogicalKey::new(collection(), b"zebra"), ()),
            ],
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].path(),
        &ObjectPath::Node {
            collection: collection(),
            id: id_at(last),
        }
    );
    assert_eq!(
        groups[0].keys,
        vec![(b"pear".to_vec(), ()), (b"zebra".to_vec(), ())]
    );
}

#[tokio::test]
async fn a_right_link_cycle_fails_routing_instead_of_walking_forever() {
    let s = store();
    seed_right_link_cycle(&s).await;
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);

    let routing = router
        .route_key(
            &collection(),
            b"zebra",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .expect_err("a cycle must not route");
    assert!(
        routing.to_string().contains("right-link hop bound"),
        "unexpected routing error: {routing}"
    );
}

// Seeds P (apple) -> L (grape) -> R (pear) under one root, split at "f"
// and "m", as they are before L merges into R.
async fn seed_merge_neighbors(s: &NodeStore) {
    store_leaf(s, 0, &[b"apple"], Some(b"f"), Some(2)).await;
    for (byte, node) in [
        (
            2,
            leaf(&[b"grape"], Some(b"m"), Some(&node_id(1))).with_low_key(b"f".to_vec()),
        ),
        (1, leaf(&[b"pear"], None, None).with_low_key(b"m".to_vec())),
    ] {
        s.store_node(&collection(), &node_id(byte), &node, None)
            .await
            .unwrap();
    }
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([
            (Vec::new(), node_id(0)),
            (b"f".to_vec(), node_id(2)),
            (b"m".to_vec(), node_id(1)),
        ])),
    )
    .await
    .unwrap();
}

// Lands the merge of L into R: the absorb gives R the entries and the low
// key of L, then the drain empties L.
async fn merge_middle_leaf_into_right(s: &TestStore) {
    let fresh = Requirement::after(s.timeline.currentness_barrier());
    let (_, target) = s
        .load_node(&collection(), &node_id(1), fresh)
        .await
        .unwrap();
    let absorbed = leaf(&[b"grape", b"pear"], None, None).with_low_key(b"f".to_vec());
    assert!(
        s.store_node(&collection(), &node_id(1), &absorbed, Some(&target))
            .await
            .unwrap()
    );
    let (mut source, observed) = s
        .load_node(&collection(), &node_id(2), fresh)
        .await
        .unwrap();
    source.drain(node_id(1));
    assert!(
        s.store_node(&collection(), &node_id(2), &source, Some(&observed))
            .await
            .unwrap()
    );
}

// Returns a router that cached the root and R before L merged into R.
async fn router_with_stale_merge_target() -> TreeRouter {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = store_over(backend.clone());
    seed_merge_neighbors(&writer).await;
    let reader = store_over(backend);
    let router = TreeRouter::new(reader.nodes.clone(), std::num::NonZeroUsize::MIN);
    router
        .route_key(&collection(), b"pear", Requirement::ANY)
        .await
        .unwrap();
    merge_middle_leaf_into_right(&writer).await;
    router
}

#[tokio::test]
async fn routes_and_leaf_chains_skip_drained_nodes() {
    let s = store();
    seed_merge_neighbors(&s).await;
    merge_middle_leaf_into_right(&s).await;
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let fresh = Requirement::after(s.timeline.currentness_barrier());

    let loc = router
        .route_key(&collection(), b"grape", fresh)
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    let leaves = router.leaves(&collection(), fresh).await.unwrap();
    assert_eq!(
        leaves.iter().map(|leaf| &leaf.path).collect::<Vec<_>>(),
        [&node_path(0), &node_path(1)]
    );
}

#[tokio::test]
async fn a_route_reads_a_stale_merge_target_again() {
    let router = router_with_stale_merge_target().await;

    let loc = router
        .route_key(&collection(), b"grape", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(1));
    assert!(loc.node().unwrap().as_leaf().unwrap().exists(b"grape"));
}

#[tokio::test]
async fn batch_routing_reads_a_stale_merge_target_again() {
    let router = router_with_stale_merge_target().await;

    let groups = router
        .route_keys_checking_leaf(
            [
                (LogicalKey::new(collection(), b"grape"), 'g'),
                (LogicalKey::new(collection(), b"pear"), 'p'),
            ],
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].path(), &node_path(1));
    assert_eq!(
        groups[0].keys,
        vec![(b"grape".to_vec(), 'g'), (b"pear".to_vec(), 'p')]
    );
    assert!(
        groups[0]
            .node()
            .unwrap()
            .as_leaf()
            .unwrap()
            .exists(b"grape")
    );
}

#[tokio::test]
async fn a_leaf_chain_reads_a_stale_merge_target_again() {
    let router = router_with_stale_merge_target().await;

    let first = router
        .first_leaf_at(&collection(), b"apple", Requirement::ANY)
        .await
        .unwrap()
        .unwrap();
    let next = router
        .walk_leaves(
            &collection(),
            None,
            WalkExtent::WholeRange,
            Requirement::ANY,
        )
        .next(&first)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.path, node_path(1));
    assert!(next.node().unwrap().as_leaf().unwrap().exists(b"grape"));
}

#[tokio::test]
async fn a_reconciled_parent_entry_reads_a_stale_index_target_again() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = store_over(backend.clone());
    store_leaf(&writer, 0, &[b"apple"], Some(b"m"), Some(1)).await;
    writer
        .store_node(
            &collection(),
            &node_id(1),
            &leaf(&[b"pear"], None, None).with_low_key(b"m".to_vec()),
            None,
        )
        .await
        .unwrap();
    let target = Node::index(IndexNode::from_children([(b"m".to_vec(), node_id(1))]))
        .with_low_key(b"m".to_vec());
    writer
        .store_node(&collection(), &node_id(3), &target, None)
        .await
        .unwrap();
    let reader = store_over(backend);
    reader
        .reads()
        .load_node_state(&collection(), &node_id(3), Requirement::ANY)
        .await
        .unwrap();

    // The index merge moved the whole range into the target, and the
    // reconciled root names only the target.
    let fresh = Requirement::after(writer.timeline.currentness_barrier());
    let (_, observed) = writer
        .load_node(&collection(), &node_id(3), fresh)
        .await
        .unwrap();
    let absorbed = Node::index(IndexNode::from_children([
        (Vec::new(), node_id(0)),
        (b"m".to_vec(), node_id(1)),
    ]));
    assert!(
        writer
            .store_node(&collection(), &node_id(3), &absorbed, Some(&observed))
            .await
            .unwrap()
    );
    writer
        .create_root(
            &collection(),
            &Node::index(IndexNode::from_children([(Vec::new(), node_id(3))])),
        )
        .await
        .unwrap();

    let loc = TreeRouter::new(reader.nodes.clone(), std::num::NonZeroUsize::MIN)
        .route_key(&collection(), b"apple", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(loc.path, node_path(0));
}

#[tokio::test]
async fn a_current_node_above_the_key_fails_routing() {
    let s = store();
    s.store_node(
        &collection(),
        &node_id(1),
        &leaf(&[b"pear"], None, None).with_low_key(b"m".to_vec()),
        None,
    )
    .await
    .unwrap();
    s.create_root(
        &collection(),
        &Node::index(IndexNode::from_children([(Vec::new(), node_id(1))])),
    )
    .await
    .unwrap();

    let routing = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .route_key(&collection(), b"apple", Requirement::ANY)
        .await
        .expect_err("a node above the key must not route it");
    assert!(
        routing.to_string().contains("starts above the key"),
        "unexpected routing error: {routing}"
    );
}

// The low key of the node that starts at leaf `first` of a wide tree.
fn separator(first: u8) -> Vec<u8> {
    if first == 0 { vec![] } else { vec![first] }
}

// Seeds `leaves` chained leaves, where leaf `i` has ID `i` and covers the keys
// from `[i]` to `[i + 1]`. Each group of `indexes` names the leaves that one
// index node lists. The first leaf of a group starts the range of its index
// node. One group makes the tree root the only index node.
async fn seed_wide_tree(s: &NodeStore, leaves: u8, indexes: &[&[u8]]) {
    for i in 0..leaves {
        let right = (i + 1 < leaves).then_some(i + 1);
        let high = right.map(|right| vec![right]);
        let node =
            leaf(&[&[i]], high.as_deref(), right.map(node_id).as_ref()).with_low_key(separator(i));
        s.store_node(&collection(), &node_id(i), &node, None)
            .await
            .unwrap();
    }
    let index =
        |group: &[u8]| IndexNode::from_children(group.iter().map(|i| (separator(*i), node_id(*i))));
    let [only] = indexes else {
        let index_id = |position: usize| node_id(200 + position as u8);
        for (position, group) in indexes.iter().enumerate() {
            let next = indexes.get(position + 1);
            let node = Node::index(index(group))
                .with_low_key(separator(group[0]))
                .with_high_key(next.map(|next| separator(next[0])))
                .with_right_sibling(next.map(|_| index_id(position + 1)));
            s.store_node(&collection(), &index_id(position), &node, None)
                .await
                .unwrap();
        }
        let children = indexes
            .iter()
            .enumerate()
            .map(|(position, group)| (separator(group[0]), index_id(position)));
        let root = Node::index(IndexNode::from_children(children));
        s.create_root(&collection(), &root).await.unwrap();
        return;
    };
    s.create_root(&collection(), &Node::index(index(only)))
        .await
        .unwrap();
}

// Merges leaf `source` of a wide tree into leaf `source + 1`. The index node
// does not show the merge.
async fn merge_into_next(s: &TestStore, source: u8) {
    let fresh = Requirement::after(s.timeline.currentness_barrier());
    let target = node_id(source + 1);
    let (mut drained, observed) = s
        .load_node(&collection(), &node_id(source), fresh)
        .await
        .unwrap();
    let (old_target, observed_target) = s.load_node(&collection(), &target, fresh).await.unwrap();
    let absorbed = leaf(
        &[&[source], &[source + 1]],
        old_target.high_key(),
        old_target.right_sibling().as_ref(),
    )
    .with_low_key(drained.low_key().to_vec());
    drained.drain(target);
    for (id, node, expected) in [
        (&target, &absorbed, &observed_target),
        (&node_id(source), &drained, &observed),
    ] {
        let stored = s
            .store_node(&collection(), id, node, Some(expected))
            .await
            .unwrap();
        assert!(stored);
    }
}

// Shows the merge of `source` into `source + 1` in the tree root.
async fn reconcile_merge(s: &TestStore, source: u8) {
    let fresh = Requirement::after(s.timeline.currentness_barrier());
    let (root, observed) = s.load_root(&collection(), fresh).await.unwrap();
    let NodeBody::Index(index) = root.body() else {
        panic!("the tree root must be an index node");
    };
    let mut index = index.clone();
    let (source, target) = (node_id(source), node_id(source + 1));
    let (drained, _) = s.load_node(&collection(), &source, fresh).await.unwrap();
    let (absorbed, _) = s.load_node(&collection(), &target, fresh).await.unwrap();
    index.reconcile(&[(source, &drained), (target, &absorbed)]);
    assert!(index.children().all(|(_, child)| child != source));
    let stored = s
        .store_node_at(observed.path(), &Node::index(index), &observed)
        .await
        .unwrap()
        .is_some();
    assert!(stored);
}

// Walks at most `stop_after` leaves from the one that covers `start`, and
// returns the first key byte of each leaf.
async fn walk(
    router: &TreeRouter,
    start: &[u8],
    end: Option<&[u8]>,
    extent: WalkExtent,
    stop_after: usize,
) -> Vec<u8> {
    let collection = collection();
    let mut leaf = router
        .first_leaf_at(&collection, start, Requirement::ANY)
        .await
        .unwrap()
        .unwrap();
    let mut walk = router.walk_leaves(&collection, end, extent, Requirement::ANY);
    let mut visited = Vec::new();
    loop {
        let entries = leaf.node().unwrap().as_leaf().unwrap();
        visited.push(entries.entries().next().unwrap().key[0]);
        if visited.len() == stop_after {
            return visited;
        }
        match walk.next(&leaf).await.unwrap() {
            Some(next) => leaf = next,
            None => return visited,
        }
    }
}

// The first two reads of each walk are the tree root and the first leaf.
#[tokio::test]
async fn a_walk_loads_its_leaves_in_batches() {
    let all: Vec<u8> = (0..40).collect();
    for (extent, end, stop_after, expected) in [
        (WalkExtent::WholeRange, None, 40, vec![1, 1, 16, 16, 7]),
        // The end is in leaf 9, so the walk loads no leaf after it.
        (WalkExtent::WholeRange, Some(9), 40, vec![1, 1, 9]),
        (WalkExtent::WholeRange, Some(0), 40, vec![1, 1]),
        (
            WalkExtent::CanStopEarly,
            None,
            40,
            vec![1, 1, 1, 2, 4, 8, 16, 8],
        ),
        (WalkExtent::CanStopEarly, Some(4), 40, vec![1, 1, 1, 2, 1]),
        (WalkExtent::CanStopEarly, None, 1, vec![1, 1]),
        (WalkExtent::CanStopEarly, None, 3, vec![1, 1, 1, 2]),
    ] {
        let backend = hook_backend();
        seed_wide_tree(&store_over(backend.clone()), 40, &[&all]).await;
        let gate = ReadGate::install(&backend);
        let router = TreeRouter::new(store_over(backend).nodes, limit(16));
        let end = end.map(|end| [end]);
        let (visited, widths) = read_widths(
            walk(
                &router,
                b"",
                end.as_ref().map(|end| &end[..]),
                extent,
                stop_after,
            ),
            &gate,
        )
        .await;

        let last = end.map_or(39, |[end]| end).min(stop_after as u8 - 1);
        assert_eq!(visited, all[..=usize::from(last)]);
        assert_eq!(
            widths, expected,
            "{extent:?} to {end:?}, stop at {stop_after}"
        );
    }
}

#[tokio::test]
async fn a_walk_loads_batches_across_index_nodes() {
    let backend = hook_backend();
    seed_wide_tree(
        &store_over(backend.clone()),
        8,
        &[&[0, 1, 2, 3], &[4, 5, 6, 7]],
    )
    .await;
    let gate = ReadGate::install(&backend);
    let router = TreeRouter::new(store_over(backend).nodes, limit(16));
    let (visited, widths) =
        read_widths(walk(&router, b"", None, WalkExtent::WholeRange, 8), &gate).await;

    assert_eq!(visited, (0..8).collect::<Vec<_>>());
    // Two index levels and a leaf, a batch, the next index node, and a batch.
    assert_eq!(widths, [1, 1, 1, 3, 1, 4]);
}

// The index node lists neither leaf 2, 3, nor 6. The right links still give
// every leaf in order, and no leaf is read twice.
#[tokio::test]
async fn a_walk_visits_leaves_that_the_index_does_not_list() {
    for extent in [WalkExtent::WholeRange, WalkExtent::CanStopEarly] {
        let (backend, log) = recording_backend();
        seed_wide_tree(&store_over(backend.clone()), 8, &[&[0, 1, 4, 5, 7]]).await;
        take_reads(&log);
        let router = TreeRouter::new(store_over(backend).nodes, limit(16));

        assert_eq!(
            walk(&router, b"", None, extent, 8).await,
            (0..8).collect::<Vec<_>>()
        );
        // The tree root and the leaves.
        assert_eq!(take_reads(&log).len(), 9);
    }
}

// The left neighbor of a merged leaf still links to it, but the index node
// lists only the merge target. The drained leaf needs a read of its own only
// if it is not the first leaf of a batch.
#[tokio::test]
async fn a_batch_has_the_target_of_a_merge() {
    for (source, expected) in [(1, vec![1, 1, 7]), (3, vec![1, 1, 6, 1])] {
        let backend = hook_backend();
        let writer = store_over(backend.clone());
        seed_wide_tree(&writer, 8, &[&[0, 1, 2, 3, 4, 5, 6, 7]]).await;
        merge_into_next(&writer, source).await;
        reconcile_merge(&writer, source).await;
        let gate = ReadGate::install(&backend);
        let router = TreeRouter::new(store_over(backend).nodes, limit(16));
        let (visited, widths) =
            read_widths(walk(&router, b"", None, WalkExtent::WholeRange, 8), &gate).await;

        // The merge target starts with the key of the merged leaf.
        let merged: Vec<_> = (0..8).filter(|i| *i != source + 1).collect();
        assert_eq!(visited, merged);
        assert_eq!(widths, expected);
    }
}

// A stale index node lists the merged leaf 3 for the low key of leaf 4. The
// walk does not need leaf 3, so it does not load it.
#[tokio::test]
async fn a_walk_from_a_merge_target_does_not_load_the_merged_leaf() {
    let backend = hook_backend();
    let writer = store_over(backend.clone());
    seed_wide_tree(&writer, 8, &[&[0, 1, 2, 3, 4, 5, 6, 7]]).await;
    merge_into_next(&writer, 3).await;
    let gate = ReadGate::install(&backend);
    let router = TreeRouter::new(store_over(backend).nodes, limit(16));
    let (visited, widths) =
        read_widths(walk(&router, &[4], None, WalkExtent::WholeRange, 8), &gate).await;

    assert_eq!(visited, [3, 5, 6, 7]);
    assert_eq!(widths, [1, 1, 3]);
}

// The walk loads leaf 3 early, and then leaf 2 merges into it. The index node
// does not list leaf 2, so the walk finds the merge only at its right link.
#[tokio::test]
async fn a_walk_reads_a_leaf_of_a_batch_again_after_a_merge_into_it() {
    let (backend, log) = recording_backend();
    let writer = store_over(backend.clone());
    seed_wide_tree(&writer, 5, &[&[0, 1, 3, 4]]).await;
    let router = TreeRouter::new(store_over(backend).nodes, limit(16));
    let collection = collection();
    let first = router
        .first_leaf_at(&collection, b"", Requirement::ANY)
        .await
        .unwrap()
        .unwrap();
    let mut walk = router.walk_leaves(&collection, None, WalkExtent::WholeRange, Requirement::ANY);
    take_reads(&log);
    let second = walk.next(&first).await.unwrap().unwrap();
    let batch = take_reads(&log);
    assert!(batch.contains(&read("read", node_path(3))));
    merge_into_next(&writer, 2).await;

    let target = walk.next(&second).await.unwrap().unwrap();
    assert_eq!(target.path, node_path(3));
    let leaf = target.node().unwrap().as_leaf().unwrap();
    assert!(
        leaf.lookup(&[2]).is_some(),
        "the scan must see the merged key"
    );
}

#[tokio::test]
async fn a_small_cache_does_not_lose_the_leaves_of_a_batch() {
    for merged in [None, Some(3)] {
        let (backend, log) = recording_backend();
        let writer = store_over(backend.clone());
        seed_wide_tree(&writer, 8, &[&[0, 1, 2, 3, 4, 5, 6, 7]]).await;
        if let Some(source) = merged {
            merge_into_next(&writer, source).await;
            reconcile_merge(&writer, source).await;
        }
        take_reads(&log);
        let objects = CachedStore::new(backend, 1, Timeline::new(), None);
        let nodes = NodeStore::new(objects, limit(1));
        let router = TreeRouter::new(nodes, limit(16));

        walk(&router, b"", None, WalkExtent::WholeRange, 8).await;
        let mut reads: Vec<_> = take_reads(&log).into_iter().map(|(_, path)| path).collect();
        reads.sort();
        // The cache does not keep the tree root either, so the walk reads it
        // again to find the leaves of the batch.
        let mut expected: Vec<_> = (0..8).map(|i| node_path(i).to_string()).collect();
        expected.extend([root_path().to_string(), root_path().to_string()]);
        expected.sort();
        assert_eq!(reads, expected);
    }
}
