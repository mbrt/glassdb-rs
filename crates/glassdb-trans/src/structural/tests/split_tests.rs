use glassdb_backend::BackendError;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;

#[test]
fn reclamation_removes_only_holder_free_tombstones() {
    let reclaimed_writer = TxId::with_priority(1, b"reclaimed");
    let retained_writer = TxId::with_priority(2, b"retained");
    let holder = TxId::with_priority(3, b"holder");
    let mut retained = tombstone(b"locked", retained_writer);
    retained.acquire_read_lock(holder);
    let mut node = Node::leaf(LeafBody::from_entries([
        live(b"live"),
        tombstone(b"reclaimed", reclaimed_writer),
        retained,
    ]));
    let mut locks = node.locks().clone();
    locks.advance_membership_generation();
    node.set_locks(locks);

    assert_eq!(
        reclaim_holder_free_tombstones(&mut node),
        vec![reclaimed_writer]
    );
    let leaf = node.as_leaf().unwrap();
    assert!(leaf.lookup(b"reclaimed").is_none());
    assert!(leaf.lookup(b"live").unwrap().exists());
    assert_eq!(
        leaf.lookup(b"locked").unwrap().current.writer(),
        Some(&retained_writer)
    );
    assert_eq!(node.locks().membership_generation(), 1);
}

#[tokio::test]
async fn root_reclamation_can_avoid_an_actionable_split() {
    let s = store();
    let first = TxId::with_priority(2, b"first");
    let second = TxId::with_priority(3, b"second");
    let mut root = Node::leaf(LeafBody::from_entries([
        live(b"a"),
        tombstone(b"b", first),
        tombstone(b"c", second),
    ]));
    let mut locks = root.locks().clone();
    locks.advance_membership_generation();
    locks.advance_membership_generation();
    root.set_locks(locks);
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let gc_hints = GcHints::default();
    let sp = restructurer_with_topology_and_hints(
        &s,
        &bg,
        TestTopology::writers(tiny()),
        gc_hints.clone(),
    );
    sp.hints.observe_leaf(&root_path(), root.as_leaf().unwrap());

    sp.run_once(&stop_signal(&bg)).await;

    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    let leaf = root.as_leaf().expect("compaction avoided height growth");
    assert_eq!(leaf.len(), 1);
    assert!(leaf.lookup(b"a").unwrap().exists());
    // Compaction keeps the generation; only the gate installation advanced it.
    assert_eq!(root.locks().membership_generation(), 3);
    assert!(
        s.list_nodes(COLL, Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                avoided: 1,
                ..SplitStats::default()
            },
            tombstones_reclaimed: 2,
            ..TopologyStats::default()
        }
    );
    // The GC hint feed is the seam between restructuring and GC. Its queue
    // order is not a contract.
    let mut pending = gc_hints.pending();
    pending.sort();
    let mut expected = vec![first, second];
    expected.sort();
    assert_eq!(pending, expected);
}

// A leaf with one entry cannot split, but a stage can wait for the room of its
// tombstone.
#[tokio::test]
async fn a_capacity_split_reclaims_the_only_tombstone_of_a_leaf() {
    let s = store();
    let writer = TxId::with_priority(2, b"deleter");
    let root = Node::leaf(LeafBody::from_entries([tombstone(b"a", writer)]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, NodeSizePolicy::default());

    split_path(&sp, &root_path(), &SplitReason::Capacity)
        .await
        .unwrap();

    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    let leaf = root.as_leaf().expect("the root stays a leaf");
    assert_eq!(leaf.len(), 0);
    assert!(root.locks().structural_gate().holders().is_empty());
    let stats = sp.stats_and_reset();
    assert_eq!((stats.splits.completed, stats.tombstones_reclaimed), (0, 1));
}

// A worker that this instance knows as wounded takes no structural gate on a
// leaf, which the shared coordinator round gates, so the gate never names an
// identity that does not finish its change.
#[tokio::test]
async fn a_wounded_worker_takes_no_structural_gate() {
    let s = store();
    s.create_root(COLL, &leaf_node(&[b"a"], None, None))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    let worker = TxId::with_priority(1, b"wounded-worker");
    mon.begin_tx(&worker);
    assert_eq!(
        mon.preempt_tx(&worker).await.unwrap(),
        TxFinalStatus::Aborted
    );

    let gated = sp
        .changes
        .structural_nodes
        .gates()
        .acquire_gate(&collection(), None, &worker, GateAcquisition::WoundWait)
        .await
        .unwrap();

    assert!(gated.is_none());
    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    assert!(!root.locks().structural_gate().contains(&worker));
    retire_without_record(&mon, &worker).await;
}

// The final write of a worker record fails with a clean rejection. The
// worker hands its identity to the owner abort, as a transaction does, so
// that this instance does not keep the identity as owned until it ends.
#[tokio::test(start_paused = true)]
async fn a_failed_worker_finalize_hands_the_identity_to_the_owner_abort() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let nodes = &sp.changes.structural_nodes;
    let worker = tx_id(b"worker");
    let owner = nodes
        .begin_owned_worker(&worker, &collection(), None)
        .await
        .unwrap();
    hook.set_before({
        let record = ObjectPath::Transaction {
            db_prefix: db_prefix("db"),
            id: worker,
        }
        .to_string();
        move |op| {
            let reject = op.path() == record;
            Box::pin(async move {
                if reject {
                    return Err(BackendError::other("rejected"));
                }
                Ok(())
            })
        }
    });

    nodes.end_worker(owner, &Ok::<(), TransError>(())).await;

    hook.clear_before();
    // Probe: no public signal shows that this instance owns an identity.
    assert!(!sp.mon.is_tracked_local(&worker));
}

// A worker that ends with its gate still held, for example after a failed
// release, gives its record a final status that still lists the gate. So GC
// removes the gate before it deletes the record (ADR-117).
#[tokio::test]
async fn a_worker_that_keeps_its_gate_lists_it_in_its_final_record() {
    let s = store();
    s.create_root(COLL, &leaf_node(&[b"a"], None, None))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let nodes = &sp.changes.structural_nodes;
    let worker = tx_id(b"worker");
    let owner = nodes
        .begin_owned_worker(&worker, &collection(), None)
        .await
        .unwrap();
    assert!(
        nodes
            .gates()
            .acquire_gate(&collection(), None, &worker, GateAcquisition::WoundWait)
            .await
            .unwrap()
            .is_some()
    );

    nodes
        .end_worker(owner, &Err::<(), _>(TransError::Retry))
        .await;

    let record = s
        .foundation
        .tx_records
        .get_at(
            &worker,
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.status, TxCommitStatus::Committed);
    assert!(record.locks.contains(&TxLock::StructuralGate {
        collection: collection(),
        node: None,
    }));
}

// A worker whose gate CAS can still land is abandoned as pinned. If that
// abort fails, a younger worker of the same database instance must still get
// the gate, through the lease of the abandoned worker.
#[tokio::test(start_paused = true)]
async fn a_younger_worker_gets_the_gate_after_an_abandoned_worker_abort_fails() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    s.create_root(COLL, &leaf_node(&[b"a"], None, None))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());
    let mon = s.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::simulation(),
    );
    let sp = restructurer_with_monitor(&s, &bg, mon, TestTopology::writers(tiny()));
    let nodes = &sp.changes.structural_nodes;
    let worker = tx_id(b"worker");
    let owner = nodes
        .begin_owned_worker(&worker, &collection(), None)
        .await
        .unwrap();
    assert!(
        nodes
            .gates()
            .acquire_gate(&collection(), None, &worker, GateAcquisition::WoundWait)
            .await
            .unwrap()
            .is_some()
    );

    // The abort and its retries fail until the monitor drops the local
    // owner state at lease expiry.
    let failed = crate::monitor::testing::fail_record_writes_while_owned(&hook, &sp.mon, worker);
    nodes
        .end_worker(
            owner,
            &Err::<(), _>(TransError::MutationInDoubt("injected".into())),
        )
        .await;
    assert!(
        failed.load(std::sync::atomic::Ordering::SeqCst),
        "no write failed while the abort ran"
    );

    let younger = TxId::new_at(rt::system_now());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let acquired = nodes
                .gates()
                .acquire_gate(&collection(), None, &younger, GateAcquisition::WoundWait)
                .await
                .unwrap();
            if acquired.is_some() {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the younger worker still waits for the abandoned worker");
}

#[tokio::test]
async fn root_leaf_gate_acquisition_uses_one_coordinator_round() {
    let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let operations = recorder.log();
    let seed = store_with_backend(recorder.clone());
    seed.create_root(COLL, &leaf_node(&[b"a"], None, None))
        .await
        .unwrap();

    // Use a new cache so the operation count includes the root load that
    // classifies the node before structural-gate acquisition.
    let s = store_with_backend(recorder);
    let bg = Arc::new(Background::new());
    let mon = s.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let coord = LeafCoordinator::with_hinter(
        s.nodes.clone(),
        s.foundation.yield_requests.clone(),
        KeyStateResolver::new(mon.clone()),
        mon.clone(),
        crate::backup_marks::marks_fixture(&mon, &s.objects, &s.timeline),
        CoordinatorConfig::default(),
        Arc::new(NoStructuralHints),
    );
    let gates = crate::node_locking::GateLocker::new(
        s.nodes.clone(),
        coord.clone(),
        KeyStateResolver::new(mon.clone()),
        mon,
    );
    operations.lock().unwrap().clear();

    let worker = TxId::with_priority(1, b"root-gate");
    let (node, observation) = gates
        .acquire_gate(&collection(), None, &worker, GateAcquisition::WoundWait)
        .await
        .unwrap()
        .expect("the root leaf can acquire its structural gate");

    assert!(node.locks().structural_gate().contains(&worker));
    assert_eq!(observation.path(), &root_path());
    assert_eq!(
        coord.stats_and_reset(),
        crate::leaf_coord::CoordinatorStats {
            submissions: 1,
            rounds: 1,
            cas_retries: 0,
        }
    );
    let root_path = root_path().to_string();
    let root_operations: Vec<_> = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|operation| operation.path == root_path)
        .map(|operation| operation.op)
        .collect();
    assert_eq!(root_operations, ["read", "write_if"]);

    gates
        .release_gate(&collection(), None, &worker, Requirement::ANY)
        .await
        .unwrap();
    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    assert!(root.locks().structural_gate().holders().is_empty());
}

#[tokio::test]
async fn failed_compaction_does_not_publish_reclamation_outcomes() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(backend.clone());
    let root = Node::leaf(LeafBody::from_entries([
        live(b"a"),
        tombstone(b"b", TxId::with_priority(2, b"deleted")),
        tombstone(b"c", TxId::with_priority(3, b"other")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    backend.set_before({
        let failed = failed.clone();
        move |operation| {
            let reject = matches!(
                operation,
                BackendOp::WriteIf { path, value, .. }
                    if path.ends_with("/_r")
                        && Node::decode(value).is_ok_and(|node| {
                            node.as_leaf().is_some_and(|leaf| leaf.len() == 1)
                                && node.locks().structural_gate().holders().is_empty()
                        })
            ) && !failed.swap(true, std::sync::atomic::Ordering::SeqCst);
            let result = if reject {
                Err(glassdb_backend::BackendError::Precondition)
            } else {
                Ok(())
            };
            let future: HookFuture = Box::pin(async move { result });
            future
        }
    });
    let bg = Arc::new(Background::new());
    let gc_hints = GcHints::default();
    let sp = restructurer_with_topology_and_hints(
        &s,
        &bg,
        TestTopology::writers(tiny()),
        gc_hints.clone(),
    );
    sp.hints.observe_leaf(&root_path(), root.as_leaf().unwrap());

    sp.run_once(&stop_signal(&bg)).await;

    assert!(failed.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                deferred: 1,
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );
    // The GC hint feed is the seam between restructuring and GC.
    assert!(gc_hints.pending().is_empty());
    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    assert_eq!(root.as_leaf().unwrap().len(), 3);
}

#[tokio::test]
async fn nonroot_split_partitions_the_compacted_leaf() {
    let s = store();
    let writer = TxId::with_priority(2, b"deleted");
    let mut source = Node::leaf(LeafBody::from_entries([
        live(b"a"),
        live(b"b"),
        live(b"c"),
        tombstone(b"d", writer),
    ]));
    let mut locks = source.locks().clone();
    locks.advance_membership_generation();
    locks.advance_membership_generation();
    source.set_locks(locks);
    s.store_node(COLL, "L", &source, None).await.unwrap();
    s.create_root(
        COLL,
        &Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))])),
    )
    .await
    .unwrap();
    let bg = Arc::new(Background::new());
    let gc_hints = GcHints::default();
    let sp = restructurer_with_topology_and_hints(
        &s,
        &bg,
        TestTopology::writers(tiny()),
        gc_hints.clone(),
    );
    sp.hints
        .observe_leaf(&node_path("L"), source.as_leaf().unwrap());

    sp.run_once(&stop_signal(&bg)).await;

    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2);
    // The split keeps the generation; only the gate installation advanced it.
    assert!(leaves.iter().all(|leaf| {
        let node = leaf.node().unwrap();
        node.locks().membership_generation() == 3
            && node
                .as_leaf()
                .unwrap()
                .entries()
                .all(|entry| !entry.current.is_tombstone())
    }));
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                completed: 1,
                ..SplitStats::default()
            },
            tombstones_reclaimed: 1,
            ..TopologyStats::default()
        }
    );
    // The GC hint feed is the seam between restructuring and GC.
    assert_eq!(gc_hints.pending(), vec![writer]);
}

// ADR-051: an inline value may be a key's only copy, so a split has to move
// it to the new leaf verbatim.
#[tokio::test]
async fn a_split_carries_inline_values_to_the_new_leaf() {
    let s = store();
    let keys: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
    let inlined = |key: &[u8]| {
        LeafEntry::new(key).with_current(CurrentState::Inline {
            writer: tx_id(&[1]),
            value: Arc::from(key),
        })
    };
    s.create_root(COLL, &Node::leaf(LeafBody::from_entries(keys.map(inlined))))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());

    split_path(
        &restructurer(&s, &bg, tiny()),
        &root_path(),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    assert_eq!(
        router
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        2,
        "one leaf became two"
    );
    for key in keys {
        let loc = router
            .route_key(
                &collection(),
                key,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        let entry = loc.node().unwrap().as_leaf().unwrap().lookup(key).cloned();
        assert_eq!(entry, Some(inlined(key)), "key {key:?} lost its value");
    }
}

// A small collection whose single leaf lives in the root `_r`; when it grows
// past the cap the root splits in place into a two-child index, raising the
// height, and every key stays reachable in key order.
#[tokio::test]
async fn root_leaf_splits_in_place_into_an_index() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"].iter().map(|k| live(k)),
    ));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());

    split_path(
        &restructurer(&s, &bg, tiny()),
        &root_path(),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    // The root is now an index (height grew from 1 to 2).
    let (node, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert!(node.as_index().is_some(), "root became an index");

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let leaves = router
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2, "one leaf became two");
    // The lower leaf is bounded by the split key and links to the upper one.
    assert!(leaves[0].node().unwrap().right_sibling().is_some());
    assert_eq!(
        leaves[0].node().unwrap().high_key(),
        Some(
            leaves[1]
                .node()
                .unwrap()
                .as_leaf()
                .unwrap()
                .entries()
                .next()
                .unwrap()
                .key
                .as_slice()
        ),
    );
    // Every key remains reachable by descent, in order.
    for k in [b"a".as_slice(), b"b", b"c", b"d"] {
        let loc = router
            .route_key(
                &collection(),
                k,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(
            loc.node().unwrap().as_leaf().unwrap().exists(k),
            "key {k:?} lost"
        );
    }
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
    let transaction_prefix = format!("{}/_t/", db_prefix("db"));
    assert_eq!(
        s.objects
            .list(
                &transaction_prefix,
                None,
                glassdb_backend::ListLimit::new(2).unwrap(),
            )
            .await
            .unwrap()
            .objects
            .len(),
        1,
        "the topology participant remains recoverable until GC"
    );
}

async fn leaf_keys(s: &TestStore) -> Vec<Vec<Vec<u8>>> {
    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    leaves
        .iter()
        .map(|leaf| {
            let keys = leaf.node().unwrap().as_leaf().unwrap().entries();
            keys.map(|entry| entry.key.clone()).collect()
        })
        .collect()
}

// A standalone leaf over the cap half-splits: the upper half moves to a fresh
// sibling, the source shrinks and links to it, and the parent index learns
// the separator so later descents skip the right-link hop.
#[tokio::test]
async fn nonroot_leaf_half_splits_and_parent_learns_the_separator() {
    let s = store();
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"a", b"b", b"c", b"d"], None, None),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());

    split_path(
        &restructurer(&s, &bg, tiny()),
        &node_path("L"),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let leaves = router
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2, "leaf L split into two");
    // The parent index now routes the moved keys directly to the sibling, not
    // via a right-link walk: its child for the split key differs from L.
    let (root_node, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    let index = root_node.as_index().unwrap();
    assert_eq!(index.len(), 2, "parent gained the separator");
    for k in [b"a".as_slice(), b"b", b"c", b"d"] {
        let loc = router
            .route_key(
                &collection(),
                k,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(
            loc.node().unwrap().as_leaf().unwrap().exists(k),
            "key {k:?} lost"
        );
    }
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

// A leaf separator is published before its newly-over-cap parent is split.
// The parent split must therefore carry that separator into the next level.
#[tokio::test]
async fn parent_reconciliation_cascades_after_the_parent_insert() {
    let s = store();
    s.store_node(
        COLL,
        "L0",
        &leaf_node(&[b"a"], Some(b"m"), Some("L1")),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        COLL,
        "L1",
        &leaf_node(&[b"m", b"n", b"o"], Some(b"z"), Some("L2")),
        None,
    )
    .await
    .unwrap();
    s.store_node(COLL, "L2", &leaf_node(&[b"z"], None, None), None)
        .await
        .unwrap();
    s.create_root(
        COLL,
        &Node::index(IndexNode::from_children([
            (Vec::new(), test_node_id("L0")),
            (b"m".to_vec(), test_node_id("L1")),
            (b"z".to_vec(), test_node_id("L2")),
        ])),
    )
    .await
    .unwrap();
    let bg = Arc::new(Background::new());

    split_path(
        &restructurer(&s, &bg, tiny()),
        &node_path("L1"),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    let (root, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    let child_ids: Vec<_> = root
        .as_index()
        .unwrap()
        .children()
        .map(|(_, id)| id)
        .collect();
    assert_eq!(child_ids.len(), 2, "the root grew by one level");
    for id in child_ids {
        let (child, _) = s
            .nodes
            .load_node(
                &collection_at(COLL),
                &id,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(child.as_index().is_some(), "root children are indexes");
    }

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    assert_eq!(
        router
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        4,
        "the published sibling remains reachable after the parent split"
    );
    for key in [b"a".as_slice(), b"m", b"n", b"o", b"z"] {
        let leaf = router
            .route_key(
                &collection(),
                key,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(leaf.node().unwrap().as_leaf().unwrap().exists(key));
    }
}

// An index root that overflows its fan-out splits in place: two index children
// are created and the root is rewritten over them, so all original children
// remain reachable one level deeper.
#[tokio::test]
async fn root_index_splits_in_place_growing_height() {
    let s = store();
    // Four leaves under a four-child index root (over a two-child cap).
    for (tok, keys, high, right) in [
        (
            "L0",
            vec![b"a".as_slice()],
            Some(b"m".as_slice()),
            Some("L1"),
        ),
        (
            "L1",
            vec![b"m".as_slice()],
            Some(b"t".as_slice()),
            Some("L2"),
        ),
        (
            "L2",
            vec![b"t".as_slice()],
            Some(b"x".as_slice()),
            Some("L3"),
        ),
        ("L3", vec![b"x".as_slice()], None, None),
    ] {
        s.store_node(COLL, tok, &leaf_node(&keys, high, right), None)
            .await
            .unwrap();
    }
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("L0")),
        (b"m".to_vec(), test_node_id("L1")),
        (b"t".to_vec(), test_node_id("L2")),
        (b"x".to_vec(), test_node_id("L3")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());

    split_path(
        &restructurer(&s, &bg, tiny()),
        &root_path(),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    let (node, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        node.as_index().unwrap().len(),
        2,
        "root now has two index children"
    );
    // Every original leaf is still reached in order (now via one more hop).
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    for k in [b"a".as_slice(), b"m", b"t", b"x"] {
        let loc = router
            .route_key(
                &collection(),
                k,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(
            loc.node().unwrap().as_leaf().unwrap().exists(k),
            "key {k:?} lost"
        );
    }
}

// The parent of an index node is one level above it, not the parent of
// the leaves below the split key.
#[tokio::test]
async fn nonroot_index_split_reconciles_the_index_above_it() {
    let s = store();
    for (tok, keys, high, right) in [
        (
            "L0",
            vec![b"a".as_slice()],
            Some(b"m".as_slice()),
            Some("L1"),
        ),
        (
            "L1",
            vec![b"m".as_slice()],
            Some(b"t".as_slice()),
            Some("L2"),
        ),
        (
            "L2",
            vec![b"t".as_slice()],
            Some(b"x".as_slice()),
            Some("L3"),
        ),
        ("L3", vec![b"x".as_slice()], None, None),
    ] {
        s.store_node(COLL, tok, &leaf_node(&keys, high, right), None)
            .await
            .unwrap();
    }
    let index = Node::index(test_index(&[
        (b"", "L0"),
        (b"m", "L1"),
        (b"t", "L2"),
        (b"x", "L3"),
    ]));
    s.store_node(COLL, "I0", &index, None).await.unwrap();
    s.create_root(COLL, &Node::index(test_index(&[(b"", "I0")])))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());

    split_path(
        &restructurer(&s, &bg, tiny()),
        &node_path("I0"),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    let root = root.as_index().unwrap();
    assert_eq!(
        root.children().map(|(key, _)| key).collect::<Vec<_>>(),
        [b"".as_slice(), b"t"]
    );
    let (sibling, _) = s
        .nodes
        .load_node(
            &collection_at(COLL),
            &root.child_for(b"t").unwrap(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(sibling.as_index().is_some(), "the root names the new index");
}

#[tokio::test]
async fn separator_capacity_splits_parent_during_reconciliation_and_recovery() {
    for recover in [false, true] {
        let s = store();
        // Enough children that the parent, and not the budget of a one-byte
        // key, decides the size of the policy.
        let children: Vec<(Vec<u8>, String)> = (0..16u8)
            .map(|i| (vec![b'a' + i], format!("L{i}")))
            .collect();
        let (last_key, last_name) = children.last().unwrap().clone();
        let source_name = &children[children.len() - 2].1;
        for (i, (key, name)) in children.iter().enumerate() {
            let next = children.get(i + 1);
            s.store_node(
                COLL,
                name,
                &leaf_node(
                    &[key],
                    next.map(|(key, _)| key.as_slice()),
                    next.map(|(_, name)| name.as_str()),
                ),
                None,
            )
            .await
            .unwrap();
        }
        let mut index =
            IndexNode::from_children(children[..children.len() - 1].iter().enumerate().map(
                |(i, (key, name))| {
                    (
                        if i == 0 { Vec::new() } else { key.clone() },
                        test_node_id(name),
                    )
                },
            ));
        let root = Node::index(index.clone());
        s.create_root(COLL, &root).await.unwrap();
        index.insert_child(last_key.clone(), test_node_id(&last_name));
        let required_bytes = Node::index(index).content_encoded_len();
        let policy = NodeSizePolicy::builder()
            .node_max_bytes(required_bytes + 128 - 1)
            .split_headroom_bytes(128)
            .node_soft_max_bytes(usize::MAX)
            .index_max_children(usize::MAX)
            .build()
            .unwrap();
        assert!(policy.key_fits(&last_key));
        assert!(!root.over_soft_cap(&policy));
        let bg = Arc::new(Background::new());
        let sp = restructurer(&s, &bg, policy);

        if recover {
            // This is the durable state after a source shrink and before its
            // parent reconciliation. Recovery must retain the capacity cause.
            let participant = TxId::with_priority(1, b"interrupted-split");
            sp.changes
                .topology
                .begin(&collection(), None, &participant)
                .await
                .unwrap();
            let joining = sp.changes.topology.begin_attempt(&participant).unwrap();
            sp.changes
                .topology
                .join(&collection(), &[&joining])
                .await
                .unwrap();
            joining.complete();
            s.write_structural_intent(
                &last_name,
                &StructuralIntent {
                    collection: collection(),
                    source_node_id: Some(test_node_id(source_name)),
                    source_revision: superseded_source_revision(),
                    change: StructuralChange::Split {
                        created_node_ids: vec![test_node_id(&last_name)],
                        split_key: last_key.clone(),
                    },
                    participant_id: participant,
                    phase: StructuralIntentPhase::Ready,
                },
            )
            .await
            .unwrap();
            sp.mon.abort_owned_tx(&participant).await.unwrap();
            assert!(sp.recover_structural_intents().await.unwrap());
            assert!(
                s.discover_structural_intents(
                    "db",
                    Requirement::after(s.timeline.currentness_barrier())
                )
                .await
                .unwrap()
                .is_empty()
            );
        } else {
            assert!(
                sp.changes
                    .reconcile_parents(
                        &collection(),
                        vec![(last_key.clone(), test_node_id(&last_name))],
                        None
                    )
                    .await
                    .is_ok()
            );
        }

        let (root, _) = s
            .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap();
        let root_index = root.as_index().unwrap();
        assert_eq!(root_index.len(), 2);
        for (_, id) in root_index.children() {
            let (child, _) = s
                .nodes
                .load_node(
                    &collection_at(COLL),
                    &id,
                    Requirement::after(s.timeline.currentness_barrier()),
                )
                .await
                .unwrap();
            assert!(
                child.as_index().is_some(),
                "the parent split must grow the tree height"
            );
        }
        let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
        for (key, _) in &children {
            let located = router
                .route_key(
                    &collection(),
                    key,
                    Requirement::after(s.timeline.currentness_barrier()),
                )
                .await
                .unwrap();
            assert!(located.node().unwrap().as_leaf().unwrap().exists(key));
        }
    }
}

// Re-running a split on a node already back under the cap is a no-op: the
// restructurer reloads, sees it is not over the cap, and leaves the tree alone.
#[tokio::test]
async fn re_split_of_a_settled_node_is_a_noop() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"].iter().map(|k| live(k)),
    ));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &root_path(), &SplitReason::SoftCap)
        .await
        .unwrap();
    let after_first = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    // Re-run: each resulting leaf holds two keys, which is at (not over) the
    // cap, so nothing changes.
    for leaf in &after_first {
        split_path(&sp, &leaf.path, &SplitReason::SoftCap)
            .await
            .unwrap();
    }
    split_path(&sp, &root_path(), &SplitReason::SoftCap)
        .await
        .unwrap();

    let after_second = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        after_first.len(),
        after_second.len(),
        "a settled tree does not keep splitting"
    );
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty(),
        "a no-op split cleans its Preparing intent"
    );
    let (record, _) = s
        .records
        .load_record(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
}

// The candidate feed drives run_once end to end: a leaf pushed over the cap is
// drained and split; the byte/entry gate keeps under-cap leaves out.
#[tokio::test]
async fn feed_drives_run_once() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"].iter().map(|k| live(k)),
    ));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());

    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(tiny()));
    // Under the cap: not enqueued.
    sp.hints.observe_leaf(
        &root_path(),
        &LeafBody::from_entries([live(b"a"), live(b"b")]),
    );
    assert!(
        sp.candidates.drain().is_empty(),
        "at-cap leaf is not a candidate"
    );
    // Over the cap: enqueued and split by a sweep.
    sp.hints.observe_leaf(
        &root_path(),
        &LeafBody::from_entries([live(b"a"), live(b"b"), live(b"c"), live(b"d")]),
    );
    sp.run_once(&stop_signal(&bg)).await;

    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2, "the fed candidate was split");
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                completed: 1,
                deferred: 0,
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );
    assert_eq!(sp.stats_and_reset(), TopologyStats::default());
}

// Leaves with four keys each under one root index, all over the soft cap of
// `tiny`.
struct FullLeaves {
    names: Vec<String>,
    keys: Vec<[Vec<u8>; 4]>,
}

impl FullLeaves {
    async fn seed(s: &TestStore, count: usize) -> Self {
        let names: Vec<String> = (0..count).map(|i| format!("L{i:02}")).collect();
        let keys: Vec<[Vec<u8>; 4]> = (0..count)
            .map(|i| ["a", "b", "c", "d"].map(|k| format!("{i:02}{k}").into_bytes()))
            .collect();
        for i in 0..count {
            let leaf_keys: Vec<&[u8]> = keys[i].iter().map(Vec::as_slice).collect();
            let high = keys.get(i + 1).map(|next| next[0].as_slice());
            let right = names.get(i + 1).map(String::as_str);
            s.store_node(COLL, &names[i], &leaf_node(&leaf_keys, high, right), None)
                .await
                .unwrap();
        }
        let root = Node::index(IndexNode::from_children((0..count).map(|i| {
            let separator = if i == 0 {
                Vec::new()
            } else {
                keys[i][0].clone()
            };
            (separator, test_node_id(&names[i]))
        })));
        s.create_root(COLL, &root).await.unwrap();
        Self { names, keys }
    }

    /// Queues the soft cap split of leaf `i`.
    fn hint_soft_cap(&self, sp: &Restructurer, i: usize) {
        sp.hints.observe_leaf(
            &node_path(&self.names[i]),
            &LeafBody::from_entries(self.keys[i].iter().map(|k| live(k))),
        );
    }

    /// Reports whether the highest key of leaf `i` moved to a new sibling.
    async fn is_split(&self, s: &TestStore, i: usize) -> bool {
        let barrier = Requirement::after(s.timeline.currentness_barrier());
        let (node, _) = s.load_node(COLL, &self.names[i], barrier).await.unwrap();
        !node.as_leaf().unwrap().exists(&self.keys[i][3])
    }
}

// Stalls the first structural intent write of a sweep, and thus its first
// batch.
#[derive(Clone)]
struct FirstBatchStall {
    armed: Arc<AtomicBool>,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

impl FirstBatchStall {
    fn new() -> Self {
        Self {
            armed: Arc::new(AtomicBool::new(true)),
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }

    fn before(&self, op: &BackendOp) -> HookFuture {
        let prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
        let stall = matches!(op, BackendOp::WriteIfNotExists { .. })
            && op.path().starts_with(&prefix)
            && self.armed.swap(false, Ordering::SeqCst);
        let (started, release) = (self.started.clone(), self.release.clone());
        Box::pin(async move {
            if stall {
                started.notify_one();
                release.notified().await;
            }
            Ok(())
        })
    }
}

// A sweep with more splits than run at the same time makes them in two
// batches. Graceful shutdown during the first batch waits for it, but stops
// the sweep before the second batch starts.
#[tokio::test(start_paused = true)]
async fn shutdown_stops_a_sweep_before_its_next_batch() {
    const LEAVES: usize = STRUCTURAL_CHANGE_PARALLELISM.get() + 1;
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    let leaves = FullLeaves::seed(&s, LEAVES).await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    for i in 0..LEAVES {
        leaves.hint_soft_cap(&sp, i);
    }
    let stall = FirstBatchStall::new();
    hook.set_before({
        let stall = stall.clone();
        move |op| stall.before(op)
    });
    let stop = stop_signal(&bg);
    let sweep = tokio::spawn({
        let sp = sp.clone();
        async move { sp.run_once(&stop).await }
    });
    stall.started.notified().await;

    bg.shutdown().await;
    stall.release.notify_one();
    sweep.await.unwrap();

    hook.clear_before();
    let mut unsplit = 0;
    for i in 0..LEAVES {
        if !leaves.is_split(&s, i).await {
            unsplit += 1;
        }
    }
    assert_eq!(unsplit, 1, "the second batch does not start");
}

// A bulk load can queue soft cap splits faster than the sweeps make them, so
// a sweep can take longer than the bounded wait of a transaction for leaf
// capacity. A capacity split that arrives during a sweep thus runs before the
// next batch, and does not wait for the whole sweep.
#[tokio::test(start_paused = true)]
async fn a_capacity_split_does_not_wait_for_the_sweep_that_runs() {
    const SOFT: usize = STRUCTURAL_CHANGE_PARALLELISM.get() + 1;
    const FULL: usize = SOFT;
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    let leaves = FullLeaves::seed(&s, SOFT + 1).await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    for i in 0..SOFT {
        leaves.hint_soft_cap(&sp, i);
    }
    let stall = FirstBatchStall::new();
    // The leaves in the order in which the sweep first writes them.
    let written = Arc::new(Mutex::new(Vec::<String>::new()));
    hook.set_before({
        let paths: Vec<String> = leaves
            .names
            .iter()
            .map(|name| node_path(name).to_string())
            .collect();
        let (stall, written) = (stall.clone(), written.clone());
        move |op| {
            if matches!(op, BackendOp::WriteIf { .. }) {
                let path = op.path().to_string();
                let mut written = written.lock().unwrap();
                if paths.contains(&path) && !written.contains(&path) {
                    written.push(path);
                }
            }
            stall.before(op)
        }
    });
    let stop = stop_signal(&bg);
    let sweep = tokio::spawn({
        let sp = sp.clone();
        async move { sp.run_once(&stop).await }
    });
    stall.started.notified().await;

    let full = node_path(&leaves.names[FULL]);
    sp.hints.capacity_rejected(&full);
    stall.release.notify_one();
    sweep.await.unwrap();

    let written = written.lock().unwrap();
    assert_eq!(written.len(), SOFT + 1, "the sweep splits every leaf");
    let position = written.iter().position(|path| *path == full.to_string());
    assert_eq!(
        position,
        Some(STRUCTURAL_CHANGE_PARALLELISM.get()),
        "the capacity split runs between the two batches"
    );
}

// A capacity split that fails each time goes back to the queue, and must not
// stop the other changes of the sweep.
#[tokio::test(start_paused = true)]
async fn a_capacity_split_that_defers_does_not_stop_the_sweep() {
    const SOFT: usize = STRUCTURAL_CHANGE_PARALLELISM.get() + 1;
    // Many more attempts than one sweep makes. If the sweep retries without an
    // end, the split then lands, and the test fails instead of hanging.
    const REJECTIONS: usize = 1000;
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    let leaves = FullLeaves::seed(&s, SOFT + 1).await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    for i in 0..SOFT {
        leaves.hint_soft_cap(&sp, i);
    }
    let full = node_path(&leaves.names[SOFT]);
    sp.hints.capacity_rejected(&full);
    let rejected = Arc::new(AtomicUsize::new(0));
    hook.set_before({
        let (full, rejected) = (full.to_string(), rejected.clone());
        move |op| {
            let reject = matches!(op, BackendOp::WriteIf { .. })
                && op.path() == full
                && rejected.fetch_add(1, Ordering::SeqCst) < REJECTIONS;
            Box::pin(async move {
                if reject {
                    return Err(BackendError::other("rejected"));
                }
                Ok(())
            })
        }
    });

    sp.run_once(&stop_signal(&bg)).await;

    hook.clear_before();
    assert!(rejected.load(Ordering::SeqCst) > 0);
    assert!(!leaves.is_split(&s, SOFT).await, "the full leaf defers");
    for i in 0..SOFT {
        assert!(leaves.is_split(&s, i).await, "leaf {i} is split");
    }
}

// Each transaction that waits for a full leaf asks for its split again and
// again. While the split waits behind an earlier batch of capacity splits, the
// new requests join the queued one, so that the leaf splits only once.
#[tokio::test(start_paused = true)]
async fn repeated_capacity_requests_split_a_waiting_leaf_once() {
    const FULL: usize = STRUCTURAL_CHANGE_PARALLELISM.get() + 1;
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    let leaves = FullLeaves::seed(&s, FULL).await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    for name in &leaves.names {
        sp.hints.capacity_rejected(&node_path(name));
    }
    let stall = FirstBatchStall::new();
    hook.set_before({
        let stall = stall.clone();
        move |op| stall.before(op)
    });
    let stop = stop_signal(&bg);
    let sweep = tokio::spawn({
        let (sp, stop) = (sp.clone(), stop.clone());
        async move { sp.run_once(&stop).await }
    });
    stall.started.notified().await;

    let waiting = FULL - 1;
    sp.hints
        .capacity_rejected(&node_path(&leaves.names[waiting]));
    stall.release.notify_one();
    sweep.await.unwrap();
    assert!(!leaves.is_split(&s, waiting).await, "the leaf still waits");
    sp.run_once(&stop).await;
    sp.run_once(&stop).await;

    let splits = sp.stats_and_reset().splits.capacity.completed;
    assert_eq!(splits, FULL as u64);
    assert!(leaves.is_split(&s, waiting).await);
}

// One large mutation can overshoot the soft cap by enough that halving the
// leaf once leaves both outputs oversized. The outputs must feed the next
// sweep themselves; no later mutation should be needed to finish the tree.
#[tokio::test]
async fn one_hint_cascades_until_every_leaf_is_under_cap() {
    let s = store();
    let keys: [&[u8]; 9] = [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i"];
    let root = Node::leaf(LeafBody::from_entries(keys.iter().map(|key| live(key))));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(100)
        .build()
        .unwrap();
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(policy));
    sp.hints.observe_leaf(&root_path(), root.as_leaf().unwrap());

    // 9 -> 4+5 -> 2+2+2+3 -> 2+2+2+1+2.
    for _ in 0..3 {
        sp.run_once(&stop_signal(&bg)).await;
    }

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    let leaves = router
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 5);
    assert!(leaves.iter().all(|leaf| {
        leaf.node().unwrap().as_leaf().unwrap().len() <= policy.leaf_max_entries()
    }));
    for key in keys {
        let located = router
            .route_key(
                &collection(),
                key,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(located.node().unwrap().as_leaf().unwrap().exists(key));
    }
}

#[tokio::test]
async fn repeated_inline_pressure_performs_one_rerouted_median_split_each() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries([
        live(b"a"),
        live(b"b"),
        live(b"c"),
        live(b"d"),
        live(b"e"),
        inline_live(b"f", b"12345678"),
        live(b"g"),
        live(b"h"),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let topology = TestTopology::writers(NodeSizePolicy::default()).with_inline(pressure_inline());
    let sp = restructurer_with_topology(&s, &bg, topology);
    let root_path = root_path();

    sp.hints.observe_inline_pressure(&root_path, b"h", 8);
    sp.run_once(&stop_signal(&bg)).await;

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    assert_eq!(
        router
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        2,
        "one request performs only the root's median split"
    );
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                completed: 1,
                inline_pressure: SplitCauseStats {
                    candidates: 1,
                    completed: 1,
                    ..SplitCauseStats::default()
                },
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );

    let target = router
        .route_key(
            &collection(),
            b"h",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let reason = SplitReason::InlinePressure {
        key: b"h".to_vec(),
        value_len: 8,
    };
    assert!(
        matches!(
            target
                .node()
                .map(|node| sp.splitter.need(split_target(&target.path), node, &reason)),
            Some(SplitNeed::Split)
        ),
        "the first median left real pressure for a future observation"
    );

    // The old root path is deliberately stale now. Key-directed
    // revalidation must find and split the currently routed child.
    sp.hints.observe_inline_pressure(&root_path, b"h", 8);
    sp.run_once(&stop_signal(&bg)).await;

    assert_eq!(
        router
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        3,
        "a second real observation drives exactly one more split"
    );
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                completed: 1,
                inline_pressure: SplitCauseStats {
                    candidates: 1,
                    completed: 1,
                    ..SplitCauseStats::default()
                },
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );
    let target = router
        .route_key(
            &collection(),
            b"h",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(matches!(
        target
            .node()
            .map(|node| sp.splitter.need(split_target(&target.path), node, &reason)),
        Some(SplitNeed::NotActionable)
    ));
}

#[tokio::test]
async fn inline_pressure_is_discarded_after_authoritative_revalidation() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries([live(b"a"), live(b"b")]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let topology = TestTopology::writers(NodeSizePolicy::default()).with_inline(pressure_inline());
    let sp = restructurer_with_topology(&s, &bg, topology);
    let root_path = root_path();

    sp.hints.observe_inline_pressure(&root_path, b"b", 8);
    sp.run_once(&stop_signal(&bg)).await;
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                inline_pressure: SplitCauseStats {
                    candidates: 1,
                    discarded: 1,
                    ..SplitCauseStats::default()
                },
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        },
        "a value that now fits does not reshape the tree"
    );

    sp.hints.observe_inline_pressure(&root_path, b"missing", 8);
    sp.run_once(&stop_signal(&bg)).await;
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                inline_pressure: SplitCauseStats {
                    candidates: 1,
                    discarded: 1,
                    ..SplitCauseStats::default()
                },
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        },
        "a key that disappeared does not reshape the tree"
    );
    assert!(
        s.load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .unwrap()
            .0
            .as_leaf()
            .is_some()
    );
}

// The drop of a collection is final. A candidate that goes back to the queue
// would write to the backend in each sweep, with no end.
#[tokio::test(start_paused = true)]
async fn a_sweep_discards_the_candidates_of_a_dropped_collection() {
    for reason in [SplitReason::Capacity, SplitReason::SoftCap] {
        let s = store();
        let root = Node::leaf(LeafBody::from_entries([
            live(b"a"),
            live(b"b"),
            live(b"c"),
            live(b"d"),
        ]));
        // The drop deleted the collection record, and the root is still there.
        s.nodes.create_root(&collection(), &root).await.unwrap();
        let bg = Arc::new(Background::new());
        let sp = restructurer(&s, &bg, tiny());
        sp.candidates
            .push_cause(&root_path(), CandidateCause::Split(reason));

        sp.run_once(&stop_signal(&bg)).await;
        let first = sp.stats_and_reset().splits;
        assert_eq!((first.candidates, first.deferred), (1, 0));

        sp.run_once(&stop_signal(&bg)).await;
        assert_eq!(sp.stats_and_reset(), TopologyStats::default());
    }
}

#[tokio::test]
async fn contended_candidate_is_requeued() {
    let s = store();
    let holder = TxId::with_priority(0, b"holder");
    let mut node = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"].iter().map(|k| live(k)),
    ));
    node.locks_mut().add_membership_reader(holder);
    let root = node;
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(tiny()));
    sp.hints.observe_leaf(
        &root_path(),
        &LeafBody::from_entries([live(b"a"), live(b"b"), live(b"c"), live(b"d")]),
    );

    sp.run_once(&stop_signal(&bg)).await;
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                completed: 0,
                deferred: 1,
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );
    assert!(
        s.load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .unwrap()
            .0
            .as_leaf()
            .is_some(),
        "an older holder defers the split"
    );

    let (mut root, observation) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    root.locks_mut().remove_membership_holder(&holder);
    assert!(s.store_root(COLL, &root, &observation).await.unwrap());

    sp.run_once(&stop_signal(&bg)).await;
    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 1,
                completed: 1,
                deferred: 0,
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );
    assert!(
        s.load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .unwrap()
            .0
            .as_index()
            .is_some(),
        "the retained candidate splits after the holder leaves"
    );
}

#[tokio::test]
async fn split_wounds_a_younger_entry_holder_and_lands() {
    let s = store();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    let younger = TxId::new_at(rt::system_now() + Duration::from_secs(1));
    mon.begin_tx(&younger);
    s.store_node(
        COLL,
        "L",
        &leaf_with_locked_entry(&[b"a", b"b", b"c", b"d"], &younger),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();

    split_path(&sp, &node_path("L"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(
        mon.tx_status(&younger).await.unwrap(),
        TxCommitStatus::BlindWounded
    );
    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2);
    for leaf in leaves {
        let node = leaf.node().unwrap();
        assert!(node.locks().structural_gate().holders().is_empty());
        assert!(
            node.as_leaf()
                .unwrap()
                .entries()
                .all(|entry| !entry.is_locked_by(&younger))
        );
    }
}

#[tokio::test]
async fn split_help_forwards_a_committed_entry_holder_before_moving_its_entry() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let s = store_with_backend(backend.clone());
    let recorder = Arc::new(RecordingBackend::new(backend));
    let operations = recorder.log();
    let other = store_with_backend(recorder);
    let bg = Arc::new(Background::new());
    let (sp, _) = restructurer_and_monitor(&s, &bg, tiny());
    let holder = TxId::with_priority(1, b"committed");
    let other_bg = Arc::new(Background::new());
    let other_transactions = other.foundation.tx_records.clone();
    let other_mon = other.foundation.monitor_for(
        &other_bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let other_key_state = KeyStateResolver::new(other_mon.clone());
    let other_marks =
        crate::backup_marks::marks_fixture(&other_mon, &other.objects, &other.timeline);
    let other_coord = LeafCoordinator::with_hinter(
        other.nodes.clone(),
        other.foundation.yield_requests.clone(),
        other_key_state,
        other_mon.clone(),
        other_marks.clone(),
        crate::leaf_coord::CoordinatorConfig::default(),
        Arc::new(NoStructuralHints),
    );
    let other_gates = crate::node_locking::GateLocker::new(
        other.nodes.clone(),
        other_coord.clone(),
        KeyStateResolver::new(other_mon.clone()),
        other_mon.clone(),
    );
    let other_locker = crate::tlocker::Locker::new(
        other_coord,
        TreeRouter::new(other.nodes.clone(), std::num::NonZeroUsize::MIN),
        other_gates,
        crate::collection_coordination::CollectionStateResolver::new(
            other.records.clone(),
            other_transactions,
            other.timeline.clone(),
            other_mon.clone(),
            other_marks,
            RetrySchedule::default(),
        ),
        other_mon.clone(),
        RetryTiming::default(),
        std::num::NonZeroUsize::MIN,
    );
    other_mon.begin_tx(&holder);
    let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
    record.writes.push(TxWrite {
        key: LogicalKey::new(collection(), b"d"),
        value: Arc::from(b"new-d".as_slice()),
        deleted: false,
    });

    let entries: Vec<_> = [b"a".as_slice(), b"b", b"c", b"d"]
        .iter()
        .map(|key| live(key))
        .collect();
    let node = Node::leaf(LeafBody::from_entries(entries));
    s.store_node(COLL, "L", &node, None).await.unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();

    let accesses = crate::access::AccessSet::new(
        Vec::new(),
        vec![crate::access::WriteAccess::put(
            LogicalKey::new(collection(), b"d"),
            Arc::from(b"new-d".as_slice()),
        )],
        Vec::new(),
    );
    let crate::tlocker::LockOutcome::Locked(locked) = other_locker
        .keys()
        .lock_at(
            &other_locker.admit_outside_limit(&holder),
            &accesses,
            false,
            Requirement::after(other.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    else {
        panic!("key lock must be acquired before the split");
    };
    record.locks = locked.locked_paths();
    other_mon.commit_tx(record).await.unwrap();

    let held = other
        .nodes
        .load_leaf(&node_path("L"), Requirement::ANY)
        .await
        .unwrap();
    assert!(held.entries().lookup(b"d").unwrap().is_locked_by(&holder));
    split_path(&sp, &node_path("L"), &SplitReason::SoftCap)
        .await
        .unwrap();

    let leaf = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .route_key(
            &collection(),
            b"d",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(
        leaf.node()
            .unwrap()
            .locks()
            .structural_gate()
            .holders()
            .is_empty()
    );
    let entry = leaf
        .node()
        .unwrap()
        .as_leaf()
        .unwrap()
        .entries()
        .find(|entry| entry.key == b"d")
        .unwrap();
    assert_eq!(entry.current, CurrentState::External { writer: holder });
    assert!(entry.lock_holders().is_empty());
    assert_eq!(entry.lock_type(), LockType::None);

    // A different instance still targeting the pre-split source must
    // re-descend and converge without recreating the removed holder.
    operations.lock().unwrap().clear();
    other_locker.keys().write_back(&holder, &locked).await;
    {
        let operations = operations.lock().unwrap();
        let source = node_path("L").to_string();
        assert_eq!(
            operations
                .iter()
                .find(|operation| operation.path == source)
                .unwrap()
                .op,
            "write_if",
            "the cached hold goes directly to CAS, whose conflict exposes the split"
        );
        let writes: Vec<_> = operations
            .iter()
            .filter(|operation| operation.op == "write_if")
            .map(|operation| operation.path.as_str())
            .collect();
        assert_eq!(
            writes,
            [source.as_str()],
            "the split already published the moved entry"
        );
    }
    let current = TreeRouter::new(other.nodes.clone(), std::num::NonZeroUsize::MIN)
        .route_key(&collection(), b"d", Requirement::ANY)
        .await
        .unwrap();
    let current = current
        .node()
        .unwrap()
        .as_leaf()
        .unwrap()
        .lookup(b"d")
        .unwrap();
    assert_eq!(current.current, CurrentState::External { writer: holder });
    assert!(current.lock_holders().is_empty());
}

#[tokio::test]
async fn split_defers_to_an_older_membership_reader_then_lands() {
    let s = store();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    let older = TxId::new_at(rt::system_now() - Duration::from_secs(1));
    mon.begin_tx(&older);
    s.store_node(
        COLL,
        "L",
        &leaf_with_membership_reader(&[b"a", b"b", b"c", b"d"], &older),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();

    sp.hints.observe_leaf(
        &node_path("L"),
        &LeafBody::from_entries([live(b"a"), live(b"b"), live(b"c"), live(b"d")]),
    );
    sp.run_once(&stop_signal(&bg)).await;
    assert_eq!(
        TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        1
    );

    mon.abort_owned_tx(&older).await.unwrap();
    sp.run_once(&stop_signal(&bg)).await;
    assert_eq!(
        TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        2
    );
}

// ADR-031 byte cap: a leaf well under the entry cap but over the encoded
// byte cap is still fed and split. Regression for the byte cap having no
// producer (only the entry-count crossing used to enqueue).
#[tokio::test]
async fn byte_cap_enqueues_and_splits_below_entry_cap() {
    let s = store();
    let root = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"].iter().map(|k| live(k)),
    ));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());

    // A generous entry cap but a tiny byte cap: the four-entry leaf is far
    // under the entry cap yet over the byte cap.
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(1000)
        .node_soft_max_bytes(8)
        .index_max_children(1000)
        .build()
        .unwrap();
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(policy));
    sp.hints.observe_leaf(
        &root_path(),
        &LeafBody::from_entries([live(b"a"), live(b"b"), live(b"c"), live(b"d")]),
    );

    sp.run_once(&stop_signal(&bg)).await;

    // The only cap crossed is the byte cap, so a split here proves the byte
    // cap now has a producer.
    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2, "byte-cap overflow triggered a split");
}

// ADR-031 cascade healing: splitting a sibling whose own separator was never
// published still lands every separator. The parent knows P0 -> M, while
// the leaf chain already extends M -> S without S's separator. When S
// splits, reconciliation starts at the last published edge and lands both
// the missing `S` separator and the new one.
#[tokio::test]
async fn splitting_an_unpublished_sibling_reconciles_the_chain() {
    let s = store();
    s.store_node(
        COLL,
        "P0",
        &leaf_node(&[b"a", b"b"], Some(b"g"), Some("M")),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        COLL,
        "M",
        &leaf_node(&[b"g", b"h"], Some(b"m"), Some("S")),
        None,
    )
    .await
    .unwrap();
    s.store_node(COLL, "S", &leaf_node(&[b"m", b"n", b"o"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("P0")),
        (b"g".to_vec(), test_node_id("M")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());

    // Tiny leaf cap so S splits, but a wide fan-out so the parent index does
    // not itself overflow — keeping the assertion on its separators direct.
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(100)
        .build()
        .unwrap();
    split_path(
        &restructurer(&s, &bg, policy),
        &node_path("S"),
        &SplitReason::SoftCap,
    )
    .await
    .unwrap();

    // The existing `g -> M` edge is retained, and the parent learns both
    // the previously missing `m -> S` edge and S's new `n` edge.
    let (root_node, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    let seps: Vec<Vec<u8>> = root_node
        .as_index()
        .unwrap()
        .children()
        .map(|(sep, _)| sep.to_vec())
        .collect();
    assert_eq!(
        seps,
        vec![b"".to_vec(), b"g".to_vec(), b"m".to_vec(), b"n".to_vec()],
        "the whole chain's separators are published"
    );

    // Every key is still reachable in order.
    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    for k in [b"a".as_slice(), b"b", b"g", b"h", b"m", b"n", b"o"] {
        let loc = router
            .route_key(
                &collection(),
                k,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert!(
            loc.node().unwrap().as_leaf().unwrap().exists(k),
            "key {k:?} lost"
        );
    }
}

// ADR-032 retry path: a reconciliation whose parent CAS keeps losing leaves
// its structural intent in progress and is re-queued for a later sweep. A
// backend that blocks writes to the root `_r` forces the reconciliation to
// give up; healing it lets the re-driven reconciliation land.
#[tokio::test]
async fn lost_parent_cas_is_reconciled_by_a_later_sweep() {
    let (backend, blocker) = RootWriteBlocker::wrap(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(backend.clone() as Arc<dyn Backend>);

    // A root index over a single leaf L[a,b,c] (over the cap).
    s.store_node(COLL, "L", &leaf_node(&[b"a", b"b", b"c"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    // Block the parent `_r` CAS: the split lands (L shrinks, a sibling is
    // created) but the parent reconciliation cannot, so it is re-queued.
    blocker.block(true);
    assert!(matches!(
        split_path(&sp, &node_path("L"), &SplitReason::SoftCap).await,
        Err(TransError::Retry)
    ));
    let (blocked_root, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        blocked_root.as_index().unwrap().len(),
        1,
        "separator is not published while the parent CAS is blocked"
    );
    assert!(
        blocked_root.locks().structural_gate().holders().is_empty(),
        "a reconciliation that gives up releases the parent gate"
    );
    let (blocked_coordination, _) = s
        .records
        .load_record(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        blocked_coordination.topology_participants().count(),
        1,
        "the participant stays registered while structural recovery is pending"
    );
    assert_eq!(
        TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
            .leaves(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .len(),
        2,
        "the leaves still split; only the parent separator is missing"
    );

    // Heal and sweep: the re-queued separator is published.
    blocker.block(false);
    sp.run_once(&stop_signal(&bg)).await;
    let (healed_root, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        healed_root.as_index().unwrap().len(),
        2,
        "the deferred separator is republished by a later sweep"
    );
    assert!(sp.recover_structural_intents().await.unwrap());
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
    let (recovered_coordination, _) = s
        .records
        .load_record(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(recovered_coordination.topology_participants().count(), 0);
}

/// Controls a hook that rejects CASes of the tree root.
struct RootWriteBlocker {
    blocked: std::sync::atomic::AtomicBool,
}

impl RootWriteBlocker {
    fn wrap(inner: Arc<dyn Backend>) -> (Arc<HookBackend>, Arc<Self>) {
        let blocker = Arc::new(Self {
            blocked: std::sync::atomic::AtomicBool::new(false),
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let blocker = blocker.clone();
            move |op| {
                let blocked = blocker.blocked.load(std::sync::atomic::Ordering::SeqCst)
                    && match op {
                        BackendOp::WriteIf { path, value, .. }
                        | BackendOp::WriteIfNotExists { path, value }
                            if path.ends_with("/_r") =>
                        {
                            Node::decode(value)
                                .ok()
                                .and_then(|root| root.as_index().map(|index| index.len() > 1))
                                .unwrap_or(false)
                        }
                        _ => false,
                    };
                let result = if blocked {
                    Err(glassdb_backend::BackendError::Precondition)
                } else {
                    Ok(())
                };
                let future: HookFuture = Box::pin(async move { result });
                future
            }
        });
        (backend, blocker)
    }

    fn block(&self, on: bool) {
        self.blocked.store(on, std::sync::atomic::Ordering::SeqCst);
    }
}

// The splits of one sweep in one collection must not each write the
// collection record to join and to leave the topology. Concurrent splits then
// lose most of their record CASes to each other, and back off for longer than
// the splits take.
#[tokio::test]
async fn one_sweep_of_splits_writes_the_collection_record_twice() {
    const LEAVES: usize = 6;
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(backend.clone() as Arc<dyn Backend>);
    seed_sibling_leaves(&s, LEAVES).await;
    let record_writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    backend.set_before({
        let record = ObjectPath::CollectionRecord {
            collection: collection(),
        }
        .to_string();
        let record_writes = record_writes.clone();
        move |op| {
            if matches!(op, BackendOp::WriteIf { .. }) && op.path() == record {
                record_writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let future: HookFuture = Box::pin(async { Ok(()) });
            future
        }
    });
    let bg = Arc::new(Background::new());
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(100)
        .build()
        .unwrap();
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(policy));
    push_soft_cap_splits(&sp.candidates, LEAVES);

    sp.run_once(&stop_signal(&bg)).await;
    backend.clear_before();

    assert_eq!(sp.stats_and_reset().splits.completed, LEAVES as u64);
    assert_eq!(
        record_writes.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "one CAS to join and one to leave"
    );
    let (record, _) = s
        .records
        .load_record(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 2 * LEAVES);
}

// The sibling splits of one batch have the same parent. When each of them
// gates the parent to add its own separator, they lose the gate to each other,
// and under load many of them run out of tries and end in recovery.
#[tokio::test]
async fn sibling_splits_of_one_batch_reconcile_their_parent_together() {
    const LEAVES: usize = 8;
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(backend.clone() as Arc<dyn Backend>);
    seed_sibling_leaves(&s, LEAVES).await;
    let root_writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    backend.set_before({
        let root = ObjectPath::TreeRoot {
            collection: collection(),
        }
        .to_string();
        let root_writes = root_writes.clone();
        move |op| {
            if matches!(op, BackendOp::WriteIf { .. }) && op.path() == root {
                root_writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let future: HookFuture = Box::pin(async { Ok(()) });
            future
        }
    });
    let bg = Arc::new(Background::new());
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(100)
        .build()
        .unwrap();
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(policy));
    push_soft_cap_splits(&sp.candidates, LEAVES);

    sp.run_once(&stop_signal(&bg)).await;
    backend.clear_before();

    let stats = sp.stats_and_reset();
    assert_eq!(
        (stats.splits.completed, stats.splits.deferred),
        (LEAVES as u64, 0)
    );
    // One write gates the root, one adds the separators of all the splits
    // and opens the gate.
    assert_eq!(root_writes.load(std::sync::atomic::Ordering::SeqCst), 2);
    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    assert_eq!(root.as_index().unwrap().len(), 2 * LEAVES);
    let (record, _) = s
        .records
        .load_record(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

// When the participants of a batch cannot join the collection record, each
// split must stop cleanly: no intent and no participant stay, and each
// candidate waits for a later sweep.
#[tokio::test]
async fn a_batch_that_cannot_join_the_topology_leaves_nothing_behind() {
    let s = store();
    seed_sibling_leaves(&s, 3).await;
    // A live drop holds the topology freeze, so no participant can join.
    let bg = Arc::new(Background::new());
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(tiny()));
    let holder = sp.candidates.new_id();
    sp.mon.begin_tx(&holder);
    let (mut record, observed) = s
        .records
        .load_record(&collection(), Requirement::ANY)
        .await
        .unwrap();
    assert!(record.set_topology_freeze(holder));
    assert!(s.records.store_record(&record, &observed).await.unwrap());
    push_soft_cap_splits(&sp.candidates, 3);

    sp.run_once(&stop_signal(&bg)).await;

    assert_eq!(
        sp.stats_and_reset(),
        TopologyStats {
            splits: SplitStats {
                candidates: 3,
                deferred: 3,
                ..SplitStats::default()
            },
            ..TopologyStats::default()
        }
    );
    assert_eq!(sp.candidates.drain().len(), 3, "each candidate is requeued");
    let (record, _) = s
        .records
        .load_record(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

// ADR-106: a join whose fence is in doubt too can still land. Each
// participant of that join then ends pinned as wounded, so GC keeps its record
// and a late join cannot leave a participant without one.
#[tokio::test]
async fn a_participant_whose_join_stays_in_doubt_is_pinned() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(backend.clone() as Arc<dyn Backend>);
    seed_sibling_leaves(&s, 2).await;
    let joined = Arc::new(std::sync::Mutex::new(Vec::new()));
    backend.set_before({
        let record = ObjectPath::CollectionRecord {
            collection: collection(),
        }
        .to_string();
        let joined = joined.clone();
        move |op| {
            let refused = match op {
                BackendOp::WriteIf { path, value, .. } if *path == record => {
                    let written = CollectionRecord::decode(value).unwrap();
                    joined
                        .lock()
                        .unwrap()
                        .extend(written.topology_participants().copied());
                    true
                }
                _ => false,
            };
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
    let bg = Arc::new(Background::new());
    let sp = restructurer_with_topology(&s, &bg, TestTopology::writers(tiny()));
    push_soft_cap_splits(&sp.candidates, 2);

    sp.run_once(&stop_signal(&bg)).await;
    backend.clear_before();

    let joined: std::collections::BTreeSet<TxId> = joined.lock().unwrap().iter().copied().collect();
    assert!(!joined.is_empty(), "the sweep sent no join");
    for participant in &joined {
        let status = s
            .foundation
            .tx_records
            .commit_status_at(
                participant,
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap()
            .status();
        assert_eq!(
            status,
            Some(TxCommitStatus::Wounded),
            "participant {participant}"
        );
    }
}

// Two causes can ask for a split of the same node in one sweep. The node
// splits for each of them, one after the other, and neither waits for the
// gate of the other.
#[tokio::test]
async fn two_causes_split_one_node_one_after_the_other() {
    let s = store();
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"a", b"b", b"c", b"d", b"e", b"f"], None, None),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(100)
        .build()
        .unwrap();
    let sp = restructurer(&s, &bg, policy);
    for cause in [
        CandidateCause::Split(SplitReason::SoftCap),
        CandidateCause::Split(SplitReason::Capacity),
    ] {
        sp.candidates.push_cause(&node_path("L"), cause);
    }

    sp.run_once(&stop_signal(&bg)).await;

    let stats = sp.stats_and_reset();
    assert_eq!((stats.splits.completed, stats.splits.deferred), (2, 0));
    let leaves = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(
            &collection(),
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(leaves.len(), 3);
}

/// Stores `count` sibling leaves of three keys each below the tree root.
async fn seed_sibling_leaves(s: &TestStore, count: usize) -> Vec<String> {
    let names: Vec<String> = (0..count).map(|leaf| format!("L{leaf}")).collect();
    let mut children = Vec::new();
    for (leaf, name) in names.iter().enumerate() {
        let low = b'a' + 3 * leaf as u8;
        let keys: Vec<[u8; 1]> = (0..3).map(|key| [low + key]).collect();
        let keys: Vec<&[u8]> = keys.iter().map(|key| key.as_slice()).collect();
        let right = names.get(leaf + 1).map(String::as_str);
        let high = [low + 3];
        let node = leaf_node(&keys, right.map(|_| high.as_slice()), right);
        s.store_node(COLL, name, &node, None).await.unwrap();
        let separator = if leaf == 0 { Vec::new() } else { vec![low] };
        children.push((separator, test_node_id(name)));
    }
    s.create_root(COLL, &Node::index(IndexNode::from_children(children)))
        .await
        .unwrap();
    names
}

/// Queues a soft cap split of each of the `count` leaves of
/// [`seed_sibling_leaves`].
fn push_soft_cap_splits(candidates: &MaintenanceCandidates, count: usize) {
    for leaf in 0..count {
        candidates.push_cause(
            &node_path(&format!("L{leaf}")),
            CandidateCause::Split(SplitReason::SoftCap),
        );
    }
}

// A sweep takes the splits first, and the merges last.
#[test]
fn a_sweep_takes_the_splits_before_the_merges() {
    let candidates = MaintenanceCandidates::new();
    candidates.push_cause(
        &node_path("a"),
        CandidateCause::Merge(MergeReason::Underfull),
    );
    candidates.push_cause(&node_path("b"), CandidateCause::Split(SplitReason::SoftCap));
    candidates.push_cause(
        &node_path("c"),
        CandidateCause::Merge(MergeReason::WriteSpan),
    );
    candidates.push_cause(
        &node_path("d"),
        CandidateCause::Split(SplitReason::Contention { key: b"d".to_vec() }),
    );

    let order: Vec<_> = candidates
        .drain()
        .into_iter()
        .map(|candidate| candidate.path)
        .collect();

    assert_eq!(order, ["b", "d", "a", "c"].map(node_path));
}

// A leaf L0 with the keys "a" to "d" under the root index, over the soft cap
// of `tiny`. A recent transaction wrote the keys from `first` to `last`.
async fn seed_child_leaf(s: &TestStore, first: &[u8], last: &[u8]) {
    let writer = recent_writer();
    let leaf = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"].iter().map(|k| {
            if (first..=last).contains(k) {
                written_by(k, &writer)
            } else {
                live(k)
            }
        }),
    ));
    assert!(s.store_node(COLL, "L0", &leaf, None).await.unwrap());
    s.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();
}

// ADR-084: the median "c" divides the keys "b" and "c" that a transaction
// committed together, so the split moves to "b".
#[tokio::test]
async fn a_soft_cap_split_keeps_the_keys_that_transactions_commit_together() {
    let s = store();
    seed_child_leaf(&s, b"b", b"c").await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(
        leaf_keys(&s).await,
        [
            vec![b"a".to_vec()],
            vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
        ]
    );
}

// ADR-084: below twice the soft cap, a split waits while each key of the middle
// half of the leaf divides keys that a transaction committed together. It takes
// no structural gate in cached state.
#[tokio::test]
async fn a_soft_cap_split_waits_while_it_would_divide_keys_committed_together() {
    let s = store();
    seed_child_leaf(&s, b"a", b"d").await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    assert_eq!(
        sp.splitter
            .locate(&node_path("L0"), &SplitReason::SoftCap)
            .await
            .unwrap(),
        None
    );
    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(
        leaf_keys(&s).await,
        [vec![
            b"a".to_vec(),
            b"b".to_vec(),
            b"c".to_vec(),
            b"d".to_vec()
        ]]
    );
}

// An earlier split can bring a leaf back within its soft cap before a sweep
// takes the next candidate for it. A gate would only stop the writers of the
// leaf.
#[tokio::test(start_paused = true)]
async fn a_leaf_within_its_soft_cap_takes_no_structural_gate() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    seed_child_leaf(&s, b"a", b"b").await;
    let gated = Arc::new(std::sync::Mutex::new(None));
    hook.set_before({
        let gated = gated.clone();
        move |op| {
            if let Some(holder) = gated_holder(op, &node_path("L0").to_string()) {
                *gated.lock().unwrap() = Some(holder);
            }
            let future: HookFuture = Box::pin(async { Ok(()) });
            future
        }
    });
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(4)
        .build()
        .unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, policy);
    sp.candidates.push_cause(
        &node_path("L0"),
        CandidateCause::Split(SplitReason::SoftCap),
    );

    sp.run_once(&stop_signal(&bg)).await;

    assert_eq!(*gated.lock().unwrap(), None);
    assert_eq!(leaf_keys(&s).await.len(), 1);
}

// The worker of a split stays pending until the parents of its batch agree.
// The requests that wait for its gate go on when the gate leaves the source.
#[tokio::test(start_paused = true)]
async fn a_request_does_not_wait_for_a_split_after_its_gate_opened() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    seed_child_leaf(&s, b"a", b"a").await;
    let gated = Arc::new(std::sync::Mutex::new(None));
    let parent_reached = Arc::new(tokio::sync::Notify::new());
    hook.set_before({
        let (gated, parent_reached) = (gated.clone(), parent_reached.clone());
        move |op| {
            if let Some(holder) = gated_holder(op, &node_path("L0").to_string()) {
                *gated.lock().unwrap() = Some(holder);
            }
            let parent =
                matches!(op, BackendOp::WriteIf { .. }) && op.path() == root_path().to_string();
            let parent_reached = parent_reached.clone();
            let future: HookFuture = Box::pin(async move {
                if parent {
                    parent_reached.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            });
            future
        }
    });
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    let split =
        tokio::spawn(async move { split_path(&sp, &node_path("L0"), &SplitReason::SoftCap).await });
    parent_reached.notified().await;
    let worker = gated.lock().unwrap().expect("the split gated its source");
    assert_eq!(
        mon.tx_status(&worker).await.unwrap(),
        TxCommitStatus::Pending
    );

    let start = rt::Instant::now();
    assert_eq!(mon.holder_wait().final_status(&worker).await.unwrap(), None);

    assert_eq!(start.elapsed(), Duration::ZERO);
    split.abort();
}

// ADR-084: a root leaf is the whole collection, so its soft cap split stays at
// the median.
#[tokio::test]
async fn a_root_leaf_splits_at_its_median_whatever_keys_are_committed_together() {
    let s = store();
    let writer = recent_writer();
    let root = Node::leaf(LeafBody::from_entries([
        live(b"a"),
        written_by(b"b", &writer),
        written_by(b"c", &writer),
        live(b"d"),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &root_path(), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(
        leaf_keys(&s).await,
        [
            vec![b"a".to_vec(), b"b".to_vec()],
            vec![b"c".to_vec(), b"d".to_vec()]
        ]
    );
}

// ADR-084 and ADR-062: a split that would wait for its write spans still
// reclaims the holder-free tombstones of the leaf.
#[tokio::test]
async fn a_waiting_soft_cap_split_still_reclaims_holder_free_tombstones() {
    let s = store();
    let writer = recent_writer();
    let leaf = Node::leaf(LeafBody::from_entries([
        written_by(b"a", &writer),
        written_by(b"b", &writer),
        written_by(b"c", &writer),
        written_by(b"d", &writer),
        tombstone(b"e", tx_id(b"deleter")),
    ]));
    assert!(s.store_node(COLL, "L0", &leaf, None).await.unwrap());
    s.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());
    let four = NodeSizePolicy::builder()
        .leaf_max_entries(4)
        .node_soft_max_bytes(1 << 20)
        .build()
        .unwrap();
    let sp = restructurer(&s, &bg, four);

    assert!(
        sp.splitter
            .locate(&node_path("L0"), &SplitReason::SoftCap)
            .await
            .unwrap()
            .is_some()
    );
    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(
        leaf_keys(&s).await,
        [vec![
            b"a".to_vec(),
            b"b".to_vec(),
            b"c".to_vec(),
            b"d".to_vec()
        ]]
    );
}

// ADR-085: this database instance loses leaf CASes on "b", which it writes,
// and other database instances write the other keys. The leaf splits at the
// edge of "b" with more keys of the other database instances, which is "c".
#[tokio::test]
async fn contended_key_splits_away_from_the_keys_of_other_database_instances() {
    let s = store();
    let bg = Arc::new(Background::new());
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(8)
        .leaf_min_entries(0)
        .build()
        .unwrap();
    let (sp, mon) = restructurer_and_monitor(&s, &bg, policy);
    let local = local_writer(&mon);
    let node = Node::leaf(LeafBody::from_entries([
        written_by(b"a", &recent_writer()),
        written_by(b"b", &local),
        written_by(b"c", &recent_writer()),
        written_by(b"d", &recent_writer()),
    ]));
    s.store_node(COLL, "L", &node, None).await.unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    let round = std::collections::BTreeSet::from([b"b".to_vec()]);

    // More than the threshold of 32 lost leaf CASes, which decay while the
    // test runs.
    for _ in 0..40 {
        sp.hints.lost_leaf_cas(&node_path("L"), &round);
    }
    sp.run_once(&stop_signal(&bg)).await;

    let (left, _) = s
        .load_node(
            COLL,
            "L",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let keys: Vec<&[u8]> = left
        .as_leaf()
        .unwrap()
        .entries()
        .map(|entry| entry.key.as_slice())
        .collect();
    assert_eq!(keys, [b"a".as_slice(), b"b"]);
    assert_eq!(left.high_key(), Some(b"c".as_slice()));
    let stats = sp.stats_and_reset();
    assert_eq!(
        (stats.splits.completed, stats.splits.contention.completed),
        (1, 1)
    );
    assert_eq!(
        (stats.splits.candidates, stats.splits.contention.candidates),
        (1, 1),
        "the cause group counts the candidate besides the total"
    );
    assert_eq!(stats.splits.inline_pressure, SplitCauseStats::default());
    assert_eq!(stats.merges, MergeStats::default());
}

// ADR-085: a root leaf splits in place for a contended key, at the edge of the
// run of the key.
#[tokio::test]
async fn contended_key_of_a_root_leaf_splits_in_place() {
    let s = store();
    let bg = Arc::new(Background::new());
    let policy = NodeSizePolicy::builder()
        .leaf_max_entries(8)
        .leaf_min_entries(0)
        .build()
        .unwrap();
    let (sp, mon) = restructurer_and_monitor(&s, &bg, policy);
    let local = local_writer(&mon);
    let root = Node::leaf(LeafBody::from_entries([
        written_by(b"a", &recent_writer()),
        written_by(b"b", &local),
        written_by(b"c", &recent_writer()),
        written_by(b"d", &recent_writer()),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let round = std::collections::BTreeSet::from([b"b".to_vec()]);

    // More than the threshold of 32 lost leaf CASes, which decay while the
    // test runs.
    for _ in 0..40 {
        sp.hints.lost_leaf_cas(&root_path(), &round);
    }
    sp.run_once(&stop_signal(&bg)).await;

    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    let separators: Vec<&[u8]> = root
        .as_index()
        .expect("the root leaf split in place")
        .children()
        .map(|(separator, _)| separator)
        .collect();
    assert_eq!(separators, [b"".as_slice(), b"c"]);
    let stats = sp.stats_and_reset();
    assert_eq!(
        (stats.splits.completed, stats.splits.contention.completed),
        (1, 1)
    );
}

// The split target of the node at `path`.
fn split_target(path: &ObjectPath) -> SplitTarget<'_> {
    match path {
        ObjectPath::Node { id, .. } => SplitTarget::NonRoot(id),
        _ => SplitTarget::Root,
    }
}

// The structural gate of a split is no topology signal. Otherwise the gate on
// an underfull leaf queues a merge, which joins the two leaves of the split
// again before the transaction that asked for the split can use them.
#[tokio::test]
async fn a_capacity_split_of_an_underfull_leaf_queues_no_merge() {
    let s = store();
    seed_sibling_leaves(&s, 2).await;
    let bg = Arc::new(Background::new());
    // The leaves are within the default soft caps, and underfull.
    let sp = restructurer(&s, &bg, NodeSizePolicy::default());

    split_path(&sp, &node_path("L0"), &SplitReason::Capacity)
        .await
        .unwrap();

    assert_eq!(leaf_keys(&s).await.len(), 3);
    let merges: Vec<_> = sp
        .candidates
        .drain()
        .into_iter()
        .filter(|candidate| matches!(candidate.cause, CandidateCause::Merge(_)))
        .map(|candidate| candidate.path)
        .collect();
    assert_eq!(merges, Vec::<ObjectPath>::new());
}
