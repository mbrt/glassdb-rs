//! The split of a leaf in one coordinator round, without a structural gate
//! (ADR-128).

use std::sync::Mutex;

use glassdb_backend::BackendError;
use glassdb_storage::{BackupRegistryStore, InstantMark, MarkIds, MarkKind};

use super::recovery_tests::OpGate;
use super::split_tests::{leaf_keys, seed_child_leaf};
use super::*;

const HALVES: [&[&[u8]]; 2] = [&[b"a", b"b"], &[b"c", b"d"]];

fn intents_prefix() -> String {
    ObjectPath::structural_intents_prefix(&db_prefix("db"))
}

fn source_path() -> String {
    node_path("L0").to_string()
}

/// Reports whether `op` writes an intent in `phase`.
fn writes_intent(op: &BackendOp<'_>, phase: StructuralIntentPhase) -> bool {
    let (BackendOp::WriteIf { path, value, .. } | BackendOp::WriteIfNotExists { path, value }) = op
    else {
        return false;
    };
    path.starts_with(&intents_prefix())
        && StructuralIntent::decode(&db_prefix("db"), value)
            .is_ok_and(|intent| intent.phase == phase)
}

/// Reports whether `op` creates a node.
fn creates_node(op: &BackendOp<'_>) -> bool {
    matches!(op, BackendOp::WriteIfNotExists { path, .. } if path.contains("/_n/"))
}

/// Reports whether `op` is the CAS of a split in a round on `L0`.
fn shrinks_source(op: &BackendOp<'_>) -> bool {
    let BackendOp::WriteIf { path, value, .. } = op else {
        return false;
    };
    *path == source_path() && Node::decode(value).is_ok_and(|node| node.right_sibling().is_some())
}

async fn expect_leaves(s: &TestStore, expected: &[&[&[u8]]]) {
    let expected: Vec<Vec<Vec<u8>>> = expected
        .iter()
        .map(|leaf| leaf.iter().map(|key| key.to_vec()).collect())
        .collect();
    assert_eq!(leaf_keys(s).await, expected);
}

/// Checks that `s` has `nodes` standalone nodes and no intent.
async fn expect_nothing_left(s: &TestStore, nodes: usize) {
    let now = Requirement::after(s.timeline.currentness_barrier());
    assert_eq!(s.list_nodes(COLL, now).await.unwrap().len(), nodes);
    assert!(
        s.discover_structural_intents("db", now)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Returns the topology participant of the only intent.
async fn only_participant(s: &TestStore) -> TxId {
    let now = Requirement::after(s.timeline.currentness_barrier());
    let intents = s.discover_structural_intents("db", now).await.unwrap();
    assert_eq!(intents.len(), 1);
    intents[0].1.value().unwrap().participant_id
}

// The writers of the leaf wait for two write latencies: the Ready intent and
// the created node go out at the same time, and then the source CAS.
#[tokio::test(start_paused = true)]
async fn a_leaf_split_takes_no_gate_and_needs_two_write_latencies() {
    let hooks = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hooks.clone());
    seed_child_leaf(&s, b"a", b"a").await;
    let gated = Arc::new(Mutex::new(false));
    let times = Arc::new(Mutex::new(Vec::new()));
    let start = rt::Instant::now();
    hooks.set_before({
        let (gated, times) = (gated.clone(), times.clone());
        move |op| {
            *gated.lock().unwrap() |= gated_holder(op, &source_path()).is_some();
            let split_write = creates_node(op)
                || writes_intent(op, StructuralIntentPhase::Ready)
                || shrinks_source(op);
            let times = times.clone();
            Box::pin(async move {
                if split_write {
                    times.lock().unwrap().push(start.elapsed());
                    rt::sleep(Duration::from_millis(40)).await;
                }
                Ok(())
            }) as HookFuture
        }
    });
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert!(!*gated.lock().unwrap());
    let times = times.lock().unwrap().clone();
    assert_eq!(times.len(), 3);
    assert_eq!(times[0], times[1]);
    assert_eq!(times[2] - times[0], Duration::from_millis(40));
    expect_leaves(&s, &HALVES).await;
    expect_nothing_left(&s, 2).await;
}

// The writers of the leaf also wait while the split resolves the holders of the
// entries, so a holder on each entry must not cost one status read after the
// other.
#[tokio::test(start_paused = true)]
async fn a_leaf_split_resolves_the_holders_of_its_entries_in_parallel() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let peer = store_with_backend(memory.clone());
    let keys: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
    let mut entries = Vec::new();
    for key in keys {
        let holder = tx_id(key);
        let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
        record.timestamp = Some(rt::WallTime::now());
        record.writes.push(TxWrite {
            key: LogicalKey::new(collection(), key),
            value: Arc::from(b"v".as_slice()),
            deleted: false,
        });
        peer.foundation.tx_records.set(&record).await.unwrap();
        let mut entry = live(key);
        entry.replace_write_lock(holder);
        entries.push(entry);
    }
    let leaf = Node::leaf(LeafBody::from_entries(entries));
    peer.store_node(COLL, "L0", &leaf, None).await.unwrap();
    peer.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();
    let hooks = HookBackend::new(memory);
    let s = store_with_backend(hooks.clone());
    let reads = Arc::new(Mutex::new(Vec::new()));
    let start = rt::Instant::now();
    hooks.set_before({
        let reads = reads.clone();
        move |op| {
            let resolves = matches!(op, BackendOp::Read { path } if path.contains("/_t/"));
            let reads = reads.clone();
            Box::pin(async move {
                if resolves {
                    reads.lock().unwrap().push(start.elapsed());
                    rt::sleep(Duration::from_millis(40)).await;
                }
                Ok(())
            }) as HookFuture
        }
    });
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    let reads = reads.lock().unwrap().clone();
    assert_eq!(reads.len(), keys.len());
    assert!(reads.iter().all(|read| *read == reads[0]), "{reads:?}");
    expect_leaves(&s, &HALVES).await;
}

// A writer of another database instance changes the leaf before each source CAS
// of a split without the gate. The next attempt takes the gate, under a new
// topology participant, and the lost attempt leaves nothing behind.
#[tokio::test]
async fn a_split_that_loses_its_round_takes_the_gate() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let s = store_with_backend(hooks.clone());
    seed_child_leaf(&s, b"a", b"a").await;
    let peer = store_with_backend(memory);
    let participants = Arc::new(Mutex::new(Vec::new()));
    let gate_holder = Arc::new(Mutex::new(None));
    let lost = Arc::new(Mutex::new(0));
    hooks.set_before({
        let (participants, gate_holder, lost) =
            (participants.clone(), gate_holder.clone(), lost.clone());
        move |op| {
            if let BackendOp::WriteIfNotExists { path, value } = op
                && path.starts_with(&intents_prefix())
            {
                let intent = StructuralIntent::decode(&db_prefix("db"), value).unwrap();
                participants.lock().unwrap().push(intent.participant_id);
            }
            if let Some(holder) = gated_holder(op, &source_path()) {
                *gate_holder.lock().unwrap() = Some(holder);
            }
            let interfere = shrinks_source(op) && gate_holder.lock().unwrap().is_none();
            *lost.lock().unwrap() += usize::from(interfere);
            let peer = peer.clone();
            Box::pin(async move {
                if interfere {
                    let now = Requirement::after(peer.timeline.currentness_barrier());
                    let (node, observed) = peer.load_node(COLL, "L0", now).await.unwrap();
                    assert!(
                        peer.store_node(COLL, "L0", &node, Some(&observed))
                            .await
                            .unwrap()
                    );
                }
                Ok(())
            }) as HookFuture
        }
    });
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(*lost.lock().unwrap(), 1);
    let participants = participants.lock().unwrap().clone();
    assert_eq!(participants.len(), 2);
    assert_ne!(participants[0], participants[1]);
    assert_eq!(*gate_holder.lock().unwrap(), Some(participants[1]));
    expect_leaves(&s, &HALVES).await;
    expect_nothing_left(&s, 2).await;
    let (record, _) = s
        .records
        .load_record(&collection(), Requirement::ANY)
        .await
        .unwrap();
    assert!(record.topology_participants().next().is_none());
}

// The worker stops between its created node and its Ready intent, and recovery
// takes over. Recovery cancels the intent before it deletes the node, so the
// worker cannot link the deleted node when it continues.
#[tokio::test]
async fn recovery_cancels_a_split_that_created_its_node_before_ready() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (hooks, ready) = OpGate::wrap(memory.clone(), |op| {
        writes_intent(op, StructuralIntentPhase::Ready)
    });
    let s = store_with_backend(hooks);
    seed_child_leaf(&s, b"a", b"a").await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    ready.arm();
    let split =
        tokio::spawn(async move { split_path(&sp, &node_path("L0"), &SplitReason::SoftCap).await });
    ready.wait_until_entered().await;

    let recorder = Arc::new(RecordingBackend::new(memory));
    let operations = recorder.log();
    let peer = store_with_backend(recorder);
    // The create lands while the Ready write is paused.
    while peer.list_nodes(COLL, Requirement::ANY).await.unwrap().len() < 2 {
        tokio::task::yield_now().await;
    }
    let peer_bg = Arc::new(Background::new());
    let (recovering, mon) = restructurer_and_monitor(&peer, &peer_bg, tiny());
    let worker = only_participant(&peer).await;
    mon.preempt_tx(&worker).await.unwrap();
    operations.lock().unwrap().clear();
    assert!(recovering.recover_structural_intents().await.unwrap());

    let writes: Vec<_> = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|op| {
            matches!(op.op, "write_if" | "delete_if")
                && (op.path.starts_with(&intents_prefix()) || op.path.contains("/_n/"))
        })
        .map(|op| (op.op, op.path.contains("/_n/")))
        .collect();
    assert_eq!(
        writes,
        [
            ("write_if", false),
            ("delete_if", true),
            ("delete_if", false)
        ]
    );
    ready.release();
    assert!(split.await.unwrap().is_err());
    expect_leaves(&peer, &[&[b"a", b"b", b"c", b"d"]]).await;
    expect_nothing_left(&peer, 1).await;
}

// The worker stops before its source CAS, and recovery takes over. Recovery
// writes the source once, although it has no gate, before it deletes the
// created node. So the late CAS loses.
#[tokio::test]
async fn recovery_fences_the_source_of_a_split_without_a_gate() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (hooks, shrink) = OpGate::wrap(memory.clone(), shrinks_source);
    let s = store_with_backend(hooks);
    seed_child_leaf(&s, b"a", b"a").await;
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    shrink.arm();
    let split =
        tokio::spawn(async move { split_path(&sp, &node_path("L0"), &SplitReason::SoftCap).await });
    shrink.wait_until_entered().await;

    let peer = store_with_backend(memory);
    let peer_bg = Arc::new(Background::new());
    let (recovering, mon) = restructurer_and_monitor(&peer, &peer_bg, tiny());
    let worker = only_participant(&peer).await;
    // The live worker can still land its CAS.
    assert!(!recovering.recover_structural_intents().await.unwrap());
    expect_leaves(&peer, &[&[b"a", b"b", b"c", b"d"]]).await;
    mon.preempt_tx(&worker).await.unwrap();
    assert!(recovering.recover_structural_intents().await.unwrap());
    expect_nothing_left(&peer, 1).await;

    shrink.release();
    // The split starts again with the gate, under a new participant.
    split.await.unwrap().unwrap();
    expect_leaves(&peer, &HALVES).await;
    expect_nothing_left(&peer, 2).await;
}

// The source CAS of a split without a gate lands, but its reply is lost.
// Recovery finds the linked node, and completes the split.
#[tokio::test]
async fn recovery_completes_a_split_whose_source_cas_stays_in_doubt() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory);
    let s = store_with_backend(hooks.clone());
    seed_child_leaf(&s, b"a", b"a").await;
    hooks.set_after(|op, _| {
        let lose = shrinks_source(op);
        Box::pin(std::future::ready(if lose {
            Err(BackendError::Unavailable("no reply".into()))
        } else {
            Ok(())
        })) as HookFuture
    });
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    assert!(
        split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
            .await
            .is_err()
    );
    hooks.clear_after();

    assert!(sp.recover_structural_intents().await.unwrap());

    expect_leaves(&s, &HALVES).await;
    expect_nothing_left(&s, 2).await;
}

// Recovery stopped between the cancellation of an intent and its clean-up.
#[tokio::test]
async fn recovery_cleans_up_a_cancelled_intent() {
    let s = store();
    seed_child_leaf(&s, b"a", b"a").await;
    s.store_node(COLL, "R", &leaf_node(&[b"c", b"d"], None, None), None)
        .await
        .unwrap();
    let mut intent = nonroot_intent("L0", "R", b"");
    intent.source_revision = String::new();
    intent.phase = StructuralIntentPhase::Cancelled;
    s.write_structural_intent("R", &intent).await.unwrap();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    mon.begin_tx(&intent.participant_id);
    mon.abort_owned_tx(&intent.participant_id).await.unwrap();

    assert!(sp.recover_structural_intents().await.unwrap());

    expect_leaves(&s, &[&[b"a", b"b", b"c", b"d"]]).await;
    expect_nothing_left(&s, 1).await;
}

// A split without a gate gives way to an older lock holder, as a gated split
// does, and leaves nothing behind.
#[tokio::test(start_paused = true)]
async fn a_split_without_a_gate_defers_to_an_older_holder() {
    let s = store();
    let holder = tx_id(b"older");
    s.store_node(
        COLL,
        "L0",
        &leaf_with_locked_entry(&[b"a", b"b", b"c", b"d"], &holder),
        None,
    )
    .await
    .unwrap();
    s.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    mon.begin_tx(&holder);

    let split = split_path(&sp, &node_path("L0"), &SplitReason::SoftCap).await;

    assert!(matches!(split, Err(TransError::Retry)), "{split:?}");
    assert_eq!(
        mon.tx_status(&holder).await.unwrap(),
        TxCommitStatus::Pending
    );
    expect_nothing_left(&s, 1).await;
}

// ADR-126: a backup marked the leaf, and a transaction deleted "c" after the
// instant. The split applies the deletion, removes the tombstone, and finds
// that the leaf is small enough. Its CAS is the first one that removes "c", so
// it keeps the instant body before.
#[tokio::test]
async fn a_split_that_only_reclaims_tombstones_keeps_the_instant_body() {
    let s = store();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    let deleter = TxId::with_priority(1, b"deleter");
    let instant = TxId::with_priority(3, b"backup-instant");
    let copy = TxId::with_priority(4, b"backup-copy");
    BackupRegistryStore::new(s.objects.clone())
        .change(&db_prefix("db"), |registry| {
            registry.add(copy);
        })
        .await
        .unwrap();
    for (id, status) in [
        (instant, TxCommitStatus::Committed),
        (copy, TxCommitStatus::Pending),
    ] {
        let mut record = TxRecord::new(id, status);
        record.timestamp = Some(rt::WallTime::now());
        s.foundation.tx_records.set(&record).await.unwrap();
    }
    mon.begin_tx(&deleter);
    let mut record = TxRecord::new(deleter, TxCommitStatus::Committed);
    record.writes.push(TxWrite {
        key: LogicalKey::new(collection(), b"c"),
        value: Arc::from(b"".as_slice()),
        deleted: true,
    });
    mon.commit_tx(record).await.unwrap();
    let mut deleted = live(b"c");
    deleted.replace_write_lock(deleter);
    let mut node = Node::leaf(LeafBody::from_entries([live(b"a"), live(b"b"), deleted]));
    node.locks_mut().add_membership_writer(deleter);
    assert!(
        node.locks_mut()
            .marks_mut()
            .install(InstantMark::new(MarkIds {
                kind: MarkKind::Backup,
                instant,
                copy
            }))
    );
    s.store_node(COLL, "L0", &node, None).await.unwrap();
    s.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();

    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    let now = Requirement::after(s.timeline.currentness_barrier());
    let (node, _) = s.load_node(COLL, "L0", now).await.unwrap();
    assert_eq!(node.as_leaf().unwrap().entries().count(), 2);
    let mark = node.locks().marks().get(&instant).unwrap();
    assert!(mark.instant_body().is_some());
}

// An ended worker left its gate on the leaf. The split takes the gate itself,
// so recovery reads the status of the live worker, and leaves the split alone.
#[tokio::test]
async fn a_leftover_gate_does_not_expose_a_live_split_to_recovery() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (hooks, shrink) = OpGate::wrap(memory.clone(), shrinks_source);
    let s = store_with_backend(hooks);
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let ended = tx_id(b"ended");
    let mut record = TxRecord::new(ended, TxCommitStatus::Committed);
    record.timestamp = Some(rt::WallTime::now());
    s.foundation.tx_records.set(&record).await.unwrap();
    let mut node = leaf_node(&[b"a", b"b", b"c", b"d"], None, None);
    node.locks_mut().set_structural_gate(ended);
    s.store_node(COLL, "L0", &node, None).await.unwrap();
    s.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();
    shrink.arm();
    let split =
        tokio::spawn(async move { split_path(&sp, &node_path("L0"), &SplitReason::SoftCap).await });
    shrink.wait_until_entered().await;

    let peer = store_with_backend(memory);
    let peer_bg = Arc::new(Background::new());
    let recovering = restructurer(&peer, &peer_bg, tiny());
    assert!(!recovering.recover_structural_intents().await.unwrap());
    only_participant(&peer).await;

    shrink.release();
    split.await.unwrap().unwrap();
    expect_leaves(&peer, &HALVES).await;
    expect_nothing_left(&peer, 2).await;
}

// A writer of another database instance changes the leaf before each source CAS
// without the gate. A split that only removes a tombstone then also takes the
// gate, so the writer cannot starve it.
#[tokio::test]
async fn a_reclamation_that_loses_its_round_takes_the_gate() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let s = store_with_backend(hooks.clone());
    let node = Node::leaf(LeafBody::from_entries([
        live(b"a"),
        live(b"b"),
        tombstone(b"c", tx_id(&[1])),
    ]));
    s.store_node(COLL, "L0", &node, None).await.unwrap();
    s.create_root(COLL, &Node::index(test_index(&[(b"", "L0")])))
        .await
        .unwrap();
    let peer = store_with_backend(memory);
    let gated = Arc::new(Mutex::new(false));
    let lost = Arc::new(Mutex::new(0));
    hooks.set_before({
        let (gated, lost) = (gated.clone(), lost.clone());
        move |op| {
            *gated.lock().unwrap() |= gated_holder(op, &source_path()).is_some();
            let source = matches!(op, BackendOp::WriteIf { path, .. } if *path == source_path());
            let interfere = source && !*gated.lock().unwrap();
            *lost.lock().unwrap() += usize::from(interfere);
            let peer = peer.clone();
            Box::pin(async move {
                if interfere {
                    let now = Requirement::after(peer.timeline.currentness_barrier());
                    let (node, observed) = peer.load_node(COLL, "L0", now).await.unwrap();
                    assert!(
                        peer.store_node(COLL, "L0", &node, Some(&observed))
                            .await
                            .unwrap()
                    );
                }
                Ok(())
            }) as HookFuture
        }
    });
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    split_path(&sp, &node_path("L0"), &SplitReason::SoftCap)
        .await
        .unwrap();

    assert_eq!(*lost.lock().unwrap(), 1);
    assert!(*gated.lock().unwrap());
    let now = Requirement::after(s.timeline.currentness_barrier());
    let (node, _) = s.load_node(COLL, "L0", now).await.unwrap();
    assert_eq!(node.as_leaf().unwrap().entries().count(), 2);
    assert!(node.locks().structural_gate().holders().is_empty());
    expect_nothing_left(&s, 1).await;
}

// The gate of an ended worker can arrive after the split chose the round.
// Recovery would read it as the gate of the worker of the split.
#[tokio::test]
async fn a_leaf_with_a_leftover_gate_is_not_quiet() {
    let s = store();
    let bg = Arc::new(Background::new());
    let (mon, key_state) = {
        let (_, mon) = restructurer_and_monitor(&s, &bg, tiny());
        (mon.clone(), KeyStateResolver::new(mon))
    };
    let marks = crate::mark_rules::marks_fixture(&mon, &s.objects, &s.timeline);
    let coord = LeafCoordinator::with_hinter(
        s.nodes.clone(),
        s.foundation.yield_requests.clone(),
        key_state.clone(),
        mon.clone(),
        marks,
        CoordinatorConfig::default(),
        Arc::new(crate::leaf_coord::NoStructuralHints),
    );
    let gates = GateLocker::new(s.nodes.clone(), coord, key_state, mon.clone());
    let ended = tx_id(b"ended");
    let mut record = TxRecord::new(ended, TxCommitStatus::Committed);
    record.timestamp = Some(rt::WallTime::now());
    s.foundation.tx_records.set(&record).await.unwrap();
    let mut node = leaf_node(&[b"a", b"b"], None, None);
    node.locks_mut().set_structural_gate(ended);
    s.store_node(COLL, "L0", &node, None).await.unwrap();
    let worker = tx_id(b"worker");
    mon.begin_tx(&worker);

    let ran = gates
        .with_quiet_leaf(&node_path("L0"), &worker, |_| async {})
        .await
        .unwrap();

    assert_eq!(ran, None);
}
