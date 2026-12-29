use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use glassdb_backend::BackendError;

use super::*;

#[tokio::test(start_paused = true)]
async fn departure_backs_off_after_a_rejected_cas() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let store = store_with_backend(hooks.clone());
    let peer = store_with_backend(memory);
    let bg = Arc::new(Background::new());
    let mon = store.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let retry = RetryTiming::default().contention;
    let topology =
        TopologyMembership::new(store.records.clone(), mon, store.timeline.clone(), retry);
    let (departing, admitted) = (tx_id(b"departing"), tx_id(b"admitted"));
    let mut record = CollectionRecord::new();
    assert!(record.add_topology_participant(departing));
    assert!(
        store
            .records
            .create_record(&collection(), &record)
            .await
            .unwrap()
    );
    // A peer admits another participant just before the first removal CAS,
    // so that CAS is rejected and departure must retry.
    hooks.set_before({
        let path = ObjectPath::CollectionRecord {
            collection: collection(),
        }
        .to_string();
        let first = Arc::new(AtomicBool::new(true));
        move |op| {
            let conflict = matches!(op, BackendOp::WriteIf { .. })
                && op.path() == path
                && first.swap(false, Ordering::SeqCst);
            let records = peer.records.clone();
            Box::pin(async move {
                if conflict {
                    let (mut record, observed) = records
                        .load_record(&collection(), Requirement::ANY)
                        .await
                        .unwrap();
                    assert!(record.add_topology_participant(admitted));
                    assert!(records.store_record(&record, &observed).await.unwrap());
                }
                Ok(())
            })
        }
    });

    let start = tokio::time::Instant::now();
    let barrier = store.timeline.currentness_barrier();
    assert!(
        topology
            .leave(&collection(), &[departing], Requirement::after(barrier))
            .await
            .unwrap()
    );

    // The first backoff delay is at least half of the initial interval.
    assert!(start.elapsed() >= retry.initial_interval / 2);
    let (record, _) = store
        .records
        .load_record(
            &collection(),
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        record.topology_participants().copied().collect::<Vec<_>>(),
        vec![admitted]
    );
}

#[tokio::test(start_paused = true)]
async fn finalize_acknowledges_a_wound_of_the_participant() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let owner = store_with_backend(memory.clone());
    let peer = store_with_backend(memory);
    let bg = Arc::new(Background::new());
    let mon = owner.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let peer_mon = peer.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let topology = TopologyMembership::new(
        owner.records.clone(),
        mon,
        owner.timeline.clone(),
        RetryTiming::default().contention,
    );
    let participant = tx_id(b"participant");
    let joining = topology.open(&participant).unwrap();
    topology.begin(&collection(), None, &joining).await.unwrap();
    assert_eq!(
        peer_mon.preempt_tx(&participant).await.unwrap(),
        TxFinalStatus::Aborted
    );

    joining.end(&Ok::<(), TransError>(())).await;

    // Only the owner can change the pinned wound, and GC deletes the record
    // only after that change (ADR-059).
    let record = peer
        .foundation
        .tx_records
        .get_at(
            &participant,
            Requirement::after(peer.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.status, TxCommitStatus::Aborted);
    assert!(record.locks.contains(&TxLock::TopologyParticipant {
        collection: collection(),
    }));
}

// The final write of a participant record fails with a clean rejection. The
// participant hands its identity to the owner abort, as a transaction does,
// so that this instance does not keep the identity as owned until it ends.
#[tokio::test(start_paused = true)]
async fn a_failed_finalize_hands_the_participant_to_the_owner_abort() {
    let hooks = HookBackend::new(Arc::new(MemoryBackend::new()));
    let store = store_with_backend(hooks.clone());
    let bg = Arc::new(Background::new());
    let mon = store.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let topology = TopologyMembership::new(
        store.records.clone(),
        mon.clone(),
        store.timeline.clone(),
        RetryTiming::default().contention,
    );
    let participant = tx_id(b"participant");
    let joining = topology.open(&participant).unwrap();
    topology.begin(&collection(), None, &joining).await.unwrap();
    hooks.set_before({
        let record = ObjectPath::Transaction {
            db_prefix: db_prefix("db"),
            id: participant,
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

    joining.end(&Ok::<(), TransError>(())).await;

    hooks.clear_before();
    // Probe: no public signal shows that this instance owns an identity.
    assert!(!mon.is_tracked_local(&participant));
}

// A participant whose join can still land is abandoned as pinned. If that
// abort fails, a waiter of the same database instance must still see a final
// status, through the lease of the participant.
#[tokio::test(start_paused = true)]
async fn a_local_waiter_sees_a_final_status_after_an_abandoned_participant_abort_fails() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    let bg = Arc::new(Background::new());
    let mon = s.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::simulation(),
    );
    let topology = TopologyMembership::new(
        s.records.clone(),
        mon.clone(),
        s.timeline.clone(),
        RetryTiming::default().contention,
    );
    let participant = tx_id(b"participant");
    let attempt = topology.open(&participant).unwrap();
    topology.begin(&collection(), None, &attempt).await.unwrap();

    // The abort and its retries fail until the monitor drops the local
    // owner state at lease expiry.
    let failed = crate::monitor::testing::fail_record_writes_while_owned(&hook, &mon, participant);
    attempt
        .end(&Err::<(), _>(TransError::MutationInDoubt(
            "injected".into(),
        )))
        .await;
    assert!(
        failed.load(Ordering::SeqCst),
        "no write failed while the abort ran"
    );

    let status = tokio::time::timeout(Duration::from_secs(5), mon.await_tx_final(&participant))
        .await
        .expect("the waiter still waits for the abandoned participant")
        .unwrap();
    assert_eq!(status, TxFinalStatus::Aborted);
}

// Instance `b` caches the absence of a record, and instance `a` then creates
// it. The admission reads past the cached absence, so it does not report a
// dropped collection.
#[tokio::test(start_paused = true)]
async fn admission_reads_past_a_cached_absence() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let a = store_with_backend(memory.clone());
    let b = store_with_backend(memory);
    let bg = Arc::new(Background::new());
    let mon = b.foundation.monitor_for(
        &bg,
        RetrySchedule::default(),
        crate::monitor::ProtocolTiming::default(),
    );
    let topology = TopologyMembership::new(
        b.records.clone(),
        mon,
        b.timeline.clone(),
        RetryTiming::default().contention,
    );
    let collection = CollectionAddress::new("db", glassdb_data::CollectionId::from_bytes([7; 16]));
    assert!(matches!(
        b.records.load_record(&collection, Requirement::ANY).await,
        Err(StorageError::NotFound)
    ));
    let record = CollectionRecord::new();
    assert!(a.records.create_record(&collection, &record).await.unwrap());
    let participant = tx_id(b"participant");
    let joining = topology.open(&participant).unwrap();

    topology.join(&collection, &[&joining]).await.unwrap();
    joining.complete();
    let (record, _) = a
        .records
        .load_record(
            &collection,
            Requirement::after(a.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(record.topology_participants().any(|id| *id == participant));
}

/// Returns the participant that `op` joins to the collection record at
/// `record`, when `op` is a join CAS.
fn joined_participant(op: &BackendOp<'_>, record: &str) -> Option<TxId> {
    let BackendOp::WriteIf { path, value, .. } = op else {
        return None;
    };
    if *path != record {
        return None;
    }
    CollectionRecord::decode(value)
        .ok()?
        .topology_participants()
        .next()
        .copied()
}

fn record_path() -> String {
    ObjectPath::CollectionRecord {
        collection: collection(),
    }
    .to_string()
}

async fn split_fixture(hooks: &Arc<HookBackend>) -> (TestStore, Restructurer, Monitor) {
    let s = store_with_backend(hooks.clone());
    let root = Node::leaf(LeafBody::from_entries([live(b"a"), live(b"b"), live(b"c")]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let (sp, mon) = restructurer_and_monitor(&s, &bg, tiny());
    (s, sp, mon)
}

// The join CAS of a split stays in doubt, and this instance wounds the worker
// of the split while the CAS is in flight. The abort of the worker must stay
// pinned, so that GC keeps its record while the CAS can still land
// (ADR-106).
#[tokio::test(start_paused = true)]
async fn a_wound_during_an_in_doubt_join_stays_pinned() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let peer = store_with_backend(memory);
    let (_s, sp, mon) = split_fixture(&hooks).await;
    let worker = Arc::new(Mutex::new(None));
    // The first join CAS gets no reply, and every later operation on the
    // collection record fails too, so the fence cannot decide the CAS.
    hooks.set_before({
        let worker = worker.clone();
        let record = record_path();
        move |op| {
            let joined = joined_participant(op, &record);
            let mut known = worker.lock().unwrap();
            let wound = known.is_none().then_some(joined).flatten();
            if let Some(id) = wound {
                *known = Some(id);
            }
            let fail = op.path() == record && known.is_some();
            let mon = mon.clone();
            Box::pin(async move {
                if let Some(id) = wound {
                    assert_eq!(mon.preempt_tx(&id).await.unwrap(), TxFinalStatus::Aborted);
                }
                if fail {
                    return Err(BackendError::Unavailable("no reply".into()));
                }
                Ok(())
            })
        }
    });

    assert!(
        split_path(&sp, &root_path(), &SplitReason::SoftCap)
            .await
            .is_err()
    );

    let worker = worker.lock().unwrap().expect("the split sent a join CAS");
    assert!(matches!(
        stored_status(&peer, &worker).await,
        TxCommitStatus::Wounded
    ));
}

// The gate CAS of a split on the root leaf stays in doubt, and this instance
// wounds the worker of the split while the CAS is in flight. The gate adds a
// holder, so the abort of the worker must stay pinned while the CAS can still
// land (ADR-117).
#[tokio::test(start_paused = true)]
async fn a_wound_during_an_in_doubt_gate_stays_pinned() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let peer = store_with_backend(memory);
    let (_s, sp, mon) = split_fixture(&hooks).await;
    let worker = Arc::new(Mutex::new(None));
    // The first gate CAS gets no reply, and every later operation on the root
    // fails too, so the fence cannot decide the CAS.
    hooks.set_before({
        let worker = worker.clone();
        let root = root_path().to_string();
        move |op| {
            let gated = gated_holder(op, &root);
            let mut known = worker.lock().unwrap();
            let wound = known.is_none().then_some(gated).flatten();
            if let Some(id) = wound {
                *known = Some(id);
            }
            let fail = op.path() == root && known.is_some();
            let mon = mon.clone();
            Box::pin(async move {
                if let Some(id) = wound {
                    assert_eq!(mon.preempt_tx(&id).await.unwrap(), TxFinalStatus::Aborted);
                }
                if fail {
                    return Err(BackendError::Unavailable("no reply".into()));
                }
                Ok(())
            })
        }
    });

    assert!(
        split_path(&sp, &root_path(), &SplitReason::SoftCap)
            .await
            .is_err()
    );

    let worker = worker.lock().unwrap().expect("the split sent a gate CAS");
    assert!(matches!(
        stored_status(&peer, &worker).await,
        TxCommitStatus::Wounded
    ));
}

// The gate CAS of a split beneath the topology participant of another change,
// such as a parent split of recovery, stays in doubt. The worker joins no
// record, but its gate adds a holder. So its abort stays pinned and gives the
// worker a final status, which a peer that finds a late gate can read
// (ADR-117).
#[tokio::test(start_paused = true)]
async fn an_in_doubt_gate_of_a_joined_split_leaves_a_final_status() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let peer = store_with_backend(memory);
    let (_s, sp, mon) = split_fixture(&hooks).await;
    let participant = tx_id(b"participant");
    mon.begin_tx(&participant);
    let worker = Arc::new(Mutex::new(None));
    // The first gate CAS gets no reply, and every later operation on the root
    // fails too, so the fence cannot decide the CAS.
    hooks.set_before({
        let worker = worker.clone();
        let root = root_path().to_string();
        move |op| {
            let mut known = worker.lock().unwrap();
            if known.is_none() {
                *known = gated_holder(op, &root);
            }
            let fail = op.path() == root && known.is_some();
            Box::pin(std::future::ready(if fail {
                Err(BackendError::Unavailable("no reply".into()))
            } else {
                Ok(())
            })) as HookFuture
        }
    });

    let split = sp
        .changes
        .split_path(
            &root_path(),
            &SplitReason::SoftCap,
            StructuralTopology::Joined(&participant),
        )
        .await;

    assert!(
        matches!(split, Err(TransError::MutationInDoubt(_))),
        "{split:?}"
    );
    let worker = worker.lock().unwrap().expect("the split sent a gate CAS");
    assert!(matches!(
        stored_status(&peer, &worker).await,
        TxCommitStatus::Wounded
    ));
}

// This instance wounds the worker of a split after its join landed, while the
// split writes its nodes. The node writes name the worker, so the wound must
// stay pinned until the attempt ends, and the owner then acknowledges it
// (ADR-059).
#[tokio::test(start_paused = true)]
async fn a_wound_during_the_node_writes_of_a_change_stays_pinned() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let peer = Arc::new(store_with_backend(memory));
    let (_s, sp, mon) = split_fixture(&hooks).await;
    let worker = Arc::new(Mutex::new(None));
    let wounded = Arc::new(Mutex::new(None));
    hooks.set_before({
        let (worker, wounded, peer) = (worker.clone(), wounded.clone(), peer.clone());
        let record = record_path();
        move |op| {
            let mut known = worker.lock().unwrap();
            if known.is_none() {
                *known = joined_participant(op, &record);
            }
            let node_write = matches!(
                op,
                BackendOp::WriteIf { .. } | BackendOp::WriteIfNotExists { .. }
            ) && op.path().contains("/_n/");
            let wound = (*known).filter(|_| node_write && wounded.lock().unwrap().is_none());
            let (mon, wounded, peer) = (mon.clone(), wounded.clone(), peer.clone());
            Box::pin(async move {
                if let Some(id) = wound {
                    assert_eq!(mon.preempt_tx(&id).await.unwrap(), TxFinalStatus::Aborted);
                    *wounded.lock().unwrap() = Some(stored_status(&peer, &id).await);
                }
                Ok(())
            })
        }
    });

    let _ = split_path(&sp, &root_path(), &SplitReason::SoftCap).await;

    assert!(matches!(
        *wounded.lock().unwrap(),
        Some(TxCommitStatus::Wounded)
    ));
    // After the attempt ends, no write of the worker can land, so its owner
    // acknowledges the wound, and GC can delete the record.
    let worker = worker.lock().unwrap().expect("the split sent a join CAS");
    assert_eq!(stored_status(&peer, &worker).await, TxCommitStatus::Aborted);
}

/// Checks each node write that carries a structural gate: the record of the
/// gate holder must exist and list the gate (ADR-117). Returns the number of
/// checked gates and the violations.
fn check_gate_claims(
    hooks: &Arc<HookBackend>,
    peer: TestStore,
) -> Arc<Mutex<(usize, Vec<String>)>> {
    let checked = Arc::new(Mutex::new((0, Vec::new())));
    hooks.set_before({
        let checked = checked.clone();
        move |op| {
            let gated = match op {
                BackendOp::WriteIf { path, value, .. }
                | BackendOp::WriteIfNotExists { path, value } => Node::decode(value)
                    .ok()
                    .and_then(|node| node.locks().structural_gate().holders().first().copied())
                    .map(|holder| (path.to_string(), holder)),
                _ => None,
            };
            let (checked, peer) = (checked.clone(), peer.clone());
            Box::pin(async move {
                let Some((path, holder)) = gated else {
                    return Ok(());
                };
                let record = peer
                    .foundation
                    .tx_records
                    .get_at(
                        &holder,
                        Requirement::after(peer.timeline.currentness_barrier()),
                    )
                    .await;
                let listed = record
                    .ok()
                    .and_then(|record| record.value().cloned())
                    .is_some_and(|record| {
                        record.locks.iter().any(|lock| match lock {
                            TxLock::StructuralGate { collection, node } => {
                                ObjectPath::tree_node(collection, node.as_ref()).to_string() == path
                            }
                            _ => false,
                        })
                    });
                let mut checked = checked.lock().unwrap();
                checked.0 += 1;
                if !listed {
                    checked
                        .1
                        .push(format!("{holder} gates {path} without a listed claim"));
                }
                Ok(())
            }) as HookFuture
        }
    });
    checked
}

// The split of a root gates the root, and the reconciliation of a parent
// gates the parent. The record of each worker lists its gate before
// the gate CAS, so GC removes the gate before it deletes the record.
#[tokio::test]
async fn the_record_of_each_gate_holder_lists_the_gate() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let s = store_with_backend(hooks.clone());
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
    let sp = restructurer(&s, &bg, tiny());
    let checked = check_gate_claims(&hooks, store_with_backend(memory));

    split_path(&sp, &node_path("L"), &SplitReason::SoftCap)
        .await
        .unwrap();
    assert!(checked.lock().unwrap().0 >= 1, "the reconciliation");
    let gated = checked.lock().unwrap().0;
    // The root has two children now.
    split_path(&sp, &root_path(), &SplitReason::Capacity)
        .await
        .unwrap();

    let (count, violations) = &*checked.lock().unwrap();
    assert!(*count > gated, "the split of the root");
    assert!(violations.is_empty(), "{violations:?}");
}

// A split beneath the topology participant of another change has a record
// of its own, which lists its gate.
#[tokio::test]
async fn the_record_of_a_joined_worker_lists_its_gate() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let (_s, sp, mon) = split_fixture(&hooks).await;
    let participant = tx_id(b"participant");
    mon.begin_tx(&participant);
    let checked = check_gate_claims(&hooks, store_with_backend(memory));

    sp.changes
        .split_path(
            &root_path(),
            &SplitReason::SoftCap,
            StructuralTopology::Joined(&participant),
        )
        .await
        .unwrap();

    let (count, violations) = &*checked.lock().unwrap();
    assert!(*count >= 1, "the split takes a gate");
    assert!(violations.is_empty(), "{violations:?}");
}
