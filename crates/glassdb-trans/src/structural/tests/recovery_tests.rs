use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

#[derive(Clone, Copy)]
enum ParticipantReclamation {
    StaleRecord,
    CachedParticipant,
    OwnerDeparted,
    ReadFailure,
}

async fn recover_peer_participant(committed: bool, case: ParticipantReclamation) {
    let hooks = HookBackend::new(Arc::new(MemoryBackend::new()));
    let recorder = RecordingBackend::new(hooks.clone());
    let operations = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let local = store_with_backend(backend.clone());
    let peer = store_with_backend(backend.clone());
    local
        .create_root(COLL, &leaf_node(&[b"a", b"b", b"c", b"d"], None, None))
        .await
        .unwrap();
    let local_bg = Arc::new(Background::new());
    let peer_bg = Arc::new(Background::new());
    let recovering = restructurer(&local, &local_bg, tiny());
    let owner = restructurer(&peer, &peer_bg, tiny());
    let participant = if committed {
        // The split has completed its tree change, but failed intent deletion
        // leaves both the Ready intent and participant for background recovery.
        hooks.set_before({
            let prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
            move |op| {
                let fail =
                    matches!(op, BackendOp::DeleteIf { path, .. } if path.starts_with(&prefix));
                Box::pin(async move {
                    if fail {
                        Err(glassdb_backend::BackendError::other(
                            "intent cleanup failed",
                        ))
                    } else {
                        Ok(())
                    }
                })
            }
        });
        assert!(
            split_path(&owner, &root_path(), &SplitReason::SoftCap)
                .await
                .is_err()
        );
        hooks.clear_before();
        let intents = peer
            .discover_structural_intents("db", Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(intents.len(), 1);
        let intent = intents[0].1.value().unwrap();
        assert_eq!(intent.phase, StructuralIntentPhase::Ready);
        let id = intent.participant_id;
        assert_eq!(
            owner.mon.tx_status(&id).await.unwrap(),
            TxCommitStatus::Committed
        );
        id
    } else {
        let id = TxId::with_priority(1, b"peer-participant");
        let joining = owner.changes.topology.open(&id).unwrap();
        owner
            .changes
            .topology
            .begin(&collection(), None, &joining)
            .await
            .unwrap();
        owner
            .recovery
            .prepare_intent(&collection(), None, ChangeKind::Split, &id)
            .await
            .unwrap();
        owner
            .changes
            .topology
            .join(&collection(), &[&joining])
            .await
            .unwrap();
        joining.complete();
        assert_eq!(
            owner.mon.abort_owned_tx(&id).await.unwrap(),
            crate::monitor::OwnerAbortOutcome::Acknowledged
        );
        id
    };
    let record_path = ObjectPath::CollectionRecord {
        collection: collection(),
    }
    .to_string();
    if matches!(case, ParticipantReclamation::CachedParticipant) {
        local
            .records
            .load_record(
                &collection(),
                Requirement::after(local.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
    }
    if matches!(case, ParticipantReclamation::OwnerDeparted) {
        // A peer can complete departure after this sweep deletes the intent
        // and before it checks the collection record.
        hooks.set_before({
            let owner = owner.clone();
            let prefix =
                ObjectPath::participant_structural_intents_prefix(&db_prefix("db"), &participant);
            move |op| {
                let depart = matches!(op, BackendOp::List { .. }) && op.path() == prefix;
                let owner = owner.clone();
                let participant = participant;
                Box::pin(async move {
                    if depart {
                        owner
                            .changes
                            .topology
                            .leave(&collection(), &[participant], Requirement::ANY)
                            .await
                            .map_err(|error| {
                                glassdb_backend::BackendError::with_source("owner departure", error)
                            })?;
                    }
                    Ok(())
                })
            }
        });
    }
    if matches!(case, ParticipantReclamation::ReadFailure) {
        hooks.set_before({
            let path = record_path.clone();
            move |op| {
                let fail = op.path() == path
                    && matches!(
                        op,
                        BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                    );
                Box::pin(async move {
                    if fail {
                        Err(glassdb_backend::BackendError::other(
                            "participant check failed",
                        ))
                    } else {
                        Ok(())
                    }
                })
            }
        });
    }
    operations.lock().unwrap().clear();
    let result = recovering.recover_structural_intents().await;
    let recorded = std::mem::take(&mut *operations.lock().unwrap());
    hooks.clear_before();
    let verifier = store_with_backend(backend);
    assert!(
        verifier
            .discover_structural_intents("db", Requirement::ANY)
            .await
            .unwrap()
            .is_empty()
    );
    let (record, _) = verifier
        .records
        .load_record(&collection(), Requirement::ANY)
        .await
        .unwrap();
    if matches!(case, ParticipantReclamation::ReadFailure) {
        assert!(
            result.is_err(),
            "a failed departure check cannot report a completed sweep"
        );
        assert!(record.topology_participants().any(|id| id == &participant));
        // The transaction record remains available to GC even though intent
        // discovery can no longer find this participant on its next sweep.
        let record = verifier
            .foundation
            .tx_records
            .get_at(&participant, Requirement::ANY)
            .await
            .unwrap();
        assert!(record.value().unwrap().locks.iter().any(|lock| {
            matches!(
                lock,
                TxLock::TopologyParticipant { collection: target } if target == &collection()
            )
        }));
        return;
    }
    assert!(result.unwrap());
    assert!(
        !record.topology_participants().any(|id| id == &participant),
        "structural recovery deleted the intent but left its participant admitted"
    );
    let record_calls: Vec<_> = recorded
        .iter()
        .filter(|op| op.path == record_path)
        .map(|op| op.op)
        .collect();
    let expected: &[&str] = match case {
        ParticipantReclamation::StaleRecord => &["read_if_modified", "write_if"],
        ParticipantReclamation::CachedParticipant => &["write_if"],
        ParticipantReclamation::OwnerDeparted => &["write_if", "read_if_modified"],
        ParticipantReclamation::ReadFailure => unreachable!(),
    };
    assert_eq!(record_calls, expected);
    operations.lock().unwrap().clear();
    assert!(!recovering.recover_structural_intents().await.unwrap());
    assert!(operations.lock().unwrap().iter().all(|op| op.op == "list"));
}

#[tokio::test]
async fn background_recovery_removes_participants_from_stale_records() {
    for committed in [false, true] {
        recover_peer_participant(committed, ParticipantReclamation::StaleRecord).await;
    }
}

#[tokio::test]
async fn background_recovery_removes_cached_participants_without_a_read() {
    for committed in [false, true] {
        recover_peer_participant(committed, ParticipantReclamation::CachedParticipant).await;
    }
}

#[tokio::test]
async fn background_recovery_checks_departure_after_another_instance_removes_the_participant() {
    for committed in [false, true] {
        recover_peer_participant(committed, ParticipantReclamation::OwnerDeparted).await;
    }
}

#[tokio::test]
async fn background_recovery_reports_failed_departure_checks() {
    for committed in [false, true] {
        recover_peer_participant(committed, ParticipantReclamation::ReadFailure).await;
    }
}

#[tokio::test]
async fn recovery_retries_a_cached_preparing_intent_after_the_peer_publishes_ready() {
    let memory = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(memory.clone()));
    let operations = recorder.log();
    let local = store_with_backend(recorder);
    let hooks = HookBackend::new(memory.clone());
    let peer = store_with_backend(hooks.clone());
    peer.create_root(COLL, &leaf_node(&[b"a", b"b", b"c", b"d"], None, None))
        .await
        .unwrap();
    let local_bg = Arc::new(Background::new());
    let peer_bg = Arc::new(Background::new());
    let recovering = restructurer(&local, &local_bg, tiny());
    let owner = restructurer(&peer, &peer_bg, tiny());
    let prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
    // The recovering instance discovers Preparing before the owner advances
    // it, so its cancellation loses. Failed intent deletion then leaves the
    // completed split for recovery.
    hooks.set_after({
        let local = local.clone();
        let prefix = prefix.clone();
        move |op, outcome| {
            let discover = outcome.is_success()
                && matches!(op, BackendOp::WriteIfNotExists { .. })
                && op.path().starts_with(&prefix);
            let local = local.clone();
            Box::pin(async move {
                if discover {
                    let found = local
                        .discover_structural_intents("db", Requirement::ANY)
                        .await
                        .unwrap();
                    assert_eq!(found.len(), 1);
                    assert_eq!(
                        found[0].1.value().unwrap().phase,
                        StructuralIntentPhase::Preparing
                    );
                }
                Ok(())
            })
        }
    });
    hooks.set_before({
        let prefix = prefix.clone();
        move |op| {
            let fail = matches!(op, BackendOp::DeleteIf { .. }) && op.path().starts_with(&prefix);
            Box::pin(async move {
                if fail {
                    Err(glassdb_backend::BackendError::other(
                        "intent cleanup failed",
                    ))
                } else {
                    Ok(())
                }
            })
        }
    });
    assert!(
        split_path(&owner, &root_path(), &SplitReason::SoftCap)
            .await
            .is_err()
    );
    hooks.clear_before();
    hooks.clear_after();
    operations.lock().unwrap().clear();

    assert!(recovering.recover_structural_intents().await.unwrap());
    let calls: Vec<_> = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|op| op.path.starts_with(&prefix) && op.op != "list")
        .map(|op| op.op)
        .collect();
    assert_eq!(calls, ["write_if", "read", "delete_if"]);
    let verifier = store_with_backend(memory);
    assert!(
        verifier
            .discover_structural_intents("db", Requirement::ANY)
            .await
            .unwrap()
            .is_empty()
    );
    let leaves = TreeRouter::new(verifier.nodes.clone(), std::num::NonZeroUsize::MIN)
        .leaves(&collection(), Requirement::ANY)
        .await
        .unwrap();
    let keys: Vec<_> = leaves
        .iter()
        .flat_map(|leaf| {
            leaf.node()
                .unwrap()
                .as_leaf()
                .unwrap()
                .entries()
                .map(|entry| entry.key.clone())
        })
        .collect();
    assert_eq!(keys, [b"a", b"b", b"c", b"d"]);
    let (record, _) = verifier
        .records
        .load_record(&collection(), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
}

// A deterministic regression test: `Restructurer::run_once` gives no point to
// settle the participant between intent preparation and node creation, so the
// test drives the change lifecycle directly.
#[tokio::test]
async fn settlement_cancels_a_prepared_split_before_node_creation() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = recorder.log();
    let s = store_with_backend(Arc::new(recorder));
    let root = Node::leaf(LeafBody::from_entries(
        [b"a".as_slice(), b"b", b"c", b"d"]
            .iter()
            .map(|key| live(key)),
    ));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let participant = TxId::with_priority(1, b"participant");

    let joining = sp.changes.topology.open(&participant).unwrap();
    sp.changes
        .topology
        .begin(&collection(), None, &joining)
        .await
        .unwrap();
    let intent = sp
        .recovery
        .prepare_intent(&collection(), None, ChangeKind::Split, &participant)
        .await
        .unwrap();
    sp.changes
        .topology
        .join(&collection(), &[&joining])
        .await
        .unwrap();
    joining.complete();
    sp.mon.abort_owned_tx(&participant).await.unwrap();

    operations.lock().unwrap().clear();
    sp.settle_topology_participant(&collection(), &participant)
        .await
        .unwrap();
    let expected_listing =
        ObjectPath::participant_structural_intents_prefix(&db_prefix("db"), &participant);
    let listings: Vec<_> = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|operation| operation.op == "list")
        .map(|operation| operation.path.clone())
        .collect();
    assert!(!listings.is_empty());
    assert!(
        listings.iter().all(|path| path == &expected_listing),
        "settlement must list only the participant-owned intent prefix"
    );
    assert!(
        operations.lock().unwrap().iter().all(|op| {
            !op.path.starts_with(&expected_listing) || !matches!(op.op, "read" | "read_if_modified")
        }),
        "a cached Preparing intent needs only revision-checked deletion"
    );
    let record_path = ObjectPath::CollectionRecord {
        collection: collection(),
    }
    .to_string();
    let record_calls: Vec<_> = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|op| op.path == record_path)
        .map(|op| op.op)
        .collect();
    assert_eq!(record_calls, ["write_if"]);
    operations.lock().unwrap().clear();
    sp.settle_topology_participant(&collection(), &participant)
        .await
        .unwrap();
    assert!(
        operations
            .lock()
            .unwrap()
            .iter()
            .all(|op| op.path != record_path)
    );

    let worker = TxId::with_priority(2, b"worker");
    sp.mon.begin_tx(&worker);
    let reason = SplitReason::SoftCap;
    let change = PlannedChange::Split {
        collection: &collection(),
        target: SplitTarget::Root,
        reason: &reason,
    };
    let attempt = sp.changes.coordinate(change, &worker, intent).await;
    assert!(matches!(attempt.result, Err(TransError::Retry)));
    assert!(matches!(attempt.state, ChangeAttemptResult::RetryCleanly));
    retire_without_record(&sp.mon, &worker).await;
    assert!(
        s.list_nodes(COLL, Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty(),
        "a cancelled Preparing intent cannot create its reserved nodes"
    );
    let (root, _) = s
        .load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();
    assert!(root.as_leaf().is_some());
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

// Failures before the Ready CAS are cleanly cancellable. Once that CAS may
// have landed, every later failure must retain the Ready intent and its
// topology participant for structural recovery.
#[tokio::test]
async fn structural_split_failure_transition_table() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum FailurePoint {
        StructuralGate,
        ReadyPrecondition,
        ReadyLostAck,
        ChildCreate,
        RootRewrite,
        LogDelete,
    }

    for (point, retains_ready) in [
        (FailurePoint::StructuralGate, false),
        (FailurePoint::ReadyPrecondition, false),
        (FailurePoint::ReadyLostAck, true),
        (FailurePoint::ChildCreate, true),
        (FailurePoint::RootRewrite, true),
        (FailurePoint::LogDelete, true),
    ] {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let s = store_with_backend(backend.clone());
        let root = Node::leaf(LeafBody::from_entries(
            [b"a".as_slice(), b"b", b"c", b"d"]
                .iter()
                .map(|key| live(key)),
        ));
        s.create_root(COLL, &root).await.unwrap();
        let bg = Arc::new(Background::new());
        let sp = restructurer(&s, &bg, tiny());

        let root_path = root_path().to_string();
        let nodes_prefix = ObjectPath::nodes_prefix(&collection());
        let structural_prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        backend.set_before({
            let fired = fired.clone();
            let root_path = root_path.clone();
            let nodes_prefix = nodes_prefix.clone();
            let structural_prefix = structural_prefix.clone();
            move |operation| {
                let should_fail = match operation {
                    BackendOp::WriteIf { path, value, .. } => match point {
                        FailurePoint::StructuralGate => path == &root_path,
                        FailurePoint::ReadyPrecondition => {
                            path.starts_with(&structural_prefix)
                                && StructuralIntent::decode(&db_prefix("db"), value).is_ok_and(
                                    |intent| intent.phase == StructuralIntentPhase::Ready,
                                )
                        }
                        FailurePoint::RootRewrite => {
                            path == &root_path
                                && Node::decode(value).is_ok_and(|node| node.as_index().is_some())
                        }
                        FailurePoint::ReadyLostAck
                        | FailurePoint::ChildCreate
                        | FailurePoint::LogDelete => false,
                    },
                    BackendOp::WriteIfNotExists { path, .. } => {
                        point == FailurePoint::ChildCreate && path.starts_with(&nodes_prefix)
                    }
                    BackendOp::DeleteIf { path, .. } => {
                        point == FailurePoint::LogDelete && path.starts_with(&structural_prefix)
                    }
                    _ => false,
                };
                let result =
                    if should_fail && !fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        match point {
                            FailurePoint::ReadyPrecondition | FailurePoint::RootRewrite => {
                                Err(glassdb_backend::BackendError::Precondition)
                            }
                            FailurePoint::StructuralGate
                            | FailurePoint::ChildCreate
                            | FailurePoint::LogDelete => {
                                Err(glassdb_backend::BackendError::other("injected failure"))
                            }
                            FailurePoint::ReadyLostAck => unreachable!(),
                        }
                    } else {
                        Ok(())
                    };
                let future: HookFuture = Box::pin(async move { result });
                future
            }
        });
        backend.set_after({
            let fired = fired.clone();
            let structural_prefix = structural_prefix.clone();
            move |operation, outcome| {
                let should_fail = point == FailurePoint::ReadyLostAck
                    && outcome.is_success()
                    && matches!(
                        operation,
                        BackendOp::WriteIf { path, value, .. }
                            if path.starts_with(&structural_prefix)
                                && StructuralIntent::decode(&db_prefix("db"), value)
                                    .is_ok_and(|intent| intent.phase == StructuralIntentPhase::Ready)
                    );
                let result =
                    if should_fail && !fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        Err(glassdb_backend::BackendError::Unavailable(
                            "injected lost acknowledgement".into(),
                        ))
                    } else {
                        Ok(())
                    };
                let future: HookFuture = Box::pin(async move { result });
                future
            }
        });

        assert!(
            split_path(
                &sp,
                &ObjectPath::TreeRoot {
                    collection: collection(),
                },
                &SplitReason::SoftCap
            )
            .await
            .is_err(),
            "case {point:?}"
        );
        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            "case {point:?} did not reach its failure point"
        );

        let logs = s
            .discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap();
        if retains_ready {
            assert_eq!(logs.len(), 1, "case {point:?}");
            assert_eq!(
                logs[0].1.value().unwrap().phase,
                StructuralIntentPhase::Ready,
                "case {point:?}"
            );
        } else {
            assert!(logs.is_empty(), "case {point:?}");
        }

        let (record, _) = s
            .records
            .load_record(
                &collection(),
                Requirement::after(s.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(
            record.topology_participants().count(),
            usize::from(retains_ready),
            "case {point:?}"
        );
    }
}

#[tokio::test]
async fn startup_structural_recovery_reclaims_an_orphan_after_restart() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let first = store_with_backend(backend.clone());
    first
        .store_node(COLL, "L", &leaf_node(&[b"a", b"b"], None, None), None)
        .await
        .unwrap();
    first
        .store_node(COLL, "R", &leaf_node(&[b"m", b"n"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    first.create_root(COLL, &root).await.unwrap();
    first
        .write_structural_intent("R", &nonroot_intent("L", "R", b"m"))
        .await
        .unwrap();
    drop(first);

    let second = store_with_backend(backend);
    let bg = Arc::new(Background::new());
    let restructurer = restructurer(&second, &bg, tiny());
    restructurer.start();
    for _ in 0..20 {
        if matches!(
            second
                .load_node(
                    COLL,
                    "R",
                    Requirement::after(second.timeline.currentness_barrier())
                )
                .await,
            Err(StorageError::NotFound)
        ) {
            break;
        }
        rt::yield_now().await;
    }

    assert!(matches!(
        second
            .load_node(
                COLL,
                "R",
                Requirement::after(second.timeline.currentness_barrier())
            )
            .await,
        Err(StorageError::NotFound)
    ));
    assert!(
        second
            .load_node(
                COLL,
                "L",
                Requirement::after(second.timeline.currentness_barrier())
            )
            .await
            .is_ok()
    );
    assert!(
        second
            .discover_structural_intents(
                "db",
                Requirement::after(second.timeline.currentness_barrier())
            )
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn structural_recovery_defers_while_the_source_writer_is_live() {
    let s = store();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let id = TxId::with_priority(1, b"live-split");
    sp.mon.begin_tx(&id);

    let mut source = leaf_node(&[b"a", b"b"], None, None);
    source.locks_mut().set_structural_gate(id);
    s.store_node(COLL, "L", &source, None).await.unwrap();
    s.store_node(COLL, "R", &leaf_node(&[b"m", b"n"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    let mut intent = nonroot_intent("L", "R", b"m");
    intent.source_revision = gated_revision(&s, "L").await;
    s.write_structural_intent("R", &intent).await.unwrap();

    assert!(!sp.recover_structural_intents().await.unwrap());
    assert!(
        s.load_node(
            COLL,
            "R",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await
        .is_ok()
    );
    assert_eq!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .len(),
        1
    );

    sp.mon.abort_owned_tx(&id).await.unwrap();
    assert!(sp.recover_structural_intents().await.unwrap());
    assert!(matches!(
        s.load_node(
            COLL,
            "R",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await,
        Err(StorageError::NotFound)
    ));
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

/// Structural recovery must fence an in-flight non-root split against the
/// source as it stands, not against a snapshot it cached before the split took
/// the gate.
///
/// Here `s` (recovery) caches the pre-gate source, a peer sharing the backend
/// then takes the gate and creates the child, and recovery must defer instead
/// of reclaiming the child. A bound allocated before any of that is satisfied
/// by the stale entry, and recovery reclaims `R`.
#[tokio::test]
async fn recovery_reads_a_live_split_freshly_and_keeps_its_child() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(backend.clone()));
    let operations = recorder.log();
    let s = store_with_backend(recorder);
    let peer = store_with_backend(backend);
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let id = TxId::with_priority(1, b"inflight-split");
    sp.mon.begin_tx(&id);

    // Initial tree, written by the peer: a root index over a single leaf L
    // that carries no structural gate.
    peer.store_node(COLL, "L", &leaf_node(&[b"a", b"b"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    peer.create_root(COLL, &root).await.unwrap();

    // Recovery reads L first, caching the pre-gate snapshot (no gate). A weak
    // freshness bound would later be satisfied by exactly this stale entry.
    s.load_node(
        COLL,
        "L",
        Requirement::after(s.timeline.currentness_barrier()),
    )
    .await
    .unwrap();

    // The in-flight split (peer, sharing the backend): take the source gate
    // and create the sibling. `s`'s cache is unaware of both writes.
    let (mut gated, observation) = peer
        .load_node(
            COLL,
            "L",
            Requirement::after(peer.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    gated.locks_mut().set_structural_gate(id);
    assert!(
        peer.store_node(COLL, "L", &gated, Some(&observation))
            .await
            .unwrap()
    );
    peer.store_node(COLL, "R", &leaf_node(&[b"m", b"n"], None, None), None)
        .await
        .unwrap();

    // The intent is written after the gate and records the gated revision, so
    // recovery can tell that the split's publish CAS can still land.
    let mut intent = nonroot_intent("L", "R", b"m");
    intent.source_revision = gated_revision(&peer, "L").await;
    s.write_structural_intent("R", &intent).await.unwrap();

    operations.lock().unwrap().clear();
    assert!(
        !sp.recover_structural_intents().await.unwrap(),
        "recovery must defer to the live split rather than reclaim its child"
    );
    let recorded = std::mem::take(&mut *operations.lock().unwrap());
    let intent_prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
    assert!(
        recorded.iter().all(|op| {
            !op.path.starts_with(&intent_prefix) || !matches!(op.op, "read" | "read_if_modified")
        }),
        "a cached Ready body needs no currentness read"
    );
    assert!(
        recorded
            .iter()
            .any(|op| op.path == node_path("L").to_string() && op.op == "read_if_modified"),
        "Ready classification must still check the source after discovery"
    );
    assert!(
        s.load_node(
            COLL,
            "R",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await
        .is_ok(),
        "the live split's child must survive recovery"
    );
    assert_eq!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .len(),
        1,
        "the in-flight split's intent is left for a later sweep"
    );
}

// Stage a non-root split in durable order, leaving its publication to the test.
async fn stage_recovery_split(
    s: &TestStore,
    participant: &TxId,
    worker: &TxId,
    sibling: &str,
) -> (Node, LeafObservation) {
    let mut intent = nonroot_intent("L", sibling, b"");
    intent.participant_id = *participant;
    intent.phase = StructuralIntentPhase::Preparing;
    intent.source_revision.clear();
    let prepared = s.write_structural_intent(sibling, &intent).await.unwrap();
    let (mut source, observed) = s.load_node(COLL, "L", Requirement::ANY).await.unwrap();
    source.locks_mut().set_structural_gate(*worker);
    assert!(
        s.store_node(COLL, "L", &source, Some(&observed))
            .await
            .unwrap()
    );
    let (mut source, gated) = s.load_node(COLL, "L", Requirement::ANY).await.unwrap();
    let (right, split_key) = source.split(test_node_id(sibling)).unwrap();
    source.locks_mut().remove_structural_gate(worker);
    intent.source_revision = gated.revision().unwrap().serialize().to_string();
    if let StructuralChange::Split { split_key: key, .. } = &mut intent.change {
        *key = split_key;
    }
    intent.phase = StructuralIntentPhase::Ready;
    assert!(
        s.intent_store
            .update(&prepared, &intent)
            .await
            .unwrap()
            .is_some()
    );
    s.store_node(COLL, sibling, &right, None).await.unwrap();
    (source, gated)
}

async fn check_recovery_batch_reuses_source_reads(explicit: bool) {
    let memory = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(memory.clone()));
    let operations = recorder.log();
    let s = store_with_backend(recorder);
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"a", b"b", b"m", b"n"], None, None),
        None,
    )
    .await
    .unwrap();
    s.create_root(
        COLL,
        &Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))])),
    )
    .await
    .unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let participant = TxId::with_priority(1, b"batch-participant");
    let joining = sp.changes.topology.open(&participant).unwrap();
    sp.changes
        .topology
        .begin(&collection(), None, &joining)
        .await
        .unwrap();
    sp.changes
        .topology
        .join(&collection(), &[&joining])
        .await
        .unwrap();
    joining.complete();

    // Two failed attempts leave different Ready intents for the same source.
    // Releasing each gate prevents its recorded publication CAS from landing.
    for sibling in ["R", "U"] {
        let worker = TxId::with_priority(1, sibling.as_bytes());
        stage_recovery_split(&s, &participant, &worker, sibling).await;
        let (mut source, observed) = s.load_node(COLL, "L", Requirement::ANY).await.unwrap();
        source.locks_mut().remove_structural_gate(&worker);
        assert!(
            s.store_node(COLL, "L", &source, Some(&observed))
                .await
                .unwrap()
        );
    }
    sp.mon.abort_owned_tx(&participant).await.unwrap();
    operations.lock().unwrap().clear();
    if explicit {
        sp.settle_topology_participant(&collection(), &participant)
            .await
            .unwrap();
    } else {
        assert!(sp.recover_structural_intents().await.unwrap());
    }
    let recorded = std::mem::take(&mut *operations.lock().unwrap());
    let intent_prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
    assert!(
        recorded.iter().all(|op| {
            !op.path.starts_with(&intent_prefix) || !matches!(op.op, "read" | "read_if_modified")
        }),
        "advancing discovery bounds must not recheck present cached intent bodies"
    );
    for path in [node_path("L"), root_path()] {
        assert_eq!(
            recorded
                .iter()
                .filter(|op| {
                    op.path == path.to_string() && matches!(op.op, "read" | "read_if_modified")
                })
                .count(),
            1,
            "one discovery batch needs only one currentness check of {path}"
        );
    }
    let verifier = store_with_backend(memory);
    for sibling in ["R", "U"] {
        assert!(matches!(
            verifier.load_node(COLL, sibling, Requirement::ANY).await,
            Err(StorageError::NotFound)
        ));
    }
    let (source, _) = verifier
        .load_node(COLL, "L", Requirement::ANY)
        .await
        .unwrap();
    let keys: Vec<_> = source
        .as_leaf()
        .unwrap()
        .entries()
        .map(|entry| entry.key.clone())
        .collect();
    assert_eq!(keys, [b"a", b"b", b"m", b"n"]);
    assert!(
        verifier
            .discover_structural_intents("db", Requirement::ANY)
            .await
            .unwrap()
            .is_empty()
    );
    let (record, _) = verifier
        .records
        .load_record(&collection(), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
}

#[tokio::test]
async fn recovery_sweep_reuses_source_reads_across_a_discovered_batch() {
    check_recovery_batch_reuses_source_reads(false).await;
}

#[tokio::test]
async fn participant_settlement_reuses_source_reads_across_a_discovered_batch() {
    check_recovery_batch_reuses_source_reads(true).await;
}

// A collection drop settles a topology participant in the future of its
// caller, which can cancel it at any point.
#[tokio::test(start_paused = true)]
async fn a_cancelled_settlement_leaves_no_structural_gate() {
    let memory = Arc::new(MemoryBackend::new());
    // Selects the write that publishes the parent and releases its gate.
    let root = root_path().to_string();
    let (backend, gate) = OpGate::wrap(memory.clone(), move |op| {
        matches!(op, BackendOp::WriteIf { path, .. } if *path == root)
            && gated_holder(op, &root).is_none()
    });
    let s = store_with_backend(backend);
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"a", b"b", b"m", b"n"], None, None),
        None,
    )
    .await
    .unwrap();
    s.create_root(
        COLL,
        &Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))])),
    )
    .await
    .unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let participant = TxId::with_priority(1, b"cancelled-settlement");
    let joining = sp.changes.topology.open(&participant).unwrap();
    sp.changes
        .topology
        .begin(&collection(), None, &joining)
        .await
        .unwrap();
    sp.changes
        .topology
        .join(&collection(), &[&joining])
        .await
        .unwrap();
    joining.complete();
    // The split landed, so the settlement must add the sibling to the parent.
    let worker = TxId::with_priority(1, b"split-worker");
    let (published, expected) = stage_recovery_split(&s, &participant, &worker, "R").await;
    assert!(
        s.store_node(COLL, "L", &published, Some(&expected))
            .await
            .unwrap()
    );
    sp.mon.abort_owned_tx(&participant).await.unwrap();

    gate.arm();
    let settling = {
        let sp = sp.clone();
        tokio::spawn(async move {
            sp.settle_topology_participant(&collection(), &participant)
                .await
        })
    };
    gate.wait_until_entered().await;
    settling.abort();
    assert!(settling.await.unwrap_err().is_cancelled());
    gate.release();
    // The removal of the participant is the last step of the settlement.
    let verifier = store_with_backend(memory);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let now = Requirement::after(verifier.timeline.currentness_barrier());
            let (record, _) = verifier
                .records
                .load_record(&collection(), now)
                .await
                .unwrap();
            if record.topology_participants().count() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a cancelled settlement must continue");

    let (root, _) = verifier.load_root(COLL, Requirement::ANY).await.unwrap();
    assert!(
        root.locks().structural_gate().holders().is_empty(),
        "a cancelled settlement must not leave its gate on the parent"
    );
    assert_eq!(
        root.as_index().unwrap().child_for(b"m"),
        Some(test_node_id("R"))
    );

    bg.shutdown().await;
    assert!(
        sp.settle_topology_participant(&collection(), &participant)
            .await
            .is_err(),
        "a settlement cannot start after shutdown"
    );
}

#[tokio::test]
async fn shutdown_stops_a_settlement_between_two_intents() {
    let memory = Arc::new(MemoryBackend::new());
    let prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
    let (backend, gate) = OpGate::wrap(
        memory.clone(),
        move |op| matches!(op, BackendOp::DeleteIf { path, .. } if path.starts_with(&prefix)),
    );
    let s = store_with_backend(backend);
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"a", b"b", b"m", b"n"], None, None),
        None,
    )
    .await
    .unwrap();
    s.create_root(
        COLL,
        &Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))])),
    )
    .await
    .unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let participant = TxId::with_priority(1, b"stopped-settlement");
    let joining = sp.changes.topology.open(&participant).unwrap();
    sp.changes
        .topology
        .begin(&collection(), None, &joining)
        .await
        .unwrap();
    sp.changes
        .topology
        .join(&collection(), &[&joining])
        .await
        .unwrap();
    joining.complete();
    for sibling in ["R", "U"] {
        let worker = TxId::with_priority(1, sibling.as_bytes());
        stage_recovery_split(&s, &participant, &worker, sibling).await;
        let (mut source, observed) = s.load_node(COLL, "L", Requirement::ANY).await.unwrap();
        source.locks_mut().remove_structural_gate(&worker);
        assert!(
            s.store_node(COLL, "L", &source, Some(&observed))
                .await
                .unwrap()
        );
    }
    sp.mon.abort_owned_tx(&participant).await.unwrap();

    // The settlement is at the end of its first intent when shutdown starts.
    let stop = stop_signal(&bg);
    gate.arm();
    let settling = {
        let sp = sp.clone();
        tokio::spawn(async move {
            sp.settle_topology_participant(&collection(), &participant)
                .await
        })
    };
    gate.wait_until_entered().await;
    let shutdown = {
        let bg = bg.clone();
        tokio::spawn(async move { bg.shutdown().await })
    };
    stop.raised().await;
    gate.release();
    shutdown.await.unwrap();
    assert!(settling.await.unwrap().is_err());

    let peer = store_with_backend(memory);
    let intents = peer
        .discover_structural_intents("db", Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(intents.len(), 1, "shutdown must wait for one intent only");
    // Another database instance finishes the rest.
    let bg = Arc::new(Background::new());
    restructurer(&peer, &bg, tiny())
        .settle_topology_participant(&collection(), &participant)
        .await
        .unwrap();
    let (record, _) = peer
        .records
        .load_record(&collection(), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(record.topology_participants().count(), 0);
}

#[tokio::test]
async fn later_participant_discovery_checks_sources_after_its_own_ready_intents() {
    for explicit in [false, true] {
        let memory = Arc::new(MemoryBackend::new());
        let prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
        let (backend, gate) = OpGate::wrap(
            memory.clone(),
            move |op| matches!(op, BackendOp::DeleteIf { path, .. } if path.starts_with(&prefix)),
        );
        let recorder = Arc::new(RecordingBackend::new(backend));
        let operations = recorder.log();
        let s = store_with_backend(recorder);
        let peer = store_with_backend(memory.clone());
        s.store_node(
            COLL,
            "L",
            &leaf_node(&[b"a", b"b", b"m", b"n"], None, None),
            None,
        )
        .await
        .unwrap();
        s.create_root(
            COLL,
            &Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))])),
        )
        .await
        .unwrap();
        let bg = Arc::new(Background::new());
        let sp = restructurer(&s, &bg, tiny());
        let participant = TxId::with_priority(1, b"later-discovery-participant");
        let joining = sp.changes.topology.open(&participant).unwrap();
        sp.changes
            .topology
            .begin(&collection(), None, &joining)
            .await
            .unwrap();
        sp.changes
            .topology
            .join(&collection(), &[&joining])
            .await
            .unwrap();
        joining.complete();
        let first_worker = TxId::with_priority(1, b"first-worker");
        stage_recovery_split(&s, &participant, &first_worker, "R").await;
        let (mut source, observed) = s.load_node(COLL, "L", Requirement::ANY).await.unwrap();
        source.locks_mut().remove_structural_gate(&first_worker);
        assert!(
            s.store_node(COLL, "L", &source, Some(&observed))
                .await
                .unwrap()
        );
        sp.mon.abort_owned_tx(&participant).await.unwrap();

        operations.lock().unwrap().clear();
        gate.arm();
        let recovering = {
            let sp = sp.clone();
            tokio::spawn(async move {
                if explicit {
                    sp.settle_topology_participant(&collection(), &participant)
                        .await
                        .unwrap();
                } else {
                    assert!(sp.recover_structural_intents().await.unwrap());
                }
            })
        };
        gate.wait_until_entered().await;
        // Recovery has checked the unsplit source for the first batch. A peer
        // can create more recovery work under this participant with a final status, just
        // as recursive parent recovery can. Its new sibling is now reachable.
        let later_worker = TxId::with_priority(1, b"later-worker");
        let (published, expected) =
            stage_recovery_split(&peer, &participant, &later_worker, "U").await;
        assert!(
            peer.store_node(COLL, "L", &published, Some(&expected))
                .await
                .unwrap()
        );
        gate.release();
        recovering.await.unwrap();

        let prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
        let body_reads: Vec<_> = operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| {
                op.path.starts_with(&prefix) && matches!(op.op, "read" | "read_if_modified")
            })
            .map(|op| op.op)
            .collect();
        assert_eq!(
            body_reads,
            ["read"],
            "rediscovery reads only the new intent body missing from this cache"
        );
        let verifier = store_with_backend(memory);
        let router = TreeRouter::new(verifier.nodes.clone(), std::num::NonZeroUsize::MIN);
        for key in [b"a".as_slice(), b"b", b"m", b"n"] {
            let leaf = router
                .route_key(&collection(), key, Requirement::ANY)
                .await
                .unwrap();
            assert!(leaf.node().unwrap().as_leaf().unwrap().exists(key));
        }
        assert!(
            verifier
                .load_node(COLL, "U", Requirement::ANY)
                .await
                .is_ok()
        );
        assert!(
            verifier
                .discover_structural_intents("db", Requirement::ANY)
                .await
                .unwrap()
                .is_empty()
        );
        let (record, _) = verifier
            .records
            .load_record(&collection(), Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(record.topology_participants().count(), 0);
    }
}

/// An intent must be fenced against the revision its own worker recorded, not
/// against whatever holds the source gate now. A later split gating the same
/// source cannot keep an abandoned intent's orphan alive, because the abandoned
/// worker's publish CAS died the moment the source moved past that revision.
#[tokio::test]
async fn recovery_reclaims_an_orphan_whose_source_a_later_split_now_gates() {
    let s = store();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let abandoned = TxId::with_priority(1, b"abandoned-split");
    let newcomer = TxId::with_priority(2, b"later-split");
    sp.mon.begin_tx(&newcomer);

    let mut source = leaf_node(&[b"a", b"b"], None, None);
    source.locks_mut().set_structural_gate(abandoned);
    s.store_node(COLL, "L", &source, None).await.unwrap();
    let mut intent = nonroot_intent("L", "R", b"m");
    intent.source_revision = gated_revision(&s, "L").await;

    // The abandoned worker loses the source to a later split of the same node.
    let (mut source, observation) = s
        .load_node(
            COLL,
            "L",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    source.locks_mut().remove_structural_gate(&abandoned);
    source.locks_mut().set_structural_gate(newcomer);
    assert!(
        s.store_node(COLL, "L", &source, Some(&observation))
            .await
            .unwrap()
    );

    s.store_node(COLL, "R", &leaf_node(&[b"m", b"n"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    s.write_structural_intent("R", &intent).await.unwrap();

    assert!(
        sp.recover_structural_intents().await.unwrap(),
        "a later split's gate must not shield an abandoned intent from recovery"
    );
    assert!(matches!(
        s.load_node(
            COLL,
            "R",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await,
        Err(StorageError::NotFound)
    ));
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

// A backup marks each listed node, so it can change an orphan between the
// load and the delete of the recovery. The recovery deletes the new state.
#[tokio::test]
async fn recovery_reclaims_an_orphan_that_changes_before_its_delete() {
    let memory = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let s = store_with_backend(hooks.clone());
    let peer = store_with_backend(memory);
    let abandoned = TxId::with_priority(1, b"abandoned-split");
    let newcomer = TxId::with_priority(2, b"later-split");
    let instant = TxId::with_priority(3, b"backup-instant");
    let copy = TxId::with_priority(4, b"backup-copy");
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    sp.mon.begin_tx(&newcomer);

    let mut source = leaf_node(&[b"a", b"b"], None, None);
    source.locks_mut().set_structural_gate(abandoned);
    s.store_node(COLL, "L", &source, None).await.unwrap();
    let mut intent = nonroot_intent("L", "R", b"m");
    intent.source_revision = gated_revision(&s, "L").await;
    // A later split takes the source, so the fence passes.
    let (mut source, observation) = s
        .load_node(
            COLL,
            "L",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    source.locks_mut().remove_structural_gate(&abandoned);
    source.locks_mut().set_structural_gate(newcomer);
    assert!(
        s.store_node(COLL, "L", &source, Some(&observation))
            .await
            .unwrap()
    );
    s.store_node(COLL, "R", &leaf_node(&[b"m", b"n"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();
    s.write_structural_intent("R", &intent).await.unwrap();

    let frozen = Arc::new(AtomicBool::new(false));
    hooks.set_before({
        let peer = peer.clone();
        let frozen = frozen.clone();
        let orphan = node_path("R").to_string();
        move |op| {
            let freeze_first = matches!(op, BackendOp::DeleteIf { path, .. } if *path == orphan)
                && !frozen.swap(true, Ordering::SeqCst);
            let peer = peer.clone();
            Box::pin(async move {
                if freeze_first {
                    let (mut node, observed) =
                        peer.load_node(COLL, "R", Requirement::ANY).await.unwrap();
                    assert!(node.locks_mut().marks_mut().install(
                        glassdb_storage::InstantMark::new(glassdb_storage::MarkIds {
                            kind: glassdb_storage::MarkKind::Backup,
                            instant,
                            copy,
                        })
                    ));
                    assert!(
                        peer.store_node(COLL, "R", &node, Some(&observed))
                            .await
                            .unwrap()
                    );
                }
                Ok(())
            })
        }
    });

    assert!(sp.recover_structural_intents().await.unwrap());

    assert!(
        frozen.load(Ordering::SeqCst),
        "the mark ran before the delete"
    );
    assert!(matches!(
        s.load_node(
            COLL,
            "R",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await,
        Err(StorageError::NotFound)
    ));
}

/// Regression: recovery must classify a Ready intent under a currentness
/// barrier it allocates after observing that intent, not under the watermark
/// the observation carries.
///
/// A cache entry's watermark is allocated *before* the backend read that fills
/// it, so an entry read concurrently with a split can carry a watermark newer
/// than the intent's while holding source state from before the split gated it.
/// Recovery once classified at the intent's own watermark, accepted exactly
/// such an entry, read a revision the worker never published from, judged the
/// live root split unapplied, and deleted both children - which the
/// restructurer then published a root index over, leaving the tree pointing at
/// absent nodes.
///
/// The peer owns the live split and follows the worker's durable order:
/// Preparing intent, gate, Ready intent carrying the gated revision, children.
/// It takes the gate only once the paused sweep has allocated the watermark of
/// the read that discovers the intent, and `s` has cached the ungated root at a
/// newer one.
#[tokio::test]
async fn recovery_defers_to_a_live_root_split_over_a_newer_stale_source() {
    let intents_prefix = ObjectPath::structural_intents_prefix(&db_prefix("db"));
    let (backend, gate) = OpGate::wrap(
        Arc::new(MemoryBackend::new()),
        move |op| matches!(op, BackendOp::Read { path } if path.starts_with(&intents_prefix)),
    );
    let backend: Arc<dyn Backend> = backend;
    let s = store_with_backend(backend.clone());
    // The live restructurer models a separately opened database, so it owns a
    // distinct cache and timeline over the shared backend.
    let peer = store_with_backend(backend);
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let worker = TxId::with_priority(1, b"inflight-root-split");
    let participant = TxId::with_priority(1, b"root-split-participant");
    sp.mon.begin_tx(&worker);
    sp.mon.begin_tx(&participant);

    peer.create_root(COLL, &leaf_node(&[b"a", b"b", b"m", b"n"], None, None))
        .await
        .unwrap();
    let mut intent = StructuralIntent {
        collection: collection(),
        source_node_id: None,
        source_revision: String::new(),
        change: StructuralChange::Split {
            created_node_ids: vec![test_node_id("L"), test_node_id("R")],
            split_key: b"m".to_vec(),
        },
        participant_id: participant,
        phase: StructuralIntentPhase::Preparing,
    };
    let prepared = peer.write_structural_intent("R", &intent).await.unwrap();

    gate.arm();
    let recovering = {
        let sp = sp.clone();
        tokio::spawn(async move { sp.recover_structural_intents().await.unwrap() })
    };
    // The sweep is paused inside the read that discovers the intent, so that
    // read's watermark is already allocated while the root is still ungated.
    gate.wait_until_entered().await;
    s.load_root(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap();

    let (mut root, observation) = peer
        .load_root(
            COLL,
            Requirement::after(peer.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    root.locks_mut().set_structural_gate(worker);
    assert!(peer.store_root(COLL, &root, &observation).await.unwrap());
    let (_, gated) = peer
        .load_root_node(
            COLL,
            Requirement::after(peer.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
        .unwrap();
    intent.source_revision = gated.revision().unwrap().serialize().to_string();
    intent.phase = StructuralIntentPhase::Ready;
    assert!(
        peer.intent_store
            .update(&prepared, &intent)
            .await
            .unwrap()
            .is_some()
    );
    peer.store_node(
        COLL,
        "L",
        &leaf_node(&[b"a", b"b"], Some(b"m"), Some("R")),
        None,
    )
    .await
    .unwrap();
    peer.store_node(COLL, "R", &leaf_node(&[b"m", b"n"], None, None), None)
        .await
        .unwrap();
    gate.release();

    assert!(
        !recovering.await.unwrap(),
        "recovery must defer to the live root split rather than reclaim its children"
    );
    for name in ["L", "R"] {
        assert!(
            s.load_node(
                COLL,
                name,
                Requirement::after(s.timeline.currentness_barrier())
            )
            .await
            .is_ok(),
            "the live root split's child {name} must survive recovery"
        );
    }
    assert_eq!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .len(),
        1,
        "the in-flight split's intent is left for a later sweep"
    );
}

#[tokio::test]
async fn recovery_rolls_forward_a_landed_nonroot_split() {
    let s = store();
    s.store_node(
        COLL,
        "P0",
        &leaf_node(&[b"a", b"b"], Some(b"m"), Some("L")),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"m", b"n"], Some(b"t"), Some("R")),
        None,
    )
    .await
    .unwrap();
    s.store_node(COLL, "R", &leaf_node(&[b"t", b"u"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("P0")),
        (b"m".to_vec(), test_node_id("L")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());

    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(test_node_id("L")),
        source_revision: superseded_source_revision(),
        change: StructuralChange::Split {
            created_node_ids: vec![test_node_id("R")],
            split_key: b"t".to_vec(),
        },
        participant_id: tx_id(b"structural-participant"),
        phase: StructuralIntentPhase::Ready,
    };
    s.write_structural_intent("R", &intent).await.unwrap();

    assert!(sp.recover_structural_intents().await.unwrap());

    let (root_node, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        !root_node.over_soft_cap(&tiny()),
        "recovery completes the parent split requested by publication"
    );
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
        3,
        "the recovered separator keeps every leaf reachable after the parent split"
    );
    for key in [b"a".as_slice(), b"m", b"t"] {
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
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

// A recovery pass reconciles the parent of a landed split under a worker that
// gates the parent. If shutdown cancelled the pass, the worker record would
// stay pending, and the parent would keep its gate.
#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_a_started_recovery_worker() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let s = store_with_backend(hook.clone());
    s.store_node(COLL, "P0", &leaf_node(&[b"a"], Some(b"m"), Some("L")), None)
        .await
        .unwrap();
    s.store_node(COLL, "L", &leaf_node(&[b"m"], Some(b"t"), Some("R")), None)
        .await
        .unwrap();
    s.store_node(COLL, "R", &leaf_node(&[b"t"], None, None), None)
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("P0")),
        (b"m".to_vec(), test_node_id("L")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(test_node_id("L")),
        source_revision: superseded_source_revision(),
        change: StructuralChange::Split {
            created_node_ids: vec![test_node_id("R")],
            split_key: b"t".to_vec(),
        },
        participant_id: tx_id(b"structural-participant"),
        phase: StructuralIntentPhase::Ready,
    };
    s.write_structural_intent("R", &intent).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, NodeSizePolicy::default());
    // The first gate CAS of the root stalls until the test releases it.
    let worker = Arc::new(std::sync::Mutex::new(None));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    hook.set_before({
        let path = root_path().to_string();
        let (worker, started, release) = (worker.clone(), started.clone(), release.clone());
        move |op| {
            let stall = gated_holder(op, &path).filter(|id| {
                let mut known = worker.lock().unwrap();
                let first = known.is_none();
                if first {
                    *known = Some(*id);
                }
                first
            });
            let (started, release) = (started.clone(), release.clone());
            Box::pin(async move {
                if stall.is_some() {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });
    sp.start();
    started.notified().await;

    let shutdown = tokio::spawn({
        let bg = bg.clone();
        async move { bg.shutdown().await }
    });
    rt::sleep(Duration::from_secs(1)).await;
    assert!(!shutdown.is_finished(), "shutdown waits for the worker");
    release.notify_one();
    shutdown.await.unwrap();

    hook.clear_before();
    let worker = worker.lock().unwrap().unwrap();
    assert_eq!(stored_status(&s, &worker).await, TxCommitStatus::Committed);
    let (root, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert!(root.locks().structural_gate().holders().is_empty());
}

// L split at "t" into R. Later R merged into R2, and the parent names R2 for
// "t". R is no longer reachable, but the drain proves that the split linked it.
#[tokio::test]
async fn recovery_keeps_a_landed_sibling_that_a_merge_drained() {
    let s = store();
    s.store_node(COLL, "L", &leaf_node(&[b"a"], Some(b"t"), Some("R")), None)
        .await
        .unwrap();
    let mut drained = leaf_node(&[], Some(b"x"), None).with_low_key(b"t".to_vec());
    drained.drain(test_node_id("R2"));
    s.store_node(COLL, "R", &drained, None).await.unwrap();
    s.store_node(
        COLL,
        "R2",
        &leaf_node(&[b"t", b"x"], None, None).with_low_key(b"t".to_vec()),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("L")),
        (b"t".to_vec(), test_node_id("R2")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    s.write_structural_intent("R", &nonroot_intent("L", "R", b"t"))
        .await
        .unwrap();

    assert!(sp.recover_structural_intents().await.unwrap());

    let fresh = Requirement::after(s.timeline.currentness_barrier());
    let (kept, _) = s.load_node(COLL, "R", fresh).await.unwrap();
    assert!(kept.is_drained(), "recovery never deletes a drained node");
    assert!(
        s.discover_structural_intents("db", fresh)
            .await
            .unwrap()
            .is_empty()
    );
}

// L split at "t" into R. Right after recovery first reads the root, a merge
// drains R into R2 and reconciles the parent, and another task of the
// recovering instance reads the drained R. A check that read R before the
// descent saw R live, and the descent then does not reach R. A read of R after
// the descent shows the drain, which proves that the split linked R.
#[tokio::test]
async fn recovery_keeps_a_landed_sibling_that_a_merge_drains_during_the_check() {
    let memory = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let local = store_with_backend(hooks.clone());
    let peer = store_with_backend(memory);
    peer.store_node(COLL, "L", &leaf_node(&[b"a"], Some(b"t"), Some("R")), None)
        .await
        .unwrap();
    peer.store_node(
        COLL,
        "R",
        &leaf_node(&[b"t"], Some(b"x"), Some("R2")).with_low_key(b"t".to_vec()),
        None,
    )
    .await
    .unwrap();
    peer.store_node(
        COLL,
        "R2",
        &leaf_node(&[b"x"], None, None).with_low_key(b"x".to_vec()),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("L")),
        (b"x".to_vec(), test_node_id("R2")),
    ]));
    peer.create_root(COLL, &root).await.unwrap();
    peer.write_structural_intent("R", &nonroot_intent("L", "R", b"t"))
        .await
        .unwrap();

    let merged = Arc::new(AtomicBool::new(false));
    hooks.set_after({
        let local = local.clone();
        let peer = peer.clone();
        let merged = merged.clone();
        let path = root_path().to_string();
        move |op, outcome| {
            let merge = outcome.is_success()
                && matches!(
                    op,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                )
                && op.path() == path
                && !merged.swap(true, Ordering::SeqCst);
            let local = local.clone();
            let peer = peer.clone();
            Box::pin(async move {
                if merge {
                    let (_, target) = peer.load_node(COLL, "R2", Requirement::ANY).await.unwrap();
                    let absorbed = leaf_node(&[b"t", b"x"], None, None).with_low_key(b"t".to_vec());
                    assert!(
                        peer.store_node(COLL, "R2", &absorbed, Some(&target))
                            .await
                            .unwrap()
                    );
                    let (_, source) = peer.load_node(COLL, "R", Requirement::ANY).await.unwrap();
                    let mut drained = leaf_node(&[], Some(b"x"), None).with_low_key(b"t".to_vec());
                    drained.drain(test_node_id("R2"));
                    assert!(
                        peer.store_node(COLL, "R", &drained, Some(&source))
                            .await
                            .unwrap()
                    );
                    // The parent reconciliation of the merge names R2 for "t".
                    let (_, parent) = peer.load_root(COLL, Requirement::ANY).await.unwrap();
                    let reconciled = Node::index(IndexNode::from_children([
                        (Vec::new(), test_node_id("L")),
                        (b"t".to_vec(), test_node_id("R2")),
                    ]));
                    assert!(peer.store_root(COLL, &reconciled, &parent).await.unwrap());
                    // Another task of the recovering instance reads the
                    // drained R, so its cache holds the drained state.
                    let fresh = Requirement::after(local.timeline.currentness_barrier());
                    let (seen, _) = local.load_node(COLL, "R", fresh).await.unwrap();
                    assert!(seen.is_drained());
                }
                Ok(())
            })
        }
    });
    let bg = Arc::new(Background::new());
    let sp = restructurer(&local, &bg, tiny());

    assert!(sp.recover_structural_intents().await.unwrap());

    assert!(
        merged.load(Ordering::SeqCst),
        "the merge ran during recovery"
    );
    let fresh = Requirement::after(local.timeline.currentness_barrier());
    let (kept, _) = local.load_node(COLL, "R", fresh).await.unwrap();
    assert!(kept.is_drained(), "recovery never deletes a drained node");
}

// L split at "t" into R. Later L merged into R, and R split at "n" into S. R
// no longer covers "t", but only a linked node can lose its test key.
#[tokio::test]
async fn recovery_keeps_a_landed_sibling_that_moved_its_test_key_right() {
    let s = store();
    let mut drained = leaf_node(&[], Some(b"t"), None);
    drained.drain(test_node_id("R"));
    s.store_node(COLL, "L", &drained, None).await.unwrap();
    s.store_node(
        COLL,
        "R",
        &leaf_node(&[b"a", b"m"], Some(b"n"), Some("S")),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        COLL,
        "S",
        &leaf_node(&[b"t", b"x"], None, None).with_low_key(b"n".to_vec()),
        None,
    )
    .await
    .unwrap();
    let root = Node::index(IndexNode::from_children([
        (Vec::new(), test_node_id("R")),
        (b"n".to_vec(), test_node_id("S")),
    ]));
    s.create_root(COLL, &root).await.unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    s.write_structural_intent("R", &nonroot_intent("L", "R", b"t"))
        .await
        .unwrap();

    assert!(sp.recover_structural_intents().await.unwrap());

    let router = TreeRouter::new(s.nodes.clone(), std::num::NonZeroUsize::MIN);
    for key in [b"a".as_slice(), b"m", b"t", b"x"] {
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
    assert!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .is_empty()
    );
}

/// Returns the revision a worker holding the structural gate of node `name`
/// would record in its Ready intent.
async fn gated_revision(store: &TestStore, name: &str) -> String {
    let (_, observed) = store
        .load_node(
            COLL,
            name,
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    observed.revision().unwrap().serialize().to_string()
}

/// Pauses the first backend operation a test selects, so the test can
/// interleave concurrent work at exactly that point.
pub(super) struct OpGate {
    armed: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl OpGate {
    pub(super) fn wrap(
        inner: Arc<dyn Backend>,
        selects: impl Fn(&BackendOp<'_>) -> bool + Send + Sync + 'static,
    ) -> (Arc<HookBackend>, Arc<Self>) {
        let gate = Arc::new(Self {
            armed: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let gate = gate.clone();
            move |op| {
                let wait =
                    selects(op) && gate.armed.swap(false, std::sync::atomic::Ordering::SeqCst);
                let gate = gate.clone();
                let future: HookFuture = Box::pin(async move {
                    if wait {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                    Ok(())
                });
                future
            }
        });
        (backend, gate)
    }

    pub(super) fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) async fn wait_until_entered(&self) {
        self.entered.notified().await;
    }

    pub(super) fn release(&self) {
        self.release.notify_one();
    }
}

#[tokio::test]
async fn recovery_fences_an_aborted_writer_before_reclaiming_its_sibling() {
    let source_path = node_path("L").to_string();
    let (backend, gate) = OpGate::wrap(
        Arc::new(MemoryBackend::new()),
        move |op| matches!(op, BackendOp::WriteIf { path, .. } if path == &source_path),
    );
    let backend: Arc<dyn Backend> = backend;
    let s = store_with_backend(backend.clone());
    // This writer models a separately opened database, so it owns a
    // distinct database-local path coordinator over the shared backend.
    let peer = store_with_backend(backend);
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let id = TxId::with_priority(1, b"racing-split");

    let mut original = leaf_node(&[b"a", b"b", b"m", b"n"], None, None);
    original.locks_mut().set_structural_gate(id);
    s.store_node(COLL, "L", &original, None).await.unwrap();
    let (mut shrunk, source_observation) = s
        .load_node(
            COLL,
            "L",
            Requirement::after(s.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let (right, split_key) = shrunk.split(test_node_id("R")).unwrap();
    shrunk.locks_mut().remove_structural_gate(&id);
    s.store_node(COLL, "R", &right, None).await.unwrap();
    let root = Node::index(IndexNode::from_children([(Vec::new(), test_node_id("L"))]));
    s.create_root(COLL, &root).await.unwrap();

    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(test_node_id("L")),
        source_revision: source_observation
            .revision()
            .unwrap()
            .serialize()
            .to_string(),
        change: StructuralChange::Split {
            created_node_ids: vec![test_node_id("R")],
            split_key,
        },
        participant_id: tx_id(b"structural-participant"),
        phase: StructuralIntentPhase::Ready,
    };
    s.write_structural_intent("R", &intent).await.unwrap();
    sp.mon.begin_tx(&id);
    assert_eq!(
        sp.mon.preempt_tx(&id).await.unwrap(),
        TxFinalStatus::Aborted
    );

    gate.arm();
    let recovering = {
        let sp = sp.clone();
        tokio::spawn(async move { sp.recover_structural_intents().await.unwrap() })
    };
    gate.wait_until_entered().await;

    assert!(
        peer.store_node(COLL, "L", &shrunk, Some(&source_observation))
            .await
            .unwrap()
    );
    gate.release();
    assert!(recovering.await.unwrap());

    assert!(
        s.load_node(
            COLL,
            "R",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await
        .is_ok()
    );
    let (root_node, _) = s
        .load_root_node(COLL, Requirement::after(s.timeline.currentness_barrier()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        root_node.as_index().unwrap().child_for(b"m"),
        Some(test_node_id("R"))
    );
}

async fn recovery_that_needs_a_parent_split(
    participant: &TxId,
) -> (TestStore, Arc<Background>, Restructurer, StructuralIntent) {
    let s = store();
    s.store_node(
        COLL,
        "P0",
        &leaf_node(&[b"a", b"b"], Some(b"m"), Some("L")),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        COLL,
        "L",
        &leaf_node(&[b"m", b"n"], Some(b"t"), Some("R")),
        None,
    )
    .await
    .unwrap();
    s.store_node(
        COLL,
        "R",
        &leaf_node(&[b"t", b"u"], Some(b"x"), Some("S")),
        None,
    )
    .await
    .unwrap();
    s.store_node(COLL, "S", &leaf_node(&[b"x", b"y"], None, None), None)
        .await
        .unwrap();
    s.create_root(
        COLL,
        &Node::index(IndexNode::from_children([
            (Vec::new(), test_node_id("P0")),
            (b"m".to_vec(), test_node_id("L")),
            (b"x".to_vec(), test_node_id("S")),
        ])),
    )
    .await
    .unwrap();
    let bg = Arc::new(Background::new());
    let sp = restructurer(&s, &bg, tiny());
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(test_node_id("L")),
        source_revision: superseded_source_revision(),
        change: StructuralChange::Split {
            created_node_ids: vec![test_node_id("R")],
            split_key: b"t".to_vec(),
        },
        participant_id: *participant,
        phase: StructuralIntentPhase::Ready,
    };
    (s, bg, sp, intent)
}

#[tokio::test]
async fn sweep_defers_one_failed_parent_split_and_continues() {
    let participant = TxId::with_priority(1, b"pending-participant");
    let (s, bg, sp, request_record) = recovery_that_needs_a_parent_split(&participant).await;
    sp.mon.begin_tx(&participant);

    let mut orphan_intent = nonroot_intent("L", "U", b"z");
    orphan_intent.participant_id = participant;
    s.store_node(COLL, "U", &leaf_node(&[b"z"], None, None), None)
        .await
        .unwrap();

    let mut intent_ids = [
        test_intent_id("request-intent"),
        test_intent_id("orphan-intent"),
    ];
    intent_ids.sort();
    s.intent_store
        .write(&db_prefix("db"), &intent_ids[0], &request_record)
        .await
        .unwrap();
    s.intent_store
        .write(&db_prefix("db"), &intent_ids[1], &orphan_intent)
        .await
        .unwrap();

    let mut action = sp.recovery.begin_sweep();
    assert!(matches!(
        sp.recovery.advance(&mut action).await.unwrap(),
        RecoveryStep::SplitParent { .. }
    ));
    action.resume_parent_split(Err(TransError::Retry));
    assert!(matches!(
        sp.recovery.advance(&mut action).await.unwrap(),
        RecoveryStep::Completed { active: true, .. }
    ));

    assert!(matches!(
        s.load_node(
            COLL,
            "U",
            Requirement::after(s.timeline.currentness_barrier())
        )
        .await,
        Err(StorageError::NotFound)
    ));
    assert_eq!(
        s.discover_structural_intents("db", Requirement::after(s.timeline.currentness_barrier()))
            .await
            .unwrap()
            .len(),
        1,
        "only the intent with the failed parent split stays for another sweep"
    );
    drop(bg);
}

#[tokio::test]
async fn explicit_settlement_returns_a_parent_split_error() {
    let participant = TxId::with_priority(1, b"final-participant");
    let (s, bg, sp, intent) = recovery_that_needs_a_parent_split(&participant).await;
    sp.mon.begin_tx(&participant);
    sp.mon.abort_owned_tx(&participant).await.unwrap();
    s.intent_store
        .write(&db_prefix("db"), &test_intent_id("request-intent"), &intent)
        .await
        .unwrap();

    let mut action = sp
        .recovery
        .begin_participant_settlement(&collection(), &participant);
    assert!(matches!(
        sp.recovery.advance(&mut action).await.unwrap(),
        RecoveryStep::SplitParent { .. }
    ));
    action.resume_parent_split(Err(TransError::Retry));
    assert!(matches!(
        sp.recovery.advance(&mut action).await,
        Err(TransError::Retry)
    ));
    drop(bg);
}
