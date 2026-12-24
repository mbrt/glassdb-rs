use super::*;

// As `coord_over`, and also returns the monitor that the coordinator uses.
async fn coord_and_monitor_over(
    backend: Arc<dyn Backend>,
) -> (LeafCoordinator, NodeStore, Monitor, Arc<Background>) {
    let (coord, nodes, _timeline, bg, mon) = coord_and_monitor_over_config(
        backend,
        CoordinatorConfig::default(),
        Arc::new(NoStructuralHints),
    )
    .await;
    (coord, nodes, mon, bg)
}

// A round stages no member that adds holders for a transaction that this
// instance knows as final.
#[tokio::test]
async fn a_round_stages_no_holder_for_a_final_transaction() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, nodes, mon, _bg) = coord_and_monitor_over(backend).await;
    store_leaf_entries(
        &nodes,
        &leaf(),
        vec![entry(b"k", LockType::None, None, None)],
    )
    .await;
    let tx = TxId::with_priority(2, b"wounded");
    mon.begin_tx(&tx);
    assert_eq!(
        mon.preempt_tx(&tx).await.unwrap(),
        crate::monitor::TxFinalStatus::Aborted
    );

    let landed = coord
        .coordinate(StageLock {
            key: b"k".to_vec(),
            tx,
            admission: StageAdmission::ExistingKeys,
        })
        .await
        .unwrap();

    assert!(!landed);
    let leaf = nodes.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
    assert!(
        leaf.entries()
            .lookup(b"k")
            .unwrap()
            .lock_holders()
            .is_empty()
    );
    coord.close().await;
}

// A typed operation drives one CAS and translates its exact precondition
// receipt without exposing the shared outcome vocabulary to its caller.
#[tokio::test]
async fn leaf_stage_is_cas_persisted() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let tx = TxId::with_priority(1, b"t");

    let landed = coord
        .coordinate(StageLock {
            key: b"k".to_vec(),
            tx,
            admission: StageAdmission::ExistingKeys,
        })
        .await
        .unwrap();
    assert!(landed);
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    let e = leaf.lookup(b"k").expect("the staged lock is persisted");
    assert_eq!(e.lock_type(), LockType::Write);
    assert_eq!(e.lock_holders(), std::slice::from_ref(&tx));
}

#[tokio::test]
async fn applied_evidence_keeps_its_installed_state_when_a_peer_writes_before_the_reply() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (coord, nodes, timeline, _bg) = coord_over(backend.clone()).await;
    let barrier = timeline.currentness_barrier();
    let expected = nodes
        .load_leaf(&leaf(), Requirement::ANY)
        .await
        .unwrap()
        .observation()
        .clone();
    backend.set_after(move |operation, outcome| {
        let overwrite = matches!(operation, BackendOp::WriteIf { .. })
            && operation.path() == leaf().to_string()
            && outcome.is_success();
        let peer = cold_store(memory.clone());
        let future: HookFuture = Box::pin(async move {
            if overwrite {
                let loaded = peer.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
                let mut entries = loaded.entries().entries().cloned().collect::<Vec<_>>();
                entries.push(entry(
                    b"peer",
                    LockType::None,
                    None,
                    Some(&TxId::with_priority(2, b"peer")),
                ));
                let mut edit = loaded.into_edit();
                edit.set_entries(LeafBody::from_entries(entries));
                assert!(peer.commit_leaf(edit).await.unwrap().is_applied());
            }
            Ok(())
        });
        future
    });

    let tx = TxId::with_priority(1, b"t");
    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"k".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap()
        .unwrap();
    let evidence = outcome.evidence.unwrap();
    assert!(matches!(&evidence, CoordinationEvidence::Installed(_)));
    assert!(evidence.validates(&expected, barrier));
    let CoordinationEvidence::Installed(receipt) = &evidence else {
        panic!("staged member must retain its CAS receipt");
    };
    let installed = receipt.installed();
    assert_ne!(installed.revision(), expected.revision());
    let entries = installed.value().unwrap().as_leaf().unwrap();
    assert_eq!(entries.lookup(b"k").unwrap().lock_holders(), &[tx]);
    assert!(entries.lookup(b"peer").is_none());

    let current = nodes
        .load_leaf(&leaf(), Requirement::after(timeline.currentness_barrier()))
        .await
        .unwrap();
    assert!(current.entries().lookup(b"peer").is_some());
    assert!(!installed.same_state(current.observation()));
    assert!(!evidence.validates(current.observation(), barrier));
    coord.close().await;
}

// A split can move a key to a right sibling after it was routed to this
// leaf. The coordinator must notice the loaded leaf no longer covers the key
// and re-route (deliver the member's re-route outcome) rather than strand a
// fresh entry in the wrong leaf (ADR-031, M1-S2).
#[tokio::test]
async fn reroutes_when_a_split_moved_the_key_out_of_the_leaf() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, store, _timeline, _bg) = coord_over(backend.clone()).await;

    // Seed the leaf as a shrunk left half: it covers keys < "m" and links to a
    // right sibling. "z" now lives in that sibling, not here.
    let node = Node::leaf(LeafBody::from_entries([entry(
        b"a",
        LockType::None,
        None,
        None,
    )]))
    .with_high_key(Some(b"m".to_vec()))
    .with_right_sibling(Some(node_id(1)));
    replace_leaf_node(&store, &node).await;

    let tx = TxId::with_priority(1, b"t");
    let out = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"z".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    // Re-route: the acquire-shaped policy's exhausted/re-route outcome is a
    // `Conflict`, which its caller turns into release-and-relock.
    assert!(matches!(
        out,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Conflict,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    coord.close().await;

    // The wrong leaf was never mutated: "z" was not stranded here, and the
    // covered key "a" is untouched.
    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(
        leaf.lookup(b"z").is_none(),
        "moved key must not be recreated here"
    );
    assert!(leaf.lookup(b"a").is_some());
}

// A covered key can still be locked: the coverage re-check is transparent
// when the leaf covers the round's keys.
#[tokio::test]
async fn covered_key_is_locked_despite_a_high_key() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, store, _timeline, _bg) = coord_over(backend.clone()).await;

    let node = Node::leaf(LeafBody::new()).with_high_key(Some(b"m".to_vec()));
    replace_leaf_node(&store, &node).await;

    let tx = TxId::with_priority(1, b"t");
    let out = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"a".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(
        out,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Locked { .. },
            evidence: Some(CoordinationEvidence::Installed(_)),
            ..
        })
    ));
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(
        leaf.lookup(b"a").is_some(),
        "a covered key is locked as usual"
    );
}

// A policy that stages nothing (`Skip`) still gets its outcome and the
// loaded observation, but the round issues no CAS.
#[tokio::test]
async fn leaf_skip_delivers_outcome_without_cas() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let (coord, nodes, timeline, _bg) = coord_over(backend).await;
    let barrier = timeline.currentness_barrier();
    let expected = nodes
        .load_leaf(&leaf(), Requirement::after(barrier))
        .await
        .unwrap()
        .observation()
        .clone();
    log.lock().unwrap().clear();
    let tx = TxId::with_priority(1, b"t");

    let out = coord
        .submit_leaf(&leaf(), &tx, Arc::new(SkipRelease), Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(
        &out,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Released { .. },
            evidence: Some(CoordinationEvidence::Observed(_)),
        })
    ));
    let evidence = out.unwrap().evidence.unwrap();
    let CoordinationEvidence::Observed(observation) = &evidence else {
        panic!("skipped member must retain its read observation");
    };
    assert!(observation.same_state(&expected));
    assert!(evidence.validates(&expected, barrier));
    assert!(!evidence.validates(&expected, timeline.currentness_barrier()));
    assert_eq!(leaf_stores(&log), 0, "a skip stages nothing, so no CAS");
    coord.close().await;
}

#[tokio::test]
async fn skipped_member_keeps_read_evidence_when_another_member_applies() {
    let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = recorder.log();
    let (coord, nodes, timeline, _bg) = coord_over(recorder).await;
    let expected = nodes
        .load_leaf(&leaf(), Requirement::ANY)
        .await
        .unwrap()
        .observation()
        .clone();
    let barrier = timeline.currentness_barrier();
    let requirement = Requirement::after(barrier);
    log.lock().unwrap().clear();

    let tx = TxId::with_priority(1, b"stage");
    let skip = TxId::with_priority(2, b"skip");
    let path = leaf();
    let (staged, skipped) = tokio::join!(
        coord.submit_leaf(
            &path,
            &tx,
            Arc::new(StageLock {
                key: b"k".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            requirement,
        ),
        coord.submit_leaf(&path, &skip, Arc::new(SkipRelease), requirement),
    );

    let applied = staged.unwrap().unwrap().evidence.unwrap();
    let observed = skipped.unwrap().unwrap().evidence.unwrap();
    assert!(matches!(&applied, CoordinationEvidence::Installed(_)));
    assert!(matches!(&observed, CoordinationEvidence::Observed(_)));
    assert!(applied.validates(&expected, barrier));
    let applied = applied.into_observation();
    let observed = observed.into_observation();
    assert!(observed.same_state(&expected));
    assert!(!applied.same_state(&observed));
    assert!(
        applied
            .value()
            .unwrap()
            .as_leaf()
            .unwrap()
            .lookup(b"k")
            .is_some()
    );
    assert_eq!(leaf_reads(&log), 0);
    assert_eq!(leaf_stores(&log), 1);
    assert_eq!(coord.stats_and_reset().rounds, 1);
    coord.close().await;
}

// An entry left with no holder and no committed writer is indistinguishable
// from absent, so the plan's CAS drops it (ADR-029) while
// keeping live current states and newly staged locks.
#[tokio::test]
async fn leaf_prunes_vestigial_entries_on_cas() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let writer = TxId::with_priority(1, b"w");
    store_leaf_entries(
        &nodes,
        &leaf(),
        vec![
            entry(b"vestige", LockType::None, None, None),
            entry(b"live", LockType::None, None, Some(&writer)),
        ],
    )
    .await;

    let tx = TxId::with_priority(2, b"t");
    coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"lock".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(
        leaf.lookup(b"vestige").is_none(),
        "the vestigial entry is dropped by the CAS"
    );
    assert!(
        leaf.lookup(b"live").is_some(),
        "the live current state is kept"
    );
    assert!(
        leaf.lookup(b"lock").is_some(),
        "the newly staged lock is kept"
    );
}

// ADR-030 at the coordinator: a lone round's first attempt reuses the cached
// leaf when the submitter asks for `Any` (no backend read), while a current
// lower bound revalidates it with one conditional read.
#[tokio::test]
async fn any_first_attempt_reuses_cache() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);

    // Seed through a separate cache so the coordinator starts cold, then warm
    // its cache with one cold load.
    let writer = TxId::with_priority(1, b"w");
    store_leaf_entries(
        &cold_store(backend.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&writer))],
    )
    .await;
    let (coord, nodes, timeline, _bg) = coord_over(backend.clone()).await;
    nodes
        .load_leaf(&leaf_path(), Requirement::ANY)
        .await
        .unwrap();

    let tx = TxId::with_priority(2, b"t");
    log.lock().unwrap().clear();
    coord
        .submit_leaf(&leaf(), &tx, Arc::new(SkipRelease), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(
        leaf_reads(&log),
        0,
        "Any serves the cached leaf with no backend read"
    );

    log.lock().unwrap().clear();
    coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(SkipRelease),
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        leaf_reads(&log),
        1,
        "a current bound revalidates the cached leaf once"
    );
    coord.close().await;
}

// A submit after shutdown is a cancelled no-op (`Ok(None)`), so best-effort
// callers treat it as done and acquirers can distinguish it.
#[tokio::test]
async fn submit_after_close_is_cancelled() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;
    coord.close().await;

    let tx = TxId::with_priority(1, b"t");
    let out = coord
        .submit_leaf(&leaf(), &tx, Arc::new(SkipRelease), Requirement::ANY)
        .await
        .unwrap();
    assert!(
        out.is_none(),
        "a submit after shutdown is a cancelled no-op"
    );
}

// ADR-128: an operation on the leaf waits until the caller of `run_alone`
// ends, also one that could join any other round.
#[tokio::test(start_paused = true)]
async fn an_operation_waits_for_the_caller_that_uses_the_leaf_alone() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;
    let start = rt::Instant::now();
    let path = leaf();
    let alone = coord.run_alone(&path, |_| async {
        rt::sleep(Duration::from_secs(1)).await;
        start.elapsed()
    });
    let staged = async {
        // The turn starts first.
        rt::sleep(Duration::from_millis(10)).await;
        let landed = coord
            .coordinate(StageLock {
                key: b"k".to_vec(),
                tx: TxId::with_priority(1, b"t"),
                admission: StageAdmission::ExistingKeys,
            })
            .await
            .unwrap();
        assert!(landed);
        start.elapsed()
    };

    let (alone, staged) = futures::join!(alone, staged);

    assert_eq!(alone.unwrap(), Some(Duration::from_secs(1)));
    assert!(staged >= Duration::from_secs(1), "{staged:?}");
    coord.close().await;
    let refused = coord.run_alone(&path, |_| async {}).await.unwrap();
    assert_eq!(refused, None);
}

// A caller of `run_alone` that is dropped lets the next operation go on.
#[tokio::test(start_paused = true)]
async fn a_dropped_caller_that_uses_the_leaf_alone_frees_the_leaf() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;
    let path = leaf();
    let alone = coord.run_alone(&path, |_| std::future::pending::<()>());
    assert!(rt::timeout(Duration::from_millis(10), alone).await.is_err());

    let landed = coord
        .coordinate(StageLock {
            key: b"k".to_vec(),
            tx: TxId::with_priority(1, b"t"),
            admission: StageAdmission::ExistingKeys,
        })
        .await
        .unwrap();

    assert!(landed);
    coord.close().await;
}

// As above, when the caller waited in the queue, so that another task runs its
// round.
#[tokio::test(start_paused = true)]
async fn a_dropped_caller_that_waited_for_the_leaf_frees_the_leaf() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;
    let path = leaf();
    let first = coord.run_alone(&path, |_| rt::sleep(Duration::from_secs(1)));
    let started = std::cell::Cell::new(false);
    let second = coord.run_alone(&path, |_| async {
        started.set(true);
        std::future::pending::<()>().await;
    });
    let (first, second) = futures::join!(first, rt::timeout(Duration::from_secs(2), second));
    assert!(first.unwrap().is_some());
    assert!(second.is_err());
    assert!(started.get());

    let landed = coord
        .coordinate(StageLock {
            key: b"k".to_vec(),
            tx: TxId::with_priority(1, b"t"),
            admission: StageAdmission::ExistingKeys,
        })
        .await
        .unwrap();

    assert!(landed);
    coord.close().await;
}

// ADR-128: another database instance does not wait for the turn, so the CAS of
// the leaf loses to its write.
#[tokio::test]
async fn an_owned_leaf_does_not_overwrite_the_write_of_another_instance() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let (peer, peer_nodes, _timeline, _bg) = coord_over(backend).await;
    let path = leaf();

    let published = coord
        .run_alone(&path, |leaf| async {
            let landed = peer
                .coordinate(StageLock {
                    key: b"k".to_vec(),
                    tx: TxId::with_priority(1, b"t"),
                    admission: StageAdmission::ExistingKeys,
                })
                .await
                .unwrap();
            assert!(landed);
            let node = leaf.node().clone();
            leaf.publish(&node).await.unwrap()
        })
        .await
        .unwrap();

    assert_eq!(published, Some(false));
    let stored = peer_nodes.load_leaf(&path, Requirement::ANY).await.unwrap();
    assert_eq!(stored.entries().len(), 1);
    coord.close().await;
    peer.close().await;
}
