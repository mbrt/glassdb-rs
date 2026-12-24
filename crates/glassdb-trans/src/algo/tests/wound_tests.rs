use super::*;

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
    h.engage(tm.locker.admit_outside_limit(h.id()));
    tctx.tmon.begin_tx(&old_id);
    tctx.tmon.preempt_tx(&old_id).await.unwrap();

    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
    assert_ne!(*h.id(), old_id);
    assert!(!h.id().older(&old_id));
    assert!(!old_id.older(h.id()));

    tm.end(&mut h).await.unwrap();
}

// ADR-129: serial acquisition does not prevent a wound, so the renewals after
// wounds do not lead to it.
#[tokio::test]
async fn repeated_wounds_keep_parallel_acquisition() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, &value)], Vec::new()),
    );
    for _ in 0..=SERIAL_FALLBACK_AFTER {
        let id = *h.id();
        h.engage(tm.locker.admit_outside_limit(&id));
        tctx.tmon.begin_tx(&id);
        tctx.tmon.preempt_tx(&id).await.unwrap();
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
        assert_ne!(*h.id(), id);
        assert!(!h.should_acquire_serially());
    }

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
    h.engage(tm.locker.admit_outside_limit(h.id()));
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
    handle.engage(tm.locker.admit_outside_limit(handle.id()));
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
    handle.engage(tm.locker.admit_outside_limit(handle.id()));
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

// Regression: another transaction of the same instance wounds the transaction
// after it locked its directories, and the write of the wound fails. The
// instance then treats the transaction as aborted, so a drop can remove its
// lock and delete the collection that it read. The commit must replay the
// body, although no wound is durable. A deep PCT sweep of
// `shared_collection_history_holds_under_contention_and_failures` found that
// it returned `NotFound`.
#[tokio::test(start_paused = true)]
async fn a_wound_that_is_not_durable_replays_after_a_drop_reclaims_a_read_directory() {
    let backend = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        backend.clone(),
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
    let mut handle = tm.begin(
        AccessSet::new(Vec::new(), vec![wa(&logical_key(b"k"), b"v")], Vec::new()),
        CatalogAccesses {
            reads: vec![DirectoryRead {
                parent: dropped.clone(),
                kind: DirectoryReadKind::Listing { generation: 0 },
                evidence: Default::default(),
            }],
            changes: Vec::new(),
            missing_collection: false,
        },
    );
    let old_id = *handle.id();

    // The key lock follows the directory lock. Hold its CAS, and reject the
    // wound.
    let locking = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    backend.set_before({
        let (locking, resume) = (locking.clone(), resume.clone());
        let leaf = ObjectPath::tree_node(&test_collection(), None).to_string();
        let record = ObjectPath::Transaction {
            db_prefix: test_db_prefix(),
            id: old_id,
        }
        .to_string();
        move |op| {
            let hold = matches!(op, BackendOp::WriteIf { path, .. } if *path == leaf);
            let reject = matches!(op, BackendOp::WriteIfNotExists { path, .. } if *path == record);
            let (locking, resume) = (locking.clone(), resume.clone());
            let future: HookFuture = Box::pin(async move {
                if hold {
                    locking.notify_one();
                    resume.notified().await;
                }
                if reject {
                    return Err(BackendError::other("injected rejection"));
                }
                Ok(())
            });
            future
        }
    });
    let decision = {
        let mut commit = Box::pin(tm.commit(&mut handle));
        tokio::select! {
            result = &mut commit => panic!("the commit took no key lock: {result:?}"),
            _ = locking.notified() => {}
        }
        assert!(tctx.tmon.preempt_tx(&old_id).await.is_err());
        let (record, observed) = tctx
            .records
            .load_record(&dropped, Requirement::ANY)
            .await
            .unwrap();
        assert!(record.directory_lock().contains(&old_id));
        tctx.records.delete_record(&observed).await.unwrap();
        backend.clear_before();
        resume.notify_one();
        commit.await
    };

    assert_eq!(decision.unwrap(), BodyDecision::ReplayBody);
    assert_ne!(*handle.id(), old_id);
    await_tx_status(&tctx, &old_id, TxCommitStatus::Aborted).await;
    tm.end(&mut handle).await.unwrap();
}

// Two transactions that start at the same instant would have equal priority,
// so neither could wound the other. The clock of this test does not move.
#[tokio::test(start_paused = true)]
async fn transactions_that_start_at_the_same_instant_have_an_order() {
    let (tm, _tctx) = new_algo().await;
    let now = rt::system_now();
    let handles: Vec<_> = (0..3)
        .map(|_| begin_accesses(&tm, AccessSet::default()))
        .collect();
    assert_eq!(rt::system_now(), now);
    for pair in handles.windows(2) {
        assert!(pair[0].id().older(pair[1].id()));
    }
}
