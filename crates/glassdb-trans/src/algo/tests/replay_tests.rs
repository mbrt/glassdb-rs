use super::*;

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
    tctx.tmon.begin_tx(&drop_id);
    engage(&tctx, &mut drop);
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

// A body replay of a drop can keep the drop intents of its identity. A body
// that also reads the collection then validates a leaf with its own intent,
// and must not wait for its own final status (ADR-127).
#[tokio::test(start_paused = true)]
async fn a_replayed_drop_does_not_wait_for_its_own_intent() {
    let (tm, tctx) = new_algo().await;
    let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    let name = CollectionName::new("dropped").unwrap();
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
    let (mut parent, observed) = tctx
        .records
        .load_record(&test_collection(), Requirement::ANY)
        .await
        .unwrap();
    parent.add_child(name.clone(), dropped.id()).unwrap();
    assert!(tctx.records.store_record(&parent, &observed).await.unwrap());
    let key = LogicalKey::new(dropped.clone(), b"d");
    commit_writes(&tm, vec![wa(&key, b"live")]).await;
    let read = do_read(&tctx, &key).await;
    let mut handle = tm.begin(
        AccessSet::new(vec![read], Vec::new(), Vec::new()),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name,
                collection: dropped.clone(),
                expected: Some(dropped.id()),
                op: CollectionOp::Drop,
            }],
            missing_collection: false,
        },
    );
    let id = *handle.id();
    let mut pass = tm.identities.begin_pass(&mut handle).unwrap();
    let lock_pass = tm
        .locks
        .begin_pass(
            &id,
            &pass.tx.accesses,
            pass.tx.collections.accesses(),
            &mut pass.tx.locks,
        )
        .await
        .unwrap();
    pass.engage().await.unwrap();
    let acquired = tm
        .locks
        .acquire(&id, &pass.tx.accesses, &mut pass.tx.locks, lock_pass)
        .await
        .unwrap();
    assert!(matches!(acquired, Acquired::Locked(_)));
    tm.collection_commit
        .fence(&id, &mut pass.tx.collections)
        .await
        .unwrap();
    let ended = pass.finish("commit", Err(TransError::Retry)).await;
    assert!(matches!(ended, Err(TransError::Retry)));

    let decision = rt::timeout(Duration::from_secs(60), tm.commit(&mut handle))
        .await
        .expect("the drop waited for its own intent")
        .unwrap();

    assert_eq!(decision, BodyDecision::ReturnOutcome);
    assert_eq!(*handle.id(), id);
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
