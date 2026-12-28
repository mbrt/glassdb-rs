use super::*;
use crate::retry_timing::RetryTiming;

fn dropped_collection() -> CollectionAddress {
    CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]))
}

async fn create_dropped_collection(tctx: &Tctx) {
    let dropped = dropped_collection();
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
}

fn begin_drop(tm: &Algo) -> Handle {
    let dropped = dropped_collection();
    tm.begin(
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
    )
}

// Fences the nodes of the collection. The drop stays pending.
async fn fence_drop(tm: &Algo, tctx: &Tctx, drop: &mut Handle) {
    let id = *drop.id();
    tctx.tmon
        .begin_persisted_tx(&id, TxRecoveryManifest::default())
        .await
        .unwrap();
    engage(tctx, drop);
    tm.collection_commit
        .fence(&id, &mut drop.collections)
        .await
        .unwrap();
}

async fn current_drop_intent(tctx: &Tctx) -> Option<TxId> {
    let (root, _) = tctx
        .nodes
        .load_root(
            &dropped_collection(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    root.locks().drop_intent().copied()
}

async fn scan_dropped_collection(tctx: &Tctx) -> crate::access::ScanAccess {
    let resolver = KeyResolver::new(
        TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(tctx.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    resolver
        .scan_keys(&dropped_collection(), &ScanRange::all(), &[], None, None)
        .await
        .unwrap()
        .into_access(dropped_collection(), ScanRange::all(), Vec::new())
}

// ADR-127: a drop wounds a transaction that holds locks, and fences its leaf.
// Another reader of the instance then caches the leaf with the drop intent.
// Validation under locks does not wait for the drop, and the wound stops the
// commit.
#[tokio::test(start_paused = true)]
async fn locked_validation_does_not_wait_for_a_foreign_pending_drop() {
    for scans in [false, true] {
        let (tm, tctx) = new_algo().await;
        let (tm2, t2) = new_algo_from_backend(tctx.backend.clone()).await;
        create_dropped_collection(&tctx).await;
        let key = LogicalKey::new(dropped_collection(), b"d");
        let created = LogicalKey::new(dropped_collection(), b"e");
        commit_writes(&tm, vec![wa(&key, b"live")]).await;
        let (reads, ranges) = if scans {
            (Vec::new(), vec![scan_dropped_collection(&tctx).await])
        } else {
            (vec![do_read(&tctx, &key).await], Vec::new())
        };
        // These change the membership generation but not the keys, so that
        // validation resolves the page of the scan again.
        commit_writes(&tm, vec![wa(&created, b"live")]).await;
        commit_writes(&tm, vec![wdel(&created)]).await;
        // The drop is older, so it wounds the transaction.
        let mut drop = begin_drop(&tm2);
        rt::sleep(Duration::from_secs(1)).await;
        let mut handle = begin_accesses(
            &tm,
            AccessSet::new(reads, vec![wa(&logical_key(b"k"), b"v")], ranges),
        );
        let id = *handle.id();
        let pass = tm
            .locks
            .begin_pass(
                &id,
                &handle.accesses,
                handle.collections.accesses(),
                &mut handle.locks,
            )
            .await
            .unwrap();
        handle.state.engage();
        tctx.tmon.begin_tx(&id);
        let Acquired::Locked(locked) = tm
            .locks
            .acquire(&id, &handle.accesses, &mut handle.locks, pass)
            .await
            .unwrap()
        else {
            panic!("the transaction did not get its locks");
        };
        rt::timeout(Duration::from_secs(60), fence_drop(&tm2, &t2, &mut drop))
            .await
            .expect("the drop did not wound the transaction");
        assert_eq!(current_drop_intent(&tctx).await, Some(*drop.id()));

        let context = ValidationContext::LocksHeldBy {
            tx_id: &id,
            locked: &locked.keys,
        };
        let valid = rt::timeout(
            Duration::from_secs(60),
            tm.validator.validate(
                &handle.accesses,
                &CatalogAccesses::default(),
                context,
                locked.barrier,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("validation waited for the drop, scans: {scans}"))
        .unwrap();
        let committed = tm
            .commit_writes(
                &handle.accesses,
                &handle.collections,
                locked.recorded.clone(),
                &id,
                None,
            )
            .await;

        assert!(valid, "scans: {scans}");
        assert!(
            matches!(committed, Err(TransError::AlreadyFinalized)),
            "scans: {scans}, {committed:?}"
        );
        assert_eq!(
            tctx.tmon.tx_status(drop.id()).await.unwrap(),
            TxCommitStatus::Pending
        );
    }
}

// A body replay of a drop can clear the drop intent long before the drop has a
// final status. A read that found the intent does not wait for that status.
#[tokio::test(start_paused = true)]
async fn a_read_does_not_wait_for_a_drop_that_cleared_its_intent() {
    let (tm, tctx) = new_algo().await;
    let (tm2, t2) = new_algo_from_backend(tctx.backend.clone()).await;
    create_dropped_collection(&tctx).await;
    let key = LogicalKey::new(dropped_collection(), b"d");
    commit_writes(&tm, vec![wa(&key, b"live")]).await;
    let mut drop = begin_drop(&tm2);
    fence_drop(&tm2, &t2, &mut drop).await;
    let drop_id = *drop.id();
    assert_eq!(current_drop_intent(&tctx).await, Some(drop_id));

    let read = async {
        let read = do_read(&tctx, &key).await;
        let mut handle = begin_accesses(&tm, AccessSet::new(vec![read], Vec::new(), Vec::new()));
        tm.validate_reads(&mut handle).await.unwrap()
    };
    let clear = async {
        rt::sleep(Duration::from_millis(1)).await;
        drop.collections
            .replace_accesses(CatalogAccesses::default());
        tm2.collection_commit
            .reconcile_replay(&drop_id, &mut drop.collections)
            .await
            .unwrap();
    };
    let cap = RetryTiming::default().holder_poll.max_interval;
    let (decision, ()) = tokio::join!(rt::timeout(cap, read), clear);

    assert_eq!(
        decision.expect("the read waited for the end of the drop"),
        BodyDecision::ReturnOutcome
    );
    assert_eq!(current_drop_intent(&tctx).await, None);
    assert_eq!(
        tctx.tmon.tx_status(&drop_id).await.unwrap(),
        TxCommitStatus::Pending
    );
}
