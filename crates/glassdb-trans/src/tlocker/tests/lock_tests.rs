use super::*;

#[tokio::test]
async fn lock_write_creates_entry() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);

    let groups = group_of(key, put_intent(key));
    lock_ok(&locker, &tx, &groups).await;

    // A create installs the key lock and membership-W while proving the
    // structural gate open in the same leaf CAS.
    let e = entry_of(&ctx, key).await.expect("entry installed");
    assert_eq!(e.lock_type(), LockType::Create);
    assert_eq!(e.lock_holders(), std::slice::from_ref(&tx));
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(loaded.node().locks().structural_gate().holders().is_empty());
    assert_eq!(
        loaded.node().locks().membership().lock_type(),
        LockType::Write
    );
    assert!(loaded.node().locks().membership().contains(&tx));
    assert_eq!(loaded.node().locks().membership_generation(), 1);
}

#[tokio::test]
async fn complete_retained_hold_needs_no_second_cas() {
    let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);
    let path = root_path().to_string();
    let one_key = group_of_intents(vec![put_intent(b"apple")]);

    log.lock().unwrap().clear();
    let proofs = lock_ok(&locker, &tx, &one_key).await;
    assert!(matches!(
        proofs[&root_path()],
        LeafHoldProof {
            evidence: CoordinationEvidence::Installed(_),
            ..
        }
    ));
    assert_eq!(count_stores(&log, &path), 1);

    log.lock().unwrap().clear();
    let proofs = lock_ok(&locker, &tx, &one_key).await;
    assert!(matches!(
        proofs[&root_path()],
        LeafHoldProof {
            evidence: CoordinationEvidence::Observed(_),
            ..
        }
    ));
    assert_eq!(count_stores(&log, &path), 0);

    let two_keys = group_of_intents(vec![put_intent(b"apple"), put_intent(b"mango")]);
    log.lock().unwrap().clear();
    let proofs = lock_ok(&locker, &tx, &two_keys).await;
    assert!(matches!(
        proofs[&root_path()],
        LeafHoldProof {
            evidence: CoordinationEvidence::Installed(_),
            ..
        }
    ));
    assert_eq!(count_stores(&log, &path), 1);
}

#[tokio::test]
async fn bounded_acquisition_checks_only_a_retained_hold() {
    let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);
    let groups = group_of_intents(vec![put_intent(b"apple")]);
    let leaf_calls = || {
        log.lock()
            .unwrap()
            .iter()
            .filter(|op| op.path == root_path().to_string())
            .map(|op| op.op)
            .collect::<Vec<_>>()
    };

    let installed_at = ctx.timeline.currentness_barrier();
    log.lock().unwrap().clear();
    let installed = lock_ok_at(&locker, &tx, &groups, Requirement::after(installed_at)).await;
    assert_eq!(leaf_calls(), ["write_if"]);
    let proof = &installed[&root_path()];
    assert!(matches!(
        proof,
        LeafHoldProof {
            evidence: CoordinationEvidence::Installed(_),
            ..
        }
    ));
    let CoordinationEvidence::Installed(receipt) = &proof.evidence else {
        panic!("first acquisition must install its locks");
    };
    assert!(receipt.installed().is_current_after(installed_at));

    let observed_at = ctx.timeline.currentness_barrier();
    log.lock().unwrap().clear();
    let observed = lock_ok_at(&locker, &tx, &groups, Requirement::after(observed_at)).await;
    assert_eq!(leaf_calls(), ["read_if_modified"]);
    let proof = &observed[&root_path()];
    assert!(matches!(
        proof,
        LeafHoldProof {
            evidence: CoordinationEvidence::Observed(_),
            ..
        }
    ));
    let CoordinationEvidence::Observed(observation) = &proof.evidence else {
        panic!("repeated acquisition must retain its read observation");
    };
    assert!(observation.is_current_after(observed_at));
}

#[tokio::test]
async fn bounded_acquisition_retries_a_stale_cached_leaf() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(memory.clone()));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    let peer = NodeStore::new(
        glassdb_storage::CachedStore::new(memory, 1 << 20, Timeline::new(), None),
        NonZeroUsize::MIN,
    );
    let current = glassdb_storage::CurrentState::Inline {
        writer: mk_tid(1, "peer"),
        value: Arc::from(b"peer-value".as_slice()),
    };
    let mut edit = peer
        .load_leaf(&root_path(), Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    edit.set_entries(LeafBody::from_entries([
        LeafEntry::new(b"apple").with_current(current.clone())
    ]));
    let mut locks = edit.locks().clone();
    locks.advance_membership_generation();
    edit.set_locks(locks);
    assert!(peer.commit_leaf(edit).await.unwrap().is_applied());

    let tx = mk_tid(2, "tx");
    ctx.monitor.begin_tx(&tx);
    let barrier = ctx.timeline.currentness_barrier();
    log.lock().unwrap().clear();
    let proofs = lock_ok_at(
        &locker,
        &tx,
        &group_of_intents(vec![put_intent(b"apple")]),
        Requirement::after(barrier),
    )
    .await;

    let calls = log
        .lock()
        .unwrap()
        .iter()
        .filter(|op| op.path == root_path().to_string())
        .map(|op| op.op)
        .collect::<Vec<_>>();
    assert_eq!(calls, ["write_if", "read", "write_if"]);
    let CoordinationEvidence::Installed(receipt) = &proofs[&root_path()].evidence else {
        panic!("acquisition must install its locks after the conflict");
    };
    assert!(receipt.installed().is_current_after(barrier));
    let node = receipt.installed().value().unwrap();
    let entry = node.as_leaf().unwrap().lookup(b"apple").unwrap();
    assert_eq!(entry.current, current);
    assert_eq!(entry.lock_type(), LockType::Write);
    assert_eq!(entry.lock_holders(), std::slice::from_ref(&tx));
    assert_eq!(node.locks().membership_generation(), 1);
    assert!(!node.locks().membership().contains(&tx));
}

#[tokio::test]
async fn stable_mutation_does_not_resolve_unrelated_entry_holders() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(backend));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    let unrelated = mk_tid(1, "unrelated");
    let tx = mk_tid(2, "tx");
    let mut other = LeafEntry::new(b"other");
    other.replace_write_lock(unrelated);
    let root = Node::leaf(LeafBody::from_entries([other]));
    replace_root(&ctx, &root).await;
    log.lock().unwrap().clear();
    ctx.monitor.begin_tx(&tx);

    lock_ok(&locker, &tx, &group_of(b"target", put_intent(b"target"))).await;

    let unrelated_path = ObjectPath::Transaction {
        db_prefix: DbPrefix::try_from("test").unwrap(),
        id: unrelated,
    }
    .to_string();
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .all(|op| op.path != unrelated_path),
        "a disjoint mutation must not inspect an unrelated holder"
    );
}

#[tokio::test(start_paused = true)]
async fn mutation_waits_for_a_live_structural_gate() {
    let (locker, ctx) = init_tl_test().await;
    let gate = mk_tid(1, "gate");
    let tx = mk_tid(2, "tx");
    ctx.monitor.begin_tx(&gate);
    ctx.monitor.begin_tx(&tx);
    let mut node = Node::leaf(LeafBody::new());
    node.locks_mut().set_structural_gate(gate);
    replace_root(&ctx, &node).await;

    let waiting_locker = locker.clone();
    let waiting_tx = tx;
    let waiting = tokio::spawn(async move {
        waiting_locker
            .keys()
            .lock_leaves_at(
                &waiting_tx,
                &group_of(b"target", put_intent(b"target")),
                false,
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());

    ctx.monitor
        .commit_tx(glassdb_storage::transaction::TxRecord::new(
            gate,
            TxCommitStatus::Committed,
        ))
        .await
        .unwrap();
    assert!(matches!(
        waiting.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(loaded.node().locks().structural_gate().holders().is_empty());
    assert_eq!(
        loaded.entries().lookup(b"target").unwrap().lock_holders(),
        std::slice::from_ref(&tx)
    );
}

#[tokio::test]
async fn create_at_content_cap_reports_leaf_full_without_staging() {
    let writer = mk_tid(0, "seed");
    let tx = mk_tid(1, "tx");
    // Two existing entries, so that a split can make room for the create.
    let existing =
        [b"a", b"m"].map(|key| LeafEntry::new(key).with_current(CurrentState::External { writer }));
    let mut created = LeafEntry::new(b"z");
    created.replace_create_lock(tx);
    let [first, second] = existing;
    let mut node = Node::leaf(LeafBody::from_entries([first, second, created]));
    node.locks_mut().add_membership_writer(tx);
    let content_limit = node.content_encoded_len() - 1;
    let node_max_bytes = node.encoded_len() + 64;
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(node_max_bytes)
        .split_headroom_bytes(node_max_bytes - content_limit)
        .build()
        .unwrap();

    let (locker, ctx) = new_test_locker_with_policy(Arc::new(MemoryBackend::new()), policy).await;
    seed_committed(&ctx, b"a", b"old").await;
    seed_committed(&ctx, b"m", b"old").await;
    ctx.monitor.begin_tx(&tx);

    let outcome = locker
        .keys()
        .lock_leaves_at(
            &tx,
            &group_of(b"z", put_intent(b"z")),
            false,
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, LeafSetOutcome::LeafFull { .. }));
    assert!(entry_of(&ctx, b"z").await.is_none());
    // A CAS of a failed pass can still land, so the identity records the
    // lock before the pass (ADR-095).
    assert_eq!(
        ctx.monitor.add_tx_locks(&tx, []),
        vec![TxLock::Key {
            key: logical_key(b"z"),
            typ: LockType::Write,
        }]
    );
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(loaded.node().locks().structural_gate().holders().is_empty());
    assert!(!loaded.node().locks().membership().contains(&tx));
}

// A lock CAS that can still land when its round ends must reach the owner
// as in doubt, not as a conflict, so that the owner keeps the identity
// pinned (ADR-105). The round ends this way when each CAS and each fence
// stays in doubt, or when a load fails after an in-doubt CAS.
#[tokio::test(start_paused = true)]
async fn a_lock_cas_that_can_still_land_reports_in_doubt() {
    for failing_reads in [false, true] {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let (locker, ctx) = new_test_locker(backend.clone()).await;
        let key = b"key";
        seed_committed(&ctx, key, b"old").await;
        let tx = mk_tid(1, "holder");
        ctx.monitor.begin_tx(&tx);
        let leaf_path = root_path().to_string();
        backend.set_before(move |op| {
            let fail = match op {
                BackendOp::WriteIf { path, .. } => *path == leaf_path,
                BackendOp::Read { path } | BackendOp::ReadIfModified { path, .. } => {
                    failing_reads && *path == leaf_path
                }
                _ => false,
            };
            let future: HookFuture = Box::pin(async move {
                if fail {
                    return Err(glassdb_backend::BackendError::Unavailable(
                        "simulated in-doubt leaf operation".into(),
                    ));
                }
                Ok(())
            });
            future
        });

        let outcome = locker
            .keys()
            .lock_leaves_at(
                &tx,
                &group_of(key, put_intent(key)),
                false,
                Requirement::ANY,
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, LeafSetOutcome::InDoubt),
            "failing reads: {failing_reads}"
        );
    }
}

// ADR-026: a release is complete only when the current node proves the
// holder is gone. A spent CAS budget proves nothing, so the release must
// keep converging — a caller that took exhaustion for a removal would
// retire a transaction record the leaf still points at.
#[tokio::test(start_paused = true)]
async fn a_release_that_spends_its_cas_budget_keeps_converging() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (locker, ctx) = new_test_locker(backend.clone()).await;
    let key = b"key";
    seed_committed(&ctx, key, b"old").await;
    let tx = mk_tid(1, "holder");
    ctx.monitor.begin_tx(&tx);
    lock_ok(&locker, &tx, &group_of(key, put_intent(key))).await;

    // Deny exactly one round's worth of CAS attempts, so the round ends
    // exhausted and the next one can land.
    let budget = Arc::new(AtomicU64::new(crate::leaf_coord::CAS_RETRIES as u64));
    let leaf_path = root_path().to_string();
    backend.set_before({
        let budget = budget.clone();
        move |op| {
            let deny = matches!(op, BackendOp::WriteIf { path, .. } if *path == leaf_path)
                && budget
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok();
            let future: HookFuture = Box::pin(async move {
                if deny {
                    return Err(glassdb_backend::BackendError::Precondition);
                }
                Ok(())
            });
            future
        }
    });

    assert!(
        locker
            .keys()
            .release_leaf(&tx, &root_path(), Requirement::ANY)
            .await
            .unwrap(),
        "the release reports the removal it made, not the round that ended"
    );
    assert_eq!(
        budget.load(Ordering::SeqCst),
        0,
        "the first round spent its whole CAS budget"
    );
    assert!(
        !entry_of(&ctx, key).await.unwrap().is_locked_by(&tx),
        "the released transaction holds nothing in the leaf"
    );
}

// A leaf that never admits a CAS must return the release to its caller. The
// sweep that asked for it revisits the transaction later, where a release
// that reported success would leave the holder behind for good.
#[tokio::test(start_paused = true)]
async fn a_release_that_cannot_land_reports_no_release() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (locker, ctx) = new_test_locker(backend.clone()).await;
    let key = b"key";
    seed_committed(&ctx, key, b"old").await;
    let tx = mk_tid(1, "holder");
    ctx.monitor.begin_tx(&tx);
    lock_ok(&locker, &tx, &group_of(key, put_intent(key))).await;

    let leaf_path = root_path().to_string();
    backend.set_before(move |op| {
        let deny = matches!(op, BackendOp::WriteIf { path, .. } if *path == leaf_path);
        let future: HookFuture = Box::pin(async move {
            if deny {
                return Err(glassdb_backend::BackendError::Precondition);
            }
            Ok(())
        });
        future
    });

    assert!(matches!(
        locker
            .keys()
            .release_leaf(&tx, &root_path(), Requirement::ANY)
            .await,
        Err(TransError::Retry)
    ));
    assert!(
        entry_of(&ctx, key).await.unwrap().is_locked_by(&tx),
        "the holder the release could not remove is still recorded"
    );
}

// A collection ID is never reused, so a leaf the acquire cannot
// load means a peer dropped that collection. The acquire must report the
// handle as stale, which replays the body, instead of a bare absence that
// escapes to the caller as a missing object.
#[tokio::test]
async fn an_acquire_without_a_leaf_reports_a_dropped_collection_as_stale() {
    let (locker, ctx) = init_tl_test().await;
    let dropped = CollectionAddress::new("test", CollectionId::from_bytes([7; 16]));
    ctx.nodes
        .create_root(&dropped, &Node::leaf(LeafBody::new()))
        .await
        .unwrap();
    let path = ObjectPath::TreeRoot {
        collection: dropped.clone(),
    };
    let mut groups = BTreeMap::new();
    groups.insert(
        path.clone(),
        RoutedLockGroup {
            path,
            leaf: LeafRef::root(dropped.clone()),
            intents: vec![KeyIntent {
                raw_key: b"value".to_vec(),
                key: LogicalKey::new(dropped.clone(), b"value"),
                desired: Desired::Read,
            }],
            membership: LockType::None,
        },
    );
    let tx = mk_tid(1, "reader");
    ctx.monitor.begin_tx(&tx);

    // Dropping the collection deletes its only leaf.
    let root = ctx
        .nodes
        .reads()
        .load_root_state(&dropped, Requirement::ANY)
        .await
        .unwrap();
    ctx.nodes.delete_node(&root).await.unwrap();

    assert!(matches!(
        locker
            .keys()
            .lock_leaves_at(&tx, &groups, false, Requirement::ANY)
            .await,
        Err(TransError::Storage(StorageError::StaleCollection))
    ));
}
