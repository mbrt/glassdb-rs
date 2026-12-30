use super::*;

// Installs live committed current states for `keys` directly in the collection's
// root leaf `_r` (no lock holders or pending write-back), giving scan tests a
// stable membership baseline.
async fn seed_live_keys(tctx: &Tctx, keys: &[&[u8]]) {
    let path = test_root_path();
    let loaded = tctx
        .nodes
        .load_leaf(
            &path,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: std::collections::BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|e| (e.key.clone(), e))
        .collect();
    for (i, k) in keys.iter().enumerate() {
        let w = TxId::with_priority((i as u64) + 1, b"seed");
        entries.insert(
            k.to_vec(),
            LeafEntry::new(*k).with_current(CurrentState::External { writer: w }),
        );
    }
    let leaf = LeafBody::from_entries(entries.into_values());
    let mut edit = loaded.into_edit();
    edit.set_entries(leaf);
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
}

// Builds a read-only listing transaction's [`AccessSet`] from a fresh scan of the
// test collection, returning the scan's live keys alongside so a test can
// assert on the snapshot and later re-validate the same coverage.
async fn scan_accesses_for_range(
    tctx: &Tctx,
    range: ScanRange,
    writes: Vec<WriteAccess>,
) -> (AccessSet, Vec<Vec<u8>>) {
    let resolver = KeyResolver::new(
        TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(tctx.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let scan = resolver
        .scan_keys(&test_collection(), &range, &[], None, None)
        .await
        .unwrap();
    let keys = scan.keys().to_vec();
    let access = scan.into_access(test_collection(), range, Vec::new());
    let accesses = AccessSet::new(Vec::new(), writes, vec![access]);
    (accesses, keys)
}

async fn scan_accesses(tctx: &Tctx) -> (AccessSet, Vec<Vec<u8>>) {
    scan_accesses_for_range(tctx, ScanRange::all(), Vec::new()).await
}

#[tokio::test]
async fn opaque_scan_evidence_tracks_validation() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"c"]).await;

    let range = ScanRange::all();
    let resolver = KeyResolver::new(
        TreeRouter::new(tctx.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(tctx.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let result = resolver
        .scan_keys(&test_collection(), &range, &[], None, None)
        .await
        .unwrap();
    let accesses = AccessSet::new(
        Vec::new(),
        Vec::new(),
        vec![result.into_access(test_collection(), range, Vec::new())],
    );

    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "opaque evidence accepts its current membership"
    );

    commit_writes(&tm, vec![wa(&logical_key(b"b"), b"1")]).await;
    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        !tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "opaque evidence rejects a changed membership"
    );
}

// ADR-031 phantom prevention: a listing whose covered leaves are unchanged
// commits, but one whose leaf a concurrent create mutated (bumping the leaf
// generation) fails validation and must replay the body — so the create can never appear
// as a phantom inside an already-validated snapshot.
#[tokio::test]
async fn scan_detects_racing_create() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"c"]).await;

    let (accesses, keys) = scan_accesses(&tctx).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"c".to_vec()]);

    // No concurrent change: the listing validates and commits.
    tctx.locker.stats_and_reset();
    let mut h = begin_accesses(&tm, accesses.clone());
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();
    assert_eq!(tctx.locker.stats_and_reset().calls, 0);

    // A create between the scan and (re-)validation bumps the covered leaf.
    commit_writes(&tm, vec![wa(&logical_key(b"b"), b"1")]).await;

    let mut stale = begin_accesses(&tm, AccessSet::default());
    for failures in 1..=LOCKED_READS_AFTER {
        tm.reset(&mut stale, accesses.clone());
        assert_eq!(
            tm.commit(&mut stale).await.unwrap(),
            BodyDecision::ReplayBody
        );
        assert_eq!(
            stale.state.should_lock_reads(),
            failures == LOCKED_READS_AFTER,
            "scan body replays escalate to read locks at the bound"
        );
    }

    // The body replay computes a fresh page, then commits through locked commit.
    let (fresh, keys) = scan_accesses(&tctx).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    tm.reset(&mut stale, fresh);
    tctx.locker.stats_and_reset();
    tm.commit(&mut stale).await.unwrap();
    assert!(tctx.locker.stats_and_reset().calls >= 1);
    let record = tctx
        .tx_records
        .get_at(stale.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert!(record.locks.iter().any(|lock| matches!(
        lock,
        TxLock::Membership {
            typ: LockType::Read,
            ..
        }
    )));
    tm.end(&mut stale).await.unwrap();
}

#[tokio::test]
async fn scan_rechecks_pending_membership_holder_that_commits() {
    let (tm, tctx) = new_algo().await;
    let key_path = logical_key(b"new");
    let holder = TxId::with_priority(1, b"holder");
    tctx.tmon.begin_tx(&holder);
    let holder_data = AccessSet::new(Vec::new(), vec![wa(&key_path, b"value")], Vec::new());
    let locked = match tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&holder),
            &holder_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(locked) => locked,
        LockOutcome::Conflict => panic!("holder lock conflicted"),
        LockOutcome::LeafFull { .. } => panic!("holder leaf unexpectedly full"),
        LockOutcome::InDoubt => panic!("holder lock unexpectedly in doubt"),
    };

    // The scan observes the pending create as absent and records its
    // membership holder as a status dependency.
    let (scan, keys) = scan_accesses(&tctx).await;
    assert!(keys.is_empty());

    // Commit only the transaction record: membership_generation is unchanged
    // until write-back, so the dependency is what must reject validation.
    let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
    record.locks = locked.locked_paths();
    record.writes.push(TxWrite {
        key: key_path,
        value: Arc::from(b"value".as_slice()),
        deleted: false,
    });
    tctx.tmon.commit_tx(record).await.unwrap();

    let mut stale = begin_accesses(&tm, scan);
    assert_eq!(
        tm.commit(&mut stale).await.unwrap(),
        BodyDecision::ReplayBody
    );
}

#[tokio::test]
async fn scan_with_write_records_predicate_locks() {
    let (tm, tctx) = new_algo().await;
    let key_path = logical_key(b"a");
    seed_live_keys(&tctx, &[b"a"]).await;
    let (accesses, _) =
        scan_accesses_for_range(&tctx, ScanRange::all(), vec![wa(&key_path, b"updated")]).await;

    let mut handle = begin_accesses(&tm, accesses);
    tm.commit(&mut handle).await.unwrap();
    let record = tctx
        .tx_records
        .get_at(handle.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert!(record.locks.contains(&TxLock::Key {
        key: key_path,
        typ: LockType::Write,
    }));
    let leaf = LeafRef::root(test_collection());
    assert!(record.locks.contains(&TxLock::Membership {
        leaf,
        typ: LockType::Read,
    }));
}

#[tokio::test]
async fn limited_scan_retry_expands_its_locked_frontier() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"b", b"m", b"z"]).await;
    split_root_in_place(&tctx).await;

    let range = ScanRange {
        start: Vec::new(),
        start_exclusive: false,
        end: None,
        limit: Some(2),
    };
    let (stale, keys) = scan_accesses_for_range(
        &tctx,
        range.clone(),
        vec![wa(&logical_key(b"a"), b"updated")],
    )
    .await;
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(stale.range_scans()[0].frontier(), Some(b"b".as_slice()));

    // Removing the old frontier means the refreshed two-key page reaches
    // into S1. The first locked validation only owns S0 and must retry.
    commit_writes(&tm, vec![wdel(&logical_key(b"b"))]).await;
    let mut handle = begin_accesses(&tm, stale);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody
    );

    // The body replays while S0 stays locked. Its new frontier is `m`, so
    // the next validation adds S1 before committing.
    let (fresh, keys) =
        scan_accesses_for_range(&tctx, range, vec![wa(&logical_key(b"a"), b"updated")]).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"m".to_vec()]);
    assert_eq!(fresh.range_scans()[0].frontier(), Some(b"m".as_slice()));
    tm.reset(&mut handle, fresh);
    tm.commit(&mut handle).await.unwrap();

    let record = tctx
        .tx_records
        .get_at(handle.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    for node_id in [test_node_id(0), test_node_id(1)] {
        assert!(record.locks.contains(&TxLock::Membership {
            leaf: LeafRef::node(test_collection(), node_id),
            typ: LockType::Read,
        }));
    }
    tm.end(&mut handle).await.unwrap();
}

// ADR-032 phantom prevention: a delete bumps the covered leaf's membership
// generation, so an earlier scan fails re-validation.
#[tokio::test]
async fn scan_detects_racing_delete() {
    let (tm, tctx) = new_algo().await;
    let bp = logical_key(b"b");
    seed_live_keys(&tctx, &[b"a", b"b"]).await;

    let (accesses, keys) = scan_accesses(&tctx).await;
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);

    commit_writes(&tm, vec![wdel(&bp)]).await;

    let mut stale = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut stale).await.unwrap(),
        BodyDecision::ReplayBody
    );
}

// A pure split changes physical coverage but not logical membership. The
// fallback re-resolves the page and accepts it without a false retry.
#[tokio::test]
async fn scan_accepts_concurrent_split_with_unchanged_membership() {
    let (tm, tctx) = new_algo().await;
    seed_live_keys(&tctx, &[b"a", b"m"]).await;

    let (accesses, _keys) = scan_accesses(&tctx).await;

    // Grow the tree in place: rewrite `_r` from its single leaf into an index
    // root pointing at two fresh leaves (the shape the background
    // restructurer produces), so the covered leaf set is no longer just `_r`.
    split_root_in_place(&tctx).await;

    let mut stable = begin_accesses(&tm, accesses);
    tm.commit(&mut stable).await.unwrap();
    tm.end(&mut stable).await.unwrap();
}

#[tokio::test]
async fn locked_scan_uses_current_coverage_after_a_peer_split() {
    for insert in [false, true] {
        let (tm, tctx) =
            new_algo_from_backend_with_cache(Arc::new(MemoryBackend::new()), 1 << 20).await;
        commit_writes(
            &tm,
            vec![wa(&logical_key(b"a"), b"a0"), wa(&logical_key(b"m"), b"m0")],
        )
        .await;
        let (accesses, keys) = scan_accesses_for_range(
            &tctx,
            ScanRange::all(),
            vec![wa(&logical_key(b"a"), b"updated")],
        )
        .await;
        assert_eq!(keys, [b"a".to_vec(), b"m".to_vec()]);

        // The peer leaves this instance's cached root and the body's scan
        // coverage unchanged. Acquisition must discover both new leaves.
        let (peer, peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
        split_root_in_place(&peer_ctx).await;
        if insert {
            commit_writes(&peer, vec![wa(&logical_key(b"z"), b"new")]).await;
        }

        let mut handle = begin_accesses(&tm, accesses);
        assert_eq!(
            tm.commit(&mut handle).await.unwrap(),
            if insert {
                BodyDecision::ReplayBody
            } else {
                BodyDecision::ReturnOutcome
            },
            "logical scan validation must distinguish a split from a phantom"
        );
        if !insert {
            let observed = tctx
                .tx_records
                .get_at(handle.id(), Requirement::ANY)
                .await
                .unwrap();
            let record = observed.value().unwrap();
            for node_id in [test_node_id(0), test_node_id(1)] {
                assert!(record.locks.contains(&TxLock::Membership {
                    leaf: LeafRef::node(test_collection(), node_id),
                    typ: LockType::Read,
                }));
            }
        }
        tm.end(&mut handle).await.unwrap();
        let (value, _) = read_outcome(&tctx, &logical_key(b"a")).await.into_parts();
        assert_eq!(
            value.unwrap().value.as_ref(),
            if insert {
                b"a0".as_slice()
            } else {
                b"updated".as_slice()
            }
        );
    }
}

// ADR-032 says a split is caught by the covered-leaf-set change, not by the
// membership generation, which a split never bumps. The locked shortcut compares
// the exact observed leaf state instead of that generation, and a split rewrites
// the leaf it shrinks. So a create in the leaf a split produced — a leaf no
// coverage entry names — still forces logical re-resolution of the page.
#[tokio::test]
async fn locked_scan_detects_a_create_in_a_leaf_a_peer_split_produced() {
    use glassdb_storage::Node;
    let (tm, tctx) = new_algo().await;
    let (_, s1_id) = seed_two_leaf_tree(&tctx).await;

    // The write makes commit validate the scan while holding its own locks.
    let (accesses, keys) = scan_accesses_for_range(
        &tctx,
        ScanRange::all(),
        vec![wa(&logical_key(b"a"), b"updated")],
    )
    .await;
    assert_eq!(
        keys,
        vec![b"a".to_vec(), b"c".to_vec(), b"m".to_vec(), b"p".to_vec()]
    );

    // S1 keeps its path, so it stays in this transaction's lock cover; only
    // its state changes.
    let s2_id = split_upper_leaf(&tctx, &s1_id).await;

    // A peer then creates `z` in S2. It bumps only S2's membership generation,
    // which no coverage entry of the earlier scan carries.
    let (s2, s2_ver) = tctx
        .nodes
        .load_node(
            &test_collection(),
            &s2_id,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: Vec<LeafEntry> = s2.as_leaf().unwrap().entries().cloned().collect();
    let creator = TxId::with_priority(2, b"phantom");
    entries.push(LeafEntry::new(b"z").with_current(CurrentState::External { writer: creator }));
    let mut new_s2 = Node::leaf(LeafBody::from_entries(entries));
    new_s2.locks_mut().add_membership_writer(creator);
    new_s2.locks_mut().remove_membership_holder(&creator);
    tctx.nodes
        .store_node(&test_collection(), &s2_id, &new_s2, Some(&s2_ver))
        .await
        .unwrap();

    let mut handle = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody,
        "a create in the split's new leaf is a phantom the scan must not miss"
    );
    tm.end(&mut handle).await.unwrap();
}

// The lock CASes prove that the cached cover is current, so a commit with a
// warm cache reads no leaf, for any number of scanned leaves.
#[tokio::test]
async fn locked_scan_reads_no_leaf_from_a_warm_cache() {
    let (tm, tctx, log) = new_recording_algo_big_cache().await;
    seed_two_leaf_tree(&tctx).await;
    let (accesses, _) = scan_accesses_for_range(
        &tctx,
        ScanRange::all(),
        vec![wa(&logical_key(b"a"), b"updated")],
    )
    .await;
    assert_eq!(accesses.range_scans()[0].covered().len(), 2);

    log.lock().unwrap().clear();
    let mut handle = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    assert_eq!(leaf_reads(&log), (0, 0));
    assert_membership_read_locks(&tctx, &handle, &[test_node_id(0), test_node_id(1)]).await;
    tm.end(&mut handle).await.unwrap();
}

// The cached cover misses the leaf of a peer split. The commit must still
// lock that leaf, or a create in it could commit unseen after the validation.
#[tokio::test]
async fn locked_scan_locks_a_leaf_that_the_cached_cover_misses() {
    let (tm, tctx) =
        new_algo_from_backend_with_cache(Arc::new(MemoryBackend::new()), 1 << 20).await;
    let (s0_id, s1_id) = seed_two_leaf_tree(&tctx).await;
    let (accesses, _) = scan_accesses_for_range(
        &tctx,
        ScanRange::all(),
        vec![wa(&logical_key(b"a"), b"updated")],
    )
    .await;

    let (_peer, peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
    let s2_id = split_upper_leaf(&peer_ctx, &s1_id).await;
    let (cached, _) = tctx
        .nodes
        .load_node(&test_collection(), &s1_id, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(cached.right_sibling(), None, "the cache hides the split");

    let mut handle = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    assert_membership_read_locks(&tctx, &handle, &[s0_id, s1_id, s2_id]).await;
    tm.end(&mut handle).await.unwrap();
}

// The cached index shows a leaf of a peer split, but the cached left leaf does
// not. A key lock then covers the new leaf, but it does not protect the scan.
#[tokio::test]
async fn locked_scan_locks_a_missed_leaf_that_has_a_key_lock() {
    use glassdb_storage::{IndexNode, Node};
    let (tm, tctx) =
        new_algo_from_backend_with_cache(Arc::new(MemoryBackend::new()), 1 << 20).await;
    let (s0_id, s1_id) = seed_two_leaf_tree(&tctx).await;
    let (accesses, _) = scan_accesses_for_range(
        &tctx,
        ScanRange::all(),
        vec![wa(&logical_key(b"p"), b"updated")],
    )
    .await;

    let (_peer, peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
    let s2_id = split_upper_leaf(&peer_ctx, &s1_id).await;
    let fresh = Requirement::after(tctx.timeline.currentness_barrier());
    let (_, root) = tctx
        .nodes
        .load_root(&test_collection(), fresh)
        .await
        .unwrap();
    let index = Node::index(IndexNode::from_children([
        (b"".to_vec(), s0_id),
        (b"m".to_vec(), s1_id),
        (b"p".to_vec(), s2_id),
    ]));
    let stored = tctx
        .nodes
        .store_root(&test_collection(), &index, &root)
        .await;
    assert!(stored.unwrap());
    let (cached, _) = tctx
        .nodes
        .load_node(&test_collection(), &s1_id, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(cached.right_sibling(), None, "the cache hides the split");

    let mut handle = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    assert_membership_read_locks(&tctx, &handle, &[s0_id, s1_id, s2_id]).await;
    tm.end(&mut handle).await.unwrap();
}

// A leaf that serial acquisition finds after it locked the others would break
// its lock order (ADR-065). So it must find a leaf of a peer split first.
#[tokio::test]
async fn serial_acquisition_finds_a_hidden_leaf_before_it_locks() {
    let (_tm, tctx) =
        new_algo_from_backend_with_cache(Arc::new(MemoryBackend::new()), 1 << 20).await;
    let (_, s1_id) = seed_two_leaf_tree(&tctx).await;
    let (accesses, _) = scan_accesses(&tctx).await;
    let (_peer, peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
    let s2_id = split_upper_leaf(&peer_ctx, &s1_id).await;

    let id = TxId::with_priority(3, b"serial");
    tctx.tmon.begin_tx(&id);
    let requirement = Requirement::after(tctx.timeline.currentness_barrier());
    let outcome = tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&id),
            &accesses,
            true,
            requirement,
        )
        .await
        .unwrap();
    let LockOutcome::Locked(locked) = outcome else {
        panic!("one serial pass must lock the whole cover");
    };
    assert!(locked.locked_paths().contains(&TxLock::Membership {
        leaf: LeafRef::node(test_collection(), s2_id),
        typ: LockType::Read,
    }));
}

// ADR-032 boundary protection: on a multi-leaf tree a full scan covers every
// leaf including the endpoints, so a membership change in the final leaf
// invalidates the scan.
#[tokio::test]
async fn scan_detects_boundary_membership_change() {
    let (tm, tctx) = new_algo().await;
    let (_, s1_id) = seed_two_leaf_tree(&tctx).await;

    let (accesses, keys) = scan_accesses(&tctx).await;
    assert_eq!(
        keys,
        vec![b"a".to_vec(), b"c".to_vec(), b"m".to_vec(), b"p".to_vec()]
    );

    // Append a key past the current maximum: it lands in the last covered
    // leaf S1, bumping its membership generation.
    let (s1, s1_observation) = tctx
        .nodes
        .load_node(
            &test_collection(),
            &s1_id,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: Vec<LeafEntry> = s1.as_leaf().unwrap().entries().cloned().collect();
    entries.push(LeafEntry::new(b"z").with_current(CurrentState::External {
        writer: TxId::with_priority(2, b"boundary"),
    }));
    let mut new_s1 = Node::leaf(LeafBody::from_entries(entries));
    let membership_writer = TxId::with_priority(2, b"membership");
    new_s1.locks_mut().add_membership_writer(membership_writer);
    new_s1
        .locks_mut()
        .remove_membership_holder(&membership_writer);
    tctx.nodes
        .store_node(&test_collection(), &s1_id, &new_s1, Some(&s1_observation))
        .await
        .unwrap();

    let mut stale = begin_accesses(&tm, accesses);
    assert_eq!(
        tm.commit(&mut stale).await.unwrap(),
        BodyDecision::ReplayBody
    );
}

// Asserts that the committed record lists a membership read lock on each node.
async fn assert_membership_read_locks(tctx: &Tctx, handle: &Handle, nodes: &[NodeId]) {
    let observed = tctx
        .tx_records
        .get_at(handle.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = observed.value().unwrap();
    for node_id in nodes {
        assert!(record.locks.contains(&TxLock::Membership {
            leaf: LeafRef::node(test_collection(), *node_id),
            typ: LockType::Read,
        }));
    }
}

// Splits the leaf S1(m,p) of `seed_two_leaf_tree` into S1(m | high "p") ->
// S2(p), and returns the ID of S2. The parent separator lags (ADR-031), so
// only the right link leads to S2.
async fn split_upper_leaf(tctx: &Tctx, s1_id: &NodeId) -> NodeId {
    use glassdb_storage::Node;
    let s2_id = test_node_id(2);
    let entry = |key: &[u8]| {
        LeafEntry::new(key).with_current(CurrentState::External {
            writer: TxId::with_priority(1, b"seed"),
        })
    };
    let (_, s1_observation) = tctx
        .nodes
        .load_node(
            &test_collection(),
            s1_id,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let s2 = Node::leaf(LeafBody::from_entries([entry(b"p")]));
    let s1 = Node::leaf(LeafBody::from_entries([entry(b"m")]))
        .with_high_key(Some(b"p".to_vec()))
        .with_right_sibling(Some(s2_id));
    for (id, node, expected) in [(&s2_id, &s2, None), (s1_id, &s1, Some(&s1_observation))] {
        let stored = tctx
            .nodes
            .store_node(&test_collection(), id, node, expected)
            .await
            .unwrap();
        assert!(stored, "the split CAS must win");
    }
    s2_id
}

// Replaces the test collection's root leaf with a two-level tree: an index
// root over S0(a,c | high "m") -> S1(m,p), chained by right-sibling.
// Returns both leaf IDs.
async fn seed_two_leaf_tree(tctx: &Tctx) -> (NodeId, NodeId) {
    use glassdb_storage::{IndexNode, Node};
    let s0_id = test_node_id(0);
    let s1_id = test_node_id(1);

    let leaf = |ks: &[&[u8]], high: Option<&[u8]>, right: Option<NodeId>| {
        Node::leaf(LeafBody::from_entries(ks.iter().map(|k| {
            LeafEntry::new(*k).with_current(CurrentState::External {
                writer: TxId::with_priority(1, b"seed"),
            })
        })))
        .with_high_key(high.map(<[u8]>::to_vec))
        .with_right_sibling(right)
    };
    tctx.nodes
        .store_node(
            &test_collection(),
            &s0_id,
            &leaf(&[b"a", b"c"], Some(b"m"), Some(s1_id)),
            None,
        )
        .await
        .unwrap();
    tctx.nodes
        .store_node(
            &test_collection(),
            &s1_id,
            &leaf(&[b"m", b"p"], None, None),
            None,
        )
        .await
        .unwrap();
    let root = Node::index(IndexNode::from_children([
        (b"".to_vec(), s0_id),
        (b"m".to_vec(), s1_id),
    ]));
    let cur = tctx
        .nodes
        .load_leaf(
            &test_root_path(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    tctx.nodes
        .store_root(&test_collection(), &root, cur.observation())
        .await
        .unwrap();
    (s0_id, s1_id)
}

// Rewrites the test collection's root `_r` (a single leaf holding `a`,`m`)
// into a two-level tree: an index root over leaf `S0` (a) and `S1` (m),
// chained by right-sibling. A CAS on `_r` makes this the topology-growth
// linearization point, mirroring the in-place root split (ADR-031).
async fn split_root_in_place(tctx: &Tctx) {
    use glassdb_storage::{IndexNode, Node};
    let s0_id = test_node_id(0);
    let s1_id = test_node_id(1);

    let loaded = tctx
        .nodes
        .load_leaf(
            &test_root_path(),
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let entries: Vec<LeafEntry> = loaded.entries().entries().cloned().collect();
    let (lower, upper): (Vec<_>, Vec<_>) = entries
        .into_iter()
        .partition(|e| e.key.as_slice() < b"m".as_slice());

    let s0 = Node::leaf(LeafBody::from_entries(lower))
        .with_high_key(Some(b"m".to_vec()))
        .with_right_sibling(Some(s1_id));
    tctx.nodes
        .store_node(&test_collection(), &s0_id, &s0, None)
        .await
        .unwrap();
    let s1 = Node::leaf(LeafBody::from_entries(upper));
    tctx.nodes
        .store_node(&test_collection(), &s1_id, &s1, None)
        .await
        .unwrap();

    let root = Node::index(IndexNode::from_children([
        (b"".to_vec(), s0_id),
        (b"m".to_vec(), s1_id),
    ]));
    assert!(
        tctx.nodes
            .store_root(&test_collection(), &root, loaded.observation())
            .await
            .unwrap(),
        "root split CAS must win"
    );
}
