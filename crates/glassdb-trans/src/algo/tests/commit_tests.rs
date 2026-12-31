use super::*;

async fn new_algo_with_policy(policy: NodeSizePolicy) -> (Algo, Tctx) {
    new_algo_from_backend_with_cache_and_policy(Arc::new(MemoryBackend::new()), 1024, policy).await
}

#[tokio::test]
async fn direct_write_new() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    let val = b"v";

    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, val)], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    let tid = *h.id();
    tm.end(&mut h).await.unwrap();

    let status = tctx
        .tx_records
        .commit_status_at(&tid, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(status.status(), None);
    assert!(
        matches!(
            tctx.tx_records.get_at(&tid, Requirement::ANY).await,
            Err(StorageError::NotFound)
        ),
        "a direct create has no transaction record"
    );

    // The leaf entry points at the committed writer and the lock is gone.
    let e = entry(&tctx, b"k").await.unwrap();
    assert_eq!(e.current.writer(), Some(&tid));
    assert!(e.lock_holders().is_empty());
}

// Regression (review 1.1 / ADR-022): the committed transaction record must
// record its full lock set, not just its writes, so the GC check
// and lock pruning operate on real records. A transaction that reads one
// key and creates another records both key locks plus the leaf's structural
// gate and membership scopes (ADR-032).
#[tokio::test]
async fn commit_records_locks() {
    let (tm, tctx) = new_algo().await;
    let readp = logical_key(b"r");
    let writep = logical_key(b"w");

    // Seed the read key so it resolves to a committed value.
    commit_writes(&tm, vec![wa(&readp, b"seed")]).await;

    let r = do_read(&tctx, &readp).await;
    let external = vec![b'v'; InlinePolicy::default().max_value_bytes + 1];
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(vec![r], vec![wa(&writep, &external)], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    let tid = *h.id();
    tm.end(&mut h).await.unwrap();

    let record = tctx
        .tx_records
        .get_at(&tid, Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    assert!(record.locks.contains(&TxLock::Key {
        key: readp,
        typ: LockType::Read,
    }));
    assert!(record.locks.contains(&TxLock::Key {
        key: writep,
        typ: LockType::Write,
    }));
    let leaf = LeafRef::root(test_collection());
    assert!(record.locks.contains(&TxLock::Membership {
        leaf,
        typ: LockType::Write,
    }));
}

#[tokio::test]
async fn committed_manifest_preserves_prepared_roots_from_earlier_body_runs() {
    let (tm, tctx) = new_algo().await;
    let earlier = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([1; 16]));
    let active = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([2; 16]));
    let earlier_accesses = CatalogAccesses {
        reads: Vec::new(),
        changes: vec![CollectionChange {
            parent: test_collection(),
            name: CollectionName::new("earlier").unwrap(),
            collection: earlier.clone(),
            expected: None,
            op: CollectionOp::Create,
        }],
        missing_collection: false,
    };
    let active_accesses = CatalogAccesses {
        reads: Vec::new(),
        changes: vec![CollectionChange {
            parent: test_collection(),
            name: CollectionName::new("active").unwrap(),
            collection: active.clone(),
            expected: None,
            op: CollectionOp::Create,
        }],
        missing_collection: false,
    };
    let mut handle = tm.begin(AccessSet::default(), earlier_accesses);
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    handle.collections.replace_accesses(active_accesses);
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    let id = *handle.id();
    tctx.tmon.begin_tx(&id);

    commit_record(&tctx, &handle).await;

    let record = tctx.tx_records.get_at(&id, Requirement::ANY).await.unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.prepared_collections, vec![earlier, active.clone()]);
    assert_eq!(record.collection_changes.len(), 1);
    assert_eq!(record.collection_changes[0].collection, active);
}

#[tokio::test]
async fn pending_collection_manifest_update_preserves_existing_locks() {
    let (tm, tctx) = new_algo().await;
    let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    let handle = tm.begin(
        AccessSet::default(),
        CatalogAccesses {
            reads: Vec::new(),
            changes: vec![CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("created").unwrap(),
                collection: created.clone(),
                expected: None,
                op: CollectionOp::Create,
            }],
            missing_collection: false,
        },
    );
    let id = *handle.id();
    let lock = TxLock::TopologyParticipant {
        collection: test_collection(),
    };
    tctx.tmon
        .begin_persisted_tx(
            &id,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();

    tm.collection_commit
        .persist_manifest(&id, false, &handle.collections)
        .await
        .unwrap();

    let record = tctx.tx_records.get_at(&id, Requirement::ANY).await.unwrap();
    let record = record.value().unwrap();
    assert_eq!(record.status, TxCommitStatus::Pending);
    assert_eq!(record.locks, vec![lock]);
    assert_eq!(record.collection_changes.len(), 1);
    assert_eq!(record.collection_changes[0].collection, created.clone());
    assert_eq!(record.prepared_collections, vec![created]);
}

#[tokio::test]
async fn end_preserves_prepared_collection_when_commit_won() {
    let (tm, tctx) = new_algo().await;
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
    let id = *handle.id();
    tctx.tmon.begin_tx(&id);
    engage(&tctx, &mut handle);
    commit_record(&tctx, &handle).await;

    tm.end(&mut handle).await.unwrap();

    tctx.records
        .load_record(&prepared, Requirement::ANY)
        .await
        .expect("committed collection record must survive cleanup");
    tctx.nodes
        .load_root(&prepared, Requirement::ANY)
        .await
        .expect("committed collection tree root must survive cleanup");
}

#[tokio::test]
async fn a_replayed_body_clears_a_discarded_partial_drop() {
    let (tm, tctx) = new_algo().await;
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
    let id = *handle.id();
    tctx.tmon.begin_tx(&id);
    engage(&tctx, &mut handle);
    tm.collection_commit
        .fence(&id, &mut handle.collections)
        .await
        .unwrap();
    handle
        .collections
        .replace_accesses(CatalogAccesses::default());

    tm.commit(&mut handle).await.unwrap();

    let (root, _) = tctx
        .nodes
        .load_root(
            &dropped,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(root.locks().drop_intent(), None);
    let (record, _) = tctx
        .records
        .load_record(&dropped, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(record.topology_freeze(), None);
    tm.end(&mut handle).await.unwrap();
}

#[tokio::test]
async fn read_then_write_round_trips() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    let h = commit_writes(&tm, vec![wa(&keyp, b"init")]).await;
    let _ = h;

    let r = do_read(&tctx, &keyp).await;
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(vec![r], vec![wa(&keyp, b"v2")], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();

    let r = do_read(&tctx, &keyp).await;
    assert!(r.validates(Some(h.id()), 0));
}

// A database can contain an unsafe singleton written by an older database instance or
// admitted under a former policy. While a transaction holds a lock on it, the
// singleton can still get smaller, so a create next to it waits for capacity. If
// capacity remains unavailable while the restructurer cannot relieve it, lock
// acquisition must report the bounded wait instead of retrying forever.
#[tokio::test(start_paused = true)]
async fn leaf_capacity_retry_episode_is_bounded() {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(384)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let (tm, tctx) = new_algo_with_policy(policy).await;

    let mut low = 0;
    let mut high = policy.content_limit() + 1;
    while low + 1 < high {
        let middle = low + (high - low) / 2;
        if policy.key_fits(&vec![b'a'; middle]) {
            low = middle;
        } else {
            high = middle;
        }
    }
    let first = vec![b'a'; low];
    let second = vec![b'z'; low];
    assert!(policy.key_fits(&first));
    assert!(policy.key_fits(&second));

    let writer = TxId::with_priority(1, b"old");
    let creator = TxId::with_priority(2, b"new");
    let mut create_entry = LeafEntry::new(second.clone());
    create_entry.replace_create_lock(creator);
    // The holder never ends, so the lock stays for the whole test.
    let unsafe_entry = |value_len| {
        let mut entry = LeafEntry::new(first.clone()).with_current(CurrentState::Inline {
            writer,
            value: Arc::from(vec![b'v'; value_len]),
        });
        entry.replace_write_lock(TxId::with_priority(1, b"holder"));
        entry
    };
    // The value is the shortest one with which the accepted second key
    // gets LeafFull.
    let value_len = (0..)
        .find(|&len| {
            Node::leaf(LeafBody::from_entries([
                unsafe_entry(len),
                create_entry.clone(),
            ]))
            .content_encoded_len()
                > policy.content_limit()
        })
        .unwrap();
    let unsafe_entry = unsafe_entry(value_len);
    assert!(!policy.entry_fits_split_budget(&unsafe_entry));
    assert!(
        Node::leaf(LeafBody::from_entries([unsafe_entry.clone()])).encoded_len()
            <= policy.node_max_bytes(),
        "the grandfathered singleton itself must remain storable"
    );

    let path = test_root_path();
    let loaded = tctx
        .nodes
        .load_leaf(
            &path,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([unsafe_entry]));
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());

    let key = logical_key(&second);
    let mut handle = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&key, b"value")], Vec::new()),
    );
    let started = rt::Instant::now();
    let error = tokio::time::timeout(
        MAX_LEAF_FULL_WAIT + Duration::from_secs(10),
        tm.commit(&mut handle),
    )
    .await
    .expect("the unchanged full leaf must produce a final result")
    .unwrap_err();
    assert!(
        started.elapsed() >= MAX_LEAF_FULL_WAIT,
        "the error must come after the bounded wait"
    );
    assert!(
        matches!(error, TransError::Other { .. }),
        "expected a stalled-capacity error, got {error:?}"
    );
    tm.end(&mut handle).await.unwrap();
}

#[tokio::test]
async fn a_key_that_no_node_can_hold_is_rejected_before_any_write() {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(384)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let (tm, tctx) = new_algo_with_policy(policy).await;
    let oversized = vec![b'a'; policy.content_limit()];
    assert!(!policy.key_fits(&oversized));

    let mut handle = begin_accesses(
        &tm,
        AccessSet::new(
            Vec::new(),
            vec![wa(&logical_key(&oversized), b"value")],
            Vec::new(),
        ),
    );
    let error = tm.commit(&mut handle).await.unwrap_err();
    assert!(
        matches!(error, TransError::InvalidInput(_)),
        "expected InvalidInput, got {error:?}"
    );
    let id = *handle.id();
    tm.end(&mut handle).await.unwrap();
    assert!(entry(&tctx, &oversized).await.is_none());
    // The key is rejected before the transaction writes anything.
    let record = tctx
        .tx_records
        .commit_status_at(&id, Requirement::ANY)
        .await
        .unwrap();
    assert!(
        record.observation.is_absent(),
        "the rejected transaction wrote its record"
    );
}

// Transaction nodes use two symbols from the same alphabet as path type
// markers. In particular, a transaction can live under `/_t/_/n/`; path
// substring checks would mistake its object create for a standalone-node
// write and make commit-path counts depend on random transaction entropy.
#[test]
fn write_counts_parses_transaction_prefix_named_like_node() {
    let id = TxId::with_priority(0, &[0x97, 0x30]);
    let path = ObjectPath::Transaction {
        db_prefix: test_db_prefix(),
        id,
    }
    .to_string();
    assert!(path.contains("/_t/_/n/"), "test id mapped to {path:?}");
    let log = Arc::new(std::sync::Mutex::new(vec![OpRecord {
        op: "write_if_not_exists",
        path,
        args: Vec::new(),
    }]));

    let counts = write_counts(&log);
    assert_eq!(counts.leaf, 0);
    assert_eq!(counts.tx, 1);
}

#[tokio::test]
async fn locked_rw_commit_reuses_cached_leaf() {
    let (tm, tctx, log) = new_recording_algo_big_cache().await;
    let key = logical_key(b"key");
    commit_writes(&tm, vec![wa(&key, b"initial")]).await;
    let read = do_read(&tctx, &key).await;
    // This value requires locked commit, including lock acquisition,
    // post-lock validation, and write-back.
    let value = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    let mut handle = begin_accesses(
        &tm,
        AccessSet::new(vec![read], vec![wa(&key, &value)], Vec::new()),
    );

    log.lock().unwrap().clear();
    assert_eq!(
        tm.commit(&mut handle).await.unwrap(),
        BodyDecision::ReturnOutcome
    );
    tm.end(&mut handle).await.unwrap();
    let writes = write_counts(&log);
    assert_eq!(writes.leaf, 2);
    assert_eq!(writes.tx, 1);
    assert_eq!(leaf_reads(&log), (0, 0));
    let (actual, _) = read_outcome(&tctx, &key).await.into_parts();
    assert_eq!(actual.unwrap().value.as_ref(), value);
}

#[tokio::test]
async fn delete_round_trips() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
    let r = do_read(&tctx, &keyp).await;
    let mut h = begin_accesses(&tm, AccessSet::new(vec![r], vec![wdel(&keyp)], Vec::new()));
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();

    let e = entry(&tctx, b"k").await.unwrap();
    assert!(e.current.is_tombstone());
    let r = do_read(&tctx, &keyp).await;
    assert!(r.validates(Some(h.id()), 0));
}

#[tokio::test]
async fn multi_key_commit() {
    let (tm, tctx) = new_algo().await;
    let k1 = logical_key(b"k1");
    let k2 = logical_key(b"k2");

    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&k1, b"v1"), wa(&k2, b"v2")], Vec::new()),
    );
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();

    assert!(entry(&tctx, b"k1").await.unwrap().exists());
    assert!(entry(&tctx, b"k2").await.unwrap().exists());
}

// Instance `b` caches the absence of five collections, and instance `a`
// then creates them. A commit, a point read, a scan, and a commit with a scan
// on `b` read past the cached absence, so they do not report a dropped collection.
#[tokio::test]
async fn transaction_path_reads_past_a_cached_absence() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    // The cache must keep the absences.
    let (algo, b) = new_algo_from_backend_with_cache(backend.clone(), 1 << 20).await;
    let collection = |byte| CollectionAddress::new(TEST_DB, CollectionId::from_bytes([byte; 16]));
    let (written, written_twice, read, scanned) =
        (collection(7), collection(8), collection(9), collection(10));
    let locked = collection(11);
    let all = [&written, &written_twice, &read, &scanned, &locked];
    for collection in all {
        assert!(matches!(
            b.records.load_record(collection, Requirement::ANY).await,
            Err(StorageError::NotFound)
        ));
        let root = b
            .nodes
            .reads()
            .load_root_state(collection, Requirement::ANY)
            .await;
        assert!(root.unwrap().is_absent());
    }
    let (_creator, a) = new_algo_from_backend(backend).await;
    for collection in all {
        let record = CollectionRecord::new();
        assert!(a.records.create_record(collection, &record).await.unwrap());
        let root = Node::leaf(LeafBody::new());
        assert!(a.nodes.create_root(collection, &root).await.unwrap());
    }

    commit_writes(
        &algo,
        vec![wa(&LogicalKey::new(written.clone(), b"k"), b"v")],
    )
    .await;
    commit_writes(
        &algo,
        vec![
            wa(&LogicalKey::new(written_twice.clone(), b"k1"), b"v"),
            wa(&LogicalKey::new(written_twice, b"k2"), b"v"),
        ],
    )
    .await;
    let outcome = read_outcome(&b, &LogicalKey::new(read, b"k")).await;
    assert!(outcome.value.is_none());
    let resolver = KeyResolver::new(
        TreeRouter::new(b.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(b.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let state = CollectionStateResolver::new(
        b.records.clone(),
        b.tx_records.clone(),
        b.timeline.clone(),
        b.tmon.clone(),
        b.marks.clone(),
        RetrySchedule::default(),
    );
    let catalog = CollectionCatalog::new(state, b.timeline.clone());
    let body = crate::reader::BodyReader::new(
        resolver,
        catalog,
        b.timeline.clone(),
        RetrySchedule::default(),
    );
    body.scan(&scanned, &ScanRange::all(), &[]).await.unwrap();

    // The scan of `a` leaves the absence in the cache of `b`.
    let resolver = KeyResolver::new(
        TreeRouter::new(a.nodes.clone(), std::num::NonZeroUsize::MIN),
        KeyStateResolver::new(a.tmon.clone()),
        std::num::NonZeroUsize::MIN,
    );
    let scan = resolver
        .scan_keys(&locked, &ScanRange::all(), &[], None, None)
        .await
        .unwrap()
        .into_access(locked, ScanRange::all(), Vec::new());
    let write = wa(&LogicalKey::new(written, b"k"), b"v2");
    commit_access(&algo, AccessSet::new(Vec::new(), vec![write], vec![scan])).await;
}

// A lock on an existing key can also find no room in its leaf, and a leaf can
// stay full. The transaction then ends after the bounded wait for capacity.
#[tokio::test(start_paused = true)]
async fn an_overwrite_in_a_leaf_that_stays_full_fails_after_a_bounded_wait() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (seeder, _seeder_ctx) = new_algo_from_backend(backend.clone()).await;
    let keys: Vec<_> = (b'a'..=b'l').map(|byte| logical_key(&[byte; 40])).collect();
    commit_writes(&seeder, keys.iter().map(|key| wa(key, b"v1")).collect()).await;

    // The keys of the leaf are over this hard cap, and no restructurer runs.
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(64)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let (algo, _ctx) = new_algo_from_backend_with_cache_and_policy(backend, 1 << 20, policy).await;
    let accesses = AccessSet::new(Vec::new(), vec![wa(&keys[0], b"v2")], Vec::new());
    let mut handle = begin_accesses(&algo, accesses);

    let error = tokio::time::timeout(2 * MAX_LEAF_FULL_WAIT, algo.commit(&mut handle))
        .await
        .expect("the wait for capacity has a bound")
        .unwrap_err();
    assert!(matches!(error, TransError::Other { .. }), "{error:?}");
    algo.end(&mut handle).await.unwrap();
}

// ADR-135: the split of a full leaf can wait for a transaction that waits for
// a lock of the writer. So the writer holds no locks while it waits.
#[tokio::test(start_paused = true)]
async fn a_writer_that_waits_for_a_full_leaf_holds_no_locks() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (seeder, ctx) = new_algo_from_backend(backend.clone()).await;
    let other = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]));
    assert!(
        ctx.records
            .create_record(&other, &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        ctx.nodes
            .create_root(&other, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let keys: Vec<_> = (b'a'..=b'l').map(|byte| logical_key(&[byte; 40])).collect();
    commit_writes(&seeder, keys.iter().map(|key| wa(key, b"v1")).collect()).await;

    // The keys of the leaf are over this hard cap, and no restructurer runs.
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(64)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let (algo, _ctx) = new_algo_from_backend_with_cache_and_policy(backend, 1 << 20, policy).await;
    let shared = LogicalKey::new(other, b"k");
    let accesses = AccessSet::new(
        Vec::new(),
        vec![wa(&keys[0], b"v2"), wa(&shared, b"older")],
        Vec::new(),
    );
    let mut handle = begin_accesses(&algo, accesses);
    let older = async {
        let error = algo.commit(&mut handle).await.unwrap_err();
        assert!(matches!(error, TransError::Other { .. }), "{error:?}");
        algo.end(&mut handle).await.unwrap();
    };
    let younger = async {
        rt::sleep(Duration::from_secs(5)).await;
        let started = rt::Instant::now();
        commit_writes(&seeder, vec![wa(&shared, b"younger")]).await;
        started.elapsed()
    };
    let ((), waited) = tokio::time::timeout(2 * MAX_LEAF_FULL_WAIT, async {
        tokio::join!(older, younger)
    })
    .await
    .expect("the wait for capacity has a bound");

    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
}
