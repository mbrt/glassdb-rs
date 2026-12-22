use super::*;

#[tokio::test]
async fn renewed_identity_keeps_accesses_without_old_physical_resources() {
    let mut config = test_engine_config(1024, NodeSizePolicy::default());
    config.set_collection_reservation_limit(1);
    let (tm, tctx) = new_algo_from_config(Arc::new(MemoryBackend::new()), config, false).await;
    let created = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([1; 16]));
    let dropped = CollectionAddress::new(TEST_DB, CollectionId::from_bytes([2; 16]));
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
    let accesses = CatalogAccesses {
        reads: Vec::new(),
        changes: vec![
            CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("created").unwrap(),
                collection: created.clone(),
                expected: None,
                op: CollectionOp::Create,
            },
            CollectionChange {
                parent: test_collection(),
                name: CollectionName::new("dropped").unwrap(),
                collection: dropped.clone(),
                expected: Some(dropped.id()),
                op: CollectionOp::Drop,
            },
        ],
        missing_collection: false,
    };
    let mut handle = tm.begin(AccessSet::default(), accesses.clone());
    let id = *handle.id();
    tm.mon.begin_tx(&id);
    handle.engage(tm.locker.admit_outside_limit(handle.id()));
    tm.collection_commit
        .prepare(&mut handle.collections)
        .await
        .unwrap();
    tm.collection_commit
        .fence(&id, &mut handle.collections)
        .await
        .unwrap();
    let parent = test_collection();
    let child = CollectionName::new("child").unwrap();
    let retired_reservations = handle.collection_reservations();
    let old_id = retired_reservations.reserve(&parent, &child).unwrap();
    // A won commit point leaves the physical resources in the handle, so
    // only the renewal can drop them.
    tm.commit_writes(
        &AccessSet::default(),
        &handle.collections,
        Vec::new(),
        &id,
        None,
    )
    .await
    .unwrap();
    tm.end(&mut handle).await.unwrap();

    handle.renew();

    let reservations = handle.collection_reservations();
    assert_ne!(reservations.reserve(&parent, &child).unwrap(), old_id);
    assert_eq!(
        retired_reservations.reserve(&parent, &child).unwrap(),
        old_id
    );
    let other = CollectionName::new("other").unwrap();
    for reservations in [retired_reservations, reservations] {
        assert_eq!(reservations.reserve(&parent, &other).unwrap_err().limit, 1);
    }
    let kept = |accesses: &CatalogAccesses| {
        accesses
            .changes
            .iter()
            .map(|change| (change.collection.clone(), change.op))
            .collect::<Vec<_>>()
    };
    assert_eq!(kept(handle.collections.accesses()), kept(&accesses));
    // No `Handle` method shows the drop-intent targets, and the cleanup
    // after a commit reclaims every target that is left.
    tm.collection_commit
        .finish_committed(&handle.collections.obsolete())
        .await;
    tctx.records
        .load_record(&dropped, Requirement::ANY)
        .await
        .expect("the renewed identity must not reclaim the old drop target");

    // An abort of the renewed identity must not roll back the physical
    // resources of the retired identity.
    let renewed = *handle.id();
    tm.mon.begin_tx(&renewed);
    handle.engage(tm.locker.admit_outside_limit(handle.id()));
    tm.end(&mut handle).await.unwrap();
    tctx.records
        .load_record(&created, Requirement::ANY)
        .await
        .expect("the renewed identity must not reclaim the old prepared collection");
}

// ADR-065: a timed-out parallel acquisition asks its owner to make the old
// identity durably abort-side before it renews for serial acquisition.
#[tokio::test(start_paused = true)]
async fn deadlock_timeout_renews_before_serial_acquisition() {
    use crate::tlocker::LockOutcome;
    use std::time::Duration;
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    // An older holder takes the key's write lock and does not finalize.
    let holder = TxId::with_priority(0, b"holder");
    tctx.tmon.begin_tx(&holder);
    let held = tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&holder),
            &AccessSet::new(Vec::new(), vec![wa(&keyp, b"h")], Vec::new()),
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(
        matches!(held, LockOutcome::Locked(_)),
        "older holder should acquire its lock"
    );

    // A younger transaction wants the same key; it cannot wound the holder.
    // Drive its commit concurrently so we can observe it parked waiting.
    let mut h = begin_accesses(
        &tm,
        AccessSet::new(Vec::new(), vec![wa(&keyp, b"a")], Vec::new()),
    );
    let id_before = *h.id();
    let tm2 = tm.clone();
    let committing = tokio::spawn(async move {
        let res = tm2.commit(&mut h).await;
        (h, res)
    });

    // The parallel wait times out. The algorithm retires the old identity
    // and continues under a renewed identity with serial acquisition.
    rt::sleep(MAX_DEADLOCK_TIMEOUT + Duration::from_secs(1)).await;
    assert!(!committing.is_finished());

    let old_status = tctx
        .tx_records
        .commit_status_at(&id_before, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(old_status.status(), Some(TxCommitStatus::Wounded));

    // The replacement commits after the older holder becomes abort-side.
    tctx.tmon.abort_owned_tx(&holder).await.unwrap();
    let (mut h, res) = committing.await.unwrap();
    assert_eq!(
        res.expect("renewed identity commits once the holder releases"),
        BodyDecision::ReturnOutcome
    );
    let renewed_id = *h.id();
    assert_ne!(renewed_id, id_before);
    assert!(!renewed_id.older(&id_before));
    assert!(!id_before.older(&renewed_id));
    assert_eq!(*h.id(), renewed_id);
    tm.end(&mut h).await.unwrap();
}

/// Controls a hook that makes a bounded number of leaf CASes miss.
struct FlakyCas {
    path: String,
    armed: std::sync::atomic::AtomicBool,
    remaining: std::sync::atomic::AtomicUsize,
    attempts: std::sync::Mutex<Vec<rt::Instant>>,
}

impl FlakyCas {
    fn wrap(inner: Arc<dyn Backend>, path: String, budget: usize) -> (Arc<HookBackend>, Arc<Self>) {
        let flaky = Arc::new(Self {
            path,
            armed: std::sync::atomic::AtomicBool::new(false),
            remaining: std::sync::atomic::AtomicUsize::new(budget),
            attempts: std::sync::Mutex::new(Vec::new()),
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let flaky = flaky.clone();
            move |op| {
                use std::sync::atomic::Ordering::SeqCst;
                let targeted = match op {
                    BackendOp::WriteIf { path, value, .. } if path == &flaky.path => {
                        Node::decode(value)
                            .ok()
                            .and_then(|node| node.as_leaf().cloned())
                            .is_some_and(|leaf| {
                                leaf.entries().any(|entry| !entry.lock_holders().is_empty())
                            })
                    }
                    _ => false,
                };
                let armed = targeted && flaky.armed.load(SeqCst);
                if armed {
                    flaky.attempts.lock().unwrap().push(rt::Instant::now());
                }
                let fail = armed
                    && flaky
                        .remaining
                        .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                        .is_ok();
                let result = if fail {
                    Err(glassdb_backend::BackendError::Precondition)
                } else {
                    Ok(())
                };
                let future: HookFuture = Box::pin(async move { result });
                future
            }
        });
        (backend, flaky)
    }

    fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn remaining(&self) -> usize {
        self.remaining.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn attempts(&self) -> Vec<rt::Instant> {
        self.attempts.lock().unwrap().clone()
    }
}

#[tokio::test(start_paused = true)]
async fn invalidated_read_replay_reports_an_earlier_internal_renewal() {
    let (backend, flaky) = FlakyCas::wrap(
        Arc::new(MemoryBackend::new()),
        test_root_path().to_string(),
        SERIAL_FALLBACK_AFTER * crate::leaf_coord::CAS_RETRIES,
    );
    let (algo, context) = new_algo_from_backend(backend).await;
    let key = logical_key(b"key");
    let external = vec![1; InlinePolicy::default().max_value_bytes + 1];
    commit_writes(&algo, vec![wa(&key, &external)]).await;
    let stale = do_read(&context, &key).await;
    commit_writes(&algo, vec![wa(&key, b"changed")]).await;
    flaky.arm();
    let mut handle = begin_accesses(
        &algo,
        AccessSet::new(vec![stale], vec![wa(&key, &external)], Vec::new()),
    );
    let old_id = *handle.id();
    assert_eq!(
        algo.commit(&mut handle).await.unwrap(),
        BodyDecision::ReplayBody,
    );
    assert_ne!(handle.id(), &old_id);
    assert_eq!(flaky.remaining(), 0);
    algo.end(&mut handle).await.unwrap();
}

// ADR-065: sustained completed parallel conflicts renew once before sorted
// serial acquisition. They do not replay the transaction body.
//
// Direct publication is disabled explicitly so this test genuinely
// exercises locked commit's renewed serial-fallback behaviour.
#[tokio::test(start_paused = true)]
async fn cas_contention_renews_before_serial_acquisition() {
    let retry = RetrySchedule {
        initial_interval: Duration::from_millis(10),
        max_interval: Duration::from_millis(20),
    };
    const ACQUISITION_RETRIES: usize = 8;
    let failures = ACQUISITION_RETRIES * crate::leaf_coord::CAS_RETRIES;
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, flaky) = FlakyCas::wrap(mem, test_root_path().to_string(), failures);
    Engine::prepare_permanent_collection(backend.as_ref(), TEST_DB)
        .await
        .unwrap();
    let mut config = EngineConfig::default();
    config.set_cache_size(1024);
    config.set_retry_timing(crate::retry_timing::RetryTiming::uniform(retry));
    config.set_inline_policy(InlinePolicy::none());
    let status_backend = backend.clone();
    let engine = Engine::open(
        TEST_DB,
        DatabaseId::from_bytes([7; 16]),
        Arc::new(StatsBackend::new(backend)),
        config,
    )
    .await
    .unwrap();
    let keyp = logical_key(b"k");
    let keyp2 = logical_key(b"k2");

    // Seed the keys over a clean connection so their nodes exist (the lock
    // CAS is then a `write_if`, the thing we fault).
    let mut seed = engine.begin_transaction(
        AccessSet::new(
            Vec::new(),
            vec![wa(&keyp, b"v1"), wa(&keyp2, b"v1")],
            Vec::new(),
        ),
        CatalogAccesses::default(),
    );
    engine.commit(&mut seed).await.unwrap();
    engine.end(&mut seed).await.unwrap();

    flaky.arm();
    let mut h = engine.begin_transaction(
        AccessSet::new(
            Vec::new(),
            vec![wa(&keyp, b"v2"), wa(&keyp2, b"v2")],
            Vec::new(),
        ),
        CatalogAccesses::default(),
    );
    let id_before = *h.id();
    let outcome = engine
        .commit(&mut h)
        .await
        .expect("serial fallback commits after contention clears");
    assert_eq!(outcome, BodyDecision::ReturnOutcome);
    assert_ne!(*h.id(), id_before);
    let status_objects = CachedStore::new(status_backend.clone(), 1024, Timeline::new(), None);
    let status_records = TxRecordStore::new(status_objects.clone(), test_db_prefix());
    let old_status = status_records
        .commit_status_at(&id_before, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(old_status.status(), Some(TxCommitStatus::Aborted));
    engine.end(&mut h).await.unwrap();

    // The whole budget was consumed, so the transaction did exhaust the
    // serial CAS budget (the `Conflict` path), not merely time out in
    // parallel acquisition.
    assert_eq!(flaky.remaining(), 0, "expected sustained CAS contention");
    let attempts = flaky.attempts();
    assert!(attempts.len() > failures);
    let acquisition_gaps: Vec<_> = (1..=ACQUISITION_RETRIES)
        .map(|round| {
            let next = round * crate::leaf_coord::CAS_RETRIES;
            attempts[next].duration_since(attempts[next - 1])
        })
        .collect();
    assert!(
        acquisition_gaps[0] >= Duration::from_millis(5)
            && acquisition_gaps[0] <= Duration::from_millis(16),
        "configured initial acquisition delay was {:?}",
        acquisition_gaps[0]
    );
    for delay in &acquisition_gaps[ACQUISITION_RETRIES - 2..] {
        assert!(
            *delay >= Duration::from_millis(10) && *delay <= Duration::from_millis(31),
            "configured capped acquisition delay was {delay:?}"
        );
    }
    // It still committed: the nodes point at our writer with no live lock.
    // An engine with an empty cache reads them from the backend.
    let observer = Engine::open(
        TEST_DB,
        DatabaseId::from_bytes([8; 16]),
        Arc::new(StatsBackend::new(status_backend)),
        EngineConfig::default(),
    )
    .await
    .unwrap();
    for key in [&keyp, &keyp2] {
        let read = observer.body_reader(None).read(key).await.unwrap();
        assert_eq!(read.value.unwrap().value.as_ref(), b"v2");
    }
    observer.shutdown().await;
    engine.shutdown().await;
    status_objects.shutdown().await;
}
