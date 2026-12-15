use super::*;

#[tokio::test(start_paused = true)]
async fn interrupted_retirement_hands_off_local_locks_when_its_status_read_fails() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let fail_status_read = Arc::new(AtomicBool::new(false));
    let failure_reached = Arc::new(Notify::new());
    backend.set_before({
        let fail_status_read = fail_status_read.clone();
        let failure_reached = failure_reached.clone();
        move |op| {
            let fail = matches!(
                op,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && fail_status_read.swap(false, Ordering::SeqCst);
            let failure_reached = failure_reached.clone();
            let future: HookFuture = Box::pin(async move {
                if fail {
                    failure_reached.notify_one();
                    return Err(glassdb_backend::BackendError::other(
                        "injected retirement status-read failure",
                    ));
                }
                Ok(())
            });
            future
        }
    });
    let (algo, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        backend.clone(),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let key = logical_key(b"interrupted");
    let accesses = AccessSet::new(Vec::new(), vec![wa(&key, b"uncommitted")], Vec::new());
    let interrupted_handle = begin_accesses(&algo, accesses.clone());
    let interrupted = *interrupted_handle.id();
    tctx.tmon.begin_tx(&interrupted);
    let outcome = tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&interrupted),
            &accesses,
            false,
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, LockOutcome::Locked(_)));

    fail_status_read.store(true, Ordering::SeqCst);
    drop(interrupted_handle);
    tokio::time::timeout(Duration::from_secs(1), failure_reached.notified())
        .await
        .expect("retirement never attempted its status read");

    let (peer, peer_ctx) = new_algo_from_backend(backend).await;
    peer_ctx.tmon.preempt_tx(&interrupted).await.unwrap();
    let mut peer_handle = begin_accesses(&peer, accesses);
    tokio::time::timeout(Duration::from_secs(1), peer.commit(&mut peer_handle))
        .await
        .expect("protocol help-forward did not make progress")
        .unwrap();
    peer.end(&mut peer_handle).await.unwrap();
}

/// Builds an algo with `timing` and managed retirement, and locks a key
/// for an identity that it then drops. Returns the accesses of the
/// dropped identity, which a younger transaction can then commit. The
/// returned context keeps the background work alive.
async fn drop_locked_identity(
    backend: Arc<dyn Backend>,
    timing: ProtocolTiming,
    before_drop: impl FnOnce(&Tctx, TxId),
) -> (Algo, Tctx, AccessSet) {
    let mut config = test_engine_config(1024, NodeSizePolicy::default());
    config.set_protocol_timing(timing);
    let (algo, tctx) = new_algo_from_config(backend, config, true).await;
    let key = logical_key(b"interrupted");
    let accesses = AccessSet::new(Vec::new(), vec![wa(&key, b"uncommitted")], Vec::new());
    let interrupted_handle = begin_accesses(&algo, accesses.clone());
    let interrupted = *interrupted_handle.id();
    tctx.tmon.begin_tx(&interrupted);
    let outcome = tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&interrupted),
            &accesses,
            false,
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, LockOutcome::Locked(_)));
    before_drop(&tctx, interrupted);
    drop(interrupted_handle);
    (algo, tctx, accesses)
}

// The retirement abort of a dropped identity fails once. The monitor
// retries it, so a younger transaction of the same database instance
// does not wait for the lease of the dropped identity. The lease is
// longer than the test timeout, so only the retry can end the wait.
#[tokio::test]
async fn local_waiter_gets_a_retried_retirement_without_a_lease_wait() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let armed = Arc::new(AtomicBool::new(false));
    let failure_reached = Arc::new(Notify::new());
    backend.set_before({
        let armed = armed.clone();
        let failure_reached = failure_reached.clone();
        move |op| {
            let fail = matches!(
                op,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && armed.swap(false, Ordering::SeqCst);
            let failure_reached = failure_reached.clone();
            let future: HookFuture = Box::pin(async move {
                if fail {
                    failure_reached.notify_one();
                    return Err(glassdb_backend::BackendError::other(
                        "injected retirement status-read failure",
                    ));
                }
                Ok(())
            });
            future
        }
    });
    let (algo, _tctx, accesses) = drop_locked_identity(
        backend,
        ProtocolTiming::new(Duration::from_secs(60), Duration::from_millis(50)),
        |_, _| {
            armed.store(true, Ordering::SeqCst);
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(1), failure_reached.notified())
        .await
        .expect("retirement never reached the injected failure");

    let mut younger = begin_accesses(&algo, accesses);
    tokio::time::timeout(Duration::from_secs(5), algo.commit(&mut younger))
        .await
        .expect("the younger transaction still waits for the dropped identity")
        .unwrap();
    algo.end(&mut younger).await.unwrap();
}

// Every retirement abort of a dropped identity fails. At lease expiry the
// monitor drops the local owner state, so a younger transaction of the
// same database instance wounds the identity, as a peer does.
#[tokio::test(start_paused = true)]
async fn local_waiter_recovers_identity_after_retirement_abort_keeps_failing() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let failed = std::sync::Mutex::new(None);
    let (algo, _tctx, accesses) =
        drop_locked_identity(backend.clone(), ProtocolTiming::simulation(), |tctx, id| {
            *failed.lock().unwrap() = Some(
                crate::monitor::testing::fail_record_writes_while_owned(&backend, &tctx.tmon, id),
            );
        })
        .await;

    let mut younger = begin_accesses(&algo, accesses);
    tokio::time::timeout(Duration::from_secs(5), algo.commit(&mut younger))
        .await
        .expect("the younger transaction still waits for the dropped identity")
        .unwrap();
    algo.end(&mut younger).await.unwrap();
    let failed = failed.lock().unwrap().take().unwrap();
    assert!(failed.load(Ordering::SeqCst), "no retirement write failed");
}

// Every retirement abort of a dropped identity fails, and no other
// transaction waits for it. The monitor still gives the identity a final
// record and keeps its lock set, so that GC releases its lock.
#[tokio::test(start_paused = true)]
async fn a_dropped_identity_gets_a_final_record_when_its_abort_keeps_failing() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = Arc::new(HookBackend::new(inner));
    let dropped = std::sync::Mutex::new(None);
    let (_algo, tctx, _) =
        drop_locked_identity(backend.clone(), ProtocolTiming::simulation(), |tctx, id| {
            crate::monitor::testing::fail_record_writes_while_owned(&backend, &tctx.tmon, id);
            *dropped.lock().unwrap() = Some(id);
        })
        .await;
    let dropped = dropped.lock().unwrap().unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = tctx
                .tx_records
                .commit_status_at(
                    &dropped,
                    Requirement::after(tctx.timeline.currentness_barrier()),
                )
                .await
                .unwrap();
            if status.status().is_some_and(TxCommitStatus::is_final) {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dropped identity has no final record");

    let locked = entry(&tctx, b"interrupted")
        .await
        .is_some_and(|e| e.is_locked_by(&dropped));
    assert!(locked, "the dropped identity holds no lock before GC");
    tctx.gc.collect(std::num::NonZeroUsize::MIN).await.unwrap();
    // GC removes an entry that has neither a value nor a lock.
    let locked = entry(&tctx, b"interrupted")
        .await
        .is_some_and(|e| e.is_locked_by(&dropped));
    assert!(!locked, "GC left the lock of the dropped identity");
}
