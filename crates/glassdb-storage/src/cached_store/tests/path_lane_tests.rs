use std::sync::atomic::AtomicUsize;

use super::*;

// Regression: a read invoked after a same-path create is admitted cannot
// race past it and publish a false absence.
#[tokio::test]
async fn read_invoked_after_create_cannot_publish_false_absence() {
    let recording = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = recording.log();
    let inner: Arc<dyn Backend> = recording;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let s = bytes_store(backend);

    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    hook.set_before({
        let entered = entered.clone();
        let released = released.clone();
        move |op| {
            if !matches!(op, BackendOp::WriteIfNotExists { path, .. } if *path == "p") {
                return ready(Ok(()));
            }
            entered.store(true, Ordering::SeqCst);
            let released = released.clone();
            Box::pin(async move {
                while !released.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            })
        }
    });

    let creating = tokio::spawn({
        let s = s.clone();
        async move { create_value(&s, "p", v(b"a")).await }
    });
    while !entered.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    let reading = tokio::spawn({
        let s = s.clone();
        async move { s.read("p", Requirement::ANY).await }
    });
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert!(!reading.is_finished(), "the read waits behind the create");
    released.store(true, Ordering::SeqCst);

    creating.await.unwrap();
    let observed = reading.await.unwrap().unwrap();
    assert_eq!(observed.value().unwrap().as_slice(), b"a");
    assert_eq!(count(&log, "write_if_not_exists"), 1);
    assert_eq!(count(&log, "read"), 0, "the queued read reused the write");
}

// Gated race: two concurrent `Any` reads of a cold path share one in-flight
// backend read.
#[tokio::test]
async fn concurrent_any_reads_coalesce() {
    let mem = Arc::new(MemoryBackend::new());
    let rec = Arc::new(RecordingBackend::new(mem));
    let log = rec.log();
    let inner: Arc<dyn Backend> = rec;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let seeder = bytes_store(backend.clone());
    create_value(&seeder, "p", v(b"a")).await;
    let s = bytes_store(backend);
    clear(&log);

    let entered = Arc::new(AtomicUsize::new(0));
    let released = Arc::new(AtomicBool::new(false));
    hook.set_before({
        let entered = entered.clone();
        let released = released.clone();
        move |op| {
            if !matches!(op, BackendOp::Read { .. }) {
                return ready(Ok(()));
            }
            entered.fetch_add(1, Ordering::SeqCst);
            let released = released.clone();
            Box::pin(async move {
                while !released.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            })
        }
    });

    let r1 = tokio::spawn({
        let s = s.clone();
        async move { s.read("p", Requirement::ANY).await }
    });
    while entered.load(Ordering::SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    let r2 = tokio::spawn({
        let s = s.clone();
        async move { s.read("p", Requirement::ANY).await }
    });
    // Give r2 a chance to (not) start its own read; it should join r1.
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    released.store(true, Ordering::SeqCst);
    assert_eq!(r1.await.unwrap().unwrap().value().unwrap().as_slice(), b"a");
    assert_eq!(r2.await.unwrap().unwrap().value().unwrap().as_slice(), b"a");
    assert_eq!(count(&log, "read"), 1, "the two reads coalesced");
}

// A busy path must not serialize backend work for an unrelated path.
#[tokio::test]
async fn different_paths_run_in_parallel() {
    let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = rec.log();
    let inner: Arc<dyn Backend> = rec;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let seeder = bytes_store(backend.clone());
    create_value(&seeder, "p", v(b"a")).await;
    create_value(&seeder, "q", v(b"b")).await;
    let store = bytes_store(backend);
    clear(&log);

    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    hook.set_before({
        let entered = entered.clone();
        let released = released.clone();
        move |operation| {
            if !matches!(operation, BackendOp::Read { path } if *path == "p") {
                return ready(Ok(()));
            }
            entered.store(true, Ordering::SeqCst);
            let released = released.clone();
            Box::pin(async move {
                while !released.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            })
        }
    });

    let p = tokio::spawn({
        let store = store.clone();
        async move { store.read("p", Requirement::ANY).await }
    });
    while !entered.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    let q = tokio::spawn({
        let store = store.clone();
        async move { store.read("q", Requirement::ANY).await }
    });
    for _ in 0..64 {
        if q.is_finished() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(q.is_finished(), "the q read was blocked by the p lane");
    assert_eq!(q.await.unwrap().unwrap().value().unwrap().as_slice(), b"b");
    released.store(true, Ordering::SeqCst);
    assert_eq!(p.await.unwrap().unwrap().value().unwrap().as_slice(), b"a");
    assert_eq!(count(&log, "read"), 2);
}

// `Any` deliberately bypasses the lane on a hit, so it may observe the old
// cached state while a mutation is awaiting its acknowledgement.
#[tokio::test]
async fn any_cache_hit_during_mutation_returns_previous_state() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let backend: Arc<dyn Backend> = hook.clone();
    let store = bytes_store(backend);
    let expected = create_value(&store, "p", v(b"a")).await;
    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    hook.set_after({
        let entered = entered.clone();
        let released = released.clone();
        move |operation, outcome| {
            if !matches!(operation, BackendOp::WriteIf { path, .. } if *path == "p")
                || !outcome.is_success()
            {
                return ready(Ok(()));
            }
            entered.store(true, Ordering::SeqCst);
            let released = released.clone();
            Box::pin(async move {
                while !released.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            })
        }
    });

    let replacing = tokio::spawn({
        let store = store.clone();
        async move { replace_value(&store, &expected, v(b"b")).await }
    });
    while !entered.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    let old = store.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(old.value().unwrap().as_slice(), b"a");

    released.store(true, Ordering::SeqCst);
    let new = replacing.await.unwrap();
    assert_eq!(new.value().unwrap().as_slice(), b"b");
    assert_eq!(
        store
            .read("p", Requirement::ANY)
            .await
            .unwrap()
            .value()
            .unwrap()
            .as_slice(),
        b"b"
    );
}

// Dropping a mutation after dispatch removes discoverable knowledge before
// releasing the lane, even when the remote write already applied.
#[tokio::test]
async fn cancelling_invoked_mutation_makes_cache_in_doubt() {
    let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = rec.log();
    let inner: Arc<dyn Backend> = rec;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let store = bytes_store(backend);
    let expected = create_value(&store, "p", v(b"a")).await;
    clear(&log);

    let entered = Arc::new(Notify::new());
    hook.set_after({
        let entered = entered.clone();
        move |operation, outcome| {
            let gate = matches!(operation, BackendOp::WriteIf { path, .. } if *path == "p")
                && outcome.is_success();
            let entered = entered.clone();
            Box::pin(async move {
                if gate {
                    entered.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    });
    let replacing = tokio::spawn({
        let store = store.clone();
        async move { replace_value(&store, &expected, v(b"b")).await }
    });
    entered.notified().await;
    replacing.abort();
    let _ = replacing.await;
    hook.clear_after();

    let current = store.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(current.value().unwrap().as_slice(), b"b");
    assert_eq!(count(&log, "write_if"), 1);
    assert_eq!(count(&log, "read"), 1);
}

// Cancellation while queued has not invoked the mutation and therefore
// leaves the cache knowledge established by the lane owner intact.
#[tokio::test]
async fn cancelling_queued_mutation_preserves_cache() {
    let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = rec.log();
    let inner: Arc<dyn Backend> = rec;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let seeder = bytes_store(backend.clone());
    let expected = create_value(&seeder, "p", v(b"a")).await;
    let store = bytes_store(backend);
    clear(&log);

    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    hook.set_after({
        let entered = entered.clone();
        let released = released.clone();
        move |operation, _| {
            if !matches!(operation, BackendOp::Read { path } if *path == "p") {
                return ready(Ok(()));
            }
            entered.store(true, Ordering::SeqCst);
            let released = released.clone();
            Box::pin(async move {
                while !released.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            })
        }
    });
    let reading = tokio::spawn({
        let store = store.clone();
        async move { store.read("p", Requirement::ANY).await }
    });
    while !entered.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    let queued = tokio::spawn({
        let store = store.clone();
        async move { replace_value(&store, &expected, v(b"b")).await }
    });
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    queued.abort();
    let _ = queued.await;
    released.store(true, Ordering::SeqCst);
    reading.await.unwrap().unwrap();
    hook.clear_after();

    assert_eq!(count(&log, "write_if"), 0);
    clear(&log);
    let current = store.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(current.value().unwrap().as_slice(), b"a");
    assert!(log.lock().unwrap().is_empty());
}

// Gated race: a stricter waiter whose bound is not satisfied by the in-flight
// check's start does not coalesce; it issues its own check.
#[tokio::test]
async fn stricter_waiter_does_not_coalesce() {
    let mem = Arc::new(MemoryBackend::new());
    let rec = Arc::new(RecordingBackend::new(mem));
    let log = rec.log();
    let inner: Arc<dyn Backend> = rec;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let s = bytes_store(backend);
    // Seed a present-but-stale entry.
    create_value(&s, "p", v(b"a")).await;
    clear(&log);

    let entered = Arc::new(AtomicUsize::new(0));
    let released = Arc::new(AtomicBool::new(false));
    hook.set_before({
        let entered = entered.clone();
        let released = released.clone();
        move |op| {
            if !matches!(op, BackendOp::ReadIfModified { .. }) {
                return ready(Ok(()));
            }
            entered.fetch_add(1, Ordering::SeqCst);
            let released = released.clone();
            Box::pin(async move {
                while !released.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            })
        }
    });

    // Reader A checks after a captured barrier; its op start is tA.
    let a = tokio::spawn({
        let s = s.clone();
        let t = s.currentness_barrier();
        async move { s.read("p", Requirement::after(t)).await }
    });
    while entered.load(Ordering::SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    // A stricter bound than A's start: it cannot join A's in-flight op.
    let strict = s.currentness_barrier();
    let b = tokio::spawn({
        let s = s.clone();
        async move { s.read("p", Requirement::after(strict)).await }
    });
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        entered.load(Ordering::SeqCst),
        1,
        "the stricter check waits for the same-path lane"
    );
    released.store(true, Ordering::SeqCst);
    a.await.unwrap().unwrap();
    b.await.unwrap().unwrap();
    assert_eq!(
        count(&log, "read_if_modified"),
        2,
        "the stricter waiter issued its own check"
    );
}

#[tokio::test]
async fn cancelling_a_read_leader_releases_its_waiters() {
    let inner = Arc::new(MemoryBackend::new());
    inner
        .write_if_not_exists("p", b"one".to_vec())
        .await
        .unwrap();
    let hooked = HookBackend::new(inner);
    let entered = Arc::new(Notify::new());
    let first = Arc::new(AtomicBool::new(true));
    hooked.set_before({
        let entered = entered.clone();
        let first = first.clone();
        move |operation| {
            let gate = matches!(operation, BackendOp::Read { path } if *path == "p")
                && first.swap(false, Ordering::SeqCst);
            let entered = entered.clone();
            Box::pin(async move {
                if gate {
                    entered.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    });
    let store: TypedCachedStore<Bytes> =
        CachedStore::new(hooked, 1 << 20, Timeline::new(), None).typed();
    let leader = tokio::spawn({
        let store = store.clone();
        async move { store.read("p", Requirement::ANY).await }
    });
    entered.notified().await;
    let waiter = tokio::spawn(async move { store.read("p", Requirement::ANY).await });
    tokio::task::yield_now().await;
    leader.abort();

    let observed = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter remained stuck behind a cancelled leader")
        .unwrap()
        .unwrap();
    assert_eq!(observed.value().unwrap().as_slice(), b"one");
}
