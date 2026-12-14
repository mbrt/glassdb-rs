use super::*;

#[cfg(not(sim))]
#[tokio::test]
async fn slow_persistent_lookup_falls_back_to_one_backend_read() {
    let directory = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
    let backend = Arc::new(MemoryBackend::new());
    backend
        .write_if_not_exists("p", b"one".to_vec())
        .await
        .unwrap();
    let recorded = Arc::new(RecordingBackend::new(backend));
    let log = recorded.log();
    let erased: Arc<dyn Backend> = recorded;
    erased
        .write_if_not_exists("q", b"two".to_vec())
        .await
        .unwrap();

    let (first, _) = simulated_persistent_store(&directory, erased.clone(), media.clone()).await;
    let first_typed: TypedCachedStore<Bytes> = first.typed();
    first_typed.read("p", Requirement::ANY).await.unwrap();
    first_typed.read("q", Requirement::ANY).await.unwrap();
    drop(first_typed);
    first.shutdown().await;
    drop(first);
    clear(&log);

    let (reopened, _) = simulated_persistent_store(&directory, erased, media.clone()).await;
    let typed: TypedCachedStore<Bytes> = reopened.typed();
    let mut pause = media.pause_next_operation();
    let mut read = tokio::spawn({
        let typed = typed.clone();
        async move { typed.read("p", Requirement::ANY).await }
    });
    tokio::select! {
        () = pause.wait_until_entered() => {}
        result = &mut read => panic!("read completed before media pause: {result:?}"),
    }
    // The paused clock advances to the lookup timeout while every task
    // waits.
    tokio::time::pause();

    let loaded = read.await.unwrap().unwrap();
    assert_eq!(loaded.value().unwrap().as_slice(), b"one");
    assert_eq!(count(&log, "read"), 1);
    assert_eq!(count(&log, "read_if_modified"), 0);
    let stats = reopened.cache_stats_and_reset();
    assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");

    // A slow lookup does not turn the persistent cache off: after the
    // media call returns, another path comes from it without a backend
    // read.
    pause.resume();
    // The paused clock lets the worker end the media call first.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let other = typed.read("q", Requirement::ANY).await.unwrap();
    assert_eq!(other.value().unwrap().as_slice(), b"two");
    assert_eq!(count(&log, "read"), 1);
    drop(typed);
    reopened.shutdown().await;
}

#[tokio::test]
async fn persistent_evidence_precedes_the_reopened_session() {
    let directory = TempDir::new().unwrap();
    let backend = Arc::new(MemoryBackend::new());
    backend
        .write_if_not_exists("p", b"one".to_vec())
        .await
        .unwrap();
    let recorded = Arc::new(RecordingBackend::new(backend));
    let log = recorded.log();
    let erased: Arc<dyn Backend> = recorded;

    let (first, _) = persistent_store(&directory, erased.clone()).await;
    let first_typed: TypedCachedStore<Bytes> = first.typed();
    let loaded = first_typed.read("p", Requirement::ANY).await.unwrap();
    let persisted = loaded.current_after();
    drop(first_typed);
    first.shutdown().await;
    drop(first);
    clear(&log);

    let (reopened, timeline) = persistent_store(&directory, erased).await;
    let bound = timeline.currentness_barrier();
    assert!(!bound.is_reached_by(persisted));

    let typed: TypedCachedStore<Bytes> = reopened.typed();
    let restored = typed.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(restored.value().unwrap().as_slice(), b"one");
    assert_eq!(restored.current_after(), persisted);
    assert!(log.lock().unwrap().is_empty());

    clear(&log);
    let verified = typed.read("p", Requirement::after(bound)).await.unwrap();
    assert!(verified.is_current_after(bound));
    assert!(loaded.same_state(&verified));
    assert_eq!(
        count(&log, "read_if_modified"),
        1,
        "persisted evidence should seed a conditional backend read"
    );
    let stats = reopened.cache_stats_and_reset();
    assert_eq!(stats.l2_hits, 1, "cache stats: {stats:?}");

    drop(typed);
    reopened.shutdown().await;
}

async fn recorded_backend_with_p() -> (Arc<dyn Backend>, OpLog) {
    let backend = Arc::new(MemoryBackend::new());
    backend
        .write_if_not_exists("p", b"one".to_vec())
        .await
        .unwrap();
    let recorded = Arc::new(RecordingBackend::new(backend));
    let log = recorded.log();
    (recorded, log)
}

#[tokio::test]
async fn shutdown_persists_a_newer_watermark() {
    let directory = TempDir::new().unwrap();
    let (erased, log) = recorded_backend_with_p().await;

    let (first, timeline) = persistent_store(&directory, erased.clone()).await;
    let typed: TypedCachedStore<Bytes> = first.typed();
    let loaded = typed
        .read("p", Requirement::ANY)
        .await
        .unwrap()
        .current_after();
    let bound = timeline.currentness_barrier();
    let checked = typed.read("p", Requirement::after(bound)).await.unwrap();
    assert!(checked.current_after() > loaded);
    let watermark = checked.current_after();
    drop(typed);
    first.shutdown().await;
    drop(first);
    clear(&log);

    let (reopened, _) = persistent_store(&directory, erased).await;
    let typed: TypedCachedStore<Bytes> = reopened.typed();
    let restored = typed.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(restored.current_after(), watermark);
    assert!(log.lock().unwrap().is_empty());
    drop(typed);
    reopened.shutdown().await;
}

#[tokio::test]
async fn eviction_persists_a_newer_watermark() {
    let directory = TempDir::new().unwrap();
    let (erased, log) = recorded_backend_with_p().await;

    // An L1 too small to keep the state.
    let (store, timeline, cache) = persistent_store_sized(&directory, erased, 1).await;
    let typed: TypedCachedStore<Bytes> = store.typed();
    let loaded = typed
        .read("p", Requirement::ANY)
        .await
        .unwrap()
        .current_after();
    // L2 serves the path after the worker publishes it.
    assert!(cache.lookup(Arc::from("p")).await.is_some());
    let bound = timeline.currentness_barrier();
    let checked = typed.read("p", Requirement::after(bound)).await.unwrap();
    assert!(checked.current_after() > loaded);
    assert_eq!(count(&log, "read_if_modified"), 1);
    clear(&log);

    let restored = typed.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(restored.current_after(), checked.current_after());
    assert!(log.lock().unwrap().is_empty());
    drop(typed);
    store.shutdown().await;
}

/// Opens a store over a backend with `p` and a path in its shard, with a
/// decoded cache that holds one [`large`] state in each shard.
async fn one_state_store(
    directory: &TempDir,
) -> (
    TypedCachedStore<Bytes>,
    CachedStore,
    PersistentCache,
    String,
    OpLog,
) {
    let (erased, log) = recorded_backend_with_p().await;
    let neighbor = path_in_shard_of("p");
    erased
        .write_if_not_exists(&neighbor, large(b'q').to_vec())
        .await
        .unwrap();
    let (store, _, cache) = persistent_store_sized(directory, erased, one_state_cache_size()).await;
    (store.typed(), store, cache, neighbor, log)
}

// ADR-116. Only a lookup of the persistent cache shows which states it
// stored, so these tests read it directly.
#[tokio::test]
async fn an_evicted_state_that_reads_use_goes_to_the_persistent_cache() {
    let directory = TempDir::new().unwrap();
    let (typed, store, cache, neighbor, log) = one_state_store(&directory).await;
    let old = typed.read("p", Requirement::ANY).await.unwrap();
    let written = typed
        .replace(&old, large(b't'))
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();
    assert!(cache.lookup(Arc::from("p")).await.is_none());
    // A hit in the decoded cache shows that reads use the path.
    typed.read("p", Requirement::ANY).await.unwrap();

    // A read of another path of its shard evicts the written state.
    typed.read(&neighbor, Requirement::ANY).await.unwrap();
    let persisted = cache.lookup(Arc::from("p")).await.unwrap();
    assert_eq!(persisted.body, *large(b't'));
    clear(&log);

    let restored = typed.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(restored.value().unwrap(), &large(b't'));
    assert!(restored.same_state(&written));
    // The persistent copy keeps the start of the interval of the state.
    assert_eq!(
        state_start(&store, &typed, &restored),
        state_start(&store, &typed, &written)
    );
    assert!(log.lock().unwrap().is_empty());
    drop(typed);
    store.shutdown().await;
}

#[tokio::test]
async fn an_evicted_state_that_no_read_used_stays_out_of_the_persistent_cache() {
    let directory = TempDir::new().unwrap();
    let (typed, store, cache, neighbor, _) = one_state_store(&directory).await;
    let old = typed.read("p", Requirement::ANY).await.unwrap();
    assert!(typed.replace(&old, large(b't')).await.unwrap().is_applied());

    typed.read(&neighbor, Requirement::ANY).await.unwrap();
    // The neighbor is the only state that the shard keeps.
    assert!(typed.peek("p").unwrap().is_none());
    assert!(cache.lookup(Arc::from("p")).await.is_none());
    drop(typed);
    store.shutdown().await;
}

#[tokio::test]
async fn mutation_invalidates_a_persisted_body_without_admitting_the_write() {
    let directory = TempDir::new().unwrap();
    let backend = Arc::new(MemoryBackend::new());
    backend
        .write_if_not_exists("p", b"one".to_vec())
        .await
        .unwrap();
    let recorded = Arc::new(RecordingBackend::new(backend));
    let log = recorded.log();
    let erased: Arc<dyn Backend> = recorded;

    let (first, _) = persistent_store(&directory, erased.clone()).await;
    let first_typed: TypedCachedStore<Bytes> = first.typed();
    let old = first_typed.read("p", Requirement::ANY).await.unwrap();
    let changed = first_typed.replace(&old, v(b"two")).await.unwrap();
    assert!(changed.is_applied());
    drop(first_typed);
    first.shutdown().await;
    drop(first);
    clear(&log);

    let (reopened, _) = persistent_store(&directory, erased).await;
    let typed: TypedCachedStore<Bytes> = reopened.typed();
    let loaded = typed.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(loaded.value().unwrap().as_slice(), b"two");
    assert!(loaded.current_after() > SequencePoint::default());
    assert_eq!(count(&log, "read"), 1);
    assert_eq!(count(&log, "read_if_modified"), 0);
    let stats = reopened.cache_stats_and_reset();
    assert_eq!(stats.l2_hits, 0, "cache stats: {stats:?}");
    assert_eq!(stats.l2_misses, 1, "cache stats: {stats:?}");

    drop(typed);
    reopened.shutdown().await;
}
