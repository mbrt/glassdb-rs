use glassdb_concurr::exec;

use super::*;
use crate::disk_cache::{EncodedBody, PathChanges, PersistedEvidence};
use crate::timeline::PartStarts;

#[test]
fn persistent_cache_runs_with_cached_store() {
    let directory = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
    exec::block_on(async move {
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let recorded = Arc::new(RecordingBackend::new(backend));
        let log = recorded.log();
        let erased: Arc<dyn Backend> = recorded;
        let (first, _) =
            simulated_persistent_store(&directory, erased.clone(), media.clone()).await;
        let typed: TypedCachedStore<Bytes> = first.typed();
        let loaded = typed.read("p", Requirement::ANY).await.unwrap();
        let persisted = loaded.current_after();
        drop(typed);
        first.shutdown().await;
        drop(first);
        clear(&log);

        let (reopened, timeline) = simulated_persistent_store(&directory, erased, media).await;
        assert!(timeline.now() > persisted);
        let typed: TypedCachedStore<Bytes> = reopened.typed();
        let restored = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(restored.value().unwrap().as_slice(), b"one");
        assert_eq!(restored.current_after(), persisted);
        assert!(log.lock().unwrap().is_empty());
        drop(typed);
        reopened.shutdown().await;
    });
}

#[test]
fn media_failure_remains_a_cached_store_performance_failure() {
    let directory = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Selected, vec![255], 0);
    exec::block_on(async move {
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let erased: Arc<dyn Backend> = backend;
        let (store, _) = simulated_persistent_store(&directory, erased, media).await;

        let typed: TypedCachedStore<Bytes> = store.typed();
        let loaded = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(loaded.value().unwrap().as_slice(), b"one");
        assert!(store.cache_stats_and_reset().l2_errors >= 1);
        drop(typed);
        store.shutdown().await;
    });
}

#[test]
fn invalid_candidate_is_rejected_before_escape() {
    let directory = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
    exec::block_on(async move {
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"backend".to_vec())
            .await
            .unwrap();
        let recorded = Arc::new(RecordingBackend::new(backend));
        let log = recorded.log();
        let opened = PersistentCache::open_with_sim_media(
            PersistentCacheConfig {
                directory: directory.path().to_path_buf(),
                capacity_bytes: 2 * 1024 * 1024,
                open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
                shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
            },
            "db",
            cache_id(),
            media,
        )
        .await;
        let persistent = opened.cache;
        let change = persistent
            .begin_change("p", Arc::new(PathChanges::default()))
            .unwrap();
        persistent.replace(
            Arc::from("p"),
            EncodedBody {
                revision: vec![0xff],
                body: b"untrusted".to_vec(),
                evidence: PersistedEvidence {
                    current_after: SequencePoint::from_raw(1),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            change,
        );

        let erased: Arc<dyn Backend> = recorded;
        let store = CachedStore::new(
            erased,
            1 << 20,
            Timeline::starting_after(opened.last_sequence_point),
            Some(persistent),
        );
        let typed: TypedCachedStore<Bytes> = store.typed();
        let loaded = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(loaded.value().unwrap().as_slice(), b"backend");
        // A conditional read would send the revision of the candidate
        // to the backend.
        assert_eq!(count(&log, "read_if_modified"), 0);
        assert!(store.cache_stats_and_reset().l2_errors >= 1);
        drop(typed);
        store.shutdown().await;
    });
}
