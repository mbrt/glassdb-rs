//! The states that only the cache has (ADR-133). In these stores, a shard has
//! room for one state, so another path of the shard evicts it.

use super::*;

fn value(byte: u8) -> Vec<u8> {
    large(byte).to_vec()
}

#[tokio::test]
async fn an_evicted_cache_only_state_comes_back_from_the_persistent_cache() {
    let directory = TempDir::new().unwrap();
    let backend = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = backend.log();
    let (store, _, _) = persistent_store_sized(&directory, backend, one_state_cache_size()).await;
    let typed: TypedCachedStore<Bytes> = store.typed();
    let state = typed.insert_cache_only("p", value(b'p')).unwrap();
    let neighbor = path_in_shard_of("p");

    // No read used the state before its first eviction. The second eviction
    // needs no new copy.
    for _ in 0..2 {
        drop(typed.insert_cache_only(neighbor.as_str(), value(b'n')));
        assert_eq!(*state.load().await.unwrap(), value(b'p'));
    }
    assert_eq!(store.cache_stats_and_reset().l2_hits, 2);
    assert!(log.lock().unwrap().is_empty());
    drop((state, typed));
    store.shutdown().await;
}

#[tokio::test]
async fn a_cache_only_state_shares_the_eviction_of_the_other_states() {
    let backend = Arc::new(MemoryBackend::new());
    let neighbor = path_in_shard_of("p");
    backend
        .write_if_not_exists(&neighbor, value(b'n'))
        .await
        .unwrap();
    let store = CachedStore::new(backend, one_state_cache_size(), Timeline::new(), None);
    let typed: TypedCachedStore<Bytes> = store.typed();
    let state = typed.insert_cache_only("p", value(b'p')).unwrap();
    assert_eq!(*state.load().await.unwrap(), value(b'p'));

    typed.read(&neighbor, Requirement::ANY).await.unwrap();
    assert!(state.load().await.is_none());
}

/// A hit makes the persistent cache keep its copy of the state while reads use
/// it.
#[tokio::test]
async fn reads_of_a_cache_only_state_count_as_hits_of_its_persistent_copy() {
    let directory = TempDir::new().unwrap();
    let backend = Arc::new(MemoryBackend::new());
    let (store, _, cache) =
        persistent_store_sized(&directory, backend, one_state_cache_size()).await;
    let typed: TypedCachedStore<Bytes> = store.typed();
    let neighbor = path_in_shard_of("p");
    let in_memory = typed
        .insert_cache_only(neighbor.as_str(), value(b'n'))
        .unwrap();
    assert!(!cache.wants(&neighbor));
    in_memory.load().await.unwrap();
    assert!(cache.wants(&neighbor));

    let on_disk = typed.insert_cache_only("p", value(b'p')).unwrap();
    let evicting = typed.insert_cache_only(neighbor.as_str(), value(b'n'));
    assert!(!cache.wants("p"));
    on_disk.load().await.unwrap();
    assert!(cache.wants("p"));
    drop((in_memory, on_disk, evicting, typed));
    store.shutdown().await;
}
