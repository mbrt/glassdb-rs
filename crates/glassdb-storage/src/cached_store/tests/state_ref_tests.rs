//! The states that snapshots read by revision (ADR-133). In the stores with
//! [`one_state_cache_size`], another path of the shard evicts a state.

use super::*;

const PATH: &str = "p";

async fn read(store: &TypedCachedStore<Bytes>, path: &str) -> Observation<Vec<u8>> {
    let fresh = Requirement::after(store.currentness_barrier());
    store.read(path, fresh).await.unwrap()
}

async fn write_as_peer(backend: &dyn Backend, value: &[u8]) {
    let revision = backend.read(PATH).await.unwrap().revision;
    let written = backend.write_if(PATH, value.to_vec(), &revision).await;
    written.unwrap();
}

async fn load(state: &StateRef<Vec<u8>>) -> Option<Vec<u8>> {
    let observed = state.load().await.unwrap();
    observed.map(|observed| observed.value().unwrap().to_vec())
}

/// Puts a state in the shard of [`PATH`], which has no room for another one.
async fn evict(store: &TypedCachedStore<Bytes>, backend: &dyn Backend) {
    let neighbor = path_in_shard_of(PATH);
    let _ = backend
        .write_if_not_exists(&neighbor, large(b'n').to_vec())
        .await;
    read(store, &neighbor).await;
}

#[tokio::test]
async fn a_named_state_stays_after_each_change_that_removes_the_latest_state() {
    #[derive(Debug)]
    enum Change {
        PeerWrite,
        OwnWrite,
        LostCas,
        InDoubtCas,
        Delete,
    }
    use Change::*;
    for change in [PeerWrite, OwnWrite, LostCas, InDoubtCas, Delete] {
        let protocol = ProtocolBackend::new();
        let store = protocol.store();
        let old = create_value(&store, PATH, v(OLD_VALUE)).await;
        let state = store.state_ref(&old).unwrap();
        match change {
            PeerWrite => {
                write_as_peer(&*protocol.memory, WINNER_VALUE).await;
                assert_observation(&read(&store, PATH).await, ExpectedValue::Winner, "peer");
            }
            OwnWrite => {
                replace_value(&store, &old, v(PROPOSED_VALUE)).await;
            }
            LostCas => {
                write_as_peer(&*protocol.memory, WINNER_VALUE).await;
                let lost = store.replace(&old, v(PROPOSED_VALUE)).await.unwrap();
                assert!(!lost.is_applied());
                read(&store, PATH).await;
            }
            InDoubtCas => {
                protocol
                    .hook
                    .set_after(|_, _| ready(Err(BackendError::Unavailable("lost reply".into()))));
                store.replace(&old, v(PROPOSED_VALUE)).await.unwrap_err();
            }
            Delete => {
                store.delete(&old).await.unwrap();
            }
        }
        protocol.clear_operations();
        assert_eq!(load(&state).await.unwrap(), OLD_VALUE, "{change:?}");
        protocol.assert_operations(&[], &format!("{change:?}"));
    }
}

#[tokio::test]
async fn a_state_that_was_replaced_before_the_call_is_kept() {
    let protocol = ProtocolBackend::new();
    let store = protocol.store();
    let old = create_value(&store, PATH, v(OLD_VALUE)).await;
    let new = replace_value(&store, &old, v(PROPOSED_VALUE)).await;
    let state = store.state_ref(&old).unwrap();
    assert_eq!(load(&state).await.unwrap(), OLD_VALUE);
    assert!(state.is_state_of(&old) && !state.is_state_of(&new));
}

/// Without a persistent cache, only the backend can supply an evicted state.
#[tokio::test]
async fn an_evicted_state_is_lost_only_after_a_change() {
    let backend = Arc::new(MemoryBackend::new());
    let store = CachedStore::new(
        backend.clone(),
        one_state_cache_size(),
        Timeline::new(),
        None,
    );
    let store: TypedCachedStore<Bytes> = store.typed();
    let state = create_value(&store, PATH, large(b'p')).await;
    let state = store.state_ref(&state).unwrap();
    evict(&store, &*backend).await;
    assert_eq!(load(&state).await.unwrap(), *large(b'p'));

    evict(&store, &*backend).await;
    write_as_peer(&*backend, b"new").await;
    assert!(load(&state).await.is_none());
}

#[tokio::test]
async fn the_persistent_cache_keeps_an_evicted_state_that_a_snapshot_uses() {
    let directory = TempDir::new().unwrap();
    let recording = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = recording.log();
    let (store, _, cache) =
        persistent_store_sized(&directory, recording.clone(), one_state_cache_size()).await;
    let typed: TypedCachedStore<Bytes> = store.typed();
    let old = create_value(&typed, PATH, large(b'p')).await;
    // The worker finishes the change of the create.
    assert!(cache.lookup(Arc::from(PATH)).await.is_none());
    let state = typed.state_ref(&old).unwrap();
    evict(&typed, &*recording).await;
    write_as_peer(&*recording, &large(b'q')).await;
    clear(&log);
    assert_eq!(load(&state).await.unwrap(), *large(b'p'));

    // The new state takes the record of the path, but not the one of the state.
    // Later evictions need no new copy.
    assert_eq!(read(&typed, PATH).await.value().unwrap(), &large(b'q'));
    for _ in 0..2 {
        evict(&typed, &*recording).await;
        clear(&log);
        assert_eq!(load(&state).await.unwrap(), *large(b'p'));
        assert!(log.lock().unwrap().is_empty());
    }
    drop((state, typed));
    store.shutdown().await;
}

/// Parallel loads can restore one state more than once. The copies would take
/// the place of other states.
#[tokio::test]
async fn a_state_that_is_restored_again_takes_no_more_space() {
    let small = Arc::new(vec![b'p'; SHARD_BUDGET / 4]);
    let store = |size| {
        let backend = Arc::new(MemoryBackend::new());
        CachedStore::new(backend, size, Timeline::new(), None)
    };
    let old = create_value(&store(1 << 20).typed(), PATH, small.clone()).await;

    let store = store(one_state_cache_size());
    let typed: TypedCachedStore<Bytes> = store.typed();
    let neighbor = path_in_shard_of(PATH);
    create_value(&typed, &neighbor, small).await;
    for _ in 0..8 {
        store.inner.earlier.restore::<Bytes>(&old);
    }
    assert!(typed.peek(neighbor.as_str()).unwrap().is_some());
}

/// The decoded cache evicts the state while an operation replaces it, so only
/// the persistent cache still has it.
#[tokio::test]
async fn a_state_that_is_evicted_during_its_replacement_is_kept() {
    for own_write in [false, true] {
        let directory = TempDir::new().unwrap();
        let protocol = ProtocolBackend::new();
        let neighbor = path_in_shard_of(PATH);
        let written = protocol
            .memory
            .write_if_not_exists(&neighbor, large(b'n').to_vec());
        written.await.unwrap();
        let (store, _, cache) =
            persistent_store_sized(&directory, protocol.backend.clone(), one_state_cache_size())
                .await;
        let typed: TypedCachedStore<Bytes> = store.typed();
        let old = create_value(&typed, PATH, large(b'p')).await;
        assert!(cache.lookup(Arc::from(PATH)).await.is_none());
        let state = typed.state_ref(&old).unwrap();
        protocol.hook.set_before({
            let typed = typed.clone();
            move |op| {
                let replaces = matches!(
                    op,
                    BackendOp::WriteIf { path, .. } | BackendOp::ReadIfModified { path, .. }
                        if *path == PATH
                );
                let (typed, neighbor) = (typed.clone(), neighbor.clone());
                Box::pin(async move {
                    if replaces {
                        read(&typed, &neighbor).await;
                    }
                    Ok(())
                })
            }
        });
        if own_write {
            replace_value(&typed, &old, large(b'q')).await;
        } else {
            write_as_peer(&*protocol.memory, &large(b'q')).await;
            read(&typed, PATH).await;
        }
        assert_eq!(
            load(&state).await.unwrap(),
            *large(b'p'),
            "own: {own_write}"
        );
        protocol.hook.set_before(|_| ready(Ok(())));
        drop((state, typed));
        store.shutdown().await;
    }
}

/// The delete of an object that never changes does not put the persistent state
/// in the decoded cache.
#[tokio::test]
async fn an_immutable_delete_does_not_fill_the_decoded_cache() {
    let directory = TempDir::new().unwrap();
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let written = backend.write_if_not_exists(PATH, large(b'p').to_vec());
    written.await.unwrap();
    let (store, ..) =
        persistent_store_sized(&directory, backend.clone(), one_state_cache_size()).await;
    let typed: TypedCachedStore<Bytes> = store.typed();
    read(&typed, PATH).await;
    evict(&typed, &*backend).await;
    typed.delete_immutable(PATH).await.unwrap();
    assert!(typed.peek(PATH).unwrap().is_none());
    assert!(matches!(
        backend.read(PATH).await,
        Err(BackendError::NotFound)
    ));
    drop(typed);
    store.shutdown().await;
}
