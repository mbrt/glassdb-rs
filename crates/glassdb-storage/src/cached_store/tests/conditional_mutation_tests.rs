use std::collections::HashMap;

use super::*;

// Models a provider such as S3 whose revision identifies contents rather
// than a unique mutation. Recreating equivalent bytes deliberately reuses
// the same token.
#[derive(Default)]
struct ContentRevisionBackend {
    objects: Mutex<HashMap<String, Vec<u8>>>,
}

impl ContentRevisionBackend {
    fn revision(value: &[u8]) -> backend::Revision {
        backend::Revision::new(format!("{value:?}"))
    }
}

#[async_trait::async_trait]
impl Backend for ContentRevisionBackend {
    async fn read(&self, path: &str) -> Result<backend::ReadReply, BackendError> {
        let objects = self.objects.lock().unwrap();
        let contents = objects.get(path).cloned().ok_or(BackendError::NotFound)?;
        Ok(backend::ReadReply {
            revision: Self::revision(&contents),
            contents,
        })
    }

    async fn read_if_modified(
        &self,
        path: &str,
        expected: &backend::Revision,
    ) -> Result<backend::ReadReply, BackendError> {
        let reply = self.read(path).await?;
        if &reply.revision == expected {
            Err(BackendError::Precondition)
        } else {
            Ok(reply)
        }
    }

    async fn write_if(
        &self,
        path: &str,
        value: Vec<u8>,
        expected: &backend::Revision,
    ) -> Result<backend::Revision, BackendError> {
        let mut objects = self.objects.lock().unwrap();
        let current = objects.get_mut(path).ok_or(BackendError::NotFound)?;
        if &Self::revision(current) != expected {
            return Err(BackendError::Precondition);
        }
        *current = value;
        Ok(Self::revision(current))
    }

    async fn write_if_not_exists(
        &self,
        path: &str,
        value: Vec<u8>,
    ) -> Result<backend::Revision, BackendError> {
        let mut objects = self.objects.lock().unwrap();
        if objects.contains_key(path) {
            return Err(BackendError::Precondition);
        }
        let revision = Self::revision(&value);
        objects.insert(path.to_string(), value);
        Ok(revision)
    }

    async fn delete_if(
        &self,
        path: &str,
        expected: &backend::Revision,
    ) -> Result<(), BackendError> {
        let mut objects = self.objects.lock().unwrap();
        let current = objects.get(path).ok_or(BackendError::NotFound)?;
        if &Self::revision(current) != expected {
            return Err(BackendError::Precondition);
        }
        objects.remove(path);
        Ok(())
    }

    async fn list(
        &self,
        _prefix: &str,
        _cursor: Option<&backend::ListCursor>,
        _limit: backend::ListLimit,
    ) -> Result<backend::ListPage, BackendError> {
        Ok(backend::ListPage::default())
    }
}

// Model invariant: a rejected CAS neither advances the expected observation
// nor installs the proposed value.
#[tokio::test]
async fn cas_rejection_advances_nothing() {
    let mem = Arc::new(MemoryBackend::new());
    let backend: Arc<dyn Backend> = Arc::new(mem);
    let s1 = bytes_store(backend.clone());
    let s2 = bytes_store(backend);

    let obs = s1
        .create("p", None, v(b"a"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();
    replace_value(&s2, &obs, v(b"b")).await;

    let before = s1.currentness_barrier();
    let r = s1.replace(&obs, v(b"c")).await.unwrap();
    assert!(!r.is_applied());
    assert!(
        !obs.is_current_after(before),
        "rejection must not advance the observation"
    );
    let got = s1.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(
        got.value().unwrap().as_slice(),
        b"b",
        "proposed value not installed"
    );
}

// Model invariant: an in-doubt CAS makes all discoverable path knowledge
// in doubt and does not advance the observation's watermark. The
// underlying write may still have landed, which a later `Any` read discovers.
#[tokio::test]
async fn cas_in_doubt_makes_path_in_doubt() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let backend: Arc<dyn Backend> = hook.clone();
    let s = bytes_store(backend);

    let obs = s
        .create("p", None, v(b"a"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();
    let before = s.currentness_barrier();

    // The write lands but its acknowledgement is lost.
    hook.set_after(|op, outcome| {
        ready(
            if matches!(op, BackendOp::WriteIf { .. }) && outcome.is_success() {
                Err(BackendError::Unavailable("lost ack".into()))
            } else {
                Ok(())
            },
        )
    });
    let err = s.replace(&obs, v(b"b")).await.unwrap_err();
    assert!(matches!(err, StorageError::Unavailable(_)));
    hook.clear_after();

    assert!(
        !obs.is_current_after(before),
        "an in-doubt outcome must not advance the observation"
    );
    // The path became in doubt, so Any re-reads and finds the write
    // that actually landed.
    let got = s.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(got.value().unwrap().as_slice(), b"b");
}

// Model invariant: a failed (never-landed) mutation publishes nothing.
#[tokio::test]
async fn failed_mutation_is_not_published() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let backend: Arc<dyn Backend> = hook.clone();
    let s = bytes_store(backend);

    // Cache a confirmed absence first.
    assert!(!s.read("p", Requirement::ANY).await.unwrap().exists());

    hook.set_before(|op| {
        ready(if matches!(op, BackendOp::WriteIfNotExists { .. }) {
            Err(BackendError::other("boom"))
        } else {
            Ok(())
        })
    });
    assert!(matches!(
        s.create("p", None, v(b"x")).await,
        Err(StorageError::Backend { .. })
    ));
    hook.clear_before();

    let got = s.read("p", Requirement::ANY).await.unwrap();
    assert!(!got.exists(), "a failed create must not publish its value");
}

// Conditional mutations are state-based: an old absence predicate is safe
// to execute after the path existed and became absent again.
#[tokio::test]
async fn create_executes_after_absence_aba() {
    let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = rec.log();
    let backend: Arc<dyn Backend> = rec;
    let local = bytes_store(backend.clone());
    let peer = bytes_store(backend);

    let absent = local.read("p", Requirement::ANY).await.unwrap();
    let other_absent = local.read("q", Requirement::ANY).await.unwrap();
    let present = create_value(&peer, "p", v(b"temporary")).await;
    peer.delete(&present).await.unwrap();
    clear(&log);

    let barrier = local.currentness_barrier();
    let receipt = local
        .create("p", Some(&absent), v(b"final"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap();
    assert!(receipt.confirms_expected(&absent, barrier));
    assert!(!receipt.confirms_expected(&other_absent, barrier));
    assert!(!receipt.confirms_expected(&present, barrier));
    let created = receipt.into_installed();
    assert_eq!(created.value().unwrap().as_slice(), b"final");
    assert_eq!(count(&log, "write_if_not_exists"), 1);
}

// Providers may derive revisions from content. Returning to the same bytes
// therefore restores the original CAS predicate, which remains valid.
#[tokio::test]
async fn cas_executes_after_revision_aba() {
    let content = Arc::new(ContentRevisionBackend::default());
    let backend: Arc<dyn Backend> = content.clone();
    let store = bytes_store(backend);
    let expected = create_value(&store, "p", v(b"a")).await;
    let other_path = create_value(&store, "q", v(b"a")).await;
    assert_eq!(expected.revision(), other_path.revision());
    content
        .delete_if("p", expected.revision().unwrap().backend())
        .await
        .unwrap();
    content
        .write_if_not_exists("p", b"a".to_vec())
        .await
        .unwrap();

    let barrier = store.currentness_barrier();
    let receipt = store
        .replace(&expected, v(b"b"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap();
    assert!(receipt.confirms_expected(&expected, barrier));
    assert!(!receipt.confirms_expected(&other_path, barrier));
    assert!(!receipt.confirms_expected(receipt.installed(), barrier));
    let replacement = receipt.into_installed();
    assert_eq!(replacement.value().unwrap().as_slice(), b"b");
}

// Model invariant: repeated conditional checks advance but never
// regress the watermark.
#[tokio::test]
async fn unchanged_conditional_reads_only_advance() {
    let (s, log) = store_rec();
    create_value(&s, "p", v(b"a")).await;

    let t1 = s.currentness_barrier();
    let w1 = s
        .read("p", Requirement::after(t1))
        .await
        .unwrap()
        .current_after();
    assert!(t1.is_reached_by(w1));
    let t2 = s.currentness_barrier();
    let w2 = s
        .read("p", Requirement::after(t2))
        .await
        .unwrap()
        .current_after();
    assert!(w2 >= w1, "watermark never regresses");
    assert_eq!(count(&log, "read_if_modified"), 2);
}

// Model invariant: negative caching. An absence is cached and re-served
// without a backend read; a create replaces it; a delete installs a fresh
// confirmed absence.
#[tokio::test]
async fn absence_is_cached_and_transitions() {
    let (s, log) = store_rec();
    assert!(!s.read("m", Requirement::ANY).await.unwrap().exists());
    assert_eq!(count(&log, "read"), 1);
    clear(&log);
    assert!(!s.read("m", Requirement::ANY).await.unwrap().exists());
    assert_eq!(count(&log, "read"), 0, "absence is cached");
    let stats = s.store.cache_stats_and_reset();
    assert_eq!((stats.l1_hits, stats.l1_misses), (1, 1));

    let present = create_value(&s, "m", v(b"x")).await;
    let got = s.read("m", Requirement::ANY).await.unwrap();
    assert_eq!(got.value().unwrap().as_slice(), b"x");

    let deleted = s.delete(&present).await.unwrap();
    assert!(deleted.is_absent());
    clear(&log);
    assert!(!s.read("m", Requirement::ANY).await.unwrap().exists());
    assert_eq!(count(&log, "read"), 0, "delete leaves cached absence");
}

// Model invariant: a successful conditional delete advances the exact
// expected state's evidence and publishes absence from the operation's
// invocation.
#[tokio::test]
async fn successful_delete_advances_expected_and_installs_absence() {
    let (s, log) = store_rec();
    let expected = create_value(&s, "p", v(b"a")).await;
    let before = s.currentness_barrier();

    let absent = s.delete(&expected).await.unwrap();

    assert!(absent.is_absent());
    assert!(absent.is_current_after(before));
    assert!(expected.is_current_after(before));
    assert_eq!(count(&log, "delete_if"), 1);
    clear(&log);
    assert!(s.read("p", Requirement::ANY).await.unwrap().is_absent());
    assert!(log.lock().unwrap().is_empty());
}

// Model invariant: NotFound is successful convergence on absence, but it
// does not prove that the retained present observation survived until this
// delete's invocation.
#[tokio::test]
async fn delete_not_found_converges_without_advancing_expected() {
    let memory = Arc::new(MemoryBackend::new());
    let recording = Arc::new(RecordingBackend::new(memory));
    let log = recording.log();
    let backend: Arc<dyn Backend> = recording;
    let local = bytes_store(backend.clone());
    let peer = bytes_store(backend);

    let expected = create_value(&local, "p", v(b"a")).await;
    let peer_observation = peer.read("p", Requirement::ANY).await.unwrap();
    peer.delete(&peer_observation).await.unwrap();
    let before = local.currentness_barrier();
    clear(&log);

    let absent = local.delete(&expected).await.unwrap();

    assert!(absent.is_absent());
    assert!(absent.is_current_after(before));
    assert!(!expected.is_current_after(before));
    assert_eq!(count(&log, "delete_if"), 1);
    clear(&log);
    assert!(local.read("p", Requirement::ANY).await.unwrap().is_absent());
    assert!(log.lock().unwrap().is_empty());
}

// A writer outside this database is not ordered by the local path lane. A
// sufficiently fresh read still discovers a recreation that happened while
// a local NotFound response was delayed.
#[tokio::test]
async fn fresh_read_discovers_external_recreation_after_delayed_not_found() {
    let content = Arc::new(ContentRevisionBackend::default());
    let inner: Arc<dyn Backend> = content.clone();
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let store = bytes_store(backend);
    let expected = create_value(&store, "p", v(b"a")).await;
    content
        .delete_if("p", expected.revision().unwrap().backend())
        .await
        .unwrap();

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    hook.set_after({
        let entered = entered.clone();
        let release = release.clone();
        move |operation, outcome| {
            let gate = matches!(operation, BackendOp::DeleteIf { path, .. } if *path == "p")
                && !outcome.is_success();
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                if gate {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });

    let deleting = tokio::spawn({
        let store = store.clone();
        async move { store.delete(&expected).await }
    });
    entered.notified().await;
    content
        .write_if_not_exists("p", b"a".to_vec())
        .await
        .unwrap();
    release.notify_one();

    assert!(deleting.await.unwrap().unwrap().is_absent());
    let bound = store.currentness_barrier();
    let current = store.read("p", Requirement::after(bound)).await.unwrap();
    assert!(current.exists());
    assert_eq!(current.value().unwrap().as_slice(), b"a");
}

// Model invariant: a stale conditional delete invalidates only its exact
// cached starting revision, forcing the next unbounded read to discover the
// winner without deleting it.
#[tokio::test]
async fn delete_rejection_invalidates_expected_and_preserves_winner() {
    let memory = Arc::new(MemoryBackend::new());
    let recording = Arc::new(RecordingBackend::new(memory));
    let log = recording.log();
    let backend: Arc<dyn Backend> = recording;
    let local = bytes_store(backend.clone());
    let peer = bytes_store(backend);

    let expected = create_value(&local, "p", v(b"a")).await;
    let peer_observation = peer.read("p", Requirement::ANY).await.unwrap();
    replace_value(&peer, &peer_observation, v(b"b")).await;
    let before = local.currentness_barrier();

    assert!(matches!(
        local.delete(&expected).await,
        Err(StorageError::Precondition)
    ));
    assert!(!expected.is_current_after(before));
    clear(&log);

    let current = local.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(current.value().unwrap().as_slice(), b"b");
    assert_eq!(count(&log, "read"), 1);
}

// Model invariant: a lost delete acknowledgement makes the path in doubt.
// The expected cache entry is invalidated and its evidence is not advanced,
// even when the underlying deletion actually landed.
#[tokio::test]
async fn delete_in_doubt_invalidates_expected_without_advancing_it() {
    let memory = Arc::new(MemoryBackend::new());
    let recording = Arc::new(RecordingBackend::new(memory));
    let log = recording.log();
    let inner: Arc<dyn Backend> = recording;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let store = bytes_store(backend);
    let expected = create_value(&store, "p", v(b"a")).await;
    let before = store.currentness_barrier();

    hook.set_after(|operation, outcome| {
        ready(
            if matches!(operation, BackendOp::DeleteIf { .. }) && outcome.is_success() {
                Err(BackendError::Unavailable("lost ack".into()))
            } else {
                Ok(())
            },
        )
    });
    assert!(matches!(
        store.delete(&expected).await,
        Err(StorageError::Unavailable(_))
    ));
    hook.clear_after();

    assert!(!expected.is_current_after(before));
    clear(&log);
    assert!(store.read("p", Requirement::ANY).await.unwrap().is_absent());
    assert_eq!(count(&log, "read"), 1);
}

// Model invariant: a definitive error raised before dispatch leaves the
// retained present entry usable because the backend knows deletion did not
// apply.
#[tokio::test]
async fn definitive_delete_error_keeps_expected_cached() {
    let memory = Arc::new(MemoryBackend::new());
    let recording = Arc::new(RecordingBackend::new(memory));
    let log = recording.log();
    let inner: Arc<dyn Backend> = recording;
    let hook = HookBackend::new(inner);
    let backend: Arc<dyn Backend> = hook.clone();
    let store = bytes_store(backend);
    let expected = create_value(&store, "p", v(b"a")).await;
    let before = store.currentness_barrier();

    hook.set_before(|operation| {
        ready(if matches!(operation, BackendOp::DeleteIf { .. }) {
            Err(BackendError::other("rejected before dispatch"))
        } else {
            Ok(())
        })
    });
    assert!(matches!(
        store.delete(&expected).await,
        Err(StorageError::Backend { .. })
    ));
    hook.clear_before();

    assert!(!expected.is_current_after(before));
    clear(&log);
    let current = store.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(current.value().unwrap().as_slice(), b"a");
    assert!(log.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delete_rejects_an_absence_observation_without_backend_io() {
    let (store, log) = store_rec();
    let absent = store.read("p", Requirement::ANY).await.unwrap();
    clear(&log);

    assert!(matches!(
        store.delete(&absent).await,
        Err(StorageError::Other { .. })
    ));
    assert!(log.lock().unwrap().is_empty());
}
