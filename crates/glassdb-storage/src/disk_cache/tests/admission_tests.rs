use super::*;

#[tokio::test]
async fn a_stored_record_goes_in_only_while_its_path_does_not_change() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let encoded = || EncodedBody {
        revision: b"r1".to_vec(),
        body: b"body".to_vec(),
        evidence: PersistedEvidence {
            current_after: point(8),
            start: Some(point(10)),
            parts: parts(),
        },
    };
    let store = |path: &str, owner: &Arc<PathChanges>| {
        cache.store(Arc::from(path), owner.clone(), encoded())
    };
    let hit = |path: &str, owner: &Arc<PathChanges>| {
        cache.record_present_hit(&Arc::from(path), owner.clone());
    };

    let kept = Arc::new(PathChanges::default());
    hit("db/kept", &kept);
    assert!(cache.wants("db/kept"));
    assert!(store("db/kept", &kept));
    // A change of the path after the call can make the record obsolete.
    let changed = Arc::new(PathChanges::default());
    hit("db/changed", &changed);
    assert!(store("db/changed", &changed));
    drop(cache.begin_change("db/changed", changed.clone()).unwrap());
    // So can a change that is pending at the call. Then only a lookup of the
    // revision finds the record.
    let pending = Arc::new(PathChanges::default());
    hit("db/pending", &pending);
    let change = cache.begin_change("db/pending", pending.clone()).unwrap();
    assert!(store("db/pending", &pending));
    drop(change);

    let record = cache.lookup(Arc::from("db/kept")).await.unwrap();
    assert_eq!(record.body, b"body");
    assert_eq!(record.evidence.start, Some(point(10)));
    assert_eq!(record.evidence.parts, parts());
    for path in ["db/changed", "db/pending"] {
        assert!(cache.lookup(Arc::from(path)).await.is_none());
        let state = cache.lookup_state(Arc::from(path), b"r1".to_vec()).await;
        assert_eq!(state.unwrap().body, b"body");
        let other = cache.lookup_state(Arc::from(path), b"r2".to_vec()).await;
        assert!(other.is_none());
    }

    // A path with no hit stays out.
    assert!(!cache.wants("db/unused"));
    cache.shutdown().await;
}

#[tokio::test]
async fn segment_ring_reuses_the_oldest_segment() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    for index in 0..450 {
        publish(&cache, &format!("db/object-{index}"), b"r1", b"body");
    }

    assert!(cache.lookup(Arc::from("db/object-0")).await.is_none());
    assert_eq!(
        cache.lookup(Arc::from("db/object-449")).await.unwrap().body,
        b"body"
    );
    cache.shutdown().await;
}

#[tokio::test]
async fn full_index_bucket_evicts_its_oldest_pointer() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let disk = &cache.inner.as_ref().unwrap().shared.disk;
    let bucket_count = disk.format.bucket_count();
    let mut paths = Vec::new();
    let mut candidate = 0;
    while paths.len() <= 128 {
        let path = format!("db/collision-{candidate}");
        if disk.path_fingerprint(&path).is_multiple_of(bucket_count) {
            paths.push(path);
        }
        candidate += 1;
    }
    for path in &paths {
        publish(&cache, path, b"r1", b"body");
    }

    assert!(cache.lookup(Arc::from(paths[0].as_str())).await.is_none());
    assert_eq!(
        cache
            .lookup(Arc::from(paths.last().unwrap().as_str()))
            .await
            .unwrap()
            .body,
        b"body"
    );
    cache.shutdown().await;
}

#[tokio::test]
async fn a_full_index_bucket_evicts_its_oldest_superseded_pointer_first() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let disk = &cache.inner.as_ref().unwrap().shared.disk;
    let bucket = |path: &str| disk.path_fingerprint(path) % disk.format.bucket_count();
    let hot = "db/hot";
    let older = (0..)
        .map(|index| format!("db/older-{index}"))
        .find(|path| bucket(path) == bucket(hot))
        .unwrap();
    publish(&cache, &older, b"r1", b"body");
    for version in 0..100_u32 {
        publish(&cache, hot, &version.to_le_bytes(), b"body");
    }

    let state = async |version: u32| {
        let revision = version.to_le_bytes().to_vec();
        cache.lookup_state(Arc::from(hot), revision).await.is_some()
    };
    assert!(cache.lookup(Arc::from(older.as_str())).await.is_some());
    assert!(!state(0).await);
    assert!(state(98).await && state(99).await);
    cache.shutdown().await;
}

#[tokio::test]
async fn record_larger_than_a_segment_is_not_admitted() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let segment_bytes = cache
        .inner
        .as_ref()
        .unwrap()
        .shared
        .disk
        .format
        .segment_bytes() as usize;
    publish(&cache, "db/oversized", b"r1", &vec![0; segment_bytes]);

    assert!(cache.lookup(Arc::from("db/oversized")).await.is_none());
    cache.shutdown().await;
}

#[tokio::test]
async fn pending_change_retains_its_owner_until_release() {
    struct TestOwner {
        path_changes: PathChanges,
        dropped: Arc<AtomicBool>,
    }

    impl PathChangeOwner for TestOwner {
        fn path_changes(&self) -> &PathChanges {
            &self.path_changes
        }
    }

    impl Drop for TestOwner {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let dropped = Arc::new(AtomicBool::new(false));
    let owner = Arc::new(TestOwner {
        path_changes: PathChanges::default(),
        dropped: dropped.clone(),
    });
    let change = cache.begin_change("db/object", owner.clone()).unwrap();

    drop(owner);
    assert!(!dropped.load(Ordering::SeqCst));
    drop(change);
    assert!(dropped.load(Ordering::SeqCst));

    cache.shutdown().await;
}

#[tokio::test]
async fn newer_path_change_cancels_an_older_admission() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let path_changes = Arc::new(PathChanges::default());
    let older = cache
        .begin_change("db/object", path_changes.clone())
        .unwrap();
    let newer = cache
        .begin_change("db/object", path_changes.clone())
        .unwrap();

    cache.replace(
        Arc::from("db/object"),
        EncodedBody {
            revision: b"r1".to_vec(),
            body: b"old".to_vec(),
            evidence: PersistedEvidence {
                current_after: point(1),
                start: None,
                parts: PartStarts::default(),
            },
        },
        older,
    );
    cache.replace(
        Arc::from("db/object"),
        EncodedBody {
            revision: b"r2".to_vec(),
            body: b"new".to_vec(),
            evidence: PersistedEvidence {
                current_after: point(2),
                start: None,
                parts: PartStarts::default(),
            },
        },
        newer,
    );

    let record = cache.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.revision, b"r2");
    assert_eq!(record.body, b"new");
    assert!(!path_changes.is_pending());
    cache.shutdown().await;
}
