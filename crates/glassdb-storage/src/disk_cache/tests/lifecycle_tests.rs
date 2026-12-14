use super::*;

#[tokio::test]
async fn lookup_is_ordered_with_worker_writes() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    publish(&cache, "db/object", b"r1", b"body");

    let record = cache.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.revision, b"r1");
    assert_eq!(record.body, b"body");

    cache.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_returns_when_media_operation_is_stalled() {
    let dir = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
    let mut pause = media.pause_next_operation();
    publish(&cache, "db/object", b"r1", b"body");
    pause.wait_until_entered().await;

    cache.shutdown().await;
    assert!(
        cache
            .begin_change("db/object", Arc::new(PathChanges::default()))
            .is_none()
    );
    pause.resume();
}

#[tokio::test]
async fn clean_reopen_preserves_record_and_identity_change_discards() {
    let dir = TempDir::new().unwrap();
    let first_id = id(1);
    let cache = open(&dir, first_id).await;
    publish_at(&cache, "db/object", b"r1", b"body", point(17));
    cache.shutdown().await;
    drop(cache);

    let opened = open_result(&dir, first_id).await;
    assert_eq!(opened.last_sequence_point, Some(point(17)));
    let reopened = opened.cache;
    let got = reopened.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(got.revision, b"r1");
    assert_eq!(got.body, b"body");
    assert_eq!(got.evidence.current_after, point(17));
    reopened.shutdown().await;
    drop(reopened);

    let different = open(&dir, id(2)).await;
    assert!(different.lookup(Arc::from("db/object")).await.is_none());
    different.shutdown().await;
}

#[tokio::test]
async fn concurrent_owner_is_disabled_without_disturbing_the_owner() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let owner = open(&dir, database_id).await;
    let contender = open_result_within(&dir, database_id, Duration::from_millis(200))
        .await
        .cache;

    assert!(
        contender
            .begin_change("db/object", Arc::new(PathChanges::default()))
            .is_none()
    );
    let stats = contender.metrics.snapshot_and_reset();
    assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");

    publish(&owner, "db/object", b"r1", b"body");
    owner.shutdown().await;
    drop(owner);
    let reopened = open(&dir, database_id).await;
    assert_eq!(
        reopened.lookup(Arc::from("db/object")).await.unwrap().body,
        b"body"
    );
    reopened.shutdown().await;
}

/// Media whose `sync_data` keeps its file alive after the caller is
/// dropped while a gate is closed. It models a blocking system call that an
/// aborted worker cannot interrupt.
struct StallableMedia {
    inner: SimMedia,
    open: tokio::sync::watch::Receiver<bool>,
    blocked: Arc<tokio::sync::Notify>,
    stalled: Arc<tokio::sync::Notify>,
}

struct StallableFile {
    inner: Arc<dyn CacheFile>,
    open: tokio::sync::watch::Receiver<bool>,
    stalled: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl CacheMedia for StallableMedia {
    async fn open_exclusive(&self, directory: &Path) -> io::Result<Arc<dyn CacheFile>> {
        let inner = match self.inner.open_exclusive(directory).await {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                self.blocked.notify_one();
                return Err(error);
            }
            result => result?,
        };
        Ok(Arc::new(StallableFile {
            inner,
            open: self.open.clone(),
            stalled: self.stalled.clone(),
        }))
    }
}

#[async_trait::async_trait]
impl CacheFile for StallableFile {
    async fn len(&self) -> io::Result<u64> {
        self.inner.len().await
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len).await
    }

    async fn allocate(&self, len: u64) -> io::Result<()> {
        self.inner.allocate(len).await
    }

    async fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        self.inner.read_exact_at(bytes, offset).await
    }

    async fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
        self.inner.write_all_at(bytes, offset).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        if !*self.open.borrow() {
            self.stalled.notify_one();
        }
        let inner = self.inner.clone();
        let mut open = self.open.clone();
        rt::spawn(async move {
            let result = inner.sync_data().await;
            let _ = open.wait_for(|is_open| *is_open).await;
            result
        })
        .await
        .expect("detached sync task panicked")
    }

    async fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all().await
    }
}

#[tokio::test]
async fn open_waits_for_an_aborted_worker_to_release_the_lock() {
    let dir = TempDir::new().unwrap();
    let (gate, open) = tokio::sync::watch::channel(true);
    let blocked = Arc::new(tokio::sync::Notify::new());
    let media = Arc::new(StallableMedia {
        inner: SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1),
        open,
        blocked: blocked.clone(),
        stalled: Arc::default(),
    });
    let open_cache = |config| {
        PersistentCache::open_with_geometry(
            config,
            "db",
            id(1),
            COMPACT_GEOMETRY,
            Arc::new(CacheMetrics::new()),
            media.clone(),
        )
    };
    let cache = open_cache(PersistentCacheConfig {
        shutdown_timeout: Duration::from_millis(100),
        ..config(&dir)
    })
    .await
    .cache;
    publish_at(&cache, "db/object", b"r1", b"body", point(17));

    // The sync of the clean shutdown stalls, so the shutdown times out and
    // aborts the worker. The detached sync still holds the file and its lock.
    gate.send(false).unwrap();
    cache.shutdown().await;
    assert!(
        cache
            .begin_change("db/object", Arc::new(PathChanges::default()))
            .is_none()
    );
    drop(cache);

    // The detached sync returns only after an open found the lock held.
    let release = async {
        blocked.notified().await;
        gate.send(true).unwrap();
    };
    let (opened, ()) = tokio::join!(open_cache(config(&dir)), release);

    assert!(
        opened
            .cache
            .begin_change("db/object", Arc::new(PathChanges::default()))
            .is_some()
    );
    opened.cache.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn lookups_and_writes_do_not_wait_for_a_stalled_sync() {
    let dir = TempDir::new().unwrap();
    let (gate, open) = tokio::sync::watch::channel(true);
    let stalled = Arc::new(tokio::sync::Notify::new());
    let media = Arc::new(StallableMedia {
        inner: SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1),
        open,
        blocked: Arc::default(),
        stalled: stalled.clone(),
    });
    let cache = PersistentCache::open_with_geometry(
        config(&dir),
        "db",
        id(1),
        COMPACT_GEOMETRY,
        Arc::new(CacheMetrics::new()),
        media,
    )
    .await
    .cache;
    publish(&cache, "db/first", b"r1", b"first");

    // The worker starts the sync of the first write after its idle
    // interval, and the sync stalls.
    gate.send(false).unwrap();
    stalled.notified().await;
    publish(&cache, "db/second", b"r1", b"second");
    for path in ["db/first", "db/second"] {
        let found = rt::timeout(Duration::from_secs(1), cache.lookup(Arc::from(path)))
            .await
            .expect("the lookup waited for the stalled sync");
        assert_eq!(found.unwrap().revision, b"r1");
    }

    gate.send(true).unwrap();
    cache.shutdown().await;
    assert_eq!(cache.metrics.snapshot_and_reset().l2_errors, 0);
}

#[tokio::test]
async fn exhausted_sequence_point_reinitializes_the_cache() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let first = open_sim_result(&dir, database_id, media.clone())
        .await
        .cache;
    publish_at(&first, "db/object", b"r1", b"body", point(u64::MAX));
    assert!(first.lookup(Arc::from("db/object")).await.is_some());
    first.shutdown().await;
    drop(first);

    let opened = open_sim_result(&dir, database_id, media).await;
    assert_eq!(opened.last_sequence_point, None);
    let cache = opened.cache;
    assert!(cache.lookup(Arc::from("db/object")).await.is_none());
    publish(&cache, "db/other", b"r1", b"other");
    assert_eq!(
        cache.lookup(Arc::from("db/other")).await.unwrap().body,
        b"other"
    );
    cache.shutdown().await;
}

#[tokio::test]
async fn a_write_during_a_sync_stays_for_the_next_sync() {
    let dir = TempDir::new().unwrap();
    let (_disk, mut writer, _) = open_disk(
        config(&dir),
        "db",
        id(1),
        COMPACT_GEOMETRY,
        Arc::new(CacheMetrics::new()),
        Arc::new(SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1)),
    )
    .await
    .unwrap();
    let encoded = |body: &[u8]| EncodedBody {
        revision: b"r1".to_vec(),
        body: body.to_vec(),
        evidence: PersistedEvidence {
            current_after: point(1),
            start: None,
            parts: PartStarts::default(),
        },
    };
    writer.append("db/first", &encoded(b"first")).await.unwrap();
    writer.start_sync(true);
    writer
        .append("db/second", &encoded(b"second"))
        .await
        .unwrap();
    writer.finish_sync().await.unwrap();

    writer.start_sync(true);
    assert!(
        writer.is_syncing(),
        "the first sync counted a write that came after its start"
    );
    writer.finish_sync().await.unwrap();
    writer.start_sync(true);
    assert!(!writer.is_syncing());
}

#[tokio::test]
async fn unclean_reopen_keeps_completed_records_without_reusing_the_old_tail() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let metrics = Arc::new(CacheMetrics::new());
    let (disk, mut writer, _) = open_disk(
        config(&dir),
        "db",
        database_id,
        COMPACT_GEOMETRY,
        metrics,
        Arc::new(media.clone()),
    )
    .await
    .unwrap();
    let old_slot = writer
        .append(
            "db/object",
            &EncodedBody {
                revision: b"r1".to_vec(),
                body: b"body".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(1),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
        )
        .await
        .unwrap();
    writer.start_sync(true);
    assert!(writer.is_syncing());
    writer.finish_sync().await.unwrap();
    drop(writer);
    drop(disk);

    let metrics = Arc::new(CacheMetrics::new());
    let (disk, mut recovered, last_sequence_point) = open_disk(
        config(&dir),
        "db",
        database_id,
        COMPACT_GEOMETRY,
        metrics,
        Arc::new(media),
    )
    .await
    .unwrap();
    assert_eq!(last_sequence_point, Some(point(1)));
    assert_eq!(
        disk.lookup("db/object")
            .await
            .unwrap()
            .unwrap()
            .encoded
            .body,
        b"body"
    );
    let recovered_slot = recovered
        .append(
            "db/new",
            &EncodedBody {
                revision: b"r2".to_vec(),
                body: b"new".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(2),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
        )
        .await
        .unwrap();
    let old_end = old_slot.record_offset + old_slot.record_bytes;
    // Recovery does not reuse the old tail.
    assert!(recovered_slot.record_offset > old_end);
    assert_eq!(
        disk.lookup("db/object")
            .await
            .unwrap()
            .unwrap()
            .encoded
            .body,
        b"body"
    );
}
