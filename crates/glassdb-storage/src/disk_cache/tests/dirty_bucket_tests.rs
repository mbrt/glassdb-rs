use super::*;

/// Media that fails the next write or the next sync on request.
#[derive(Clone)]
struct FailingMedia {
    inner: SimMedia,
    fail_write: Arc<AtomicBool>,
    fail_sync: Arc<AtomicBool>,
}

struct FailingFile {
    inner: Arc<dyn CacheFile>,
    media: FailingMedia,
}

impl FailingMedia {
    fn new() -> Self {
        Self {
            inner: SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1),
            fail_write: Arc::default(),
            fail_sync: Arc::default(),
        }
    }
}

fn injected() -> io::Error {
    io::Error::other("injected cache-media failure")
}

#[async_trait::async_trait]
impl CacheMedia for FailingMedia {
    async fn open_exclusive(&self, directory: &Path) -> io::Result<Arc<dyn CacheFile>> {
        Ok(Arc::new(FailingFile {
            inner: self.inner.open_exclusive(directory).await?,
            media: self.clone(),
        }))
    }
}

#[async_trait::async_trait]
impl CacheFile for FailingFile {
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
        if self.media.fail_write.swap(false, Ordering::SeqCst) {
            return Err(injected());
        }
        self.inner.write_all_at(bytes, offset).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        if self.media.fail_sync.swap(false, Ordering::SeqCst) {
            return Err(injected());
        }
        self.inner.sync_data().await
    }

    async fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all().await
    }
}

async fn open_failing(dir: &TempDir, media: &FailingMedia) -> PersistentCache {
    PersistentCache::open_with_geometry(
        config(dir),
        "db",
        id(1),
        COMPACT_GEOMETRY,
        Arc::new(CacheMetrics::new()),
        Arc::new(media.clone()),
    )
    .await
    .cache
}

/// Returns `count` paths, each in a different index bucket of a cache that
/// the test helpers open: compact geometry, [`config`] capacity, database
/// `db` and [`id`]`(1)`.
fn paths_in_different_buckets(count: usize) -> Vec<Arc<str>> {
    let format = CacheFormat::new(COMPACT_GEOMETRY, TEST_CAPACITY, "db", id(1)).unwrap();
    let mut buckets = Vec::new();
    let mut paths = Vec::new();
    for candidate in 0.. {
        let path = format!("db/object-{candidate}");
        let bucket = format.path_fingerprint(&path) % format.bucket_count();
        if !buckets.contains(&bucket) {
            buckets.push(bucket);
            paths.push(Arc::from(path));
        }
        if paths.len() == count {
            break;
        }
    }
    paths
}

async fn revision_of(cache: &PersistentCache, path: &Arc<str>) -> Option<Vec<u8>> {
    cache
        .lookup(path.clone())
        .await
        .map(|record| record.revision)
}

#[tokio::test]
async fn failed_replace_makes_only_its_bucket_dirty_until_a_write_clears_it() {
    let dir = TempDir::new().unwrap();
    let media = FailingMedia::new();
    let cache = open_failing(&dir, &media).await;
    let [changed, other] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
    publish(&cache, &changed, b"r1", b"old");
    publish(&cache, &other, b"r1", b"other");
    assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r1");

    // The record write of the replace fails, so the index keeps the
    // pointer to the superseded record.
    media.fail_write.store(true, Ordering::SeqCst);
    publish(&cache, &changed, b"r2", b"new");
    assert_eq!(revision_of(&cache, &changed).await, None);
    assert_eq!(revision_of(&cache, &other).await.unwrap(), b"r1");
    let stats = cache.metrics.snapshot_and_reset();
    assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");

    publish(&cache, &changed, b"r3", b"newer");
    assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r3");
    cache.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn failed_sync_makes_every_bucket_dirty_until_writes_clear_them() {
    let dir = TempDir::new().unwrap();
    let media = FailingMedia::new();
    let cache = open_failing(&dir, &media).await;
    let [first, second] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
    publish(&cache, &first, b"r1", b"first");
    publish(&cache, &second, b"r1", b"second");
    assert_eq!(revision_of(&cache, &first).await.unwrap(), b"r1");

    // The worker syncs the unsynced writes after its idle interval.
    media.fail_sync.store(true, Ordering::SeqCst);
    rt::sleep(Duration::from_secs(6)).await;
    assert!(
        !media.fail_sync.load(Ordering::SeqCst),
        "no sync in 6 s: the worker sync interval is longer"
    );
    assert_eq!(revision_of(&cache, &first).await, None);
    assert_eq!(revision_of(&cache, &second).await, None);

    publish(&cache, &second, b"r2", b"second");
    assert_eq!(revision_of(&cache, &second).await.unwrap(), b"r2");
    assert_eq!(revision_of(&cache, &first).await, None);
    cache.shutdown().await;
}

#[tokio::test]
async fn slow_lookup_makes_lookups_miss_until_the_media_call_returns() {
    let dir = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
    publish(&cache, "db/object", b"r1", b"body");
    let path = Arc::<str>::from("db/object");
    assert_eq!(revision_of(&cache, &path).await.unwrap(), b"r1");

    let mut pause = media.pause_next_operation();
    let slow = tokio::spawn({
        let cache = cache.clone();
        let path = path.clone();
        async move { cache.lookup(path).await }
    });
    pause.wait_until_entered().await;
    cache.note_slow_lookup();
    assert_eq!(revision_of(&cache, &path).await, None);

    pause.resume();
    assert!(slow.await.unwrap().is_some());
    assert_eq!(revision_of(&cache, &path).await.unwrap(), b"r1");
    cache.shutdown().await;
}

#[tokio::test]
async fn exhausted_change_limit_makes_the_bucket_of_the_path_dirty() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let [changed, other] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
    publish(&cache, &changed, b"r1", b"old");
    publish(&cache, &other, b"r1", b"other");
    assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r1");

    let held =
        std::iter::from_fn(|| cache.begin_change("db/held", Arc::new(PathChanges::default())))
            .collect::<Vec<_>>();
    let owner = Arc::new(PathChanges::default());
    assert!(cache.begin_change(&changed, owner.clone()).is_none());
    assert!(!owner.is_pending());
    drop(held);

    assert_eq!(revision_of(&cache, &changed).await, None);
    assert_eq!(revision_of(&cache, &other).await.unwrap(), b"r1");
    cache.shutdown().await;
}

#[tokio::test]
async fn full_required_queue_makes_the_bucket_of_the_path_dirty() {
    let dir = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
    let [changed, other] = <[_; 2]>::try_from(paths_in_different_buckets(2)).unwrap();
    publish(&cache, &changed, b"r1", b"old");
    publish(&cache, &other, b"r1", b"other");
    assert_eq!(revision_of(&cache, &changed).await.unwrap(), b"r1");

    // Hold the worker in one media call and fill its queue.
    let mut pause = media.pause_next_operation();
    let held = tokio::spawn({
        let cache = cache.clone();
        let path = other.clone();
        async move { cache.lookup(path).await }
    });
    pause.wait_until_entered().await;
    let advance = || {
        cache.advance_watermarks([(
            other.clone(),
            Arc::new(PathChanges::default()) as Arc<dyn PathChangeOwner>,
            b"r1".to_vec(),
            point(2),
        )])
    };
    while advance() {}
    let change = cache
        .begin_change(&changed, Arc::new(PathChanges::default()))
        .unwrap();
    cache.invalidate(changed.clone(), change);

    pause.resume();
    held.await.unwrap();
    assert_eq!(revision_of(&cache, &changed).await, None);
    assert_eq!(revision_of(&cache, &other).await.unwrap(), b"r1");
    cache.shutdown().await;
}
