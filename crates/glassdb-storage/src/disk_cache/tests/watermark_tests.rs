use super::*;

#[tokio::test]
async fn reopen_scans_the_maximum_persisted_sequence_point() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let cache = open(&dir, database_id).await;
    publish_at(&cache, "db/low", b"r1", b"low", point(8));
    publish_at(&cache, "db/high", b"r2", b"high", point(34));
    publish_at(&cache, "db/middle", b"r3", b"middle", point(21));
    cache.shutdown().await;
    drop(cache);

    let opened = open_result(&dir, database_id).await;
    assert_eq!(opened.last_sequence_point, Some(point(34)));
    let reopened = opened.cache;
    reopened.shutdown().await;
}

#[tokio::test]
async fn record_keeps_its_start() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    publish_with_start(
        &cache,
        "db/observed",
        b"r1",
        b"a",
        point(17),
        Some(point(19)),
    );
    publish_at(&cache, "db/unknown", b"r2", b"b", point(18));

    let observed = cache.lookup(Arc::from("db/observed")).await.unwrap();
    assert_eq!(observed.evidence.current_after, point(17));
    assert_eq!(observed.evidence.start, Some(point(19)));
    let unknown = cache.lookup(Arc::from("db/unknown")).await.unwrap();
    assert_eq!(unknown.evidence.start, None);
    cache.shutdown().await;
}

fn advance(cache: &PersistentCache, path: &str, revision: &[u8], current_after: SequencePoint) {
    assert!(cache.advance_watermark(
        Arc::from(path),
        Arc::new(PathChanges::default()),
        revision.to_vec(),
        current_after,
    ));
}

#[tokio::test]
async fn advance_updates_the_slot_watermark() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    publish_with_start(&cache, "db/object", b"r1", b"a", point(8), Some(point(10)));
    advance(&cache, "db/object", b"r1", point(30));

    let record = cache.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.body, b"a");
    assert_eq!(record.evidence.current_after, point(30));
    assert_eq!(record.evidence.start, Some(point(10)));

    // An older watermark never lowers the slot.
    advance(&cache, "db/object", b"r1", point(20));
    let record = cache.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.evidence.current_after, point(30));
    cache.shutdown().await;
}

#[tokio::test]
async fn shutdown_advances_need_no_optional_reservation() {
    let dir = TempDir::new().unwrap();
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let cache = open_sim_result(&dir, id(1), media.clone()).await.cache;
    // The worker stays in the media call of the publication, so single
    // advances fill the optional work, as a large shutdown flush of them
    // would.
    let mut pause = media.pause_next_operation();
    publish_with_start(&cache, "db/object", b"r1", b"a", point(8), Some(point(10)));
    pause.wait_until_entered().await;
    let single = || {
        cache.advance_watermark(
            Arc::from("db/object"),
            Arc::new(PathChanges::default()),
            b"r1".to_vec(),
            point(20),
        )
    };
    while single() {}
    assert!(cache.advance_watermarks([(
        Arc::<str>::from("db/object"),
        Arc::new(PathChanges::default()) as Arc<dyn PathChangeOwner>,
        b"r1".to_vec(),
        point(30),
    )]));
    pause.resume();
    // The shutdown drains the queue, so that lookups can reserve again.
    cache.shutdown().await;
    drop(cache);

    let reopened = open_sim_result(&dir, id(1), media).await.cache;
    let record = reopened.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.evidence.current_after, point(30));
    reopened.shutdown().await;
}

#[tokio::test]
async fn advance_for_another_revision_is_ignored() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    publish_with_start(&cache, "db/object", b"r2", b"a", point(8), Some(point(10)));
    advance(&cache, "db/object", b"r1", point(30));
    advance(&cache, "db/other", b"r2", point(30));

    let record = cache.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.revision, b"r2");
    assert_eq!(record.evidence.current_after, point(8));
    assert!(cache.lookup(Arc::from("db/other")).await.is_none());
    cache.shutdown().await;
}

#[tokio::test]
async fn advance_during_a_path_change_is_ignored() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    publish_at(&cache, "db/object", b"r1", b"a", point(8));
    let path = Arc::<str>::from("db/object");

    // A change starts after the advance is queued.
    let owner = Arc::new(PathChanges::default());
    assert!(cache.advance_watermark(path.clone(), owner.clone(), b"r1".to_vec(), point(30)));
    let later = cache.begin_change(&path, owner.clone()).unwrap();
    assert_eq!(
        cache
            .lookup(path.clone())
            .await
            .unwrap()
            .evidence
            .current_after,
        point(8)
    );
    drop(later);

    // A change is still pending when the worker takes the advance.
    let owner = Arc::new(PathChanges::default());
    let pending = cache.begin_change(&path, owner.clone()).unwrap();
    assert!(cache.advance_watermark(path.clone(), owner.clone(), b"r1".to_vec(), point(40)));
    assert_eq!(
        cache
            .lookup(path.clone())
            .await
            .unwrap()
            .evidence
            .current_after,
        point(8)
    );
    drop(pending);
    cache.shutdown().await;
}

#[tokio::test]
async fn advance_after_a_queued_replace_of_the_same_state_applies() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    let path = Arc::<str>::from("db/object");
    let owner = Arc::new(PathChanges::default());
    let change = cache.begin_change(&path, owner.clone()).unwrap();
    cache.replace(
        path.clone(),
        EncodedBody {
            revision: b"r1".to_vec(),
            body: b"a".to_vec(),
            evidence: PersistedEvidence {
                current_after: point(8),
                start: None,
                parts: PartStarts::default(),
            },
        },
        change,
    );
    assert!(cache.advance_watermark(path.clone(), owner, b"r1".to_vec(), point(30)));
    assert_eq!(
        cache.lookup(path).await.unwrap().evidence.current_after,
        point(30)
    );
    cache.shutdown().await;
}

#[tokio::test]
async fn corrupt_slot_watermark_is_a_miss() {
    let dir = TempDir::new().unwrap();
    let cache = open(&dir, id(1)).await;
    publish_at(&cache, "db/object", b"r1", b"a", point(8));
    advance(&cache, "db/object", b"r1", point(30));
    assert_eq!(
        cache
            .lookup(Arc::from("db/object"))
            .await
            .unwrap()
            .evidence
            .current_after,
        point(30)
    );

    let disk = &cache.inner.as_ref().unwrap().shared.disk;
    let slot = disk.current_slot("db/object").await.unwrap().unwrap();
    let encoded = disk.format.encode_slot(slot);
    let bucket = slot.fingerprint % disk.format.bucket_count();
    let bucket_offset = disk.format.metadata_bytes() + bucket * disk.format.block_bytes();
    let mut bytes = vec![0; disk.format.block_bytes() as usize];
    disk.file
        .read_exact_at(&mut bytes, bucket_offset)
        .await
        .unwrap();
    let slot_offset = bucket_offset
        + bytes
            .windows(encoded.len())
            .position(|window| window == encoded)
            .unwrap() as u64;
    // Claim a larger watermark than the advance wrote.
    let forged = Slot {
        current_after: point(1000),
        ..slot
    };
    disk.file
        .write_all_at(&disk.format.encode_slot(forged), slot_offset)
        .await
        .unwrap();

    assert!(cache.lookup(Arc::from("db/object")).await.is_none());
    advance(&cache, "db/object", b"r1", point(2000));
    assert!(cache.lookup(Arc::from("db/object")).await.is_none());
    cache.shutdown().await;
}

#[tokio::test]
async fn reopen_maximum_covers_an_advanced_watermark() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let cache = open(&dir, database_id).await;
    publish_with_start(&cache, "db/object", b"r1", b"a", point(8), Some(point(10)));
    publish_at(&cache, "db/high", b"r2", b"b", point(34));
    advance(&cache, "db/object", b"r1", point(50));
    cache.shutdown().await;
    drop(cache);

    let opened = open_result(&dir, database_id).await;
    assert_eq!(opened.last_sequence_point, Some(point(50)));
    let record = opened.cache.lookup(Arc::from("db/object")).await.unwrap();
    assert_eq!(record.evidence.current_after, point(50));
    assert_eq!(record.evidence.start, Some(point(10)));
    opened.cache.shutdown().await;
}

#[tokio::test]
async fn reopen_maximum_covers_a_start_after_the_watermark() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let cache = open(&dir, database_id).await;
    publish_with_start(
        &cache,
        "db/observed",
        b"r1",
        b"a",
        point(8),
        Some(point(40)),
    );
    publish_at(&cache, "db/high", b"r2", b"b", point(34));
    cache.shutdown().await;
    drop(cache);

    let opened = open_result(&dir, database_id).await;
    assert_eq!(opened.last_sequence_point, Some(point(40)));
    opened.cache.shutdown().await;
}

// E1: a lookup of a revision can return a superseded record after a reopen, so
// the new timeline must follow it too.
#[tokio::test]
async fn reopen_maximum_covers_a_superseded_record() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let cache = open(&dir, database_id).await;
    publish_at(&cache, "db/low", b"r1", b"a", point(10));
    publish_with_start(&cache, "db/object", b"r1", b"b", point(50), Some(point(40)));
    let change = cache
        .begin_change("db/object", Arc::new(PathChanges::default()))
        .unwrap();
    cache.invalidate(Arc::from("db/object"), change);
    cache.shutdown().await;
    drop(cache);

    let opened = open_result(&dir, database_id).await;
    assert_eq!(opened.last_sequence_point, Some(point(50)));
    let path: Arc<str> = Arc::from("db/object");
    assert!(opened.cache.lookup(path.clone()).await.is_none());
    let state = opened.cache.lookup_state(path, b"r1".to_vec()).await;
    assert_eq!(state.unwrap().evidence.current_after, point(50));
    opened.cache.shutdown().await;
}
