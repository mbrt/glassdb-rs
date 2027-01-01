use super::*;

// The corruption tests damage the first body byte of this record.
const DAMAGED_REVISION: &[u8] = b"r1";
const DAMAGED_BODY: &[u8] = b"body";

fn body_offset(slot: &Slot) -> u64 {
    slot.record_offset + CacheFormat::record_prefix_bytes(DAMAGED_REVISION.len()) as u64
}

fn assert_zero_padded_vector(label: &str, actual: &[u8], prefix: &[u8]) {
    assert_eq!(
        &actual[..prefix.len()],
        prefix,
        "{label} prefix drifted: {:02x?}",
        &actual[..prefix.len()]
    );
    assert!(
        actual[prefix.len()..].iter().all(|byte| *byte == 0),
        "{label} padding is not zero"
    );
}

// Golden vectors for the compact persistent format. The expected bytes and
// offsets are deliberately independent of the format helpers so any on-disk
// change is explicit.
#[tokio::test]
async fn persistent_format_bytes_and_clean_tail_are_golden() {
    const HEADER_PREFIX: [u8; 80] = [
        0x47, 0x4c, 0x32, 0x54, 0x45, 0x53, 0x54, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x37, 0xd7, 0xa4, 0x2b, 0x68, 0xb6, 0x6b, 0x29, 0xbd, 0xfc, 0x2d, 0xed, 0x12, 0x62,
        0x20, 0xf2, 0xcf, 0x1c, 0xd6, 0x64, 0x7d, 0x58, 0x6d, 0xa5, 0x36, 0xe9, 0x9a, 0xa9, 0xbd,
        0xd1, 0x61, 0x19, 0x5e, 0xdd, 0x10, 0x30, 0xf2, 0x40, 0xbf, 0x16, 0xa4, 0x87, 0x25, 0x5b,
        0x9a, 0x45, 0x6b, 0x18, 0xd2, 0x1c, 0x55, 0x42, 0x12, 0x8c, 0x33, 0xd1, 0xd7, 0xaa, 0x58,
        0xa0, 0x1e, 0xd0, 0x7a, 0x45,
    ];
    const SLOT: [u8; 64] = [
        0x9c, 0x9a, 0x09, 0x23, 0xc5, 0x92, 0x2a, 0x1a, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x13, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0xc3, 0xf4, 0xee, 0xc7, 0xdf, 0xde, 0xb0, 0xe8, 0x8a, 0xd3, 0xfb, 0xd1,
        0xab, 0xad, 0xad, 0xd3,
    ];
    const MARKER_PREFIX: [u8; 48] = [
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x0b, 0x42, 0x24, 0xad, 0x75, 0x04, 0x01, 0xe1, 0xa9, 0xf7, 0x99, 0xeb, 0xbd, 0x65,
        0xc6, 0x9b, 0x80, 0x09, 0x18, 0x70, 0x67, 0xbf, 0xd9, 0xff, 0x88, 0x09, 0x07, 0x38, 0xf8,
        0x32, 0xd0, 0x86,
    ];
    const RECORD_PREFIX: [u8; 86] = [
        0x02, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x13, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x2d, 0xbf, 0xff, 0x13, 0xa0, 0x36, 0xa6, 0x06, 0xc8, 0x2e, 0x34, 0xf1, 0xaf,
        0xc3, 0x47, 0x28, 0x52, 0x17, 0x17, 0xbc, 0xb3, 0x82, 0x71, 0xd5, 0xa2, 0xcf, 0x46, 0x53,
        0x7d, 0xa3, 0x5f, 0x03, 0x72, 0x31, 0x62, 0x6f, 0x64, 0x79, 0x15, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const HEADER_OFFSET: usize = 0;
    const MARKER_OFFSET: usize = 4 * 1024;
    const SLOT_OFFSET: usize = 24 * 1024;
    const RECORD_OFFSET: usize = 45_056;
    const CLEAN_TAIL: u64 = 49_152;

    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
    let metrics = Arc::new(CacheMetrics::new());
    let (disk, mut writer, last_sequence_point) = open_disk(
        config(&dir),
        "db",
        database_id,
        COMPACT_GEOMETRY,
        metrics,
        Arc::new(media.clone()),
    )
    .await
    .unwrap();
    let block_bytes = disk.format.block_bytes() as usize;
    let minimum_record_bytes = disk.format.minimum_record_bytes() as usize;
    assert_eq!(last_sequence_point, None);
    let slot = writer
        .append(
            "db/object",
            &EncodedBody {
                revision: b"r1".to_vec(),
                body: b"body".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(17),
                    start: Some(point(19)),
                    parts: parts(),
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(slot.record_offset, RECORD_OFFSET as u64);
    assert_eq!(slot.record_offset + slot.record_bytes, CLEAN_TAIL);
    writer.clean_shutdown().await.unwrap();

    let bytes = media.durable_bytes().unwrap();
    assert_zero_padded_vector(
        "persistent-cache header",
        &bytes[HEADER_OFFSET..HEADER_OFFSET + block_bytes],
        &HEADER_PREFIX,
    );
    assert_eq!(
        &bytes[SLOT_OFFSET..SLOT_OFFSET + SLOT.len()],
        SLOT,
        "persistent-cache slot drifted"
    );
    assert_zero_padded_vector(
        "persistent-cache clean-tail marker",
        &bytes[MARKER_OFFSET..MARKER_OFFSET + block_bytes],
        &MARKER_PREFIX,
    );
    assert_zero_padded_vector(
        "persistent-cache record",
        &bytes[RECORD_OFFSET..RECORD_OFFSET + minimum_record_bytes],
        &RECORD_PREFIX,
    );
    drop(writer);
    drop(disk);

    let metrics = Arc::new(CacheMetrics::new());
    let (disk, mut writer, last_sequence_point) = open_disk(
        config(&dir),
        "db",
        database_id,
        COMPACT_GEOMETRY,
        metrics,
        Arc::new(media),
    )
    .await
    .unwrap();
    assert_eq!(last_sequence_point, Some(point(19)));
    let record = disk.lookup("db/object").await.unwrap().unwrap();
    assert_eq!(record.encoded.revision, b"r1");
    assert_eq!(record.encoded.body, b"body");
    assert_eq!(record.encoded.evidence.current_after, point(17));
    assert_eq!(record.encoded.evidence.start, Some(point(19)));
    assert_eq!(record.encoded.evidence.parts, parts());
    let resumed = writer
        .append(
            "db/next",
            &EncodedBody {
                revision: b"r2".to_vec(),
                body: b"next".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(20),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed.record_offset, CLEAN_TAIL);
}

#[tokio::test]
async fn damaged_record_is_a_miss() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let first = open(&dir, database_id).await;
    publish(&first, "db/object", DAMAGED_REVISION, DAMAGED_BODY);
    first.shutdown().await;
    drop(first);

    let reopened = open(&dir, database_id).await;
    let inner = reopened.inner.as_ref().unwrap();
    let slot = inner
        .shared
        .disk
        .current_slot("db/object")
        .await
        .unwrap()
        .unwrap();
    let mut damaged = [0u8; 1];
    inner
        .shared
        .disk
        .file
        .read_exact_at(&mut damaged, body_offset(&slot))
        .await
        .unwrap();
    assert_eq!(damaged[0], DAMAGED_BODY[0]);
    damaged[0] ^= 0xff;
    inner
        .shared
        .disk
        .file
        .write_all_at(&damaged, body_offset(&slot))
        .await
        .unwrap();

    assert!(reopened.lookup(Arc::from("db/object")).await.is_none());
    let stats = reopened.metrics.snapshot_and_reset();
    assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");
    reopened.shutdown().await;
}

#[tokio::test]
async fn simulated_crash_never_fabricates_a_partially_published_record() {
    let dir = TempDir::new().unwrap();
    let database_id = id(1);
    let media = SimMedia::new(MediaFaultProfile::Healthy, (0..=255).collect(), 1);
    let cache = open_sim_result(&dir, database_id, media.clone())
        .await
        .cache;
    publish_at(&cache, "db/object", b"r1", b"body", point(17));
    assert_eq!(
        cache.lookup(Arc::from("db/object")).await.unwrap().body,
        b"body"
    );

    media.crash();
    drop(cache);
    rt::yield_now().await;

    let opened = open_sim_result(&dir, database_id, media).await;
    assert!(
        opened
            .last_sequence_point
            .is_none_or(|recovered| recovered == point(17)),
        "recovery invented a sequence point"
    );
    if let Some(record) = opened.cache.lookup(Arc::from("db/object")).await {
        assert_eq!(record.revision, b"r1");
        assert_eq!(record.body, b"body");
        assert_eq!(record.evidence.current_after, point(17));
    }
    opened.cache.shutdown().await;
}

#[tokio::test]
async fn simulated_corruption_of_each_format_region_is_fail_open() {
    #[derive(Clone, Copy, Debug)]
    enum Region {
        Header,
        CleanTail,
        IndexSlot,
        SegmentHeader,
        Record,
    }

    for region in [
        Region::Header,
        Region::CleanTail,
        Region::IndexSlot,
        Region::SegmentHeader,
        Region::Record,
    ] {
        let dir = TempDir::new().unwrap();
        let database_id = id(1);
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let cache = open_sim_result(&dir, database_id, media.clone())
            .await
            .cache;
        publish_at(
            &cache,
            "db/object",
            DAMAGED_REVISION,
            DAMAGED_BODY,
            point(17),
        );
        let record = cache.lookup(Arc::from("db/object")).await.unwrap();
        assert_eq!(record.body, DAMAGED_BODY);
        let disk = &cache.inner.as_ref().unwrap().shared.disk;
        let slot = disk.current_slot("db/object").await.unwrap().unwrap();
        let segment = disk
            .segment_generations
            .iter()
            .position(|generation| generation.load(Ordering::Acquire) == slot.generation)
            .unwrap();
        let clean_tail_offset = disk.format.block_bytes();
        let encoded_slot = disk.format.encode_slot(slot);
        let segment_header_offset = disk.format.segment_start(segment);
        cache.shutdown().await;
        drop(cache);

        let offset = match region {
            Region::Header => 0,
            Region::CleanTail => clean_tail_offset,
            Region::IndexSlot => media
                .durable_bytes()
                .unwrap()
                .windows(encoded_slot.len())
                .position(|window| window == encoded_slot)
                .expect("published index slot was not durable")
                as u64,
            Region::SegmentHeader => segment_header_offset,
            Region::Record => {
                let offset = body_offset(&slot);
                let durable = media.durable_bytes().unwrap();
                assert_eq!(durable[offset as usize], DAMAGED_BODY[0]);
                offset
            }
        };
        assert!(media.corrupt(offset, 0x80), "could not corrupt {region:?}");

        let reopened = open_sim_result(&dir, database_id, media).await.cache;
        if let Some(record) = reopened.lookup(Arc::from("db/object")).await {
            assert_eq!(record.revision, DAMAGED_REVISION, "region: {region:?}");
            assert_eq!(record.body, DAMAGED_BODY, "region: {region:?}");
            assert_eq!(
                record.evidence.current_after,
                point(17),
                "region: {region:?}"
            );
        }
        reopened.shutdown().await;
    }
}
