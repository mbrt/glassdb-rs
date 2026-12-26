use std::sync::Arc;

use super::*;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend};

// `Database` does not show the stored timing and limits, so this test
// reads the metadata that an open loads.
#[tokio::test]
async fn create_then_validate_round_trips_through_proto() {
    let b = MemoryBackend::new();
    // First open creates the metadata object.
    let created = check_or_create_db_meta(
        &b,
        "mydb",
        NodeSizePolicy::default(),
        ProtocolTiming::new(Duration::from_nanos(123_456_789), Duration::ZERO),
        RetrySchedule::default(),
    )
    .await
    .unwrap();
    // Second open decodes the freshly written proto and validates it.
    let reopened = check_or_create_db_meta(
        &b,
        "mydb",
        NodeSizePolicy::default(),
        ProtocolTiming::default(),
        RetrySchedule::default(),
    )
    .await
    .unwrap();
    assert_eq!(created, reopened);
}

// topology_policy.rs covers the leaf thresholds publicly; these have no cheap public signal.
#[tokio::test]
async fn an_open_keeps_the_local_index_and_byte_thresholds() {
    let b = MemoryBackend::new();
    let metadata = check_or_create_db_meta(
        &b,
        "mydb",
        NodeSizePolicy::default(),
        ProtocolTiming::default(),
        RetrySchedule::default(),
    )
    .await
    .unwrap();
    let local = NodeSizePolicy::builder()
        .index_max_children(8)
        .index_min_children(0)
        .node_soft_max_bytes(128 * 1024)
        .build()
        .unwrap();

    let policy = metadata.node_size_policy(local).unwrap();
    assert_eq!(policy.index_max_children(), local.index_max_children());
    assert_eq!(policy.index_min_children(), local.index_min_children());
    assert_eq!(policy.node_soft_max_bytes(), local.node_soft_max_bytes());
}

#[tokio::test]
async fn arbitrary_16_byte_id_is_accepted() {
    let b = MemoryBackend::new();
    let id = DatabaseId::from_bytes([
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f,
    ]);
    let body = pb::DatabaseMetadata {
        version: DB_VERSION.to_string(),
        database_id: id.as_bytes().to_vec(),
        node_max_bytes: Some(1024 * 1024),
        split_headroom_bytes: Some(64 * 1024),
        pending_timeout_nanos: Some(15_000_000_000),
        max_clock_skew_nanos: Some(30_000_000_000),
    }
    .encode_to_vec();
    // An open requires the permanent collection that a creator prepares
    // before it publishes the metadata.
    Engine::prepare_permanent_collection(&b, "mydb")
        .await
        .unwrap();
    b.write_if_not_exists(&format!("mydb/{DB_META_PATH}"), body)
        .await
        .unwrap();

    let db = crate::Database::open("mydb", b).await.unwrap();
    assert_eq!(db.root_collection().database_id(), id);
    db.shutdown().await;
}

#[tokio::test]
async fn previous_version_is_rejected() {
    let b = MemoryBackend::new();
    let p = format!("mydb/{DB_META_PATH}");
    let body = pb::DatabaseMetadata {
        version: "v5".to_string(),
        database_id: DatabaseId::new_random().as_bytes().to_vec(),
        node_max_bytes: Some(1024 * 1024),
        split_headroom_bytes: Some(64 * 1024),
        pending_timeout_nanos: Some(15_000_000_000),
        max_clock_skew_nanos: Some(30_000_000_000),
    }
    .encode_to_vec();
    b.write_if_not_exists(&p, body).await.unwrap();

    let err = crate::Database::open("mydb", b).await.err().unwrap();
    assert!(
        matches!(&err, Error::Internal { msg, .. }
            if msg.contains("v5") && msg.contains(DB_VERSION)),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn invalid_id_length_is_rejected() {
    let b = Arc::new(MemoryBackend::new());
    for (name, database_id) in [("missing", vec![]), ("short", vec![0; 15])] {
        // All other parts of the database are valid, so only the ID can
        // stop the open.
        let p = format!("{name}/{DB_META_PATH}");
        let body = pb::DatabaseMetadata {
            version: DB_VERSION.to_string(),
            database_id,
            node_max_bytes: Some(1024 * 1024),
            split_headroom_bytes: Some(64 * 1024),
            pending_timeout_nanos: Some(15_000_000_000),
            max_clock_skew_nanos: Some(30_000_000_000),
        }
        .encode_to_vec();
        Engine::prepare_permanent_collection(&b, name)
            .await
            .unwrap();
        b.write_if_not_exists(&p, body).await.unwrap();

        let err = crate::Database::open(name, b.clone()).await.err().unwrap();
        assert!(matches!(err, Error::Internal { .. }), "{name}: got {err:?}");
    }
}

#[tokio::test]
async fn legacy_naked_string_body_is_rejected() {
    // A pre-v2 database stored the version as a naked string, which is not a
    // valid protobuf message; opening it must fail rather than misread.
    let b = MemoryBackend::new();
    let p = format!("mydb/{DB_META_PATH}");
    b.write_if_not_exists(&p, b"v0".to_vec()).await.unwrap();

    let err = crate::Database::open("mydb", b).await.err().unwrap();
    assert!(matches!(err, Error::Internal { .. }), "got {err:?}");
}

#[tokio::test]
async fn invalid_metadata_stops_open_before_engine_initialization() {
    type MetadataEdit = fn(&mut pb::DatabaseMetadata);
    let cases: &[(&str, MetadataEdit)] = &[
        ("missing hard cap", |m| m.node_max_bytes = None),
        ("missing headroom", |m| m.split_headroom_bytes = None),
        ("missing timeout", |m| m.pending_timeout_nanos = None),
        ("missing skew", |m| m.max_clock_skew_nanos = None),
        ("zero timeout", |m| m.pending_timeout_nanos = Some(0)),
        ("zero refresh interval", |m| {
            m.pending_timeout_nanos = Some(1)
        }),
        ("zero content budget", |m| {
            m.split_headroom_bytes = m.node_max_bytes
        }),
        ("headroom above cap", |m| {
            m.split_headroom_bytes = Some(1025)
        }),
        ("unusable cap", |m| {
            m.node_max_bytes = Some(1);
            m.split_headroom_bytes = Some(0);
        }),
        ("missing version", |m| m.version.clear()),
        ("future version", |m| m.version = "future".into()),
        ("missing ID", |m| m.database_id.clear()),
    ];
    for (name, edit) in cases {
        let mut metadata = pb::DatabaseMetadata {
            version: DB_VERSION.into(),
            database_id: DatabaseId::new_random().as_bytes().to_vec(),
            node_max_bytes: Some(1024),
            split_headroom_bytes: Some(128),
            pending_timeout_nanos: Some(250_000_000),
            max_clock_skew_nanos: Some(0),
        };
        edit(&mut metadata);
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        backend
            .write_if_not_exists("invalid/glassdb", metadata.encode_to_vec())
            .await
            .unwrap();
        backend.set_before(|op| {
            assert!(
                matches!(op, BackendOp::Read { path } if *path == "invalid/glassdb"),
                "invalid metadata must stop opening before any other access: {op:?}"
            );
            Box::pin(async { Ok(()) })
        });
        let result = crate::Database::open("invalid", backend).await;
        assert!(matches!(result, Err(Error::Internal { .. })), "{name}");
    }
}

// `Database` does not show the stored timing and limits, so this test
// compares the metadata that each open loads.
#[tokio::test(start_paused = true)]
async fn concurrent_creators_load_one_complete_metadata_record() {
    let memory = Arc::new(MemoryBackend::new());
    let loser_backend = HookBackend::new(memory.clone());
    let reached = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    loser_backend.set_before({
        let reached = reached.clone();
        let release = release.clone();
        move |op| {
            let pause = matches!(op, BackendOp::WriteIfNotExists { path, .. }
                if *path == "race/glassdb");
            let reached = reached.clone();
            let release = release.clone();
            Box::pin(async move {
                if pause {
                    reached.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });
    let loser = tokio::spawn(async move {
        check_or_create_db_meta(
            &loser_backend,
            "race",
            NodeSizePolicy::default(),
            ProtocolTiming::default(),
            RetrySchedule::default(),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.notified())
        .await
        .unwrap();
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let winner = check_or_create_db_meta(
        &memory,
        "race",
        policy,
        ProtocolTiming::simulation(),
        RetrySchedule::default(),
    )
    .await
    .unwrap();
    release.notify_one();
    let loser = loser.await.unwrap().unwrap();
    assert_eq!(
        loser, winner,
        "identity, limits, and timing must all come from the winner"
    );
    assert_eq!(winner.node_max_bytes, 512);
    assert_eq!(winner.split_headroom_bytes, 128);
    assert_eq!(winner.timing, ProtocolTiming::simulation());
}

// Golden vector: the metadata body must always encode to these exact bytes.
// Changing the on-disk format must break this test.
#[test]
fn golden_encoding() {
    let id = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f,
    ];
    let got = pb::DatabaseMetadata {
        version: DB_VERSION.to_string(),
        database_id: id.to_vec(),
        node_max_bytes: Some(1024 * 1024),
        split_headroom_bytes: Some(64 * 1024),
        pending_timeout_nanos: Some(15_000_000_000),
        max_clock_skew_nanos: Some(30_000_000_000),
    }
    .encode_to_vec();
    // field 1 (string), len 2, "v6"; field 2 (bytes), len 16, ID.
    let mut expected = vec![0x0a, 0x02, 0x76, 0x36, 0x12, 0x10];
    expected.extend(id);
    expected.extend([0x18, 0x80, 0x80, 0x40, 0x20, 0x80, 0x80, 0x04]);
    expected.extend([0x28, 0x80, 0xac, 0xc7, 0xf0, 0x37]);
    expected.extend([0x30, 0x80, 0xd8, 0x8e, 0xe1, 0x6f]);
    assert_eq!(got, expected, "db-metadata encoding drifted");
}
