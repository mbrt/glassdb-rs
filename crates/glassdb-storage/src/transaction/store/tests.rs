use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::Timeline;
use crate::lock::LockType;
use crate::transaction::{TxCollectionChange, TxCollectionOp, TxLock, TxWrite};
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend};
use glassdb_data::{CollectionAddress, CollectionId, LeafRef, LogicalKey};
use tokio::sync::Notify;

fn tx_id(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

fn db_prefix() -> DbPrefix {
    DbPrefix::try_from("db").unwrap()
}

fn new_tx_record_store() -> TxRecordStore {
    let backend = Arc::new(MemoryBackend::new());
    let timeline = Timeline::new();
    let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
    TxRecordStore::new(objects, db_prefix())
}

fn test_collection(db_prefix: &str, byte: u8) -> CollectionAddress {
    CollectionAddress::new(db_prefix, CollectionId::from_bytes([byte; 16]))
}

fn new_recording_tx_record_store() -> (TxRecordStore, OpLog) {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let objects = CachedStore::new(Arc::new(backend), 1 << 20, Timeline::new(), None);
    (TxRecordStore::new(objects, db_prefix()), operations)
}

fn assert_operations(operations: &OpLog, expected: &[&str]) {
    let mut operations = operations.lock().unwrap();
    let actual: Vec<_> = operations.iter().map(|operation| operation.op).collect();
    assert_eq!(actual, expected);
    operations.clear();
}

// Only these backend operations read: every other operation mutates.
fn assert_no_reads(operations: &OpLog) {
    let operations = operations.lock().unwrap();
    let reads: Vec<_> = operations
        .iter()
        .map(|operation| operation.op)
        .filter(|op| matches!(*op, "read" | "read_if_modified" | "list"))
        .collect();
    assert!(reads.is_empty(), "unexpected reads: {reads:?}");
}

#[tokio::test]
async fn mutations_reject_transaction_identity_mismatches_before_backend_io() {
    let (logger, operations) = new_recording_tx_record_store();
    let id = tx_id(&[1, 2, 3, 4]);
    let observed = logger
        .set(&TxRecord::new(id, TxCommitStatus::Pending))
        .await
        .unwrap();
    assert_operations(&operations, &["write_if_not_exists"]);

    let different_id = tx_id(&[4, 3, 2, 1]);
    assert!(
        logger
            .set_if(
                &TxRecord::new(different_id, TxCommitStatus::Pending),
                &observed,
            )
            .await
            .is_err()
    );
    assert_operations(&operations, &[]);

    let mut wrong_database = TxRecord::new(tx_id(&[5, 6, 7, 8]), TxCommitStatus::Pending);
    wrong_database.writes.push(TxWrite {
        key: LogicalKey::new(test_collection("other", 1), b"key"),
        value: Arc::from(&b"value"[..]),
        deleted: false,
    });
    assert!(logger.set(&wrong_database).await.is_err());
    assert_operations(&operations, &[]);
}

#[tokio::test]
async fn allowed_lifecycle_transitions_add_no_backend_reads() {
    let (logger, operations) = new_recording_tx_record_store();

    for (suffix, status) in [
        (1, TxCommitStatus::Pending),
        (2, TxCommitStatus::Committed),
        (3, TxCommitStatus::Aborted),
        (7, TxCommitStatus::BlindWounded),
    ] {
        let id = tx_id(&[9, suffix]);
        let observed = logger.set(&TxRecord::new(id, status)).await.unwrap();
        if status.is_immutable() {
            logger.delete(&observed).await.unwrap();
        }
    }

    let committed_id = tx_id(&[9, 4]);
    let pending = logger
        .set(&TxRecord::new(committed_id, TxCommitStatus::Pending))
        .await
        .unwrap();
    let refreshed = logger
        .set_if(
            &TxRecord::new(committed_id, TxCommitStatus::Pending),
            &pending,
        )
        .await
        .unwrap();
    let committed = logger
        .set_if(
            &TxRecord::new(committed_id, TxCommitStatus::Committed),
            &refreshed,
        )
        .await
        .unwrap();
    logger.delete(&committed).await.unwrap();

    let aborted_id = tx_id(&[9, 5]);
    let pending = logger
        .set(&TxRecord::new(aborted_id, TxCommitStatus::Pending))
        .await
        .unwrap();
    logger
        .set_if(
            &TxRecord::new(aborted_id, TxCommitStatus::Aborted),
            &pending,
        )
        .await
        .unwrap();

    let wounded_id = tx_id(&[9, 6]);
    let pending = logger
        .set(&TxRecord::new(wounded_id, TxCommitStatus::Pending))
        .await
        .unwrap();
    let wounded = logger
        .set_if(
            &TxRecord::new(wounded_id, TxCommitStatus::Wounded),
            &pending,
        )
        .await
        .unwrap();
    let aborted = logger
        .set_if(
            &TxRecord::new(wounded_id, TxCommitStatus::Aborted),
            &wounded,
        )
        .await
        .unwrap();
    logger.delete(&aborted).await.unwrap();
    assert_no_reads(&operations);
}

#[tokio::test]
async fn rejected_lifecycle_transitions_issue_no_backend_operations() {
    let (logger, operations) = new_recording_tx_record_store();

    for (suffix, current) in [(1, TxCommitStatus::Committed), (2, TxCommitStatus::Aborted)] {
        let id = tx_id(&[10, suffix]);
        let observed = logger.set(&TxRecord::new(id, current)).await.unwrap();
        assert_operations(&operations, &["write_if_not_exists"]);
        for next in [
            TxCommitStatus::Pending,
            TxCommitStatus::Committed,
            TxCommitStatus::Aborted,
            TxCommitStatus::Wounded,
        ] {
            assert!(matches!(
                logger.set_if(&TxRecord::new(id, next), &observed).await,
                Err(StorageError::Precondition)
            ));
            assert_operations(&operations, &[]);
        }
        assert_eq!(
            logger
                .commit_status_at(&id, Requirement::ANY)
                .await
                .unwrap()
                .status(),
            Some(current)
        );
        assert_operations(&operations, &[]);
    }

    let pending_id = tx_id(&[10, 3]);
    let pending = logger
        .set(&TxRecord::new(pending_id, TxCommitStatus::Pending))
        .await
        .unwrap();
    assert_operations(&operations, &["write_if_not_exists"]);
    assert!(matches!(
        logger.delete(&pending).await,
        Err(StorageError::Precondition)
    ));
    assert_operations(&operations, &[]);

    let wounded_id = tx_id(&[10, 4]);
    let wounded = logger
        .set(&TxRecord::new(wounded_id, TxCommitStatus::BlindWounded))
        .await
        .unwrap();
    assert_operations(&operations, &["write_if_not_exists"]);
    assert!(matches!(
        logger.delete(&wounded).await,
        Err(StorageError::Precondition)
    ));
    assert_operations(&operations, &[]);
    for next in [
        TxCommitStatus::Pending,
        TxCommitStatus::Committed,
        TxCommitStatus::Wounded,
    ] {
        assert!(matches!(
            logger
                .set_if(&TxRecord::new(wounded_id, next), &wounded)
                .await,
            Err(StorageError::Precondition)
        ));
        assert_operations(&operations, &[]);
    }
    assert_eq!(
        logger
            .commit_status_at(&pending_id, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Pending)
    );
    assert_operations(&operations, &[]);
}

#[tokio::test]
async fn round_trip() {
    let t = new_tx_record_store();
    let id = tx_id(&[1, 2, 3, 4]);
    let collection = test_collection("db", 1);
    let child = test_collection("db", 2);
    let key = LogicalKey::new(collection.clone(), b"hello");
    let record = TxRecord {
        id,
        timestamp: Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_000)),
        status: TxCommitStatus::Committed,
        writes: vec![TxWrite {
            key: key.clone(),
            value: Arc::from(&b"world"[..]),
            deleted: false,
        }],
        locks: vec![
            TxLock::Membership {
                leaf: LeafRef::root(collection),
                typ: LockType::Read,
            },
            TxLock::Key {
                key: key.clone(),
                typ: LockType::Write,
            },
            TxLock::Directory {
                collection: test_collection("db", 1),
                typ: LockType::Write,
            },
            TxLock::TopologyParticipant {
                collection: test_collection("db", 1),
            },
        ],
        collection_changes: vec![TxCollectionChange {
            parent: test_collection("db", 1),
            name: glassdb_data::CollectionName::new("child").unwrap(),
            collection: child.clone(),
            op: TxCollectionOp::Create,
        }],
        prepared_collections: vec![child],
        after_instant: None,
        backup_copy: None,
    };
    t.set(&record).await.unwrap();

    let got = t.get_at(&id, Requirement::ANY).await.unwrap();
    let got = got.value().unwrap();
    assert_eq!(got.status, TxCommitStatus::Committed);
    assert_eq!(got.writes, record.writes);
    assert!(got.locks.contains(&TxLock::Membership {
        leaf: LeafRef::root(test_collection("db", 1)),
        typ: LockType::Read,
    }));
    assert!(got.locks.contains(&TxLock::Key {
        key,
        typ: LockType::Write,
    }));
    assert!(got.locks.contains(&TxLock::Directory {
        collection: test_collection("db", 1),
        typ: LockType::Write,
    }));
    assert!(got.locks.contains(&TxLock::TopologyParticipant {
        collection: test_collection("db", 1),
    }));
    assert_eq!(got.collection_changes, record.collection_changes);
    assert_eq!(got.prepared_collections, record.prepared_collections);

    let status = t.commit_status_at(&id, Requirement::ANY).await.unwrap();
    assert_eq!(status.status(), Some(TxCommitStatus::Committed));
}

#[tokio::test]
async fn commit_status_missing_when_absent() {
    let t = new_tx_record_store();
    let status = t
        .commit_status_at(&tx_id(&[7]), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(status.status(), None);
}

// Regression for the false-NotFound race: once a transaction-record create
// owns its path lane, a same-path status read must wait instead of reaching
// the backend and observing absence before the create linearizes. After the
// create completes, the reader rechecks and reuses the published object.
#[tokio::test]
async fn commit_status_waits_for_in_flight_create() {
    let id = tx_id(&[1, 2, 3, 4]);
    let transaction_path = ObjectPath::Transaction {
        db_prefix: db_prefix(),
        id,
    }
    .to_string();
    let create_started = Arc::new(Notify::new());
    let release_create = Arc::new(Notify::new());
    let reads = Arc::new(AtomicUsize::new(0));
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    backend.set_before({
        let transaction_path = transaction_path.clone();
        let create_started = create_started.clone();
        let release_create = release_create.clone();
        let reads = reads.clone();
        move |operation| {
            let is_target = operation.path() == transaction_path;
            let is_read = is_target
                && matches!(
                    operation,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                );
            if is_read {
                reads.fetch_add(1, Ordering::SeqCst);
            }
            let gate_create = is_target && matches!(operation, BackendOp::WriteIfNotExists { .. });
            let create_started = create_started.clone();
            let release_create = release_create.clone();
            let future: HookFuture = Box::pin(async move {
                if gate_create {
                    create_started.notify_one();
                    release_create.notified().await;
                }
                Ok(())
            });
            future
        }
    });

    let objects = CachedStore::new(backend, 1 << 20, Timeline::new(), None);
    let logger = TxRecordStore::new(objects, db_prefix());
    let record = TxRecord::new(id, TxCommitStatus::Committed);

    let creating = tokio::spawn({
        let logger = logger.clone();
        async move { logger.set(&record).await }
    });
    create_started.notified().await;

    let read_started = Arc::new(Notify::new());
    let reading = tokio::spawn({
        let logger = logger.clone();
        let read_started = read_started.clone();
        async move {
            read_started.notify_one();
            logger.commit_status_at(&id, Requirement::ANY).await
        }
    });
    read_started.notified().await;

    assert!(
        !reading.is_finished(),
        "the status read must wait for the path lane"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 0, "no backend read is issued");

    release_create.notify_one();
    creating.await.unwrap().unwrap();
    let status = reading.await.unwrap().unwrap();
    assert_eq!(status.status(), Some(TxCommitStatus::Committed));
    assert_eq!(
        reads.load(Ordering::SeqCst),
        0,
        "the queued read must reuse the create's published state"
    );
}

#[tokio::test]
async fn get_returns_record_and_revision() {
    let t = new_tx_record_store();
    let id = tx_id(&[1, 2, 3, 4]);
    let key = LogicalKey::new(test_collection("db", 1), b"hello");
    let mut record = TxRecord::new(id, TxCommitStatus::Committed);
    record.timestamp = Some(UNIX_EPOCH + Duration::from_secs(1_700_000_000));
    record.writes = vec![TxWrite {
        key,
        value: Arc::from(&b"world"[..]),
        deleted: false,
    }];
    let stored_v = t.set(&record).await.unwrap();

    let got = t.get_at(&id, Requirement::ANY).await.unwrap();
    let revision = got.revision().cloned();
    let got = got.value().unwrap();
    assert_eq!(got.status, TxCommitStatus::Committed);
    assert_eq!(got.writes, record.writes);
    assert_eq!(got.timestamp, record.timestamp);
    assert_eq!(revision.as_ref(), stored_v.revision());
}

#[tokio::test]
async fn final_contents_remain_cached_after_peer_deletion() {
    for status in [TxCommitStatus::Committed, TxCommitStatus::Aborted] {
        let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
        let operations = backend.log();
        let backend = Arc::new(backend);
        let timeline = Timeline::new();
        let logger = TxRecordStore::new(
            CachedStore::new(backend.clone(), 1 << 20, timeline.clone(), None),
            db_prefix(),
        );
        let peer = TxRecordStore::new(
            CachedStore::new(backend, 1 << 20, Timeline::new(), None),
            db_prefix(),
        );
        let id = tx_id(&[4, 3, 2, 4]);
        logger.set(&TxRecord::new(id, status)).await.unwrap();
        let observed = peer.get_at(&id, Requirement::ANY).await.unwrap();
        peer.delete(&observed).await.unwrap();
        operations.lock().unwrap().clear();

        let bound = Requirement::after(timeline.currentness_barrier());
        let observed = logger.get_at(&id, bound).await.unwrap();
        assert_eq!(observed.value().unwrap().status, status);
        assert!(!observed.satisfies(bound));
        assert_eq!(
            logger.commit_status_at(&id, bound).await.unwrap().status(),
            Some(status),
        );
        assert!(
            operations.lock().unwrap().is_empty(),
            "immutable contents and status need no presence check"
        );
    }
}

#[tokio::test]
async fn pending_records_still_obey_generic_freshness() {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let timeline = Timeline::new();
    let objects = CachedStore::new(Arc::new(backend), 1 << 20, timeline.clone(), None);
    let logger = TxRecordStore::new(objects, db_prefix());
    let id = tx_id(&[4, 3, 2, 2]);
    logger
        .set(&TxRecord::new(id, TxCommitStatus::Pending))
        .await
        .unwrap();
    operations.lock().unwrap().clear();

    logger
        .get_at(&id, Requirement::after(timeline.currentness_barrier()))
        .await
        .unwrap();
    logger
        .get_at(&id, Requirement::after(timeline.currentness_barrier()))
        .await
        .unwrap();

    let conditional_reads = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|operation| operation.op == "read_if_modified")
        .count();
    assert_eq!(conditional_reads, 2);
}

#[tokio::test]
async fn only_a_wound_that_creates_the_record_is_blind() {
    let logger = new_tx_record_store();
    let created = tx_id(&[4, 3, 2, 4]);
    assert!(
        logger
            .set(&TxRecord::new(created, TxCommitStatus::Wounded))
            .await
            .is_err()
    );
    let blind = logger
        .set(&TxRecord::new(created, TxCommitStatus::BlindWounded))
        .await
        .unwrap();
    assert_eq!(blind.value().unwrap().status, TxCommitStatus::BlindWounded);

    let replaced = tx_id(&[4, 3, 2, 5]);
    let pending = logger
        .set(&TxRecord::new(replaced, TxCommitStatus::Pending))
        .await
        .unwrap();
    assert!(
        logger
            .set_if(
                &TxRecord::new(replaced, TxCommitStatus::BlindWounded),
                &pending,
            )
            .await
            .is_err()
    );
    let wounded = logger
        .set_if(&TxRecord::new(replaced, TxCommitStatus::Wounded), &pending)
        .await
        .unwrap();
    assert_eq!(wounded.value().unwrap().status, TxCommitStatus::Wounded);
}

#[tokio::test]
async fn wounded_records_are_not_cached_as_immutable() {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let timeline = Timeline::new();
    let objects = CachedStore::new(Arc::new(backend), 1 << 20, timeline.clone(), None);
    let logger = TxRecordStore::new(objects, db_prefix());
    let id = tx_id(&[4, 3, 2, 3]);
    logger
        .set(&TxRecord::new(id, TxCommitStatus::BlindWounded))
        .await
        .unwrap();
    operations.lock().unwrap().clear();

    logger
        .get_at(&id, Requirement::after(timeline.currentness_barrier()))
        .await
        .unwrap();
    logger
        .get_at(&id, Requirement::after(timeline.currentness_barrier()))
        .await
        .unwrap();

    let conditional_reads = operations
        .lock()
        .unwrap()
        .iter()
        .filter(|operation| operation.op == "read_if_modified")
        .count();
    assert_eq!(conditional_reads, 2);
}

#[tokio::test]
async fn list_transaction_ids_pages_one_transaction_prefix() {
    let t = new_tx_record_store();
    let ids = [tx_id(&[1, 2]), tx_id(&[1, 3]), tx_id(&[1, 4])];
    for id in &ids {
        t.set(&TxRecord::new(*id, TxCommitStatus::Aborted))
            .await
            .unwrap();
    }
    let prefix_index = t.transaction_prefix_index(&ids[0]);
    assert!(
        ids.iter()
            .all(|id| t.transaction_prefix_index(id) == prefix_index)
    );
    let limit = backend::ListLimit::new(2).unwrap();
    let first = t
        .list_transaction_ids(prefix_index, None, limit)
        .await
        .unwrap();
    assert_eq!(first.ids.len(), 2);
    let second = t
        .list_transaction_ids(prefix_index, first.next.as_ref(), limit)
        .await
        .unwrap();
    assert!(second.next.is_none());
    let mut listed = first.ids;
    listed.extend(second.ids);
    listed.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let mut expected: Vec<TxId> = ids.to_vec();
    expected.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(listed, expected);
}

#[tokio::test]
async fn recursive_scans_page_only_the_selected_scope() {
    let t = new_tx_record_store();
    let ids = [
        tx_id(&[1, 2]),
        tx_id(&[1, 3]),
        tx_id(&[2, 0]),
        tx_id(&[80, 3]),
    ];
    for id in &ids {
        t.set(&TxRecord::new(*id, TxCommitStatus::Aborted))
            .await
            .unwrap();
    }
    let prefix_index = t.transaction_prefix_index(&ids[0]);
    for (depth, index) in [(0, 0), (1, prefix_index / 64), (2, prefix_index)] {
        let mut cursor = None;
        let mut found = Vec::new();
        loop {
            let page = t
                .scan_transaction_ids(
                    depth,
                    index,
                    cursor.as_ref(),
                    backend::ListLimit::new(1).unwrap(),
                )
                .await
                .unwrap();
            found.extend(page.ids);
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        let expected: Vec<_> = ids
            .iter()
            .filter(|id| match depth {
                0 => true,
                1 => t.transaction_prefix_index(id) / 64 == index,
                _ => t.transaction_prefix_index(id) == index,
            })
            .cloned()
            .collect();
        assert_eq!(found, expected);
    }
}
