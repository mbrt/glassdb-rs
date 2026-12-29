use std::sync::Arc;

use glassdb_backend::memory::MemoryBackend;
use glassdb_concurr::{Background, RetrySchedule};
use glassdb_data::{CollectionName, DbPrefix};
use glassdb_storage::transaction::{
    TxCollectionChange, TxCollectionOp, TxCommitStatus, TxLock, TxRecord, TxRecordStore,
};
use glassdb_storage::{CachedStore, CollectionStore, LockType, Timeline};

use super::*;
use crate::RetryTiming;
use crate::monitor::Monitor;

fn new_catalog() -> (
    CollectionCatalog,
    CollectionStore,
    Monitor,
    Timeline,
    Arc<Background>,
) {
    let timeline = Timeline::new();
    let objects = CachedStore::new(
        Arc::new(MemoryBackend::new()),
        1 << 20,
        timeline.clone(),
        None,
    );
    let records = CollectionStore::new(objects.clone(), std::num::NonZeroUsize::MIN);
    let background = Arc::new(Background::new());
    let transactions = TxRecordStore::new(objects.clone(), DbPrefix::try_from("db").unwrap());
    let monitor = Monitor::with_config(
        transactions.clone(),
        timeline.clone(),
        Arc::downgrade(&background),
        RetryTiming::uniform(RetrySchedule::default()),
        crate::monitor::ProtocolTiming::default(),
        crate::gc_hints::GcHints::default(),
    );
    let marks = crate::backup_marks::marks_fixture(&monitor, &objects, &timeline);
    let state = CollectionStateResolver::new(
        records.clone(),
        transactions,
        timeline.clone(),
        monitor.clone(),
        marks,
        RetrySchedule::default(),
    );
    let catalog = CollectionCatalog::new(state, timeline.clone());
    (catalog, records, monitor, timeline, background)
}

#[tokio::test]
async fn snapshot_helps_a_committed_directory_holder() {
    let (catalog, records, monitor, _timeline, _background) = new_catalog();
    let parent = CollectionAddress::root("db");
    let child = CollectionAddress::new("db", CollectionId::from_bytes([1; 16]));
    let id = TxId::with_priority(0, &[1]);
    let mut record = CollectionRecord::new();
    record.set_directory_writer(id);
    assert!(records.create_record(&parent, &record).await.unwrap());
    monitor.begin_tx(&id);
    let mut tx_record = TxRecord::new(id, TxCommitStatus::Committed);
    tx_record.locks.push(TxLock::Directory {
        collection: parent.clone(),
        typ: LockType::Write,
    });
    let name = CollectionName::new("child").unwrap();
    tx_record.collection_changes.push(TxCollectionChange {
        parent: parent.clone(),
        name: name.clone(),
        collection: child.clone(),
        op: TxCollectionOp::Create,
    });
    monitor.commit_tx(tx_record).await.unwrap();

    let snapshot = catalog
        .snapshot(&parent, &TxId::with_priority(0, b"reader"))
        .await
        .unwrap();

    assert_eq!(snapshot.children, vec![(name, child.id())]);
    let (record, _) = records
        .load_record(&parent, Requirement::ANY)
        .await
        .unwrap();
    assert!(!record.directory_lock().contains(&id));
}

// A body load does not wait for a pending writer (ADR-090). The body can
// replay while its identity keeps locks, so a wait here could close a wait
// cycle with a writer that waits for those locks.
#[tokio::test]
async fn snapshot_does_not_wait_for_a_pending_directory_writer() {
    let (catalog, records, monitor, _timeline, _background) = new_catalog();
    let parent = CollectionAddress::root("db");
    let child = CollectionAddress::new("db", CollectionId::from_bytes([1; 16]));
    let name = CollectionName::new("child").unwrap();
    let writer = TxId::with_priority(0, &[1]);
    let mut record = CollectionRecord::new();
    assert!(record.add_child(name.clone(), child.id()).unwrap());
    record.set_directory_writer(writer);
    assert!(records.create_record(&parent, &record).await.unwrap());
    monitor.begin_tx(&writer);

    let snapshot = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        catalog.snapshot(&parent, &TxId::with_priority(0, b"reader")),
    )
    .await
    .expect("the snapshot waited for the pending writer")
    .unwrap();

    assert_eq!(snapshot.children, vec![(name, child.id())]);
}

// A body load does not wait for a pending drop either (ADR-090).
// Validation waits for it, and finds the drop if it commits.
#[tokio::test]
async fn snapshot_does_not_wait_for_a_pending_topology_freeze() {
    let (catalog, records, monitor, _timeline, _background) = new_catalog();
    let parent = CollectionAddress::new("db", CollectionId::from_bytes([3; 16]));
    let child = CollectionAddress::new("db", CollectionId::from_bytes([1; 16]));
    let name = CollectionName::new("child").unwrap();
    let dropper = TxId::with_priority(0, &[1]);
    let mut record = CollectionRecord::new();
    assert!(record.add_child(name.clone(), child.id()).unwrap());
    assert!(record.set_topology_freeze(dropper));
    assert!(records.create_record(&parent, &record).await.unwrap());
    monitor.begin_tx(&dropper);

    let snapshot = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        catalog.snapshot(&parent, &TxId::with_priority(0, b"reader")),
    )
    .await
    .expect("the snapshot waited for the pending drop")
    .unwrap();

    assert_eq!(snapshot.children, vec![(name, child.id())]);
}

/// Stores a parent whose record still binds `name` to `child` after a
/// committed transaction dropped `child`. A validation sees this state when
/// it resolves the parent before the drop and the child after it.
async fn bind_dropped_child(
    records: &CollectionStore,
    monitor: &Monitor,
    parent: &CollectionAddress,
    name: &CollectionName,
    child: &CollectionAddress,
) -> u64 {
    let mut parent_record = CollectionRecord::new();
    assert!(parent_record.add_child(name.clone(), child.id()).unwrap());
    assert!(records.create_record(parent, &parent_record).await.unwrap());
    let dropper = TxId::with_priority(0, &[2]);
    let mut child_record = CollectionRecord::new();
    assert!(child_record.set_topology_freeze(dropper));
    assert!(records.create_record(child, &child_record).await.unwrap());
    monitor.begin_tx(&dropper);
    let mut tx_record = TxRecord::new(dropper, TxCommitStatus::Committed);
    tx_record.collection_changes.push(TxCollectionChange {
        parent: parent.clone(),
        name: name.clone(),
        collection: child.clone(),
        op: TxCollectionOp::Drop,
    });
    monitor.commit_tx(tx_record).await.unwrap();
    parent_record.directory_generation()
}

async fn validate_reads(reads: impl FnOnce(u64) -> Vec<DirectoryRead>) -> bool {
    let (catalog, records, monitor, timeline, _background) = new_catalog();
    let parent = CollectionAddress::root("db");
    let child = CollectionAddress::new("db", CollectionId::from_bytes([1; 16]));
    let name = CollectionName::new("child").unwrap();
    let generation = bind_dropped_child(&records, &monitor, &parent, &name, &child).await;
    let mut reads = reads(generation);
    // The body used the child, so its directory is a dependency too.
    reads.push(DirectoryRead {
        parent: child,
        kind: DirectoryReadKind::Listing { generation: 0 },
        evidence: DirectoryEvidence::default(),
    });
    catalog
        .validate(
            None,
            &reads,
            &[],
            timeline.currentness_barrier(),
            &NodeSizePolicy::default(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn an_entry_of_a_dropped_collection_is_invalid() {
    let valid = validate_reads(|_| {
        vec![DirectoryRead {
            parent: CollectionAddress::root("db"),
            kind: DirectoryReadKind::Entry {
                name: CollectionName::new("child").unwrap(),
                collection: Some(CollectionId::from_bytes([1; 16])),
            },
            evidence: DirectoryEvidence::default(),
        }]
    })
    .await;

    assert!(!valid);
}

#[tokio::test]
async fn a_listing_that_binds_a_dropped_collection_is_invalid() {
    let valid = validate_reads(|generation| {
        vec![DirectoryRead {
            parent: CollectionAddress::root("db"),
            kind: DirectoryReadKind::Listing { generation },
            evidence: DirectoryEvidence::default(),
        }]
    })
    .await;

    assert!(!valid);
}

/// Stores a parent that binds one child and has `writer` as its directory
/// writer, and returns the generation of its directory.
async fn parent_with_writer(
    records: &CollectionStore,
    parent: &CollectionAddress,
    writer: &TxId,
) -> u64 {
    let mut record = CollectionRecord::new();
    let child = CollectionId::from_bytes([1; 16]);
    assert!(
        record
            .add_child(CollectionName::new("child").unwrap(), child)
            .unwrap()
    );
    record.set_directory_writer(*writer);
    assert!(records.create_record(parent, &record).await.unwrap());
    record.directory_generation()
}

async fn validate_listing(
    catalog: &CollectionCatalog,
    timeline: &Timeline,
    parent: &CollectionAddress,
    generation: u64,
) -> Result<bool, TransError> {
    let read = DirectoryRead {
        parent: parent.clone(),
        kind: DirectoryReadKind::Listing { generation },
        evidence: DirectoryEvidence::default(),
    };
    catalog
        .validate(
            None,
            &[read],
            &[],
            timeline.currentness_barrier(),
            &NodeSizePolicy::default(),
        )
        .await
}

// ADR-120: the writer had not committed at the barrier, so the reads
// serialize before it. A drop holds this lock while it fences every node
// of its collection.
#[tokio::test]
async fn read_only_validation_does_not_wait_for_a_pending_writer() {
    let (catalog, records, monitor, timeline, _background) = new_catalog();
    let parent = CollectionAddress::root("db");
    let writer = TxId::with_priority(0, &[1]);
    let generation = parent_with_writer(&records, &parent, &writer).await;
    monitor
        .begin_persisted_tx(&writer, Default::default())
        .await
        .unwrap();

    let valid = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        validate_listing(&catalog, &timeline, &parent, generation),
    )
    .await
    .expect("the validation waited for the pending writer")
    .unwrap();

    assert!(valid);
}

#[tokio::test]
async fn read_only_validation_sees_a_committed_writer() {
    let (catalog, records, monitor, timeline, _background) = new_catalog();
    let parent = CollectionAddress::root("db");
    let writer = TxId::with_priority(0, &[1]);
    let generation = parent_with_writer(&records, &parent, &writer).await;
    monitor.begin_tx(&writer);
    let mut tx_record = TxRecord::new(writer, TxCommitStatus::Committed);
    tx_record.locks.push(TxLock::Directory {
        collection: parent.clone(),
        typ: LockType::Write,
    });
    tx_record.collection_changes.push(TxCollectionChange {
        parent: parent.clone(),
        name: CollectionName::new("child").unwrap(),
        collection: CollectionAddress::new("db", CollectionId::from_bytes([1; 16])),
        op: TxCollectionOp::Drop,
    });
    monitor.commit_tx(tx_record).await.unwrap();

    let valid = validate_listing(&catalog, &timeline, &parent, generation)
        .await
        .unwrap();

    assert!(!valid);
}

// A drop also installs its freeze in the record of the dropped collection,
// so a read of its children sees the drop as a pending freeze.
#[tokio::test]
async fn read_only_validation_does_not_wait_for_a_pending_topology_freeze() {
    let (catalog, records, monitor, timeline, _background) = new_catalog();
    let parent = CollectionAddress::new("db", CollectionId::from_bytes([3; 16]));
    let dropper = TxId::with_priority(0, &[1]);
    let mut record = CollectionRecord::new();
    assert!(record.set_topology_freeze(dropper));
    assert!(records.create_record(&parent, &record).await.unwrap());
    monitor
        .begin_persisted_tx(&dropper, Default::default())
        .await
        .unwrap();

    let valid = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        validate_listing(&catalog, &timeline, &parent, record.directory_generation()),
    )
    .await
    .expect("the validation waited for the pending drop")
    .unwrap();

    assert!(valid);
}

// GC can reclaim the transaction record of a committed writer after its
// write-back (ADR-104). So a writer without a record can have committed
// before the barrier, and the validation waits for its final status. The
// wait ends before one pending timeout, the grace for a missing record.
#[tokio::test(start_paused = true)]
async fn read_only_validation_waits_for_a_writer_without_a_record() {
    let (catalog, records, _monitor, timeline, _background) = new_catalog();
    let parent = CollectionAddress::root("db");
    let writer = TxId::with_priority(0, &[1]);
    let generation = parent_with_writer(&records, &parent, &writer).await;

    let validation = tokio::time::timeout(
        crate::monitor::ProtocolTiming::default().pending_timeout() / 2,
        validate_listing(&catalog, &timeline, &parent, generation),
    )
    .await;

    assert!(validation.is_err(), "the validation did not wait");
}
