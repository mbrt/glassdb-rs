use super::*;

use std::future::ready;
use std::sync::Mutex;

use crate::cached_store::Converged;

use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture};
use glassdb_backend::{Backend, BackendError};
use glassdb_data::TxId;

use crate::{LeafBody, Node, NodeStore, Timeline};

fn tx_id(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

fn collection_id(byte: u8) -> CollectionId {
    CollectionId::from_bytes([byte; 16])
}

fn name(name: impl AsRef<[u8]>) -> CollectionName {
    CollectionName::new(name).unwrap()
}

#[test]
fn round_trip() {
    let mut record = CollectionRecord::new();
    record.add_child(name("users"), collection_id(1)).unwrap();
    record
        .add_child(name("settings"), collection_id(2))
        .unwrap();

    let decoded = CollectionRecord::decode(&record.encode()).unwrap();
    assert_eq!(decoded, record);
}

#[test]
fn lifecycle_coordination_round_trips() {
    let directory_reader = tx_id(&[1]);
    let freeze = tx_id(&[2]);
    let participant = tx_id(&[3]);
    let mut record = CollectionRecord::new();
    record.add_directory_reader(directory_reader);
    record.advance_directory_generation();
    assert!(record.set_topology_freeze(freeze));
    assert!(record.add_topology_participant(freeze));

    let decoded = CollectionRecord::decode(&record.encode()).unwrap();
    assert_eq!(decoded.directory_generation(), 1);
    assert!(decoded.directory_lock().contains(&directory_reader));
    assert_eq!(decoded.topology_freeze(), Some(&freeze));
    assert!(
        decoded
            .topology_participants()
            .any(|holder| holder == &freeze)
    );
    let mut unfrozen = CollectionRecord::new();
    assert!(unfrozen.add_topology_participant(participant));
    assert!(
        unfrozen
            .topology_participants()
            .any(|holder| holder == &participant)
    );
}

#[test]
fn decoding_rejects_invalid_directory_lock_states() {
    for lock in [
        pb::NodeLock {
            lock_type: pb::lock::LockType::Create as i32,
            locked_by: vec![vec![1; 16]],
        },
        pb::NodeLock {
            lock_type: pb::lock::LockType::Read as i32,
            locked_by: vec![vec![2; 16], vec![1; 16], vec![1; 16]],
        },
        pb::NodeLock {
            lock_type: pb::lock::LockType::Write as i32,
            locked_by: vec![vec![1; 15]],
        },
    ] {
        let raw = pb::CollectionRecord {
            directory_lock: Some(lock),
            ..pb::CollectionRecord::default()
        };

        assert!(CollectionRecord::decode(&raw.encode_to_vec()).is_err());
    }
}

#[test]
fn decoding_rejects_topology_ids_that_are_not_16_bytes() {
    for bad in [vec![1; 15], vec![1; 17]] {
        let freeze = pb::CollectionRecord {
            topology_freeze: bad.clone(),
            ..pb::CollectionRecord::default()
        };
        assert!(CollectionRecord::decode(&freeze.encode_to_vec()).is_err());
    }
    for bad in [Vec::new(), vec![1; 15], vec![1; 17]] {
        let participant = pb::CollectionRecord {
            topology_participants: vec![vec![2; 16], bad],
            ..pb::CollectionRecord::default()
        };
        assert!(CollectionRecord::decode(&participant.encode_to_vec()).is_err());
    }
}

#[test]
fn empty_round_trip() {
    let record = CollectionRecord::new();
    let decoded = CollectionRecord::decode(&record.encode()).unwrap();
    assert_eq!(decoded, record);
    assert_eq!(decoded.children().count(), 0);
}

#[test]
fn child_directory_ops() {
    let mut record = CollectionRecord::new();
    assert!(record.add_child(name("a"), collection_id(1)).unwrap());
    assert!(!record.add_child(name("a"), collection_id(2)).unwrap());
    assert_eq!(record.child(&name("a")), Some(collection_id(1)));
    assert_eq!(record.child(&name("missing")), None);
    assert_eq!(record.remove_child(&name("a")), Some(collection_id(1)));
    assert_eq!(record.remove_child(&name("a")), None);
}

#[test]
fn root_collection_id_cannot_be_bound_as_a_child() {
    let mut record = CollectionRecord::new();
    assert!(
        record
            .add_child(name("root"), CollectionId::root())
            .is_err()
    );
    assert_eq!(record.children().count(), 0);
}

#[test]
fn decoding_rejects_invalid_child_names() {
    for bad in [
        Vec::new(),
        vec![0; glassdb_data::MAX_COLLECTION_NAME_BYTES + 1],
    ] {
        let raw = pb::CollectionRecord {
            children: vec![pb::CollectionDirectoryEntry {
                name: bad,
                collection_id: vec![1; 16],
            }],
            ..pb::CollectionRecord::default()
        };
        assert!(CollectionRecord::decode(&raw.encode_to_vec()).is_err());
    }
}

#[test]
fn children_iterate_sorted() {
    let mut record = CollectionRecord::new();
    record.add_child(name("c"), collection_id(3)).unwrap();
    record.add_child(name("a"), collection_id(1)).unwrap();
    record.add_child(name("b"), collection_id(2)).unwrap();
    let names: Vec<&[u8]> = record.children().map(|(name, _)| name.as_bytes()).collect();
    assert_eq!(names, vec![b"a".as_slice(), b"b", b"c"]);
}

#[test]
fn encoding_is_canonical_regardless_of_input_order() {
    let mk = |order: &[&[u8]]| {
        let mut r = CollectionRecord::new();
        for (i, n) in order.iter().enumerate() {
            r.add_child(name(n), collection_id(n[0] + i as u8)).unwrap();
        }
        r
    };
    let a = mk(&[b"c", b"a", b"b"]);
    let b = {
        let mut record = CollectionRecord::new();
        record
            .add_child(name("a"), collection_id(b'a' + 1))
            .unwrap();
        record
            .add_child(name("b"), collection_id(b'b' + 2))
            .unwrap();
        record.add_child(name("c"), collection_id(b'c')).unwrap();
        record
    };
    assert_eq!(a.encode(), b.encode());
}

// Golden vector: a fixed record must always encode to these exact bytes.
// Changing the on-disk format must break this test.
#[test]
fn golden_encoding() {
    let mut record = CollectionRecord::new();
    record.add_child(name("users"), collection_id(1)).unwrap();
    record.record_sequence = 0x0403_0201;
    let got = record.encode();
    let want = [
        0x0a, 0x19, 0x0a, 0x05, 0x75, 0x73, 0x65, 0x72, 0x73, 0x12, 0x10, 0x01, 0x01, 0x01, 0x01,
        0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01,
        // field 6 (varint).
        0x30, 0x81, 0x84, 0x8c, 0x20,
    ];
    assert_eq!(record.encoded_len(), got.len());
    assert_eq!(got, want, "collection-record encoding drifted: {got:02x?}");
}

#[tokio::test]
async fn record_and_tree_root_have_independent_cas_revisions() {
    let timeline = Timeline::new();
    let objects = CachedStore::new(
        Arc::new(MemoryBackend::new()),
        1 << 20,
        timeline.clone(),
        None,
    );
    let records = CollectionStore::new(objects.clone());
    let nodes = NodeStore::new(objects, std::num::NonZeroUsize::MIN);
    let collection = CollectionAddress::new("db", collection_id(9));

    assert!(
        records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        nodes
            .create_root(&collection, &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );

    let (mut record, record_before) = records
        .load_record(
            &collection,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let (mut root, root_before) = nodes
        .load_root(
            &collection,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();

    let child = CollectionId::from_bytes([1; 16]);
    assert!(record.add_child(name("child"), child).unwrap());
    assert!(records.store_record(&record, &record_before).await.unwrap());
    let (_, record_after) = records
        .load_record(
            &collection,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let (_, root_after_record_write) = nodes
        .load_root(
            &collection,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_ne!(record_before.revision(), record_after.revision());
    assert_eq!(
        root_before.revision(),
        root_after_record_write.revision(),
        "metadata mutation must not advance the data-root revision"
    );

    root.locks_mut().add_membership_reader(tx_id(&[1]));
    assert!(
        nodes
            .store_node_at(
                root_after_record_write.path(),
                &root,
                &root_after_record_write
            )
            .await
            .unwrap()
            .is_some()
    );
    let (_, record_after_root_write) = records
        .load_record(
            &collection,
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        record_after.revision(),
        record_after_root_write.revision(),
        "data-root mutation must not advance the record revision"
    );
}

// The step works on a collection record as on a node: a cached record
// without the freeze proves nothing at a requirement after the freeze.
#[tokio::test]
async fn converge_proves_a_record_that_needs_no_change() {
    let backend: Arc<dyn glassdb_backend::Backend> = Arc::new(MemoryBackend::new());
    let local_timeline = Timeline::new();
    let store = |timeline| {
        let objects = CachedStore::new(backend.clone(), 1 << 20, timeline, None);
        CollectionStore::new(objects)
    };
    let local = store(local_timeline.clone());
    let peer = store(Timeline::new());
    let collection = CollectionAddress::root("coll");
    assert!(
        local
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );
    let owner = tx_id(&[1]);
    let (mut record, observed) = peer
        .load_record(&collection, Requirement::ANY)
        .await
        .unwrap();
    assert!(record.set_topology_freeze(owner));
    assert!(peer.store_record(&record, &observed).await.unwrap());
    let unfreeze = async |proof| {
        local
            .converge(
                &collection,
                proof,
                CasRetries::Bounded(8),
                |mut record, _| {
                    std::future::ready(Ok::<_, StorageError>(
                        if record.remove_topology_freeze(&owner) {
                            Decision::Write(record, ())
                        } else {
                            Decision::Done(())
                        },
                    ))
                },
            )
            .await
            .unwrap()
            .or_unavailable()
            .unwrap()
    };

    assert!(matches!(
        unfreeze(Requirement::ANY).await,
        Converged::Done(())
    ));
    let proof = Requirement::after(local_timeline.currentness_barrier());
    assert!(matches!(unfreeze(proof).await, Converged::Written { .. }));
}

/// A collection store over `backend`, with its own cache.
fn store_over(backend: Arc<dyn glassdb_backend::Backend>) -> CollectionStore {
    let objects = CachedStore::new(backend, 1 << 20, Timeline::new(), None);
    CollectionStore::new(objects)
}

/// Adds `reader` as a directory reader, unless it already reads.
async fn add_reader(
    records: &CollectionStore,
    collection: &CollectionAddress,
    reader: TxId,
) -> Result<Fenced<CollectionRecord, ()>, StorageError> {
    records
        .converge(
            collection,
            Requirement::ANY,
            CasRetries::Bounded(1),
            |mut record, _| async move {
                if record.directory_lock().contains(&reader) {
                    return Ok::<_, StorageError>(Decision::Done(()));
                }
                record.add_directory_reader(reader);
                Ok(Decision::Write(record, ()))
            },
        )
        .await
}

// ADR-106: a lock that is taken and released does not restore the earlier
// state of the record.
#[tokio::test]
async fn each_change_changes_the_record_sequence() {
    let records = store_over(Arc::new(MemoryBackend::new()));
    let collection = CollectionAddress::new("db", collection_id(1));
    let reader = tx_id(&[1]);
    let mut seeded = CollectionRecord::new();
    seeded.add_directory_reader(reader);
    assert!(records.create_record(&collection, &seeded).await.unwrap());
    let (created, first) = records
        .load_record(&collection, Requirement::ANY)
        .await
        .unwrap();

    let mut released = created.clone();
    released.remove_directory_holder(&reader);
    assert!(records.store_record(&released, &first).await.unwrap());
    assert!(matches!(
        add_reader(&records, &collection, reader).await.unwrap(),
        Fenced::Converged(Converged::Written { .. })
    ));

    let (_, last) = records
        .load_record(&collection, Requirement::ANY)
        .await
        .unwrap();
    assert!(!records.store_record(&released, &first).await.unwrap());
    assert_ne!(last.revision(), first.revision());
}

// ADR-109: a record that is created again by another create request does
// not repeat the state of the first create, so a late CAS that expected
// that state cannot land.
#[tokio::test]
async fn a_record_created_again_does_not_repeat_its_first_state() {
    let records = store_over(Arc::new(MemoryBackend::new()));
    let collection = CollectionAddress::new("db", collection_id(1));
    assert!(
        records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );
    let (first, first_seen) = records
        .load_record(&collection, Requirement::ANY)
        .await
        .unwrap();
    records.delete_record(&first_seen).await.unwrap();
    assert!(
        records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );

    let mut locked = first;
    locked.add_directory_reader(tx_id(&[1]));
    assert!(!records.store_record(&locked, &first_seen).await.unwrap());
}

// ADR-109: the open creates the permanent record directly on the
// backend. That create also starts at a random sequence, so a late CAS
// that expected the state of an earlier create cannot land.
#[tokio::test]
async fn a_record_ensured_again_does_not_repeat_its_first_state() {
    let memory = MemoryBackend::new();
    let collection = CollectionAddress::root("db");
    let path = ObjectPath::CollectionRecord {
        collection: collection.clone(),
    }
    .to_string();
    CollectionStore::ensure_record_on(&memory, &collection)
        .await
        .unwrap();
    let first = memory.read(&path).await.unwrap();
    memory.delete_if(&path, &first.revision).await.unwrap();
    CollectionStore::ensure_record_on(&memory, &collection)
        .await
        .unwrap();

    let late = memory
        .write_if(&path, first.contents.clone(), &first.revision)
        .await;
    assert!(matches!(late, Err(BackendError::Precondition)), "{late:?}");
}

// ADR-106: an in-doubt CAS that did not land yet is fenced, so it cannot
// land later on the state that it expected.
#[tokio::test]
async fn an_in_doubt_cas_is_fenced_before_the_convergence_decides_again() {
    let inner = Arc::new(MemoryBackend::new());
    let hook = HookBackend::new(inner.clone());
    let records = store_over(hook.clone());
    let collection = CollectionAddress::new("db", collection_id(2));
    let path = ObjectPath::CollectionRecord {
        collection: collection.clone(),
    }
    .to_string();
    assert!(
        records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );
    // The first CAS does not reach the backend now. The test sends it
    // later, as a backend can.
    let late = Arc::new(Mutex::new(None));
    hook.set_before({
        let late = late.clone();
        move |op| {
            let mut late = late.lock().unwrap();
            let held = match op {
                BackendOp::WriteIf {
                    value, expected, ..
                } if late.is_none() => {
                    *late = Some((value.to_vec(), (*expected).clone()));
                    true
                }
                _ => false,
            };
            Box::pin(ready(if held {
                Err(BackendError::Unavailable("held".into()))
            } else {
                Ok(())
            })) as HookFuture
        }
    });

    let reader = tx_id(&[1]);
    assert!(matches!(
        add_reader(&records, &collection, reader).await.unwrap(),
        Fenced::Converged(Converged::Written { .. })
    ));

    let (value, expected) = late.lock().unwrap().take().unwrap();
    assert!(matches!(
        inner.write_if(&path, value, &expected).await,
        Err(BackendError::Precondition)
    ));
    let (record, _) = records
        .load_record(&collection, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(
        record.directory_lock().holders(),
        std::slice::from_ref(&reader)
    );
}

// ADR-106: only a definitive result fences an in-doubt CAS. A fence whose
// read fails, for any reason, leaves the CAS in doubt.
#[tokio::test]
async fn a_failed_fence_read_leaves_the_cas_in_doubt() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let records = store_over(hook.clone());
    let collection = CollectionAddress::new("db", collection_id(4));
    assert!(
        records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );
    let in_doubt = Arc::new(std::sync::atomic::AtomicBool::new(false));
    hook.set_before({
        let in_doubt = in_doubt.clone();
        move |op| {
            let result = match op {
                BackendOp::WriteIf { .. } => {
                    in_doubt.store(true, std::sync::atomic::Ordering::SeqCst);
                    Err(BackendError::Unavailable("lost".into()))
                }
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                    if in_doubt.load(std::sync::atomic::Ordering::SeqCst) =>
                {
                    Err(BackendError::other("rejected"))
                }
                _ => Ok(()),
            };
            Box::pin(ready(result)) as HookFuture
        }
    });

    assert!(matches!(
        add_reader(&records, &collection, tx_id(&[1]))
            .await
            .unwrap(),
        Fenced::InDoubt
    ));
}

// ADR-106: a fence whose rewrite fails, for any reason, leaves the CAS in
// doubt too.
#[tokio::test]
async fn a_failed_fence_rewrite_leaves_the_cas_in_doubt() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let records = store_over(hook.clone());
    let collection = CollectionAddress::new("db", collection_id(5));
    assert!(
        records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap()
    );
    // The CAS does not land and comes back in doubt. The fence then reads
    // the record unchanged, and its rewrite is rejected.
    let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    hook.set_before({
        let writes = writes.clone();
        move |op| {
            let result = match op {
                BackendOp::WriteIf { .. } => {
                    match writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                        0 => Err(BackendError::Unavailable("lost".into())),
                        _ => Err(BackendError::other("rejected")),
                    }
                }
                _ => Ok(()),
            };
            Box::pin(ready(result)) as HookFuture
        }
    });

    assert!(matches!(
        add_reader(&records, &collection, tx_id(&[1]))
            .await
            .unwrap(),
        Fenced::InDoubt
    ));
    assert_eq!(writes.load(std::sync::atomic::Ordering::SeqCst), 2);
}

// ADR-106: when the fence is in doubt too, the owner learns that its CAS
// can still land. A caller whose CAS adds no holder, for example a
// release, reports it as unavailable.
#[tokio::test]
async fn a_cas_whose_fence_is_in_doubt_stays_in_doubt() {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let records = store_over(hook.clone());
    let collection = CollectionAddress::new("db", collection_id(3));
    let held = tx_id(&[9]);
    let mut record = CollectionRecord::new();
    record.add_directory_reader(held);
    assert!(records.create_record(&collection, &record).await.unwrap());
    hook.set_before(|op| {
        let refused = matches!(op, BackendOp::WriteIf { .. });
        Box::pin(ready(if refused {
            Err(BackendError::Unavailable("refused".into()))
        } else {
            Ok(())
        })) as HookFuture
    });

    assert!(matches!(
        add_reader(&records, &collection, tx_id(&[1]))
            .await
            .unwrap(),
        Fenced::InDoubt
    ));
    let release = records
        .converge(
            &collection,
            Requirement::ANY,
            CasRetries::Bounded(1),
            |mut record, _| async move {
                record.remove_directory_holder(&held);
                Ok::<_, StorageError>(Decision::Write(record, ()))
            },
        )
        .await
        .unwrap()
        .or_unavailable();
    assert!(matches!(release, Err(StorageError::Unavailable(_))));
}

// ADR-126: a record mark round-trips with the sequence number of its instant
// directory, and it names one directory once.
#[test]
fn a_mark_names_the_instant_directory_once() {
    let (instant, copy) = (tx_id(b"instant"), tx_id(b"copy"));
    let mut record = CollectionRecord::new();
    record.add_child(name("a"), collection_id(1)).unwrap();
    let mark = crate::InstantMark::new(crate::MarkIds {
        kind: crate::MarkKind::Backup,
        instant,
        copy,
    });
    assert!(record.marks_mut().install(mark));
    let body = record.instant_directory();
    assert_eq!(body.children.len(), 1);
    assert_eq!(
        crate::InstantDirectory::decode(&body.encode()).unwrap(),
        body
    );
    assert!(record.marks_mut().keep_instant_body(&instant, 3));
    assert!(!record.marks_mut().keep_instant_body(&instant, 4));

    assert_eq!(
        record.marks().get(&instant).unwrap().instant_body(),
        Some(3)
    );
    assert_eq!(CollectionRecord::decode(&record.encode()).unwrap(), record);
    assert!(record.marks_mut().remove(&instant));
    assert!(record.marks().is_empty());
}
