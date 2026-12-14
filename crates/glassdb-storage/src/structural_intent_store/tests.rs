use super::*;
use crate::Timeline;
use crate::structural_intent::{StructuralChange, StructuralIntentPhase};

use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, RecordingBackend};
use glassdb_data::{CollectionAddress, NodeId};

fn tx_id(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

struct TestStore {
    structural_intents: StructuralIntentStore,
    timeline: Timeline,
}

impl std::ops::Deref for TestStore {
    type Target = StructuralIntentStore;

    fn deref(&self) -> &Self::Target {
        &self.structural_intents
    }
}

fn store_over(backend: Arc<dyn Backend>) -> TestStore {
    let timeline = Timeline::new();
    let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
    let structural_intents = StructuralIntentStore::new(objects);
    TestStore {
        structural_intents,
        timeline,
    }
}

fn node_id(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

fn db_prefix() -> DbPrefix {
    DbPrefix::try_from("db").unwrap()
}

fn intent_id(byte: u8) -> StructuralIntentId {
    StructuralIntentId::from_bytes([byte; 16])
}

fn intent(participant: &TxId, phase: StructuralIntentPhase) -> StructuralIntent {
    StructuralIntent {
        collection: CollectionAddress::root("db"),
        source_node_id: Some(node_id(200)),
        source_revision: "v1".to_string(),
        change: StructuralChange::Split {
            created_node_ids: vec![node_id(201)],
            split_key: b"split".to_vec(),
        },
        participant_id: *participant,
        phase,
    }
}

#[test]
fn structural_codec_rejects_a_different_path_participant() {
    let path = ObjectPath::StructuralIntent {
        db_prefix: db_prefix(),
        participant: tx_id(b"path-participant"),
        intent_id: intent_id(1),
    };
    let intent = intent(
        &tx_id(b"body-participant"),
        StructuralIntentPhase::Preparing,
    );

    assert!(<StructuralIntent as Codec>::encode(&path, &intent).is_err());
}

#[test]
fn structural_codec_rejects_a_different_path_database() {
    let participant = tx_id(b"participant");
    let path = ObjectPath::StructuralIntent {
        db_prefix: DbPrefix::try_from("other").unwrap(),
        participant,
        intent_id: intent_id(1),
    };
    let intent = intent(&participant, StructuralIntentPhase::Preparing);

    assert!(<StructuralIntent as Codec>::encode(&path, &intent).is_err());
}

#[test]
fn structural_codec_takes_the_database_prefix_from_the_path() {
    let participant = tx_id(b"participant");
    let intent = intent(&participant, StructuralIntentPhase::Ready);
    let moved = ObjectPath::StructuralIntent {
        db_prefix: DbPrefix::try_from("moved").unwrap(),
        participant,
        intent_id: intent_id(1),
    };

    let decoded = <StructuralIntent as Codec>::decode(&moved, &intent.encode()).unwrap();
    assert_eq!(decoded.collection.db_prefix(), "moved");
    assert_eq!(decoded.collection.id(), intent.collection.id());
}

#[tokio::test]
async fn structural_intent_lifecycle_rejects_a_stale_update_and_deletes() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let participant = tx_id(b"participant");
    let preparing = intent(&participant, StructuralIntentPhase::Preparing);
    let created = store
        .write(&db_prefix(), &intent_id(1), &preparing)
        .await
        .unwrap();

    let ready = intent(&participant, StructuralIntentPhase::Ready);
    let updated = store.update(&created, &ready).await.unwrap().unwrap();
    assert!(
        store.update(&created, &preparing).await.unwrap().is_none(),
        "the superseded observation must not overwrite the current intent"
    );

    store.delete(&updated).await.unwrap();
    assert!(
        store
            .discover(&db_prefix(), Requirement::ANY)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn structural_intent_discovery_drains_backend_pages() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let participant = tx_id(b"participant");
    for i in 0..=STRUCTURAL_LIST_PAGE_SIZE {
        let mut intent = intent(&participant, StructuralIntentPhase::Ready);
        intent.change = StructuralChange::Split {
            created_node_ids: vec![node_id(i as u8)],
            split_key: vec![i as u8],
        };
        store
            .write(&db_prefix(), &intent_id(i as u8), &intent)
            .await
            .unwrap();
    }

    let intents = store
        .discover(
            &db_prefix(),
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(intents.len(), STRUCTURAL_LIST_PAGE_SIZE + 1);
}

#[tokio::test]
async fn structural_intent_discovery_is_scoped_to_one_participant() {
    let store = store_over(Arc::new(MemoryBackend::new()));
    let first = tx_id(b"first");
    let second = tx_id(b"second");
    for participant in [&first, &second] {
        store
            .write(
                &db_prefix(),
                &intent_id(1),
                &intent(participant, StructuralIntentPhase::Preparing),
            )
            .await
            .unwrap();
    }

    let intents = store
        .discover_for_participant(
            &db_prefix(),
            &first,
            Requirement::after(store.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(
        intents[0].1.value().unwrap().participant_id,
        first,
        "a participant listing must not discover another participant's work"
    );
}

#[derive(Clone, Copy)]
enum Discovery {
    All,
    Page,
    Participant,
}

async fn discover(
    store: &StructuralIntentStore,
    participant: &TxId,
    discovery: Discovery,
    requirement: Requirement,
) -> Result<Vec<(StructuralIntentId, Observation<StructuralIntent>)>, StorageError> {
    match discovery {
        Discovery::All => store.discover(&db_prefix(), requirement).await,
        Discovery::Page => store
            .discover_page(&db_prefix(), None, requirement)
            .await
            .map(|page| page.intents),
        Discovery::Participant => {
            store
                .discover_for_participant(&db_prefix(), participant, requirement)
                .await
        }
    }
}

#[tokio::test]
async fn discovery_reuses_present_bodies_without_advancing_evidence() {
    for discovery in [Discovery::All, Discovery::Page, Discovery::Participant] {
        for phase in [
            StructuralIntentPhase::Preparing,
            StructuralIntentPhase::Ready,
        ] {
            let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
            let operations = recorder.log();
            let store = store_over(recorder);
            let participant = tx_id(b"participant");
            let body = intent(&participant, phase);
            store
                .write(&db_prefix(), &intent_id(1), &body)
                .await
                .unwrap();
            let requirement = Requirement::after(store.timeline.currentness_barrier());
            operations.lock().unwrap().clear();

            let found = discover(&store, &participant, discovery, requirement)
                .await
                .unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].1.value().map(Arc::as_ref), Some(&body));
            assert!(operations.lock().unwrap().iter().all(|op| op.op == "list"));

            // An absence requirement must not relabel present evidence.
            assert!(!found[0].1.satisfies(requirement));
        }
    }
}

#[tokio::test]
async fn discovery_refreshes_listed_bodies_cached_as_absent_and_reports_read_errors() {
    for discovery in [Discovery::All, Discovery::Page, Discovery::Participant] {
        let memory = Arc::new(MemoryBackend::new());
        let hooks = HookBackend::new(memory.clone());
        let recorder = Arc::new(RecordingBackend::new(hooks.clone()));
        let operations = recorder.log();
        let timeline = Timeline::new();
        let objects = CachedStore::new(recorder, 1 << 20, timeline.clone(), None);
        let store = StructuralIntentStore::new(objects.clone());
        let participant = tx_id(b"participant");
        let path = ObjectPath::StructuralIntent {
            db_prefix: db_prefix(),
            participant,
            intent_id: intent_id(1),
        };
        // Seed absence through the cache interface before a peer creates
        // the intent. Listing must not discard its newly visible name.
        assert!(
            !objects
                .typed::<StructuralIntent>()
                .read(path, Requirement::ANY)
                .await
                .unwrap()
                .exists()
        );
        let peer = store_over(memory);
        let body = intent(&participant, StructuralIntentPhase::Preparing);
        peer.write(&db_prefix(), &intent_id(1), &body)
            .await
            .unwrap();
        let requirement = Requirement::after(timeline.currentness_barrier());
        hooks.set_before(|op| {
            let fail = matches!(
                op,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            );
            Box::pin(async move {
                if fail {
                    Err(backend::BackendError::Unavailable(
                        "body unavailable".into(),
                    ))
                } else {
                    Ok(())
                }
            })
        });
        let result = discover(&store, &participant, discovery, requirement).await;
        assert!(matches!(result, Err(StorageError::Unavailable(_))));

        hooks.clear_before();
        operations.lock().unwrap().clear();
        let found = discover(&store, &participant, discovery, requirement)
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.value().map(Arc::as_ref), Some(&body));
        assert!(found[0].1.satisfies(requirement));
        let calls: Vec<_> = operations.lock().unwrap().iter().map(|op| op.op).collect();
        assert_eq!(calls, ["list", "read"]);
    }
}

#[tokio::test]
async fn stale_preparing_discovery_cannot_delete_ready_and_does_not_pin_the_cache() {
    for discovery in [Discovery::All, Discovery::Page, Discovery::Participant] {
        let memory = Arc::new(MemoryBackend::new());
        let recorder = Arc::new(RecordingBackend::new(memory.clone()));
        let operations = recorder.log();
        let local = store_over(recorder);
        let peer = store_over(memory.clone());
        let participant = tx_id(b"participant");
        let preparing = intent(&participant, StructuralIntentPhase::Preparing);
        local
            .write(&db_prefix(), &intent_id(1), &preparing)
            .await
            .unwrap();
        let prior = peer.discover(&db_prefix(), Requirement::ANY).await.unwrap();
        let ready = intent(&participant, StructuralIntentPhase::Ready);
        assert!(peer.update(&prior[0].1, &ready).await.unwrap().is_some());

        let requirement = Requirement::after(local.timeline.currentness_barrier());
        operations.lock().unwrap().clear();
        let found = discover(&local, &participant, discovery, requirement)
            .await
            .unwrap();
        assert_eq!(found[0].1.value().map(Arc::as_ref), Some(&preparing));
        assert!(operations.lock().unwrap().iter().all(|op| op.op == "list"));
        assert!(matches!(
            local.delete(&found[0].1).await,
            Err(StorageError::Precondition)
        ));
        let verifier = store_over(memory);
        let current = verifier
            .discover(&db_prefix(), Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(current[0].1.value().map(Arc::as_ref), Some(&ready));

        // A conflicting delete invalidates its exact cached revision, so
        // a later discovery can classify Ready instead of retrying forever.
        operations.lock().unwrap().clear();
        let found = discover(&local, &participant, discovery, requirement)
            .await
            .unwrap();
        assert_eq!(found[0].1.value().map(Arc::as_ref), Some(&ready));
        let calls: Vec<_> = operations.lock().unwrap().iter().map(|op| op.op).collect();
        assert_eq!(calls, ["list", "read"]);
        local.delete(&found[0].1).await.unwrap();
        assert!(
            peer.discover(&db_prefix(), Requirement::ANY)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
