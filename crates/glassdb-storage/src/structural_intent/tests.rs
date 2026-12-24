use glassdb_data::CollectionId;

use super::*;

fn tx_id(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

fn db_prefix() -> DbPrefix {
    DbPrefix::try_from("db").unwrap()
}

fn collection() -> CollectionAddress {
    CollectionAddress::from_db_prefix(db_prefix(), CollectionId::root())
}

fn node_id(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

fn decode(raw: &pb::StructuralIntent) -> Result<StructuralIntent, StorageError> {
    StructuralIntent::decode(&db_prefix(), &raw.encode_to_vec())
}

fn round_trip(intent: &StructuralIntent) -> StructuralIntent {
    StructuralIntent::decode(&db_prefix(), &intent.encode()).unwrap()
}

#[test]
fn intent_round_trips() {
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(node_id(1)),
        source_revision: "v7".to_string(),
        change: StructuralChange::Split {
            created_node_ids: vec![node_id(2)],
            split_key: b"m".to_vec(),
        },
        participant_id: tx_id(b"participant"),
        phase: StructuralIntentPhase::Ready,
    };
    assert_eq!(round_trip(&intent), intent);
}

#[test]
fn root_intent_round_trips() {
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: None,
        source_revision: "v1".to_string(),
        change: StructuralChange::Split {
            created_node_ids: vec![node_id(1), node_id(2)],
            split_key: Vec::new(),
        },
        participant_id: tx_id(b"participant"),
        phase: StructuralIntentPhase::Preparing,
    };
    assert_eq!(round_trip(&intent), intent);
}

#[test]
fn a_cancelled_intent_round_trips() {
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(node_id(1)),
        source_revision: String::new(),
        change: StructuralChange::Split {
            created_node_ids: vec![node_id(2)],
            split_key: Vec::new(),
        },
        participant_id: tx_id(b"participant"),
        phase: StructuralIntentPhase::Cancelled,
    };
    assert_eq!(round_trip(&intent), intent);
}

#[test]
fn merge_intents_round_trip_in_both_phases() {
    let mut intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(node_id(1)),
        source_revision: String::new(),
        change: StructuralChange::Merge { target: None },
        participant_id: tx_id(b"participant"),
        phase: StructuralIntentPhase::Preparing,
    };
    assert_eq!(round_trip(&intent), intent);

    intent.source_revision = "v3".to_string();
    intent.change = StructuralChange::Merge {
        target: Some(MergeTarget {
            node_id: node_id(2),
            boundary: b"m".to_vec(),
            generation: 4,
        }),
    };
    intent.phase = StructuralIntentPhase::Ready;
    assert_eq!(round_trip(&intent), intent);
}

#[test]
fn decode_rejects_inconsistent_merge_intents() {
    let valid = pb::StructuralIntent {
        collection_id: vec![0; 16],
        source_node_id: vec![1; 16],
        participant_id: vec![3; 16],
        phase: pb::structural_intent::Phase::Ready.into(),
        merge: Some(pb::MergeIntent {
            target_node_id: vec![2; 16],
            boundary: b"m".to_vec(),
            target_generation: 4,
        }),
        ..pb::StructuralIntent::default()
    };
    assert!(decode(&valid).is_ok());

    type IntentEdit = fn(&mut pb::StructuralIntent);
    let cases: [(&str, IntentEdit); 7] = [
        ("root source", |raw| {
            raw.source_node_id.clear();
            raw.is_root = true;
        }),
        ("created node", |raw| {
            raw.created_node_ids = vec![vec![3; 16]];
        }),
        ("Ready without target", |raw| {
            raw.merge = Some(pb::MergeIntent::default());
        }),
        ("Ready without boundary", |raw| {
            raw.merge.as_mut().unwrap().boundary.clear();
        }),
        ("Ready with a malformed target", |raw| {
            raw.merge.as_mut().unwrap().target_node_id = vec![2; 15];
        }),
        ("Preparing with target", |raw| {
            raw.phase = pb::structural_intent::Phase::Preparing.into();
        }),
        ("Preparing with target generation", |raw| {
            raw.phase = pb::structural_intent::Phase::Preparing.into();
            raw.merge = Some(pb::MergeIntent {
                target_generation: 1,
                ..pb::MergeIntent::default()
            });
        }),
    ];
    for (name, edit) in cases {
        let mut raw = valid.clone();
        edit(&mut raw);
        assert!(decode(&raw).is_err(), "{name}");
    }
}

#[test]
fn decode_rejects_ids_that_are_not_16_bytes() {
    let valid = pb::StructuralIntent {
        collection_id: vec![0; 16],
        source_node_id: vec![1; 16],
        created_node_ids: vec![vec![2; 16]],
        split_key: b"m".to_vec(),
        participant_id: vec![3; 16],
        ..pb::StructuralIntent::default()
    };
    assert!(decode(&valid).is_ok());

    // IDs of the older string format have 22 bytes.
    for id in [vec![1; 15], vec![1; 17], b"0000000000000000000000".to_vec()] {
        let mut collection = valid.clone();
        collection.collection_id = id.clone();
        let mut source = valid.clone();
        source.source_node_id = id.clone();
        let mut created = valid.clone();
        created.created_node_ids = vec![id.clone()];
        let mut participant = valid.clone();
        participant.participant_id = id;
        for raw in [collection, source, created, participant] {
            assert!(decode(&raw).is_err(), "{raw:?}");
        }
    }

    // An empty source ID names the tree root, but no other ID can be empty.
    let mut collection = valid.clone();
    collection.collection_id.clear();
    let mut created = valid.clone();
    created.created_node_ids = vec![Vec::new()];
    let mut participant = valid;
    participant.participant_id.clear();
    for raw in [collection, created, participant] {
        assert!(decode(&raw).is_err(), "{raw:?}");
    }
}

#[test]
fn golden_split_intent_encoding() {
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(NodeId::from_bytes([1; 16])),
        source_revision: "v7".to_string(),
        change: StructuralChange::Split {
            created_node_ids: vec![NodeId::from_bytes([2; 16])],
            split_key: b"m".to_vec(),
        },
        participant_id: TxId::from_bytes([3; 16]),
        phase: StructuralIntentPhase::Ready,
    };
    let bytes = [
        b"\x0a\x10".as_slice(),
        &[0; 16],
        b"\x12\x10",
        &[1; 16],
        b"\x1a\x02v7\x22\x10",
        &[2; 16],
        b"\x2a\x01m\x3a\x10",
        &[3; 16],
        b"\x40\x01",
    ]
    .concat();

    assert_eq!(intent.encode(), bytes);
    assert_eq!(
        StructuralIntent::decode(&db_prefix(), &bytes).unwrap(),
        intent
    );
}

#[test]
fn golden_merge_intent_encoding() {
    let intent = StructuralIntent {
        collection: collection(),
        source_node_id: Some(NodeId::from_bytes([1; 16])),
        source_revision: "v1".to_string(),
        change: StructuralChange::Merge {
            target: Some(MergeTarget {
                node_id: NodeId::from_bytes([2; 16]),
                boundary: b"m".to_vec(),
                generation: 5,
            }),
        },
        participant_id: TxId::from_bytes([3; 16]),
        phase: StructuralIntentPhase::Ready,
    };
    let bytes = [
        b"\x0a\x10".as_slice(),
        &[0; 16],
        b"\x12\x10",
        &[1; 16],
        b"\x1a\x02v1\x3a\x10",
        &[3; 16],
        b"\x40\x01\x4a\x17\x0a\x10",
        &[2; 16],
        b"\x12\x01m\x18\x05",
    ]
    .concat();

    assert_eq!(intent.encode(), bytes);
    assert_eq!(
        StructuralIntent::decode(&db_prefix(), &bytes).unwrap(),
        intent
    );
}
