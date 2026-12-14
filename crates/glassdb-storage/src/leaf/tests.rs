use super::*;

fn entry(key: &[u8]) -> LeafEntry {
    LeafEntry::new(key)
}

fn tx(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

fn encode_entry(entry: &LeafEntry) -> Vec<u8> {
    LeafBody::from_entries([entry.clone()]).encode()
}

fn with_lock(mut entry: LeafEntry, lock: KeyLockState) -> LeafEntry {
    entry.replace_lock(lock);
    entry
}

#[test]
fn entry_size_matches_proto_state_matrix() {
    let generated = TxId::with_priority(1, b"maximum");
    let short = tx(&[1]);
    let reader = tx(&[2]);
    let creator = tx(&[3]);

    let mut normalized_none = LeafEntry::new(b"none");
    normalized_none.replace_write_lock(short);
    assert!(normalized_none.release_lock(&short));

    let mut shared = LeafEntry::new(b"shared");
    shared.acquire_read_lock(short);
    shared.acquire_read_lock(reader);

    let mut maximum =
        LeafEntry::new(b"external").with_current(CurrentState::External { writer: generated });
    maximum.replace_write_lock(generated);

    let mut inline_empty = LeafEntry::new(Vec::new()).with_current(CurrentState::Inline {
        writer: reader,
        value: Arc::from(b"".as_slice()),
    });
    inline_empty.replace_create_lock(creator);

    let cases = [
        ("absent", LeafEntry::new(Vec::new())),
        ("normalized-none", normalized_none),
        ("shared", shared),
        ("external", maximum.clone()),
        ("inline-empty", inline_empty),
        (
            "inline-boundary",
            LeafEntry::new(b"inline").with_current(CurrentState::Inline {
                writer: creator,
                value: Arc::from(vec![4; 128]),
            }),
        ),
        (
            "tombstone",
            LeafEntry::new(b"tombstone").with_current(CurrentState::Tombstone { writer: short }),
        ),
    ];
    for (name, entry) in cases {
        assert_eq!(
            entry.encoded_len(),
            entry_to_proto(&entry).encoded_len(),
            "{name}"
        );
    }
    assert_eq!(
        maximum.encoded_len(),
        LeafEntry::worst_case_encoded_len(maximum.key.len())
    );
}

#[test]
fn shared_key_lock_acquisition_is_canonical_and_idempotent() {
    let first = tx(&[1]);
    let second = tx(&[2]);
    let mut entry = LeafEntry::new(b"key");

    entry.acquire_read_lock(second);
    entry.acquire_read_lock(first);
    assert_eq!(entry.lock_type(), LockType::Read);
    assert_eq!(entry.lock_holders(), &[first, second]);
    assert!(entry.is_locked_by(&first));

    let encoded = encode_entry(&entry);
    entry.acquire_read_lock(first);
    assert_eq!(encode_entry(&entry), encoded);

    let mut reverse = LeafEntry::new(b"key");
    reverse.acquire_read_lock(first);
    reverse.acquire_read_lock(second);
    assert_eq!(encode_entry(&reverse), encoded);

    let mut replacement = KeyLockState::read(second);
    replacement.acquire_read(first);
    assert_eq!(replacement.lock_type(), LockType::Read);
    assert!(replacement.contains(&first));
    assert!(replacement.release(&first));
    assert!(!replacement.is_unlocked());
    replacement.acquire_read(first);
    reverse.replace_lock(replacement);
    assert_eq!(encode_entry(&reverse), encoded);

    assert!(reverse.release_lock(&first));
    assert_eq!(reverse.lock_type(), LockType::Read);
    assert_eq!(reverse.lock_holders(), &[tx(&[2])]);
    let released_encoded = encode_entry(&reverse);
    assert!(!reverse.release_lock(&first));
    assert_eq!(encode_entry(&reverse), released_encoded);
}

#[test]
fn exclusive_key_lock_replacement_and_release_are_idempotent() {
    let writer = tx(&[3]);
    let creator = tx(&[4]);
    let unrelated = tx(&[5]);
    let mut entry = LeafEntry::new(b"key");

    entry.replace_write_lock(writer);
    assert_eq!(entry.lock_type(), LockType::Write);
    assert_eq!(entry.lock_holders(), std::slice::from_ref(&writer));
    let write_encoded = encode_entry(&entry);
    entry.replace_write_lock(writer);
    assert_eq!(encode_entry(&entry), write_encoded);
    assert!(entry.release_lock(&writer));
    assert_eq!(entry.lock_type(), LockType::None);
    assert!(entry.lock_holders().is_empty());
    assert!(!entry.release_lock(&writer));

    entry.replace_create_lock(creator);
    assert_eq!(entry.lock_type(), LockType::Create);
    assert_eq!(entry.lock_holders(), std::slice::from_ref(&creator));
    let create_encoded = encode_entry(&entry);
    entry.replace_create_lock(creator);
    assert_eq!(encode_entry(&entry), create_encoded);

    assert!(!entry.release_lock(&unrelated));
    assert_eq!(encode_entry(&entry), create_encoded);
    assert!(entry.release_lock(&creator));
    assert_eq!(entry.lock_type(), LockType::None);
    assert!(entry.lock_holders().is_empty());
    let unlocked_encoded = encode_entry(&entry);
    assert!(!entry.release_lock(&creator));
    assert_eq!(encode_entry(&entry), unlocked_encoded);
}

#[test]
fn round_trip() {
    let mut read_lock = KeyLockState::read(tx(&[5]));
    read_lock.acquire_read(tx(&[6]));
    let leaf = LeafBody::from_entries([
        with_lock(
            LeafEntry::new(b"alpha").with_current(CurrentState::External {
                writer: tx(&[9, 9]),
            }),
            KeyLockState::write(tx(&[1, 2, 3, 4])),
        ),
        with_lock(LeafEntry::new(b"beta"), read_lock),
        LeafEntry::new(b"gamma").with_current(CurrentState::Tombstone { writer: tx(&[7]) }),
        LeafEntry::new(b"delta").with_current(CurrentState::Inline {
            writer: tx(&[8]),
            value: Arc::from(b"hello".as_slice()),
        }),
    ]);

    let decoded = LeafBody::decode(&leaf.encode()).unwrap();
    assert_eq!(decoded, leaf);
}

// An empty inline value is a real value, not an absent one: the `state` tag
// carries the distinction even though the payload has no bytes.
#[test]
fn empty_inline_value_is_distinct_from_external() {
    let inline =
        LeafBody::from_entries([LeafEntry::new(b"k").with_current(CurrentState::Inline {
            writer: tx(&[1]),
            value: Arc::from(b"".as_slice()),
        })]);
    let external = LeafBody::from_entries([
        LeafEntry::new(b"k").with_current(CurrentState::External { writer: tx(&[1]) })
    ]);

    assert_ne!(inline.encode(), external.encode());
    assert_eq!(LeafBody::decode(&inline.encode()).unwrap(), inline);
    assert_eq!(LeafBody::decode(&external.encode()).unwrap(), external);
}

// No mutation can publish a current value without a valid writer or without
// a state tag, so decoding one is corrupt state rather than a default.
#[test]
fn decoding_rejects_incomplete_current_values() {
    let no_state = pb::LeafBody {
        entries: vec![pb::LeafEntry {
            key: b"k".to_vec(),
            current: Some(pb::CurrentState {
                writer: vec![1; 16],
                state: None,
            }),
            ..Default::default()
        }],
    };
    assert!(LeafBody::decode(&no_state.encode_to_vec()).is_err());
    for writer in [Vec::new(), vec![1; 15], vec![1; 17]] {
        let raw = pb::LeafBody {
            entries: vec![pb::LeafEntry {
                key: b"k".to_vec(),
                current: Some(pb::CurrentState {
                    writer,
                    state: Some(pb::current_state::State::External(true)),
                }),
                ..Default::default()
            }],
        };
        assert!(LeafBody::decode(&raw.encode_to_vec()).is_err());
    }
}

#[test]
fn decoding_accepts_and_canonicalizes_the_lock_wire_matrix() {
    use pb::lock::LockType as PbLockType;

    // Each case is the wire lock type and holders, the decoded lock type
    // and holders, and the wire lock type of the canonical encoding.
    let valid_locks = [
        (
            PbLockType::Unknown as i32,
            Vec::new(),
            LockType::None,
            Vec::new(),
            PbLockType::None,
        ),
        (99, Vec::new(), LockType::None, Vec::new(), PbLockType::None),
        (
            PbLockType::None as i32,
            Vec::new(),
            LockType::None,
            Vec::new(),
            PbLockType::None,
        ),
        (
            PbLockType::Read as i32,
            vec![vec![2; 16], vec![1; 16]],
            LockType::Read,
            vec![TxId::from_bytes([1; 16]), TxId::from_bytes([2; 16])],
            PbLockType::Read,
        ),
        (
            PbLockType::Write as i32,
            vec![vec![3; 16]],
            LockType::Write,
            vec![TxId::from_bytes([3; 16])],
            PbLockType::Write,
        ),
        (
            PbLockType::Create as i32,
            vec![vec![4; 16]],
            LockType::Create,
            vec![TxId::from_bytes([4; 16])],
            PbLockType::Create,
        ),
    ];

    for (lock_type, locked_by, expected_type, expected_holders, canonical_type) in valid_locks {
        let raw = pb::LeafBody {
            entries: vec![pb::LeafEntry {
                key: b"k".to_vec(),
                lock_type,
                locked_by,
                current: None,
            }],
        };

        let leaf = LeafBody::decode(&raw.encode_to_vec()).unwrap();
        let entry = leaf.lookup(b"k").unwrap();
        assert_eq!(entry.lock_type(), expected_type);
        assert_eq!(entry.lock_holders(), expected_holders);

        let canonical = pb::LeafBody::decode(leaf.encode().as_slice()).unwrap();
        assert_eq!(canonical.entries[0].lock_type, canonical_type as i32);
        assert_eq!(
            canonical.entries[0].locked_by,
            expected_holders
                .iter()
                .map(|holder| holder.as_bytes().to_vec())
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn decoding_rejects_inconsistent_key_locks() {
    use pb::lock::LockType as PbLockType;

    let invalid_locks = [
        (PbLockType::None as i32, vec![vec![1; 16]]),
        (PbLockType::Unknown as i32, vec![vec![1; 16]]),
        (99, vec![vec![1; 16]]),
        (PbLockType::Read as i32, Vec::new()),
        (PbLockType::Read as i32, vec![vec![1; 16], vec![1; 16]]),
        (PbLockType::Write as i32, Vec::new()),
        (PbLockType::Write as i32, vec![vec![1; 16], vec![2; 16]]),
        (PbLockType::Write as i32, vec![vec![1; 15]]),
        (PbLockType::Write as i32, vec![vec![1; 17]]),
        (PbLockType::Create as i32, Vec::new()),
        (PbLockType::Create as i32, vec![vec![1; 16], vec![2; 16]]),
    ];

    for (lock_type, locked_by) in invalid_locks {
        let raw = pb::LeafBody {
            entries: vec![pb::LeafEntry {
                key: b"k".to_vec(),
                lock_type,
                locked_by,
                current: None,
            }],
        };

        assert!(LeafBody::decode(&raw.encode_to_vec()).is_err());
    }
}

#[test]
fn decoding_treats_an_unspecified_empty_lock_as_unlocked() {
    let raw = pb::LeafBody {
        entries: vec![pb::LeafEntry {
            key: b"k".to_vec(),
            ..Default::default()
        }],
    };

    let leaf = LeafBody::decode(&raw.encode_to_vec()).unwrap();
    assert_eq!(leaf.lookup(b"k").unwrap().lock_type(), LockType::None);
}

#[test]
fn decoding_rejects_duplicate_entry_keys() {
    let entry = pb::LeafEntry {
        key: b"duplicate".to_vec(),
        lock_type: pb::lock::LockType::None as i32,
        ..Default::default()
    };
    let raw = pb::LeafBody {
        entries: vec![entry.clone(), entry],
    };

    assert!(LeafBody::decode(&raw.encode_to_vec()).is_err());
}

#[test]
fn empty_round_trip() {
    let leaf = LeafBody::new();
    assert!(leaf.is_empty());
    let decoded = LeafBody::decode(&leaf.encode()).unwrap();
    assert_eq!(decoded, leaf);
    assert!(decoded.is_empty());
}

#[test]
fn encoding_is_canonical_regardless_of_input_order() {
    let a = LeafBody::from_entries([entry(b"c"), entry(b"a"), entry(b"b")]);
    let b = LeafBody::from_entries([entry(b"a"), entry(b"b"), entry(b"c")]);
    assert_eq!(a.encode(), b.encode());
}

#[test]
fn encoding_is_canonical_regardless_of_holder_order() {
    let mk = |holders: Vec<TxId>| {
        let mut entry = LeafEntry::new(b"k");
        for holder in holders {
            entry.acquire_read_lock(holder);
        }
        LeafBody::from_entries([entry])
    };
    let a = mk(vec![tx(&[3]), tx(&[1])]);
    let b = mk(vec![tx(&[1]), tx(&[3])]);
    assert_eq!(a.encode(), b.encode());
}

#[test]
fn lookup_and_exists() {
    let locked_only = with_lock(
        LeafEntry::new(b"locked-only"),
        KeyLockState::create(tx(&[3])),
    );
    let leaf = LeafBody::from_entries([
        LeafEntry::new(b"live").with_current(CurrentState::External { writer: tx(&[1]) }),
        LeafEntry::new(b"live-inline").with_current(CurrentState::Inline {
            writer: tx(&[4]),
            value: Arc::from(b"v".as_slice()),
        }),
        LeafEntry::new(b"tombstone").with_current(CurrentState::Tombstone { writer: tx(&[2]) }),
        locked_only,
    ]);

    assert!(leaf.exists(b"live"));
    assert!(leaf.exists(b"live-inline"));
    // Tombstoned and not-yet-committed keys do not exist.
    assert!(!leaf.exists(b"tombstone"));
    assert!(!leaf.exists(b"locked-only"));
    // A key the leaf never saw is absent entirely.
    assert!(leaf.lookup(b"missing").is_none());
    assert!(!leaf.exists(b"missing"));

    let live = leaf.lookup(b"live").unwrap();
    assert_eq!(live.current.writer(), Some(&tx(&[1])));
    assert_eq!(live.current.inline(), None);

    let inline = leaf.lookup(b"live-inline").unwrap();
    assert_eq!(inline.current.writer(), Some(&tx(&[4])));
    assert_eq!(
        inline.current.inline().map(AsRef::as_ref),
        Some(b"v" as &[u8])
    );
    assert_eq!(inline.current.inline_len(), 1);

    assert!(leaf.lookup(b"tombstone").unwrap().current.is_tombstone());
    assert!(
        leaf.lookup(b"locked-only")
            .unwrap()
            .current
            .writer()
            .is_none()
    );
}

#[test]
fn entries_iterate_sorted() {
    let leaf = LeafBody::from_entries([entry(b"c"), entry(b"a"), entry(b"b")]);
    let keys: Vec<&[u8]> = leaf.entries().map(|e| e.key.as_slice()).collect();
    assert_eq!(keys, vec![b"a".as_slice(), b"b", b"c"]);
}

#[test]
fn split_off_median_partitions_at_the_split_key() {
    // Four entries split into two of two; the split key is the first key of
    // the upper half and is the exclusive bound between the halves.
    let mut lower = LeafBody::from_entries([
        entry(b"apple"),
        entry(b"cat"),
        entry(b"mango"),
        entry(b"pear"),
    ]);
    let (upper, split_key) = lower.split_off_median();

    assert_eq!(split_key, b"mango");
    let lower_keys: Vec<&[u8]> = lower.entries().map(|e| e.key.as_slice()).collect();
    assert_eq!(lower_keys, vec![b"apple".as_slice(), b"cat"]);
    let upper_keys: Vec<&[u8]> = upper.entries().map(|e| e.key.as_slice()).collect();
    assert_eq!(upper_keys, vec![b"mango".as_slice(), b"pear"]);
    // Every retained key is strictly below the split key; every moved key is
    // at or above it — the invariant descent relies on.
    assert!(
        lower
            .entries()
            .all(|e| e.key.as_slice() < split_key.as_slice())
    );
    assert!(
        upper
            .entries()
            .all(|e| e.key.as_slice() >= split_key.as_slice())
    );
}

#[test]
fn split_off_median_of_odd_count_keeps_smaller_lower_half() {
    // Three entries split 1/2: mid = 3/2 = 1, so one stays and two move.
    let mut lower = LeafBody::from_entries([entry(b"a"), entry(b"b"), entry(b"c")]);
    let (upper, split_key) = lower.split_off_median();
    assert_eq!(split_key, b"b");
    assert_eq!(lower.len(), 1);
    assert_eq!(upper.len(), 2);
}

#[test]
fn split_off_at_keeps_a_leaf_that_a_half_would_leave_empty() {
    let mut lower = LeafBody::from_entries([entry(b"a"), entry(b"b"), entry(b"c")]);
    assert!(lower.split_off_at(b"a").is_none());
    assert!(lower.split_off_at(b"d").is_none());
    assert_eq!(lower.len(), 3);

    let upper = lower.split_off_at(b"bb").unwrap();
    let lower_keys: Vec<&[u8]> = lower.entries().map(|e| e.key.as_slice()).collect();
    assert_eq!(lower_keys, vec![b"a".as_slice(), b"b"]);
    let upper_keys: Vec<&[u8]> = upper.entries().map(|e| e.key.as_slice()).collect();
    assert_eq!(upper_keys, vec![b"c".as_slice()]);
}

#[test]
fn the_median_key_is_the_split_key_of_a_divisible_leaf() {
    let leaf = LeafBody::from_entries([entry(b"a"), entry(b"b"), entry(b"c")]);
    assert_eq!(leaf.median_key(), Some(b"b".as_slice()));
    assert_eq!(leaf.clone().split_off_median().1, b"b");
    assert_eq!(LeafBody::from_entries([entry(b"a")]).median_key(), None);
}

// Golden vector: a fixed leaf must always encode to these exact bytes.
// Changing the on-disk format must break this test.
#[test]
fn golden_encoding() {
    let entry = LeafEntry::new(b"Hello").with_current(CurrentState::External {
        writer: TxId::from_bytes([0xaa; 16]),
    });
    let holder = TxId::from_bytes([1; 16]);
    let leaf = LeafBody::from_entries([with_lock(entry, KeyLockState::write(holder))]);
    let got = leaf.encode();
    let want = [
        [
            0x0a, 0x31, 0x0a, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x10, 0x03, 0x1a, 0x10,
        ]
        .as_slice(),
        &[1; 16],
        &[0x22, 0x14, 0x0a, 0x10],
        &[0xaa; 16],
        &[0x10, 0x01],
    ]
    .concat();
    assert_eq!(got, want, "leaf encoding drifted: {got:02x?}");
}

// Golden vector for the inline current state (ADR-051).
#[test]
fn golden_inline_encoding() {
    let entry = LeafEntry::new(b"Hello").with_current(CurrentState::Inline {
        writer: TxId::from_bytes([0xaa; 16]),
        value: Arc::from(b"hi".as_slice()),
    });
    let holder = TxId::from_bytes([1; 16]);
    let leaf = LeafBody::from_entries([with_lock(entry, KeyLockState::write(holder))]);
    let got = leaf.encode();
    let want = [
        [
            0x0a, 0x33, 0x0a, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x10, 0x03, 0x1a, 0x10,
        ]
        .as_slice(),
        &[1; 16],
        &[0x22, 0x16, 0x0a, 0x10],
        &[0xaa; 16],
        &[0x1a, 0x02, 0x68, 0x69],
    ]
    .concat();
    assert_eq!(got, want, "inline leaf encoding drifted: {got:02x?}");
}
