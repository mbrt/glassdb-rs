use std::sync::Arc;

use glassdb_concurr::rt::WallTime;
use glassdb_data::{CollectionAddress, LogicalKey, TxId};

use super::*;
use crate::lock::LockType;
use crate::transaction::{TxCommitStatus, TxLock, TxWrite};

fn tx_id(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

fn key(key: &[u8]) -> LogicalKey {
    LogicalKey::new(CollectionAddress::root("db"), key)
}

fn committed_record() -> TxRecord {
    TxRecord {
        id: tx_id(&[1, 2, 3, 4]),
        timestamp: Some(WallTime::from_unix_nanos(1_700_000_000_000_000_000)),
        status: TxCommitStatus::Committed,
        writes: vec![TxWrite {
            key: key(b"hello"),
            value: Arc::from(&b"world"[..]),
            deleted: false,
        }],
        locks: Vec::new(),
        collection_changes: Vec::new(),
        prepared_collections: Vec::new(),
        after_instants: Vec::new(),
        copy_identity: None,
    }
}

#[test]
fn committed_round_trip() {
    let record = committed_record();
    let decoded = decode("db", &record.id, &encode(&record).unwrap()).unwrap();
    assert_eq!(decoded.status, TxCommitStatus::Committed);
    assert_eq!(decoded.writes, record.writes);
    assert_eq!(decoded.timestamp, record.timestamp);
}

#[test]
fn pending_round_trip_carries_lease_and_locks() {
    let record = TxRecord {
        id: tx_id(&[9]),
        timestamp: Some(WallTime::from_unix_nanos(42)),
        status: TxCommitStatus::Pending,
        writes: Vec::new(),
        locks: vec![TxLock::Key {
            key: key(b"hello"),
            typ: LockType::Write,
        }],
        collection_changes: Vec::new(),
        prepared_collections: Vec::new(),
        after_instants: Vec::new(),
        copy_identity: None,
    };
    let decoded = decode("db", &record.id, &encode(&record).unwrap()).unwrap();
    assert_eq!(decoded.status, TxCommitStatus::Pending);
    // The lease (timestamp) survives the round trip with sub-second loss
    // tolerated by the body encoding (full nanos are preserved here).
    assert_eq!(decoded.timestamp, record.timestamp);
    assert_eq!(decoded.locks, record.locks);
}

#[test]
fn aborted_round_trip() {
    let record = TxRecord {
        id: tx_id(&[7]),
        timestamp: Some(WallTime::from_unix_nanos(1)),
        status: TxCommitStatus::Aborted,
        writes: Vec::new(),
        locks: Vec::new(),
        collection_changes: Vec::new(),
        prepared_collections: Vec::new(),
        after_instants: Vec::new(),
        copy_identity: None,
    };
    let decoded = decode("db", &record.id, &encode(&record).unwrap()).unwrap();
    assert_eq!(decoded.status, TxCommitStatus::Aborted);
}

#[test]
fn wounded_round_trip() {
    let record = TxRecord {
        id: tx_id(&[8]),
        timestamp: Some(WallTime::from_unix_nanos(2)),
        status: TxCommitStatus::Wounded,
        writes: Vec::new(),
        locks: Vec::new(),
        collection_changes: Vec::new(),
        prepared_collections: Vec::new(),
        after_instants: Vec::new(),
        copy_identity: None,
    };
    let decoded = decode("db", &record.id, &encode(&record).unwrap()).unwrap();
    assert_eq!(decoded.status, TxCommitStatus::Wounded);
}

#[test]
fn blind_wound_round_trip() {
    let mut record = TxRecord::new(tx_id(&[9]), TxCommitStatus::BlindWounded);
    record.timestamp = Some(WallTime::from_unix_nanos(2));
    let decoded = decode("db", &record.id, &encode(&record).unwrap()).unwrap();
    assert_eq!(decoded.status, TxCommitStatus::BlindWounded);
}

#[test]
fn encode_requires_timestamp() {
    let mut record = committed_record();
    record.timestamp = None;
    assert!(encode(&record).is_err());
}

#[test]
fn find_write_locates_key() {
    let record = committed_record();
    assert_eq!(
        find_write(&record, &key(b"hello")).unwrap().value.as_ref(),
        b"world"
    );
    assert!(find_write(&record, &key(b"missing")).is_none());
}

// Golden vector: a fixed committed record must always encode to these exact
// bytes. Changing the on-disk format must break this test.
#[test]
fn golden_encoding() {
    let got = encode(&committed_record()).unwrap();
    let want = [
        0x09, 0x00, 0x00, 0x2a, 0x36, 0xfe, 0x9c, 0x97, 0x17, 0x10, 0x01, 0x1a, 0x24, 0x0a, 0x10,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x12, 0x0e, 0x0a, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x12, 0x05, 0x77, 0x6f, 0x72,
        0x6c, 0x64, 0x1a, 0x00,
    ];
    assert_eq!(got, want, "tx-record encoding drifted: {got:02x?}");
}
