//! Basic database and transaction integration behavior.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use glassdb::backend::Backend;
use glassdb::{
    Collection, Database, Error, InlinePolicy, NodeSizePolicy, Parallelism, ProtocolTiming,
    RetrySchedule, RetryTiming, Transaction, TransactionLimits,
};
use glassdb_data::TxId;
use glassdb_storage::{CurrentState, LeafBody, LeafEntry, Node};

pub mod integration_support;

use integration_support::{
    create_top, incremented_value, init_db, mem, multiple_rmw, open_top, read_int,
    read_int_from_tx, rmw, try_read_int, write_int,
};

/// Finds the longest key of `fill` bytes that `write` accepts under `policy`.
/// The probe uses its own database, so the probe keys do not change the
/// database under test.
async fn largest_accepted_key(policy: NodeSizePolicy, fill: u8) -> Vec<u8> {
    let db = Database::builder("probe", mem())
        .node_size_policy(policy)
        .open()
        .await
        .unwrap();
    // Each probe writes to its own collection, so accepted keys do not fill
    // one leaf.
    let accepts = async |len: usize| {
        let coll = create_top(&db, format!("probe-{len}").as_bytes()).await;
        match coll.write(&vec![fill; len], b"v").await {
            Ok(()) => true,
            Err(Error::InvalidInput(_)) => false,
            Err(err) => panic!("unexpected probe error: {err:?}"),
        }
    };
    // Acceptance depends only on the key length and is monotone in it.
    let (mut accepted, mut rejected) = (1, policy.content_limit());
    assert!(accepts(accepted).await && !accepts(rejected).await);
    while rejected - accepted > 1 {
        let mid = accepted + (rejected - accepted) / 2;
        if accepts(mid).await {
            accepted = mid;
        } else {
            rejected = mid;
        }
    }
    db.shutdown().await;
    vec![fill; accepted]
}

#[tokio::test(start_paused = true)]
async fn rw() {
    let db = init_db(mem()).await;
    let key = b"key1";
    let val = b"value1";

    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();

    // Measure only the write and the read, so that the setup does not count.
    let before = db.stats();
    coll.write(key, val).await.unwrap();
    let buf = coll.read(key).await.unwrap().unwrap();
    assert_eq!(buf, val);

    let delta = db.stats() - before;
    assert_eq!(delta.transactions.completed, 2);
    assert_eq!(delta.transactions.writes, 1);
    assert_eq!(delta.transactions.replays, 0);
}

#[tokio::test(start_paused = true)]
async fn handled_explicit_abort_does_not_override_a_commit_outcome() {
    let db = init_db(mem()).await;
    let coll = create_top(&db, b"abort").await;

    let coll_ref = &coll;
    db.tx(|tx| async move {
        match tx.abort() {
            Err(Error::Aborted) => {}
            Err(error) => return Err(error),
            Ok(()) => return Err(Error::internal("explicit abort returned no error")),
        }
        tx.write(coll_ref, b"key", b"value")
    })
    .await
    .unwrap();

    assert_eq!(coll.read(b"key").await.unwrap().unwrap(), b"value");
}

#[tokio::test]
async fn individually_oversized_key_is_invalid_input() {
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(256)
        .split_headroom_bytes(64)
        .build()
        .unwrap();
    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .open()
        .await
        .unwrap();
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo")
        .await
        .unwrap();
    let before = db.stats();

    let err = coll.write(&[b'k'; 128], b"value").await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)), "got {err:?}");
    let delta = db.stats() - before;
    assert_eq!(
        delta.locker.calls, 0,
        "invalid keys are rejected before locking"
    );
}

#[tokio::test(start_paused = true)]
async fn boundary_inline_falls_back_before_it_can_strand_a_leaf() {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(384)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let first = largest_accepted_key(policy, b'a').await;
    let second = vec![b'z'; first.len()];
    let boundary_writer = TxId::with_priority(1, b"boundary");
    let inline_entry = |value_len| {
        LeafEntry::new(first.clone()).with_current(CurrentState::Inline {
            writer: boundary_writer,
            value: Arc::from(vec![b'v'; value_len]),
        })
    };
    let mut create_entry = LeafEntry::new(second.clone());
    create_entry.replace_create_lock(TxId::with_priority(2, b"creator"));
    // No public view shows the encoded leaf, so these internal checks guard
    // against a policy change that makes the test vacuous: the inline form of
    // the largest accepted key must exceed the split budget, and together with
    // a second accepted key it must overflow the leaf. The value is the
    // shortest one that overflows.
    let overflows = |value_len| {
        Node::leaf(LeafBody::from_entries([
            inline_entry(value_len),
            create_entry.clone(),
        ]))
        .content_encoded_len()
            > policy.content_limit()
    };
    let inline_value = vec![b'v'; (0..).find(|&len| overflows(len)).unwrap()];
    assert!(
        !policy.entry_fits_split_budget(&inline_entry(inline_value.len())),
        "the inline form of the boundary key must exceed its split budget"
    );

    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .inline_policy(InlinePolicy {
            max_value_bytes: inline_value.len(),
            max_leaf_bytes: inline_value.len(),
        })
        .open()
        .await
        .unwrap();
    let coll = create_top(&db, b"boundary").await;
    coll.write(&first, b"seed").await.unwrap();

    let before = db.stats();
    let coll_ref = &coll;
    let first_ref = first.as_slice();
    let inline_ref = inline_value.as_slice();
    db.tx(|tx| async move {
        tx.read(coll_ref, first_ref).await?.ok_or(Error::NotFound)?;
        tx.write(coll_ref, first_ref, inline_ref)
    })
    .await
    .unwrap();
    let direct = (db.stats() - before).direct_commit;
    // Without a candidate, `completed == 0` holds vacuously: the transaction
    // never tried direct commit, so it could not fall back.
    assert!(direct.candidates >= 1, "the write must try direct commit");
    assert_eq!(
        direct.completed, 0,
        "the split-unsafe inline value fell back"
    );

    tokio::time::timeout(Duration::from_secs(5), coll.write(&second, b"second"))
        .await
        .expect("a second accepted key must not wait forever for an impossible split")
        .unwrap();
    assert_eq!(coll.read(&first).await.unwrap().unwrap(), inline_value);
    assert_eq!(coll.read(&second).await.unwrap().unwrap(), b"second");
}

/// A policy whose create limit is at its soft cap floor, far below the
/// content limit, so that one entry can be over the create limit.
fn low_create_limit_policy() -> NodeSizePolicy {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(64)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let limits = TransactionLimits::default();
    policy.with_stage_limits(limits.max_operations, limits.max_key_access_bytes)
}

/// Writes a second key into a leaf whose only entry is `first`, and checks
/// that it commits. A split cannot divide that leaf, so a wait for capacity
/// would only end with its bound.
async fn create_next_to_one_entry(db: &Database, first: &LeafEntry) {
    let policy = low_create_limit_policy();
    assert!(
        Node::leaf_entry_content_encoded_len(first) > policy.create_limit(),
        "the only entry must be over the create limit"
    );
    let coll = create_top(db, b"one-entry").await;
    let value = first
        .current
        .inline()
        .map_or(b"v".to_vec(), |value| value.to_vec());
    coll.write(&first.key, &value).await.unwrap();

    let second = b"\xff";
    assert!(second.as_slice() > first.key.as_slice());
    tokio::time::timeout(Duration::from_secs(5), coll.write(second, b"x"))
        .await
        .expect("a create next to one large entry must not wait for a split")
        .unwrap();
    assert_eq!(coll.read(&first.key).await.unwrap().unwrap(), value);
    assert_eq!(coll.read(second).await.unwrap().unwrap(), b"x");
}

#[tokio::test(start_paused = true)]
async fn a_create_lands_next_to_one_large_inline_value() {
    let policy = low_create_limit_policy();
    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .open()
        .await
        .unwrap();
    let writer = TxId::with_priority(1, b"writer");
    let first = (1..)
        .map(|len| {
            LeafEntry::new(b"a".to_vec()).with_current(CurrentState::Inline {
                writer,
                value: Arc::from(vec![b'v'; len]),
            })
        })
        .find(|entry| Node::leaf_entry_content_encoded_len(entry) > policy.create_limit())
        .unwrap();
    // The direct commit keeps the value inline only within the split budget.
    assert!(policy.entry_fits_split_budget(&first));
    create_next_to_one_entry(&db, &first).await;
}

#[tokio::test(start_paused = true)]
async fn a_create_lands_next_to_one_large_key() {
    let policy = low_create_limit_policy();
    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    let writer = TxId::with_priority(1, b"writer");
    let first = (1..)
        .map(|len| LeafEntry::new(vec![b'a'; len]).with_current(CurrentState::External { writer }))
        .find(|entry| Node::leaf_entry_content_encoded_len(entry) > policy.create_limit())
        .unwrap();
    assert!(first.key.len() <= largest_accepted_key(policy, b'a').await.len());
    create_next_to_one_entry(&db, &first).await;
}

/// The keys that one collection holds before a stage of large new keys.
#[derive(Clone, Copy)]
struct BeforeStage<'a> {
    /// Keys that the collection holds.
    written: &'a [&'a [u8]],
    /// Keys of `written` that are deleted again, so that tombstones stay.
    deleted: &'a [&'a [u8]],
    /// A key that the stage writes besides its new keys, if any.
    stage_write: Option<&'a [u8]>,
    /// A key that the transaction of the stage reads, if any.
    stage_read: Option<&'a [u8]>,
}

const EMPTY: BeforeStage<'static> = BeforeStage {
    written: &[],
    deleted: &[],
    stage_write: None,
    stage_read: None,
};

/// The first bytes of the new keys of a stage. With six keys, the size of the
/// stage reaches the content limit before each key reaches the key limit.
const STAGE_FILLS: [u8; 6] = *b"bcdefg";

/// Writes six new keys of `len` bytes in one transaction, in a collection
/// that holds the keys of `before`. Each call uses its own database. The
/// transaction gets five seconds, so that a wait for a split ends early.
async fn write_new_keys(
    before: BeforeStage<'_>,
    len: usize,
) -> Result<Result<(), Error>, tokio::time::error::Elapsed> {
    let db = Database::builder("example", mem())
        .node_size_policy(low_create_limit_policy())
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    let coll = create_top(&db, b"three-keys").await;
    for key in before.written {
        coll.write(key, b"v").await.unwrap();
    }
    for key in before.deleted {
        coll.delete(key).await.unwrap();
    }
    let keys: Vec<Vec<u8>> = STAGE_FILLS.map(|fill| vec![fill; len]).into();
    let coll_ref = &coll;
    let keys_ref = &keys;
    tokio::time::timeout(
        Duration::from_secs(5),
        db.tx(|tx| async move {
            if let Some(key) = before.stage_read {
                tx.read(coll_ref, key).await?;
            }
            if let Some(key) = before.stage_write {
                tx.write(coll_ref, key, b"x")?;
            }
            for key in keys_ref {
                tx.write(coll_ref, key, b"x")?;
            }
            Ok(())
        }),
    )
    .await
}

/// Returns the largest key length for which the stage commits in a collection
/// that holds the keys of `before`. The size of the stage decides it, not the
/// key limit.
async fn largest_stage(before: BeforeStage<'_>) -> usize {
    let mut largest = 0;
    while matches!(write_new_keys(before, largest + 1).await, Ok(Ok(()))) {
        largest += 1;
    }
    assert!(largest > 0, "some stage must fit");
    let key_limit = largest_accepted_key(low_create_limit_policy(), b'b').await;
    assert!(
        largest < key_limit.len(),
        "the size of the stage must decide"
    );
    largest
}

// A split cannot separate new keys from the nearest entry below them. So a
// stage that fits only in an empty leaf fails at once next to that entry.
#[tokio::test(start_paused = true)]
async fn a_stage_that_cannot_fit_next_to_its_neighbor_fails_at_once() {
    let largest = largest_stage(EMPTY).await;
    let before = BeforeStage {
        written: &[b"a"],
        ..EMPTY
    };

    let result = write_new_keys(before, largest).await;
    assert!(
        matches!(result, Ok(Err(Error::InvalidInput(_)))),
        "the stage must fail at once, not {result:?}"
    );
}

// An empty leaf cannot split, so a stage that does not fit in it with the
// fields of its node fails at once.
#[tokio::test(start_paused = true)]
async fn a_stage_that_cannot_fit_in_an_empty_leaf_fails_at_once() {
    let largest = largest_stage(EMPTY).await;

    let result = write_new_keys(EMPTY, largest + 1).await;
    assert!(
        matches!(result, Ok(Err(Error::InvalidInput(_)))),
        "the stage must fail at once, not {result:?}"
    );
}

// The key of the entry is in the stage, but a leaf with one entry cannot split
// there either. So the stage fails at once.
#[tokio::test(start_paused = true)]
async fn a_stage_that_uses_the_only_entry_of_a_full_leaf_fails_at_once() {
    let largest = largest_stage(EMPTY).await;
    let above = [b'z'; 40];
    let written = BeforeStage {
        written: &[&above],
        ..EMPTY
    };
    let reads = BeforeStage {
        stage_read: Some(&above),
        ..written
    };
    let overwrites = BeforeStage {
        stage_write: Some(&above),
        ..written
    };

    for (name, before) in [("read", reads), ("overwrite", overwrites)] {
        let result = write_new_keys(before, largest).await;
        assert!(
            matches!(result, Ok(Err(Error::InvalidInput(_)))),
            "the stage with the {name} must fail at once, not {result:?}"
        );
    }
}

/// Checks that the largest stage that commits in an empty collection also
/// commits in a collection that holds only the tombstone of `key`. The
/// transaction of the stage also reads `stage_read`, if any.
async fn stage_next_to_the_tombstone_of(key: &[u8], stage_read: Option<&[u8]>) {
    let empty = BeforeStage {
        stage_read,
        ..EMPTY
    };
    let largest = largest_stage(empty).await;
    let written = BeforeStage {
        written: &[key],
        ..empty
    };
    let result = write_new_keys(written, largest).await;
    assert!(
        matches!(result, Ok(Err(Error::InvalidInput(_)))),
        "the stage must need the room of the entry, got {result:?}"
    );

    let deleted = BeforeStage {
        deleted: &[key],
        ..written
    };
    let result = write_new_keys(deleted, largest).await;
    assert!(matches!(result, Ok(Ok(()))), "got {result:?}");
}

// A leaf with only a tombstone cannot split, but the restructurer removes the
// tombstone, so the stage commits.
#[tokio::test(start_paused = true)]
async fn a_stage_above_a_lone_tombstone_commits() {
    stage_next_to_the_tombstone_of(b"a", None).await;
}

#[tokio::test(start_paused = true)]
async fn a_stage_below_a_lone_tombstone_commits() {
    stage_next_to_the_tombstone_of(&[b'z'; 40], None).await;
}

// The read of the deleted key keeps an entry for its lock in the leaf, so the
// stage must leave room for it. The removal of the tombstone changes what the
// transaction read, and the transaction still commits.
#[tokio::test(start_paused = true)]
async fn a_stage_that_reads_a_lone_tombstone_commits() {
    let key = [b'z'; 40];
    stage_next_to_the_tombstone_of(&key, Some(&key)).await;
}

// A split at an existing key of the stage separates the stage from the entries
// below it. So the stage commits as it does without these entries.
#[tokio::test(start_paused = true)]
async fn a_stage_that_starts_at_an_existing_key_commits() {
    assert!(b"aa".as_slice() < STAGE_FILLS.as_slice());
    let largest = largest_stage(BeforeStage {
        written: &[b"aa"],
        stage_write: Some(b"aa"),
        ..EMPTY
    })
    .await;
    // The leaf after the split also stores `aa` as its low key, so the stage
    // keeps a few bytes for it. The neighbor is much larger than these bytes,
    // so the stage does not fit next to it.
    let len = largest - 2;
    let neighbor = [0; 40];
    let before = BeforeStage {
        written: &[&neighbor, b"aa"],
        stage_write: Some(b"aa"),
        ..EMPTY
    };

    let result = write_new_keys(before, len).await;
    assert!(matches!(result, Ok(Ok(()))), "got {result:?}");
}

/// A policy whose largest keys fill a large part of a leaf, with values
/// outside the leaves.
async fn large_key_database() -> (Database, usize) {
    let policy = NodeSizePolicy::builder()
        .node_soft_max_bytes(384)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .unwrap();
    let largest = largest_accepted_key(policy, b'a').await.len();
    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    (db, largest)
}

/// Runs `op` with a bound, so that a wait for a split that cannot happen ends.
async fn bounded<T>(op: impl Future<Output = Result<T, Error>>) -> T {
    tokio::time::timeout(Duration::from_secs(5), op)
        .await
        .expect("the operation must not wait for a split")
        .unwrap()
}

// A split copies its key into the low key of the new node, and the leaf on its
// left keeps it as its high key. These bound keys stay within the budget of
// each key, so a create of a key between two leaves still commits.
#[tokio::test(start_paused = true)]
async fn a_create_between_large_keys_commits() {
    let (db, largest) = large_key_database().await;
    let coll = create_top(&db, b"large").await;
    let keys: Vec<Vec<u8>> = b"bdc".map(|fill| vec![fill; largest]).into();
    for key in &keys {
        bounded(coll.write(key, b"v")).await;
    }
    for key in &keys {
        assert_eq!(bounded(coll.read(key)).await.unwrap(), b"v");
    }
}

// A split keeps both of its nodes within the content limit, also when its key
// becomes the low key of the new node. So the leaf still has room for the
// locks of overwrites and deletes.
#[tokio::test(start_paused = true)]
async fn a_split_keeps_room_for_locks_next_to_large_keys() {
    let (db, largest) = large_key_database().await;
    let coll = create_top(&db, b"large").await;
    let [b, c, d] = b"bcd".map(|fill| vec![fill; largest]);
    for key in [b"a".as_slice(), &b, &d, &c] {
        bounded(coll.write(key, b"v")).await;
    }

    bounded(coll.write(&d, b"w")).await;
    assert_eq!(bounded(coll.read(&d)).await.unwrap(), b"w");
    bounded(coll.delete(&d)).await;
    assert!(bounded(coll.read(&d)).await.is_none());
}

// A split copies its key into the low key of the new node, so the new node can
// be larger than the source. A median split of a leaf with short keys on the
// left and long keys on the right must still keep the new leaf within the
// content limit, so that it keeps room for creates and locks.
#[tokio::test(start_paused = true)]
async fn a_split_keeps_the_new_leaf_within_the_content_limit() {
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(4096)
        .split_headroom_bytes(128)
        .node_soft_max_bytes(1 << 20)
        .leaf_max_entries(1000)
        .build()
        .unwrap();
    let longest = largest_accepted_key(policy, b'x').await.len();
    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    let coll = create_top(&db, b"large").await;
    let long = |fill: u8, last: u8| {
        let mut key = vec![fill; longest - 1];
        key.push(last);
        key
    };
    let write = async |key: &[u8]| {
        bounded(coll.write(key, b"v")).await;
        // Let the splits that the write asked for land.
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    // The long `z` keys become the high key of the leaf that holds the short
    // keys and the long `x` keys. Its median split is at the first `x` key.
    for key in [b"a".to_vec(), b"b".to_vec()]
        .into_iter()
        .chain(b"012".map(|last| long(b'z', last)))
        .chain(b"012".map(|last| long(b'x', last)))
        .chain([b"c".to_vec()])
    {
        write(&key).await;
    }

    write(&long(b'x', b'3')).await;
    bounded(coll.write(&long(b'x', b'1'), b"w")).await;
    assert_eq!(bounded(coll.read(&long(b'x', b'1'))).await.unwrap(), b"w");
}

#[tokio::test(start_paused = true)]
async fn delete() {
    let db = init_db(mem()).await;
    let key = b"key1";
    let val = b"value1";

    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();

    // Measure only the calls below, so that the setup does not count.
    let before = db.stats();
    coll.write(key, val).await.unwrap();
    coll.delete(key).await.unwrap();

    assert!(coll.read(key).await.unwrap().is_none());
    assert!(
        coll.stale(std::time::Duration::MAX)
            .read(key)
            .await
            .unwrap()
            .is_none()
    );

    // A stale read is a stale read-only transaction (ADR-098).
    let delta = db.stats() - before;
    assert_eq!(delta.transactions.completed, 4);
    assert_eq!(delta.transactions.writes, 2);
    assert!(delta.transactions.replays <= 1);
}

/// Regression: reading a found key and deleting that same key in one
/// transaction must commit. ADR-061 publishes the deletion as an authoritative
/// tombstone in the direct leaf CAS; before direct deletes were supported this
/// shape had to route cleanly through locked commit rather than reaching
/// a conditional-delete path without a lock.
#[tokio::test(start_paused = true)]
async fn read_then_delete_single_tx() {
    let db = init_db(mem()).await;
    let key = b"key1";
    let val = b"value1";

    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();
    coll.write(key, val).await.unwrap();

    // Read the existing value, then delete the same key, in one transaction.
    let coll = &coll;
    let prev = db
        .tx(|tx| async move {
            let v = tx.read(coll, key).await?.ok_or(Error::NotFound)?;
            tx.delete(coll, key)?;
            Ok(v)
        })
        .await
        .expect("a single read-then-delete transaction must commit");
    assert_eq!(prev, val);

    assert!(coll.read(key).await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn read_from_another() {
    let b = mem();
    let db1 = init_db(b.clone()).await;
    let db2 = init_db(b).await;

    let coll = b"rw-another";
    let key = b"key1";
    let val = b"value1";

    let db1coll = create_top(&db1, coll).await;
    db1coll.write(key, val).await.unwrap();

    let buf = open_top(&db2, coll).await.read(key).await.unwrap().unwrap();
    assert_eq!(buf, val);
}

#[tokio::test(start_paused = true)]
async fn read_deleted_from_another() {
    let b = mem();
    let db1 = init_db(b.clone()).await;
    let db2 = init_db(b).await;

    let coll = b"rw-delete-another";
    let key1 = b"key1";
    let key2 = b"key2";
    let val = b"value1";
    let newval = b"value1-modified";

    let db1coll = db1
        .root_collection()
        .create_collection_if_absent(coll)
        .await
        .unwrap();
    let db1coll = &db1coll;
    db1.tx(|tx| async move {
        tx.write(db1coll, key1, val)?;
        tx.write(db1coll, key2, val)
    })
    .await
    .unwrap();

    let db2coll = &open_top(&db2, coll).await;
    db2.tx(|tx| async move {
        tx.write(db2coll, key1, newval)?;
        tx.delete(db2coll, key2)
    })
    .await
    .unwrap();

    let (key1_read, key2_found) = db1
        .tx(|tx| async move {
            let k1 = tx.read(db1coll, key1).await?.ok_or(Error::NotFound)?;
            let found = tx.read(db1coll, key2).await?.is_some();
            Ok((k1, found))
        })
        .await
        .unwrap();

    assert_eq!(key1_read, newval);
    assert!(!key2_found);
}

#[tokio::test(start_paused = true)]
async fn rmw_single() {
    let db = init_db(mem()).await;
    let key = b"key";

    let coll = create_top(&db, b"rmw-c").await;
    let before = db.stats();
    rmw(&db, &coll, key, 30).await.unwrap();

    let delta = db.stats() - before;
    assert_eq!(delta.transactions.completed, 30);
    assert_eq!(delta.transactions.reads, 30);
    assert_eq!(delta.transactions.writes, 30);
    assert_eq!(delta.transactions.replays, 0);

    let val = coll.read(key).await.unwrap().unwrap();
    assert_eq!(read_int(&val), 30);
}

#[tokio::test(start_paused = true)]
async fn concurrent_rmw() {
    let b = mem();
    let db1 = init_db(b.clone()).await;
    let db2 = init_db(b).await;
    let coll_name = b"rmw-c";
    let key = b"key";

    let coll1 = create_top(&db1, coll_name).await;
    let coll2 = open_top(&db2, coll_name).await;
    let (r1, r2) = tokio::join!(rmw(&db1, &coll1, key, 30), rmw(&db2, &coll2, key, 30),);
    r1.unwrap();
    r2.unwrap();

    let val = coll2.read(key).await.unwrap().unwrap();
    assert_eq!(read_int(&val), 60);
}

// ADR-053: a single-key read-modify-write whose writer is superseded before it
// publishes replays its body, reevaluating against the winner under the same
// transaction. The caller sees one successful commit applied exactly once, and
// the key stays on direct commit — falling back to locking would publish a
// holder that pushes its next writer off direct commit for no reason.
#[tokio::test(start_paused = true)]
async fn a_superseded_read_modify_write_replays_without_locking() {
    let db = init_db(mem()).await;
    let coll = create_top(&db, b"replay-c").await;
    coll.write(b"key", &write_int(1)).await.unwrap();

    let before = db.stats();
    let attempts = AtomicUsize::new(0);
    db.tx(|tx| {
        let coll = coll.clone();
        let attempts = &attempts;
        async move {
            let n = read_int_from_tx(&tx, &coll, b"key").await?;
            // Supersede the read exactly once, after the body observed it.
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                coll.write(b"key", &write_int(100)).await?;
            }
            tx.write(&coll, b"key", &incremented_value(b"key", n, 1)?)
        }
    })
    .await
    .unwrap();

    assert_eq!(
        attempts.load(Ordering::SeqCst),
        2,
        "the superseded transaction replays its body once"
    );
    assert_eq!(
        read_int(&coll.read(b"key").await.unwrap().unwrap()),
        101,
        "the replay incremented the winner's value, not the stale one it read"
    );

    // The interposed overwrite and the replayed commit both land directly, and
    // neither the loss nor the replay ever acquires a lock.
    let delta = db.stats() - before;
    assert_eq!(delta.direct_commit.completed, 2);
    assert_eq!(delta.locker.calls, 0, "a replayed loss publishes no holder");
    assert_eq!(delta.transactions.replays, 1);
}

#[tokio::test(start_paused = true)]
async fn multiple_rmw_single() {
    let db = init_db(mem()).await;
    let key1 = b"key1";
    let key2 = b"key2";

    let coll = create_top(&db, b"multiple-rmw-c").await;
    let before = db.stats();
    multiple_rmw(&db, &coll, key1, key2, 30).await.unwrap();
    let delta = db.stats() - before;
    assert_eq!(delta.transactions.completed, 30);
    assert_eq!(delta.transactions.replays, 0);

    let val = coll.read(key1).await.unwrap().unwrap();
    assert_eq!(read_int(&val), 30);
}

#[tokio::test(start_paused = true)]
async fn concurrent_multiple_rmw() {
    let b = mem();
    let db1 = init_db(b.clone()).await;
    let db2 = init_db(b).await;
    let coll_name = b"rmw-c";
    let key1 = b"key1";
    let key2 = b"key2";

    let coll1 = create_top(&db1, coll_name).await;
    let coll2 = open_top(&db2, coll_name).await;
    let (r1, r2) = tokio::join!(
        multiple_rmw(&db1, &coll1, key1, key2, 30),
        multiple_rmw(&db2, &coll2, key1, key2, 30),
    );
    r1.unwrap();
    r2.unwrap();

    let val = coll2.read(key1).await.unwrap().unwrap();
    assert_eq!(read_int(&val), 60);
    let val = coll2.read(key2).await.unwrap().unwrap();
    assert_eq!(read_int(&val), 60);
}

// Reads many keys concurrently within a single transaction (the parallelism
// `read_multi` used to provide), now via `join_all` over `Transaction::read`.
#[tokio::test(start_paused = true)]
async fn concurrent_reads() {
    use futures::future::join_all;

    let db = init_db(mem()).await;
    let coll = &create_top(&db, b"demo-coll").await;

    let keys: Vec<Vec<u8>> = (0..15).map(|i| format!("key{i}").into_bytes()).collect();
    let keys = &keys;

    // Initialize the values.
    db.tx(|tx| async move {
        for k in keys {
            tx.write(coll, k, &write_int(0))?;
        }
        Ok(())
    })
    .await
    .unwrap();

    // Read all (in parallel) and increment.
    let before = db.stats();
    for _ in 0..30 {
        db.tx(|tx| async move {
            let vals = join_all(keys.iter().map(|k| tx.read(coll, k))).await;
            for (k, r) in keys.iter().zip(vals) {
                let value = r?.ok_or(Error::NotFound)?;
                let cur = try_read_int(&value).ok_or_else(|| {
                    Error::internal(format!("key {k:?} has invalid integer value {value:?}"))
                })?;
                tx.write(coll, k, &incremented_value(k, cur, 1)?)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    }

    let delta = db.stats() - before;
    assert_eq!(delta.transactions.completed, 30);
    assert_eq!(delta.transactions.replays, 0);

    for k in keys {
        let b = coll.read(k).await.unwrap().unwrap();
        assert_eq!(read_int(&b), 30);
    }
}

#[tokio::test(start_paused = true)]
async fn stale_read() {
    use std::time::Duration;

    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();
    let key = b"key";

    let staleness = Duration::from_millis(300);
    let sleep_time = Duration::from_millis(100);
    let max_behind = (staleness.as_millis() / sleep_time.as_millis()) as i64 + 1;

    let coll = &coll;
    let before = db.stats();
    for i in 0..30i64 {
        // Increment the value. The read avoids making this a blind write.
        db.tx(|tx| async move {
            let _ = read_int_from_tx(&tx, coll, key).await?;
            tx.write(coll, key, &write_int(i))
        })
        .await
        .unwrap();

        let val = coll.stale(staleness).read(key).await.unwrap().unwrap();
        let read_num = read_int(&val);
        assert!(read_num <= i, "weak read {read_num} should be <= {i}");
        if i >= max_behind {
            assert!(read_num >= i - max_behind);
        }

        tokio::time::sleep(sleep_time).await;
    }

    // Each stale read is a stale read-only transaction (ADR-098).
    let delta = db.stats() - before;
    assert_eq!(delta.transactions.completed, 60);
    assert_eq!(delta.transactions.replays, 0);
}
#[tokio::test(start_paused = true)]
async fn builder_custom_options() {
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let db = Database::builder("example", mem())
        .cache_size(8 * 1024 * 1024)
        .parallelism(Parallelism {
            transaction_leaf: NonZeroUsize::new(2).unwrap(),
            ..Parallelism::default()
        })
        .retry_timing(RetryTiming {
            contention: RetrySchedule {
                initial_interval: Duration::from_millis(1),
                max_interval: Duration::from_millis(10),
            },
            wait: RetrySchedule {
                initial_interval: Duration::from_millis(10),
                max_interval: Duration::from_millis(100),
            },
            holder_poll: RetrySchedule {
                initial_interval: Duration::from_millis(10),
                max_interval: Duration::from_millis(100),
            },
        })
        .protocol_timing(ProtocolTiming::new(
            Duration::from_secs(1),
            Duration::from_secs(2),
        ))
        .open()
        .await
        .unwrap();

    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();
    coll.write(b"key1", b"value1").await.unwrap();
    let buf = coll.read(b"key1").await.unwrap().unwrap();
    assert_eq!(buf, b"value1");
}

/// Runs a locked commit that reads the absent key `k` of `a` and then creates
/// it. A write to `b` keeps the transaction off direct commit. With
/// `create_other`, the first pass creates the key `x` of `a` in another
/// transaction after the read. Returns the number of passes and the replays.
async fn create_if_absent_on_locked_path(create_other: bool) -> (usize, u64) {
    let db = init_db(mem()).await;
    let a = create_top(&db, b"a").await;
    let b = create_top(&db, b"b").await;
    a.write(b"other", b"v").await.unwrap();

    let before = db.stats();
    let passes = AtomicUsize::new(0);
    let (a_ref, b_ref, passes_ref) = (&a, &b, &passes);
    db.tx(|tx| async move {
        if tx.read(a_ref, b"k").await?.is_some() {
            return Err(Error::internal("the key exists before the create"));
        }
        if passes_ref.fetch_add(1, Ordering::SeqCst) == 0 && create_other {
            a_ref.write(b"x", b"v").await?;
        }
        tx.write(a_ref, b"k", b"v")?;
        tx.write(b_ref, b"j", b"v")
    })
    .await
    .unwrap();
    let delta = db.stats() - before;
    assert!(delta.locker.calls >= 1, "the commit takes the locked path");
    assert_eq!(a.read(b"k").await.unwrap().unwrap(), b"v");
    (passes.load(Ordering::SeqCst), delta.transactions.replays)
}

// The membership lock that the create takes advances the membership
// generation of the leaf. Validation does not count that advance against the
// absent read, so the body runs once.
#[tokio::test(start_paused = true)]
async fn locked_create_if_absent_commits_in_one_pass() {
    let (passes, replays) = create_if_absent_on_locked_path(false).await;
    assert_eq!(passes, 1);
    assert_eq!(replays, 0);
}

// A create of another key of the leaf between the absent read and the lock
// changes the membership generation before the lock, so the read is invalid.
#[tokio::test(start_paused = true)]
async fn membership_change_before_the_lock_invalidates_an_absent_read() {
    let (passes, replays) = create_if_absent_on_locked_path(true).await;
    assert_eq!(passes, 2);
    assert_eq!(replays, 1);
}

// An index with two long separators and long bound keys is over a small soft
// cap. Its split must not repeat without end, which grows the tree height until
// the descent overflows the stack.
#[tokio::test(start_paused = true)]
async fn index_splits_stop_next_to_long_keys() {
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(4096)
        .split_headroom_bytes(128)
        .node_soft_max_bytes(256)
        .build()
        .unwrap();
    let longest = largest_accepted_key(policy, b'x').await.len();
    // One separator of a long key puts every index over the soft cap.
    assert!(longest > policy.node_soft_max_bytes());
    let db = Database::builder("example", mem())
        .node_size_policy(policy)
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    let coll = create_top(&db, b"large").await;
    let long = |fill: u8, last: u8| {
        let mut key = vec![fill; longest - 1];
        key.push(last);
        key
    };
    let stages: [Vec<Vec<u8>>; 3] = [
        vec![b"a".to_vec(), b"b".to_vec()],
        b"012".map(|last| long(b'z', last)).into(),
        b"012".map(|last| long(b'x', last)).into(),
    ];
    for keys in &stages {
        let (coll, keys) = (&coll, keys);
        bounded(db.tx(|tx| async move {
            for key in keys {
                tx.write(coll, key, b"v")?;
            }
            Ok(())
        }))
        .await;
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    let splits = db.stats().topology.splits.completed;
    assert!(splits > 0, "the stages must split nodes");
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(
        db.stats().topology.splits.completed,
        splits,
        "the splits must stop"
    );
}

/// Creates a collection with one leaf of long keys that is almost full, and
/// returns it with its database.
async fn almost_full_leaf(backend: &Arc<dyn Backend>) -> (Database, Collection) {
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(4096)
        .split_headroom_bytes(128)
        .node_soft_max_bytes(1 << 20)
        .leaf_max_entries(1000)
        .build()
        .unwrap();
    let db = Database::builder("example", backend.clone())
        .node_size_policy(policy)
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    let full = create_top(&db, b"full").await;
    for i in 0..24 {
        full.write(&hundred_byte_key(b'k', i), b"v").await.unwrap();
    }
    (db, full)
}

fn hundred_byte_key(fill: u8, last: u8) -> Vec<u8> {
    let mut key = vec![fill; 99];
    key.push(last);
    key
}

/// Writes keys that fit only after a split of the leaf of
/// [`almost_full_leaf`].
fn overfill(tx: &Transaction, full: &Collection) -> Result<(), Error> {
    (0..12).try_for_each(|i| tx.write(full, &hundred_byte_key(b'n', i), b"w"))
}

// ADR-135: a replay keeps the locks of its transaction. The split of a leaf
// waits for them, so the transaction must not hold them while it waits for the
// split.
#[tokio::test(start_paused = true)]
async fn a_replay_can_split_a_leaf_that_its_transaction_locked() {
    let backend = mem();
    let (db, full) = almost_full_leaf(&backend).await;
    let flag = create_top(&db, b"flag").await;
    flag.write(b"r", b"0").await.unwrap();
    let other = Database::open("example", backend).await.unwrap();
    let other_flag = other.open_collection("flag").await.unwrap();

    let runs = AtomicUsize::new(0);
    bounded(db.tx(|tx| {
        let first = runs.fetch_add(1, Ordering::SeqCst) == 0;
        let (full, flag, other_flag) = (full.clone(), flag.clone(), other_flag.clone());
        async move {
            tx.read(&flag, b"r").await?;
            if first {
                // Makes the validation of this run fail, after its locks.
                other_flag.write(b"r", b"1").await?;
                return tx.write(&full, &hundred_byte_key(b'k', 0), b"w");
            }
            overfill(&tx, &full)
        }
    }))
    .await;

    assert!(runs.load(Ordering::SeqCst) > 1, "the body did not replay");
    let last = bounded(full.read(&hundred_byte_key(b'n', 11))).await;
    assert_eq!(last.unwrap(), b"w");
}

// ADR-135: a transaction with collection changes holds a directory lock, so a
// full leaf renews its identity, and its body replays.
#[tokio::test(start_paused = true)]
async fn a_transaction_that_creates_a_collection_can_split_a_leaf() {
    let backend = mem();
    let (db, full) = almost_full_leaf(&backend).await;

    let runs = AtomicUsize::new(0);
    bounded(db.tx(|tx| {
        runs.fetch_add(1, Ordering::SeqCst);
        let (root, full) = (db.root_collection(), full.clone());
        async move {
            tx.create_collection(&root, b"new").await?;
            overfill(&tx, &full)
        }
    }))
    .await;

    assert!(runs.load(Ordering::SeqCst) > 1, "the body did not replay");
    assert!(db.collection_exists("new").await.unwrap());
    let last = bounded(full.read(&hundred_byte_key(b'n', 11))).await;
    assert_eq!(last.unwrap(), b"w");
}
