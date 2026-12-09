//! Transactional scans and collection/key listing integration behavior.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture};
use glassdb::{Backend, CollectionPath, Database, Error, InlinePolicy, KeyScan};
use glassdb_storage::Node;
use tokio::sync::{Barrier, oneshot};

pub mod integration_support;

use integration_support::{
    ParentWriteControl, PauseControl, WriteBackHold, create_top, init_db, list_collections_of, mem,
    open_top,
};

#[tokio::test(start_paused = true)]
async fn list_keys() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();

    let empty = coll.scan_keys(KeyScan::all()).await.unwrap();
    assert!(empty.is_empty());

    let keys: Vec<Vec<u8>> = (0u32..100).map(|i| i.to_be_bytes().to_vec()).collect();
    let test_val = b"val";
    let coll_ref = &coll;
    let keys_ref = &keys;
    db.tx(|tx| async move {
        for k in keys_ref {
            tx.write(coll_ref, k, test_val)?;
        }
        Ok(())
    })
    .await
    .unwrap();

    let before_list = db.stats();
    let got = coll.scan_keys(KeyScan::all()).await.unwrap().into_keys();
    assert_eq!(got, keys);

    // Listing descends the B-link tree and scans its leaves via reads (ADR-031),
    // never a directory `list` of an object prefix.
    let stats = db.stats() - before_list;
    assert_eq!(stats.backend.lists, 0);
}

#[tokio::test]
async fn transactional_key_scan_supports_ranges_prefixes_and_paging() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"key-scan")
        .await
        .unwrap();
    for key in [
        b"a".as_slice(),
        b"aa",
        b"ab",
        b"b",
        b"\xfe\xff",
        b"\xff",
        b"\xff\x00",
        b"\xff\xff",
    ] {
        coll.write(key, b"v").await.unwrap();
    }

    let range = coll
        .scan_keys(glassdb::KeyScan::range(b"a", b"b"))
        .await
        .unwrap();
    assert_eq!(
        range.keys(),
        &[b"a".to_vec(), b"aa".to_vec(), b"ab".to_vec()]
    );

    let prefix = coll
        .scan_keys(glassdb::KeyScan::prefix(b"\xff"))
        .await
        .unwrap();
    assert_eq!(
        prefix.keys(),
        &[b"\xff".to_vec(), b"\xff\x00".to_vec(), b"\xff\xff".to_vec()]
    );

    let first = coll
        .scan_keys(glassdb::KeyScan::all().limit(3))
        .await
        .unwrap();
    assert_eq!(first.len(), 3);
    let second = coll
        .scan_keys(
            glassdb::KeyScan::all()
                .after(first.next_after().unwrap())
                .limit(3),
        )
        .await
        .unwrap();
    assert_eq!(
        second.keys(),
        &[b"b".to_vec(), b"\xfe\xff".to_vec(), b"\xff".to_vec()]
    );
    assert!(first.keys().iter().all(|key| !second.keys().contains(key)));
}

#[tokio::test]
async fn key_scan_bounds_carry_past_max_bytes_and_clamp_after_to_the_start() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"key-scan-bounds")
        .await
        .unwrap();
    let keys: [&[u8]; 8] = [
        b"ab\xfe",
        b"ab\xfe\x01",
        b"ab\xff",
        b"ab\xff\x00",
        b"ac",
        b"\xff\xfe",
        b"\xff\xff",
        b"\xff\xff\x00",
    ];
    for key in keys {
        coll.write(key, b"v").await.unwrap();
    }
    let scan = async |scan: KeyScan<'_>| coll.scan_keys(scan).await.unwrap().into_keys();
    let owned = |keys: &[&[u8]]| keys.iter().map(|k| k.to_vec()).collect::<Vec<_>>();

    assert_eq!(
        scan(KeyScan::prefix(b"ab\xfe")).await,
        owned(&[b"ab\xfe", b"ab\xfe\x01"])
    );
    // A trailing 0xff byte cannot be incremented, so the end carries to "ac".
    assert_eq!(
        scan(KeyScan::prefix(b"ab\xff")).await,
        owned(&[b"ab\xff", b"ab\xff\x00"])
    );
    // An all-0xff prefix has no finite end.
    assert_eq!(
        scan(KeyScan::prefix(b"\xff\xff")).await,
        owned(&[b"\xff\xff", b"\xff\xff\x00"])
    );
    assert_eq!(scan(KeyScan::prefix(b"")).await, owned(&keys));

    // An `after` key below the inclusive start does not exclude the start.
    assert_eq!(
        scan(KeyScan::range(b"ab\xfe\x01", b"ac").after(b"ab")).await,
        owned(&[b"ab\xfe\x01", b"ab\xff", b"ab\xff\x00"])
    );
    assert_eq!(
        scan(KeyScan::range(b"ab\xff", b"ac").after(b"ab\xff")).await,
        owned(&[b"ab\xff\x00"])
    );
    assert_eq!(
        scan(KeyScan::range(b"ab\xfe", b"ac").after(b"ab\xfe\x01")).await,
        owned(&[b"ab\xff", b"ab\xff\x00"])
    );
}

#[tokio::test]
async fn transactional_key_scan_reflects_staged_membership() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"scan-own-writes")
        .await
        .unwrap();
    coll.write(b"a", b"old").await.unwrap();
    coll.write(b"c", b"old").await.unwrap();

    let coll = &coll;
    let scan = glassdb::KeyScan::range(b"a", b"z");
    db.tx(|tx| async move {
        tx.write(coll, b"a", b"new")?;
        tx.write(coll, b"b", b"new")?;
        tx.delete(coll, b"c")?;
        let first = tx.scan_keys(coll, scan).await?;
        glassdb::ensure_tx!(
            first.keys() == [b"a".to_vec(), b"b".to_vec()],
            Error::internal(format!("first staged key scan returned {:?}", first.keys()))
        );

        tx.write(coll, b"d", b"new")?;
        let second = tx.scan_keys(coll, scan).await?;
        glassdb::ensure_tx!(
            second.keys() == [b"a".to_vec(), b"b".to_vec(), b"d".to_vec()],
            Error::internal(format!(
                "second staged key scan returned {:?}",
                second.keys()
            ))
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scan_then_create_prevents_phantom_write_skew() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"scan-write-skew")
        .await
        .unwrap();
    let first_scans = Arc::new(Barrier::new(2));

    let run = |key: &'static [u8]| {
        let db = db.clone();
        let coll = coll.clone();
        let first_scans = first_scans.clone();
        tokio::spawn(async move {
            let first_attempt = Arc::new(AtomicBool::new(true));
            db.tx(move |tx| {
                let coll = coll.clone();
                let first_scans = first_scans.clone();
                let first_attempt = first_attempt.clone();
                async move {
                    let page = tx.scan_keys(&coll, glassdb::KeyScan::all()).await?;
                    if first_attempt.swap(false, Ordering::SeqCst) {
                        first_scans.wait().await;
                    }
                    if page.is_empty() {
                        tx.write(&coll, key, b"created")?;
                    }
                    Ok(())
                }
            })
            .await
        })
    };

    let left = run(b"left");
    let right = run(b"right");
    left.await.unwrap().unwrap();
    right.await.unwrap().unwrap();

    let keys = coll
        .scan_keys(glassdb::KeyScan::all())
        .await
        .unwrap()
        .into_keys();
    assert_eq!(keys.len(), 1, "only one create-if-empty may commit");
    assert!(db.stats().transactions.replays >= 1);
}

#[tokio::test]
async fn key_scan_validates_ranges_and_collection_existence() {
    let db = init_db(mem()).await;
    assert!(matches!(
        db.open_collection(&CollectionPath::new(b"missing-scan").unwrap())
            .await,
        Err(glassdb::Error::NotFound)
    ));

    let coll = db
        .root_collection()
        .create_collection_if_absent(b"scan-validation")
        .await
        .unwrap();
    assert!(matches!(
        coll.scan_keys(glassdb::KeyScan::range(b"z", b"a")).await,
        Err(glassdb::Error::InvalidInput(_))
    ));
    assert!(
        coll.scan_keys(glassdb::KeyScan::all().limit(0))
            .await
            .unwrap()
            .is_empty()
    );
}

// ADR-031 phantom prevention, end-to-end: a listing that observes a set of keys
// commits against a validated snapshot, so a key created *after* the scan is
// never included, and a listing whose snapshot a concurrent commit invalidated
// is transparently replayed to a fresh, consistent view. The listing is a read-only
// serializable transaction, so its result is always sorted and internally
// consistent.
#[tokio::test]
async fn keys_listing_is_phantom_safe() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"phantom")
        .await
        .unwrap();

    // Seed a stable set of keys.
    let seed: Vec<Vec<u8>> = (0u32..20).map(|i| i.to_be_bytes().to_vec()).collect();
    for k in &seed {
        coll.write(k, b"v").await.unwrap();
    }

    // A listing sees exactly the seeded keys, sorted, with no duplicates.
    let listed = coll.scan_keys(KeyScan::all()).await.unwrap().into_keys();
    let mut sorted = listed.clone();
    sorted.sort();
    assert_eq!(listed, sorted, "listing is sorted");
    assert_eq!(listed, seed, "listing observes exactly the committed keys");

    // Create a new key, then list again: the fresh listing includes it (its own
    // consistent snapshot), demonstrating the scan re-resolves membership rather
    // than caching a stale set.
    let extra = 999u32.to_be_bytes().to_vec();
    coll.write(&extra, b"v").await.unwrap();
    let listed2 = coll.scan_keys(KeyScan::all()).await.unwrap().into_keys();
    assert!(
        listed2.contains(&extra),
        "new key visible to a later listing"
    );
    assert_eq!(listed2.len(), seed.len() + 1);
    let mut sorted2 = listed2.clone();
    sorted2.sort();
    assert_eq!(listed2, sorted2, "listing stays sorted");
}

// ADR-031 per-leaf membership: a key is "live" only when a committed writer
// holds it. A transaction that installed a create lock in the leaf but then
// aborted leaves a dead holder and no committed writer, so the key must be
// invisible to a listing — an aborted create never becomes a phantom member.
#[tokio::test]
async fn listing_hides_keys_from_aborted_transactions() {
    let (backend, pause) = PauseControl::wrap(mem());
    let db = Database::builder("example", backend.clone())
        .inline_policy(InlinePolicy::none())
        .open()
        .await
        .unwrap();
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"aborted-vis")
        .await
        .unwrap();

    // Two committed keys the listing must always see.
    coll.write(b"real-a", b"v").await.unwrap();
    coll.write(b"real-b", b"v").await.unwrap();

    // With inline publication disabled, a transaction creates two brand-new
    // keys and reaches the commit-log write (so its create locks are already
    // installed in the leaf), then is cancelled mid-commit. The transaction
    // cancellation guard asynchronously marks it aborted: the ghost keys were
    // "added" by a transaction that never committed.
    let arrived = pause.arm("/_t/");
    let stalled = tokio::spawn({
        let db = db.clone();
        let coll = coll.clone();
        async move {
            let coll_ref = &coll;
            db.tx(|tx| async move {
                tx.write(coll_ref, b"ghost-a", b"v")?;
                tx.write(coll_ref, b"ghost-b", b"v")
            })
            .await
        }
    });
    arrived.await.unwrap();
    stalled.abort();
    let _ = stalled.await;

    // The listing observes exactly the committed keys, never the ghosts left
    // behind by the aborted transaction.
    let listed = coll.scan_keys(KeyScan::all()).await.unwrap().into_keys();
    assert_eq!(
        listed,
        vec![b"real-a".to_vec(), b"real-b".to_vec()],
        "only committed keys are listed"
    );
    assert!(
        !listed.contains(&b"ghost-a".to_vec()) && !listed.contains(&b"ghost-b".to_vec()),
        "keys from an aborted transaction are invisible"
    );
}

#[tokio::test(start_paused = true)]
async fn list_collections() {
    let db = init_db(mem()).await;
    let coll = db
        .root_collection()
        .create_collection_if_absent(b"demo-coll")
        .await
        .unwrap();

    let colls: Vec<Vec<u8>> = (0u32..50).map(|i| i.to_be_bytes().to_vec()).collect();
    for c in &colls {
        coll.create_collection(c).await.unwrap();
    }

    let got: Vec<Vec<u8>> = coll
        .iter_collections()
        .await
        .unwrap()
        .map(|entry| entry.name)
        .collect();

    assert_eq!(got.len(), colls.len());
    let got_set: std::collections::HashSet<Vec<u8>> = got.iter().cloned().collect();
    for c in &colls {
        assert!(got_set.contains(c), "missing collection {c:?}");
    }
    let mut sorted = got.clone();
    sorted.sort();
    assert_eq!(got, sorted);
}

// The subcollection directory lives in the parent root (ADR-031), so listing is
// driven by that directory, not a backend prefix scan. A collection with no
// children lists nothing, and create-if-absent returns the existing binding.
#[tokio::test(start_paused = true)]
async fn subcollection_listing_is_root_driven_and_create_if_absent_is_idempotent() {
    let db = init_db(mem()).await;
    let parent = db
        .root_collection()
        .create_collection_if_absent(b"parent")
        .await
        .unwrap();

    // A freshly created collection has no subcollections.
    assert!(list_collections_of(&parent).await.is_empty());

    // Repeating create-if-absent returns the same collection ID and registers it
    // exactly once.
    let first = parent.create_collection_if_absent(b"child").await.unwrap();
    let second = parent.create_collection_if_absent(b"child").await.unwrap();
    first.write(b"k", b"v").await.unwrap();
    assert_eq!(second.read(b"k").await.unwrap().unwrap(), b"v");
    assert_eq!(list_collections_of(&parent).await, vec![b"child".to_vec()]);
}

// Concurrent registrations serialize their backend CASes on the parent-root
// path and converge without introducing structural holders.
#[tokio::test(start_paused = true)]
async fn concurrent_subcollection_registration_is_serialized_and_converges() {
    let writes = ParentWriteControl::new();
    let db = init_db(writes.backend()).await;
    let parent = create_top(&db, b"parent").await;
    writes.arm();

    let left_parent = parent.clone();
    let right_parent = parent.clone();
    let left_create = tokio::spawn(async move { left_parent.create_collection(b"left").await });
    let right_create = tokio::spawn(async move { right_parent.create_collection(b"right").await });

    writes.wait_until_entered().await;
    // The paused clock advances only when no task can run, so the other
    // registration has gone as far as it can while the first CAS is held.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        writes.writes(),
        1,
        "only one same-path backend CAS may be active"
    );
    writes.release();
    left_create.await.unwrap().unwrap();
    right_create.await.unwrap().unwrap();

    assert!(writes.writes() >= 2);
    assert_eq!(
        list_collections_of(&parent).await,
        vec![b"left".to_vec(), b"right".to_vec()]
    );
    // No public view shows structural holders, so the test reads the stored
    // root of the parent.
    let parent_record = writes.recorded_path();
    let parent_root = format!(
        "{}_r",
        parent_record
            .strip_suffix("_i")
            .expect("collection record path ends in _i")
    );
    let stored = writes.inner().read(&parent_root).await.unwrap();
    let root = Node::decode(&stored.contents).unwrap();
    assert!(
        root.locks().structural_gate().holders().is_empty(),
        "registration must not introduce a structural holder"
    );
}

// Subcollection listing is scoped to the direct parent: a grandchild shows up
// only in its own parent's directory, never in the grandparent's.
#[tokio::test(start_paused = true)]
async fn subcollection_listing_is_scoped_to_direct_parent() {
    let db = init_db(mem()).await;
    let parent = db
        .root_collection()
        .create_collection_if_absent(b"parent")
        .await
        .unwrap();
    let child = parent.create_collection(b"child").await.unwrap();
    child.create_collection(b"grandchild").await.unwrap();

    assert_eq!(list_collections_of(&parent).await, vec![b"child".to_vec()]);
    assert_eq!(
        list_collections_of(&child).await,
        vec![b"grandchild".to_vec()]
    );
}

// Listing a collection that was never created has no root to own the directory,
// so it surfaces as not found rather than an empty listing.
#[tokio::test(start_paused = true)]
async fn listing_a_missing_collection_is_not_found() {
    let db = init_db(mem()).await;
    assert!(matches!(
        db.open_collection(&CollectionPath::new(b"missing").unwrap())
            .await,
        Err(Error::NotFound)
    ));
}

// A transaction can commit a delete, and then a create in the same leaf can
// end the membership lock of the delete before the delete is written back.
// The leaf then keeps the deleted key with its earlier value, so a scan must
// not decide its keys from the leaf alone.
#[tokio::test(start_paused = true)]
async fn a_scan_omits_a_committed_delete_whose_write_back_is_held() {
    let hold = WriteBackHold::wrap(mem());
    let deleter = init_db(hold.backend()).await;
    let collection = create_top(&deleter, b"held-delete").await;
    collection.write(b"deleted", b"v").await.unwrap();

    commit_with_held_write_back(&hold, &deleter, &collection, &[b"deleted"], &[]).await;

    let creator = init_db(hold.backend()).await;
    open_top(&creator, b"held-delete")
        .await
        .write(b"created", b"v")
        .await
        .unwrap();

    let scanner = init_db(hold.backend()).await;
    let scan = open_top(&scanner, b"held-delete")
        .await
        .scan_keys(glassdb::KeyScan::all())
        .await
        .unwrap();
    assert_eq!(scan.keys(), [b"created".to_vec()]);
}

// Starts a transaction that deletes `deletes` and writes `writes`, and holds
// its write-back. A scan in the body keeps the commit from being a direct
// commit, so the writes lock their keys, and the creates and deletes also lock
// the membership.
async fn commit_with_held_write_back(
    hold: &WriteBackHold,
    db: &Database,
    collection: &glassdb::Collection,
    deletes: &'static [&'static [u8]],
    writes: &'static [&'static [u8]],
) {
    let held = hold.hold_next_write_back();
    tokio::spawn({
        let db = db.clone();
        let collection = collection.clone();
        async move {
            db.tx(|tx| {
                let collection = collection.clone();
                async move {
                    tx.scan_keys(&collection, glassdb::KeyScan::all()).await?;
                    for key in deletes {
                        tx.delete(&collection, key)?;
                    }
                    for key in writes {
                        tx.write(&collection, key, b"v")?;
                    }
                    Ok(())
                }
            })
            .await
        }
    });
    held.await.unwrap();
}

async fn scan_from_new_instance(hold: &WriteBackHold, name: &[u8]) -> Vec<Vec<u8>> {
    let scanner = init_db(hold.backend()).await;
    open_top(&scanner, name)
        .await
        .scan_keys(glassdb::KeyScan::all())
        .await
        .unwrap()
        .into_keys()
}

// The creation of a key by a committed transaction and a later create that
// ends the membership lock of the first, in a transaction that locks.
#[tokio::test(start_paused = true)]
async fn a_scan_sees_a_committed_create_whose_write_back_is_held() {
    let hold = WriteBackHold::wrap(mem());
    let first = init_db(hold.backend()).await;
    let collection = create_top(&first, b"held-create").await;
    commit_with_held_write_back(&hold, &first, &collection, &[], &[b"first"]).await;

    let second = init_db(hold.backend()).await;
    let collection = open_top(&second, b"held-create").await;
    second
        .tx(|tx| {
            let collection = collection.clone();
            async move {
                tx.scan_keys(&collection, glassdb::KeyScan::all()).await?;
                tx.write(&collection, b"second", b"v")
            }
        })
        .await
        .unwrap();

    let scanner = init_db(hold.backend()).await;
    let scan = open_top(&scanner, b"held-create")
        .await
        .scan_keys(glassdb::KeyScan::all())
        .await
        .unwrap();
    assert_eq!(scan.keys(), [b"first".to_vec(), b"second".to_vec()]);
}

// The same, with a create that commits directly.
#[tokio::test(start_paused = true)]
async fn a_scan_sees_a_committed_create_after_a_direct_create_ends_its_membership() {
    let hold = WriteBackHold::wrap(mem());
    let first = init_db(hold.backend()).await;
    let collection = create_top(&first, b"held-create-direct").await;
    commit_with_held_write_back(&hold, &first, &collection, &[], &[b"first"]).await;

    let second = init_db(hold.backend()).await;
    open_top(&second, b"held-create-direct")
        .await
        .write(b"second", b"v")
        .await
        .unwrap();

    let scanner = init_db(hold.backend()).await;
    let scan = open_top(&scanner, b"held-create-direct")
        .await
        .scan_keys(glassdb::KeyScan::all())
        .await
        .unwrap();
    assert_eq!(scan.keys(), [b"first".to_vec(), b"second".to_vec()]);
}

// The delete of a key by a committed transaction and a later create that ends
// the membership lock of the delete, in a transaction that locks.
#[tokio::test(start_paused = true)]
async fn a_scan_omits_a_committed_delete_after_a_locking_create_ends_its_membership() {
    let hold = WriteBackHold::wrap(mem());
    let deleter = init_db(hold.backend()).await;
    let collection = create_top(&deleter, b"held-delete-locking").await;
    collection.write(b"deleted", b"v").await.unwrap();
    commit_with_held_write_back(&hold, &deleter, &collection, &[b"deleted"], &[]).await;

    let creator = init_db(hold.backend()).await;
    let collection = open_top(&creator, b"held-delete-locking").await;
    creator
        .tx(|tx| {
            let collection = collection.clone();
            async move {
                tx.scan_keys(&collection, glassdb::KeyScan::all()).await?;
                tx.write(&collection, b"created", b"v")
            }
        })
        .await
        .unwrap();

    let scanner = init_db(hold.backend()).await;
    let scan = open_top(&scanner, b"held-delete-locking")
        .await
        .scan_keys(glassdb::KeyScan::all())
        .await
        .unwrap();
    assert_eq!(scan.keys(), [b"created".to_vec()]);
}

// ADR-077: an overwrite cannot change the key membership, so a scan does not
// read the transaction record of its holder, also before its write-back.
#[tokio::test(start_paused = true)]
async fn a_scan_reads_no_record_of_a_committed_overwrite() {
    let hold = WriteBackHold::wrap(mem());
    let writer = init_db(hold.backend()).await;
    let collection = create_top(&writer, b"held-overwrite").await;
    collection.write(b"kept", b"v").await.unwrap();
    commit_with_held_write_back(&hold, &writer, &collection, &[], &[b"kept"]).await;

    let scanner = init_db(hold.backend()).await;
    let collection = open_top(&scanner, b"held-overwrite").await;
    let before = hold.record_reads();
    let scan = collection.scan_keys(glassdb::KeyScan::all()).await.unwrap();

    assert_eq!(scan.keys(), [b"kept".to_vec()]);
    assert_eq!(hold.record_reads() - before, 0);
}

// One committed holder deletes some keys, creates others, and overwrites one,
// and a create of another instance ends its membership lock. Each key keeps
// the effect of the holder.
#[tokio::test(start_paused = true)]
async fn a_scan_sees_each_key_of_a_holder_whose_membership_lock_ended() {
    let hold = WriteBackHold::wrap(mem());
    let first = init_db(hold.backend()).await;
    let collection = create_top(&first, b"held-many").await;
    for key in [b"deleted-1".as_slice(), b"deleted-2", b"kept"] {
        collection.write(key, b"v").await.unwrap();
    }
    commit_with_held_write_back(
        &hold,
        &first,
        &collection,
        &[b"deleted-1", b"deleted-2"],
        &[b"created-1", b"created-2", b"kept"],
    )
    .await;

    let second = init_db(hold.backend()).await;
    open_top(&second, b"held-many")
        .await
        .write(b"second", b"v")
        .await
        .unwrap();

    assert_eq!(
        scan_from_new_instance(&hold, b"held-many").await,
        [
            b"created-1".to_vec(),
            b"created-2".to_vec(),
            b"kept".to_vec(),
            b"second".to_vec()
        ]
    );
}

// A split gates the leaf and help-forwards each holder before it removes the
// membership lock of a committed holder (ADR-044).
#[tokio::test(start_paused = true)]
async fn a_scan_omits_a_committed_delete_after_a_split_ends_its_membership() {
    let hold = WriteBackHold::wrap(mem());
    let deleter = init_db(hold.backend()).await;
    let collection = create_top(&deleter, b"held-split").await;
    for key in [b"a".as_slice(), b"b", b"c", b"deleted"] {
        collection.write(key, b"v").await.unwrap();
    }
    commit_with_held_write_back(&hold, &deleter, &collection, &[b"deleted"], &[]).await;

    let splitter = glassdb::Database::builder("example", hold.backend())
        .node_size_policy(
            glassdb::NodeSizePolicy::builder()
                .leaf_max_entries(2)
                .build()
                .unwrap(),
        )
        .open()
        .await
        .unwrap();
    let collection = open_top(&splitter, b"held-split").await;
    collection.write(b"a", b"w").await.unwrap();
    for _ in 0..100 {
        if splitter.stats().topology.splits.completed > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(splitter.stats().topology.splits.completed > 0);

    assert_eq!(
        scan_from_new_instance(&hold, b"held-split").await,
        [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
    );
}

/// Parks the next write of a transaction record until the test releases it.
struct RecordWriteGate {
    armed: std::sync::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

impl RecordWriteGate {
    fn wrap(inner: Arc<dyn Backend>) -> (Arc<HookBackend>, Arc<Self>) {
        let gate = Arc::new(Self {
            armed: std::sync::Mutex::new(None),
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let gate = gate.clone();
            move |op| {
                let record = match op {
                    BackendOp::WriteIfNotExists { path, .. } | BackendOp::WriteIf { path, .. } => {
                        path.contains("/_t/")
                    }
                    _ => false,
                };
                let parked = record.then(|| gate.armed.lock().unwrap().take()).flatten();
                let future: HookFuture = Box::pin(async move {
                    if let Some((arrived, release)) = parked {
                        let _ = arrived.send(());
                        let _ = release.await;
                    }
                    Ok(())
                });
                future
            }
        });
        (backend, gate)
    }

    fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived_tx, arrived_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.armed.lock().unwrap() = Some((arrived_tx, release_rx));
        (arrived_rx, release_tx)
    }
}

/// Opens two instances of one database. The first one parks its record
/// writes on demand. Both see the collection `scan-create`, with a key outside
/// the range `[k, l)`.
async fn two_instances() -> (
    (Database, glassdb::Collection),
    (Database, glassdb::Collection),
    Arc<RecordWriteGate>,
) {
    let inner = mem();
    let (parked, gate) = RecordWriteGate::wrap(inner.clone());
    let first = init_db(parked).await;
    let coll = first
        .root_collection()
        .create_collection_if_absent(b"scan-create")
        .await
        .unwrap();
    coll.write(b"0-seed", b"x").await.unwrap();
    let second = init_db(inner).await;
    let coll2 = second.open_collection("scan-create").await.unwrap();
    ((first, coll), (second, coll2), gate)
}

/// Creates `key` if the range `[k, l)` is empty. When `after_scan` is set, the
/// first execution meets it twice after its scan: once to report the scan,
/// and once to wait for the go.
fn create_if_range_empty(
    db: Database,
    coll: glassdb::Collection,
    key: &'static [u8],
    after_scan: Option<Arc<Barrier>>,
) -> tokio::task::JoinHandle<Result<(), Error>> {
    tokio::spawn(async move {
        let first_attempt = Arc::new(AtomicBool::new(true));
        db.tx(move |tx| {
            let coll = coll.clone();
            let after_scan = after_scan.clone();
            let first_attempt = first_attempt.clone();
            async move {
                let page = tx.scan_keys(&coll, KeyScan::range(b"k", b"l")).await?;
                if let Some(barrier) = after_scan
                    && first_attempt.swap(false, Ordering::SeqCst)
                {
                    barrier.wait().await;
                    barrier.wait().await;
                }
                if page.is_empty() {
                    tx.write(&coll, key, b"created")?;
                }
                Ok(())
            }
        })
        .await
    })
}

// ADR-119: a transaction that scans a leaf and creates a key in it holds the
// membership lock exclusively. Another such transaction of another instance
// does not join it, so only one create-if-empty commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scanning_creator_excludes_another_scanning_creator() {
    let ((first, coll), (second, coll2), gate) = two_instances().await;

    // The second transaction scans the empty range and waits.
    let after_scan = Arc::new(Barrier::new(2));
    let waiting = create_if_range_empty(second, coll2, b"k-2", Some(after_scan.clone()));
    after_scan.wait().await;

    // The first one scans, creates, locks, and parks at its record write.
    let (arrived, release) = gate.arm();
    let parked = create_if_range_empty(first, coll.clone(), b"k-1", None);
    arrived.await.unwrap();

    // The second one creates now. It is older, so it wounds the first one
    // instead of joining its lock, and the first one replays.
    after_scan.wait().await;
    waiting.await.unwrap().unwrap();
    release.send(()).unwrap();
    parked.await.unwrap().unwrap();
    let keys = coll
        .scan_keys(KeyScan::range(b"k", b"l"))
        .await
        .unwrap()
        .into_keys();
    assert_eq!(keys.len(), 1, "both create-if-empty transactions committed");
}
