//! Tests of the physical shortcut of validation: when it refuses, logical
//! validation decides.

use std::collections::BTreeMap;
use std::sync::Arc;

use glassdb_concurr::rt;
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxRecord, TxWrite};
use glassdb_storage::{
    CachedStore, CurrentState, LeafBody, LeafEntry, NodeStore, Requirement, Timeline,
};

use super::ValidationContext;
use crate::access::AccessSet;
use crate::algo::tests::*;
use crate::collections::CatalogAccesses;
use crate::tlocker::LockOutcome;

#[tokio::test]
async fn point_read_re_resolves_writer_at_validation_barrier() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    let previous = *commit_writes(&tm, vec![wa(&keyp, b"v1")]).await.id();

    let holder = TxId::with_priority(1, b"holder");
    tctx.tmon.begin_tx(&holder);
    let holder_data = AccessSet::new(Vec::new(), vec![wa(&keyp, b"v2")], Vec::new());
    let locked = match tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&holder),
            &holder_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(locked) => locked,
        _ => panic!("holder lock must succeed"),
    };

    let read = do_read(&tctx, &keyp).await;
    assert!(read.validates(Some(&previous), 0));
    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());
    let barrier = tctx.timeline.currentness_barrier();

    // Finalize only the transaction record. The leaf still contains the
    // same pending lock, so leaf validation alone cannot detect that the
    // effective writer moved.
    let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
    record.locks = locked.locked_paths();
    record.writes.push(TxWrite {
        key: keyp,
        value: Arc::from(b"v2".as_slice()),
        deleted: false,
    });
    tctx.tmon.commit_tx(record).await.unwrap();

    assert!(
        !tm.validator
            .validate_observations(&accesses, barrier, None)
            .await
            .unwrap()
            .0,
        "an exclusive holder prevents the leaf-only shortcut"
    );
    assert!(
        !tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "writer resolution at the validation barrier observes the committed holder"
    );
}

#[tokio::test]
async fn point_read_accepts_aborted_holder_at_validation_barrier() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    let previous = *commit_writes(&tm, vec![wa(&keyp, b"v1")]).await.id();

    let holder = TxId::with_priority(1, b"holder");
    tctx.tmon.begin_tx(&holder);
    let holder_data = AccessSet::new(Vec::new(), vec![wa(&keyp, b"v2")], Vec::new());
    match tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&holder),
            &holder_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(_) => {}
        _ => panic!("holder lock must succeed"),
    }

    let read = do_read(&tctx, &keyp).await;
    assert!(read.validates(Some(&previous), 0));
    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());
    let barrier = tctx.timeline.currentness_barrier();

    // Aborting the holder leaves the previously observed writer effective.
    // The exclusive holder prevents a physical shortcut, then writer
    // resolution at the validation barrier accepts the unchanged value.
    tctx.tmon.abort_owned_tx(&holder).await.unwrap();
    assert!(
        !tm.validator
            .validate_observations(&accesses, barrier, None)
            .await
            .unwrap()
            .0
    );
    assert!(
        tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn locked_validation_requires_its_own_cas_receipt() {
    let (tm, tctx) = new_algo().await;
    let ka = logical_key(b"a");
    let kb = logical_key(b"b");
    commit_writes(&tm, vec![wa(&ka, b"a0"), wa(&kb, b"b0")]).await;

    // `commit_writes` publishes current states in a background task. This test is
    // about the next lock CAS's receipt, so first wait until that unrelated
    // setup CAS has left the shared leaf quiescent; otherwise it can change
    // the exact observation between `do_read` and the lock under test.
    let mut settled = false;
    for _ in 0..100 {
        if entry(&tctx, b"a")
            .await
            .is_some_and(|entry| entry.lock_holders().is_empty())
        {
            settled = true;
            break;
        }
        rt::yield_now().await;
    }
    assert!(settled, "setup write-back must settle before receipt test");

    let read = do_read(&tctx, &ka).await;
    let observed = read.observation().clone();
    let observed_membership = observed.value().unwrap().locks().membership_generation();
    let barrier = tctx.timeline.currentness_barrier();

    // Another transaction's disjoint lock CAS validates the same pre-CAS
    // leaf after our barrier and therefore advances its shared evidence.
    let other = TxId::with_priority(1, b"other");
    tctx.tmon.begin_tx(&other);
    let other_data = AccessSet::new(Vec::new(), vec![wa(&kb, b"b1")], Vec::new());
    let other_locked = match tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&other),
            &other_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(locked) => locked,
        _ => panic!("disjoint lock acquisition must succeed"),
    };
    assert!(other_locked.certifies_membership(&observed, observed_membership, barrier));

    // Our later lock CAS starts from the leaf containing `other`'s lock. It
    // cannot use `other`'s earlier receipt to certify our original read.
    let current = TxId::with_priority(2, b"current");
    tctx.tmon.begin_tx(&current);
    let current_data = AccessSet::new(vec![read], Vec::new(), Vec::new());
    let current_locked = match tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&current),
            &current_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(locked) => locked,
        _ => panic!("disjoint read lock acquisition must succeed"),
    };
    assert!(!current_locked.certifies_membership(&observed, observed_membership, barrier));
    assert!(
        !tm.validator
            .validate_observations(&current_data, barrier, Some(&current_locked))
            .await
            .unwrap()
            .0
    );

    tctx.locker
        .keys()
        .release_leaf(&current, &test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    tctx.locker
        .keys()
        .release_leaf(&other, &test_root_path(), Requirement::ANY)
        .await
        .unwrap();
}

#[tokio::test]
async fn newer_shared_evidence_runs_logical_validation_without_io() {
    let (tm, tctx, log) = new_recording_algo_big_cache().await;
    let ka = logical_key(b"a");
    let kb = logical_key(b"b");
    commit_writes(&tm, vec![wa(&ka, b"a0"), wa(&kb, b"b0")]).await;

    let read = do_read(&tctx, &ka).await;
    let barrier = tctx.timeline.currentness_barrier();

    // A separate database instance rewrites the shared leaf for B. Its cache is
    // independent, so it cannot advance the retained observation of A in
    // this database.
    let external_timeline = Timeline::new();
    let external = NodeStore::new(
        CachedStore::new(
            tctx.backend.clone(),
            1 << 20,
            external_timeline.clone(),
            None,
        ),
        std::num::NonZeroUsize::MIN,
    );
    let leaf_path = test_root_path();
    let loaded = external
        .load_leaf(
            &leaf_path,
            Requirement::after(external_timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|entry| (entry.key.clone(), entry))
        .collect();
    entries.get_mut(b"b".as_slice()).unwrap().current = CurrentState::External {
        writer: TxId::with_priority(3, b"external"),
    };
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries(entries.into_values()));
    assert!(external.commit_leaf(edit).await.unwrap().is_applied());

    // A local disjoint lock observes that external state and publishes a
    // still newer state after our barrier. The original physical revision
    // no longer matches, but A's effective writer remains unchanged.
    let other = TxId::with_priority(4, b"other");
    tctx.tmon.begin_tx(&other);
    let other_data = AccessSet::new(Vec::new(), vec![wa(&kb, b"b1")], Vec::new());
    let other_locked = match tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(&other),
            &other_data,
            false,
            Requirement::after(tctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
    {
        LockOutcome::Locked(locked) => locked,
        _ => panic!("disjoint lock acquisition must succeed"),
    };

    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());
    log.lock().unwrap().clear();
    assert!(
        !tm.validator
            .validate_observations(&accesses, barrier, None)
            .await
            .unwrap()
            .0,
        "the retained physical revision changed"
    );
    assert!(
        tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "logical validation accepts the unchanged writer"
    );
    assert_eq!(
        leaf_reads(&log),
        (0, 0),
        "post-bound current evidence satisfies both validation steps locally"
    );

    tctx.locker
        .keys()
        .release_leaf(&other, &test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    drop(other_locked);
}
