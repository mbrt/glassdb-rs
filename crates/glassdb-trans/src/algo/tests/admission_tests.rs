use futures::FutureExt;

use super::*;
use crate::tlocker::LockAdmission;

/// Longer than any commit pass of these tests that does not wait for a lock
/// admission. Time is paused, so a pass that waits for one forever ends the
/// timeout when the runtime has no other work.
const NO_ADMISSION_WAIT: Duration = Duration::from_secs(60);

/// More lock admissions than any limit of these tests has room for. Taking
/// them stops there, so that a limit that does not bind fails the test and does
/// not take admissions forever.
const MAX_ADMISSIONS: usize = 1024;

/// Takes every lock admission within the limit of `tm` that has room now.
fn take_free_admissions(tm: &Algo) -> Vec<LockAdmission> {
    let mut taken = Vec::new();
    while taken.len() < MAX_ADMISSIONS
        && let Some(admission) = tm
            .locker
            .admit(&TxId::with_priority(taken.len() as u64, b"filler"))
            .now_or_never()
    {
        taken.push(admission);
    }
    assert!(taken.len() < MAX_ADMISSIONS, "the admission limit binds");
    taken
}

/// Makes the accesses of a locked commit: the over-inline-budget output of
/// `key` forces one.
fn locked_write(key: &LogicalKey, reads: Vec<ReadAccess>) -> AccessSet {
    let external = vec![b'x'; InlinePolicy::default().max_value_bytes + 1];
    AccessSet::new(reads, vec![wa(key, &external)], Vec::new())
}

// A transaction that did not wait for a lock holder gets a lock admission
// outside the limit. So hot keys that keep the limit taken do not hold back a
// locked commit that does not conflict.
#[tokio::test(start_paused = true)]
async fn a_transaction_that_did_not_wait_for_a_lock_holder_commits_while_every_lock_admission_is_taken()
 {
    let (tm, _tctx) = new_algo().await;
    let _taken = take_free_admissions(&tm);
    let mut h = begin_accesses(&tm, locked_write(&logical_key(b"cold"), Vec::new()));
    let decision = rt::timeout(NO_ADMISSION_WAIT, tm.commit(&mut h))
        .await
        .expect("a transaction with no wait for a lock holder does not wait for a lock admission")
        .unwrap();
    assert_eq!(decision, BodyDecision::ReturnOutcome);
    tm.end(&mut h).await.unwrap();
}

// The first identity waits for an older holder until the deadlock timeout,
// and renews for serial acquisition. The new identity waits for a lock
// admission within the limit, also after the holder is gone.
#[tokio::test(start_paused = true)]
async fn a_transaction_waits_for_a_lock_admission_after_it_waited_for_a_lock_holder() {
    // Managed retirement releases the locks of the holder when its handle
    // drops.
    let (tm, tctx) = new_algo_from_backend_with_cache_policy_and_retirement(
        Arc::new(MemoryBackend::new()),
        1024,
        NodeSizePolicy::default(),
        true,
    )
    .await;
    let key = logical_key(b"hot");
    let accesses = locked_write(&key, Vec::new());
    let holder = begin_accesses(&tm, accesses.clone());
    tctx.tmon.begin_tx(holder.id());
    let outcome = tctx
        .locker
        .keys()
        .lock_at(
            &tctx.locker.admit_outside_limit(holder.id()),
            &accesses,
            false,
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, LockOutcome::Locked(_)));

    let mut taken = take_free_admissions(&tm);
    let mut h = begin_accesses(&tm, accesses);
    let first = *h.id();
    let release = async {
        rt::sleep(2 * MAX_DEADLOCK_TIMEOUT).await;
        drop(holder);
    };
    let (commit, ()) = tokio::join!(rt::timeout(NO_ADMISSION_WAIT, tm.commit(&mut h)), release);
    assert!(
        commit.is_err(),
        "the new identity waits while every lock admission is taken"
    );
    assert_ne!(*h.id(), first);

    taken.pop();
    let decision = rt::timeout(NO_ADMISSION_WAIT, tm.commit(&mut h))
        .await
        .expect("a free lock admission lets the commit run")
        .unwrap();
    assert_eq!(decision, BodyDecision::ReturnOutcome);
    tm.end(&mut h).await.unwrap();
}

// A locked replay keeps the locks of its identity, and admitted transactions
// can wait for them. If the replay had to wait for a new lock admission while
// every admission is taken, those transactions and the replay would wait for
// each other until a deadlock timeout.
#[tokio::test(start_paused = true)]
async fn a_locked_replay_commits_while_every_lock_admission_is_taken() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"k");
    commit_writes(&tm2, vec![wa(&ka, b"v1")]).await;
    let ra = do_read(&tctx, &ka).await;
    commit_writes(&tm2, vec![wa(&ka, b"v2")]).await;

    // The stale read makes the locked commit a locked replay. The transaction
    // counts as one that waited for a lock holder, so that it would need a lock
    // admission within the limit if it renewed.
    let mut h = begin_accesses(&tm, locked_write(&ka, vec![ra]));
    h.waited_for_holder = true;
    assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
    let replayed = *h.id();

    let _taken = take_free_admissions(&tm);
    let ra = do_read(&tctx, &ka).await;
    tm.reset(&mut h, locked_write(&ka, vec![ra]));
    let decision = rt::timeout(NO_ADMISSION_WAIT, tm.commit(&mut h))
        .await
        .expect("a locked replay does not wait for a lock admission")
        .unwrap();
    assert_eq!(decision, BodyDecision::ReturnOutcome);
    assert_eq!(*h.id(), replayed);
    tm.end(&mut h).await.unwrap();
}

/// Escalates a read-only transaction of `tm` to locked validation with failed
/// optimistic validations, and returns it with a fresh read of its key.
async fn escalate_to_locked_validation(tm: &Algo, tctx: &Tctx) -> (Handle, ReadAccess) {
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"a");
    commit_writes(&tm2, vec![wa(&ka, b"a1")]).await;
    let stale = do_read(tctx, &ka).await;
    commit_writes(&tm2, vec![wa(&ka, b"a2")]).await;

    let mut h = begin_accesses(tm, AccessSet::default());
    for _ in 0..LOCKED_READS_AFTER {
        tm.reset(
            &mut h,
            AccessSet::new(vec![stale.clone()], Vec::new(), Vec::new()),
        );
        assert_eq!(
            tm.validate_reads(&mut h).await.unwrap(),
            BodyDecision::ReplayBody
        );
    }
    assert!(h.should_lock_reads());
    (h, do_read(tctx, &ka).await)
}

// The locked validation of the reads behind an error outcome takes read
// locks, and a replay of its body can then commit writes under the same
// identity. So it needs a lock admission before it engages, as a locked
// commit does. The transaction counts as one that waited for a lock holder.
#[tokio::test(start_paused = true)]
async fn a_locked_validation_of_an_error_outcome_waits_for_a_lock_admission() {
    let (tm, tctx) = new_algo().await;
    let (mut h, fresh) = escalate_to_locked_validation(&tm, &tctx).await;
    h.waited_for_holder = true;

    let mut taken = take_free_admissions(&tm);
    tm.reset(&mut h, AccessSet::new(vec![fresh], Vec::new(), Vec::new()));
    assert!(
        rt::timeout(NO_ADMISSION_WAIT, tm.validate_reads(&mut h))
            .await
            .is_err(),
        "the locked validation waits while every lock admission is taken"
    );

    taken.pop();
    let decision = rt::timeout(NO_ADMISSION_WAIT, tm.validate_reads(&mut h))
        .await
        .expect("a free lock admission lets the validation run")
        .unwrap();
    assert_eq!(decision, BodyDecision::ReturnOutcome);
    tm.end(&mut h).await.unwrap();
}

// A locked validation of a transaction that did not wait for a lock holder
// gets a lock admission outside the limit, as a locked commit does.
#[tokio::test(start_paused = true)]
async fn a_locked_validation_with_no_wait_for_a_lock_holder_runs_while_every_lock_admission_is_taken()
 {
    let (tm, tctx) = new_algo().await;
    let (mut h, fresh) = escalate_to_locked_validation(&tm, &tctx).await;

    let _taken = take_free_admissions(&tm);
    tm.reset(&mut h, AccessSet::new(vec![fresh], Vec::new(), Vec::new()));
    let decision = rt::timeout(NO_ADMISSION_WAIT, tm.validate_reads(&mut h))
        .await
        .expect("a transaction with no wait for a lock holder does not wait for a lock admission")
        .unwrap();
    assert_eq!(decision, BodyDecision::ReturnOutcome);
    tm.end(&mut h).await.unwrap();
}
