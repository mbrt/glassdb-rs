use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, RecordingBackend};
use glassdb_backend::{Backend, BackendError, memory::MemoryBackend};
use glassdb_concurr::RetrySchedule;
use glassdb_data::{CollectionAddress, CollectionId, CollectionName, DbPrefix};
use glassdb_storage::transaction::{TxCollectionOp, TxWrite};
use glassdb_storage::{CachedStore, LockType, Timeline};

fn tx_id(prefix: &[u8]) -> TxId {
    TxId::with_priority(0, prefix)
}

#[test]
fn abort_observation_classification_matches_the_protocol() {
    let acknowledge = AbortTransition::Acknowledge;
    let ensure_wounded = AbortTransition::EnsureWounded;
    let wound_if_present = AbortTransition::WoundIfPresent;

    for transition in [acknowledge, ensure_wounded, wound_if_present] {
        assert_eq!(
            classify_abort_observation(transition, TxRecordState::Committed),
            AbortObservationAction::Settled
        );
        assert_eq!(
            classify_abort_observation(transition, TxRecordState::Aborted),
            AbortObservationAction::Settled
        );
    }

    assert_eq!(
        classify_abort_observation(acknowledge, TxRecordState::Wounded),
        AbortObservationAction::Write(TxCommitStatus::Aborted)
    );
    for transition in [ensure_wounded, wound_if_present] {
        assert_eq!(
            classify_abort_observation(transition, TxRecordState::Wounded),
            AbortObservationAction::Settled
        );
    }

    assert_eq!(
        classify_abort_observation(acknowledge, TxRecordState::Pending),
        AbortObservationAction::Write(TxCommitStatus::Aborted)
    );
    for transition in [ensure_wounded, wound_if_present] {
        assert_eq!(
            classify_abort_observation(transition, TxRecordState::Pending),
            AbortObservationAction::Write(TxCommitStatus::Wounded)
        );
    }

    assert_eq!(
        classify_abort_observation(acknowledge, TxRecordState::Missing),
        AbortObservationAction::Write(TxCommitStatus::Aborted)
    );
    assert_eq!(
        classify_abort_observation(ensure_wounded, TxRecordState::Missing),
        AbortObservationAction::Write(TxCommitStatus::BlindWounded)
    );
    assert_eq!(
        classify_abort_observation(wound_if_present, TxRecordState::Missing),
        AbortObservationAction::Settled
    );
}

#[test]
fn commit_observation_classification_matches_the_protocol() {
    use CommitResolution::{AlreadyFinalized, Committed, InDoubt, Reclaimed, Retry};
    for saw_pending in [false, true] {
        for create_may_land in [false, true] {
            let attempts = CommitAttempts {
                saw_pending,
                create_may_land,
                write_may_land: create_may_land,
            };
            let classify = |state| classify_commit_observation(state, attempts).unwrap();
            assert_eq!(classify(TxRecordState::Committed), Committed);
            assert_eq!(classify(TxRecordState::Aborted), AlreadyFinalized);
            // A wound over a pending record fenced the commit.
            assert_eq!(classify(TxRecordState::Wounded), AlreadyFinalized);
            assert_eq!(classify(TxRecordState::Pending), Retry);
            // GC deleted a final record. It can be this owner's own commit
            // from an earlier attempt, even if the latest attempt was a
            // clean rejection.
            assert_eq!(classify(TxRecordState::Missing), InDoubt);
            // A blind wound landed at an empty path. GC never deletes a
            // pending record, so after one only the reclaimed commit of
            // this owner can have emptied the path. Without one, the wound
            // is as ambiguous as a missing record if a create was in doubt.
            let blind = if saw_pending {
                Reclaimed
            } else if create_may_land {
                InDoubt
            } else {
                AlreadyFinalized
            };
            assert_eq!(classify(TxRecordState::BlindWounded), blind, "{attempts:?}");
        }
    }
}

#[test]
fn owner_lifecycle_close_plans_match_retirement_proof() {
    let mut internal = OwnerLifecycle::default();
    assert_eq!(
        internal.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
        OwnerClosePlan::Transition(AbortTransition::Acknowledge)
    );

    let mut unengaged_preemption = OwnerLifecycle::default();
    assert_eq!(
        unengaged_preemption.close(OwnerCloseReason::Preemption, OwnerRecordState::NotEngaged,),
        OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
    );

    let mut quiescent = OwnerLifecycle::default();
    quiescent.begin_operation().unwrap();
    quiescent.finish_operation(false);
    assert_eq!(
        quiescent.close(OwnerCloseReason::Preemption, OwnerRecordState::Other),
        OwnerClosePlan::Transition(AbortTransition::Acknowledge)
    );

    let mut active = OwnerLifecycle::default();
    active.begin_operation().unwrap();
    assert_eq!(
        active.close(OwnerCloseReason::Preemption, OwnerRecordState::Other),
        OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
    );

    let mut dropped = OwnerLifecycle::default();
    dropped.begin_operation().unwrap();
    dropped.finish_operation(true);
    assert_eq!(
        dropped.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
        OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
    );

    let mut dispatched = OwnerLifecycle::default();
    dispatched.begin_operation().unwrap();
    dispatched.finish_operation(false);
    dispatched.begin_commit_write().unwrap();
    assert_eq!(
        dispatched.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
        OwnerClosePlan::PreserveCommit
    );

    let mut unresolved_dispatch = OwnerLifecycle::default();
    unresolved_dispatch.begin_operation().unwrap();
    unresolved_dispatch.begin_commit_write().unwrap();
    assert_eq!(
        unresolved_dispatch.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
        OwnerClosePlan::Transition(AbortTransition::WoundIfPresent)
    );

    // A blind wound after a commit write proves a lost commit only when
    // commit recovery proved it (ADR-104).
    for (lost, plan) in [
        (
            false,
            OwnerClosePlan::Transition(AbortTransition::EnsureWounded),
        ),
        (
            true,
            OwnerClosePlan::Transition(AbortTransition::Acknowledge),
        ),
    ] {
        for reason in [OwnerCloseReason::OwnerAbort, OwnerCloseReason::Preemption] {
            let mut blind = OwnerLifecycle::default();
            blind.begin_operation().unwrap();
            blind.finish_operation(false);
            blind.begin_commit_write().unwrap();
            blind.finish_commit_write(false, lost);
            assert_eq!(
                blind.close(reason, OwnerRecordState::BlindWounded),
                plan,
                "lost: {lost}, {reason:?}"
            );
        }
    }

    // Commit recovery can still read the record during a preemption. An
    // owner abort during the write means that the recovery was dropped.
    for (reason, transition) in [
        (OwnerCloseReason::OwnerAbort, AbortTransition::Acknowledge),
        (OwnerCloseReason::Preemption, AbortTransition::EnsureWounded),
    ] {
        let mut in_flight = OwnerLifecycle::default();
        in_flight.begin_operation().unwrap();
        in_flight.finish_operation(false);
        in_flight.begin_commit_write().unwrap();
        assert_eq!(
            in_flight.close(reason, OwnerRecordState::Wounded),
            OwnerClosePlan::Transition(transition)
        );
    }

    // A delayed create can land after GC deletes an acknowledged abort.
    for reason in [OwnerCloseReason::OwnerAbort, OwnerCloseReason::Preemption] {
        let mut create_in_doubt = OwnerLifecycle::default();
        create_in_doubt.begin_operation().unwrap();
        create_in_doubt.finish_operation(false);
        create_in_doubt.begin_commit_write().unwrap();
        create_in_doubt.finish_commit_write(true, false);
        assert_eq!(
            create_in_doubt.close(reason, OwnerRecordState::Wounded),
            OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
        );
    }

    let mut never_engaged = OwnerLifecycle::default();
    assert_eq!(
        never_engaged.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::NotEngaged,),
        OwnerClosePlan::AlreadyFinished
    );
}

#[test]
fn protocol_timing_profiles_refresh_before_expiry() {
    // An owner must refresh its lease before other instances can see it
    // as expired.
    for timing in [ProtocolTiming::default(), ProtocolTiming::simulation()] {
        assert!(timing.refresh_interval() < timing.pending_timeout());
    }
}

fn logical_key(key: &[u8]) -> LogicalKey {
    LogicalKey::new(CollectionAddress::root("test"), key)
}

fn collection_address(id: u8) -> CollectionAddress {
    CollectionAddress::new("test", CollectionId::from_bytes([id; 16]))
}

struct TestCtx {
    tx_records: TxRecordStore,
    // The strong `Arc<Background>` lives here so refresh tasks can be
    // spawned for the duration of the test; the `Monitor` only stores a
    // `Weak`.
    _bg: Arc<Background>,
}

// ADR-085: an identity that opened an owner operation is a recent local
// identity for the retention, and then no longer.
#[tokio::test(start_paused = true)]
async fn local_identities_expire_after_their_retention() {
    let (mon, _ctx) = new_test_monitor(Arc::new(MemoryBackend::new()));
    let (local, other) = (tx_id(b"local"), tx_id(b"other"));

    mon.begin_owner_operation(&local).unwrap().complete();
    assert!(mon.is_recent_local(&local));
    assert!(!mon.is_recent_local(&other));

    tokio::time::advance(LOCAL_RETENTION).await;
    assert!(!mon.is_recent_local(&local));
}

// A younger local transaction preempts a quiescent owner whose abort keeps
// failing, and so plans an acknowledgement. Before the preemption writes
// `Aborted`, the abort retry reaches lease expiry and turns the owner state
// into foreign state. The `Aborted` record must still keep the manifest,
// or GC deletes it and leaves the locks and the prepared collection. The
// lease expires on the wall clock, so the test runs in real time with a
// short lease.
#[tokio::test]
async fn a_preemption_keeps_the_manifest_when_the_owner_turns_foreign() {
    let hook = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    // No cache, so the preemption reads the record from the backend.
    let (mon, ctx) = new_test_monitor_with_cache(
        hook.clone(),
        0,
        RetryTiming::uniform(RetrySchedule::default()),
        ProtocolTiming::simulation(),
    );
    let tid = tx_id(b"owner");
    let created = collection_address(1);
    let recovery = TxRecoveryManifest {
        locks: vec![TxLock::TopologyParticipant {
            collection: CollectionAddress::root("test"),
        }],
        collection_changes: Vec::new(),
        prepared_collections: vec![created],
        backup_copy: None,
    };
    mon.begin_persisted_tx(&tid, recovery.clone())
        .await
        .unwrap();
    // A finished owner operation gives the retirement proof that lets a
    // preemption acknowledge.
    mon.begin_owner_operation(&tid).unwrap().complete();

    // While the owner state is local, each write of its record fails.
    // While `gated`, each read of the record waits for `open`.
    let gated = Arc::new(AtomicBool::new(false));
    let (open, opened) = tokio::sync::watch::channel(false);
    hook.set_before({
        let mon = mon.clone();
        let gated = gated.clone();
        move |op| {
            let fail = testing::is_owned_record_write(op, &mon, tid);
            let wait = testing::is_record_op(op, tid)
                && matches!(
                    op,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                )
                && gated.load(Ordering::SeqCst);
            let mut opened = opened.clone();
            let future: HookFuture = Box::pin(async move {
                if fail {
                    return Err(BackendError::other("injected record write failure"));
                }
                if wait {
                    let _ = opened.wait_for(|open| *open).await;
                }
                Ok(())
            });
            future
        }
    });

    assert!(mon.abort_owned_tx(&tid).await.is_err());
    gated.store(true, Ordering::SeqCst);
    let preempt = rt::spawn({
        let mon = mon.clone();
        async move { mon.preempt_tx(&tid).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while mon.is_tracked_local(&tid) {
            rt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the owner state never became foreign");
    open.send(true).unwrap();

    let status = tokio::time::timeout(Duration::from_secs(5), preempt)
        .await
        .expect("the preemption did not end")
        .unwrap()
        .unwrap();
    assert_eq!(status, TxFinalStatus::Aborted);
    let observed = ctx.tx_records.get_at(&tid, Requirement::ANY).await.unwrap();
    let stored = observed.value().unwrap();
    assert_eq!(stored.status, TxCommitStatus::Aborted);
    assert_eq!(stored.locks, recovery.locks);
    assert_eq!(stored.prepared_collections, recovery.prepared_collections);
}

// An owner abort fails while shutdown drains, so no clean-shutdown work
// can start any more. The caller runs the retry, and the identity still
// gets a final record.
#[tokio::test(start_paused = true)]
async fn an_abort_that_fails_during_shutdown_still_leaves_a_final_record() {
    let hook = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let (mon, ctx) = new_test_monitor_with_timing(hook.clone(), ProtocolTiming::simulation());
    let tid = tx_id(b"owner");
    mon.begin_persisted_tx(&tid, TxRecoveryManifest::default())
        .await
        .unwrap();
    ctx._bg.shutdown().await;
    let failed = testing::fail_record_writes_while_owned(&hook, &mon, tid);

    let result = tokio::time::timeout(Duration::from_secs(5), mon.abort_owned_tx(&tid))
        .await
        .expect("the abort did not end");
    assert!(result.is_err());
    assert!(failed.load(Ordering::SeqCst), "no abort write failed");
    let status = ctx
        .tx_records
        .commit_status_at(&tid, Requirement::ANY)
        .await
        .unwrap();
    assert!(
        status.status().is_some_and(TxCommitStatus::is_final),
        "status {:?}",
        status.status()
    );
}

// Peer recovery after a failed owner abort starts its liveness timers at
// the failure, so the identity gets a final record about one lease after
// the failure, not two. The clock skew is larger than the lease, as in
// the default timing, so the absolute lease check cannot decide first.
#[tokio::test(start_paused = true)]
async fn peer_recovery_after_a_failed_abort_waits_one_lease() {
    let lease = Duration::from_secs(1);
    let hook = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let (mon, ctx) = new_test_monitor_with_timing(
        hook.clone(),
        ProtocolTiming::new(lease, Duration::from_secs(10)),
    );
    let tid = tx_id(b"owner");
    mon.begin_persisted_tx(&tid, TxRecoveryManifest::default())
        .await
        .unwrap();
    testing::fail_record_writes_while_owned(&hook, &mon, tid);

    let started = rt::Instant::now();
    assert!(mon.abort_owned_tx(&tid).await.is_err());
    loop {
        let status = ctx
            .tx_records
            .commit_status_at(&tid, Requirement::ANY)
            .await
            .unwrap();
        if status.status().is_some_and(TxCommitStatus::is_final) {
            break;
        }
        assert!(
            started.elapsed() < lease * 2,
            "no final record after two leases"
        );
        rt::sleep(Duration::from_millis(10)).await;
    }
    // One lease, and the polls of the peer recovery after it.
    assert!(
        started.elapsed() < lease * 7 / 4,
        "final record after {:?}",
        started.elapsed()
    );
}

#[test]
fn pins_of_one_wound_keep_every_lock() {
    let tid = tx_id(b"pinned");
    let lock = |node| TxLock::StructuralGate {
        collection: CollectionAddress::root("test"),
        node: Some(NodeId::from_bytes([node; 16])),
    };
    let mut st = State::default();
    st.note_pinned_locks(tid, vec![lock(1), lock(2)], 8);
    st.note_pinned_locks(tid, vec![lock(1)], 8);
    st.note_pinned_locks(tid, vec![lock(3)], 8);
    assert_eq!(
        st.pinned_locks.get(&tid).unwrap(),
        &vec![lock(1), lock(2), lock(3)]
    );
}

fn new_test_monitor(b: Arc<dyn Backend>) -> (Monitor, TestCtx) {
    new_test_monitor_with_timing(b, ProtocolTiming::default())
}

fn new_test_monitor_with_timing(b: Arc<dyn Backend>, timing: ProtocolTiming) -> (Monitor, TestCtx) {
    new_test_monitor_with_retry(b, RetryTiming::uniform(RetrySchedule::default()), timing)
}

fn new_test_monitor_with_retry(
    b: Arc<dyn Backend>,
    retry: RetryTiming,
    timing: ProtocolTiming,
) -> (Monitor, TestCtx) {
    new_test_monitor_with_cache(b, 1 << 20, retry, timing)
}

fn new_test_monitor_with_cache(
    b: Arc<dyn Backend>,
    cache_size: usize,
    retry: RetryTiming,
    timing: ProtocolTiming,
) -> (Monitor, TestCtx) {
    let timeline = Timeline::new();
    let objects = CachedStore::new(b, cache_size, timeline.clone(), None);
    let tx_records = TxRecordStore::new(objects.clone(), DbPrefix::try_from("test").unwrap());
    let bg = Arc::new(Background::new());
    let mon = Monitor::with_config(
        tx_records.clone(),
        timeline,
        Arc::downgrade(&bg),
        retry,
        timing,
        crate::gc_hints::GcHints::default(),
    );
    (
        mon,
        TestCtx {
            tx_records,
            _bg: bg,
        },
    )
}

async fn wait_for_waiters(mon: &Monitor, tid: &TxId, count: usize) {
    for _ in 0..100 {
        let waiting = mon
            .shard_for(tid)
            .lock()
            .unwrap()
            .transactions
            .get(tid)
            .map_or(0, |entry| entry.waiters.len());
        if waiting == count {
            return;
        }
        rt::yield_now().await;
    }
    panic!("transaction did not register {count} waiters");
}

#[tokio::test(start_paused = true)]
async fn stats_count_final_status_lookups_across_clones() {
    let recorded = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let operations = recorded.log();
    let (writer, writer_ctx) = new_test_monitor(recorded.clone());
    let (reader, _reader_ctx) = new_test_monitor(recorded);
    let clone = reader.clone();

    for (id, status) in [
        (b"committed".as_slice(), TxCommitStatus::Committed),
        (b"aborted", TxCommitStatus::Aborted),
    ] {
        let tid = tx_id(id);
        writer_ctx
            .tx_records
            .set(&TxRecord::new(tid, status))
            .await
            .unwrap();
        assert_eq!(reader.tx_status(&tid).await.unwrap(), status);
        assert_eq!(
            clone.stats_and_reset(),
            MonitorStats {
                hits: 0,
                misses: 1,
                ..Default::default()
            }
        );

        operations.lock().unwrap().clear();
        assert_eq!(clone.tx_status(&tid).await.unwrap(), status);
        assert_eq!(
            reader.stats_and_reset(),
            MonitorStats {
                hits: 1,
                misses: 0,
                ..Default::default()
            }
        );
        assert!(operations.lock().unwrap().is_empty());
        assert_eq!(clone.stats_and_reset(), MonitorStats::default());
    }
    assert_eq!(writer.stats_and_reset(), MonitorStats::default());
}

#[tokio::test(start_paused = true)]
async fn stats_exclude_local_owner_state_and_do_not_cache_pending_statuses() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (owner, owner_ctx) = new_test_monitor(backend.clone());
    let (reader, _reader_ctx) = new_test_monitor(backend);
    let tid = tx_id(b"local");
    owner.begin_tx(&tid);
    assert_eq!(
        owner.tx_status(&tid).await.unwrap(),
        TxCommitStatus::Pending
    );
    assert_eq!(owner.stats_and_reset(), MonitorStats::default());

    let pending = tx_id(b"pending");
    owner_ctx
        .tx_records
        .set(&TxRecord::new(pending, TxCommitStatus::Pending))
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            reader.tx_status(&pending).await.unwrap(),
            TxCommitStatus::Pending
        );
    }
    assert_eq!(
        reader.stats_and_reset(),
        MonitorStats {
            hits: 0,
            misses: 2,
            ..Default::default()
        }
    );
}

// Each expiry counts as a lease or as a missing record. A record timestamp
// far in the past expires the lease at once. A record timestamp far in the
// future leaves the decision to the observer's clock, as a clock skew can.
#[tokio::test(start_paused = true)]
async fn stats_count_each_liveness_decision() {
    let timing = ProtocolTiming::new(Duration::from_millis(1), Duration::from_millis(1));
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (_writer, writer_ctx) = new_test_monitor_with_timing(backend.clone(), timing);
    let (reader, _reader_ctx) = new_test_monitor_with_timing(backend, timing);
    let stale = tx_id(b"stale");
    let ahead = tx_id(b"ahead");
    let missing = tx_id(b"missing");
    for (tid, timestamp) in [
        (stale, WallTime::from_unix_nanos(0)),
        (ahead, WallTime::from_now(Duration::from_secs(60 * 60))),
    ] {
        let mut record = TxRecord::new(tid, TxCommitStatus::Pending);
        record.timestamp = Some(timestamp);
        writer_ctx.tx_records.set(&record).await.unwrap();
    }

    assert_eq!(
        reader.tx_status(&stale).await.unwrap(),
        TxCommitStatus::Wounded
    );
    for tid in [ahead, missing] {
        assert_eq!(
            reader.tx_status(&tid).await.unwrap(),
            TxCommitStatus::Pending
        );
    }
    tokio::time::sleep(timing.pending_timeout() * 5).await;
    for (tid, wounded) in [
        (ahead, TxCommitStatus::Wounded),
        (missing, TxCommitStatus::BlindWounded),
    ] {
        assert_eq!(reader.tx_status(&tid).await.unwrap(), wounded);
    }

    assert_eq!(
        reader.stats_and_reset(),
        MonitorStats {
            misses: 5,
            lease_expiries: 2,
            missing_record_expiries: 1,
            ..Default::default()
        }
    );
}

// Lock resolution treats a wound as an abort, so a peer that saw it once
// does not read the record again. The owner can still acknowledge it.
#[tokio::test]
async fn a_peer_caches_a_wound_until_it_sees_the_acknowledgement() {
    let recorded = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let operations = recorded.log();
    let (owner, _owner_ctx) = new_test_monitor(recorded.clone());
    let (peer, _peer_ctx) = new_test_monitor(recorded);
    let tid = tx_id(b"wounded");
    let operation = owner.begin_owner_operation(&tid).unwrap();
    owner.begin_tx(&tid);
    assert_eq!(peer.preempt_tx(&tid).await.unwrap(), TxFinalStatus::Aborted);
    operations.lock().unwrap().clear();

    assert_eq!(
        peer.known_final_status(&tid),
        Some(TxCommitStatus::BlindWounded)
    );
    assert_eq!(
        peer.tx_status(&tid).await.unwrap(),
        TxCommitStatus::BlindWounded
    );
    assert!(operations.lock().unwrap().is_empty());

    operation.complete();
    assert_eq!(
        owner.abort_owned_tx(&tid).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    // A durable read of the acknowledged record replaces the cached wound.
    assert!(peer.is_wounded(&tid).await.unwrap());
    assert_eq!(peer.known_final_status(&tid), Some(TxCommitStatus::Aborted));
}

// The owner saw the wound when it checked its own status. The
// acknowledgement uses that observation instead of reading it again, so it
// costs one CAS.
#[tokio::test]
async fn owner_acknowledges_an_observed_wound_without_reading_it_again() {
    let recorded = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let operations = recorded.log();
    let (owner, _owner_ctx) = new_test_monitor(recorded.clone());
    let (peer, _peer_ctx) = new_test_monitor(recorded);
    let tid = tx_id(b"wounded");
    let operation = owner.begin_owner_operation(&tid).unwrap();
    owner.begin_tx(&tid);
    assert_eq!(peer.preempt_tx(&tid).await.unwrap(), TxFinalStatus::Aborted);
    assert!(owner.is_wounded(&tid).await.unwrap());
    operation.complete();
    operations.lock().unwrap().clear();

    assert_eq!(
        owner.abort_owned_tx(&tid).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    let ops = operations
        .lock()
        .unwrap()
        .iter()
        .map(|op| op.op)
        .collect::<Vec<_>>();
    assert_eq!(ops, vec!["write_if"]);
    assert!(peer.is_wounded(&tid).await.unwrap());
    assert_eq!(peer.known_final_status(&tid), Some(TxCommitStatus::Aborted));
}

// An observed wound can be stale when the record changed after the owner
// saw it. The failed CAS makes the owner read the record again, and the
// abort settles on the current status.
#[tokio::test]
async fn owner_abort_recovers_from_a_stale_wound_observation() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (owner, _owner_ctx) = new_test_monitor(backend.clone());
    let (peer, peer_ctx) = new_test_monitor(backend);
    let tid = tx_id(b"wounded");
    let operation = owner.begin_owner_operation(&tid).unwrap();
    owner.begin_tx(&tid);
    assert_eq!(peer.preempt_tx(&tid).await.unwrap(), TxFinalStatus::Aborted);
    assert!(owner.is_wounded(&tid).await.unwrap());
    operation.complete();
    let wounded = peer_ctx
        .tx_records
        .get_at(&tid, Requirement::ANY)
        .await
        .unwrap();
    let mut aborted = TxRecord::clone(wounded.value().unwrap());
    aborted.status = TxCommitStatus::Aborted;
    peer_ctx
        .tx_records
        .set_if(&aborted, &wounded)
        .await
        .unwrap();

    assert_eq!(
        owner.abort_owned_tx(&tid).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    assert_eq!(
        owner.tx_status(&tid).await.unwrap(),
        TxCommitStatus::Aborted
    );
}

#[tokio::test]
async fn begin_persisted_tx_durably_records_manifest() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, t) = new_test_monitor(b);
    let tx = tx_id(b"persisted");
    let parent = CollectionAddress::root("test");
    let created = collection_address(1);
    let recovery = TxRecoveryManifest {
        locks: vec![TxLock::TopologyParticipant {
            collection: parent.clone(),
        }],
        collection_changes: vec![TxCollectionChange {
            parent,
            name: CollectionName::new("created").unwrap(),
            collection: created.clone(),
            op: TxCollectionOp::Create,
        }],
        prepared_collections: vec![created],
        backup_copy: None,
    };

    mon.begin_persisted_tx(&tx, recovery.clone()).await.unwrap();

    let observed = t.tx_records.get_at(&tx, Requirement::ANY).await.unwrap();
    let stored = observed.value().unwrap();
    assert_eq!(stored.status, TxCommitStatus::Pending);
    assert_eq!(stored.locks, recovery.locks);
    assert_eq!(stored.collection_changes, recovery.collection_changes);
    assert_eq!(stored.prepared_collections, recovery.prepared_collections);

    mon.abort_owned_tx(&tx).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_owner_abort_lists_locks_newer_than_the_pending_record() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, t) = new_test_monitor(b);
    let tx = tx_id(b"newer-locks");
    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();
    // Paused time keeps the refresher from writing the new locks.
    let lock = TxLock::Key {
        key: logical_key(b"k"),
        typ: LockType::Write,
    };
    mon.add_tx_locks(&tx, [lock.clone()]);

    mon.abort_owned_tx(&tx).await.unwrap();

    let observed = t.tx_records.get_at(&tx, Requirement::ANY).await.unwrap();
    let stored = observed.value().unwrap();
    assert_eq!(stored.status, TxCommitStatus::Aborted);
    assert_eq!(stored.locks, vec![lock]);
}

#[tokio::test]
async fn the_lock_set_keeps_one_lock_for_each_target() {
    let (mon, _t) = new_test_monitor(Arc::new(MemoryBackend::new()));
    let tx = tx_id(b"lock-set");
    mon.begin_tx(&tx);
    let key = |typ| TxLock::Key {
        key: logical_key(b"k"),
        typ,
    };
    let other = TxLock::Key {
        key: logical_key(b"other"),
        typ: LockType::Read,
    };

    mon.add_tx_locks(&tx, [key(LockType::Read), other.clone()]);
    let locks = mon.add_tx_locks(&tx, [key(LockType::Write), key(LockType::Read)]);

    assert_eq!(locks, vec![key(LockType::Write), other]);
}

#[tokio::test(start_paused = true)]
async fn persisted_refresh_reuses_its_exact_observation() {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let b: Arc<dyn Backend> = Arc::new(backend);
    let (mon, _t) = new_test_monitor_with_timing(b, ProtocolTiming::simulation());
    let tx = tx_id(b"persisted-refresh");

    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();
    operations.lock().unwrap().clear();

    // Let the spawned refresher begin its sleep before advancing virtual
    // time through exactly one refresh interval.
    rt::yield_now().await;
    tokio::time::sleep(ProtocolTiming::simulation().refresh_interval()).await;
    rt::yield_now().await;

    {
        let operations = operations.lock().unwrap();
        assert_eq!(operations.len(), 1, "one refresh should issue one CAS");
        assert_eq!(operations[0].op, "write_if");
    }

    mon.abort_owned_tx(&tx).await.unwrap();
}

#[tokio::test]
async fn update_pending_tx_preserves_unmodified_manifest_entries() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, t) = new_test_monitor(b);
    let tx = tx_id(b"updated");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    mon.begin_persisted_tx(
        &tx,
        TxRecoveryManifest {
            locks: vec![lock.clone()],
            ..TxRecoveryManifest::default()
        },
    )
    .await
    .unwrap();
    let created = collection_address(2);
    let change = TxCollectionChange {
        parent: CollectionAddress::root("test"),
        name: CollectionName::new("created").unwrap(),
        collection: created.clone(),
        op: TxCollectionOp::Create,
    };

    mon.update_pending_tx(&tx, {
        let change = change.clone();
        let created = created.clone();
        move |recovery| {
            recovery.collection_changes = vec![change];
            recovery.prepared_collections = vec![created];
        }
    })
    .await
    .unwrap();

    let observed = t.tx_records.get_at(&tx, Requirement::ANY).await.unwrap();
    let stored = observed.value().unwrap();
    assert_eq!(stored.status, TxCommitStatus::Pending);
    assert_eq!(stored.locks, vec![lock]);
    assert_eq!(stored.collection_changes, vec![change]);
    assert_eq!(stored.prepared_collections, vec![created]);

    mon.abort_owned_tx(&tx).await.unwrap();
}

/// A manifest write that starts while a lease refresh of the same owner is
/// in flight expects the state that the refresh replaces. It is rejected
/// once, and it writes again at once, before the next refresh can start.
#[tokio::test(start_paused = true)]
async fn a_manifest_write_rejected_by_the_lease_refresh_writes_again_at_once() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (mon, t) = new_test_monitor(backend.clone());
    let mon = Arc::new(mon);
    let tx = tx_id(b"manifest-during-refresh");
    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();

    let is_pending_write = |operation: &BackendOp<'_>| {
        matches!(
            operation,
            BackendOp::WriteIf { value, .. }
                if glassdb_storage::txrecord::status(value)
                    .is_ok_and(|status| status == TxCommitStatus::Pending)
        )
    };
    let refresh_entered = Arc::new(tokio::sync::Notify::new());
    let refresh_released = Arc::new(tokio::sync::Notify::new());
    let hold_next = Arc::new(AtomicBool::new(true));
    backend.set_before({
        let refresh_entered = refresh_entered.clone();
        let refresh_released = refresh_released.clone();
        move |operation| {
            if !is_pending_write(operation) || !hold_next.swap(false, Ordering::SeqCst) {
                return Box::pin(async { Ok(()) });
            }
            refresh_entered.notify_one();
            let refresh_released = refresh_released.clone();
            Box::pin(async move {
                refresh_released.notified().await;
                Ok(())
            })
        }
    });
    let rejected = Arc::new(AtomicUsize::new(0));
    backend.set_after({
        let rejected = rejected.clone();
        move |operation, outcome| {
            if is_pending_write(operation) && !outcome.is_success() {
                rejected.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(async { Ok(()) })
        }
    });

    refresh_entered.notified().await;
    let created = collection_address(2);
    let update = tokio::spawn({
        let mon = mon.clone();
        let created = created.clone();
        async move {
            mon.update_pending_tx(&tx, move |recovery| {
                recovery.prepared_collections = vec![created];
            })
            .await
        }
    });
    // The paused clock advances only when every task waits, so the
    // manifest write waits behind the refresh by then.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let released = tokio::time::Instant::now();
    refresh_released.notify_one();
    update.await.unwrap().unwrap();

    assert_eq!(rejected.load(Ordering::SeqCst), 1);
    assert_eq!(
        released.elapsed(),
        Duration::ZERO,
        "the write must not wait"
    );
    let observed = t.tx_records.get_at(&tx, Requirement::ANY).await.unwrap();
    assert_eq!(
        observed.value().unwrap().prepared_collections,
        vec![created]
    );
    mon.abort_owned_tx(&tx).await.unwrap();
}

/// A commit write that starts while a lease refresh of the same owner is
/// in flight expects the state that the refresh replaces. It is rejected
/// once, and it writes again at once, because no refresh keeps the lease
/// during a wait.
#[tokio::test(start_paused = true)]
async fn a_commit_write_rejected_by_the_lease_refresh_writes_again_at_once() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (mon, t) = new_test_monitor(backend.clone());
    let mon = Arc::new(mon);
    let tx = tx_id(b"commit-during-refresh");
    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();

    let is_record_write = |operation: &BackendOp<'_>| {
        matches!(
            operation,
            BackendOp::WriteIf { value, .. }
                if glassdb_storage::txrecord::status(value).is_ok()
        )
    };
    let refresh_entered = Arc::new(tokio::sync::Notify::new());
    let refresh_released = Arc::new(tokio::sync::Notify::new());
    let hold_next = Arc::new(AtomicBool::new(true));
    backend.set_before({
        let refresh_entered = refresh_entered.clone();
        let refresh_released = refresh_released.clone();
        move |operation| {
            if !is_record_write(operation) || !hold_next.swap(false, Ordering::SeqCst) {
                return Box::pin(async { Ok(()) });
            }
            refresh_entered.notify_one();
            let refresh_released = refresh_released.clone();
            Box::pin(async move {
                refresh_released.notified().await;
                Ok(())
            })
        }
    });
    let rejected = Arc::new(AtomicUsize::new(0));
    backend.set_after({
        let rejected = rejected.clone();
        move |operation, outcome| {
            if is_record_write(operation) && !outcome.is_success() {
                rejected.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(async { Ok(()) })
        }
    });

    refresh_entered.notified().await;
    let commit = tokio::spawn({
        let mon = mon.clone();
        async move {
            let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
            record.locks = vec![TxLock::Key {
                key: logical_key(b"key"),
                typ: LockType::Write,
            }];
            mon.commit_tx(record).await
        }
    });
    // The paused clock advances only when every task waits, so the commit
    // write waits behind the refresh by then.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let released = tokio::time::Instant::now();
    refresh_released.notify_one();
    commit.await.unwrap().unwrap();

    assert_eq!(rejected.load(Ordering::SeqCst), 1);
    assert_eq!(
        released.elapsed(),
        Duration::ZERO,
        "the write must not wait"
    );
    assert_eq!(
        t.tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Committed)
    );
}

#[tokio::test]
async fn status() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon1, _t1) = new_test_monitor(b.clone());
    let (mon2, _t2) = new_test_monitor(b.clone());
    let key = logical_key(b"key1");
    let tx = tx_id(b"tx1");
    mon1.begin_tx(&tx);

    assert_eq!(mon1.tx_status(&tx).await.unwrap(), TxCommitStatus::Pending);
    assert_eq!(mon2.tx_status(&tx).await.unwrap(), TxCommitStatus::Pending);

    mon1.abort_owned_tx(&tx).await.unwrap();
    assert_eq!(mon1.tx_status(&tx).await.unwrap(), TxCommitStatus::Aborted);
    assert_eq!(mon2.tx_status(&tx).await.unwrap(), TxCommitStatus::Aborted);

    let tx = tx_id(b"tx2");
    mon1.begin_tx(&tx);
    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.locks = vec![TxLock::Key {
        key,
        typ: LockType::Write,
    }];
    mon1.commit_tx(record).await.unwrap();
    assert_eq!(
        mon1.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Committed
    );
    assert_eq!(
        mon2.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Committed
    );
}

#[tokio::test]
async fn losing_commit_observes_and_acknowledges_a_durable_wound() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (owner, _owner_ctx) = new_test_monitor(b.clone());
    let (wounder, _wounder_ctx) = new_test_monitor(b);
    let tx = tx_id(b"commit-loser");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    let recovery = TxRecoveryManifest {
        locks: vec![lock.clone()],
        ..TxRecoveryManifest::default()
    };
    owner.begin_persisted_tx(&tx, recovery).await.unwrap();

    assert_eq!(
        wounder.preempt_tx(&tx).await.unwrap(),
        TxFinalStatus::Aborted
    );

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    assert!(matches!(
        owner.commit_tx(record).await,
        Err(TransError::AlreadyFinalized)
    ));
    assert_eq!(owner.tx_status(&tx).await.unwrap(), TxCommitStatus::Wounded);
    assert_eq!(
        owner.await_tx_final(&tx).await.unwrap(),
        TxFinalStatus::Aborted
    );
    assert_eq!(
        owner.abort_owned_tx(&tx).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    assert_eq!(owner.tx_status(&tx).await.unwrap(), TxCommitStatus::Aborted);
}

// Regression: an unacknowledged wound is the anti-resurrection fence. It is
// final for the owner but cannot be physically reclaimed before the owner
// changes it to `Aborted`.
#[tokio::test]
async fn pinned_wound_cannot_be_reclaimed_or_resurrected() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (owner, _owner_ctx) = new_test_monitor(b.clone());
    let (wounder, wounder_ctx) = new_test_monitor(b);
    let tx = tx_id(b"reclaimed-wound");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        wounder.preempt_tx(&tx).await.unwrap(),
        TxFinalStatus::Aborted
    );

    let wounded = wounder_ctx
        .tx_records
        .get_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(
        wounder_ctx.tx_records.delete(&wounded).await,
        Err(StorageError::Precondition)
    ));

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    assert!(matches!(
        owner.commit_tx(record).await,
        Err(TransError::AlreadyFinalized)
    ));
}

// Regression for the lazy-object suspension gap: a holder owner can stop
// before its first Pending write. A foreign wound of the missing path must
// remain present for arbitrarily long and defeat the owner's later create.
#[tokio::test(start_paused = true)]
async fn missing_foreign_wound_fences_a_late_owner_create() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (owner, _owner_ctx) = new_test_monitor(b.clone());
    let (wounder, wounder_ctx) = new_test_monitor(b);
    let tx = tx_id(b"lazy-suspended-owner");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };

    let owner_operation = owner.begin_owner_operation(&tx).unwrap();
    owner.begin_tx(&tx);
    assert_eq!(
        wounder.preempt_tx(&tx).await.unwrap(),
        TxFinalStatus::Aborted
    );
    assert_eq!(
        wounder_ctx
            .tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::BlindWounded)
    );

    tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    assert!(matches!(
        owner.commit_tx(record).await,
        Err(TransError::AlreadyFinalized)
    ));

    owner_operation.complete();
    owner.abort_owned_tx(&tx).await.unwrap();
    assert_eq!(owner.tx_status(&tx).await.unwrap(), TxCommitStatus::Aborted);
}

// Regression (ADR-057): a commit write that landed while its acknowledgement
// was lost, and whose committed record GC then reclaimed, cannot establish
// its own outcome from storage — the durable evidence is gone. That must
// surface as the irreducible in-doubt outcome rather than an internal error,
// and the record must not be re-created, which would state a commit that a
// peer's wound may equally have decided.
#[tokio::test(start_paused = true)]
async fn commit_reports_in_doubt_when_its_landed_write_was_reclaimed() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let b: Arc<dyn Backend> = backend.clone();
    let (owner, _owner_ctx) = new_test_monitor(b.clone());
    let (_collector, collector_ctx) = new_test_monitor(b);
    let tx = tx_id(b"reclaimed-in-doubt");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();

    let reclaim = Arc::new(Mutex::new(Some((collector_ctx.tx_records.clone(), tx))));
    backend.set_after(move |operation, _outcome| {
        let reclaim = is_commit_write(operation)
            .then(|| reclaim.lock().unwrap().take())
            .flatten();
        let future: HookFuture = Box::pin(async move {
            let Some((tx_records, tx)) = reclaim else {
                return Ok(());
            };
            let committed = tx_records
                .get_at(&tx, Requirement::ANY)
                .await
                .expect("the commit write landed before its ack was lost");
            tx_records
                .delete(&committed)
                .await
                .expect("the committed record is reclaimable");
            Err(BackendError::Unavailable(
                "injected lost ack (landed, ack lost)".into(),
            ))
        });
        future
    });

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    let error = owner.commit_tx(record).await.unwrap_err();
    assert!(
        matches!(error, TransError::Storage(StorageError::Unavailable(_))),
        "expected an in-doubt outcome, got {error:?}"
    );
}

// A commit write that may have landed decides the outcome class of every
// later failure of the same commit. Here the write lands and its ack is
// lost, and then the read-back fails with an error that is not
// `Unavailable`. The commit can have happened, so the owner must report it
// in doubt, not as an internal error.
#[tokio::test(start_paused = true)]
async fn a_failed_read_back_after_an_in_doubt_commit_write_stays_in_doubt() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let b: Arc<dyn Backend> = backend.clone();
    let (owner, _owner_ctx) = new_test_monitor(b);
    let tx = tx_id(b"read-back-fails");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();

    let lost_ack = Arc::new(std::sync::atomic::AtomicBool::new(false));
    backend.set_after({
        let lost_ack = lost_ack.clone();
        move |operation, outcome| {
            let lose = is_commit_write(operation) && outcome.is_success();
            if lose {
                lost_ack.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let future: HookFuture = Box::pin(async move {
                if lose {
                    Err(BackendError::Unavailable(
                        "injected lost ack (landed, ack lost)".into(),
                    ))
                } else {
                    Ok(())
                }
            });
            future
        }
    });
    backend.set_before(move |operation| {
        let fail = lost_ack.load(std::sync::atomic::Ordering::SeqCst)
            && matches!(
                operation,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            );
        let future: HookFuture = Box::pin(async move {
            if fail {
                Err(BackendError::other("bad request"))
            } else {
                Ok(())
            }
        });
        future
    });

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    let error = owner.commit_tx(record).await.unwrap_err();
    assert!(
        matches!(error, TransError::Storage(StorageError::Unavailable(_))),
        "expected an in-doubt outcome, got {error:?}"
    );
}

// Regression (ADR-057): retrying an in-doubt commit is only useful while the
// record it would read is still there. GC may reclaim a landed write once
// the safety horizon has elapsed since that write, so the commit loop must
// give up within that horizon instead of retrying into a window where its
// own record has been erased.
//
// The horizon must use the same runtime monotonic time as retry sleeps.
// Measuring it with a raw wall clock would make the budget effectively
// unbounded while this test advances paused runtime time.
#[tokio::test(start_paused = true)]
async fn commit_gives_up_in_doubt_within_the_reclaim_horizon() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let b: Arc<dyn Backend> = backend.clone();
    let (owner, _owner_ctx) = new_test_monitor(b);
    let tx = tx_id(b"unconfirmable");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();

    // The commit write's ack is lost and every later read fails, so the
    // owner can never confirm whether the write landed.
    backend.set_after(|operation, _outcome| {
        let outage = is_commit_write(operation)
            || matches!(
                operation,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            );
        let future: HookFuture = Box::pin(async move {
            if outage {
                return Err(BackendError::Unavailable("injected outage".into()));
            }
            Ok(())
        });
        future
    });

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    let started = rt::Instant::now();
    let error = owner.commit_tx(record).await.unwrap_err();
    let elapsed = started.elapsed();

    assert!(
        matches!(error, TransError::Storage(StorageError::Unavailable(_))),
        "expected an in-doubt outcome, got {error:?}"
    );
    // The recovery read is bounded directly, so it cannot run a whole
    // backoff interval past the horizon.
    let horizon = owner.protocol_timing().pending_timeout();
    assert!(
        elapsed <= horizon + Duration::from_millis(100),
        "gave up after {elapsed:?}, past the {horizon:?} reclaim horizon"
    );
    assert!(
        elapsed > horizon / 2,
        "gave up after {elapsed:?}, far short of the {horizon:?} reclaim horizon"
    );
}

/// Whether `operation` is the CAS that flips a transaction
/// record to `committed`, which is the commit point a lost acknowledgement
/// puts in doubt.
fn is_commit_write(operation: &BackendOp<'_>) -> bool {
    matches!(
        operation,
        BackendOp::WriteIf { value, .. }
            if glassdb_storage::txrecord::status(value)
                .map(|status| status == TxCommitStatus::Committed)
                .unwrap_or(false)
    )
}

/// A commit-record write that the backend applies only when the test
/// releases it, while its caller already received `Unavailable`.
#[derive(Clone, Default)]
struct DelayedWrite(Arc<Mutex<Option<HeldWrite>>>);

/// The path, value, and expected revision of a held write. A create has no
/// expected revision.
type HeldWrite = (String, Vec<u8>, Option<glassdb_backend::Revision>);

impl DelayedWrite {
    fn hold(&self, operation: &BackendOp<'_>) {
        let held = match operation {
            BackendOp::WriteIf {
                path,
                value,
                expected,
            } => (path.to_string(), value.to_vec(), Some((*expected).clone())),
            BackendOp::WriteIfNotExists { path, value } => (path.to_string(), value.to_vec(), None),
            _ => panic!("only writes can be held"),
        };
        *self.0.lock().unwrap() = Some(held);
    }

    async fn release(&self, memory: &MemoryBackend) -> Result<(), BackendError> {
        let (path, value, expected) = self.0.lock().unwrap().take().expect("a held write");
        match expected {
            Some(expected) => memory.write_if(&path, value, &expected).await,
            None => memory.write_if_not_exists(&path, value).await,
        }
        .map(|_| ())
    }
}

// Regression: a `Pending` read after an in-doubt commit write proves only
// that the write had not landed yet. If it lands later and GC deletes the
// committed record, the retry is rejected and finds no record. The owner
// must report the outcome as in doubt, not as an abort.
#[tokio::test(start_paused = true)]
async fn commit_stays_in_doubt_when_a_delayed_write_lands_after_a_pending_read() {
    let memory = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (owner, _owner_ctx) = new_test_monitor(backend.clone());
    let (_collector, collector_ctx) = new_test_monitor(memory.clone());
    let tx = tx_id(b"delayed-commit");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();

    let delayed = DelayedWrite::default();
    let commit_writes = Arc::new(AtomicUsize::new(0));
    backend.set_before({
        let delayed = delayed.clone();
        let commit_writes = commit_writes.clone();
        let collector = collector_ctx.tx_records.clone();
        move |operation| {
            let attempt =
                is_commit_write(operation).then(|| commit_writes.fetch_add(1, Ordering::SeqCst));
            if attempt == Some(0) {
                delayed.hold(operation);
            }
            let delayed = delayed.clone();
            let memory = memory.clone();
            let collector = collector.clone();
            Box::pin(async move {
                match attempt {
                    Some(0) => Err(BackendError::Unavailable("injected delayed write".into())),
                    Some(1) => {
                        // The first attempt lands after the owner read
                        // `Pending`, then GC deletes the committed record.
                        delayed.release(&memory).await.unwrap();
                        let committed = collector.get_at(&tx, Requirement::ANY).await.unwrap();
                        assert_eq!(committed.value().unwrap().status, TxCommitStatus::Committed);
                        collector.delete(&committed).await.unwrap();
                        Ok(())
                    }
                    _ => Ok(()),
                }
            })
        }
    });

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    let error = owner.commit_tx(record).await.unwrap_err();
    assert!(
        matches!(error, TransError::Storage(StorageError::Unavailable(_))),
        "expected an in-doubt outcome, got {error:?}"
    );
    assert_eq!(commit_writes.load(Ordering::SeqCst), 2);
}

/// Makes the first commit write of `tx` land but report `Unavailable`.
/// Before the owner reads back, GC deletes the committed record and a peer
/// wounds the empty path, so the owner reads a blind wound.
fn land_reclaim_and_wound_the_first_commit(
    backend: &HookBackend,
    memory: Arc<MemoryBackend>,
    collector: TxRecordStore,
    wounder: Monitor,
    tx: TxId,
) {
    let delayed = DelayedWrite::default();
    let landed = Arc::new(AtomicBool::new(false));
    backend.set_before(move |operation| {
        let commit = match operation {
            BackendOp::WriteIf { value, .. } | BackendOp::WriteIfNotExists { value, .. } => {
                glassdb_storage::txrecord::status(value)
                    .is_ok_and(|status| status == TxCommitStatus::Committed)
            }
            _ => false,
        };
        let first = commit && !landed.swap(true, Ordering::SeqCst);
        if first {
            delayed.hold(operation);
        }
        let (delayed, memory, collector, wounder) = (
            delayed.clone(),
            memory.clone(),
            collector.clone(),
            wounder.clone(),
        );
        Box::pin(async move {
            if !first {
                return Ok(());
            }
            delayed.release(&memory).await.unwrap();
            let committed = collector.get_at(&tx, Requirement::ANY).await.unwrap();
            assert_eq!(committed.value().unwrap().status, TxCommitStatus::Committed);
            collector.delete(&committed).await.unwrap();
            assert_eq!(
                wounder.preempt_tx(&tx).await.unwrap(),
                TxFinalStatus::Aborted
            );
            Err(BackendError::Unavailable("injected landed write".into()))
        })
    });
}

// Regression (ADR-104): the owner replaced its pending record with the
// committed one, and the write landed in doubt. GC deleted it, and a peer
// wounded the empty path. GC never deletes a pending record, so the blind
// wound proves that the commit landed. The owner must not report an abort,
// and must not acknowledge the wound as `Aborted`.
#[tokio::test(start_paused = true)]
async fn a_blind_wound_after_a_pending_record_proves_the_commit() {
    let memory = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (owner, owner_ctx) = new_test_monitor(backend.clone());
    let (_collector, collector_ctx) = new_test_monitor(memory.clone());
    let (wounder, _wounder_ctx) = new_test_monitor(memory.clone());
    let tx = tx_id(b"reclaimed-replace");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();
    land_reclaim_and_wound_the_first_commit(
        &backend,
        memory.clone(),
        collector_ctx.tx_records.clone(),
        wounder,
        tx,
    );

    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.locks.push(lock);
    owner.commit_tx(record).await.unwrap();
    assert_eq!(
        owner.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Committed
    );
    assert_eq!(
        owner_ctx
            .tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::BlindWounded)
    );
}

// Regression (ADR-104): the commit write of a worker did not land and was in
// doubt. Before the worker read the record back, two local preemptions
// wounded it, and the second one acknowledged the wound. GC deleted the
// aborted record, and the worker took the blind wound of a peer for its own
// reclaimed commit.
#[tokio::test(start_paused = true)]
async fn repeated_preemption_during_commit_recovery_does_not_report_a_commit() {
    let memory = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    // The cache keeps no record. A cached abort would hide the late read.
    let (owner, _owner_ctx) = new_test_monitor_with_cache(
        backend.clone(),
        1,
        RetryTiming::uniform(RetrySchedule::default()),
        ProtocolTiming::default(),
    );
    let (_collector, collector_ctx) = new_test_monitor(memory.clone());
    let (wounder, _wounder_ctx) = new_test_monitor(memory);
    let tx = tx_id(b"worker");
    let recovery = TxRecoveryManifest {
        locks: vec![TxLock::TopologyParticipant {
            collection: CollectionAddress::root("test"),
        }],
        ..TxRecoveryManifest::default()
    };
    // A worker settles its operation before it writes its final record.
    let operation = owner.begin_owner_operation(&tx).unwrap();
    owner.begin_persisted_tx(&tx, recovery).await.unwrap();
    operation.complete();

    // The first commit write is lost and the first read-back is
    // unavailable, so the owner waits before the next read-back.
    let commit_failed = Arc::new(AtomicBool::new(false));
    let read_failed = Arc::new(AtomicBool::new(false));
    backend.set_before({
        let read_failed = read_failed.clone();
        move |operation| {
            let fail = match operation {
                BackendOp::WriteIf { value, .. } => {
                    glassdb_storage::txrecord::status(value)
                        .is_ok_and(|status| status == TxCommitStatus::Committed)
                        && !commit_failed.swap(true, Ordering::SeqCst)
                }
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. } => {
                    commit_failed.load(Ordering::SeqCst)
                        && !read_failed.swap(true, Ordering::SeqCst)
                }
                _ => false,
            };
            Box::pin(async move {
                if fail {
                    return Err(BackendError::Unavailable("injected".into()));
                }
                Ok(())
            })
        }
    });
    // The owner is not polled again until the record was reclaimed.
    let mut finish = std::pin::pin!(owner.finish_persisted_tx(&tx));
    tokio::select! {
        biased;
        result = &mut finish => panic!("the owner did not wait: {result:?}"),
        _ = async {
            while !read_failed.load(Ordering::SeqCst) {
                rt::yield_now().await;
            }
        } => {}
    }

    for _ in 0..2 {
        assert_eq!(owner.preempt_tx(&tx).await.unwrap(), TxFinalStatus::Aborted);
    }
    let stored = collector_ctx
        .tx_records
        .get_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    // GC deletes only an acknowledged abort.
    if stored.value().unwrap().status == TxCommitStatus::Aborted {
        collector_ctx.tx_records.delete(&stored).await.unwrap();
        wounder.preempt_tx(&tx).await.unwrap();
    }

    assert_eq!(finish.await.unwrap(), TxFinalStatus::Aborted);
    // The owner acknowledged the wound after its recovery ended.
    assert_eq!(owner.tx_status(&tx).await.unwrap(), TxCommitStatus::Aborted);
}

// Regression (ADR-104): the owner created its committed record, and the
// create landed in doubt. GC deleted it, and a peer wounded the empty path.
// The blind wound cannot tell this from a wound that came before the
// create, so the owner must report the outcome as in doubt and not replay
// a body that committed.
#[tokio::test(start_paused = true)]
async fn a_blind_wound_after_an_in_doubt_create_is_in_doubt() {
    let memory = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (owner, _owner_ctx) = new_test_monitor(backend.clone());
    let (_collector, collector_ctx) = new_test_monitor(memory.clone());
    let (wounder, _wounder_ctx) = new_test_monitor(memory.clone());
    let tx = tx_id(b"reclaimed-create");
    owner.begin_tx(&tx);
    land_reclaim_and_wound_the_first_commit(
        &backend,
        memory.clone(),
        collector_ctx.tx_records.clone(),
        wounder,
        tx,
    );

    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.locks.push(TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    });
    let result = owner.commit_tx(record).await;
    assert!(
        matches!(
            result,
            Err(TransError::Storage(StorageError::Unavailable(_)))
        ),
        "{result:?}"
    );
}

// Regression (ADR-059): a create of the committed record that is in doubt
// can land after a peer wounds the empty path. The owner must keep the
// wound pinned. If it acknowledged the wound, GC could delete `Aborted`,
// and the delayed create would then commit an identity that peers treat as
// aborted. The blind wound also cannot show that the commit lost, so the
// outcome is in doubt (ADR-104).
#[tokio::test(start_paused = true)]
async fn in_doubt_commit_create_keeps_a_later_wound_pinned() {
    let memory = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (owner, owner_ctx) = new_test_monitor(backend.clone());
    let (wounder, _wounder_ctx) = new_test_monitor(backend.clone());
    let tx = tx_id(b"delayed-create");

    let owner_operation = owner.begin_owner_operation(&tx).unwrap();
    owner.begin_tx(&tx);

    let delayed = DelayedWrite::default();
    let held = Arc::new(AtomicBool::new(false));
    backend.set_before({
        let delayed = delayed.clone();
        let held = held.clone();
        move |operation| {
            let hold = matches!(operation, BackendOp::WriteIfNotExists { value, .. }
                    if glassdb_storage::txrecord::status(value)
                        .is_ok_and(|status| status == TxCommitStatus::Committed))
                && !held.swap(true, Ordering::SeqCst);
            if hold {
                delayed.hold(operation);
            }
            let wounder = wounder.clone();
            Box::pin(async move {
                if !hold {
                    return Ok(());
                }
                // A peer wounds the identity before the owner reads back.
                assert_eq!(
                    wounder.preempt_tx(&tx).await.unwrap(),
                    TxFinalStatus::Aborted
                );
                Err(BackendError::Unavailable("injected delayed create".into()))
            })
        }
    });

    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.locks.push(TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    });
    // The blind wound cannot tell a commit that lost from one that landed
    // and that GC reclaimed, so the outcome stays in doubt (ADR-104).
    let result = owner.commit_tx(record).await;
    assert!(
        matches!(
            result,
            Err(TransError::Storage(StorageError::Unavailable(_)))
        ),
        "{result:?}"
    );
    owner_operation.complete();
    // The owner writes no abort-side record for a commit in doubt
    // (ADR-057), so nobody acknowledges the wound.
    assert_eq!(
        owner.abort_owned_tx(&tx).await.unwrap(),
        OwnerAbortOutcome::CommitOutcomePreserved
    );

    let wounded = owner_ctx
        .tx_records
        .get_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(
        wounded.value().unwrap().status,
        TxCommitStatus::BlindWounded
    );
    assert!(matches!(
        delayed.release(&memory).await,
        Err(BackendError::Precondition)
    ));
    assert_eq!(
        owner_ctx
            .tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::BlindWounded)
    );
}

#[tokio::test(start_paused = true)]
async fn commit_retries_status_read_after_rejected_cas() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let b: Arc<dyn Backend> = backend.clone();
    let (owner, _owner_ctx) = new_test_monitor(b.clone());
    let (_racer, racer_ctx) = new_test_monitor(b);
    let tx = tx_id(b"commit-read-retry");
    let lock = TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    };
    owner
        .begin_persisted_tx(
            &tx,
            TxRecoveryManifest {
                locks: vec![lock.clone()],
                ..TxRecoveryManifest::default()
            },
        )
        .await
        .unwrap();
    let pending = racer_ctx
        .tx_records
        .get_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    let mut refreshed = pending.value().unwrap().as_ref().clone();
    // A later refresh, so that the record changes.
    rt::sleep(Duration::from_secs(1)).await;
    refreshed.timestamp = Some(WallTime::now());

    let refresh = Arc::new(Mutex::new(Some((
        racer_ctx.tx_records.clone(),
        refreshed,
        pending,
    ))));
    let fail_next_read = Arc::new(AtomicBool::new(false));
    let failed_reads = Arc::new(AtomicUsize::new(0));
    backend.set_before({
        let refresh = refresh.clone();
        let fail_next_read = fail_next_read.clone();
        let failed_reads = failed_reads.clone();
        move |operation| {
            let is_commit = matches!(
                operation,
                BackendOp::WriteIf { value, .. }
                    if glassdb_storage::txrecord::status(value)
                        .map(|status| status == TxCommitStatus::Committed)
                        .unwrap_or(false)
            );
            let refresh = is_commit.then(|| refresh.lock().unwrap().take()).flatten();
            let fail_read = matches!(
                operation,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && fail_next_read.swap(false, Ordering::SeqCst);
            let fail_next_read = fail_next_read.clone();
            let failed_reads = failed_reads.clone();
            let future: HookFuture = Box::pin(async move {
                if let Some((tx_records, pending, expected)) = refresh {
                    tx_records
                        .set_if(&pending, &expected)
                        .await
                        .expect("the competing pending refresh should win");
                    fail_next_read.store(true, Ordering::SeqCst);
                }
                if fail_read {
                    failed_reads.fetch_add(1, Ordering::SeqCst);
                    return Err(BackendError::Unavailable(
                        "injected status read failure".into(),
                    ));
                }
                Ok(())
            });
            future
        }
    });

    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.locks.push(lock);
    owner.commit_tx(record).await.unwrap();

    assert_eq!(failed_reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        owner.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Committed
    );
}

#[tokio::test]
async fn preempt_tx_returns_the_status_that_won() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, _t) = new_test_monitor(b);
    let pending = tx_id(b"pending");
    mon.begin_tx(&pending);
    assert_eq!(
        mon.preempt_tx(&pending).await.unwrap(),
        TxFinalStatus::Aborted
    );

    let committed = tx_id(b"committed");
    mon.begin_tx(&committed);
    let mut record = TxRecord::new(committed, TxCommitStatus::Committed);
    record.locks.push(TxLock::Key {
        key: logical_key(b"key"),
        typ: LockType::Write,
    });
    mon.commit_tx(record).await.unwrap();
    assert_eq!(
        mon.preempt_tx(&committed).await.unwrap(),
        TxFinalStatus::Committed
    );
}

#[tokio::test]
async fn quiescent_local_wound_writes_aborted_without_wounded() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let written = Arc::new(Mutex::new(Vec::new()));
    backend.set_before({
        let written = written.clone();
        move |operation| {
            let status = match operation {
                BackendOp::WriteIf { value, .. } | BackendOp::WriteIfNotExists { value, .. } => {
                    glassdb_storage::txrecord::status(value).ok()
                }
                _ => None,
            };
            if let Some(status) = status {
                written.lock().unwrap().push(status);
            }
            Box::pin(async { Ok(()) })
        }
    });
    let b: Arc<dyn Backend> = backend;
    let (mon, ctx) = new_test_monitor(b);
    let tx = tx_id(b"local-quiescent");

    let owner = mon.begin_owner_operation(&tx).unwrap();
    mon.begin_tx(&tx);
    owner.complete();

    assert_eq!(mon.preempt_tx(&tx).await.unwrap(), TxFinalStatus::Aborted);
    assert_eq!(
        written.lock().unwrap().as_slice(),
        [TxCommitStatus::Aborted]
    );
    assert_eq!(
        ctx.tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Aborted)
    );
}

#[tokio::test]
async fn active_local_wound_is_pinned_before_owner_acknowledgement() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let written = Arc::new(Mutex::new(Vec::new()));
    backend.set_before({
        let written = written.clone();
        move |operation| {
            let status = match operation {
                BackendOp::WriteIf { value, .. } | BackendOp::WriteIfNotExists { value, .. } => {
                    glassdb_storage::txrecord::status(value).ok()
                }
                _ => None,
            };
            if let Some(status) = status {
                written.lock().unwrap().push(status);
            }
            Box::pin(async { Ok(()) })
        }
    });
    let b: Arc<dyn Backend> = backend;
    let (mon, ctx) = new_test_monitor(b);
    let tx = tx_id(b"local-active");

    let owner = mon.begin_owner_operation(&tx).unwrap();
    mon.begin_tx(&tx);
    assert_eq!(mon.preempt_tx(&tx).await.unwrap(), TxFinalStatus::Aborted);
    assert_eq!(
        mon.tx_status(&tx).await.unwrap(),
        TxCommitStatus::BlindWounded
    );
    assert_eq!(
        written.lock().unwrap().as_slice(),
        [TxCommitStatus::BlindWounded]
    );

    owner.complete();
    assert_eq!(
        mon.abort_owned_tx(&tx).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    assert_eq!(
        written.lock().unwrap().as_slice(),
        [TxCommitStatus::BlindWounded, TxCommitStatus::Aborted]
    );
    assert_eq!(
        ctx.tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Aborted)
    );
}

#[tokio::test]
async fn dropped_owner_operation_cannot_acknowledge_its_own_wound() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, ctx) = new_test_monitor(b);
    let tx = tx_id(b"local-unresolved");

    let owner = mon.begin_owner_operation(&tx).unwrap();
    mon.begin_tx(&tx);
    drop(owner);

    assert_eq!(mon.preempt_tx(&tx).await.unwrap(), TxFinalStatus::Aborted);
    assert_eq!(
        mon.abort_owned_tx(&tx).await.unwrap(),
        OwnerAbortOutcome::Pinned
    );
    assert!(!mon.is_tracked_local(&tx));
    assert_eq!(
        ctx.tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::BlindWounded)
    );
}

#[tokio::test]
async fn cancellation_after_commit_write_dispatch_does_not_invent_a_wound() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, ctx) = new_test_monitor(b);
    let tx = tx_id(b"terminal-dispatched");

    let owner = mon.begin_owner_operation(&tx).unwrap();
    mon.begin_tx(&tx);
    mon.begin_commit_write(&tx).unwrap();
    drop(owner);

    assert!(matches!(
        mon.abort_owned_tx(&tx).await,
        Err(TransError::Storage(StorageError::Unavailable(_)))
    ));
    assert!(matches!(
        ctx.tx_records.get_at(&tx, Requirement::ANY).await,
        Err(StorageError::NotFound)
    ));
}

/// The owner refreshes its pending record before the first wound CAS and
/// again while the wounder waits after each rejected CAS. A wound CAS
/// from the status read before the wait would never land.
#[tokio::test(start_paused = true)]
async fn preempt_tx_lands_while_the_owner_refreshes_during_each_wait() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (mon, _wounder) = new_test_monitor(backend.clone());
    let (_owner_mon, owner) = new_test_monitor(memory);
    let tx = tx_id(b"refresh-during-wait");
    owner
        .tx_records
        .set(&TxRecord::new(tx, TxCommitStatus::Pending))
        .await
        .unwrap();
    let refreshes = Arc::new(AtomicUsize::new(0));
    let refresh = {
        let tx_records = owner.tx_records.clone();
        let refreshes = refreshes.clone();
        move || {
            let tx_records = tx_records.clone();
            let n = refreshes.fetch_add(1, Ordering::SeqCst) as u64 + 1;
            Box::pin(async move {
                let observed = tx_records.get_at(&tx, Requirement::ANY).await.unwrap();
                let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
                record.timestamp = Some(WallTime::from_unix_nanos(n));
                tx_records.set_if(&record, &observed).await.unwrap();
                Ok(())
            }) as HookFuture
        }
    };
    let is_wound = |operation: &BackendOp<'_>| {
        matches!(
            operation,
            BackendOp::WriteIf { value, .. }
                if glassdb_storage::txrecord::status(value)
                    .is_ok_and(|status| status == TxCommitStatus::Wounded)
        )
    };
    let wound_writes = Arc::new(AtomicUsize::new(0));
    backend.set_before({
        let refresh = refresh.clone();
        let wound_writes = wound_writes.clone();
        move |operation| {
            if is_wound(operation) && wound_writes.fetch_add(1, Ordering::SeqCst) == 0 {
                return refresh();
            }
            Box::pin(async { Ok(()) })
        }
    });
    let rejected = Arc::new(AtomicBool::new(false));
    backend.set_after(move |operation, outcome| {
        if is_wound(operation) && !outcome.is_success() {
            rejected.store(true, Ordering::SeqCst);
        }
        let reads_status = matches!(
            operation,
            BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
        );
        if reads_status && rejected.swap(false, Ordering::SeqCst) {
            return refresh();
        }
        Box::pin(async { Ok(()) })
    });

    let preempted = tokio::time::timeout(Duration::from_secs(60), mon.preempt_tx(&tx))
        .await
        .expect("the wound must land while the owner refreshes");
    assert_eq!(preempted.unwrap(), TxFinalStatus::Aborted);
    assert_eq!(wound_writes.load(Ordering::SeqCst), 2);
    assert_eq!(refreshes.load(Ordering::SeqCst), 2);
}

/// A refresh of the live owner rejects the first wound. The wound is sent
/// again after a delay of the contention schedule, not of the long wait
/// schedule.
#[tokio::test(start_paused = true)]
async fn preempt_tx_sends_a_rejected_wound_again_on_the_contention_schedule() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let retry = RetryTiming {
        contention: RetrySchedule {
            initial_interval: Duration::from_millis(10),
            max_interval: Duration::from_millis(10),
        },
        wait: RetrySchedule {
            initial_interval: Duration::from_secs(60),
            max_interval: Duration::from_secs(60),
        },
        ..RetryTiming::default()
    };
    let (mon, _wounder) =
        new_test_monitor_with_retry(backend.clone(), retry, ProtocolTiming::default());
    let (_owner_mon, owner) = new_test_monitor(memory);
    let tx = tx_id(b"refresh-rejects-wound");
    let pending = owner
        .tx_records
        .set(&TxRecord::new(tx, TxCommitStatus::Pending))
        .await
        .unwrap();
    let mut refreshed = TxRecord::new(tx, TxCommitStatus::Pending);
    refreshed.timestamp = Some(WallTime::from_unix_nanos(1));
    let refresh = Arc::new(Mutex::new(Some((
        owner.tx_records.clone(),
        refreshed,
        pending,
    ))));
    let wound_writes = Arc::new(AtomicUsize::new(0));
    backend.set_before({
        let wound_writes = wound_writes.clone();
        move |operation| {
            let is_wound = matches!(
                operation,
                BackendOp::WriteIf { value, .. }
                    if glassdb_storage::txrecord::status(value)
                        .is_ok_and(|status| status == TxCommitStatus::Wounded)
            );
            let refresh = if is_wound {
                wound_writes.fetch_add(1, Ordering::SeqCst);
                refresh.lock().unwrap().take()
            } else {
                None
            };
            Box::pin(async move {
                if let Some((tx_records, record, expected)) = refresh {
                    tx_records.set_if(&record, &expected).await.unwrap();
                }
                Ok(())
            }) as HookFuture
        }
    });

    let started = tokio::time::Instant::now();
    assert_eq!(mon.preempt_tx(&tx).await.unwrap(), TxFinalStatus::Aborted);
    assert_eq!(wound_writes.load(Ordering::SeqCst), 2);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the rejected wound waited {:?}",
        started.elapsed()
    );
}

/// Whether `operation` writes a final status to the record of `tx`.
fn is_final_record_write(operation: &BackendOp<'_>, tx: TxId) -> bool {
    matches!(
        operation,
        BackendOp::WriteIf { value, .. } | BackendOp::WriteIfNotExists { value, .. }
            if glassdb_storage::txrecord::status(value).is_ok_and(TxCommitStatus::is_final)
    ) && testing::is_record_op(operation, tx)
}

/// Starts a local owner of `tx` whose refresh runs, and a local waiter
/// for its final status.
async fn local_owner_with_a_waiter(
    backend: &Arc<HookBackend>,
    tx: TxId,
) -> (Monitor, TestCtx, tokio::task::JoinHandle<TxFinalStatus>) {
    let (mon, owner) = new_test_monitor(backend.clone());
    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();
    mon.start_refresh_tx(&tx);
    let waiter = tokio::spawn({
        let mon = mon.clone();
        async move { mon.await_tx_final(&tx).await.unwrap() }
    });
    tokio::task::yield_now().await;
    (mon, owner, waiter)
}

/// Checks that the local waiter of `tx` ends with an abort, although the
/// stored record of `tx` is still pending.
async fn assert_local_waiter_sees_an_abort(
    owner: &TestCtx,
    waiter: tokio::task::JoinHandle<TxFinalStatus>,
    tx: TxId,
) {
    let stored = owner
        .tx_records
        .commit_status_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(stored.status(), Some(TxCommitStatus::Pending));
    // A waiter for a local owner has no poll, so only the close can wake
    // it, and any timeout shows that it did.
    let status = tokio::time::timeout(Duration::from_millis(1), waiter)
        .await
        .expect("the close must wake the local waiter");
    assert_eq!(status.unwrap(), TxFinalStatus::Aborted);
}

// Regression: an older local transaction wounds a local owner, and the
// wound write fails with a definite error. The owner cannot commit any
// more, so its local waiters treat it as aborted. Before, they waited for
// a final status that nothing in this instance would learn, while another
// instance could wound the owner and take its locks.
#[tokio::test(start_paused = true)]
async fn a_failed_wound_of_a_local_owner_aborts_it_for_local_waiters() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory);
    let tx = tx_id(b"failed-local-wound");
    let (mon, owner, waiter) = local_owner_with_a_waiter(&backend, tx).await;
    backend.set_before(move |operation| {
        let reject = is_final_record_write(operation, tx);
        Box::pin(async move {
            if reject {
                return Err(BackendError::other("injected rejection"));
            }
            Ok(())
        }) as HookFuture
    });

    assert!(mon.preempt_tx(&tx).await.is_err());
    assert_local_waiter_sees_an_abort(&owner, waiter, tx).await;
    assert_eq!(mon.known_final_status(&tx), Some(TxCommitStatus::Aborted));
    assert!(mon.is_wounded(&tx).await.unwrap());
}

// Regression: a wound of a local owner is cancelled before it settles, as
// the deadlock timeout of lock acquisition does. The local waiters treat
// the owner as aborted, as after a failed wound.
#[tokio::test(start_paused = true)]
async fn a_cancelled_wound_of_a_local_owner_aborts_it_for_local_waiters() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory);
    let tx = tx_id(b"cancelled-local-wound");
    let (mon, owner, waiter) = local_owner_with_a_waiter(&backend, tx).await;
    backend.set_before(move |operation| {
        let hold = is_final_record_write(operation, tx);
        Box::pin(async move {
            if hold {
                std::future::pending::<()>().await;
            }
            Ok(())
        }) as HookFuture
    });

    let mut wound = Box::pin(mon.preempt_tx(&tx));
    assert!(futures::poll!(&mut wound).is_pending());
    drop(wound);
    assert_local_waiter_sees_an_abort(&owner, waiter, tx).await;
}

// An owner whose commit write started can still commit, so a wound does
// not abort it for local waiters.
#[tokio::test(start_paused = true)]
async fn a_wound_during_the_commit_write_does_not_abort_the_owner_locally() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory);
    let tx = tx_id(b"wounded-while-committing");
    let (mon, _owner) = new_test_monitor(backend.clone());
    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();
    backend.set_before(move |operation| {
        let hold = is_final_record_write(operation, tx);
        Box::pin(async move {
            if hold {
                std::future::pending::<()>().await;
            }
            Ok(())
        }) as HookFuture
    });

    let mut commit = Box::pin(commit_with_a_lock(&mon, tx));
    assert!(futures::poll!(&mut commit).is_pending());
    let mut wound = Box::pin(mon.preempt_tx(&tx));
    assert!(futures::poll!(&mut wound).is_pending());
    assert_eq!(mon.known_final_status(&tx), None);
}

#[tokio::test(start_paused = true)]
async fn preempt_tx_retries_a_pending_refresh() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let b: Arc<dyn Backend> = backend.clone();
    let (mon, _wounder) = new_test_monitor(b.clone());
    let (_owner_mon, owner) = new_test_monitor(b.clone());
    let tx = tx_id(b"refresh-before-wound");
    let pending = owner
        .tx_records
        .set(&TxRecord::new(tx, TxCommitStatus::Pending))
        .await
        .unwrap();

    let mut refreshed = TxRecord::new(tx, TxCommitStatus::Pending);
    refreshed.locks.push(TxLock::Key {
        key: logical_key(b"new-lock"),
        typ: LockType::Write,
    });
    let refresh = Arc::new(Mutex::new(Some((
        owner.tx_records.clone(),
        refreshed.clone(),
        pending,
    ))));
    let wound_writes = Arc::new(AtomicUsize::new(0));
    let fail_next_read = Arc::new(AtomicBool::new(false));
    let failed_reads = Arc::new(AtomicUsize::new(0));
    backend.set_before({
        let refresh = refresh.clone();
        let wound_writes = wound_writes.clone();
        let fail_next_read = fail_next_read.clone();
        let failed_reads = failed_reads.clone();
        move |operation| {
            let is_wound = matches!(
                operation,
                BackendOp::WriteIf { value, .. }
                    if glassdb_storage::txrecord::status(value)
                        .map(|status| status == TxCommitStatus::Wounded)
                        .unwrap_or(false)
            );
            let refresh = if is_wound {
                wound_writes.fetch_add(1, Ordering::SeqCst);
                refresh.lock().unwrap().take()
            } else {
                None
            };
            let fail_read = matches!(
                operation,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && fail_next_read.swap(false, Ordering::SeqCst);
            let fail_next_read = fail_next_read.clone();
            let failed_reads = failed_reads.clone();
            let future: HookFuture = Box::pin(async move {
                if let Some((tx_records, pending, expected)) = refresh {
                    tx_records
                        .set_if(&pending, &expected)
                        .await
                        .expect("the competing pending refresh should win");
                    fail_next_read.store(true, Ordering::SeqCst);
                }
                if fail_read {
                    failed_reads.fetch_add(1, Ordering::SeqCst);
                    return Err(BackendError::Unavailable(
                        "injected status read failure".into(),
                    ));
                }
                Ok(())
            });
            future
        }
    });

    assert_eq!(mon.preempt_tx(&tx).await.unwrap(), TxFinalStatus::Aborted);
    assert_eq!(wound_writes.load(Ordering::SeqCst), 2);
    assert_eq!(failed_reads.load(Ordering::SeqCst), 1);
    let (_verify_mon, verify) = new_test_monitor(b);
    let final_record = verify
        .tx_records
        .get_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    // The wound replaced the refreshed record, and it holds no manifest
    // (ADR-095).
    let final_record = final_record.value().unwrap();
    assert_eq!(final_record.status, TxCommitStatus::Wounded);
    assert!(final_record.locks.is_empty());
}

impl CommittedValue {
    fn known(self) -> KeyCommitStatus {
        match self {
            CommittedValue::Known(value) => value,
            other => panic!("expected a known value, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn committed_value() {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let b: Arc<dyn Backend> = Arc::new(backend);
    let (mon1, _t1) = new_test_monitor(b.clone());
    let (mon2, _t2) = new_test_monitor(b.clone());
    let key = logical_key(b"key");

    let tx = tx_id(b"tx2");
    mon1.begin_tx(&tx);
    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.writes = vec![TxWriteForTest::w(&key, b"val1")];
    record.locks = vec![TxLock::Key {
        key: key.clone(),
        typ: LockType::Write,
    }];
    mon1.commit_tx(record).await.unwrap();

    let cs = mon1
        .committed_value(&key, &tx, mon1.current_requirement())
        .await
        .unwrap()
        .known();
    assert_eq!(cs.status, TxCommitStatus::Committed);
    assert_eq!(&*cs.value.value, b"val1");
    // From a remote monitor.
    let cs = mon2
        .committed_value(&key, &tx, mon2.current_requirement())
        .await
        .unwrap()
        .known();
    assert_eq!(cs.status, TxCommitStatus::Committed);
    assert_eq!(&*cs.value.value, b"val1");

    operations.lock().unwrap().clear();
    let cs = mon2
        .committed_value(&key, &tx, mon2.current_requirement())
        .await
        .unwrap()
        .known();
    assert_eq!(&*cs.value.value, b"val1");

    // A key the transaction didn't write.
    let key2 = logical_key(b"key2");
    let cs = mon2
        .committed_value(&key2, &tx, mon2.current_requirement())
        .await
        .unwrap()
        .known();
    assert_eq!(cs.status, TxCommitStatus::Committed);
    assert!(cs.value.not_written);
    assert!(
        operations.lock().unwrap().is_empty(),
        "cached immutable values need no backend request at a later bound"
    );
}

#[tokio::test]
async fn await_local_tx_final() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon1, _t1) = new_test_monitor(b);
    let tx = tx_id(b"tx1");
    mon1.begin_tx(&tx);

    let ch1 = {
        let mon = mon1.clone();
        rt::spawn(async move { mon.await_tx_final(&tx).await })
    };
    let ch2 = {
        let mon = mon1.clone();
        rt::spawn(async move { mon.await_tx_final(&tx).await })
    };
    wait_for_waiters(&mon1, &tx, 2).await;

    mon1.abort_owned_tx(&tx).await.unwrap();
    assert_eq!(ch1.await.unwrap().unwrap(), TxFinalStatus::Aborted);
    assert_eq!(ch2.await.unwrap().unwrap(), TxFinalStatus::Aborted);
}

#[tokio::test]
async fn await_remote_tx_final_coalesces_waiters() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon1, _t1) = new_test_monitor(b.clone());
    let (mon2, _t2) = new_test_monitor(b.clone());
    let tx = tx_id(b"tx1");
    mon1.begin_tx(&tx);

    let mut waits = Vec::new();
    for _ in 0..3 {
        let mon = mon2.clone();
        waits.push(rt::spawn(async move { mon.await_tx_final(&tx).await }));
    }
    wait_for_waiters(&mon2, &tx, 3).await;

    mon1.abort_owned_tx(&tx).await.unwrap();

    for wait in waits {
        assert_eq!(wait.await.unwrap().unwrap(), TxFinalStatus::Aborted);
    }
}

#[tokio::test]
async fn await_final_uses_final_status_cache() {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let b: Arc<dyn Backend> = Arc::new(backend);
    let (mon, _t) = new_test_monitor(b);
    let tx = tx_id(b"committed");
    let key = logical_key(b"key");
    mon.begin_tx(&tx);
    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.locks.push(TxLock::Key {
        key,
        typ: LockType::Write,
    });
    mon.commit_tx(record).await.unwrap();
    operations.lock().unwrap().clear();

    assert_eq!(
        mon.await_tx_final(&tx).await.unwrap(),
        TxFinalStatus::Committed
    );
    assert!(
        operations.lock().unwrap().is_empty(),
        "a cached final status must not spawn a remote poll"
    );
}

#[tokio::test]
async fn await_final_treats_a_pinned_wound_as_aborted() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, _t) = new_test_monitor(b);
    let tx = tx_id(b"local-wound");
    mon.begin_tx(&tx);

    let observed = mon
        .inner
        .tx_records
        .commit_status_at(&tx, Requirement::ANY)
        .await
        .unwrap()
        .observation;
    assert_eq!(
        mon.try_wound_observed(&tx, &observed)
            .await
            .unwrap()
            .0
            .status(),
        Some(TxCommitStatus::BlindWounded)
    );
    assert_eq!(
        mon.tx_status(&tx).await.unwrap(),
        TxCommitStatus::BlindWounded
    );
    assert_eq!(
        mon.await_tx_final(&tx).await.unwrap(),
        TxFinalStatus::Aborted
    );
}

#[tokio::test]
async fn await_final_propagates_polling_errors() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    backend.set_before(|operation| {
        let fail = matches!(
            operation,
            BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
        );
        let future: HookFuture = Box::pin(async move {
            if fail {
                Err(BackendError::Unavailable(
                    "injected transaction-status read failure".into(),
                ))
            } else {
                Ok(())
            }
        });
        future
    });
    let b: Arc<dyn Backend> = backend;
    let (mon, _t) = new_test_monitor(b);
    let tx = tx_id(b"remote");

    assert!(matches!(
        mon.await_tx_final(&tx).await,
        Err(TransError::Storage(StorageError::Unavailable(_)))
    ));
}

#[tokio::test(start_paused = true)]
async fn await_final_is_cancelled_when_dropped() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, _t) = new_test_monitor(b);
    let tx = tx_id(b"pending");
    mon.begin_tx(&tx);

    assert!(
        rt::timeout(Duration::from_millis(1), mon.await_tx_final(&tx),)
            .await
            .is_err()
    );
    assert!(
        mon.shard_for(&tx)
            .lock()
            .unwrap()
            .transactions
            .get(&tx)
            .is_some_and(|entry| entry.waiters.iter().all(|waiter| waiter.is_closed()))
    );

    mon.abort_owned_tx(&tx).await.unwrap();
    assert!(
        !mon.shard_for(&tx)
            .lock()
            .unwrap()
            .transactions
            .contains_key(&tx)
    );
}

#[tokio::test(start_paused = true)]
async fn refresh_keeps_pending() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, t) = new_test_monitor(b.clone());
    let tx = tx_id(b"tx1");
    mon.begin_tx(&tx);
    mon.start_refresh_tx(&tx);

    // Advance well past the pending timeout. Refresh keeps it alive.
    tokio::time::sleep(std::time::Duration::from_secs(15)).await;

    let st = t
        .tx_records
        .commit_status_at(&tx, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(st.status(), Some(TxCommitStatus::Pending));

    // A separate monitor should still see it as pending (not expired).
    let (mon2, _t2) = new_test_monitor(b);
    assert_eq!(mon2.tx_status(&tx).await.unwrap(), TxCommitStatus::Pending);

    mon.abort_owned_tx(&tx).await.unwrap();
}

/// Whether `operation` creates a pending transaction record.
fn is_pending_create(operation: &BackendOp<'_>) -> bool {
    matches!(
        operation,
        BackendOp::WriteIfNotExists { value, .. }
            if glassdb_storage::txrecord::status(value)
                .is_ok_and(|status| status == TxCommitStatus::Pending)
    )
}

/// Commits `tx` with a recorded lock, so that the commit writes a record.
async fn commit_with_a_lock(mon: &Monitor, tx: TxId) -> Result<(), TransError> {
    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.locks.push(TxLock::TopologyParticipant {
        collection: CollectionAddress::root("test"),
    });
    mon.commit_tx(record).await
}

// Regression (ADR-111): the first create of the pending record reports
// `Unavailable`, and the backend applies it later. If the identity
// committed, the create could land after GC deleted the committed record,
// and a wound of it would state that the identity never committed. The
// identity must not commit, and its owner acknowledges the abort.
#[tokio::test(start_paused = true)]
async fn a_pending_create_in_doubt_stops_the_commit() {
    let memory = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (mon, t) = new_test_monitor(backend.clone());
    let tx = tx_id(b"in-doubt-pending");
    let delayed = DelayedWrite::default();
    let held = Arc::new(AtomicBool::new(false));
    backend.set_before({
        let delayed = delayed.clone();
        move |operation| {
            let hold = is_pending_create(operation) && !held.swap(true, Ordering::SeqCst);
            if hold {
                delayed.hold(operation);
            }
            Box::pin(async move {
                if hold {
                    Err(BackendError::Unavailable("held pending create".into()))
                } else {
                    Ok(())
                }
            })
        }
    });
    mon.begin_persisted_tx(&tx, TxRecoveryManifest::default())
        .await
        .unwrap();

    let result = commit_with_a_lock(&mon, tx).await;
    assert!(
        matches!(result, Err(TransError::AlreadyFinalized)),
        "{result:?}"
    );
    assert_eq!(
        mon.abort_owned_tx(&tx).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    assert!(matches!(
        delayed.release(&memory).await,
        Err(BackendError::Precondition)
    ));
    assert_eq!(
        t.tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Aborted)
    );
}

// ADR-111: the refresh sends the first create of the pending record, and
// the backend has not answered it when the owner commits. The answer is
// `Unavailable`, and the backend can still apply the create, so the
// identity must not commit.
#[tokio::test(start_paused = true)]
async fn a_refresh_create_without_an_answer_stops_the_commit() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (mon, t) = new_test_monitor(backend.clone());
    let tx = tx_id(b"unanswered");
    let sent = Arc::new(AtomicBool::new(false));
    backend.set_before({
        let sent = sent.clone();
        move |operation| {
            let pending_create = is_pending_create(operation);
            sent.fetch_or(pending_create, Ordering::SeqCst);
            Box::pin(async move {
                if !pending_create {
                    return Ok(());
                }
                rt::sleep(Duration::from_secs(1)).await;
                Err(BackendError::Unavailable("unanswered create".into()))
            })
        }
    });
    mon.begin_tx(&tx);
    mon.start_refresh_tx(&tx);
    while !sent.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let result = commit_with_a_lock(&mon, tx).await;
    assert!(
        matches!(result, Err(TransError::AlreadyFinalized)),
        "{result:?}"
    );
    assert!(matches!(
        t.tx_records.get_at(&tx, Requirement::ANY).await,
        Err(StorageError::NotFound)
    ));
}

// Regression (review 1.1 / ADR-022): the lazily-materialized pending record
// the refresher writes must carry the transaction's recorded lock set, so a
// dead pending transaction still describes its own recovery manifest for GC to
// prune. Recording locks before the refresher fires must land on the record.
#[tokio::test(start_paused = true)]
async fn refresh_records_locks() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, t) = new_test_monitor(b.clone());
    let tx = tx_id(b"tx1");
    let locks = vec![TxLock::Key {
        key: logical_key(b"k"),
        typ: LockType::Write,
    }];
    mon.begin_tx(&tx);
    mon.add_tx_locks(&tx, locks.clone());
    mon.start_refresh_tx(&tx);

    // Advance past the refresh interval so the refresher materializes the
    // pending record.
    tokio::time::sleep(std::time::Duration::from_secs(15)).await;

    let observed = t.tx_records.get_at(&tx, Requirement::ANY).await.unwrap();
    let stored = observed.value().unwrap();
    assert_eq!(stored.status, TxCommitStatus::Pending);
    assert_eq!(stored.locks, locks);

    mon.abort_owned_tx(&tx).await.unwrap();
}

// The clock of this instance can be ahead of the clock of the holder by the
// allowed skew, so at first sight a lease expires only after the timeout
// and the skew.
#[tokio::test(start_paused = true)]
async fn a_lease_at_first_sight_expires_after_the_timeout_and_the_skew() {
    let timing = ProtocolTiming::default();
    let (mon, t) = new_test_monitor_with_timing(Arc::new(MemoryBackend::new()), timing);
    let expiry = timing.pending_timeout() + timing.max_clock_skew();
    // (name, age, status)
    let cases = [
        ("within", expiry, TxCommitStatus::Pending),
        (
            "after",
            expiry + Duration::from_nanos(1),
            TxCommitStatus::Wounded,
        ),
    ];
    for (name, age, status) in cases {
        let tx = tx_id(name.as_bytes());
        let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
        record.timestamp = Some(WallTime::ago(age));
        t.tx_records.set(&record).await.unwrap();
        assert_eq!(mon.tx_status(&tx).await.unwrap(), status, "{name}");
    }
}

// ADR-024: a peer that repeatedly polls a *live* holder over a span far
// beyond the pending timeout never reclaims it, because the refresher bumps
// the lease timestamp halfway through each interval, so the observer always
// sees progress (neither the absolute lease nor the relative no-progress
// check fires).
#[tokio::test(start_paused = true)]
async fn live_holder_not_reclaimed_across_long_wait() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (mon, _t) = new_test_monitor(b.clone());
    let (observer, _o) = new_test_monitor(b.clone());
    let tx = tx_id(b"live");
    mon.begin_tx(&tx);
    mon.start_refresh_tx(&tx);

    // 50s total, far past the 15s timeout, polled every 5s.
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(
            observer.tx_status(&tx).await.unwrap(),
            TxCommitStatus::Pending
        );
    }

    mon.abort_owned_tx(&tx).await.unwrap();
    assert_eq!(
        observer.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Aborted
    );
}

// ADR-024: a crashed holder whose pending record exists but stops being
// refreshed is reclaimed within the pending timeout by the observer-relative
// no-progress check — even though its absolute (skew-padded) lease is nowhere
// near expiry — once a watcher has seen it make no progress for that long.
#[tokio::test(start_paused = true)]
async fn dead_holder_reclaimed_by_relative_progress() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let timing = ProtocolTiming::new(Duration::from_nanos(1), Duration::from_secs(30));
    let (mon, t) = new_test_monitor_with_timing(b.clone(), timing);
    let tx = tx_id(b"dead");

    // A pending record stamped "now" that never refreshes (a crashed
    // holder). Its absolute lease includes both the pending timeout and
    // skew allowance, so only the relative check can reclaim it sooner.
    let mut record = TxRecord::new(tx, TxCommitStatus::Pending);
    record.timestamp = Some(WallTime::now());
    t.tx_records.set(&record).await.unwrap();

    // First sight records the progress baseline; still pending.
    assert_eq!(mon.tx_status(&tx).await.unwrap(), TxCommitStatus::Pending);

    // No progress for longer than the timeout on the observer's own clock.
    rt::sleep(timing.pending_timeout() * 2).await;

    // The stalled holder is pinned as wounded, well before its absolute
    // lease would have expired.
    assert_eq!(mon.tx_status(&tx).await.unwrap(), TxCommitStatus::Wounded);
}

#[tokio::test(start_paused = true)]
async fn unknown_recheck_preserves_a_concurrent_commit() {
    let b: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let timing = ProtocolTiming::new(Duration::from_nanos(1), Duration::ZERO);
    let (observer, _o) = new_test_monitor_with_timing(b.clone(), timing);
    let (_owner, owner) = new_test_monitor(b.clone());
    let tx = tx_id(b"committed-during-unknown-grace");

    assert_eq!(
        observer.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Pending
    );
    rt::sleep(timing.pending_timeout() * 2).await;

    owner
        .tx_records
        .set(&TxRecord::new(tx, TxCommitStatus::Committed))
        .await
        .unwrap();

    assert_eq!(
        observer.tx_status(&tx).await.unwrap(),
        TxCommitStatus::Committed
    );
    let (_verify, verify) = new_test_monitor(b);
    assert_eq!(
        verify
            .tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Committed)
    );
}

#[tokio::test]
async fn try_wound_observed_preserves_an_immutable_observation() {
    let backend = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let operations = backend.log();
    let b: Arc<dyn Backend> = Arc::new(backend);
    let (mon, t) = new_test_monitor(b.clone());
    let tx = tx_id(b"already-committed");
    let committed = t
        .tx_records
        .set(&TxRecord::new(tx, TxCommitStatus::Committed))
        .await
        .unwrap();
    operations.lock().unwrap().clear();

    assert_eq!(
        mon.try_wound_observed(&tx, &committed)
            .await
            .unwrap()
            .0
            .status(),
        Some(TxCommitStatus::Committed)
    );
    assert!(
        operations.lock().unwrap().is_empty(),
        "the final-observation fast path must issue no backend operation"
    );
    let (_verify, verify) = new_test_monitor(b);
    assert_eq!(
        verify
            .tx_records
            .commit_status_at(&tx, Requirement::ANY)
            .await
            .unwrap()
            .status(),
        Some(TxCommitStatus::Committed)
    );
}

// Tiny helper to build a TxWrite in tests.
struct TxWriteForTest;
impl TxWriteForTest {
    fn w(key: &LogicalKey, value: &[u8]) -> TxWrite {
        TxWrite {
            key: key.clone(),
            value: Arc::from(value),
            deleted: false,
        }
    }
}
