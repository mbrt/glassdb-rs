use std::sync::Arc;
use std::time::Duration;

use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{OpLog, RecordingBackend};
use glassdb_data::DbPrefix;

use super::*;
use crate::engine::{AssemblyFixture, EngineConfig};
use crate::monitor::TxFinalStatus;
use crate::monitor::{OwnerAbortOutcome, TxRecoveryManifest};
use crate::retry_timing::RetryTiming;

/// A pending holder that one database instance owns, and a peer instance
/// that records its backend operations.
async fn pending_holder() -> (AssemblyFixture, AssemblyFixture, OpLog, TxId) {
    let recorded = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let ops = recorded.log();
    let fixture = |backend| {
        AssemblyFixture::new(
            backend,
            DbPrefix::try_from("db").unwrap(),
            &EngineConfig::default(),
        )
    };
    let owner = fixture(recorded.clone());
    let peer = fixture(recorded);
    let holder = TxId::with_priority(5, b"holder");
    owner
        .monitor
        .begin_persisted_tx(&holder, TxRecoveryManifest::default())
        .await
        .unwrap();
    ops.lock().unwrap().clear();
    (owner, peer, ops, holder)
}

fn op_names(ops: &OpLog) -> Vec<&'static str> {
    ops.lock().unwrap().iter().map(|op| op.op).collect()
}

// The wound expects the status read that found the holder pending.
#[tokio::test]
async fn an_older_requester_wounds_a_pending_holder_with_one_read() {
    let (_owner, peer, ops, holder) = pending_holder().await;
    let requester = TxId::with_priority(1, b"requester");

    let status = peer
        .monitor
        .holder_wait()
        .of(&requester)
        .resolve(&holder)
        .await
        .unwrap();

    assert_eq!(status, Some(TxFinalStatus::Aborted));
    assert_eq!(op_names(&ops), ["read", "write_if"]);
}

// ADR-024: the poll of a holder on another instance stays short, so a
// waiter learns of a final status soon also after a long wait. A wait
// schedule capped at 5 s would learn of it up to 5 s late.
#[tokio::test(start_paused = true)]
async fn a_peer_learns_of_a_final_status_within_the_poll_cap_after_a_long_wait() {
    let (owner, peer, _ops, holder) = pending_holder().await;
    let monitor = peer.monitor.clone();
    let wait = tokio::spawn(async move { monitor.await_tx_final(&holder).await });
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert!(!wait.is_finished(), "the holder is still pending");

    assert_eq!(
        owner.monitor.abort_owned_tx(&holder).await.unwrap(),
        OwnerAbortOutcome::Acknowledged
    );
    let cap = RetryTiming::default().holder_poll.max_interval;
    let status = tokio::time::timeout(cap + Duration::from_millis(10), wait)
        .await
        .expect("the peer learned of the final status after the poll cap")
        .unwrap()
        .unwrap();
    assert_eq!(status, TxFinalStatus::Aborted);
}

// The wait and its poller start from the status read that found the holder
// pending. The next read comes after one backoff.
#[tokio::test(start_paused = true)]
async fn a_younger_requester_reads_a_pending_holder_once_before_it_polls() {
    let (_owner, peer, ops, holder) = pending_holder().await;
    let requester = TxId::with_priority(9, b"requester");

    let monitor = peer.monitor.clone();
    let wait =
        tokio::spawn(async move { monitor.holder_wait().of(&requester).resolve(&holder).await });
    // Paused time advances only when every task waits. The poller then
    // waits for its first backoff, which is longer than this sleep.
    tokio::time::sleep(Duration::from_millis(1)).await;

    assert!(!wait.is_finished());
    assert_eq!(op_names(&ops), ["read"]);
    wait.abort();
}

// A holder that left one object can still hold the object of the waiter, so an
// exit must not make the waiter read in a loop.
#[tokio::test(start_paused = true)]
async fn each_exit_of_a_pending_holder_ends_one_step() {
    let (owner, _peer, _ops, holder) = pending_holder().await;
    let wait = owner.monitor.holder_wait();
    let step = async || {
        let start = tokio::time::Instant::now();
        assert_eq!(wait.final_status(&holder).await.unwrap(), None);
        start.elapsed()
    };

    owner.monitor.note_holder_exit(&holder);
    assert_eq!(step().await, Duration::ZERO, "an exit before the step");
    assert!(step().await > Duration::ZERO, "no new exit");

    let (waited, ()) = tokio::join!(step(), async {
        tokio::task::yield_now().await;
        owner.monitor.note_holder_exit(&holder);
    });
    assert_eq!(waited, Duration::ZERO, "an exit during the step");
}
