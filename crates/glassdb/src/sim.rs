#![cfg(sim)]

//! Deterministic-simulation workloads and execution harness.
//!
//! The shared [`SimWorkload`] harness runs concurrent clients over a deterministic
//! scheduler with tape-guided faults. Generated workloads have four logical
//! clients: adjacent pairs share one database instance, its caches and transport,
//! and its crash/restart lifetime. Each client runs up to six operations in order,
//! or three transactions for [`HistoryWorkload`]. Empty programs keep smaller
//! cases available. The optional cycle observer uses a separate instance and a
//! faultless transport. Five workloads check database consistency through public
//! state and transaction histories; retained protocol resources alone are outside
//! their scope. The harness checks one protocol resource itself: without
//! transport failures and slow mutations, a full GC after the run leaves no
//! leaf lock whose holder has no transaction record:
//!
//! - [`RmwWorkload`] stresses shared-key serializability and in-doubt increments.
//! - [`CycleWorkload`] detects isolation failures with non-commuting ring updates.
//! - [`MembershipWorkload`] exercises key membership, splits, and listing.
//!   [`MergingMembershipWorkload`] runs it with merges of leaves too.
//! - [`ApiWorkload`] checks transaction-local key operations, collection
//!   lifecycle, nested paths, and aborts.
//! - [`BankWorkload`] runs backups among transfers and checks that each
//!   restored backup keeps the total balance (ADR-122), and has one order with
//!   the read-only transactions that ran at the same time (ADR-134). Closed accounts make
//!   leaves merge among the backups.
//! - [`HistoryWorkload`] checks complete point/group-read, write, and
//!   membership-scan and shared collection histories against an
//!   implementation-independent sequential specification. Programs with no
//!   writes can run as stale read-only transactions. Its clients continue
//!   after admissible public errors while retaining in-doubt outcomes.
//!
//! [`Covered`] runs a workload and also requires splits or merges, so that
//! hand-written runs cannot stop exercising structural changes unnoticed. A
//! PCT sweep requires them only in a share of its runs.

use std::time::Duration;

mod api;
mod bank;
mod coverage;
mod cycle;
mod harness;
mod history;
mod membership;
mod rmw;
mod slow_backend;

pub use api::{ApiAcct, ApiAction, ApiTransaction, ApiWorkload};
pub use bank::{BANK_ACCOUNTS, BankOp, BankState, BankWorkload};
pub use coverage::{Covered, CoveredState, StructuralCoverage};
pub use cycle::CycleWorkload;
pub use glassdb_storage::sim::{MediaFaultProfile, MediaPause, SimMedia};
use glassdb_storage::{NodeSizePolicy, PersistentCacheConfig};
pub use harness::{
    FaultConfig, InstanceId, SimCaches, SimWorkload, run_and_assert, run_and_assert_with_faults,
    run_and_record, run_and_record_with_faults,
};
#[cfg(sim)]
pub use harness::{
    pct_assert, pct_disk_cache_assert, pct_disk_cache_record, pct_disk_cache_sweep,
    pct_generated_assert, pct_generated_record, pct_generated_sweep, pct_record, pct_sweep,
};
pub use history::{
    HistoryCollectionOp, HistoryInstruction, HistoryMode, HistoryTransaction, HistoryView,
    HistoryWorkload, lease_waits,
};
pub use membership::{
    MembOp, MembershipAcct, MembershipWorkload, MergingMembershipWorkload,
    SmallBytesMembershipWorkload,
};
pub use rmw::{RMW_KEY_COUNT, RmwAcct, RmwOp, RmwWorkload};

use crate::db::DatabaseBuilder;

impl DatabaseBuilder {
    /// Enables the persistent cache over deterministic simulation media.
    pub fn simulated_persistent_cache(
        self,
        config: PersistentCacheConfig,
        media: SimMedia,
    ) -> Self {
        self.configure_persistent_cache(config, Some(media.into()))
    }
}

pub(super) const CLIENT_COUNT: usize = 4;
pub(super) const CLIENTS_PER_INSTANCE: usize = 2;
pub(super) const MAX_INSTANCES: usize = CLIENT_COUNT.div_ceil(CLIENTS_PER_INSTANCE);
pub(super) const MAX_OPS_PER_CLIENT: usize = 6;
/// The wait of a pause operation. It is longer than the interval after which
/// the restructurer retries a deferred candidate, so that a structural change
/// that a concurrent transaction deferred can still land.
pub(super) const PAUSE: Duration = Duration::from_millis(1500);

pub(super) fn write_int(value: i64) -> Vec<u8> {
    value.to_le_bytes().to_vec()
}

pub(super) fn try_read_int(value: &[u8]) -> Option<i64> {
    Some(i64::from_le_bytes(value.try_into().ok()?))
}

pub(super) fn read_int(value: &[u8]) -> i64 {
    try_read_int(value).expect("integer value has the wrong width")
}

pub(super) fn key_name(key: usize) -> Vec<u8> {
    format!("k{key}").into_bytes()
}

/// Splits a leaf above two entries, so that a few keys grow the tree. A leaf
/// with at most one live entry is underfull, so that deletes can merge nearly
/// empty leaves (ADR-073).
pub(super) fn tiny_node_size_policy() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .leaf_min_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(2)
        .index_min_children(2)
        .build()
        .expect("tiny simulation node size policy is valid")
}

/// Splits a leaf above four entries, so that the merge vetoes admit merged
/// leaves with two entries (ADR-073). Every leaf below the split limit is
/// underfull, so a few deletes drive merges.
pub(super) fn merging_node_size_policy() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .leaf_max_entries(4)
        .leaf_min_entries(4)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(4)
        .index_min_children(4)
        .build()
        .expect("merging simulation node size policy is valid")
}

/// Splits a leaf above 128 bytes of content, a few entries, with a hard cap of
/// 512 bytes. The largest stage of the default transaction limits does not
/// fit under the content limit, so the create limit is the soft cap: a stage
/// that adds entries to a leaf over 128 bytes waits for a split (ADR-093). One
/// entry stays under the soft cap, because a leaf with one entry cannot split.
pub(super) fn small_bytes_node_size_policy() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .node_soft_max_bytes(128)
        .node_max_bytes(512)
        .split_headroom_bytes(128)
        .build()
        .expect("small-bytes simulation node size policy is valid")
}

pub(super) fn assert_valid_listing(keys: &[Vec<u8>], universe_size: usize) {
    let universe: Vec<Vec<u8>> = (0..universe_size).map(key_name).collect();
    for pair in keys.windows(2) {
        assert!(
            pair[0] < pair[1],
            "listing not strictly sorted: {:?} !< {:?}",
            pair[0],
            pair[1]
        );
    }
    for key in keys {
        assert!(
            universe.contains(key),
            "listing contains unknown key {key:?}"
        );
    }
}

#[cfg(test)]
mod sim_tests {
    use arbitrary::{Arbitrary, Unstructured};

    use super::*;

    fn assert_program_lengths<W>(data: &[u8], expected: &[usize]) -> W
    where
        W: SimWorkload + for<'a> Arbitrary<'a>,
    {
        let workload = W::arbitrary(&mut Unstructured::new(data)).unwrap();
        let lengths: Vec<_> = workload.clients().iter().map(Vec::len).collect();
        assert_eq!(lengths, expected);
        workload
    }

    fn assert_empty_clients<W>()
    where
        W: SimWorkload + for<'a> Arbitrary<'a>,
    {
        let workload = W::default();
        assert_eq!(workload.clients().len(), 4);
        assert!(workload.clients().iter().all(Vec::is_empty));
        assert_program_lengths::<W>(&[], &[0, 0, 0, 0]);
    }

    fn assert_operation_budget<W>(maximum: usize)
    where
        W: SimWorkload + for<'a> Arbitrary<'a>,
    {
        for byte in 0..=u8::MAX {
            let input = [byte; 512];
            let workload = W::arbitrary(&mut Unstructured::new(&input)).unwrap();
            assert_eq!(workload.clients().len(), 4);
            assert!(workload.clients().iter().all(|ops| ops.len() <= maximum));
        }
    }

    #[test]
    fn generated_workloads_keep_four_clients_with_empty_programs() {
        assert_empty_clients::<RmwWorkload>();
        assert_empty_clients::<CycleWorkload>();
        assert_empty_clients::<MembershipWorkload>();
        assert_empty_clients::<ApiWorkload>();
        assert_empty_clients::<HistoryWorkload>();
    }

    #[test]
    fn truncated_workloads_keep_an_active_client_among_empty_programs() {
        for client in 0..4 {
            let mut input = vec![0; client];
            input.push(1);
            let mut expected = [0; 4];
            expected[client] = 1;
            assert_program_lengths::<RmwWorkload>(&input, &expected);
            assert_program_lengths::<MembershipWorkload>(&input, &expected);
            assert_program_lengths::<ApiWorkload>(&input, &expected);
            assert_program_lengths::<HistoryWorkload>(&input, &expected);
            input.insert(0, 0);
            assert_program_lengths::<CycleWorkload>(&input, &expected);
        }
    }

    #[test]
    fn four_client_workloads_keep_the_total_operation_budget() {
        assert_operation_budget::<RmwWorkload>(6);
        assert_operation_budget::<CycleWorkload>(6);
        assert_operation_budget::<MembershipWorkload>(6);
        assert_operation_budget::<ApiWorkload>(6);
        assert_operation_budget::<HistoryWorkload>(3);
        let input = [6; 512];
        assert_program_lengths::<RmwWorkload>(&input, &[6, 6, 6, 6]);
        assert_program_lengths::<CycleWorkload>(&input, &[6, 6, 6, 6]);
        assert_program_lengths::<MembershipWorkload>(&input, &[6, 6, 6, 6]);
        assert_program_lengths::<ApiWorkload>(&input, &[6, 6, 6, 6]);
        assert_program_lengths::<HistoryWorkload>(&[3; 512], &[3, 3, 3, 3]);
    }

    #[test]
    fn generated_operations_keep_logical_client_ownership() {
        let input = [6; 512];
        let membership = assert_program_lengths::<MembershipWorkload>(&input, &[6, 6, 6, 6]);
        for (client, operations) in membership.clients.iter().enumerate() {
            for operation in operations {
                match operation {
                    MembOp::Put(key) | MembOp::Delete(key) => assert_eq!(key % 4, client),
                    _ => panic!("expected a generated membership mutation"),
                }
            }
        }

        let api = assert_program_lengths::<ApiWorkload>(&input, &[6, 6, 6, 6]);
        for (client, operations) in api.clients.iter().enumerate() {
            for operation in operations {
                assert_eq!(operation.client, client);
                for action in &operation.actions {
                    match action {
                        ApiAction::Read(key)
                        | ApiAction::Write(key, _)
                        | ApiAction::Delete(key) => {
                            assert_eq!(key % 4, client);
                        }
                        _ => panic!("expected a generated point access"),
                    }
                }
            }
        }

        let history = assert_program_lengths::<HistoryWorkload>(&[3; 512], &[3, 3, 3, 3]);
        let mut ids = Vec::new();
        for (client, operations) in history.clients.iter().enumerate() {
            for operation in operations {
                assert_eq!(operation.client_id, client);
                ids.push(operation.op_id);
            }
        }
        assert_eq!(ids, (0..12).collect::<Vec<_>>());
    }

    #[test]
    fn cycle_observer_keeps_eight_snapshots_with_empty_clients() {
        let workload = assert_program_lengths::<CycleWorkload>(&[0, 0, 0, 0, 0, 8], &[0, 0, 0, 0]);
        assert_eq!(workload.snapshot_reads, 8);
    }
}
