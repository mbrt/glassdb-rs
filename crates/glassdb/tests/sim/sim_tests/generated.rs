//! PCT sweeps of generated workloads.
//!
//! The other PCT sweeps run written workloads. These sweeps run workloads that
//! the `Arbitrary` decoders generate from each seed: without faults, with
//! transport faults, with transport faults and a slow mutation, and with
//! cancelled client operations.

use arbitrary::Arbitrary;
use glassdb::sim::{
    ApiWorkload, CycleWorkload, FaultConfig, HistoryWorkload, MembershipWorkload, RmwWorkload,
    SimWorkload, pct_generated_assert, pct_generated_record, pct_generated_sweep,
};

use crate::sim_support::assert_no_divergence;

/// Sweeps the generated workloads of type `W` in each fault mode.
fn sweep<W: SimWorkload + for<'a> Arbitrary<'a>>() {
    pct_generated_sweep::<W>(FaultConfig::none());
    pct_generated_sweep::<W>(FaultConfig::failures(super::FAULT_INTENSITY));
    pct_generated_sweep::<W>(FaultConfig::combined(super::FAULT_INTENSITY));
    pct_generated_sweep::<W>(FaultConfig::cancellations());
}

#[test]
fn pct_generated_api_workloads_hold() {
    sweep::<ApiWorkload>();
}

#[test]
fn pct_generated_rmw_workloads_hold() {
    sweep::<RmwWorkload>();
}

#[test]
fn pct_generated_cycle_workloads_hold() {
    sweep::<CycleWorkload>();
}

#[test]
fn pct_generated_history_workloads_hold() {
    sweep::<HistoryWorkload>();
}

// A regression schedule. The retirement abort of a dropped transaction fails
// before the transaction wrote a record, and no other transaction waits for
// it. Its lock must not stay in the leaf without a record. The schedule needs
// two faults of the monitor at once; the deterministic test of this case is
// `a_dropped_identity_gets_a_final_record_when_its_abort_keeps_failing`.
#[test]
fn a_failed_retirement_of_an_unrecorded_holder_leaves_a_record() {
    pct_generated_assert::<HistoryWorkload>(
        FaultConfig::failures(super::FAULT_INTENSITY),
        864_539_561_565_763_596,
    );
}

// A regression schedule. The commit write of a collection create is in doubt
// when its database instance crashes. It lands after a confirmed drop that found
// no collection and committed as a read-only transaction.
#[test]
fn an_in_doubt_create_can_land_after_a_drop_without_changes() {
    pct_generated_assert::<ApiWorkload>(
        FaultConfig::failures(super::FAULT_INTENSITY),
        7_139_430_312_178_734_191,
    );
}

#[test]
fn pct_generated_membership_workloads_hold() {
    sweep::<MembershipWorkload>();
}

/// Checks that two runs of each of a few seeds of the generated workloads of
/// type `W` give the same backend op streams, without and with the cache.
fn assert_replays<W: SimWorkload + for<'a> Arbitrary<'a>>() {
    let faults = FaultConfig::combined(super::FAULT_INTENSITY);
    for seed in [0u64, 1, 7, 42, 1234] {
        let first = pct_generated_record::<W>(faults, seed);
        let second = pct_generated_record::<W>(faults, seed);
        let label = format!("{} seed {seed}", std::any::type_name::<W>());
        assert_no_divergence(&label, &first, &second);
    }
}

#[test]
fn pct_generated_workloads_replay_byte_for_byte() {
    assert_replays::<ApiWorkload>();
    assert_replays::<RmwWorkload>();
    assert_replays::<CycleWorkload>();
    assert_replays::<HistoryWorkload>();
    assert_replays::<MembershipWorkload>();
}
