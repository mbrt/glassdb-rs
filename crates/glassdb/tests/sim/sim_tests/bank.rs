//! Deterministic-simulation checks of backups among bank transfers
//! (ADR-122). Each restored backup must keep the total balance and hold a
//! strict cut of the transfers.
use std::sync::atomic::Ordering;

use crate::sim_support::{fault_tape, tape};

use glassdb::exec::{TapeScheduler, block_on_with};
use glassdb::sim::{
    BankOp, BankWorkload, FaultConfig, pct_sweep, run_and_assert, run_and_assert_with_faults,
};

fn transfer(client: usize, from: usize, to: usize, amount: i64) -> BankOp {
    BankOp::Transfer {
        client,
        from,
        to,
        amount,
    }
}

/// Transfers on every account, with a backup in the middle of two clients.
fn contended_bank() -> BankWorkload {
    BankWorkload {
        clients: vec![
            vec![transfer(0, 0, 5, 30), BankOp::Backup, transfer(0, 3, 1, 20)],
            vec![
                transfer(1, 1, 2, 10),
                transfer(1, 7, 0, 40),
                transfer(1, 2, 6, 5),
            ],
            vec![transfer(2, 5, 3, 25), BankOp::Backup, transfer(2, 6, 4, 15)],
            vec![
                transfer(3, 4, 7, 35),
                transfer(3, 2, 0, 10),
                transfer(3, 1, 3, 45),
            ],
        ],
        ..BankWorkload::default()
    }
}

#[test]
fn backups_keep_the_total() {
    for seed in [0u64, 3, 99, 2024] {
        let workload = contended_bank();
        let verified = workload.verified_backups.clone();
        block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
            run_and_assert(workload).await
        });
        // A run drops a backup that lost its lease or that found another
        // backup. Without faults, the tape schedules must still let a backup
        // complete.
        assert!(
            verified.load(Ordering::SeqCst) > 0,
            "seed {seed}: no backup completed"
        );
    }
}

#[test]
fn backups_keep_the_total_under_faults() {
    let workload = contended_bank();
    for seed in [0u64, 3, 99, 2024] {
        let w = workload.clone();
        let ft = fault_tape(seed);
        block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
            run_and_assert_with_faults(w, FaultConfig::failures(super::FAULT_INTENSITY), seed, ft)
                .await
        });
    }
}

#[test]
fn backups_keep_the_total_under_crash_restart_and_outages() {
    let workload = contended_bank();
    let faults = FaultConfig::failures(200);
    for seed in [0u64, 1, 7, 42, 99, 1234] {
        let w = workload.clone();
        let ft = fault_tape(seed);
        block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
            run_and_assert_with_faults(w, faults, seed, ft).await
        });
    }
}

#[test]
fn pct_seed_breadth_keeps_the_total() {
    let workload = contended_bank();
    pct_sweep(&workload, FaultConfig::failures(super::FAULT_INTENSITY));
    pct_sweep(&workload, FaultConfig::none());
}
