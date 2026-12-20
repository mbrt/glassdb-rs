//! Deterministic-simulation checks of backups among bank transfers
//! (ADR-122). Each restored backup must keep the total balance and hold a
//! strict cut of the transfers.
use std::sync::atomic::Ordering;

use crate::sim_support::{fault_tape, tape};

use glassdb::exec::{TapeScheduler, block_on_with};
use glassdb::sim::{
    BankOp, BankWorkload, Covered, FaultConfig, StructuralCoverage, run_and_assert,
    run_and_assert_with_faults,
};

fn transfer(client: usize, from: usize, to: usize, amount: i64) -> BankOp {
    BankOp::Transfer {
        client,
        from,
        to,
        amount,
    }
}

/// Moves the whole balance of `from` to `to`, which closes `from`.
fn close(client: usize, from: usize, to: usize) -> BankOp {
    transfer(client, from, to, i64::MAX)
}

/// Transfers on every account, with a backup in the middle of one client.
/// Then one client closes the accounts of adjacent leaves, so that the leaves
/// merge, while no backup starts: a merge does not land during a backup, and
/// not in leaves that two database instances write. After the merges, backups
/// run while the transfers open the accounts again and split the leaves.
/// Last, backups run one after the other while the accounts close again, so
/// that a merge that does not wait for a backup can change its leaves.
fn contended_bank() -> BankWorkload {
    BankWorkload {
        clients: vec![
            vec![
                transfer(0, 0, 5, 30),
                transfer(0, 3, 1, 20),
                BankOp::Pause,
                close(0, 5, 0),
                close(0, 4, 0),
                close(0, 3, 0),
                close(0, 2, 0),
                BankOp::Pause,
                BankOp::Pause,
                BankOp::Backup,
                transfer(0, 0, 3, 10),
                BankOp::Pause,
                close(0, 5, 0),
                close(0, 4, 0),
                close(0, 3, 0),
                close(0, 2, 0),
            ],
            vec![
                transfer(1, 1, 2, 10),
                transfer(1, 7, 0, 40),
                transfer(1, 2, 6, 5),
                BankOp::Pause,
                BankOp::Pause,
                BankOp::Pause,
                transfer(1, 1, 4, 15),
                transfer(1, 0, 2, 25),
            ],
            vec![
                transfer(2, 5, 3, 25),
                BankOp::Backup,
                transfer(2, 6, 4, 15),
                BankOp::Pause,
                BankOp::Pause,
                BankOp::Pause,
                transfer(2, 6, 5, 20),
                BankOp::Pause,
                BankOp::Backup,
                BankOp::Backup,
                BankOp::Backup,
                BankOp::Backup,
            ],
            vec![
                transfer(3, 4, 7, 35),
                transfer(3, 2, 0, 10),
                transfer(3, 1, 3, 45),
                BankOp::Pause,
                BankOp::Pause,
                BankOp::Pause,
                transfer(3, 7, 6, 5),
            ],
        ],
        ..BankWorkload::default()
    }
}

/// The contended bank, which must split and merge leaves.
fn covered_bank() -> Covered<BankWorkload> {
    Covered::new(
        contended_bank(),
        StructuralCoverage {
            splits: true,
            merges: true,
            capacity: false,
        },
    )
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
        // complete after the first phase, which starts only one backup.
        assert!(
            verified.load(Ordering::SeqCst) > 1,
            "seed {seed}: no backup completed after the first phase"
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
    let workload = covered_bank();
    workload.pct_sweep(FaultConfig::failures(super::FAULT_INTENSITY));
    workload.pct_sweep(FaultConfig::none());
}
