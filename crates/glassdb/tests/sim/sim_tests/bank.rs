//! Deterministic-simulation checks of backups among bank transfers
//! (ADR-122). Each restored backup must keep the total balance and hold a
//! strict cut of the transfers.
use std::sync::atomic::Ordering;

use crate::sim_support::{fault_tape, tape};

use glassdb::exec::{TapeScheduler, block_on_with};
use glassdb::sim::{
    BankOp, BankWorkload, Covered, FaultConfig, StructuralCoverage, pct_sweep, run_and_assert,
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

/// Backups while three clients write their marks with direct commits (ADR-132).
/// Some transfers between the stamps are locked commits on the same leaves, so
/// that both commit paths meet each backup instant.
fn stamped_bank() -> BankWorkload {
    let stamps = |client: usize| {
        (0..80)
            .map(|i| match i % 8 {
                7 => transfer(client, client, client + 1, 5),
                _ => BankOp::Stamp { client },
            })
            .collect()
    };
    BankWorkload {
        clients: vec![vec![BankOp::Backup; 5], stamps(1), stamps(2), stamps(3)],
        ..BankWorkload::default()
    }
}

/// Backups while one client transfers, one stamps, and one audits. A transfer is
/// a locked commit, so it can be in flight at a backup instant. A stamp is
/// short, so an audit can see a stamp from after the instant while the transfer is
/// still pending. With [`FaultConfig::slow_commits`], the stamps and the audits
/// last as long as the backups.
fn audited_bank() -> BankWorkload {
    let transfers = (0..15)
        .map(|i| transfer(1, i % 8, (3 * i + 1) % 8, 5))
        .collect();
    BankWorkload {
        clients: vec![
            vec![BankOp::Backup; 4],
            transfers,
            vec![BankOp::Stamp { client: 2 }; 120],
            vec![BankOp::Audit; 200],
        ],
        ..BankWorkload::default()
    }
}

/// Statements of two instances while two clients transfer between all accounts
/// and close some of them, so that the leaves that a snapshot marks also split and
/// merge. A run with a small cache keeps no snapshot, so each read of a statement
/// takes three of them. The number of statements leaves time for that.
fn stated_bank() -> BankWorkload {
    let transfers = |client: usize| {
        (0..12)
            .map(|i| match i % 5 {
                4 => close(client, (client + i) % 8, (client + 3 * i) % 8),
                _ => transfer(client, (client + i) % 8, (client + 3 * i + 1) % 8, 5),
            })
            .collect()
    };
    BankWorkload {
        clients: vec![
            vec![BankOp::Statement; 2],
            transfers(1),
            transfers(2),
            vec![BankOp::Statement; 2],
        ],
        ..BankWorkload::default()
    }
}

/// [`stated_bank`] with backups, audits, and direct commits.
fn stated_bank_with_backups() -> BankWorkload {
    let mut workload = stated_bank();
    let others = [BankOp::Statement, BankOp::Backup, BankOp::Audit];
    workload.clients[0] = others.into_iter().cycle().take(6).collect();
    for op in workload.clients[2].iter_mut().step_by(2) {
        *op = BankOp::Stamp { client: 2 };
    }
    workload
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

/// Asserts that an instance joined a backup in at least one run of `workload`
/// (ADR-132). This does not show that a direct commit got a permit: the tests in
/// `tests/backup_participants.rs` check that.
fn assert_an_instance_joined(workload: &BankWorkload) {
    assert!(
        workload.joined_runs.load(Ordering::SeqCst) > 0,
        "no instance joined a backup as a participant"
    );
}

#[test]
fn backups_keep_the_order_of_direct_commits() {
    let workload = stamped_bank();
    for seed in 0..16u64 {
        let w = workload.clone();
        let before = workload.verified_backups.load(Ordering::SeqCst);
        block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
            run_and_assert(w).await
        });
        assert!(
            workload.verified_backups.load(Ordering::SeqCst) > before,
            "seed {seed}: no backup completed"
        );
    }
    assert_an_instance_joined(&workload);
}

#[test]
fn backups_keep_the_order_of_direct_commits_under_crash_restart_and_outages() {
    let workload = stamped_bank();
    for seed in 0..16u64 {
        let w = workload.clone();
        let ft = fault_tape(seed);
        let faults = FaultConfig::failures(if seed % 2 == 0 { 40 } else { 200 });
        block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
            run_and_assert_with_faults(w, faults, seed, ft).await
        });
    }
    assert!(
        workload.verified_backups.load(Ordering::SeqCst) > 0,
        "no backup completed"
    );
    assert_an_instance_joined(&workload);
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

#[test]
fn pct_seed_breadth_keeps_the_order_of_audits() {
    pct_sweep(&audited_bank(), FaultConfig::slow_commits());
}

#[test]
fn pct_seed_breadth_keeps_the_order_of_audits_under_faults() {
    pct_sweep(
        &audited_bank(),
        FaultConfig::failures(super::FAULT_INTENSITY),
    );
}

/// Asserts that the statements of `workload` were contended, so that they used
/// snapshots.
fn assert_contended(workload: &BankWorkload) {
    assert!(
        workload.contended_statements.load(Ordering::SeqCst) > 0,
        "no statement was contended"
    );
}

#[test]
fn statements_keep_the_total() {
    for workload in [stated_bank(), stated_bank_with_backups()] {
        for seed in 0..8u64 {
            let w = workload.clone();
            block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
                run_and_assert(w).await
            });
        }
        assert_contended(&workload);
    }
}

#[test]
fn statements_keep_the_total_under_crash_restart_and_outages() {
    let workload = stated_bank();
    for seed in 0..12u64 {
        let w = workload.clone();
        let ft = fault_tape(seed);
        let faults = FaultConfig::failures(if seed % 2 == 0 { 40 } else { 200 });
        block_on_with(TapeScheduler::new(tape(seed)), seed, async move {
            run_and_assert_with_faults(w, faults, seed, ft).await
        });
    }
}

#[test]
fn pct_seed_breadth_keeps_the_total_of_statements() {
    pct_sweep(&stated_bank(), FaultConfig::none());
}

#[test]
fn pct_seed_breadth_keeps_the_total_of_statements_among_backups_under_faults() {
    pct_sweep(
        &stated_bank_with_backups(),
        FaultConfig::failures(super::FAULT_INTENSITY),
    );
}
