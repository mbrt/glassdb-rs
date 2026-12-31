//! The result of a cell, in the fields that the comparison and plot tools
//! read.

use std::collections::BTreeMap;

use glassdb::{GcStats, Stats};
use glassdb_bench_scale::backend_breakdown::BackendBreakdown;
use glassdb_bench_scale::bench::Results;
use glassdb_concurr::probe;
use serde::Serialize;

use super::Window;
use super::leaves::LeavesResult;
use super::seed::{Collected, SeedReport};
use crate::attempts::AttemptCounts;

/// Number of equal windows that split each cell's measured interval. Their
/// commit counts give each shape's throughput distribution. With 20 windows,
/// the 90th percentile does not depend on only one or two windows.
///
/// All workers start the measurement with no transaction in flight, so the
/// first window usually has fewer commits than the others. The p50 and p90 of
/// the windows do not change much because of one low window.
pub(crate) const THROUGHPUT_WINDOWS: usize = 20;

/// Two-sided 95% Student-t quantile for the batch means of the windows.
const T_95_WINDOWS: f64 = t_95(THROUGHPUT_WINDOWS - 1);
// Below 4 degrees of freedom, `t_95` is more than 0.03% off.
const _: () = assert!(THROUGHPUT_WINDOWS >= 5);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RunResult {
    pub(crate) run: usize,
    pub(crate) cells: Vec<CellResult>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CellResult {
    /// The label of each axis value of the cell.
    pub(crate) labels: serde_json::Map<String, serde_json::Value>,
    /// The values of the cell that its axes set, by dotted path, and a summary
    /// of its shapes: `keys` and `shared` of an overlap source, and
    /// `sharedPct` of the stripes.
    pub(crate) parameters: serde_json::Map<String, serde_json::Value>,
    /// Where the cell started: `seed` or `previous`.
    pub(crate) start: &'static str,
    pub(crate) workload: String,
    pub(crate) affinity_pct: u8,
    /// `cell.databases` and `cell.workers`, when a group of the workload
    /// uses them; a workload with fixed instances and workers has neither.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) database_limit: Option<usize>,
    pub(crate) databases: usize,
    pub(crate) collections: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) workers_per_shape: Option<usize>,
    /// The failed transactions of the cell. A cell with failures ends with an
    /// error, so a written cell always has none; the readers check it.
    pub(crate) failures: u64,
    pub(crate) seed: SeedReport,
    pub(crate) warmup: WarmupResult,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) full_gc: Option<Collected>,
    pub(crate) measure: MeasureResult,
    /// The leaves after the measurement, when the storage is in memory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) leaves: Option<LeavesResult>,
    /// The backup of the measurement, when the cell has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) backup: Option<BackupResult>,
    pub(crate) shapes: Vec<ShapeResult>,
    pub(crate) groups: Vec<GroupResult>,
    pub(crate) aggregate_ops: OpsPerTx,
    pub(crate) aggregate_protocol: ProtocolPerTx,
    /// The activity of background GC during the measurement.
    pub(crate) gc: GcResult,
    pub(crate) timeline: Vec<TimelineEntry>,
    /// The backend requests, body bytes, and coordinator counters of each
    /// transaction.
    pub(crate) costs: serde_json::Value,
    /// The attempts of the S3 client in the measurement and its drain, when
    /// the storage is S3.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) s3_attempts: Option<AttemptCounts>,
    /// The probes of the measurement and of the drain of its transactions,
    /// by name, in a build with the `probe` feature.
    #[serde(skip_serializing_if = "Probes::is_empty")]
    pub(crate) probes: Probes,
}

/// The values of the probes (see `glassdb::probe`).
#[derive(Serialize)]
#[serde(transparent)]
pub(crate) struct Probes(BTreeMap<&'static str, ProbeResult>);

impl Probes {
    /// Returns the values since the last `probe::reset`, without the probes
    /// that counted nothing.
    pub(crate) fn now() -> Self {
        Self(
            probe::snapshot()
                .into_iter()
                .filter(|(_, value)| value.count > 0)
                .map(|(name, value)| {
                    let result = ProbeResult {
                        count: value.count,
                        total_ms: value.total.as_secs_f64() * 1000.0,
                    };
                    (name, result)
                })
                .collect(),
        )
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// The value of one probe name.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProbeResult {
    /// The events, or the phases that ended.
    count: u64,
    /// The model time of the phases that ended. Zero for a counter.
    total_ms: f64,
}

/// The structural changes and wall time of a cell's warm-up.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WarmupResult {
    pub(crate) split_completed: u64,
    pub(crate) merge_completed: u64,
    pub(crate) wall_ms: u64,
    /// Whether the rate of changes (splits, merges, and S3 throttles) went
    /// down to the quiet rate before the warm-up timeout.
    pub(crate) quiet: bool,
    /// The changes in each second of model time of the last quiet window, or
    /// none if the warm-up had no full window.
    pub(crate) change_rate: Option<f64>,
    pub(crate) gc: GcResult,
    /// The attempts of the S3 client in the warm-up, with an S3 backend.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) s3_attempts: Option<AttemptCounts>,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MeasureResult {
    pub(crate) wall_ms: u64,
    /// Whether the end condition was met before the maximum duration.
    pub(crate) met: bool,
    pub(crate) split_completed: u64,
    pub(crate) merge_completed: u64,
    /// The wall time after the measurement until all workers stopped.
    pub(crate) worker_drain_ms: f64,
}

/// What the backup of a cell did, in model time.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BackupResult {
    /// The model time from the start of the measurement to the start of the
    /// backup.
    pub(crate) start_ms: f64,
    /// The time from the first mark of the backup to the backup instant. Writers do
    /// not wait for it, so the cost of the backup to a write is its latency
    /// in the shape results.
    pub(crate) mark_ms: f64,
    pub(crate) duration_ms: f64,
    pub(crate) leaves: u64,
    pub(crate) collections: u64,
    pub(crate) keys: u64,
    pub(crate) bytes: u64,
}

/// The GC counters of the database instances over one interval.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GcResult {
    checks: u64,
    deferred_checks: u64,
    progress: u64,
    writes: u64,
    lists: u64,
    dropped_candidates: u64,
    failures: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GroupResult {
    pub(crate) group: String,
    pub(crate) instances: Vec<InstanceResult>,
}

/// The counters of one database instance in the measurement.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InstanceResult {
    committed: u64,
    replays: u64,
    lock_calls: u64,
    direct_candidates: u64,
    direct_completed: u64,
    reads: u64,
    writes: u64,
    lists: u64,
    coordinator_submissions: u64,
    coordinator_rounds: u64,
    coordinator_cas_retries: u64,
    split_candidates: u64,
    split_completed: u64,
    split_deferred: u64,
    merge_completed: u64,
}

/// Backend-op counters normalized per transaction.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OpsPerTx {
    /// Successfully completed logical operations used as the denominator.
    txn: u64,
    /// Physical `Database::tx` calls, including unknown-outcome replays.
    attempted_txn: u64,
    reads_per_tx: f64,
    writes_per_tx: f64,
    lists_per_tx: f64,
    total_ops_per_tx: f64,
    replays_per_tx: f64,
    /// The backend operations and bytes of all object roles, as the storage
    /// counted them.
    backend_ops: u64,
    read_bytes: u64,
    write_bytes: u64,
}

/// Coordinator and direct-path counters for the whole cell.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProtocolPerTx {
    coordinator_submissions_per_tx: f64,
    coordinator_rounds_per_tx: f64,
    coordinator_members_per_round: f64,
    coordinator_cas_retries_per_tx: f64,
    direct_candidates_per_tx: f64,
    direct_completed_per_tx: f64,
    direct_land_rate: f64,
    lock_calls: u64,
    replays: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShapeResult {
    pub(crate) shape: String,
    pub(crate) group: String,
    pub(crate) workers: usize,
    /// Transactions with a latency sample, including the ones that complete
    /// while the workers drain after the measured interval.
    pub(crate) committed: usize,
    /// Commits in the throughput windows per second of the measured interval.
    pub(crate) tx_per_sec: f64,
    pub(crate) mean_ms: f64,
    /// The standard error of the mean latency.
    pub(crate) mean_se_ms: f64,
    pub(crate) p50_ms: f64,
    pub(crate) p90_ms: f64,
    pub(crate) p99_ms: f64,
    /// The longest latency.
    pub(crate) max_ms: f64,
    /// Relative half-width of the throughput 95% CI, from the batch means of
    /// the windows. Unlike a Poisson bound, it includes stalls and correlated
    /// commits. Smaller is tighter.
    pub(crate) rel_ci: f64,
    /// Model-time width of each throughput window.
    pub(crate) window_ms: f64,
    /// Commits in each of the equal windows of the measured interval.
    pub(crate) window_counts: Vec<u64>,
    /// Whether the windows reached the commits of the end condition. `false`
    /// means the cell hit its maximum duration first, so read this shape's
    /// throughput as indicative and its distribution as noisier.
    pub(crate) converged: bool,
    /// The retries of the committed transactions after the storage was
    /// unavailable, for example throttled.
    pub(crate) unavailable_retries: u64,
}

/// The structural changes of each instance in one second of model time.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TimelineEntry {
    pub(crate) second: u64,
    /// Whether the second is in the measurement, and not in the warm-up.
    pub(crate) measured: bool,
    /// The splits and merges of each instance, in the order of the groups.
    pub(crate) split_completed: Vec<u64>,
    pub(crate) merge_completed: Vec<u64>,
}

impl From<GcStats> for GcResult {
    fn from(gc: GcStats) -> Self {
        Self {
            checks: gc.checks,
            deferred_checks: gc.deferred_checks,
            progress: gc.progress,
            writes: gc.writes,
            lists: gc.lists,
            dropped_candidates: gc.dropped_candidates,
            failures: gc.failures,
        }
    }
}

impl InstanceResult {
    pub(crate) fn of(stats: &Stats) -> Self {
        Self {
            committed: stats.transactions.completed,
            replays: stats.transactions.replays,
            lock_calls: stats.locker.calls,
            direct_candidates: stats.direct_commit.candidates,
            direct_completed: stats.direct_commit.completed,
            reads: stats.backend.reads,
            writes: stats.backend.writes,
            lists: stats.backend.lists,
            coordinator_submissions: stats.coordinator.submissions,
            coordinator_rounds: stats.coordinator.rounds,
            coordinator_cas_retries: stats.coordinator.cas_retries,
            split_candidates: stats.topology.splits.candidates,
            split_completed: stats.topology.splits.completed,
            split_deferred: stats.topology.splits.deferred,
            merge_completed: stats.topology.merges.completed,
        }
    }
}

impl OpsPerTx {
    pub(crate) fn of(total: &Stats, logical_txn: u64, backend: BackendBreakdown) -> Self {
        let denominator = logical_txn.max(1) as f64;
        let (reads, writes, lists) = (
            total.backend.reads,
            total.backend.writes,
            total.backend.lists,
        );
        Self {
            txn: logical_txn,
            attempted_txn: total.transactions.completed,
            reads_per_tx: reads as f64 / denominator,
            writes_per_tx: writes as f64 / denominator,
            lists_per_tx: lists as f64 / denominator,
            total_ops_per_tx: (reads + writes + lists) as f64 / denominator,
            replays_per_tx: total.transactions.replays as f64 / denominator,
            backend_ops: backend.total(),
            read_bytes: backend.read_bytes(),
            write_bytes: backend.write_bytes(),
        }
    }
}

impl ProtocolPerTx {
    pub(crate) fn of(total: &Stats, logical_txn: u64) -> Self {
        let denominator = logical_txn.max(1) as f64;
        let rounds = total.coordinator.rounds;
        let candidates = total.direct_commit.candidates;
        Self {
            coordinator_submissions_per_tx: total.coordinator.submissions as f64 / denominator,
            coordinator_rounds_per_tx: rounds as f64 / denominator,
            coordinator_members_per_round: if rounds == 0 {
                0.0
            } else {
                total.coordinator.submissions as f64 / rounds as f64
            },
            coordinator_cas_retries_per_tx: total.coordinator.cas_retries as f64 / denominator,
            direct_candidates_per_tx: candidates as f64 / denominator,
            direct_completed_per_tx: total.direct_commit.completed as f64 / denominator,
            direct_land_rate: if candidates == 0 {
                0.0
            } else {
                total.direct_commit.completed as f64 / candidates as f64
            },
            lock_calls: total.locker.calls,
            replays: total.transactions.replays,
        }
    }
}

impl ShapeResult {
    /// Summarizes the samples of one shape. `target` is the commits that the
    /// windows must reach, or zero when any count converges.
    pub(crate) fn summarize(
        shape: &str,
        group: &str,
        workers: usize,
        results: &Results,
        target: u64,
    ) -> Self {
        let count = results.samples.len();
        let duration = results.tot_duration;
        let window_counts = results.window_counts(THROUGHPUT_WINDOWS);
        let windowed: u64 = window_counts.iter().sum();
        let percentile = |p| {
            if count == 0 {
                0.0
            } else {
                results.percentile(p).as_secs_f64() * 1000.0
            }
        };
        Self {
            shape: shape.to_string(),
            group: group.to_string(),
            workers,
            committed: count,
            tx_per_sec: if duration.is_zero() {
                0.0
            } else {
                windowed as f64 / duration.as_secs_f64()
            },
            mean_ms: results.avg().as_secs_f64() * 1000.0,
            mean_se_ms: standard_error_ms(results),
            p50_ms: percentile(0.5),
            p90_ms: percentile(0.9),
            p99_ms: percentile(0.99),
            max_ms: percentile(1.0),
            rel_ci: batch_means_rel_ci(&window_counts),
            window_ms: duration.as_secs_f64() * 1000.0 / THROUGHPUT_WINDOWS as f64,
            converged: target == 0 || windowed >= target,
            unavailable_retries: results.unavailable_retries,
            window_counts,
        }
    }
}

/// Returns the backend requests, the body bytes, and the coordinator counters
/// of each of `transactions`, in the windows of the workload, of the shutdown
/// of the instances, and of both.
pub(crate) fn costs(workload: Window, shutdown: Window, transactions: u64) -> serde_json::Value {
    let n = transactions.max(1) as f64;
    let window = |window: &Window| {
        serde_json::json!({
            "reads": window.stats.backend.reads as f64 / n,
            "writes": window.stats.backend.writes as f64 / n,
            "lists": window.stats.backend.lists as f64 / n,
            "readBodyBytes": window.breakdown.read_bytes() as f64 / n,
            "writeBodyBytes": window.breakdown.write_bytes() as f64 / n,
            "coordinatorSubmissions": window.stats.coordinator.submissions as f64 / n,
            "coordinatorRounds": window.stats.coordinator.rounds as f64 / n,
        })
    };
    let mut combined = workload;
    combined.add(shutdown);
    serde_json::json!({
        "transactions": transactions,
        "workload": window(&workload),
        "shutdown": window(&shutdown),
        "combined": window(&combined),
    })
}

/// Returns the standard error of the mean of the samples, in milliseconds.
fn standard_error_ms(results: &Results) -> f64 {
    let n = results.samples.len();
    if n < 2 {
        return 0.0;
    }
    let mean = results.avg().as_secs_f64();
    let variance = results
        .samples
        .iter()
        .map(|sample| (sample.as_secs_f64() - mean).powi(2))
        .sum::<f64>()
        / (n - 1) as f64;
    (variance / n as f64).sqrt() * 1000.0
}

/// Returns the two-sided 95% Student-t quantile for `degrees` of freedom.
///
/// This is the Cornish-Fisher expansion of Abramowitz and Stegun (26.7.5).
/// The crate has no statistics dependency, and the expansion lets the
/// quantile follow `THROUGHPUT_WINDOWS` at compile time.
const fn t_95(degrees: usize) -> f64 {
    // The two-sided 95% quantile of the standard normal distribution.
    const Z: f64 = 1.959_963_984_540_054;
    let v = degrees as f64;
    let z2 = Z * Z;
    let g1 = (z2 + 1.0) / 4.0;
    let g2 = (5.0 * z2 * z2 + 16.0 * z2 + 3.0) / 96.0;
    let g3 = (3.0 * z2 * z2 * z2 + 19.0 * z2 * z2 + 17.0 * z2 - 15.0) / 384.0;
    let g4 =
        (79.0 * z2 * z2 * z2 * z2 + 776.0 * z2 * z2 * z2 + 1482.0 * z2 * z2 - 1920.0 * z2 - 945.0)
            / 92160.0;
    Z * (1.0 + g1 / v + g2 / (v * v) + g3 / (v * v * v) + g4 / (v * v * v * v))
}

/// Returns the relative half-width of the 95% CI of the mean window count.
///
/// Returns a large finite sentinel when no window has a commit, so that
/// callers can serialize it.
fn batch_means_rel_ci(counts: &[u64]) -> f64 {
    let n = counts.len() as f64;
    let mean = counts.iter().sum::<u64>() as f64 / n;
    if counts.len() < 2 || mean == 0.0 {
        return 99.0;
    }
    let variance = counts
        .iter()
        .map(|&count| (count as f64 - mean).powi(2))
        .sum::<f64>()
        / (n - 1.0);
    T_95_WINDOWS * variance.sqrt() / (mean * n.sqrt())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn t_quantile_matches_published_values() {
        // Two-sided 95% quantiles of Student's t distribution.
        for (degrees, expected) in [(4, 2.776_445), (9, 2.262_157), (19, 2.093_024)] {
            assert!((t_95(degrees) - expected).abs() < 1e-3, "{degrees}");
        }
    }

    #[test]
    fn equal_windows_have_a_zero_interval_and_empty_ones_a_sentinel() {
        assert_eq!(batch_means_rel_ci(&[5; THROUGHPUT_WINDOWS]), 0.0);
        assert_eq!(batch_means_rel_ci(&[0; THROUGHPUT_WINDOWS]), 99.0);
    }

    #[test]
    fn a_shape_converges_when_its_windows_reach_the_target() {
        let results = Results {
            samples: vec![Duration::from_millis(10); 4],
            completions: (0..4).map(|i| Duration::from_millis(100 * i)).collect(),
            tot_duration: Duration::from_secs(1),
            unavailable_retries: 0,
        };
        let shape = ShapeResult::summarize("s", "g", 1, &results, 4);
        assert!(shape.converged);
        assert_eq!(shape.committed, 4);
        assert_eq!(shape.mean_se_ms, 0.0);
        assert!(!ShapeResult::summarize("s", "g", 1, &results, 5).converged);
    }
}
