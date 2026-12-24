//! The runner of all experiments: it reads the configuration, runs the loop of
//! cells, and writes their results.
//!
//! Each cell opens the database instances of its groups over the storage that
//! it starts from, runs the workers of its shapes, warms up until its splits
//! and merges stop, and then measures until its end condition.

pub(crate) mod config;
pub(crate) mod kinds;
mod leaves;
pub(crate) mod model;
pub(crate) mod result;
mod rows;
pub(crate) mod seed;
pub(crate) mod sources;
pub(crate) mod until;
pub(crate) mod workers;

use std::error::Error;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use glassdb::{Collection, Database, Stats};
use glassdb_bench_scale::backend_breakdown::{BackendBreakdown, BackendBreakdownHandle};
use glassdb_bench_scale::bench::Bench;
use glassdb_bench_scale::run::{join_tasks_until, shutdown_databases_until};
use glassdb_concurr::{probe, rt};
use indexmap::IndexMap;
use serde_json::{Map, Value as Json};

use super::attempts::AttemptCounter;
use super::backend::Factory;
use super::{Execution, cooldown, progress, stall};
use crate::time::Cores;
use config::{CellPoint, Resolved, Start};
use model::CellSpec;
use progress::Stage;
use result::{
    BackupResult, CellResult, GroupResult, InstanceResult, MeasureResult, OpsPerTx, Probes,
    ProtocolPerTx, RunResult, ShapeResult, THROUGHPUT_WINDOWS, TimelineEntry, WarmupResult,
};
use seed::{Seeds, Storage, gc_stats, millis, structural_changes, topology_stats};
use sources::Family;
use workers::{Opener, Outcome, OwnInstances, Pause, ShapeRun, Shared, Target, Worker};

/// The engine stats and the backend operations of the database instances of
/// a cell over one interval.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Window {
    pub(crate) stats: Stats,
    pub(crate) breakdown: BackendBreakdown,
}

impl Window {
    /// Returns the totals of `db` and of the storage now.
    pub(crate) fn now(db: &Database, breakdown: &BackendBreakdownHandle) -> Self {
        Self {
            stats: db.stats(),
            breakdown: breakdown.snapshot(),
        }
    }

    /// Returns the totals from `start` to this window.
    pub(crate) fn since(&self, start: &Window) -> Self {
        Self {
            stats: self.stats - start.stats,
            breakdown: self.breakdown - start.breakdown,
        }
    }

    pub(crate) fn add(&mut self, other: Window) {
        self.stats += other.stats;
        self.breakdown = self.breakdown + other.breakdown;
    }
}

/// The state that a cell leaves for the cell after it.
struct Carry {
    storage: Storage,
    /// The open instances of the cell and their collections, for
    /// `previous`, in one list for each group. Other cells shut their
    /// instances down.
    instances: Option<Vec<Vec<OpenInstance>>>,
}

struct OpenInstance {
    db: Database,
    collections: IndexMap<String, Arc<[Collection]>>,
}

/// The cells of one run that start from one seed: the first cell starts from
/// the seed, and each cell after it continues from the cell before it. A
/// chain runs in order; two chains do not depend on each other.
#[derive(Debug, Clone)]
pub(crate) struct Chain {
    pub(crate) run: usize,
    /// The indexes of the cells in the plan of the experiment.
    pub(crate) cells: Range<usize>,
}

/// Returns the chains of `resolved` for each of `runs` runs, in the order
/// that a run of all cells has them.
pub(crate) fn chains(resolved: &Resolved, runs: usize) -> Result<Vec<Chain>, Box<dyn Error>> {
    let (points, _) = plan(resolved)?;
    let mut starts: Vec<usize> = (0..points.len())
        .filter(|&index| index == 0 || points[index].start == Start::Seed)
        .collect();
    starts.push(points.len());
    Ok((1..=runs)
        .flat_map(|run| {
            starts.windows(2).map(move |pair| Chain {
                run,
                cells: pair[0]..pair[1],
            })
        })
        .collect())
}

/// Runs all cells of `resolved` for each run, and adds each run to `runs`
/// with its cells as they complete. After an error, `runs` keeps the cells
/// that completed, because a run on real storage can take hours.
pub(crate) fn run(
    runtime: &tokio::runtime::Runtime,
    factory: &Factory,
    resolved: &Resolved,
    execution: Execution,
    runs: &mut Vec<RunResult>,
) -> Result<(), Box<dyn Error>> {
    let invocation = SystemTime::UNIX_EPOCH.elapsed()?.as_millis();
    let chains = chains(resolved, execution.runs)?;
    for run in 1..=execution.runs {
        runtime.block_on(cooldown(execution, run));
        // The chains of a run share the cached seeds.
        let mut seeds = Seeds::new(
            factory,
            seed_prefix(resolved, invocation, run),
            execution.drain_timeout,
        );
        runs.push(RunResult {
            run,
            cells: Vec::new(),
        });
        let cells = &mut runs.last_mut().expect("the run was added").cells;
        for chain in chains.iter().filter(|chain| chain.run == run) {
            run_cells(runtime, &mut seeds, resolved, chain, execution, cells)?;
        }
    }
    Ok(())
}

/// Runs the cells of one chain of `resolved` on their own seeds. `id` is
/// unique among the chains of all experiments.
pub(crate) fn run_chain(
    runtime: &tokio::runtime::Runtime,
    factory: &Factory,
    resolved: &Resolved,
    chain: &Chain,
    id: usize,
    execution: Execution,
) -> Result<Vec<CellResult>, Box<dyn Error>> {
    let invocation = SystemTime::UNIX_EPOCH.elapsed()?.as_millis();
    // The processes of two chains can start in the same millisecond, and two
    // experiment names can keep the same letters and digits, so the id keeps
    // their databases apart.
    let prefix = format!("{}c{id}", seed_prefix(resolved, invocation, chain.run));
    let mut seeds = Seeds::new(factory, prefix, execution.drain_timeout);
    let mut cells = Vec::with_capacity(chain.cells.len());
    run_cells(runtime, &mut seeds, resolved, chain, execution, &mut cells)?;
    Ok(cells)
}

/// Returns the prefix of the database names of one run.
fn seed_prefix(resolved: &Resolved, invocation: u128, run: usize) -> String {
    // A database name has only letters and digits.
    let name: String = resolved
        .name
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect();
    format!("perfbench{name}{invocation}r{run}")
}

/// Runs the cells of `chain`, and adds each to `cells` when it completes.
fn run_cells(
    runtime: &tokio::runtime::Runtime,
    seeds: &mut Seeds<'_>,
    resolved: &Resolved,
    chain: &Chain,
    execution: Execution,
    cells: &mut Vec<CellResult>,
) -> Result<(), Box<dyn Error>> {
    let (points, specs) = plan(resolved)?;
    let run = chain.run;
    let _watched = stall::watch_chain();
    let mut carry: Option<Carry> = None;
    for index in chain.cells.clone() {
        let point = &points[index];
        progress::header(format_args!(
            "{}: run={run} {}",
            resolved.name,
            describe(point)
        ));
        let next_continues =
            chain.cells.contains(&(index + 1)) && points[index + 1].start == Start::Previous;
        progress::start_cell();
        stall::enter_cell(format!(
            "{}: run={run} {} with the shapes {}",
            resolved.name,
            describe(point),
            shape_names(&specs[index])
        ));
        // The log names a cell only before its notes, so the error names it.
        let (cell, next) = runtime
            .block_on(run_cell(
                seeds,
                carry.take(),
                point,
                &specs[index],
                next_continues,
                execution,
            ))
            .map_err(|e| format!("run={run} {}: {e}", describe(point)))?;
        progress::finish_cell();
        cells.push(cell);
        carry = next;
    }
    if let Some(instances) = carry.and_then(|carry| carry.instances) {
        runtime.block_on(close(
            instances.into_iter().flatten().collect(),
            execution.drain_timeout,
        ))?;
    }
    Ok(())
}

/// Returns the cells of `resolved`, and checks that the chains can continue.
pub(crate) fn plan(resolved: &Resolved) -> Result<(Vec<CellPoint>, Vec<CellSpec>), Box<dyn Error>> {
    let points = resolved.points();
    let specs: Vec<CellSpec> = points
        .iter()
        .map(|point| CellSpec::from_table(&resolved.cell_table(point)?))
        .collect::<Result<_, _>>()?;
    check_continuations(&points, &specs)?;
    Ok((points, specs))
}

/// Rejects a `previous` cell that changes what its open instances cannot
/// change: its groups, the instances that they have open, and their database
/// options. A group can get more instances.
fn check_continuations(points: &[CellPoint], specs: &[CellSpec]) -> Result<(), Box<dyn Error>> {
    for (index, point) in points.iter().enumerate().skip(1) {
        let (before, after) = (&specs[index - 1], &specs[index]);
        if point.start == Start::Seed {
            continue;
        }
        if seed::SeedKey::of(before) != seed::SeedKey::of(after) {
            return Err(format!(
                "cell {}: an axis that continues from the cell before it changes the seed",
                describe(point)
            )
            .into());
        }
        let names = |spec: &CellSpec| -> Vec<String> {
            spec.groups.iter().map(|group| group.name.clone()).collect()
        };
        let removes = before
            .groups
            .iter()
            .zip(&after.groups)
            .any(|(before, after)| after.instances < before.instances);
        if names(before) != names(after)
            || removes
            || before.params.database != after.params.database
        {
            return Err(format!(
                "cell {}: `previous` keeps the open instances, so it cannot change the groups, \
                 remove instances, or change cell.database",
                describe(point)
            )
            .into());
        }
    }
    Ok(())
}

/// Runs one cell. `next_continues` tells if the next cell continues on the
/// open instances of this one.
async fn run_cell(
    seeds: &mut Seeds<'_>,
    carry: Option<Carry>,
    point: &CellPoint,
    spec: &CellSpec,
    next_continues: bool,
    execution: Execution,
) -> Result<(CellResult, Option<Carry>), Box<dyn Error>> {
    let (storage, instances) = match (point.start, carry) {
        (Start::Previous, Some(carry)) => (carry.storage, carry.instances),
        (_, _) => (seeds.storage_for(spec).await?, None),
    };
    let instances = match instances {
        Some(groups) => add_instances(&storage, spec, groups).await?,
        None => open_instances(&storage, spec).await?,
    };
    let databases: Vec<Database> = instances.iter().map(|i| i.db.clone()).collect();
    let cores: Vec<Cores> = instances.iter().map(|_| Cores::new()).collect();

    let until = spec.until()?;
    let shared = Arc::new(Shared {
        stop: AtomicBool::new(false),
        failed: AtomicBool::new(false),
        recording: AtomicBool::new(false),
        pause: Pause::closed(),
        passes_left: AtomicUsize::new(0),
        warm_bench: Bench::new(Duration::ZERO),
        affinity: spec.params.affinity,
        until: until.clone(),
        breakdown: storage.breakdown.clone(),
        boundary: Mutex::new(None),
        transaction_cpu: execution.transaction_cpu,
    });
    let max = spec.params.measure.max_duration;
    let own = Arc::new(OwnInstances::default());
    let mut shapes = Vec::new();
    let mut handles = Vec::new();
    let mut slots: IndexMap<(String, Family), usize> = IndexMap::new();
    let mut first_instance = 0;
    let mut worker_index = 0;
    for group in &spec.groups {
        for shape in &group.shapes {
            let run = Arc::new(ShapeRun {
                name: shape.name.clone(),
                measured: shape.measured,
                kind: shape.kind.clone(),
                pools: shape
                    .accesses
                    .iter()
                    .map(|access| spec.pools[&access.pool].clone())
                    .collect(),
                choices: shape
                    .accesses
                    .iter()
                    .map(|access| access.collection)
                    .collect(),
                collections: shape
                    .accesses
                    .iter()
                    .map(|access| access.collections)
                    .collect(),
                bench: Arc::new(Bench::new(max)),
            });
            let split = workers::split_workers(shape.workers, group.instances);
            for (offset, count) in split.into_iter().enumerate() {
                let instance = first_instance + offset;
                for _ in 0..count {
                    let keys: Vec<_> = shape
                        .accesses
                        .iter()
                        .map(|access| {
                            if access.keys == 0 {
                                return None;
                            }
                            let family = access.source.family();
                            let slot = slots.entry((access.pool.clone(), family)).or_default();
                            let keys = access.source.worker(
                                spec.pool_size(&access.pool),
                                *slot,
                                spec.source_workers(&access.pool, family),
                                access.keys,
                            );
                            *slot += 1;
                            Some(keys)
                        })
                        .collect();
                    // Only the passes of measured shapes end the measurement.
                    if keys.iter().flatten().any(|keys| keys.pass_len().is_some())
                        && until.by_passes()
                        && shape.measured
                    {
                        shared.passes_left.fetch_add(1, Ordering::Relaxed);
                    }
                    let fresh = shape.kind.fresh_instance();
                    let target = if fresh {
                        Target::Fresh {
                            opener: Opener {
                                backend: storage.backend.clone(),
                                breakdown: storage.breakdown.clone(),
                                database: storage.database.clone(),
                                options: spec.params.database.clone(),
                                pools: shape
                                    .accesses
                                    .iter()
                                    .map(|access| access.pool.clone())
                                    .collect(),
                                collections: spec.collections,
                                drain_timeout: execution.drain_timeout,
                            },
                            own: own.clone(),
                        }
                    } else {
                        Target::Instance {
                            db: instances[instance].db.clone(),
                            collections: shape
                                .accesses
                                .iter()
                                .map(|access| instances[instance].collections[&access.pool].clone())
                                .collect(),
                        }
                    };
                    handles.push(
                        Worker {
                            shared: shared.clone(),
                            shape: run.clone(),
                            target,
                            keys,
                            home: instance % spec.collections,
                            collections: spec.collections,
                            seed: workers::worker_seed(worker_index),
                            view: OnceLock::new(),
                            cores: if fresh {
                                Cores::new()
                            } else {
                                cores[instance].clone()
                            },
                        }
                        .spawn(),
                    );
                    worker_index += 1;
                }
            }
            shapes.push((group.name.clone(), shape.workers, run));
        }
        first_instance += group.instances;
    }
    if until.by_passes() && shared.passes_left.load(Ordering::Relaxed) == 0 {
        return Err("the end condition needs passes, but no worker has a sequence source".into());
    }

    let mut timeline = Timeline::new(&databases);
    let warm_start = Instant::now();
    let warm_model_start = rt::Instant::now();
    let changes_start = topology_stats(&databases);
    let gc_start = gc_stats(&databases);
    let warm_attempts_start = storage.attempts.as_ref().map(AttemptCounter::snapshot);
    let warm_up = &spec.params.warm_up;
    let (warm_stage, mut measure_stage) = Stage::split(
        warm_model_start,
        warm_up.minimum.min(warm_up.timeout),
        spec.params.measure.duration,
    );
    let (quiet, change_rate) = if warm_up.timeout.is_zero() {
        (true, None)
    } else {
        shared.pause.open();
        let minimum = async {
            tokio::select! {
                () = rt::sleep(warm_up.minimum) => {}
                () = rt::sleep(warm_up.timeout) => {}
            }
        };
        timeline
            .sample_during(&databases, minimum, false, warm_stage)
            .await;
        let remaining = warm_up.timeout.saturating_sub(warm_model_start.elapsed());
        match warm_up.quiet {
            Some(quiet) => {
                // S3 throttles a prefix until it has partitioned it for the
                // load, so the warm-up also waits for the throttles to stop.
                let throttles = || {
                    storage.attempts.as_ref().map_or(0, |attempts| {
                        let counts = attempts.snapshot();
                        counts.reads.throttled + counts.writes.throttled
                    })
                };
                let wait = seed::wait_for_quiet(
                    || structural_changes(&databases) + throttles(),
                    &shared.stop,
                    quiet,
                    warm_up.quiet_rate,
                    remaining,
                );
                let wait = timeline
                    .sample_during(&databases, wait, false, warm_stage)
                    .await;
                (wait.quiet, wait.rate)
            }
            None => {
                timeline
                    .sample_during(&databases, rt::sleep(remaining), false, warm_stage)
                    .await;
                (false, None)
            }
        }
    };
    let changes_end = topology_stats(&databases);
    let warmup = WarmupResult {
        split_completed: changes_end.splits.completed - changes_start.splits.completed,
        merge_completed: changes_end.merges.completed - changes_start.merges.completed,
        wall_ms: millis(warm_start.elapsed()),
        quiet,
        change_rate,
        gc: (gc_stats(&databases) - gc_start).into(),
        s3_attempts: storage
            .attempts
            .as_ref()
            .zip(warm_attempts_start)
            .map(|(attempts, start)| attempts.snapshot() - start),
    };
    crate::progress::debug!(
        "  warm-up took {}ms: {} splits and {} merges{}{}",
        warmup.wall_ms,
        warmup.split_completed,
        warmup.merge_completed,
        change_rate
            .map(|rate| format!(", {rate:.2} changes/s at the end"))
            .unwrap_or_default(),
        if quiet { "" } else { " (not quiet)" }
    );

    // The baselines and the samples start with no transaction in flight.
    shared
        .pause
        .close_and_wait(handles.len(), &shared.stop)
        .await;
    let full_gc = if spec.params.gc {
        match seed::collect_garbage(&databases[0]).await {
            Ok(collected) => {
                crate::progress::debug!(
                    "  full GC took {}ms: {} transaction records deleted",
                    collected.wall_ms,
                    collected.deleted
                );
                Some(collected)
            }
            Err(error) => {
                crate::progress::log!("  note: {error}");
                None
            }
        }
    } else {
        None
    };
    let baselines: Vec<Stats> = databases.iter().map(Database::stats).collect();
    let breakdown_start = storage.breakdown.snapshot();
    let attempts_start = storage.attempts.as_ref().map(AttemptCounter::snapshot);
    probe::reset();
    let measure_start = Instant::now();
    let measure_model_start = rt::Instant::now();
    measure_stage.started = measure_model_start;
    for (_, _, shape) in &shapes {
        shape.bench.start();
    }
    shared.recording.store(true, Ordering::Relaxed);
    shared.pause.open();
    let backup = spec.params.backup.as_ref().map(|params| {
        let database = databases[0].clone();
        let after = params.after;
        tokio::spawn(async move {
            rt::sleep(after).await;
            let start = measure_model_start.elapsed();
            // The destination does not change the backup instant, so it has
            // no delays.
            let dest: Arc<dyn glassdb::Backend> = Arc::new(glassdb::memory::MemoryBackend::new());
            database
                .backup(dest, "backup")
                .await
                .map(|stats| (start, stats))
        })
    });
    let target = match until {
        until::Until::Converged => spec.params.measure.window_commits * THROUGHPUT_WINDOWS as u64,
        _ => 0,
    };
    // The end condition waits only for the measured shapes.
    let benches: Vec<_> = shapes
        .iter()
        .filter(|(_, _, shape)| shape.measured)
        .map(|(_, _, shape)| shape.bench.clone())
        .collect();
    let drive = workers::drive(&shared, &benches, target, spec.params.measure.duration, max);
    let outcome = timeline
        .sample_during(&databases, drive, true, measure_stage)
        .await;
    // The windows end when the workers stop, so the drain of the transactions
    // in flight does not lower the last window.
    for bench in &benches {
        bench.end();
    }
    let mut measure_wall = measure_start.elapsed();
    let backup = match backup {
        Some(task) => {
            let (start, stats) = task.await??;
            crate::progress::debug!(
                "  backup marked {} leaves in {}ms",
                stats.leaves,
                stats.mark.as_millis()
            );
            Some(BackupResult {
                start_ms: start.as_secs_f64() * 1000.0,
                mark_ms: stats.mark.as_secs_f64() * 1000.0,
                duration_ms: stats.duration.as_secs_f64() * 1000.0,
                leaves: stats.leaves,
                collections: stats.collections,
                keys: stats.keys,
                bytes: stats.bytes,
            })
        }
        None => None,
    };
    shared.stop.store(true, Ordering::Relaxed);
    let deadline = rt::Instant::now() + execution.drain_timeout;
    let joined = join_tasks_until(handles, deadline).await;
    let drain = measure_start.elapsed().saturating_sub(measure_wall);
    if let Err(error) = joined {
        let _ = close(instances, execution.drain_timeout).await;
        return Err(error.into());
    }
    if outcome == Outcome::WorkerStopped {
        let _ = close(instances, execution.drain_timeout).await;
        return Err("benchmark worker stopped without reporting its error".into());
    }
    if outcome == Outcome::Capped {
        crate::progress::log!(
            "  note: the measurement reached its maximum duration before its end condition"
        );
    }
    let probes = Probes::now();
    let mut measured: Vec<Stats> = databases.iter().map(Database::stats).collect();
    let mut breakdown_measured = storage.breakdown.snapshot();
    // The attempts of the measurement and of the drain of its transactions.
    let mut s3_attempts = storage
        .attempts
        .as_ref()
        .zip(attempts_start)
        .map(|(counter, start)| counter.snapshot() - start);
    // An end condition that leaves its last pass out ends the measurement at
    // the start of that pass. The cells with such a condition have one worker
    // on one instance, so the stats of that instance are the boundary.
    let boundary = *shared.boundary.lock().unwrap();
    let mut cut = None;
    if let Some(boundary) = boundary
        && let [_] = measured.as_slice()
    {
        measured = vec![boundary.window.stats];
        breakdown_measured = boundary.window.breakdown;
        // The attempts have no snapshot at the boundary, and they would
        // count the pass that the measurement leaves out.
        s3_attempts = None;
        measure_wall = boundary.wall.duration_since(measure_start);
        cut = Some(boundary);
    }
    // The snapshots of the measurement are complete, so this read is not in
    // them.
    let leaves = storage.leaves().await?;
    // A cell that the next cell does not continue shuts its instances down,
    // and their shutdown work is part of the cell, as the work that it drains
    // belongs to the measured transactions.
    let carried = if next_continues {
        Some(by_group(instances, spec))
    } else {
        close(instances, execution.drain_timeout).await?;
        None
    };
    let after_shutdown = storage.breakdown.snapshot();
    let deltas: Vec<Stats> = databases
        .iter()
        .zip(&baselines)
        .map(|(db, base)| db.stats() - *base)
        .collect();
    let shutdown_stats =
        databases
            .iter()
            .zip(&measured)
            .fold(Stats::default(), |mut sum, (db, measured)| {
                sum += db.stats() - *measured;
                sum
            });
    let lifecycle = *own.lifecycle.lock().unwrap();
    let own_workload = *own.workload.lock().unwrap();
    let own_shutdown = *own.shutdown.lock().unwrap();

    // A measurement cut at a pass has no shutdown: the next cell continues it.
    let deltas: Vec<Stats> = if cut.is_some() {
        measured
            .iter()
            .zip(&baselines)
            .map(|(measured, base)| *measured - *base)
            .collect()
    } else {
        deltas
    };
    let breakdown = if cut.is_some() {
        breakdown_measured - breakdown_start
    } else {
        after_shutdown - breakdown_start
    };
    let mut total = Stats::default();
    for delta in &deltas {
        total += *delta;
    }
    total += own_workload.stats;
    let mut shape_results: Vec<(bool, ShapeResult)> = shapes
        .iter()
        .map(|(group, workers, shape)| {
            let mut results = shape.bench.results();
            if let Some(cut) = cut {
                results.samples.truncate(cut.samples);
                results.completions.truncate(cut.samples);
                results.tot_duration = cut.model.duration_since(measure_model_start);
            }
            let result = ShapeResult::summarize(&shape.name, group, *workers, &results, target);
            (shape.measured, result)
        })
        .collect();
    // The costs are for each transaction of the cell, including the ones of
    // the shapes that only give load.
    let logical: u64 = shape_results
        .iter()
        .map(|(_, shape)| shape.committed as u64)
        .sum();
    shape_results.retain(|(measured, _)| *measured);
    let shape_results: Vec<ShapeResult> =
        shape_results.into_iter().map(|(_, shape)| shape).collect();
    // The storage counts the opens of the instances that workers open for
    // single transactions, which are not in any window, so they are taken out.
    let mut workload = Window {
        stats: measured.iter().zip(&baselines).fold(
            Stats::default(),
            |mut sum, (measured, base)| {
                sum += *measured - *base;
                sum
            },
        ),
        breakdown: breakdown_measured - breakdown_start - lifecycle.breakdown,
    };
    workload.add(own_workload);
    let mut shutdown_window = Window {
        stats: shutdown_stats,
        breakdown: after_shutdown - breakdown_measured,
    };
    shutdown_window.add(own_shutdown);
    let costs = result::costs(workload, shutdown_window, logical);
    let mut groups = Vec::new();
    let mut index = 0;
    for group in &spec.groups {
        let members = &deltas[index..index + group.instances];
        groups.push(GroupResult {
            group: group.name.clone(),
            instances: members.iter().map(InstanceResult::of).collect(),
        });
        index += group.instances;
    }
    let mut labels = Map::new();
    for (axis, label) in &point.labels {
        labels.insert(axis.clone(), Json::String(label.clone()));
    }
    let mut parameters = Map::new();
    for (path, value) in &point.set {
        parameters.insert(path.clone(), config::toml_to_json(value));
    }
    let accesses = spec.groups.iter().flat_map(|group| &group.shapes);
    for access in accesses.flat_map(|shape| &shape.accesses) {
        match &access.source {
            sources::SourceSpec::Overlap { shared } => {
                parameters.insert("keys".into(), Json::from(access.keys));
                parameters.insert("shared".into(), Json::from(*shared));
            }
            sources::SourceSpec::Stripe { shared_pct } => {
                parameters.insert("sharedPct".into(), Json::from(*shared_pct));
            }
            _ => {}
        }
    }
    let cell = CellResult {
        labels,
        parameters,
        start: match point.start {
            Start::Seed => "seed",
            Start::Previous => "previous",
        },
        workload: spec.params.workload.clone(),
        affinity_pct: spec.params.affinity,
        database_limit: spec.uses_cell_databases.then_some(spec.params.databases),
        databases: databases.len(),
        collections: spec.collections,
        workers_per_shape: spec.uses_cell_workers.then_some(spec.params.workers),
        failures: 0,
        seed: storage.seed,
        warmup,
        full_gc,
        measure: MeasureResult {
            wall_ms: millis(measure_wall),
            met: outcome == Outcome::Met,
            split_completed: total.topology.splits.completed,
            merge_completed: total.topology.merges.completed,
            worker_drain_ms: drain.as_secs_f64() * 1000.0,
        },
        leaves,
        backup,
        shapes: shape_results,
        groups,
        aggregate_ops: OpsPerTx::of(&total, logical, breakdown),
        aggregate_protocol: ProtocolPerTx::of(&total, logical),
        gc: total.gc.into(),
        timeline: timeline.entries,
        costs,
        s3_attempts,
        probes,
    };
    Ok((
        cell,
        Some(Carry {
            storage,
            instances: carried,
        }),
    ))
}

async fn open_instances(
    storage: &Storage,
    spec: &CellSpec,
) -> Result<Vec<OpenInstance>, Box<dyn Error>> {
    let mut instances = Vec::with_capacity(spec.instances());
    for _ in 0..spec.instances() {
        instances.push(open_instance(storage, spec).await?);
    }
    Ok(instances)
}

async fn open_instance(storage: &Storage, spec: &CellSpec) -> Result<OpenInstance, Box<dyn Error>> {
    let db = storage.open(&spec.params.database).await?;
    let collections = seed::open_collections(&db, spec).await?;
    Ok(OpenInstance { db, collections })
}

/// Returns the open instances of the cell before, with new instances for the
/// groups of `spec` that have more instances, in the order of the groups.
async fn add_instances(
    storage: &Storage,
    spec: &CellSpec,
    groups: Vec<Vec<OpenInstance>>,
) -> Result<Vec<OpenInstance>, Box<dyn Error>> {
    let mut instances = Vec::with_capacity(spec.instances());
    for (group, mut open) in spec.groups.iter().zip(groups) {
        while open.len() < group.instances {
            open.push(open_instance(storage, spec).await?);
        }
        instances.extend(open);
    }
    Ok(instances)
}

/// Splits `instances`, in the order of the groups of `spec`, in one list for
/// each group.
fn by_group(instances: Vec<OpenInstance>, spec: &CellSpec) -> Vec<Vec<OpenInstance>> {
    let mut instances = instances.into_iter();
    spec.groups
        .iter()
        .map(|group| instances.by_ref().take(group.instances).collect())
        .collect()
}

async fn close(
    instances: Vec<OpenInstance>,
    drain_timeout: Duration,
) -> Result<(), Box<dyn Error>> {
    let databases: Vec<Database> = instances.into_iter().map(|i| i.db).collect();
    shutdown_databases_until(&databases, rt::Instant::now() + drain_timeout).await?;
    Ok(())
}

/// Returns the names of the shapes of `spec`, in the order of its groups.
fn shape_names(spec: &CellSpec) -> String {
    spec.groups
        .iter()
        .flat_map(|group| &group.shapes)
        .map(|shape| shape.name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn describe(point: &CellPoint) -> String {
    if point.labels.is_empty() {
        return "cell".to_string();
    }
    point
        .labels
        .iter()
        .map(|(axis, label)| format!("{axis}={label}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// The time between two samples of the structural changes in the timeline.
const TIMELINE_INTERVAL: Duration = Duration::from_secs(1);

/// The structural changes of each instance in each second of model time.
struct Timeline {
    last: Vec<Stats>,
    entries: Vec<TimelineEntry>,
}

impl Timeline {
    fn new(databases: &[Database]) -> Self {
        Self {
            last: databases.iter().map(Database::stats).collect(),
            entries: Vec::new(),
        }
    }

    /// Runs `future`, and samples the changes of `databases` once each
    /// interval until it ends.
    async fn sample_during<T>(
        &mut self,
        databases: &[Database],
        future: impl std::future::Future<Output = T>,
        measured: bool,
        stage: Stage,
    ) -> T {
        tokio::pin!(future);
        // The samples follow model time, so the timeline of a run does not
        // depend on the speedup.
        let mut next = rt::Instant::now() + TIMELINE_INTERVAL;
        loop {
            let wait = next.saturating_duration_since(rt::Instant::now());
            tokio::select! {
                output = &mut future => return output,
                () = rt::sleep(wait) => {
                    self.sample(databases, measured);
                    progress::advance(stage);
                    // After a stall of the host, the next sample is one
                    // interval later, not a burst of samples with no change.
                    let now = rt::Instant::now();
                    next = next + TIMELINE_INTERVAL;
                    if next < now {
                        next = now + TIMELINE_INTERVAL;
                    }
                }
            }
        }
    }

    fn sample(&mut self, databases: &[Database], measured: bool) {
        let now: Vec<Stats> = databases.iter().map(Database::stats).collect();
        let (splits, merges) = now
            .iter()
            .zip(&self.last)
            .map(|(now, last)| {
                let delta = *now - *last;
                (
                    delta.topology.splits.completed,
                    delta.topology.merges.completed,
                )
            })
            .unzip();
        self.last = now;
        self.entries.push(TimelineEntry {
            second: self.entries.len() as u64 + 1,
            measured,
            split_completed: splits,
            merge_completed: merges,
        });
    }
}

#[cfg(test)]
mod tests;
