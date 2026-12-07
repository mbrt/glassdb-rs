//! PCT entry points of the simulation harness.
//!
//! A PCT run drives the harness with a [`exec::PctScheduler`]. Each run is a
//! pure function of its seed, so a failure reproduces from its seed.

use std::cell::RefCell;
use std::collections::hash_map::RandomState;
use std::env::VarError;
use std::hash::{BuildHasher, Hasher};
use std::io::Write;
use std::num::NonZeroU64;
use std::panic;
use std::sync::Once;

use arbitrary::{Arbitrary, Unstructured};
use glassdb_backend::middleware::{OpLog, OpRecord};
use glassdb_concurr::exec;
use glassdb_storage::sim::disk_cache::{DiskCacheEvent, record_disk_cache_program};

use super::{FaultConfig, SimWorkload, run_generic};

fn pct_scheduler(seed: u64) -> exec::PctScheduler {
    exec::PctScheduler::new(seed, pct_depth(seed), PCT_DEFAULT_STEPS)
}

/// Seed offset of the depth selection, so that it does not repeat the PCT
/// stream of the same seed.
const PCT_DEPTH_STREAM: u64 = 0xDE97_4D3F_0000_0011;

/// Returns the bug depth that the PCT schedule of `seed` targets (preemption
/// points + 1): 3 for half of the seeds, and 4 or 5 for a quarter each.
///
/// Each extra depth lowers the chance of a run to find a shallower bug, so
/// most seeds keep depth 3. The other seeds sample schedules with more change
/// points, which a bug of a higher depth needs.
fn pct_depth(seed: u64) -> usize {
    match glassdb_concurr::Rng::new(seed ^ PCT_DEPTH_STREAM).next_u64() % 4 {
        0 | 1 => 3,
        2 => 4,
        _ => 5,
    }
}

/// Runs `workload` once under a PCT schedule seeded by `seed`, asserting its
/// invariant. Panics on any violation, and names the seed on stderr.
pub fn pct_assert<W: SimWorkload>(workload: &W, faults: FaultConfig, seed: u64) {
    let _ = pct_record(workload, faults, seed);
}

/// Runs `workload` under a PCT schedule and returns the recorded backend op
/// stream, for per-seed determinism comparison. A panic names the seed on
/// stderr.
pub fn pct_record<W: SimWorkload>(workload: &W, faults: FaultConfig, seed: u64) -> OpLog {
    let _run = PctRun::enter(
        seed,
        &format!("with faults {faults:?}. `pct_assert` reproduces it."),
    );
    let w = workload.clone();
    exec::block_on_with(
        pct_scheduler(seed),
        seed,
        // Empty fault tape: the seed selects the faults.
        async move { run_generic(w, faults, seed, Vec::new(), false).await },
    )
}

/// Bytes that [`pct_generated_assert`] decodes a workload from. The workload
/// decoders stop at their bounds well before this length.
const GENERATED_INPUT_BYTES: usize = 4096;

/// Seed offset of the bytes that [`pct_generated_assert`] decodes a workload
/// from, so that they do not repeat the PCT stream of the same seed.
const GENERATED_INPUT_STREAM: u64 = 0x6E4E_5EED_0000_00C7;

/// Generates a workload from `seed` with its [`Arbitrary`] decoder, and runs
/// it under the PCT schedule of `seed` twice: without and with the persistent
/// cache. The run with the cache injects only basic media delays and
/// pre-effect failures. Panics on any violation, and names the seed on
/// stderr.
///
/// [`pct_sweep`] runs written workloads. This function runs generated ones,
/// which reach cases that no written workload makes.
pub fn pct_generated_assert<W: SimWorkload + for<'a> Arbitrary<'a>>(
    faults: FaultConfig,
    seed: u64,
) {
    let _ = pct_generated_record::<W>(faults, seed);
}

/// Runs the two runs of [`pct_generated_assert`] and returns their backend op
/// streams, without and then with the cache, for per-seed determinism
/// comparison.
pub fn pct_generated_record<W: SimWorkload + for<'a> Arbitrary<'a>>(
    faults: FaultConfig,
    seed: u64,
) -> Vec<OpRecord> {
    let _run = PctRun::enter(
        seed,
        &format!(
            "of a generated workload with faults {faults:?}. \
             `pct_generated_assert` reproduces it."
        ),
    );
    let mut bytes = vec![0; GENERATED_INPUT_BYTES];
    glassdb_concurr::Rng::new(seed ^ GENERATED_INPUT_STREAM).fill(&mut bytes);
    let workload = W::arbitrary(&mut Unstructured::new(&bytes)).unwrap_or_default();
    let mut recorded = Vec::new();
    for cached in [false, true] {
        let w = workload.clone();
        let log = exec::block_on_with(pct_scheduler(seed), seed, async move {
            run_generic(w, faults, seed, Vec::new(), cached).await
        });
        recorded.extend(log.lock().unwrap().iter().cloned());
    }
    recorded
}

/// Seed-breadth sweep of generated workloads: runs [`pct_generated_assert`]
/// on each seed of a [`PctSeeds`] range from the environment.
pub fn pct_generated_sweep<W: SimWorkload + for<'a> Arbitrary<'a>>(faults: FaultConfig) {
    for seed in PctSeeds::from_env().iter() {
        pct_generated_assert::<W>(faults, seed);
    }
}

/// Seed-breadth sweep: runs `workload` under one PCT schedule for each seed of
/// a [`PctSeeds`] range from the environment, asserting the invariant on each.
/// A failure names its seed, so [`pct_assert`] reproduces it.
///
/// Sweep a [`Covered`](crate::sim::Covered) workload with
/// [`Covered::pct_sweep`](crate::sim::Covered::pct_sweep). This sweep makes
/// each of its runs check the structural changes, and a schedule can delay a
/// change past the end of its run.
pub fn pct_sweep<W: SimWorkload>(workload: &W, faults: FaultConfig) {
    for seed in PctSeeds::from_env().iter() {
        pct_assert(workload, faults, seed);
    }
}

/// Runs one persistent-cache program, which `seed` generates, under the PCT
/// schedule of `seed`. Panics on a safety-oracle violation, and names the seed
/// on stderr.
pub fn pct_disk_cache_assert(seed: u64) {
    let _ = pct_disk_cache_record(seed);
}

/// Runs the program of [`pct_disk_cache_assert`] and returns its deterministic
/// observable trace.
pub fn pct_disk_cache_record(seed: u64) -> Vec<DiskCacheEvent> {
    let _run = PctRun::enter(
        seed,
        "of a disk-cache program. `pct_disk_cache_assert` reproduces it.",
    );
    record_disk_cache_program(seed, pct_scheduler(seed))
}

/// Seed-breadth sweep of persistent-cache programs: runs the program of each
/// seed of a [`PctSeeds`] range from the environment twice, and checks that
/// both runs give the same trace.
pub fn pct_disk_cache_sweep() {
    for seed in PctSeeds::from_env().iter() {
        let first = pct_disk_cache_record(seed);
        let second = pct_disk_cache_record(seed);
        assert_eq!(
            first, second,
            "the trace of seed {seed} changed between runs"
        );
    }
}

/// Rough estimate of the scheduling steps a run makes. It affects only the
/// distribution of PCT change points, not correctness.
const PCT_DEFAULT_STEPS: u64 = 2048;

/// Number of seeds in each sweep of an ordinary test run.
const PCT_DEFAULT_SEEDS: u64 = 256;

/// Environment variable that sets the number of seeds in each sweep.
const PCT_SEEDS_VAR: &str = "GLASSDB_PCT_SEEDS";

/// Environment variable that sets the first seed of each sweep, to reproduce
/// a sweep.
const PCT_SEED_START_VAR: &str = "GLASSDB_PCT_SEED_START";

/// The seeds of one sweep: N consecutive seeds from a start seed. It displays
/// as the environment variables that reproduce the sweep.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PctSeeds {
    start: u64,
    count: NonZeroU64,
}

impl PctSeeds {
    /// Returns the seeds that the environment sets. N is [`PCT_DEFAULT_SEEDS`],
    /// or the value of `GLASSDB_PCT_SEEDS`. The start seed is the value of
    /// `GLASSDB_PCT_SEED_START`, or a random seed, so that each sweep explores
    /// schedules that earlier sweeps did not run.
    pub(crate) fn from_env() -> Self {
        Self {
            start: seed_start(),
            count: seed_count(),
        }
    }

    /// Returns the seeds of the sweep, in order.
    pub(crate) fn iter(self) -> impl Iterator<Item = u64> {
        (0..self.count.get()).map(move |offset| self.start.wrapping_add(offset))
    }
}

impl std::fmt::Display for PctSeeds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{PCT_SEED_START_VAR}={} {PCT_SEEDS_VAR}={}",
            self.start, self.count
        )
    }
}

thread_local! {
    /// The report of the PCT run on this thread, if one runs.
    static PCT_RUN: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Names the seed of a PCT run in the message of any panic on its thread,
/// while the value lives.
///
/// The report comes from a panic hook, which runs before the panic unwinds. A
/// later panic during the unwind, for example in a destructor, aborts the
/// process, so a report after the unwind could be lost.
struct PctRun(());

impl PctRun {
    /// Starts the report for the run of `seed`. `context` names the rest of
    /// the run configuration and the function that reproduces the run.
    fn enter(seed: u64, context: &str) -> Self {
        static HOOK: Once = Once::new();
        HOOK.call_once(|| {
            let previous = panic::take_hook();
            panic::set_hook(Box::new(move |info| {
                previous(info);
                // Report every panic of a run. A run can catch a panic, for
                // example at a task boundary, and a later panic must still
                // name the seed.
                PCT_RUN.with_borrow(|report| {
                    if let Some(report) = report {
                        // Write to stderr directly. The test harness captures
                        // `eprintln!`, and loses that output if the process
                        // aborts.
                        let _ = writeln!(std::io::stderr(), "{report}");
                    }
                });
            }));
        });
        // The thread name is the test name, so it tells which test of a
        // parallel run the seed belongs to.
        let test = glassdb_concurr::rt::thread_name().unwrap_or_else(|| "<unnamed>".to_owned());
        PCT_RUN.set(Some(format!(
            "PCT run failed at seed {seed} in {test} {context}"
        )));
        PctRun(())
    }
}

impl Drop for PctRun {
    fn drop(&mut self) {
        PCT_RUN.set(None);
    }
}

/// Returns the start seed that `GLASSDB_PCT_SEED_START` sets, or a random seed.
fn seed_start() -> u64 {
    match std::env::var(PCT_SEED_START_VAR) {
        Ok(value) => value.parse().unwrap_or_else(|_| {
            panic!("{PCT_SEED_START_VAR} must be an unsigned 64-bit integer, not {value:?}")
        }),
        // The keys of `RandomState` are random in each process, and change in
        // each call, so the hash of no input is a new value in each call. This
        // avoids a dependency on a random number crate.
        Err(VarError::NotPresent) => RandomState::new().build_hasher().finish(),
        Err(VarError::NotUnicode(value)) => {
            panic!("{PCT_SEED_START_VAR} must be an unsigned 64-bit integer, not {value:?}")
        }
    }
}

/// Returns the number of seeds that `GLASSDB_PCT_SEEDS` sets. A count of zero
/// would run no seeds and pass without a check, so the count must be a
/// positive integer.
fn seed_count() -> NonZeroU64 {
    match std::env::var(PCT_SEEDS_VAR) {
        Ok(value) => value.parse().unwrap_or_else(|_| {
            panic!("{PCT_SEEDS_VAR} must be a positive integer, not {value:?}")
        }),
        Err(VarError::NotPresent) => {
            NonZeroU64::new(PCT_DEFAULT_SEEDS).expect("the default seed count is positive")
        }
        Err(VarError::NotUnicode(value)) => {
            panic!("{PCT_SEEDS_VAR} must be a positive integer, not {value:?}")
        }
    }
}
