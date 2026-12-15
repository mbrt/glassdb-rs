//! The workers of a cell: the transactions of each shape, the gate between
//! the warm-up and the measurement, and the end of the measurement.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use glassdb::{Collection, Database, Error as GError, StaleDatabaseView, Stats};
use glassdb_bench_scale::backend_breakdown::BackendBreakdownHandle;
use glassdb_bench_scale::bench::Bench;
use glassdb_concurr::rt;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::task::JoinHandle;

use super::Window;
use super::kinds::{Access, Input, Kind};
use super::model::{CollectionChoice, DatabaseOptions, PoolSpec};
use super::seed::{open_collections_of, shutdown};
use super::sources::WorkerKeys;
use super::until::Until;
use crate::time::{Cores, TransactionCpu};

/// The state that all workers of a cell share.
pub(crate) struct Shared {
    /// Stops all workers at once.
    pub(crate) stop: AtomicBool,
    /// Set by a worker that stops with an error.
    pub(crate) failed: AtomicBool,
    /// Whether the transactions that start now are in the measurement.
    pub(crate) recording: AtomicBool,
    pub(crate) pause: Pause,
    /// The workers that end the measurement by their passes, and have not
    /// ended it yet.
    pub(crate) passes_left: AtomicUsize,
    /// Times the warm-up transactions, which are not reported. A bench that
    /// never starts records nothing, but retries in-doubt outcomes like the
    /// measurement does.
    pub(crate) warm_bench: Bench,
    pub(crate) affinity: u8,
    pub(crate) until: Until,
    /// The storage counters, for the start of a pass.
    pub(crate) breakdown: BackendBreakdownHandle,
    /// The start of the pass that ended the measurement, when the end
    /// condition leaves that pass out.
    pub(crate) boundary: Mutex<Option<Boundary>>,
    /// The model time that a worker spends after each transaction, in place
    /// of its CPU work.
    pub(crate) transaction_cpu: TransactionCpu,
}

/// The state at the start of the pass that ended the measurement.
#[derive(Clone, Copy)]
pub(crate) struct Boundary {
    /// The samples of the shape of the worker before the pass.
    pub(crate) samples: usize,
    pub(crate) window: Window,
    pub(crate) wall: Instant,
    pub(crate) model: rt::Instant,
}

/// One shape of one group, as its workers run it.
pub(crate) struct ShapeRun {
    pub(crate) name: String,
    /// Whether the result has the shape, and the end condition waits for it.
    pub(crate) measured: bool,
    pub(crate) kind: Arc<dyn Kind>,
    /// The pool of each access of the shape.
    pub(crate) pools: Vec<PoolSpec>,
    /// The collection that each access uses.
    pub(crate) choices: Vec<CollectionChoice>,
    /// The consecutive collections that each access uses, from its chosen
    /// one on.
    pub(crate) collections: Vec<usize>,
    pub(crate) bench: Arc<Bench>,
}

/// The windows of the database instances that workers open for single
/// transactions, which no group instance counts.
#[derive(Default)]
pub(crate) struct OwnInstances {
    pub(crate) workload: Mutex<Window>,
    pub(crate) shutdown: Mutex<Window>,
    /// From before each open to after each shutdown, so that the opens can be
    /// taken out of the windows of the storage.
    pub(crate) lifecycle: Mutex<Window>,
}

/// Opens new database instances over the storage of a cell.
#[derive(Clone)]
pub(crate) struct Opener {
    pub(crate) backend: Arc<dyn glassdb::Backend>,
    pub(crate) breakdown: BackendBreakdownHandle,
    pub(crate) database: String,
    pub(crate) options: DatabaseOptions,
    /// The pool of each access of the shape.
    pub(crate) pools: Vec<String>,
    pub(crate) collections: usize,
    pub(crate) drain_timeout: Duration,
}

/// Where a worker runs its transactions.
pub(crate) enum Target {
    /// An instance of its group, with its collections of the pool of each
    /// access.
    Instance {
        db: Database,
        collections: Vec<Arc<[Collection]>>,
    },
    /// A new instance for each transaction.
    Fresh {
        opener: Opener,
        own: Arc<OwnInstances>,
    },
}

/// One worker.
pub(crate) struct Worker {
    pub(crate) shared: Arc<Shared>,
    pub(crate) shape: Arc<ShapeRun>,
    pub(crate) target: Target,
    /// The keys of the worker for each access of the shape, or none for an
    /// access that selects no keys.
    pub(crate) keys: Vec<Option<WorkerKeys>>,
    pub(crate) home: usize,
    pub(crate) collections: usize,
    pub(crate) seed: u64,
    /// The stale view of the worker on its instance, if its kind uses one.
    pub(crate) view: OnceLock<StaleDatabaseView>,
    /// The model cores of the instance of the worker. A worker that opens a
    /// new instance for each transaction has its own.
    pub(crate) cores: Cores,
}

/// A gate between the transactions of all workers of a cell.
///
/// The warm-up and the measurement share the workers, and a transaction that
/// runs while the measurement starts would count work of the warm-up. Closing
/// the gate lets each worker finish its transaction and wait, so that the
/// measurement starts with no transaction in flight.
#[derive(Default)]
pub(crate) struct Pause {
    state: Mutex<PauseState>,
    changed: tokio::sync::Notify,
}

#[derive(Default)]
struct PauseState {
    closed: bool,
    waiting: usize,
}

/// How the measurement ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The end condition was met.
    Met,
    /// The maximum duration came first.
    Capped,
    /// A worker stopped with an error.
    WorkerStopped,
}

impl Pause {
    /// Returns a gate that is closed until the first [`Pause::open`], so that
    /// no worker starts a transaction before the warm-up or the measurement.
    pub(crate) fn closed() -> Self {
        let pause = Self::default();
        pause.state.lock().unwrap().closed = true;
        pause
    }

    /// Closes the gate and waits until `workers` wait at it, or until `stop`
    /// is set.
    pub(crate) async fn close_and_wait(&self, workers: usize, stop: &AtomicBool) {
        self.state.lock().unwrap().closed = true;
        loop {
            let changed = self.changed.notified();
            if self.state.lock().unwrap().waiting >= workers || stop.load(Ordering::Relaxed) {
                return;
            }
            // A worker that stops with an error sets `stop` and never waits.
            tokio::select! {
                () = changed => {}
                () = rt::sleep(Duration::from_millis(20)) => {}
            }
        }
    }

    /// Opens the gate, so that the waiting workers continue.
    pub(crate) fn open(&self) {
        self.state.lock().unwrap().closed = false;
        self.changed.notify_waiters();
    }

    /// Waits while the gate is closed, unless `stop` is set.
    async fn pass(&self, stop: &AtomicBool) {
        let mut counted = false;
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().unwrap();
                if !state.closed || stop.load(Ordering::Relaxed) {
                    if counted {
                        state.waiting -= 1;
                    }
                    return;
                }
                if !counted {
                    state.waiting += 1;
                    counted = true;
                    self.changed.notify_waiters();
                }
            }
            tokio::select! {
                () = changed => {}
                () = rt::sleep(Duration::from_millis(20)) => {}
            }
        }
    }
}

impl Worker {
    /// Spawns the worker on the current runtime.
    pub(crate) fn spawn(self) -> JoinHandle<Result<(), GError>> {
        tokio::spawn(async move {
            let shared = self.shared.clone();
            let result = self.run().await;
            if result.is_err() {
                shared.failed.store(true, Ordering::Relaxed);
                shared.stop.store(true, Ordering::Relaxed);
            }
            result
        })
    }

    /// Runs transactions until the cell stops, or until the passes of the
    /// worker end the measurement.
    ///
    /// Only the cell stops the other workers: if one shape stopped first, the
    /// windows would end with an idle tail that lowers the last window.
    async fn run(self) -> Result<(), GError> {
        let shared = &self.shared;
        let mut rng = StdRng::seed_from_u64(self.seed);
        // The CPU charges have their own generator, so that their jitter does
        // not change the keys that the worker selects.
        let mut cpu_rng = StdRng::seed_from_u64(self.seed ^ CPU_SEED);
        let kind = &self.shape.kind;
        let repeats = kind.repeats().max(1);
        let pass_len = self
            .keys
            .iter()
            .flatten()
            .find_map(WorkerKeys::pass_len)
            .filter(|_| shared.until.by_passes() && self.shape.measured);
        let mut round = 0u64;
        let mut measured = 0u64;
        let mut pass_start: Option<(Stats, Boundary)> = None;
        let mut targets = vec![self.home; self.shape.pools.len()];
        let mut keys: Vec<Vec<Vec<u8>>> = Vec::new();
        while !shared.stop.load(Ordering::Relaxed) {
            shared.pause.pass(&shared.stop).await;
            if shared.stop.load(Ordering::Relaxed) {
                break;
            }
            // Select the inputs outside the measurement, so that their work does
            // not count in the latency.
            if round.is_multiple_of(repeats) {
                let collection =
                    pick_collection(&mut rng, self.home, self.collections, shared.affinity);
                targets = pick_targets(&mut rng, collection, self.collections, &self.shape.choices);
                keys = self
                    .keys
                    .iter()
                    .zip(&self.shape.pools)
                    .map(|(keys, pool)| match keys {
                        Some(keys) => keys
                            .select(&mut rng, round)
                            .into_iter()
                            .map(|index| pool.key(index))
                            .collect(),
                        None => Vec::new(),
                    })
                    .collect();
            }
            let recording = shared.recording.load(Ordering::Relaxed);
            let bench: &Bench = if recording {
                &self.shape.bench
            } else {
                &shared.warm_bench
            };
            if recording
                && pass_len.is_some()
                && pass_start.is_none()
                && let Some(stats) = self.instance_stats()
            {
                let boundary = Boundary {
                    samples: self.shape.bench.sample_count(),
                    window: Window {
                        stats,
                        breakdown: shared.breakdown.snapshot(),
                    },
                    wall: Instant::now(),
                    model: rt::Instant::now(),
                };
                pass_start = Some((stats, boundary));
            }
            let cpu = shared
                .transaction_cpu
                .charge(kind.cpu_units(&self.shape.pools), &mut cpu_rng);
            self.once(bench, &targets, &keys, round, recording, cpu)
                .await?;
            round += 1;
            let Some(pass_len) = pass_len.filter(|_| recording) else {
                continue;
            };
            measured += 1;
            if !measured.is_multiple_of(pass_len) {
                continue;
            }
            let start = pass_start.take();
            let pass = match (self.instance_stats(), start) {
                (Some(end), Some((start, _))) => end - start,
                _ => Stats::default(),
            };
            let ended = match &shared.until {
                Until::Passes => true,
                Until::Pass(condition) => condition.ends(&pass),
                Until::Converged | Until::Duration => false,
            };
            if ended {
                if shared.until.excludes_last_pass() {
                    *shared.boundary.lock().unwrap() = start.map(|(_, boundary)| boundary);
                }
                shared.passes_left.fetch_sub(1, Ordering::Relaxed);
                break;
            }
        }
        Ok(())
    }

    /// Runs one transaction of the shape, then spends `cpu`, the model time
    /// that stands for its CPU work, on a core of its instance. It is in the
    /// measured latency.
    async fn run_kind(&self, input: &Input<'_>, cpu: Duration) -> Result<(), GError> {
        let result = self.shape.kind.run(input).await;
        self.cores.spend(cpu).await;
        result
    }

    async fn once(
        &self,
        bench: &Bench,
        targets: &[usize],
        keys: &[Vec<Vec<u8>>],
        round: u64,
        recording: bool,
        cpu: Duration,
    ) -> Result<(), GError> {
        match &self.target {
            Target::Instance { db, collections } => {
                let selected = self.select(collections, targets);
                let accesses = self.accesses(&selected, keys);
                let input = Input {
                    db,
                    accesses: &accesses,
                    round,
                    view: &self.view,
                };
                bench.measure(|| self.run_kind(&input, cpu)).await
            }
            Target::Fresh { opener, own } => {
                let start = opener.breakdown.snapshot();
                let db = opener
                    .options
                    .apply(Database::builder(&opener.database, opener.backend.clone()))
                    .map_err(|e| GError::internal(e.to_string()))?
                    .open()
                    .await?;
                let mut collections = Vec::with_capacity(opener.pools.len());
                for pool in &opener.pools {
                    collections.push(open_collections_of(&db, pool, opener.collections).await?);
                }
                let selected = self.select(&collections, targets);
                let accesses = self.accesses(&selected, keys);
                // A view belongs to one instance, and this instance ends with
                // the transaction.
                let view = OnceLock::new();
                let input = Input {
                    db: &db,
                    accesses: &accesses,
                    round,
                    view: &view,
                };
                let before = Window::now(&db, &opener.breakdown);
                let result = bench.measure(|| self.run_kind(&input, cpu)).await;
                let after = Window::now(&db, &opener.breakdown);
                drop(accesses);
                drop(selected);
                drop(collections);
                shutdown(&db, opener.drain_timeout).await?;
                if recording {
                    let end = Window::now(&db, &opener.breakdown);
                    own.workload.lock().unwrap().add(after.since(&before));
                    own.shutdown.lock().unwrap().add(end.since(&after));
                    own.lifecycle.lock().unwrap().add(Window {
                        stats: end.stats,
                        breakdown: end.breakdown - start,
                    });
                }
                result
            }
        }
    }

    /// Returns the collections of each access, from the collection of its
    /// pool in `targets` on.
    fn select<C: AsRef<[Collection]>>(
        &self,
        collections: &[C],
        targets: &[usize],
    ) -> Vec<Vec<Collection>> {
        collections
            .iter()
            .zip(targets)
            .zip(&self.shape.collections)
            .map(|((collections, first), count)| {
                select_collections(collections.as_ref(), *first, *count)
            })
            .collect()
    }

    /// Returns the accesses of one transaction.
    fn accesses<'a>(
        &'a self,
        collections: &'a [Vec<Collection>],
        keys: &'a [Vec<Vec<u8>>],
    ) -> Vec<Access<'a>> {
        collections
            .iter()
            .zip(keys)
            .zip(&self.shape.pools)
            .map(|((collections, keys), pool)| Access {
                collections,
                keys,
                pool,
            })
            .collect()
    }

    fn instance_stats(&self) -> Option<Stats> {
        match &self.target {
            Target::Instance { db, .. } => Some(db.stats()),
            Target::Fresh { .. } => None,
        }
    }
}

/// Runs the measurement until its end condition, or until `max` of model
/// time.
pub(crate) async fn drive(
    shared: &Shared,
    benches: &[Arc<Bench>],
    target: u64,
    min: Duration,
    max: Duration,
) -> Outcome {
    let started = rt::Instant::now();
    // Poll often enough to react promptly, coarsely enough to stay negligible.
    let step = (max / 40).clamp(Duration::from_millis(20), Duration::from_millis(250));
    loop {
        glassdb_concurr::rt::sleep(step).await;
        if shared.failed.load(Ordering::Relaxed) {
            return Outcome::WorkerStopped;
        }
        let elapsed = started.elapsed();
        let met = match shared.until {
            Until::Converged => {
                elapsed >= min
                    && (target == 0
                        || benches
                            .iter()
                            .all(|bench| bench.sample_count() as u64 >= target))
            }
            Until::Duration => elapsed >= min,
            Until::Passes | Until::Pass(_) => shared.passes_left.load(Ordering::Relaxed) == 0,
        };
        if met {
            return Outcome::Met;
        }
        if elapsed >= max {
            return Outcome::Capped;
        }
    }
}

/// Distributes workers across instances evenly, omitting empty slots.
pub(crate) fn split_workers(workers: usize, instances: usize) -> Vec<usize> {
    let instances = instances.max(1).min(workers.max(1));
    let base = workers / instances;
    let remainder = workers % instances;
    (0..instances)
        .map(|index| base + usize::from(index < remainder))
        .collect()
}

/// Changes the seed of a worker into the seed of its CPU charges.
const CPU_SEED: u64 = 0xC0FF_EE00_C0FF_EE00;

/// Returns the random seed of the `index`th worker of a cell.
pub(crate) fn worker_seed(index: usize) -> u64 {
    0x9E37_79B9_7F4A_7C15_u64.wrapping_add((index as u64 + 1).wrapping_mul(0x1000_0000_0000_0001))
}

/// Selects the home collection with the configured affinity.
fn pick_collection(rng: &mut StdRng, home: usize, collections: usize, affinity: u8) -> usize {
    // Draw both at every affinity, so that cells with other affinities keep
    // the same later draws.
    let choose_home = rng.random_range(0..100u8) < affinity;
    let uniform = rng.random_range(0..collections.max(1));
    if choose_home { home } else { uniform }
}

/// Returns the collection of each access with `choices`, in a transaction on
/// `collection`.
fn pick_targets(
    rng: &mut StdRng,
    collection: usize,
    collections: usize,
    choices: &[CollectionChoice],
) -> Vec<usize> {
    let mut targets = Vec::with_capacity(choices.len());
    for choice in choices {
        let target = match *choice {
            CollectionChoice::Transaction => collection,
            CollectionChoice::Remote(pct) => pick_remote(rng, collection, collections, pct),
            CollectionChoice::Access(index) => targets[index],
        };
        targets.push(target);
    }
    targets
}

/// Returns `collection`, or with `remote_pct` percent another collection, at
/// random.
fn pick_remote(rng: &mut StdRng, collection: usize, collections: usize, remote_pct: u8) -> usize {
    // Draw both at every percentage, as `pick_collection` does.
    let remote = rng.random_range(0..100u8) < remote_pct;
    let other = rng.random_range(0..collections.saturating_sub(1).max(1));
    if !remote || collections < 2 {
        return collection;
    }
    if other >= collection {
        other + 1
    } else {
        other
    }
}

/// Returns `count` collections from `first` on, wrapping around.
fn select_collections(collections: &[Collection], first: usize, count: usize) -> Vec<Collection> {
    (0..count.max(1))
        .map(|offset| collections[(first + offset) % collections.len()].clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_access_uses_the_collection_of_its_choice() {
        use CollectionChoice::{Access, Remote, Transaction};
        let mut rng = StdRng::seed_from_u64(2);
        let choices = [Transaction, Remote(100), Access(1), Remote(0)];
        for _ in 0..20 {
            let targets = pick_targets(&mut rng, 1, 3, &choices);
            assert_eq!(targets[0], 1);
            assert_ne!(targets[1], 1);
            assert_eq!(targets[2], targets[1]);
            assert_eq!(targets[3], 1);
        }
    }

    #[test]
    fn a_remote_access_uses_another_collection() {
        let mut rng = StdRng::seed_from_u64(1);
        let picks: Vec<usize> = (0..200).map(|_| pick_remote(&mut rng, 2, 4, 50)).collect();
        let remote = picks.iter().filter(|&&pick| pick != 2).count();
        assert!((50..150).contains(&remote), "{remote} remote of 200");
        assert!(picks.iter().all(|&pick| pick < 4));
        assert!((0..200).all(|_| pick_remote(&mut rng, 0, 1, 100) == 0));
        assert!((0..200).all(|_| pick_remote(&mut rng, 3, 4, 0) == 3));
    }

    #[test]
    fn worker_distribution_keeps_every_open_instance_active() {
        let cases = [
            (1, 5, vec![1]),
            (5, 5, vec![1, 1, 1, 1, 1]),
            (8, 5, vec![2, 2, 2, 1, 1]),
            (10, 5, vec![2, 2, 2, 2, 2]),
        ];
        for (workers, instances, expected) in cases {
            assert_eq!(split_workers(workers, instances), expected);
        }
    }
}
