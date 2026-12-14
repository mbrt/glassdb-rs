//! Client streams and shared database-instance lifetimes for simulation.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_concurr::{Rng, rt};
use tokio_util::sync::CancellationToken;

use crate::{Database, Error};

use super::super::CLIENTS_PER_INSTANCE;
use super::{
    FaultConfig, InstanceId, RunCaches, SimCaches, SimWorkload, client_error_is_admissible,
};

// A stalled request must not prevent checks of completed and in-doubt work.
// This bounds foreground execution only; final consistency verification still
// runs through a fresh database instance. Without transport failures, the
// limit is well above the time of the slowest run of each workload, so only a
// stuck or very slow run reaches it.
const FOREGROUND_LIMIT: Duration = Duration::from_secs(20);
/// Under [`FaultConfig::cancellations`], a client cancels one in this many
/// operations.
const CANCEL_ONE_IN: u64 = 4;
/// A cancelled operation is dropped after at most this many polls.
const MAX_POLLS_BEFORE_CANCEL: u64 = 64;
/// Seed offset of the cancel decisions, so that they do not repeat the PCT
/// stream of the same seed.
const CANCEL_STREAM: u64 = 0xCA9C_E15E_0000_0013;

/// Counts the client operations of a run that started, so that a nemesis can
/// act at a point of the run instead of at a time. The length of a run varies
/// by seconds between workloads and faults, so a time that the seed selects
/// often lands only at the start of the run, or after its end.
pub(super) struct ClientProgress {
    total: usize,
    started: AtomicUsize,
    /// The lowest count that a waiter needs, so that an operation start wakes
    /// the waiters only when they can act.
    wake_at: AtomicUsize,
    /// Whether each instance task still runs.
    running: Vec<AtomicBool>,
    finished: AtomicBool,
    changed: tokio::sync::Notify,
}

impl ClientProgress {
    fn new(total: usize, instances: usize) -> Self {
        Self {
            total,
            started: AtomicUsize::new(0),
            wake_at: AtomicUsize::new(usize::MAX),
            running: (0..instances).map(|_| AtomicBool::new(true)).collect(),
            finished: AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
        }
    }

    /// Returns the instances whose tasks still run, in ascending order.
    pub(super) fn running_instances(&self) -> Vec<usize> {
        (0..self.running.len())
            .filter(|instance| self.running[*instance].load(Ordering::SeqCst))
            .collect()
    }

    fn finish_instance(&self, instance: usize) {
        self.running[instance].store(false, Ordering::SeqCst);
    }

    /// Returns the number of planned client operations of the run.
    pub(super) fn total(&self) -> usize {
        self.total
    }

    fn start_operation(&self) {
        let started = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        if started >= self.wake_at.load(Ordering::SeqCst) {
            // Each waiter that cannot act yet registers its count again.
            self.wake_at.store(usize::MAX, Ordering::SeqCst);
            self.changed.notify_waiters();
        }
    }

    /// Records that the clients stopped. A client can stop before its last
    /// operation, so a wait for a later operation then ends.
    pub(super) fn finish(&self) {
        self.finished.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    /// Waits until `count` client operations started. Returns `false` when
    /// the clients stopped first.
    pub(super) async fn wait_for(&self, count: usize) -> bool {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Registered before the checks, so no change between a check and
            // the wait is lost.
            changed.as_mut().enable();
            if self.started.load(Ordering::SeqCst) >= count {
                return true;
            }
            if self.finished.load(Ordering::SeqCst) {
                return false;
            }
            self.wake_at.fetch_min(count, Ordering::SeqCst);
            changed.await;
        }
    }
}

#[derive(PartialEq, Eq)]
enum InstanceExit {
    Finished,
    Crashed,
    TimedOut,
}

/// Owns instance tasks and their crash signals for one run.
pub(super) struct ClientRunner {
    handles: Vec<rt::JoinHandle<bool>>,
    signals: Vec<CancellationToken>,
    progress: Arc<ClientProgress>,
}

impl ClientRunner {
    /// Runs adjacent pairs of client streams through shared database handles.
    pub(super) fn spawn<W: SimWorkload>(
        client_ops: Vec<Vec<W::Op>>,
        instance_backends: Vec<Arc<dyn Backend>>,
        caches: &RunCaches,
        state: &Arc<W::State>,
        faults: FaultConfig,
        seed: u64,
    ) -> Self {
        assert_eq!(
            instance_backends.len(),
            client_ops.len().div_ceil(CLIENTS_PER_INSTANCE)
        );
        let progress = Arc::new(ClientProgress::new(
            client_ops.iter().map(Vec::len).sum(),
            instance_backends.len(),
        ));
        let mut clients = client_ops.into_iter().enumerate();
        let next_instance = Arc::new(AtomicU64::new(0));
        let mut handles = Vec::with_capacity(instance_backends.len());
        let mut signals = Vec::with_capacity(instance_backends.len());
        for (instance, backend) in instance_backends.into_iter().enumerate() {
            let signal = CancellationToken::new();
            signals.push(signal.clone());
            let clients = clients
                .by_ref()
                .take(CLIENTS_PER_INSTANCE)
                .map(|(client, ops)| {
                    Arc::new(ClientStream {
                        ops,
                        consumed: AtomicUsize::new(0),
                        stopped: AtomicBool::new(false),
                        cancels: faults
                            .cancellations_enabled()
                            .then(|| Rng::new(seed ^ CANCEL_STREAM).next_u64() ^ client as u64),
                    })
                })
                .collect();
            let task = InstanceTask::<W> {
                clients,
                backend,
                signal,
                state: state.clone(),
                caches: caches.instance(instance),
                faults,
                next_instance: next_instance.clone(),
                progress: progress.clone(),
            };
            let progress = progress.clone();
            handles.push(rt::spawn(async move {
                let timed_out = task.run().await;
                progress.finish_instance(instance);
                timed_out
            }));
        }
        Self {
            handles,
            signals,
            progress,
        }
    }

    /// Returns the instance signals targeted by the crash nemesis.
    pub(super) fn signals(&self) -> &[CancellationToken] {
        &self.signals
    }

    /// Returns the progress of the client operations of the run.
    pub(super) fn progress(&self) -> &Arc<ClientProgress> {
        &self.progress
    }

    /// Collects instance results and reports whether a foreground limit was reached.
    pub(super) async fn join(&mut self) -> bool {
        let mut timed_out = false;
        for handle in std::mem::take(&mut self.handles) {
            timed_out |= handle.await.expect("client task failed");
        }
        timed_out
    }
}

struct ClientStream<O> {
    ops: Vec<O>,
    consumed: AtomicUsize,
    stopped: AtomicBool,
    /// The seed that selects the cancelled operations, if the run cancels
    /// operations.
    cancels: Option<u64>,
}

impl<O> ClientStream<O> {
    /// Returns after how many polls the client cancels `operation`, if it
    /// cancels it. One in [`CANCEL_ONE_IN`] operations is cancelled.
    fn cancel_after(&self, operation: usize) -> Option<u64> {
        let mut rng = Rng::new(self.cancels? ^ (operation as u64).rotate_left(32));
        (rng.below(CANCEL_ONE_IN) == 0).then(|| 1 + rng.below(MAX_POLLS_BEFORE_CANCEL))
    }

    fn has_remaining(&self) -> bool {
        !self.stopped.load(Ordering::SeqCst)
            && self.consumed.load(Ordering::SeqCst) < self.ops.len()
    }
}

struct InstanceTask<W: SimWorkload> {
    clients: Vec<Arc<ClientStream<W::Op>>>,
    backend: Arc<dyn Backend>,
    signal: CancellationToken,
    state: Arc<W::State>,
    caches: SimCaches,
    faults: FaultConfig,
    /// Shared by every instance task of the run, so each open gets a new
    /// identifier.
    next_instance: Arc<AtomicU64>,
    progress: Arc<ClientProgress>,
}

impl<W: SimWorkload> InstanceTask<W> {
    async fn run(self) -> bool {
        let exit = self.run_until_stopped(self.signal.clone()).await;
        if exit == InstanceExit::Finished {
            return false;
        }
        if let Some(media) = &self.caches.media {
            // All client handles and the owning database must be dropped before
            // the shared cache medium can crash and reopen.
            media.crash();
        }
        if exit == InstanceExit::TimedOut {
            return true;
        }
        if self.clients.iter().any(|client| client.has_remaining()) {
            // Each interrupted operation stays in doubt. A new signal prevents
            // another nemesis crash during restart; the foreground limit remains.
            return self.run_until_stopped(CancellationToken::new()).await
                == InstanceExit::TimedOut;
        }
        false
    }

    /// Runs one database instance until its streams finish or it crashes.
    async fn run_until_stopped(&self, signal: CancellationToken) -> InstanceExit {
        let db = match W::open_db(&self.backend, self.caches.clone()).await {
            Ok(db) => db,
            Err(error) => {
                Self::assert_admissible_error(self.faults, "opening client database", error);
                return InstanceExit::Finished;
            }
        };
        let id = InstanceId(self.next_instance.fetch_add(1, Ordering::SeqCst));
        let instance = Arc::new(W::open_instance(&db, id));
        let mut handles = Vec::with_capacity(self.clients.len());
        for client in &self.clients {
            if !client.has_remaining() {
                continue;
            }
            let client = client.clone();
            let db = db.clone();
            let instance = instance.clone();
            let state = self.state.clone();
            let signal = signal.clone();
            let faults = self.faults;
            let progress = self.progress.clone();
            handles.push(rt::spawn(async move {
                tokio::select! {
                    biased;
                    _ = signal.cancelled() => {}
                    _ = Self::run_operations(&db, &instance, &client, &state, &progress, faults) => {}
                }
            }));
        }
        // Dropping a task handle detaches it. Join every client before dropping
        // the database so a crashed instance cannot retain live shared handles.
        let join = async move {
            for handle in handles {
                handle.await.expect("client task failed");
            }
        };
        tokio::pin!(join);
        tokio::select! {
            biased;
            _ = &mut join => {},
            _ = rt::sleep(FOREGROUND_LIMIT) => {
                signal.cancel();
                join.await;
                return InstanceExit::TimedOut;
            }
        }
        if signal.is_cancelled() {
            InstanceExit::Crashed
        } else {
            db.shutdown().await;
            InstanceExit::Finished
        }
    }

    /// Runs a client's remaining request stream in order.
    async fn run_operations(
        db: &Database,
        instance: &W::Instance,
        client: &ClientStream<W::Op>,
        state: &W::State,
        progress: &ClientProgress,
        faults: FaultConfig,
    ) {
        let consumed = client.consumed.load(Ordering::SeqCst);
        for (operation, op) in client.ops.iter().enumerate().skip(consumed) {
            // Publish consumption before invocation so cancellation cannot replay
            // an operation that may already have changed storage.
            client.consumed.store(operation + 1, Ordering::SeqCst);
            progress.start_operation();
            let run = W::run_op(db, instance, op, state);
            let result = match client.cancel_after(operation) {
                Some(polls) => match poll_at_most(run, polls).await {
                    Some(result) => result,
                    // The operation stays in doubt, as after a crash.
                    None => continue,
                },
                None => run.await,
            };
            if let Err(error) = result {
                Self::assert_admissible_error(faults, "running client operation", error);
                if !W::CONTINUE_AFTER_ADMISSIBLE_ERROR {
                    client.stopped.store(true, Ordering::SeqCst);
                    return;
                }
            }
        }
        client.stopped.store(true, Ordering::SeqCst);
    }

    fn assert_admissible_error(faults: FaultConfig, context: &str, error: Error) {
        if client_error_is_admissible(faults, &error) {
            return;
        }
        panic!("{context} returned unexpected error: {error} ({error:?})");
    }
}

/// Polls `future` at most `polls` times, and drops it if it is still not
/// ready after that. Returns `None` when it dropped `future`.
async fn poll_at_most<F: Future>(future: F, polls: u64) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let mut left = polls;
    std::future::poll_fn(move |cx| {
        if left == 0 {
            return Poll::Ready(None);
        }
        left -= 1;
        future.as_mut().poll(cx).map(Some)
    })
    .await
}

#[cfg(test)]
mod sim_tests;
