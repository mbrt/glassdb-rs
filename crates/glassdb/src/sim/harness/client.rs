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
mod sim_tests {
    use std::sync::Mutex;

    use glassdb_backend::{
        BackendError,
        memory::MemoryBackend,
        middleware::{BackendOp, HookBackend},
    };
    use glassdb_concurr::exec;
    use tokio::sync::Notify;

    use super::super::RunPlan;
    use super::*;
    use crate::sim::key_name;
    use crate::sim::{
        HistoryCollectionOp as C, HistoryInstruction as I, HistoryMode, HistoryTransaction,
        HistoryWorkload,
    };

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Step {
        Wait(usize),
        Write(usize),
        Fail(usize),
    }

    #[derive(Clone, Default)]
    struct RestartWorkload {
        clients: Vec<Vec<Step>>,
        expected_retired: usize,
        expected_writes: Vec<usize>,
    }

    struct RestartState {
        calls: Mutex<Vec<Step>>,
        /// The instance of each step that started.
        instances: Mutex<Vec<(Step, InstanceId)>>,
        entered: AtomicUsize,
        retired: AtomicUsize,
        written: AtomicUsize,
        failed: AtomicBool,
        expected_retired: usize,
        changed: Notify,
        release: Notify,
    }

    struct PendingCall<'a> {
        state: &'a RestartState,
        client: usize,
    }

    impl Drop for PendingCall<'_> {
        fn drop(&mut self) {
            self.state
                .retired
                .fetch_or(1 << self.client, Ordering::SeqCst);
            self.state.changed.notify_one();
        }
    }

    impl SimWorkload for RestartWorkload {
        type Op = Step;
        type State = RestartState;
        type Instance = InstanceId;

        fn clients(&self) -> &[Vec<Self::Op>] {
            &self.clients
        }

        fn new_state(&self) -> Self::State {
            RestartState {
                calls: Mutex::new(Vec::new()),
                instances: Mutex::new(Vec::new()),
                entered: AtomicUsize::new(0),
                retired: AtomicUsize::new(0),
                written: AtomicUsize::new(0),
                failed: AtomicBool::new(false),
                expected_retired: self.expected_retired,
                changed: Notify::new(),
                release: Notify::new(),
            }
        }

        async fn seed(&self, _db: &Database) {}

        fn open_instance(_db: &Database, id: InstanceId) -> InstanceId {
            id
        }

        async fn run_op(
            db: &Database,
            instance: &InstanceId,
            step: &Step,
            state: &Self::State,
        ) -> Result<(), Error> {
            state.calls.lock().unwrap().push(step.clone());
            state
                .instances
                .lock()
                .unwrap()
                .push((step.clone(), *instance));
            match *step {
                Step::Wait(client) => {
                    let _pending = PendingCall { state, client };
                    db.root_collection().read(&key_name(client)).await?;
                    state.entered.fetch_or(1 << client, Ordering::SeqCst);
                    state.changed.notify_one();
                    state.release.notified().await;
                }
                Step::Write(client) => {
                    if client < 2 {
                        assert_eq!(
                            state.retired.load(Ordering::SeqCst) & 3,
                            state.expected_retired
                        );
                    }
                    let key = key_name(client);
                    let key = &key;
                    db.tx(|tx| async move {
                        let root = tx.root_collection();
                        tx.write(&root, key, b"value")
                    })
                    .await?;
                    state.written.fetch_or(1 << client, Ordering::SeqCst);
                    state.changed.notify_one();
                }
                Step::Fail(_) => {
                    state.failed.store(true, Ordering::SeqCst);
                    state.changed.notify_one();
                    return Err(Error::Unavailable("client operation failed".into()));
                }
            }
            Ok(())
        }

        async fn verify(&self, db: &Database, _state: &Self::State, _failures_enabled: bool) {
            for client in 0..4 {
                let expected = self
                    .expected_writes
                    .contains(&client)
                    .then(|| b"value".to_vec());
                assert_eq!(
                    db.root_collection().read(&key_name(client)).await.unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn an_instance_crash_retires_both_clients_before_restart() {
        for cached in [false, true] {
            exec::block_on(async move {
                let workload = RestartWorkload {
                    clients: (0..4)
                        .map(|client| vec![Step::Wait(client), Step::Write(client)])
                        .collect(),
                    expected_retired: 3,
                    expected_writes: (0..4).collect(),
                };
                let mut context =
                    RunPlan::new(workload, FaultConfig::none(), 1, Vec::new(), cached)
                        .setup()
                        .await;
                let state = context.state.clone();
                let mut clients = context.start_clients();
                assert_eq!(clients.signals().len(), 2);
                while state.entered.load(Ordering::SeqCst) != 15 {
                    state.changed.notified().await;
                }
                clients.signals()[0].cancel();
                while state.written.load(Ordering::SeqCst) != 3 {
                    state.changed.notified().await;
                }
                assert_eq!(
                    state.retired.load(Ordering::SeqCst),
                    3,
                    "the independent instance must remain active"
                );
                state.release.notify_waiters();
                clients.join().await;
                let mut calls = state.calls.lock().unwrap().clone();
                for client in 0..4 {
                    for expected in [Step::Wait(client), Step::Write(client)] {
                        let index = calls
                            .iter()
                            .position(|call| *call == expected)
                            .expect("missing client operation");
                        calls.remove(index);
                    }
                }
                assert!(calls.is_empty(), "an operation was replayed: {calls:?}");
                // Clients 0 and 1 share instance task 0. A restart gives it a
                // new instance state, and the other task keeps its own.
                let instances = state.instances.lock().unwrap().clone();
                let instance = |step: Step| {
                    instances
                        .iter()
                        .find(|(call, _)| *call == step)
                        .map(|(_, instance)| *instance)
                        .expect("missing client operation")
                };
                assert_eq!(instance(Step::Wait(0)), instance(Step::Wait(1)));
                assert_ne!(instance(Step::Wait(0)), instance(Step::Write(0)));
                assert_eq!(instance(Step::Write(0)), instance(Step::Write(1)));
                assert_eq!(instance(Step::Wait(2)), instance(Step::Write(2)));
                assert_ne!(instance(Step::Wait(0)), instance(Step::Wait(2)));
                context.teardown(false).await;
            });
        }
    }

    #[test]
    fn foreground_limit_preserves_completed_work_for_verification() {
        for cached in [false, true] {
            exec::block_on(async move {
                let workload = RestartWorkload {
                    clients: (0..4)
                        .map(|client| {
                            vec![Step::Write(client), Step::Wait(client), Step::Write(client)]
                        })
                        .collect(),
                    expected_retired: 0,
                    expected_writes: (0..4).collect(),
                };
                let mut context =
                    RunPlan::new(workload, FaultConfig::none(), 1, Vec::new(), cached)
                        .setup()
                        .await;
                let state = context.state.clone();
                let mut clients = context.start_clients();
                let timed_out = clients.join().await;
                assert!(timed_out);
                assert_eq!(state.entered.load(Ordering::SeqCst), 15);
                assert_eq!(state.retired.load(Ordering::SeqCst), 15);
                assert_eq!(state.calls.lock().unwrap().len(), 8);
                context.teardown(timed_out).await;
            });
        }
    }

    #[test]
    #[should_panic(expected = "a client did not finish within the foreground limit")]
    fn a_run_fails_when_a_client_times_out() {
        exec::block_on(async {
            let workload = RestartWorkload {
                clients: vec![vec![Step::Write(0), Step::Wait(0), Step::Write(0)]],
                expected_retired: 0,
                expected_writes: vec![0],
            };
            crate::sim::harness::run_generic(workload, FaultConfig::none(), 1, Vec::new(), false)
                .await;
        });
    }

    #[test]
    #[should_panic(expected = "a client did not finish within the foreground limit")]
    fn a_run_with_transport_failures_fails_when_a_client_times_out() {
        exec::block_on(async {
            let workload = RestartWorkload {
                // A crash leaves the interrupted wait in doubt, so the
                // client waits again after each restart.
                clients: vec![vec![Step::Wait(0); 8]],
                expected_retired: 0,
                expected_writes: Vec::new(),
            };
            crate::sim::harness::run_generic(
                workload,
                FaultConfig::failures(1),
                1,
                Vec::new(),
                false,
            )
            .await;
        });
    }

    #[test]
    #[should_panic(expected = "assertion `left == right` failed")]
    fn a_timed_out_run_still_reports_a_verify_failure() {
        exec::block_on(async {
            // The write lands, the wait never ends, and verify expects no write.
            let workload = RestartWorkload {
                clients: vec![vec![Step::Write(0), Step::Wait(0)]],
                expected_retired: 0,
                expected_writes: Vec::new(),
            };
            crate::sim::harness::run_generic(workload, FaultConfig::none(), 1, Vec::new(), false)
                .await;
        });
    }

    #[test]
    fn restart_does_not_resume_a_client_stopped_by_an_error() {
        exec::block_on(async {
            let workload = RestartWorkload {
                clients: vec![
                    vec![Step::Fail(0), Step::Write(0)],
                    vec![Step::Wait(1), Step::Write(1)],
                    Vec::new(),
                    Vec::new(),
                ],
                expected_retired: 2,
                expected_writes: vec![1],
            };
            let mut context =
                RunPlan::new(workload, FaultConfig::failures(0), 1, Vec::new(), false)
                    .setup()
                    .await;
            let state = context.state.clone();
            let mut clients = context.start_clients();
            while !state.failed.load(Ordering::SeqCst) || state.entered.load(Ordering::SeqCst) != 2
            {
                state.changed.notified().await;
            }
            clients.signals()[0].cancel();
            clients.join().await;
            let calls = state.calls.lock().unwrap().clone();
            assert_eq!(
                calls.iter().filter(|call| **call == Step::Fail(0)).count(),
                1
            );
            assert_eq!(
                calls.iter().filter(|call| **call == Step::Wait(1)).count(),
                1
            );
            assert_eq!(
                calls.iter().filter(|call| **call == Step::Write(1)).count(),
                1
            );
            assert!(!calls.contains(&Step::Write(0)));
            context.teardown(false).await;
        });
    }

    #[derive(Debug, Clone, Copy, Default)]
    enum PublicFailure {
        #[default]
        Read,
        MutationReply(usize),
    }

    #[derive(Clone)]
    struct RecoveryWorkload {
        history: HistoryWorkload,
        backend: Arc<HookBackend>,
        failure: PublicFailure,
    }

    impl Default for RecoveryWorkload {
        fn default() -> Self {
            Self {
                history: HistoryWorkload::default(),
                backend: HookBackend::new(Arc::new(MemoryBackend::new())),
                failure: PublicFailure::default(),
            }
        }
    }

    struct RecoveryState {
        history: <HistoryWorkload as SimWorkload>::State,
        backend: Arc<HookBackend>,
        failure: PublicFailure,
        outcomes: Mutex<Vec<(u64, Result<(), Error>)>>,
        failed_operation_returned: CancellationToken,
    }

    impl RecoveryState {
        fn inject_failure(&self) -> CancellationToken {
            let cancelled = CancellationToken::new();
            let deadline = cancelled.clone();
            let backend = self.backend.clone();
            // Some failed mutations are retried without returning to the
            // caller. Bound the outage so those cases can also finish.
            if matches!(self.failure, PublicFailure::MutationReply(_)) {
                rt::spawn(async move {
                    tokio::select! {
                        _ = deadline.cancelled() => {},
                        _ = rt::sleep(Duration::from_secs(1)) => {
                            backend.clear_before();
                            backend.clear_after();
                        }
                    }
                });
            }
            match self.failure {
                PublicFailure::Read => self.backend.set_before(|op| {
                    let fail = matches!(
                        op,
                        BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                    );
                    Box::pin(async move {
                        if fail {
                            Err(BackendError::Unavailable("read outage".into()))
                        } else {
                            Ok(())
                        }
                    })
                }),
                PublicFailure::MutationReply(allowed) => {
                    let failed = Arc::new(AtomicBool::new(false));
                    let mutations = AtomicUsize::new(0);
                    self.backend.set_before({
                        let failed = failed.clone();
                        move |_| {
                            let fail = failed.load(Ordering::SeqCst);
                            Box::pin(async move {
                                if fail {
                                    Err(BackendError::Unavailable("outage after lost reply".into()))
                                } else {
                                    Ok(())
                                }
                            })
                        }
                    });
                    self.backend.set_after(move |op, _| {
                        let mutation = matches!(
                            op,
                            BackendOp::WriteIf { .. }
                                | BackendOp::WriteIfNotExists { .. }
                                | BackendOp::DeleteIf { .. }
                        );
                        let fail = mutation && mutations.fetch_add(1, Ordering::SeqCst) >= allowed;
                        if fail {
                            failed.store(true, Ordering::SeqCst);
                        }
                        Box::pin(async move {
                            if fail {
                                Err(BackendError::Unavailable("lost mutation reply".into()))
                            } else {
                                Ok(())
                            }
                        })
                    });
                }
            }
            cancelled
        }
    }

    impl SimWorkload for RecoveryWorkload {
        type Op = HistoryTransaction;
        type State = RecoveryState;
        type Instance = <HistoryWorkload as SimWorkload>::Instance;

        const CONTINUE_AFTER_ADMISSIBLE_ERROR: bool =
            HistoryWorkload::CONTINUE_AFTER_ADMISSIBLE_ERROR;

        fn clients(&self) -> &[Vec<Self::Op>] {
            &self.history.clients
        }

        fn new_state(&self) -> Self::State {
            RecoveryState {
                history: self.history.new_state(),
                backend: self.backend.clone(),
                failure: self.failure,
                outcomes: Mutex::new(Vec::new()),
                failed_operation_returned: CancellationToken::new(),
            }
        }

        async fn open_db(backend: &Arc<dyn Backend>, caches: SimCaches) -> Result<Database, Error> {
            HistoryWorkload::open_db(backend, caches).await
        }

        async fn seed(&self, db: &Database) {
            self.history.seed(db).await;
        }

        fn open_instance(db: &Database, id: InstanceId) -> Self::Instance {
            HistoryWorkload::open_instance(db, id)
        }

        async fn run_op(
            db: &Database,
            instance: &Self::Instance,
            op: &Self::Op,
            state: &Self::State,
        ) -> Result<(), Error> {
            if op.op_id == 3 {
                state.failed_operation_returned.cancelled().await;
            }
            let healing = (op.op_id == 1).then(|| state.inject_failure());
            let result = if op.op_id == 1 && matches!(state.failure, PublicFailure::Read) {
                // A public point read exposes Unavailable without an in-doubt
                // mutation. It makes no change to the history's modeled state.
                db.root_collection()
                    .stale(Duration::ZERO)
                    .read(b"unavailable-probe")
                    .await
                    .map(|_| ())
            } else {
                HistoryWorkload::run_op(db, instance, op, &state.history).await
            };
            if op.op_id == 0 {
                // Let the preceding write-back finish before selecting a
                // mutation reply from the next collection operation.
                rt::sleep(Duration::from_millis(1)).await;
            }
            if let Some(healing) = healing {
                healing.cancel();
                state.backend.clear_before();
                state.backend.clear_after();
                state.failed_operation_returned.cancel();
            }
            state
                .outcomes
                .lock()
                .unwrap()
                .push((op.op_id, result.clone()));
            result
        }

        async fn verify(&self, db: &Database, state: &Self::State, allow_in_doubt: bool) {
            self.history
                .verify(db, &state.history, allow_in_doubt)
                .await;
            let collection = db
                .open_collection(&crate::CollectionPath::new(b"history-shared-0").unwrap())
                .await
                .unwrap();
            assert_eq!(collection.read(b"value").await.unwrap(), Some(vec![3]));
            let outcomes = state.outcomes.lock().unwrap();
            assert_eq!(
                outcomes.len(),
                4,
                "subsequent operations did not run: {outcomes:?}"
            );
            for (id, result) in outcomes.iter() {
                match (id, state.failure) {
                    (1, PublicFailure::Read) => {
                        assert!(matches!(result, Err(Error::Unavailable(_))), "{result:?}")
                    }
                    (1, PublicFailure::MutationReply(_)) => {
                        assert!(
                            matches!(
                                result,
                                Ok(()) | Err(Error::InDoubt(_)) | Err(Error::Unavailable(_))
                            ),
                            "{result:?}"
                        )
                    }
                    _ => assert!(result.is_ok(), "{id}: {result:?}"),
                }
            }
        }
    }

    #[test]
    fn history_continues_on_public_errors_with_shared_collection_names() {
        for peer in [1, 2] {
            for cached in [false, true] {
                let mut in_doubt = false;
                for failure in std::iter::once(PublicFailure::Read)
                    .chain((0..8).map(PublicFailure::MutationReply))
                {
                    in_doubt |= exec::block_on(async move {
                        let mut workload = RecoveryWorkload {
                            failure,
                            ..Default::default()
                        };
                        workload.history.clients[0] = [C::Write(1), C::Drop, C::Write(3)]
                            .into_iter()
                            .enumerate()
                            .map(|(id, operation)| HistoryTransaction {
                                op_id: id as u64,
                                client_id: 0,
                                mode: HistoryMode::Strict,
                                instructions: vec![
                                    I::Collection { slot: 0, operation },
                                    I::WriteLiteral {
                                        key: 0,
                                        value: id as u8 + 1,
                                    },
                                ],
                            })
                            .collect();
                        workload.history.clients[peer] = vec![HistoryTransaction {
                            op_id: 3,
                            client_id: peer,
                            mode: HistoryMode::Strict,
                            instructions: vec![I::Collection {
                                slot: 0,
                                operation: C::Read,
                            }],
                        }];
                        let state = Arc::new(workload.new_state());
                        let caches = RunCaches::new(0, 2, cached);
                        // Use the ordinary public backend interface for injection.
                        // No transaction record, fence, cache, or monitor state
                        // participates in error classification or verification.
                        let seed_backend: Arc<dyn Backend> = workload.backend.clone();
                        let seed = RecoveryWorkload::open_db(&seed_backend, SimCaches::default())
                            .await
                            .unwrap();
                        workload.seed(&seed).await;
                        seed.shutdown().await;
                        let mut clients = ClientRunner::spawn::<RecoveryWorkload>(
                            workload.history.clients.clone(),
                            vec![seed_backend.clone(), seed_backend.clone()],
                            &caches,
                            &state,
                            FaultConfig::failures(0),
                            0,
                        );
                        assert!(
                            !clients.join().await,
                            "foreground limit reached: peer={peer}, failure={failure:?}, cached={cached}, public outcomes={:?}",
                            state.outcomes.lock().unwrap()
                        );
                        let verify = RecoveryWorkload::open_db(&seed_backend, SimCaches::default())
                            .await
                            .unwrap();
                        workload.verify(&verify, &state, true).await;
                        verify.shutdown().await;
                        let outcomes = state.outcomes.lock().unwrap();
                        outcomes.iter().any(|(id, result)| {
                            *id == 1 && matches!(result, Err(Error::InDoubt(_)))
                        })
                    });
                }
                assert!(
                    in_doubt,
                    "no in-doubt public outcome: peer={peer}, cached={cached}"
                );
            }
        }
    }
}
