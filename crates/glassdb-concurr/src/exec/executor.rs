//! A minimal deterministic, single-threaded async executor for simulation
//! testing (`--cfg sim` only).
//!
//! The executor controls the order in which ready tasks are polled via a
//! pluggable [`Scheduler`], and drives time virtually (a sleep registers a timer
//! and "now" only advances when no task is runnable). Because scheduling and
//! time are pure functions of the scheduler's own state, a whole run replays
//! identically from the same seed/tape — the property the simulation tests
//! rely on (see ADR-011).
//!
//! Crucially, the executor reuses `tokio::sync` (which is runtime-agnostic) and
//! `tokio::select!` unchanged: those wake tasks through the standard `Waker`
//! API, which routes into this executor's ready set, so interleaving control is
//! obtained without re-implementing the synchronization surface. `biased`
//! selects poll top-to-bottom; non-`biased` ones stay deterministic because
//! [`block_on_with`] seeds tokio's branch-poll RNG from the run seed.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use crate::rng::Rng;

use super::scheduler::{Scheduler, TapeScheduler, TaskId};

/// Maximum number of scheduler steps (task polls plus virtual-time advances) a
/// single [`block_on_with`] run may take before it is declared non-terminating
/// and panics. A deterministic backstop (a *single-execution timeout* measured
/// in schedule steps rather than wall-clock, so it trips identically on every
/// replay) against livelock or an infinite retry loop (a bug class DST hunts):
/// a legitimate bounded workload uses orders of magnitude fewer steps, while a
/// run that never terminates trips this instead of hanging forever.
///
/// Set ~700x above the heaviest legitimate run observed across the whole sim
/// suite (~1.4k steps), so it cannot false-trip a bounded workload.
const DEFAULT_STEP_BUDGET: u64 = 1_000_000;

struct TimerEntry {
    deadline: u64,
    id: u64,
    waker: Waker,
}

impl PartialEq for TimerEntry {
    fn eq(&self, o: &Self) -> bool {
        self.deadline == o.deadline && self.id == o.id
    }
}
impl Eq for TimerEntry {}
impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for TimerEntry {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (self.deadline, self.id).cmp(&(o.deadline, o.id))
    }
}

struct Task {
    future: Pin<Box<dyn Future<Output = ()>>>,
    /// The same waker for every poll, so that a future can detect with
    /// [`Waker::will_wake`] that it moved to another task.
    waker: Waker,
}

struct Inner {
    next_task: u64,
    next_timer: u64,
    /// Virtual time, in nanoseconds since the run started.
    now: u64,
    tasks: BTreeMap<TaskId, Task>,
    ready: BTreeSet<TaskId>,
    timers: BinaryHeap<Reverse<TimerEntry>>,
    pending_spawns: VecDeque<TaskId>,
    /// Simulated entropy source for `fill_random` (e.g. `TxId` prefixes), seeded
    /// so the run is reproducible.
    entropy: Rng,
}

/// Tasks woken via a `Waker`. The only state shared with wakers, so it is the
/// only part that must be `Send + Sync`.
#[derive(Default)]
struct WakeQueue {
    woken: Mutex<Vec<TaskId>>,
}

impl WakeQueue {
    fn push(&self, t: TaskId) {
        self.woken.lock().unwrap().push(t);
    }
    fn take(&self) -> Vec<TaskId> {
        std::mem::take(&mut *self.woken.lock().unwrap())
    }
}

struct TaskWaker {
    q: Arc<WakeQueue>,
    tid: TaskId,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.q.push(self.tid);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.q.push(self.tid);
    }
}

/// A cheap handle to the running executor, kept in a thread-local so `spawn`,
/// `sleep`, and `Instant::now` can reach it without being threaded through every
/// call. The futures live behind `Rc<RefCell<..>>` (single-threaded), while the
/// wake queue is the `Arc` shared with wakers.
#[derive(Clone)]
struct Handle {
    inner: Rc<RefCell<Inner>>,
    wake: Arc<WakeQueue>,
}

thread_local! {
    static CURRENT: RefCell<Option<Handle>> = const { RefCell::new(None) };
}

fn current() -> Option<Handle> {
    CURRENT.with(|c| c.borrow().clone())
}

impl Handle {
    fn now(&self) -> u64 {
        self.inner.borrow().now
    }

    fn spawn_raw(&self, fut: Pin<Box<dyn Future<Output = ()>>>) -> TaskId {
        let mut inner = self.inner.borrow_mut();
        let id = TaskId(inner.next_task);
        inner.next_task += 1;
        let waker = Waker::from(Arc::new(TaskWaker {
            q: self.wake.clone(),
            tid: id,
        }));
        inner.tasks.insert(id, Task { future: fut, waker });
        inner.ready.insert(id);
        inner.pending_spawns.push_back(id);
        id
    }

    fn register_timer(&self, deadline: u64, waker: Waker) {
        let mut inner = self.inner.borrow_mut();
        let id = inner.next_timer;
        inner.next_timer += 1;
        inner.timers.push(Reverse(TimerEntry {
            deadline,
            id,
            waker,
        }));
    }
}

fn drain_spawn_notifications(handle: &Handle, scheduler: &mut dyn Scheduler) {
    loop {
        let spawned = handle.inner.borrow_mut().pending_spawns.pop_front();
        let Some(spawned) = spawned else {
            return;
        };
        scheduler.on_spawn(spawned);
    }
}

/// Restores the previous `CURRENT` handle when dropped, even on panic.
struct CurrentGuard(Option<Handle>);

impl Drop for CurrentGuard {
    fn drop(&mut self) {
        CURRENT.with(|c| *c.borrow_mut() = self.0.take());
    }
}

/// Drops the background tasks of a run while the run's handle is still the
/// `CURRENT` executor.
///
/// Some futures invoke `rt::spawn` from their `Drop` (e.g. `Dedup::DriverGuard`
/// hands the rest of a batch off to a freshly-spawned owner), and that dispatch
/// needs to see the simulation executor still installed. A guard does this on
/// the normal return and while a panic unwinds: without `CURRENT`, that spawn
/// would panic in a destructor and abort the process. Re-entrant spawns from a
/// task's `Drop` would deadlock on the executor's `RefCell` if we held it across
/// the drop, so we repeatedly snapshot-and-clear the task map until it stays
/// empty. The tasks are dropped without running, so the scheduler does not need
/// to learn about them.
struct TaskDrain(Handle);

impl Drop for TaskDrain {
    fn drop(&mut self) {
        loop {
            let drained = {
                let mut inner = self.0.inner.borrow_mut();
                inner.pending_spawns.clear();
                std::mem::take(&mut inner.tasks)
            };
            if drained.is_empty() {
                break;
            }
            drop(drained);
        }
    }
}

/// Spawns `f` onto the running executor, returning a receiver for its result.
pub(crate) fn det_spawn<F>(f: F) -> tokio::sync::oneshot::Receiver<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let h = current().expect("rt::spawn called outside the simulation executor");
    let (tx, rx) = tokio::sync::oneshot::channel();
    let fut = async move {
        let v = f.await;
        let _ = tx.send(v);
    };
    h.spawn_raw(Box::pin(fut));
    rx
}

/// A future that resolves once virtual time reaches its deadline.
pub(crate) struct DetSleep {
    deadline: u64,
    /// The waker of the registered timer.
    armed: Option<Waker>,
}

pub(crate) fn det_sleep(d: Duration) -> DetSleep {
    let now = current()
        .expect("rt::sleep called outside the simulation executor")
        .now();
    DetSleep {
        deadline: now.saturating_add(d.as_nanos() as u64),
        armed: None,
    }
}

impl Future for DetSleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let h = current().expect("DetSleep polled outside the simulation executor");
        if h.now() >= self.deadline {
            return Poll::Ready(());
        }
        // A sleep that moved to another task must wake that task.
        if !self
            .armed
            .as_ref()
            .is_some_and(|waker| waker.will_wake(cx.waker()))
        {
            h.register_timer(self.deadline, cx.waker().clone());
            self.armed = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Current virtual time in nanoseconds since the run started. Panics if no
/// executor is running.
pub(crate) fn now_nanos() -> u64 {
    current()
        .expect("rt clock read outside the simulation executor")
        .now()
}

/// Returns the virtual time of the running executor, if any.
pub(crate) fn try_now_nanos() -> Option<u64> {
    current().map(|h| h.now())
}

/// Fills `buf` with deterministic simulated entropy from the run's seeded RNG.
/// Panics if no executor is running.
pub(crate) fn fill_random(buf: &mut [u8]) {
    let h = current().expect("simulation entropy requested outside the deterministic executor");
    h.inner.borrow_mut().entropy.fill(buf);
}

/// A future that yields once, then completes. Equivalent to
/// `tokio::task::yield_now` for the deterministic executor.
#[derive(Default)]
pub(crate) struct DetYield {
    yielded: bool,
}

impl Future for DetYield {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Runs `root` to completion with an empty schedule tape and entropy seed zero.
pub fn block_on<F, T>(root: F) -> T
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    block_on_with(TapeScheduler::new(Vec::new()), 0, root)
}

/// Runs `root` to completion on a fresh deterministic executor driven by
/// `scheduler`, returning its output. Background tasks still pending when `root`
/// completes are dropped (matching `tokio`'s `block_on`).
///
/// Panics deterministically if the system deadlocks: no task is runnable and no
/// timer is pending while `root` has not completed.
///
/// Panics deterministically if the run exceeds the `DEFAULT_STEP_BUDGET` scheduler
/// steps, treating non-termination (livelock / infinite retry) as a failure
/// instead of hanging forever.
///
/// `entropy_seed` seeds the simulated entropy source read through
/// [`crate::entropy::fill_bytes`].
pub fn block_on_with<S, F, T>(scheduler: S, entropy_seed: u64, root: F) -> T
where
    S: Scheduler + 'static,
    F: Future<Output = T> + 'static,
    T: 'static,
{
    block_on_with_budget(scheduler, entropy_seed, DEFAULT_STEP_BUDGET, root)
}

/// As [`block_on_with`], but with an explicit per-run step `budget`. Private so
/// the public entry point always uses [`DEFAULT_STEP_BUDGET`]; a small budget
/// lets the tests exercise the non-termination guard without spinning millions
/// of steps.
fn block_on_with_budget<S, F, T>(mut scheduler: S, entropy_seed: u64, budget: u64, root: F) -> T
where
    S: Scheduler + 'static,
    F: Future<Output = T> + 'static,
    T: 'static,
{
    // Seed tokio's `select!` branch-poll RNG from `entropy_seed` so that even a
    // non-`biased` `select!` (ours or one inside a dependency) replays
    // identically across runs instead of drawing from tokio's OS-seeded
    // thread-local RNG. tokio swaps in the runtime's `RngSeed` only when it
    // *enters* the runtime, and on current-thread that enter happens inside
    // `block_on` (the public `Runtime::enter()` does not touch the select RNG).
    // So we drive our own synchronous `run_loop` from within `block_on`: the
    // seed is live for every task poll, and `tokio::select!` reads it on each
    // poll, making the branch order a pure function of the seed. A fresh runtime
    // per call is required - entering advances the seed generator, so reusing one
    // would hand successive runs different seeds and reintroduce divergence.
    // Requires `--cfg tokio_unstable` (paired with `--cfg sim`).
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &entropy_seed.to_le_bytes(),
        ))
        .build()
        .expect("build sim-local tokio runtime for select-rng seeding");

    let wake = Arc::new(WakeQueue::default());
    let inner = Rc::new(RefCell::new(Inner {
        next_task: 0,
        next_timer: 0,
        now: 0,
        tasks: BTreeMap::new(),
        ready: BTreeSet::new(),
        timers: BinaryHeap::new(),
        pending_spawns: VecDeque::new(),
        entropy: Rng::new(entropy_seed),
    }));
    let handle = Handle {
        inner: inner.clone(),
        wake: wake.clone(),
    };

    let prev = CURRENT.with(|c| c.borrow_mut().replace(handle.clone()));
    let _guard = CurrentGuard(prev);
    // Declared after `_guard`, so it drops first, while `CURRENT` is installed.
    let _drain = TaskDrain(handle.clone());

    let out = Rc::new(RefCell::new(None));
    let o2 = out.clone();
    handle.spawn_raw(Box::pin(async move {
        let v = root.await;
        *o2.borrow_mut() = Some(v);
    }));
    drain_spawn_notifications(&handle, &mut scheduler);

    // Drive the synchronous executor loop inside `block_on` so the seeded select
    // RNG is installed for the duration. `unconstrained` disables tokio's
    // cooperative budget, which would otherwise force the `tokio::sync`
    // primitives our tasks use to yield after ~128 ops within our single
    // synthetic poll (we never re-enter `block_on`, so a yield would stall).
    tokio_rt.block_on(tokio::task::coop::unconstrained(std::future::poll_fn(
        |_cx| {
            run_loop(&handle, &out, &mut scheduler, budget);
            std::task::Poll::Ready(())
        },
    )));

    out.borrow_mut().take().expect("root task did not complete")
}

fn run_loop<T>(
    handle: &Handle,
    out: &Rc<RefCell<Option<T>>>,
    scheduler: &mut dyn Scheduler,
    budget: u64,
) {
    let mut steps: u64 = 0;
    loop {
        // Bound a single execution: a run that never terminates (livelock /
        // infinite retry) trips this deterministic step budget and panics rather
        // than hanging a sweep forever.
        steps += 1;
        if steps > budget {
            panic!(
                "simulation executor exceeded its step budget ({budget} scheduler \
                 steps): the run is not terminating (livelock or infinite retry loop)"
            );
        }

        // 1. Merge woken tasks into the (sorted) ready set.
        let woken = handle.wake.take();
        {
            let mut inner = handle.inner.borrow_mut();
            for tid in woken {
                if inner.tasks.contains_key(&tid) {
                    inner.ready.insert(tid);
                }
            }
        }

        drain_spawn_notifications(handle, scheduler);

        if out.borrow().is_some() {
            return;
        }

        // 2. If any task is ready, let the scheduler pick one and poll it.
        let ready = {
            let inner = handle.inner.borrow();
            if inner.ready.is_empty() {
                None
            } else {
                Some(inner.ready.iter().copied().collect::<Vec<_>>())
            }
        };
        let picked = ready.map(|ready| {
            let idx = scheduler.pick(&ready) % ready.len();
            drain_spawn_notifications(handle, scheduler);
            let tid = ready[idx];
            handle.inner.borrow_mut().ready.remove(&tid);
            tid
        });

        if let Some(tid) = picked {
            let taken = handle.inner.borrow_mut().tasks.remove(&tid);
            if let Some(mut task) = taken {
                let mut cx = Context::from_waker(&task.waker);
                // No executor borrow is held across the poll, so the task is free
                // to spawn, sleep, or read the clock re-entrantly.
                let poll = task.future.as_mut().poll(&mut cx);
                if poll.is_pending() {
                    handle.inner.borrow_mut().tasks.insert(tid, task);
                } else {
                    drop(task);
                }
                drain_spawn_notifications(handle, scheduler);
            }
            continue;
        }

        // 3. No task is runnable: advance virtual time to the next timer.
        let fired = {
            let mut inner = handle.inner.borrow_mut();
            match inner.timers.peek() {
                Some(Reverse(top)) => {
                    let deadline = top.deadline;
                    if deadline > inner.now {
                        inner.now = deadline;
                    }
                    let now = inner.now;
                    let mut fired = Vec::new();
                    while let Some(Reverse(t)) = inner.timers.peek() {
                        if t.deadline <= now {
                            fired.push(inner.timers.pop().unwrap().0.waker);
                        } else {
                            break;
                        }
                    }
                    Some(fired)
                }
                None => None,
            }
        };

        match fired {
            Some(wakers) => {
                for w in wakers {
                    w.wake();
                }
            }
            None => {
                if out.borrow().is_some() {
                    return;
                }
                panic!(
                    "simulation executor deadlock: no runnable task and no pending timer, \
                     but the root future has not completed"
                );
            }
        }
    }
}

#[cfg(test)]
mod sim_tests {
    use super::super::scheduler::TapeScheduler;
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn runs_a_simple_future() {
        let v = block_on_with(TapeScheduler::new(Vec::new()), 0, async { 1 + 2 });
        assert_eq!(v, 3);
    }

    #[test]
    #[should_panic(expected = "exceeded its step budget")]
    fn step_budget_bounds_a_runaway_execution() {
        // A run that takes far more steps than its budget allows must trip the
        // deterministic non-termination guard and panic, instead of spinning
        // forever and hanging a sweep. A tiny budget keeps
        // the test fast: the workload below would otherwise take ~10k steps.
        block_on_with_budget(TapeScheduler::new(Vec::new()), 0, 100, async {
            for _ in 0..10_000 {
                DetYield::default().await;
            }
        });
    }

    #[test]
    #[should_panic(expected = "the root task failed")]
    fn a_panicking_root_drops_tasks_that_spawn_from_drop() {
        // A background task that spawns from its `Drop`, as `Dedup::DriverGuard`
        // does, must still see the executor while a root panic unwinds. If it
        // did not, the spawn would panic in a destructor and abort the process,
        // and the original panic would be lost.
        struct SpawnOnDrop;
        impl Drop for SpawnOnDrop {
            fn drop(&mut self) {
                drop(det_spawn(async {}));
            }
        }
        block_on_with(TapeScheduler::new(Vec::new()), 0, async {
            let spawn = SpawnOnDrop;
            drop(det_spawn(async move {
                let _spawn = spawn;
                std::future::pending::<()>().await;
            }));
            panic!("the root task failed");
        });
    }

    #[test]
    fn sleep_advances_virtual_time_instantly() {
        // The sleep is for 10s of virtual time; the test returns immediately.
        let elapsed = block_on_with(TapeScheduler::new(Vec::new()), 0, async {
            let start = now_nanos();
            super::det_sleep(Duration::from_secs(10)).await;
            now_nanos() - start
        });
        assert_eq!(elapsed, Duration::from_secs(10).as_nanos() as u64);
    }

    // Regression: a sleep woke only the task that polled it first, so a future
    // that moved to another task during a sleep never continued. `Dedup` moves
    // the round of a dropped caller like this.
    #[test]
    fn a_sleep_that_moves_to_another_task_wakes_that_task() {
        let elapsed = block_on_with(TapeScheduler::new(Vec::new()), 0, async {
            let start = now_nanos();
            let mut sleep = Box::pin(super::det_sleep(Duration::from_secs(10)));
            assert!(futures::poll!(sleep.as_mut()).is_pending());
            det_spawn(sleep).await.unwrap();
            now_nanos() - start
        });
        assert_eq!(elapsed, Duration::from_secs(10).as_nanos() as u64);
    }

    #[test]
    fn seeded_select_order_is_deterministic_per_seed() {
        // Records the branch a non-biased `tokio::select!` picks for 32 decisions
        // where both branches are immediately ready, so the only thing choosing
        // is tokio's branch-poll RNG. `block_on_with` seeds that RNG from its
        // `entropy_seed` (by entering a `RngSeed`-built runtime), so the sequence
        // must be a pure function of the seed.
        fn draws(seed: u64) -> Vec<u32> {
            block_on_with(TapeScheduler::new(Vec::new()), seed, async {
                let mut out = Vec::new();
                for _ in 0..32 {
                    let w: u32 = tokio::select! {
                        _ = std::future::ready(()) => 0,
                        _ = std::future::ready(()) => 1,
                    };
                    out.push(w);
                }
                out
            })
        }
        // Same seed => identical decision sequence across independent runs.
        // Without seeding on runtime-enter, tokio's thread-local select RNG would
        // carry over between the two `block_on_with` calls and the sequences
        // would diverge (the bug this guards against).
        assert_eq!(draws(7), draws(7));
        assert_eq!(draws(123), draws(123));
        // The seed genuinely drives the order (so it is seeded, not fixed): some
        // sequence differs, proving the choice is not constant.
        assert!(
            draws(7) != draws(8) || draws(1) != draws(2),
            "select order did not vary with the seed; tokio's branch RNG may not \
             be seeded by our runtime"
        );
    }

    #[test]
    fn spawn_and_join_over_tokio_sync() {
        let sum = block_on_with(TapeScheduler::new(Vec::new()), 0, async {
            let (tx, rx) = tokio::sync::oneshot::channel::<u32>();
            let h = det_spawn(async move {
                let _ = tx.send(41);
                1u32
            });
            let got = rx.await.unwrap();
            let joined = h.await.unwrap();
            got + joined
        });
        assert_eq!(sum, 42);
    }

    #[test]
    fn notify_wakes_across_tasks() {
        let order = block_on_with(TapeScheduler::new(Vec::new()), 0, async {
            let n = Arc::new(tokio::sync::Notify::new());
            let seen = Arc::new(AtomicUsize::new(0));
            let n2 = n.clone();
            let s2 = seen.clone();
            let h = det_spawn(async move {
                n2.notified().await;
                s2.fetch_add(1, Ordering::SeqCst);
            });
            // Let the spawned task register its waiter, then notify.
            DetYield::default().await;
            n.notify_one();
            h.await.unwrap();
            seen.load(Ordering::SeqCst)
        });
        assert_eq!(order, 1);
    }

    #[test]
    fn executor_presents_ready_tasks_in_sorted_order() {
        struct ReadyRecorder {
            seen: Arc<Mutex<Vec<Vec<TaskId>>>>,
        }
        impl Scheduler for ReadyRecorder {
            fn pick(&mut self, ready: &[TaskId]) -> usize {
                self.seen.lock().unwrap().push(ready.to_vec());
                0
            }
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        block_on_with(ReadyRecorder { seen: seen.clone() }, 0, async {
            let mut handles = Vec::new();
            for _ in 0..3 {
                handles.push(det_spawn(async {
                    DetYield::default().await;
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
        });

        let seen = seen.lock().unwrap();
        assert!(
            seen.iter().any(|ready| ready.len() > 1),
            "test never presented multiple ready tasks to the scheduler: {seen:?}"
        );
        for ready in seen.iter() {
            assert!(
                ready.windows(2).all(|pair| pair[0] < pair[1]),
                "ready set was not sorted: {ready:?}"
            );
        }
    }
}
