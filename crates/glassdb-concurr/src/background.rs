//! Background task management.
//!
//! [`Background`] owns protocol producers and clean-shutdown work. Graceful
//! shutdown closes admission, raises the [`StopSignal`], aborts and joins
//! best-effort producers, then drains work spawned with
//! [`Background::spawn_waited`]. Dropping `Background` aborts every spawned
//! task regardless of lane.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::rt;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct TrackedTask {
    cancel: CancellationToken,
    completion: Arc<TaskCompletion>,
}

impl TrackedTask {
    fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
            completion: Arc::new(TaskCompletion::new()),
        }
    }

    fn launch<F>(&self, future: F, guard: CompletionGuard)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let task_cancel = self.cancel.clone();
        drop(rt::spawn(async move {
            let _guard = guard;
            tokio::select! {
                biased;
                _ = task_cancel.cancelled() => {}
                _ = future => {}
            }
        }));
    }

    fn cancel(&self) {
        self.cancel.cancel();
    }

    async fn wait(&self) {
        self.completion.wait().await;
    }
}

/// Reports the end of one task spawned with [`Background::spawn_waited`].
pub struct TaskCompletion {
    done: AtomicBool,
    notify: Notify,
}

impl TaskCompletion {
    fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// Waits until the task ends.
    pub async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    fn finish(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }
}

type TaskId = u64;

#[derive(Clone, Copy)]
enum TaskLane {
    BestEffort,
    Waited,
}

struct CompletionGuard {
    completion: Arc<TaskCompletion>,
    registry: Weak<Mutex<Inner>>,
    lane: TaskLane,
    id: TaskId,
}

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            self.completion.finish();
            return;
        };

        let mut inner = registry.lock().unwrap();
        inner.remove(self.lane, self.id);
        // Publishing completion under the registry lock makes removal atomic
        // with a shutdown snapshot: shutdown either sees and waits for this task,
        // or observes it fully completed and absent.
        self.completion.finish();
    }
}

/// Tells clean-shutdown work that graceful shutdown started. A loop of
/// clean-shutdown work ends when the signal is raised, so that shutdown can
/// wait for it. Work that already started can run to its end.
#[derive(Clone)]
pub struct StopSignal(CancellationToken);

impl StopSignal {
    /// Returns whether graceful shutdown started.
    pub fn is_raised(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Waits until graceful shutdown starts.
    pub async fn raised(&self) {
        self.0.cancelled().await;
    }
}

/// Manages a set of background tasks. When the `Background` is dropped, every
/// tracked task is aborted; the abort fires at the task's next `.await`.
pub struct Background {
    inner: Arc<Mutex<Inner>>,
    stop: CancellationToken,
}

struct Inner {
    best_effort: BTreeMap<TaskId, TrackedTask>,
    waited: BTreeMap<TaskId, TrackedTask>,
    next_task_id: TaskId,
    shutting_down: bool,
    complete: bool,
}

impl Inner {
    fn register(&mut self, lane: TaskLane, task: TrackedTask) -> TaskId {
        let id = self.next_task_id;
        self.next_task_id = self
            .next_task_id
            .checked_add(1)
            .expect("background task ID exhausted");
        let previous = self.tasks_mut(lane).insert(id, task);
        debug_assert!(previous.is_none());
        id
    }

    fn remove(&mut self, lane: TaskLane, id: TaskId) {
        let removed = self.tasks_mut(lane).remove(&id);
        debug_assert!(removed.is_some());
    }

    fn tasks_mut(&mut self, lane: TaskLane) -> &mut BTreeMap<TaskId, TrackedTask> {
        match lane {
            TaskLane::BestEffort => &mut self.best_effort,
            TaskLane::Waited => &mut self.waited,
        }
    }
}

impl Background {
    /// Creates a new background task manager.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                best_effort: BTreeMap::new(),
                waited: BTreeMap::new(),
                next_task_id: 0,
                shutting_down: false,
                complete: false,
            })),
            stop: CancellationToken::new(),
        }
    }

    /// Spawns `f` as a best-effort background task. Graceful shutdown aborts
    /// and joins the task. Work submitted after shutdown starts is discarded.
    pub fn spawn<F>(&self, f: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let _ = self.spawn_tracked(TaskLane::BestEffort, f);
    }

    /// Spawns the future that `f` makes as clean-shutdown work. The task runs
    /// to completion and [`Background::shutdown`] waits for it. A task that
    /// loops must end when its [`StopSignal`] is raised, or shutdown does not
    /// end. Work submitted after shutdown starts is discarded, and then the
    /// result is none.
    pub fn spawn_waited<F, Fut>(&self, f: F) -> Option<Arc<TaskCompletion>>
    where
        F: FnOnce(StopSignal) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.spawn_tracked(TaskLane::Waited, f(StopSignal(self.stop.clone())))
    }

    /// Closes task admission, raises the [`StopSignal`], aborts and joins
    /// best-effort tasks, and waits for all clean-shutdown work. Concurrent
    /// calls are idempotent, and a later call resumes the drain if an earlier
    /// shutdown future was cancelled.
    pub async fn shutdown(&self) {
        let (best_effort, waited) = {
            let mut inner = self.inner.lock().unwrap();
            inner.shutting_down = true;
            if inner.complete {
                return;
            }
            (
                inner.best_effort.values().cloned().collect::<Vec<_>>(),
                inner.waited.values().cloned().collect::<Vec<_>>(),
            )
        };
        self.stop.cancel();

        for task in &best_effort {
            task.cancel();
        }
        for task in best_effort {
            task.wait().await;
        }
        for task in waited {
            task.wait().await;
        }

        let mut inner = self.inner.lock().unwrap();
        debug_assert!(inner.best_effort.is_empty());
        debug_assert!(inner.waited.is_empty());
        inner.complete = true;
    }

    fn spawn_tracked<F>(&self, lane: TaskLane, f: F) -> Option<Arc<TaskCompletion>>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (id, task) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.shutting_down {
                return None;
            }
            let task = TrackedTask::new();
            let id = inner.register(lane, task.clone());
            (id, task)
        };
        let guard = CompletionGuard {
            completion: task.completion.clone(),
            registry: Arc::downgrade(&self.inner),
            lane,
            id,
        };
        let completion = task.completion.clone();
        task.launch(f, guard);
        Some(completion)
    }

    // Probe: no public signal shows a task entry that stays after its task
    // ends.
    #[cfg(test)]
    fn live_task_counts(&self) -> (usize, usize) {
        let inner = self.inner.lock().unwrap();
        (inner.best_effort.len(), inner.waited.len())
    }
}

impl Default for Background {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        let inner = self.inner.lock().unwrap();
        for task in inner.best_effort.values().chain(inner.waited.values()) {
            task.cancel();
        }
    }
}

#[cfg(test)]
mod tests;
