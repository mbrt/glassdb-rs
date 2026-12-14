use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::sync::oneshot;

const TASKS_PER_LANE: usize = 2_048;

struct DropSignal(Option<oneshot::Sender<()>>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

async fn wait_for_live_task_counts(background: &Background, expected: (usize, usize)) {
    for _ in 0..100 {
        if background.live_task_counts() == expected {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(background.live_task_counts(), expected);
}

#[tokio::test]
async fn spawned_task_runs() {
    let b = Background::new();
    let ran = Arc::new(AtomicBool::new(false));
    let r = ran.clone();
    b.spawn(async move {
        r.store(true, Ordering::SeqCst);
    });
    // Give the task a chance to run before drop.
    for _ in 0..10 {
        if ran.load(Ordering::SeqCst) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(ran.load(Ordering::SeqCst));
}

// No public signal shows that a finished task leaves the registry, so this
// test reads the lane sizes. Without pruning, a long-lived `Background`
// grows with every task it ever ran.
#[tokio::test]
async fn completed_tasks_are_pruned_from_both_lanes() {
    let b = Background::new();

    for _ in 0..TASKS_PER_LANE {
        b.spawn(async {});
        wait_for_live_task_counts(&b, (0, 0)).await;

        b.spawn_waited(|_| async {});
        wait_for_live_task_counts(&b, (0, 0)).await;
    }
}

#[tokio::test]
async fn shutdown_waits_for_waited_tasks() {
    let b = Background::new();
    let ran = Arc::new(AtomicBool::new(false));
    let r = ran.clone();
    b.spawn_waited(|_| async move {
        tokio::task::yield_now().await;
        r.store(true, Ordering::SeqCst);
    });

    b.shutdown().await;

    assert!(ran.load(Ordering::SeqCst));
}

// A waited loop learns from its stop signal that shutdown started. The
// iteration that runs ends first, and shutdown waits for it.
#[tokio::test]
async fn shutdown_raises_the_stop_signal_and_waits_for_the_loop() {
    let b = Arc::new(Background::new());
    let (entered, started) = oneshot::channel();
    let (saw, seen) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let finished = Arc::new(AtomicBool::new(false));
    let f = finished.clone();
    b.spawn_waited(|stop| async move {
        assert!(!stop.is_raised());
        let _ = entered.send(());
        stop.raised().await;
        let _ = saw.send(());
        let _ = released.await;
        f.store(true, Ordering::SeqCst);
    })
    .expect("admitted before shutdown");
    started.await.unwrap();

    let shutdown = tokio::spawn({
        let b = b.clone();
        async move { b.shutdown().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), seen)
        .await
        .expect("shutdown raises the stop signal")
        .unwrap();
    assert!(!shutdown.is_finished());

    release.send(()).unwrap();
    shutdown.await.unwrap();
    assert!(finished.load(Ordering::SeqCst));
}

#[tokio::test]
async fn a_waited_task_reports_its_end() {
    let b = Background::new();
    let ran = Arc::new(AtomicBool::new(false));
    let r = ran.clone();
    let completion = b
        .spawn_waited(|_| async move {
            tokio::task::yield_now().await;
            r.store(true, Ordering::SeqCst);
        })
        .expect("admitted before shutdown");

    completion.wait().await;

    assert!(ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn a_waited_task_is_not_admitted_after_shutdown() {
    let b = Background::new();
    b.shutdown().await;

    assert!(b.spawn_waited(|_| async {}).is_none());
}

#[tokio::test]
async fn shutdown_aborts_best_effort_tasks() {
    struct DropProbe(Arc<AtomicBool>);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let b = Background::new();
    let done = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let d = done.clone();
    let probe = DropProbe(dropped.clone());
    b.spawn(async move {
        let _probe = probe;
        std::future::pending::<()>().await;
        d.store(true, Ordering::SeqCst);
    });

    b.shutdown().await;

    assert!(!done.load(Ordering::SeqCst));
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn shutdown_rejects_new_tasks() {
    struct DropProbe(Arc<AtomicBool>);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let b = Background::new();
    b.shutdown().await;
    let dropped = Arc::new(AtomicBool::new(false));
    let probe = DropProbe(dropped.clone());
    b.spawn(async move {
        let _probe = probe;
        std::future::pending::<()>().await;
    });

    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn shutdown_handles_completion_before_during_and_after_start() {
    let b = Arc::new(Background::new());

    b.spawn_waited(|_| async {})
        .expect("admitted before shutdown")
        .wait()
        .await;

    let (best_effort_entered, best_effort_started) = oneshot::channel();
    let (best_effort_dropped, best_effort_cancelled) = oneshot::channel();
    b.spawn(async move {
        let _drop_signal = DropSignal(Some(best_effort_dropped));
        let _ = best_effort_entered.send(());
        std::future::pending::<()>().await;
    });
    best_effort_started.await.unwrap();

    let (waited_entered, waited_started) = oneshot::channel();
    let (release_waited, waited_release) = oneshot::channel();
    let (waited_finished, waited_done) = oneshot::channel();
    b.spawn_waited(|_| async move {
        let _ = waited_entered.send(());
        let _ = waited_release.await;
        let _ = waited_finished.send(());
    });
    waited_started.await.unwrap();

    let shutdown = tokio::spawn({
        let b = b.clone();
        async move { b.shutdown().await }
    });

    best_effort_cancelled.await.unwrap();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!shutdown.is_finished());

    release_waited.send(()).unwrap();
    waited_done.await.unwrap();
    shutdown.await.unwrap();
}

#[tokio::test]
async fn cancelled_shutdown_can_be_resumed() {
    let b = Arc::new(Background::new());
    let (best_effort_entered, best_effort_started) = oneshot::channel();
    let (best_effort_dropped, best_effort_cancelled) = oneshot::channel();
    b.spawn(async move {
        let _drop_signal = DropSignal(Some(best_effort_dropped));
        let _ = best_effort_entered.send(());
        std::future::pending::<()>().await;
    });
    best_effort_started.await.unwrap();

    let (waited_entered, waited_started) = oneshot::channel();
    let (release_waited, waited_release) = oneshot::channel();
    b.spawn_waited(|_| async move {
        let _ = waited_entered.send(());
        let _ = waited_release.await;
    });
    waited_started.await.unwrap();

    let first = tokio::spawn({
        let b = b.clone();
        async move { b.shutdown().await }
    });
    best_effort_cancelled.await.unwrap();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!first.is_finished());
    first.abort();
    let _ = first.await;

    let resumed = tokio::spawn({
        let b = b.clone();
        async move { b.shutdown().await }
    });
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!resumed.is_finished());
    release_waited.send(()).unwrap();
    resumed.await.unwrap();
}

#[tokio::test]
async fn drop_aborts_tasks() {
    let b = Background::new();
    let done = Arc::new(AtomicUsize::new(0));
    let d = done.clone();
    b.spawn(async move {
        // Long sleep, never expected to complete.
        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        d.fetch_add(1, Ordering::SeqCst);
    });
    let d = done.clone();
    b.spawn_waited(|_| async move {
        // Long sleep, never expected to complete.
        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        d.fetch_add(1, Ordering::SeqCst);
    });
    tokio::task::yield_now().await;
    drop(b);
    // Yield enough times for the aborted task to be dropped before it
    // could increment the counter.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(done.load(Ordering::SeqCst), 0);
}
