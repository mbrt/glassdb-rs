//! Failure-injection execution for the deterministic simulation harness.
//!
//! The harness chooses modes, streams, seeds, and spawn order. This module owns
//! the resulting faulty transports and executes crash, outage, join, and heal
//! actions. Instance cancellation hands control to `ClientRunner`, which owns the
//! corresponding restart lifecycle.

use std::sync::Arc;
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_backend::middleware::{BackendLogger, FaultBackend, FaultOptions};
use glassdb_concurr::{Tape, rt};
use tokio_util::sync::CancellationToken;

use super::client::ClientProgress;

/// Owns the fault-injecting transports and ordered instance backend views.
pub(super) struct FaultTransports {
    injected: Vec<Arc<FaultBackend>>,
    instance_backends: Vec<Arc<dyn Backend>>,
}

impl FaultTransports {
    /// Builds active transports from harness-selected options and tape/seed
    /// pairs.
    pub(super) fn new(
        backbone: &Arc<dyn Backend>,
        options: FaultOptions,
        schedules: Vec<(Vec<u8>, u64)>,
    ) -> Self {
        let mut injected = Vec::with_capacity(schedules.len());
        let mut instance_backends = Vec::with_capacity(schedules.len());
        let log_ops = tracing::enabled!(target: "glassdb::backend", tracing::Level::DEBUG);
        for (instance, (tape, seed)) in schedules.into_iter().enumerate() {
            let transport = FaultBackend::with_tape(backbone.clone(), tape, seed, options);
            transport.set_active(true);
            injected.push(transport.clone());
            let backend: Arc<dyn Backend> = if log_ops {
                // The operations as the instance sees them, with the faults.
                Arc::new(BackendLogger::new(transport, format!("i{instance}")))
            } else {
                transport
            };
            instance_backends.push(backend);
        }
        Self {
            injected,
            instance_backends,
        }
    }

    /// Transfers instance views while retaining injectors for outage and healing.
    pub(super) fn take_instance_backends(&mut self) -> Vec<Arc<dyn Backend>> {
        std::mem::take(&mut self.instance_backends)
    }

    /// Disables every injector and waits for late requests before final
    /// verification, so no mutation lands after the final state is read.
    pub(super) async fn final_heal(&self) {
        for transport in &self.injected {
            transport.set_active(false);
        }
        for transport in &self.injected {
            transport.settle().await;
        }
    }
}

/// Owns crash and outage task results for one harness run.
pub(super) struct NemesisRunner {
    crash: Option<rt::JoinHandle<()>>,
    outage: Option<rt::JoinHandle<()>>,
}

impl NemesisRunner {
    /// Creates a runner with no selected nemeses.
    pub(super) fn new() -> Self {
        Self {
            crash: None,
            outage: None,
        }
    }

    /// Starts deterministic instance-crash injection.
    pub(super) fn spawn_crash(
        &mut self,
        signals: &[CancellationToken],
        progress: &Arc<ClientProgress>,
        intensity: u8,
        tape: Tape,
    ) {
        debug_assert!(self.crash.is_none());
        self.crash = Some(rt::spawn(crash_nemesis(
            signals.to_vec(),
            progress.clone(),
            intensity,
            tape,
        )));
    }

    /// Starts deterministic sustained-outage injection.
    pub(super) fn spawn_outage(
        &mut self,
        transports: &FaultTransports,
        progress: &Arc<ClientProgress>,
        intensity: u8,
        tape: Tape,
    ) {
        debug_assert!(self.outage.is_none());
        self.outage = Some(rt::spawn(outage_nemesis(
            transports.injected.clone(),
            progress.clone(),
            intensity,
            tape,
        )));
    }

    /// Joins selected nemeses in crash-then-outage order and propagates panics.
    pub(super) async fn join(self) {
        if let Some(handle) = self.crash {
            handle.await.expect("crash nemesis task failed");
        }
        if let Some(handle) = self.outage {
            handle.await.expect("outage nemesis task failed");
        }
    }
}

/// Cancels selected instances when selected client operations start, so that
/// a crash can land in any part of a run. Each instance owner restarts once
/// without replaying an in-doubt operation, so a crash selects among the
/// instances that still run and did not crash yet.
async fn crash_nemesis(
    signals: Vec<CancellationToken>,
    progress: Arc<ClientProgress>,
    intensity: u8,
    mut tape: Tape,
) {
    let crashes = (intensity as usize % 3).min(signals.len());
    let mut points: Vec<_> = (0..crashes)
        .map(|_| operation_point(&progress, &mut tape))
        .collect();
    points.sort_unstable();
    for point in points {
        if !progress.wait_for(point).await {
            return;
        }
        let candidates: Vec<_> = progress
            .running_instances()
            .into_iter()
            .filter(|instance| !signals[*instance].is_cancelled())
            .collect();
        if let Some(instance) = select(&candidates, &mut tape) {
            signals[instance].cancel();
        }
    }
}

/// Selects one of `candidates`, or `None` when there are none.
fn select(candidates: &[usize], tape: &mut Tape) -> Option<usize> {
    (!candidates.is_empty()).then(|| candidates[tape.below(candidates.len() as u64) as usize])
}

/// Selects the number of client operations that start before a nemesis acts:
/// at least one, so that the instance has begun its work.
fn operation_point(progress: &ClientProgress, tape: &mut Tape) -> usize {
    tape.below(progress.total().max(1) as u64) as usize + 1
}

/// Takes selected instance transports down for sustained windows and heals them.
async fn outage_nemesis(
    transports: Vec<Arc<FaultBackend>>,
    progress: Arc<ClientProgress>,
    intensity: u8,
    mut tape: Tape,
) {
    if transports.is_empty() {
        return;
    }
    let mut outages: Vec<_> = (0..outage_count(intensity))
        .map(|_| {
            let point = operation_point(&progress, &mut tape);
            // The span keeps retries failing long enough to reach lease recovery.
            let span = tape.below(80) + 20;
            (point, span)
        })
        .collect();
    outages.sort_unstable();
    for (point, span) in outages {
        if !progress.wait_for(point).await {
            return;
        }
        // An outage of an instance that finished would change nothing.
        let Some(instance) = select(&progress.running_instances(), &mut tape) else {
            continue;
        };
        transports[instance].down();
        rt::sleep(Duration::from_millis(span)).await;
        transports[instance].heal();
    }
}

fn outage_count(intensity: u8) -> usize {
    match intensity {
        0..=47 => 0,
        48..=127 => 1,
        _ => 2,
    }
}
