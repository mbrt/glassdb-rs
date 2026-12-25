//! Mergeable work deduplication.
//!
//! For a given key only one [`Worker`] batch runs at a time. Concurrent requests
//! that can merge join the in-flight batch; otherwise they are queued (FIFO) or,
//! if reorderable, parked so they can merge with later work. When a batch
//! completes, its result is delivered to every merged caller.
//!
//! # Driver model (inline fast path, spawn on handoff)
//!
//! A key is always driven by exactly one *driver*:
//!
//! - the **inline driver** - the first caller for an idle key runs the worker on
//!   its own task (the uncontended common case: no task spawn), or
//! - a **spawned owner task** ([`rt::spawn`]) created only when a handoff is
//!   actually required.
//!
//! The inline driver runs a single batch round, then either removes the key (no
//! more work) or hands the leftover queue off to a freshly spawned owner. A
//! caller dropping/cancelling its future can never strand the key: a queued
//! waiter only ever drops its receiver, and a dropped inline driver hands off to
//! a spawned owner via [`DriverGuard`]. If its running round still has a live
//! caller, the owner continues that same round. So the other callers of the
//! round never lose what it already did. Every handoff target is a fresh task
//! (which a caller cannot drop), so worker liveness is never coupled to a
//! caller-future's lifetime. This is the structural reason orphaned keys and
//! lost handoffs are impossible.

use std::collections::{HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

use crate::rt;
use crate::shard::Sharded;

/// A unit of work that may merge with another request for the same key.
pub trait MergeRequest: Clone + Send + Sync + 'static {
    /// Merges `other` into `self`, and reports whether the requests are
    /// compatible. When they are not, `self` does not change. A batch merges
    /// each member in turn, so the cost must not grow with the requests that
    /// `self` already holds.
    fn merge(&mut self, other: &Self) -> bool;
    /// Whether this request may be reordered relative to queued work.
    fn can_reorder(&self) -> bool;
}

/// Performs the actual work for a batch of deduplicated requests on a key.
///
/// `batch` exposes the current merged request ([`BatchHandle::merged`], which
/// absorbs newly-arrived compatible submissions) and a wakeup for fresh work
/// ([`BatchHandle::changed`]).
///
/// # Cancel-safety contract
///
/// `run` must be cancel-safe: the dedup machinery drops the future at its
/// current `.await` whenever it needs to abort the round (the deduplicator
/// closed, or no live caller remains for the batch). While a caller is live, the
/// round continues, but it can move to another task. Implementations must
/// therefore hold no invariants across `.await` points that require running
/// an `Err`-arm to clean up; if there is per-iteration state to settle, do it
/// synchronously before the next `.await`.
///
/// Dropping the future cannot abort a round that never reaches an `.await`, so
/// abortion is also reported in band: [`BatchHandle::merged`] returns `None`
/// once the round has no live caller left. A worker that performs externally
/// visible effects must consult it before each one, not only at its start.
#[async_trait]
pub trait Worker<R, E>: Send + Sync
where
    R: MergeRequest,
    E: Send + Sync + 'static,
{
    async fn run(&self, key: &str, batch: &BatchHandle<R, E>) -> Result<(), E>;
}

/// Error returned by [`Dedup::run`].
#[derive(Debug)]
pub enum DedupError<E> {
    /// The caller's context was cancelled (or its future dropped) before
    /// completion.
    Cancelled,
    /// The work failed; the error is shared across all merged callers.
    Work(Arc<E>),
}

impl<E: std::fmt::Display> std::fmt::Display for DedupError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DedupError::Cancelled => write!(f, "context canceled"),
            DedupError::Work(e) => write!(f, "{e}"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for DedupError<E> {}

/// A single submitted request awaiting a batch result.
struct Member<R, E> {
    request: R,
    done: oneshot::Sender<Result<(), Arc<E>>>,
}

impl<R, E> Member<R, E> {
    /// A member is live while its caller is still interested. With cancellation
    /// modelled as future-drop, that's identical to "the result receiver has
    /// not been dropped": dropping the `run` future drops the `oneshot`
    /// receiver, which `is_closed` observes.
    fn live(&self) -> bool {
        !self.done.is_closed()
    }
}

/// Queue and compatible-batch policy for one key.
struct KeyQueue<R, E> {
    /// Members currently being served by the running worker round.
    batch: Vec<Member<R, E>>,
    /// Reorderable submissions waiting to merge with a future batch.
    reorderable: VecDeque<Member<R, E>>,
    /// FIFO submissions waiting their turn.
    fifo: VecDeque<Member<R, E>>,
    /// The merged request for the current batch, recomputed by every refresh
    /// from the still-owned batch.
    merged: Option<R>,
}

impl<R, E> KeyQueue<R, E>
where
    R: MergeRequest,
{
    /// Creates a queue seeded with the inline driver's own submission.
    fn new(seed: Member<R, E>) -> Self {
        let merged = seed.request.clone();
        KeyQueue {
            batch: vec![seed],
            reorderable: VecDeque::new(),
            fifo: VecDeque::new(),
            merged: Some(merged),
        }
    }

    /// Queues a submission according to its ordering constraint.
    fn enqueue(&mut self, member: Member<R, E>, can_reorder: bool) {
        if can_reorder {
            self.reorderable.push_back(member);
        } else {
            self.fifo.push_back(member);
        }
    }

    /// Drops members whose callers are no longer interested without disturbing
    /// the order of the survivors.
    fn prune(&mut self, discarded: &mut Vec<Member<R, E>>) {
        discarded.extend(self.batch.extract_if(.., |member| !member.live()));
        Self::prune_queue(&mut self.reorderable, discarded);
        Self::prune_queue(&mut self.fifo, discarded);
    }

    fn prune_queue(queue: &mut VecDeque<Member<R, E>>, discarded: &mut Vec<Member<R, E>>) {
        let count = queue.len();
        for _ in 0..count {
            let member = queue
                .pop_front()
                .expect("dedup: queue changed while pruning");
            if member.live() {
                queue.push_back(member);
            } else {
                discarded.push(member);
            }
        }
    }

    /// Reports whether a future batch has queued work.
    fn has_incoming_live(&mut self, discarded: &mut Vec<Member<R, E>>) -> bool {
        self.prune(discarded);
        !self.reorderable.is_empty() || !self.fifo.is_empty()
    }

    /// Refreshes the active batch with compatible queued work. An empty active
    /// batch stays empty so its in-flight operation can be cancelled before a
    /// queued seed starts a fresh round.
    fn refresh_batch(&mut self, discarded: &mut Vec<Member<R, E>>) -> bool {
        self.prune(discarded);
        self.merge_compatible()
    }

    /// Forms the batch for a worker round, preferring the FIFO front as its seed.
    fn form_batch(&mut self, discarded: &mut Vec<Member<R, E>>) -> bool {
        self.prune(discarded);
        if self.batch.is_empty() {
            let seed = self
                .fifo
                .pop_front()
                .or_else(|| self.reorderable.pop_front());
            if let Some(seed) = seed {
                self.batch.push(seed);
            }
        }
        // Preserve the second liveness boundary before a round starts: a
        // promoted caller can disappear while the queue is being rebuilt.
        self.refresh_batch(discarded)
    }

    /// Recomputes the merged request and absorbs compatible queued work.
    fn merge_compatible(&mut self) -> bool {
        if self.batch.is_empty() {
            return false;
        }

        let mut merged = self.batch[0].request.clone();
        for member in &self.batch[1..] {
            let compatible = merged.merge(&member.request);
            assert!(compatible, "dedup: non-mergeable request inside a batch");
        }

        // Each reorderable candidate present on entry gets one chance. Failed
        // candidates retain their relative order for the next refresh.
        let reorderable = self.reorderable.len();
        for _ in 0..reorderable {
            let member = self
                .reorderable
                .pop_front()
                .expect("dedup: reorderable scan exceeded its bound");
            if merged.merge(&member.request) {
                self.batch.push(member);
            } else {
                self.reorderable.push_back(member);
            }
        }

        // An incompatible FIFO member is an ordering barrier: work behind it
        // cannot join this batch even if it would otherwise be compatible.
        while let Some(member) = self.fifo.front() {
            if !merged.merge(&member.request) {
                break;
            }
            self.batch.push(
                self.fifo
                    .pop_front()
                    .expect("dedup: observed FIFO front disappeared"),
            );
        }

        self.merged = Some(merged);
        true
    }

    /// Moves out the active batch so delivery can drain and return its
    /// allocation after releasing the shard lock.
    fn take_batch(&mut self) -> Vec<Member<R, E>> {
        std::mem::take(&mut self.batch)
    }

    /// Abandons an active batch after every member has stopped waiting.
    fn abandon_batch(&mut self, discarded: &mut Vec<Member<R, E>>) {
        discarded.append(&mut self.batch);
    }

    /// Returns live undelivered members to the queues for a successor driver.
    fn requeue_batch(&mut self, discarded: &mut Vec<Member<R, E>>) {
        let mut strict = VecDeque::new();
        for member in self.batch.drain(..) {
            if !member.live() {
                discarded.push(member);
                continue;
            }
            if member.request.can_reorder() {
                self.reorderable.push_back(member);
            } else {
                strict.push_back(member);
            }
        }
        strict.append(&mut self.fifo);
        self.fifo = strict;
    }

    fn merged(&self) -> Option<&R> {
        self.merged.as_ref()
    }

    fn batch_len(&self) -> usize {
        self.batch.len()
    }

    fn reorderable_len(&self) -> usize {
        self.reorderable.len()
    }

    fn fifo_len(&self) -> usize {
        self.fifo.len()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DriverId(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DriverKind {
    Inline,
    Owner,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Driver {
    id: DriverId,
    kind: DriverKind,
}

enum RoundPhase {
    Ready,
    Running(CancellationToken),
}

enum KeyPhase {
    Driven {
        driver: Driver,
        round: RoundPhase,
    },
    /// Reserves the key for `driver` while its result is delivered outside the
    /// shard lock. New submissions queue behind this phase.
    Completing {
        driver: Driver,
    },
    Handoff {
        reserved_owner: DriverId,
    },
}

#[derive(Debug, PartialEq, Eq)]
enum MachineAction {
    Keep,
    Remove,
    SpawnOwner(DriverId),
}

type BatchDelivery<R, E> = (Vec<Member<R, E>>, Result<(), Arc<E>>);

struct MachineEffects<R, E> {
    cancellation: Option<CancellationToken>,
    wake: Option<Arc<Notify>>,
    delivery: Option<BatchDelivery<R, E>>,
    discarded: Vec<Member<R, E>>,
    retired: Option<KeyMachine<R, E>>,
    discarded_outcome: Option<MachineRoundOutcome<E>>,
    retired_batch: Option<Vec<Member<R, E>>>,
}

impl<R, E> MachineEffects<R, E> {
    fn new() -> Self {
        Self {
            cancellation: None,
            wake: None,
            delivery: None,
            discarded: Vec::new(),
            retired: None,
            discarded_outcome: None,
            retired_batch: None,
        }
    }

    /// Applies observable effects in one fixed order after the shard lock has
    /// been released.
    fn apply(self) {
        drop(self.apply_recycling());
    }

    /// Applies effects and returns a drained batch allocation for the same
    /// completing driver to reuse in its successor round.
    fn apply_recycling(self) -> Option<Vec<Member<R, E>>> {
        let Self {
            cancellation,
            wake,
            delivery,
            discarded,
            retired,
            discarded_outcome,
            retired_batch,
        } = self;
        if let Some(cancellation) = cancellation {
            cancellation.cancel();
        }
        if let Some(wake) = wake {
            wake.notify_one();
        }
        let (recycled_batch, delivered_outcome) = match delivery {
            Some((mut batch, result)) => {
                for member in batch.drain(..) {
                    let _ = member.done.send(result.clone());
                }
                (Some(batch), Some(MachineRoundOutcome::Done(result)))
            }
            None => (None, None),
        };
        drop(discarded);
        drop(retired);
        drop(discarded_outcome);
        drop(delivered_outcome);
        drop(retired_batch);
        recycled_batch
    }

    fn delivery_len(&self) -> usize {
        self.delivery
            .as_ref()
            .map_or(0, |(batch, _result)| batch.len())
    }
}

struct MachineStep<R, E, T> {
    value: T,
    action: MachineAction,
    effects: MachineEffects<R, E>,
}

impl<R, E, T> MachineStep<R, E, T> {
    fn keep(value: T) -> Self {
        Self {
            value,
            action: MachineAction::Keep,
            effects: MachineEffects::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DriverFlow {
    Continue,
    Exit,
}

enum MachineRoundOutcome<E> {
    Done(Result<(), Arc<E>>),
    Liveness,
    Shutdown,
}

/// The explicit lifecycle machine for one keyed queue. `Idle` and `Closed` are
/// not stored phases: transitions to either remove the entry from the shard map
/// while that map is still locked.
struct KeyMachine<R, E> {
    queue: KeyQueue<R, E>,
    phase: KeyPhase,
    changed: Arc<Notify>,
}

impl<R, E> KeyMachine<R, E>
where
    R: MergeRequest,
{
    fn new(seed: Member<R, E>, inline: DriverId) -> Self {
        Self {
            queue: KeyQueue::new(seed),
            phase: KeyPhase::Driven {
                driver: Driver {
                    id: inline,
                    kind: DriverKind::Inline,
                },
                round: RoundPhase::Ready,
            },
            changed: Arc::new(Notify::new()),
        }
    }

    fn submit(
        &mut self,
        member: Member<R, E>,
        can_reorder: bool,
    ) -> MachineStep<R, E, Arc<Notify>> {
        self.queue.enqueue(member, can_reorder);
        let mut step = MachineStep::keep(self.changed.clone());
        step.effects.wake = Some(self.changed.clone());
        step
    }

    fn start_round(
        &mut self,
        driver_id: DriverId,
        closing: bool,
    ) -> MachineStep<R, E, Option<CancellationToken>> {
        let matches_ready = matches!(
            &self.phase,
            KeyPhase::Driven {
                driver,
                round: RoundPhase::Ready,
            } if driver.id == driver_id
        );
        if !matches_ready {
            return MachineStep::keep(None);
        }

        let mut step = MachineStep::keep(None);
        if closing || !self.queue.form_batch(&mut step.effects.discarded) {
            step.action = MachineAction::Remove;
            return step;
        }

        let signal = CancellationToken::new();
        if let KeyPhase::Driven { round, .. } = &mut self.phase {
            *round = RoundPhase::Running(signal.clone());
        }
        step.value = Some(signal);
        step
    }

    fn refresh(&mut self, driver_id: DriverId) -> MachineStep<R, E, Option<R>> {
        let signal = match &self.phase {
            KeyPhase::Driven {
                driver,
                round: RoundPhase::Running(signal),
            } if driver.id == driver_id => signal.clone(),
            _ => return MachineStep::keep(None),
        };

        let mut step = MachineStep::keep(None);
        if !self.queue.refresh_batch(&mut step.effects.discarded) {
            // No live caller remains. Report the abortion in band as well as
            // through the signal: dropping the worker future only takes effect
            // at its next `.await`, which a round can reach after it has
            // already acted on a request whose members are all gone.
            step.effects.cancellation = Some(signal);
        } else {
            step.value = self.queue.merged().cloned();
        }
        step
    }

    fn round_finished(
        &mut self,
        driver_id: DriverId,
        outcome: MachineRoundOutcome<E>,
    ) -> MachineStep<R, E, bool> {
        let driver = match &self.phase {
            KeyPhase::Driven {
                driver,
                round: RoundPhase::Running(_),
            } if driver.id == driver_id => *driver,
            _ => {
                let mut step = MachineStep::keep(false);
                step.effects.discarded_outcome = Some(outcome);
                return step;
            }
        };

        let mut step = MachineStep::keep(false);
        match outcome {
            MachineRoundOutcome::Done(result) => {
                step.effects.delivery = Some((self.queue.take_batch(), result));
            }
            MachineRoundOutcome::Liveness => {
                self.queue.abandon_batch(&mut step.effects.discarded);
            }
            MachineRoundOutcome::Shutdown => {
                step.action = MachineAction::Remove;
                return step;
            }
        }

        self.phase = KeyPhase::Completing { driver };
        step.value = true;
        step
    }

    fn finalize_completion(
        &mut self,
        driver_id: DriverId,
        recycled_batch: Option<Vec<Member<R, E>>>,
        successor: impl FnOnce() -> DriverId,
    ) -> MachineStep<R, E, DriverFlow> {
        let driver = match self.phase {
            KeyPhase::Completing { driver } if driver.id == driver_id => driver,
            _ => {
                let mut step = MachineStep::keep(DriverFlow::Exit);
                step.effects.retired_batch = recycled_batch;
                return step;
            }
        };

        let mut step = MachineStep::keep(DriverFlow::Exit);
        if let Some(batch) = recycled_batch {
            debug_assert!(batch.is_empty());
            debug_assert!(self.queue.batch.is_empty());
            self.queue.batch = batch;
        }
        let has_more = self.queue.has_incoming_live(&mut step.effects.discarded);
        match (driver.kind, has_more) {
            (DriverKind::Inline, true) => {
                let successor = successor();
                self.phase = KeyPhase::Handoff {
                    reserved_owner: successor,
                };
                step.action = MachineAction::SpawnOwner(successor);
            }
            (DriverKind::Owner, true) => {
                self.phase = KeyPhase::Driven {
                    driver,
                    round: RoundPhase::Ready,
                };
                step.value = DriverFlow::Continue;
            }
            (_, false) => step.action = MachineAction::Remove,
        }
        step
    }

    /// Keeps the running round of a dropped driver for an owner task with the
    /// same driver id, if a caller of the round is still live. Returns the
    /// notifier of the round, because its merged request lost a member.
    fn continue_round(&mut self, driver_id: DriverId, closing: bool) -> Option<Arc<Notify>> {
        match &mut self.phase {
            KeyPhase::Driven {
                driver,
                round: RoundPhase::Running(_),
            } if driver.id == driver_id
                && !closing
                && self.queue.batch.iter().any(Member::live) =>
            {
                driver.kind = DriverKind::Owner;
                Some(self.changed.clone())
            }
            _ => None,
        }
    }

    fn driver_dropped(
        &mut self,
        driver_id: DriverId,
        closing: bool,
        successor: impl FnOnce() -> DriverId,
    ) -> MachineStep<R, E, ()> {
        let round_signal = match &self.phase {
            KeyPhase::Driven { driver, round } if driver.id == driver_id => match round {
                RoundPhase::Ready => None,
                RoundPhase::Running(signal) => Some(signal.clone()),
            },
            KeyPhase::Completing { driver } if driver.id == driver_id => None,
            _ => return MachineStep::keep(()),
        };

        let mut step = MachineStep::keep(());
        if let Some(signal) = round_signal {
            step.effects.cancellation = Some(signal);
        }
        self.queue.requeue_batch(&mut step.effects.discarded);
        if closing {
            step.action = MachineAction::Remove;
        } else if self.queue.has_incoming_live(&mut step.effects.discarded) {
            let successor = successor();
            self.phase = KeyPhase::Handoff {
                reserved_owner: successor,
            };
            step.action = MachineAction::SpawnOwner(successor);
        } else {
            step.action = MachineAction::Remove;
        }
        step
    }

    fn owner_started(&mut self, owner: DriverId) -> MachineStep<R, E, bool> {
        if !matches!(
            self.phase,
            KeyPhase::Handoff { reserved_owner } if reserved_owner == owner
        ) {
            return MachineStep::keep(false);
        }
        self.phase = KeyPhase::Driven {
            driver: Driver {
                id: owner,
                kind: DriverKind::Owner,
            },
            round: RoundPhase::Ready,
        };
        MachineStep::keep(true)
    }

    fn waiter_dropped(&self) -> MachineStep<R, E, ()> {
        let mut step = MachineStep::keep(());
        step.effects.wake = Some(self.changed.clone());
        step
    }

    fn close(&mut self) -> MachineStep<R, E, ()> {
        let mut step = MachineStep::keep(());
        if let KeyPhase::Driven {
            round: RoundPhase::Running(signal),
            ..
        } = &self.phase
        {
            step.effects.cancellation = Some(signal.clone());
        }
        step.action = MachineAction::Remove;
        step
    }

    fn changed_for(&self, driver_id: DriverId) -> Option<Arc<Notify>> {
        matches!(
            &self.phase,
            KeyPhase::Driven {
                driver,
                round: RoundPhase::Running(_),
            } if driver.id == driver_id
        )
        .then(|| self.changed.clone())
    }

    fn has_active_op(&self) -> bool {
        matches!(
            self.phase,
            KeyPhase::Driven {
                round: RoundPhase::Running(_),
                ..
            }
        )
    }
}

/// One key-space partition guarded by a single lock.
struct Shard<R, E> {
    map: Mutex<HashMap<String, KeyMachine<R, E>>>,
    submissions: AtomicU64,
    rounds: AtomicU64,
}

impl<R, E> Shard<R, E> {
    fn new() -> Self {
        Shard {
            map: Mutex::new(HashMap::new()),
            submissions: AtomicU64::new(0),
            rounds: AtomicU64::new(0),
        }
    }
}

/// Handle passed to a [`Worker`] for the in-flight batch on a key.
pub struct BatchHandle<R, E> {
    shard: Arc<Shard<R, E>>,
    key: String,
    driver: DriverId,
}

impl<R, E> BatchHandle<R, E>
where
    R: MergeRequest,
{
    /// Returns the current merged request, absorbing any newly-arrived
    /// compatible submissions, or `None` once the round must stop: every caller
    /// for the batch has gone away, or the round is no longer this driver's, so
    /// nothing would consume its result. The round's [`CancellationToken`] also
    /// fires, but that only drops the worker future at its next `.await`, so a
    /// worker must stop on `None` before it acts again.
    pub fn merged(&self) -> Option<R> {
        let (merged, effects) = {
            let mut map = self.shard.map.lock().unwrap();
            match map.get_mut(&self.key) {
                Some(machine) => {
                    let step = machine.refresh(self.driver);
                    (step.value, step.effects)
                }
                None => (None, MachineEffects::new()),
            }
        };
        effects.apply();
        merged
    }

    /// Resolves when new work arrives for the key (or a waiter cancels). Intended
    /// for use inside a `select!` in worker implementations.
    pub async fn changed(&self) {
        let notify = {
            let map = self.shard.map.lock().unwrap();
            match map.get(&self.key) {
                Some(machine) => match machine.changed_for(self.driver) {
                    Some(changed) => changed,
                    None => return,
                },
                None => return,
            }
        };
        notify.notified().await;
    }
}

/// Diagnostic snapshot of one key's coordination state inside a [`Dedup`].
///
/// Returned by [`Dedup::snapshot`] for operators investigating hangs: a key
/// that stays in the snapshot with `has_active_op = true` and a non-zero queue
/// would indicate a stuck worker; a key with `has_active_op = false` and
/// non-zero `batch_count` would indicate the round delivered but post-round
/// cleanup did not run. Both are signatures of orphan-key hangs the dedup
/// driver model is designed to prevent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupKeySnapshot {
    pub key: String,
    /// Members currently being served by an in-flight worker round (or, after
    /// delivery and before round-end cleanup, transiently zero).
    pub batch_count: usize,
    /// Reorderable submissions queued for a future round.
    pub pending_count: usize,
    /// FIFO submissions queued for a future round.
    pub queue_count: usize,
    /// `true` if a worker round is in flight for this key.
    pub has_active_op: bool,
}

/// Cumulative work accepted and rounds started by a [`Dedup`].
///
/// The ratio of `submissions` to `rounds` describes how much compatible work
/// was coalesced. Cancelled submissions remain submissions: they consumed
/// coordination work even if their caller stopped waiting for the result.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DedupStats {
    pub submissions: u64,
    pub rounds: u64,
}

struct Inner<R, E, W> {
    worker: Arc<W>,
    shards: Sharded<Arc<Shard<R, E>>>,
    /// Fired by [`Dedup::close`]. The outer `select!` in
    /// [`Inner::drive_one_round`] watches this and drops the worker future
    /// at its next `.await` when shutdown lands.
    shutdown: CancellationToken,
    /// Number of live spawned owner tasks, so [`Dedup::close`] can await them.
    active_owners: AtomicUsize,
    /// Notified when the last spawned owner exits.
    owners_idle: Notify,
    next_driver: AtomicU64,
}

/// What happened to the worker future inside [`Inner::drive_one_round`]'s
/// `select!`.
enum WorkerOutcome<E> {
    /// Worker ran to completion; this is the result it produced.
    Done(Result<(), Arc<E>>),
    /// `BatchHandle::merged` cancelled the per-round abort signal because no
    /// live batch member remained; the worker future was dropped. The owner
    /// loop continues so a fresh batch (built from the incoming queues, if any)
    /// gets its own round.
    Liveness,
    /// [`Dedup::close`] fired global shutdown; the worker future was dropped
    /// and we abandon the key entirely.
    Shutdown,
}

/// A worker round that runs. It borrows nothing from its driver, so that an
/// owner task can continue it when its inline driver is dropped.
struct RunningRound<E> {
    work: Pin<Box<dyn Future<Output = Result<(), E>> + Send>>,
    /// Fires when no live caller remains for the batch.
    abandoned: CancellationToken,
}

struct OwnerPermit<R, E, W> {
    inner: Arc<Inner<R, E, W>>,
}

impl<R, E, W> OwnerPermit<R, E, W> {
    fn reserve(inner: Arc<Inner<R, E, W>>) -> Self {
        inner
            .active_owners
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |owners| {
                owners.checked_add(1)
            })
            .expect("dedup: active owner count overflowed");
        Self { inner }
    }
}

impl<R, E, W> Drop for OwnerPermit<R, E, W> {
    fn drop(&mut self) {
        let owners = self
            .inner
            .active_owners
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |owners| {
                owners.checked_sub(1)
            })
            .expect("dedup: released an unreserved owner");
        if owners == 1 {
            self.inner.owners_idle.notify_waiters();
        }
    }
}

struct OwnerSpawn<R, E, W> {
    inner: Arc<Inner<R, E, W>>,
    shard: Arc<Shard<R, E>>,
    key: String,
    driver: DriverId,
    /// The round to continue. Without one, the owner starts a new round.
    round: Option<RunningRound<E>>,
    permit: OwnerPermit<R, E, W>,
}

impl<R, E, W> OwnerSpawn<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    fn apply(self) {
        let Self {
            inner,
            shard,
            key,
            driver,
            round,
            permit,
        } = self;
        tracing::trace!(target: "glassdb::dedup", key = %key, ?driver, "spawn_owner");
        let owner = rt::spawn(async move {
            let _permit = permit;
            inner.run_owner(shard, key, driver, round).await;
        });
        drop(owner);
    }
}

struct DeferredEffects<R, E, W> {
    machine: MachineEffects<R, E>,
    spawn: Option<OwnerSpawn<R, E, W>>,
}

impl<R, E, W> DeferredEffects<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    fn apply(self) {
        drop(self.apply_recycling());
    }

    fn apply_recycling(self) -> Option<Vec<Member<R, E>>> {
        let recycled_batch = self.machine.apply_recycling();
        if let Some(spawn) = self.spawn {
            spawn.apply();
        }
        recycled_batch
    }
}

impl<R, E, W> Inner<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    fn next_driver(&self) -> DriverId {
        let id = self
            .next_driver
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .expect("dedup: exhausted driver identifiers");
        DriverId(id)
    }

    /// Commits removal or handoff while the shard is locked. A handoff reserves
    /// its owner count here; only the actual task spawn is deferred.
    fn commit_step<T>(
        self: &Arc<Self>,
        map: &mut HashMap<String, KeyMachine<R, E>>,
        shard: &Arc<Shard<R, E>>,
        key: &str,
        mut step: MachineStep<R, E, T>,
    ) -> (T, DeferredEffects<R, E, W>) {
        let spawn = match step.action {
            MachineAction::Keep => None,
            MachineAction::Remove => {
                debug_assert!(step.effects.retired.is_none());
                step.effects.retired = map.remove(key);
                None
            }
            MachineAction::SpawnOwner(driver) => Some(OwnerSpawn {
                inner: self.clone(),
                shard: shard.clone(),
                key: key.to_owned(),
                driver,
                round: None,
                permit: OwnerPermit::reserve(self.clone()),
            }),
        };
        (
            step.value,
            DeferredEffects {
                machine: step.effects,
                spawn,
            },
        )
    }

    /// Starts a worker round for the identified driver, or returns `None` when
    /// the key has no work for it.
    fn start_round(
        self: &Arc<Self>,
        shard: &Arc<Shard<R, E>>,
        key: &str,
        driver: DriverId,
    ) -> Option<RunningRound<E>> {
        let (started, effects) = {
            let mut map = shard.map.lock().unwrap();
            let machine = match map.get_mut(key) {
                Some(machine) => machine,
                None => {
                    tracing::trace!(target: "glassdb::dedup", key, "round_exit_no_state");
                    return None;
                }
            };
            let step = machine.start_round(driver, self.shutdown.is_cancelled());
            if step.value.is_some() {
                shard.rounds.fetch_add(1, Ordering::Relaxed);
                tracing::trace!(
                    target: "glassdb::dedup",
                    key,
                    ?driver,
                    batch_count = machine.queue.batch_len(),
                    pending_count = machine.queue.reorderable_len(),
                    queue_count = machine.queue.fifo_len(),
                    "round_start",
                );
            } else if matches!(step.action, MachineAction::Remove) {
                tracing::trace!(target: "glassdb::dedup", key, "key_removed");
            }
            self.commit_step(&mut map, shard, key, step)
        };
        effects.apply();
        let worker = self.worker.clone();
        let handle = BatchHandle {
            shard: shard.clone(),
            key: key.to_owned(),
            driver,
        };
        started.map(|abandoned| RunningRound {
            work: Box::pin(async move { worker.run(&handle.key, &handle).await }),
            abandoned,
        })
    }

    /// Runs one worker round for the driver of `guard`, or continues the round
    /// that `guard` holds. It applies every cancel, wake, delivery, drop, and
    /// spawn only after releasing the shard lock.
    async fn drive_one_round(self: &Arc<Self>, guard: &mut DriverGuard<R, E, W>) -> DriverFlow {
        if guard.round.is_none() {
            guard.round = self.start_round(&guard.shard, &guard.key, guard.driver);
        }
        let Some(abandoned) = guard.round.as_ref().map(|round| round.abandoned.clone()) else {
            return DriverFlow::Exit;
        };

        // Drop-the-future cancellation. The worker is a plain cancel-safe
        // async fn (see `Worker` trait contract). It never observes a
        // cancellation token in-band.
        let outcome = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => WorkerOutcome::Shutdown,
            _ = abandoned.cancelled() => WorkerOutcome::Liveness,
            res = guard.run_round() => WorkerOutcome::Done(res.map_err(Arc::new)),
        };
        // An aborted worker stops before the key can get another round.
        guard.round = None;
        let DriverGuard {
            shard, key, driver, ..
        } = &*guard;
        let driver = *driver;

        let (completing, effects, delivered) = {
            let mut map = shard.map.lock().unwrap();
            let Some(machine) = map.get_mut(key) else {
                return DriverFlow::Exit;
            };
            let machine_outcome = match outcome {
                WorkerOutcome::Done(result) => MachineRoundOutcome::Done(result),
                WorkerOutcome::Liveness => MachineRoundOutcome::Liveness,
                WorkerOutcome::Shutdown => MachineRoundOutcome::Shutdown,
            };
            let step = machine.round_finished(driver, machine_outcome);
            let delivered = step.effects.delivery_len();
            let (completing, effects) = self.commit_step(&mut map, shard, key, step);
            (completing, effects, delivered)
        };
        if delivered != 0 {
            tracing::trace!(target: "glassdb::dedup", key, ?driver, delivered, "round_delivered");
        }
        let recycled_batch = effects.apply_recycling();
        if !completing {
            return DriverFlow::Exit;
        }

        let (flow, effects) = {
            let mut map = shard.map.lock().unwrap();
            let Some(machine) = map.get_mut(key) else {
                return DriverFlow::Exit;
            };
            let step = machine.finalize_completion(driver, recycled_batch, || self.next_driver());
            self.commit_step(&mut map, shard, key, step)
        };
        effects.apply();
        flow
    }

    /// Owner task loop: continues `round` if there is one, serves rounds until
    /// the queue drains, then exits.
    async fn run_owner(
        self: &Arc<Self>,
        shard: Arc<Shard<R, E>>,
        key: String,
        driver: DriverId,
        round: Option<RunningRound<E>>,
    ) {
        // The owner of a running round already drives the key.
        if round.is_none() {
            let (started, effects) = {
                let mut map = shard.map.lock().unwrap();
                let Some(machine) = map.get_mut(&key) else {
                    return;
                };
                let step = machine.owner_started(driver);
                self.commit_step(&mut map, &shard, &key, step)
            };
            effects.apply();
            if !started {
                return;
            }
        }
        let mut guard = DriverGuard::new(self.clone(), shard, key, driver);
        guard.round = round;
        while let DriverFlow::Continue = self.drive_one_round(&mut guard).await {}
        guard.disarm();
    }

    /// Drives the inline fast path for the first caller of an idle key. Runs one
    /// round on the caller's own task and returns that caller's own result.
    ///
    /// If the surrounding `run` future is dropped mid-round, the
    /// [`DriverGuard`] (kept armed until success) runs on drop and hands the
    /// round and any live waiters off to a spawned owner, so cancellation is
    /// just future-drop.
    async fn drive_inline(
        self: &Arc<Self>,
        shard: &Arc<Shard<R, E>>,
        key: &str,
        driver: DriverId,
        rx: oneshot::Receiver<Result<(), Arc<E>>>,
    ) -> Result<(), DedupError<E>> {
        let mut guard = DriverGuard::new(self.clone(), shard.clone(), key.to_string(), driver);
        // Declared after the guard, so that it drops first: the guard must not
        // see a dropped caller as live.
        let mut rx = rx;
        let _ = self.drive_one_round(&mut guard).await;
        guard.disarm();
        match rx.try_recv() {
            Ok(res) => res.map_err(DedupError::Work),
            // Our own member was pruned (e.g. by shutdown) before delivery.
            Err(_) => Err(DedupError::Cancelled),
        }
    }

    fn driver_dropped(
        self: &Arc<Self>,
        shard: &Arc<Shard<R, E>>,
        key: &str,
        driver: DriverId,
        round: Option<RunningRound<E>>,
    ) {
        if let Some(round) = round {
            let continued = {
                let mut map = shard.map.lock().unwrap();
                map.get_mut(key)
                    .and_then(|machine| {
                        machine.continue_round(driver, self.shutdown.is_cancelled())
                    })
                    .map(|changed| (changed, OwnerPermit::reserve(self.clone())))
            };
            if let Some((changed, permit)) = continued {
                changed.notify_one();
                OwnerSpawn {
                    inner: self.clone(),
                    shard: shard.clone(),
                    key: key.to_owned(),
                    driver,
                    round: Some(round),
                    permit,
                }
                .apply();
                return;
            }
            // `round` drops here, before the key can get another round.
        }
        let effects = {
            let mut map = shard.map.lock().unwrap();
            let Some(machine) = map.get_mut(key) else {
                return;
            };
            let step =
                machine.driver_dropped(driver, self.shutdown.is_cancelled(), || self.next_driver());
            self.commit_step(&mut map, shard, key, step).1
        };
        effects.apply();
    }

    fn waiter_dropped(
        self: &Arc<Self>,
        shard: &Arc<Shard<R, E>>,
        key: &str,
        changed: &Arc<Notify>,
    ) {
        let effects = {
            let mut map = shard.map.lock().unwrap();
            let Some(machine) = map.get_mut(key) else {
                return;
            };
            if !Arc::ptr_eq(&machine.changed, changed) {
                return;
            }
            let step = machine.waiter_dropped();
            self.commit_step(&mut map, shard, key, step).1
        };
        effects.apply();
    }

    fn close_keys(self: &Arc<Self>) {
        self.shards.each(|shard| {
            let effects = {
                let mut map = shard.map.lock().unwrap();
                let keys = map.keys().cloned().collect::<Vec<_>>();
                let mut effects = Vec::with_capacity(keys.len());
                for key in keys {
                    let step = map
                        .get_mut(&key)
                        .expect("dedup: key disappeared during close")
                        .close();
                    effects.push(self.commit_step(&mut map, shard, &key, step).1);
                }
                effects
            };
            for effect in effects {
                effect.apply();
            }
        });
    }
}

/// RAII handoff for a dropped driver. On drop while still armed (the driver's
/// future was dropped or cancelled mid-round), it gives a round that still has a
/// live caller to a spawned owner, which continues it. A round without one is
/// dropped, and the guard either spawns an owner for the queued work or removes
/// the key. Because the successor is a spawned task, not a caller future, the
/// handoff cannot be lost. The driver id makes the drop a no-op if ownership has
/// already moved on.
///
/// The guard owns the running round, so that a drop of the driver does not drop
/// the round with it. A round whose worker panicked cannot continue, so its live
/// members start again in a new round.
struct DriverGuard<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    inner: Arc<Inner<R, E, W>>,
    shard: Arc<Shard<R, E>>,
    key: String,
    driver: DriverId,
    round: Option<RunningRound<E>>,
    armed: bool,
}

impl<R, E, W> DriverGuard<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    fn new(
        inner: Arc<Inner<R, E, W>>,
        shard: Arc<Shard<R, E>>,
        key: String,
        driver: DriverId,
    ) -> Self {
        Self {
            inner,
            shard,
            key,
            driver,
            round: None,
            armed: true,
        }
    }

    /// Runs the worker of the held round to its end. While it polls the worker,
    /// the guard does not hold the round, so a worker that panics is not
    /// polled again.
    async fn run_round(&mut self) -> Result<(), E> {
        poll_fn(|cx| {
            let mut round = self.round.take().expect("the driver holds a round");
            let polled = round.work.as_mut().poll(cx);
            if polled.is_pending() {
                self.round = Some(round);
            }
            polled
        })
        .await
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<R, E, W> Drop for DriverGuard<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let round = self.round.take();
        self.inner
            .driver_dropped(&self.shard, &self.key, self.driver, round);
    }
}

/// Disarms after the waiter receives its result. On drop while armed (the
/// `run` future was cancelled mid-wait), it pokes the per-key `changed`
/// notifier so the driver re-evaluates liveness and can abandon the batch if
/// no caller remains. Without it, the driver might sit indefinitely in
/// `BatchHandle::changed`.
struct WaiterDropGuard<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    inner: Arc<Inner<R, E, W>>,
    shard: Arc<Shard<R, E>>,
    key: String,
    changed: Arc<Notify>,
    armed: bool,
}

impl<R, E, W> Drop for WaiterDropGuard<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    fn drop(&mut self) {
        if self.armed {
            self.inner
                .waiter_dropped(&self.shard, &self.key, &self.changed);
        }
    }
}

/// Deduplicates and merges concurrent requests for the same key using `W`.
///
/// Requests are partitioned across independent shards by key hash to reduce lock
/// contention. The uncontended path (one caller per key) runs the worker inline
/// with no task spawn; spawned owner tasks appear only on genuine contention
/// (a handoff to non-mergeable queued work) or when an inline driver is dropped
/// with live waiters.
pub struct Dedup<R, E, W> {
    inner: Arc<Inner<R, E, W>>,
}

impl<R, E, W> Dedup<R, E, W>
where
    R: MergeRequest,
    E: Send + Sync + 'static,
    W: Worker<R, E> + 'static,
{
    /// Creates a new deduplicator backed by `worker`.
    pub fn new(worker: W) -> Self {
        Dedup {
            inner: Arc::new(Inner {
                worker: Arc::new(worker),
                shards: Sharded::new(|_| Arc::new(Shard::new())),
                shutdown: CancellationToken::new(),
                active_owners: AtomicUsize::new(0),
                owners_idle: Notify::new(),
                next_driver: AtomicU64::new(1),
            }),
        }
    }

    /// Submits a request for `key`, merging with any in-flight work if possible.
    ///
    /// Dropping or cancelling the returned future is safe: a queued waiter simply
    /// drops its receiver, and a dropped inline driver hands its work off to a
    /// spawned owner, so neither orphans the key nor strands other callers.
    pub async fn run(&self, key: &str, r: R) -> Result<(), DedupError<E>> {
        let shard = self.inner.shards.for_key(key.as_bytes()).clone();
        shard.submissions.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let can_reorder = r.can_reorder();
        let member = Member {
            request: r,
            done: tx,
        };

        let (driver, changed, effects) = {
            let mut map = shard.map.lock().unwrap();
            match map.get_mut(key) {
                Some(machine) => {
                    let step = machine.submit(member, can_reorder);
                    let (changed, effects) = self.inner.commit_step(&mut map, &shard, key, step);
                    (None, changed, effects)
                }
                None => {
                    let driver = self.inner.next_driver();
                    let machine = KeyMachine::new(member, driver);
                    let changed = machine.changed.clone();
                    map.insert(key.to_string(), machine);
                    (
                        Some(driver),
                        changed,
                        DeferredEffects {
                            machine: MachineEffects::new(),
                            spawn: None,
                        },
                    )
                }
            }
        };
        effects.apply();

        if let Some(driver) = driver {
            return self.inner.drive_inline(&shard, key, driver, rx).await;
        }

        // If a queued waiter is dropped mid-wait, its `oneshot::Receiver` goes
        // with it; the guard wakes the driver so it can prune the dead member
        // promptly (and abandon the batch if no live caller remains).
        let mut guard = WaiterDropGuard {
            inner: self.inner.clone(),
            shard,
            key: key.to_owned(),
            changed,
            armed: true,
        };
        let out = match rx.await {
            Ok(res) => res.map_err(DedupError::Work),
            Err(_) => Err(DedupError::Cancelled),
        };
        guard.armed = false;
        out
    }

    /// Aborts all in-flight worker rounds (by dropping their futures via the
    /// shutdown signal) and awaits any spawned owner tasks, so no owner leaks
    /// when the owning component shuts down.
    pub async fn close(&self) {
        self.inner.shutdown.cancel();
        self.inner.close_keys();
        loop {
            let owners_idle = self.inner.owners_idle.notified();
            if self.inner.active_owners.load(Ordering::SeqCst) == 0 {
                return;
            }
            owners_idle.await;
        }
    }

    /// Returns a per-key diagnostic snapshot of the deduplicator's coordination
    /// state. Pull-only and zero cost unless called: takes each shard's lock
    /// briefly, copies the keys and their (batch / pending / queue / op-token)
    /// counts, and returns. Output is sorted by key for stable display.
    pub fn snapshot(&self) -> Vec<DedupKeySnapshot> {
        let mut out = Vec::new();
        self.inner.shards.each(|shard| {
            let map = shard.map.lock().unwrap();
            for (key, machine) in map.iter() {
                out.push(DedupKeySnapshot {
                    key: key.clone(),
                    batch_count: machine.queue.batch_len(),
                    pending_count: machine.queue.reorderable_len(),
                    queue_count: machine.queue.fifo_len(),
                    has_active_op: machine.has_active_op(),
                });
            }
        });
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    /// Returns and resets cumulative submission and worker-round counts.
    pub fn stats_and_reset(&self) -> DedupStats {
        let mut out = DedupStats::default();
        self.inner.shards.each(|shard| {
            out.submissions += shard.submissions.swap(0, Ordering::Relaxed);
            out.rounds += shard.rounds.swap(0, Ordering::Relaxed);
        });
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    #[derive(Clone)]
    struct TestRequest {
        counter: i64,
        can_merge: bool,
        can_reorder: bool,
    }

    fn mergeable(c: i64) -> TestRequest {
        TestRequest {
            counter: c,
            can_merge: true,
            can_reorder: false,
        }
    }
    fn unmergeable(c: i64) -> TestRequest {
        TestRequest {
            counter: c,
            can_merge: false,
            can_reorder: false,
        }
    }
    fn reorderable(c: i64) -> TestRequest {
        TestRequest {
            counter: c,
            can_merge: true,
            can_reorder: true,
        }
    }

    impl MergeRequest for TestRequest {
        fn merge(&mut self, other: &Self) -> bool {
            if !self.can_merge || !other.can_merge {
                return false;
            }
            *self = mergeable(self.counter + other.counter);
            true
        }
        fn can_reorder(&self) -> bool {
            self.can_reorder
        }
    }

    type TestResult = oneshot::Receiver<Result<(), Arc<()>>>;

    fn test_member(request: TestRequest) -> (Member<TestRequest, ()>, TestResult) {
        let (done, result) = oneshot::channel();
        (Member { request, done }, result)
    }

    fn assert_completing(step: &MachineStep<TestRequest, (), bool>) {
        assert!(step.value);
        assert_eq!(step.action, MachineAction::Keep);
    }

    // `MachineEffects` only wake tasks, send results, and drop values, so
    // their deferral has no `Dedup`-level signal. If the shard applied them
    // under its lock, a `Dedup` caller would see only lock contention, or a
    // deadlock when a dropped request or error calls the `Dedup` again. Thus
    // this test drives `KeyMachine` directly.
    #[tokio::test]
    async fn machine_effects_are_deferred() {
        let (seed, mut result) = test_member(mergeable(1));
        let mut delivery = KeyMachine::new(seed, DriverId(1));
        let started = delivery.start_round(DriverId(1), false);
        started.effects.apply();
        let finished = delivery.round_finished(DriverId(1), MachineRoundOutcome::Done(Ok(())));
        assert_completing(&finished);
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        finished.effects.apply();
        assert!(matches!(result.try_recv(), Ok(Ok(()))));

        let (seed, result) = test_member(mergeable(1));
        let mut cancellation = KeyMachine::new(seed, DriverId(3));
        let started = cancellation.start_round(DriverId(3), false);
        let signal = started.value.unwrap();
        started.effects.apply();
        drop(result);
        let refreshed = cancellation.refresh(DriverId(3));
        assert!(!signal.is_cancelled());
        refreshed.effects.apply();
        assert!(signal.is_cancelled());

        let (seed, _result) = test_member(mergeable(1));
        let wake = KeyMachine::new(seed, DriverId(4));
        let mut notified = std::pin::pin!(wake.changed.notified());
        assert!(futures::poll!(notified.as_mut()).is_pending());
        let dropped = wake.waiter_dropped();
        assert!(futures::poll!(notified.as_mut()).is_pending());
        dropped.effects.apply();
        assert!(futures::poll!(notified.as_mut()).is_ready());

        let (seed, _result) = test_member(mergeable(1));
        let mut stale = KeyMachine::new(seed, DriverId(5));
        let error = Arc::new(());
        let finished =
            stale.round_finished(DriverId(99), MachineRoundOutcome::Done(Err(error.clone())));
        assert!(!finished.value);
        assert_eq!(finished.action, MachineAction::Keep);
        assert_eq!(Arc::strong_count(&error), 2);
        finished.effects.apply();
        assert_eq!(Arc::strong_count(&error), 1);

        let (seed, mut result) = test_member(mergeable(1));
        let mut running = KeyMachine::new(seed, DriverId(6));
        let started = running.start_round(DriverId(6), false);
        let signal = started.value.unwrap();
        started.effects.apply();
        let mut closed = running.close();
        assert_eq!(closed.action, MachineAction::Remove);
        closed.effects.retired = Some(running);
        assert!(!signal.is_cancelled());
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        closed.effects.apply();
        assert!(signal.is_cancelled());
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));

        let (seed, mut result) = test_member(mergeable(1));
        let mut completing = KeyMachine::new(seed, DriverId(7));
        completing.start_round(DriverId(7), false).effects.apply();
        let pending = completing.round_finished(DriverId(7), MachineRoundOutcome::Done(Ok(())));
        assert_completing(&pending);
        let (queued, mut queued_result) = test_member(unmergeable(2));
        let submitted = completing.submit(queued, false);
        assert_eq!(submitted.action, MachineAction::Keep);
        assert!(submitted.effects.wake.is_some());
        submitted.effects.apply();
        let mut closed = completing.close();
        assert_eq!(closed.action, MachineAction::Remove);
        closed.effects.retired = Some(completing);
        closed.effects.apply();
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            queued_result.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        pending.effects.apply();
        assert!(matches!(result.try_recv(), Ok(Ok(()))));
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
    }

    /// Records the merged counter of each batch it serves. Its first
    /// `gated_calls` invocations block on `release`, so tests can register
    /// waiters before the batch is read; later invocations run straight through
    /// (honoring cancellation).
    struct GatedWorker {
        release: Arc<tokio::sync::Semaphore>,
        gated_calls: i64,
        calls: StdMutex<i64>,
        done: Arc<StdMutex<Vec<i64>>>,
        fails: bool,
    }

    impl GatedWorker {
        fn new() -> Self {
            GatedWorker {
                release: Arc::new(tokio::sync::Semaphore::new(0)),
                gated_calls: 1,
                calls: StdMutex::new(0),
                done: Arc::new(StdMutex::new(Vec::new())),
                fails: false,
            }
        }

        fn failing() -> Self {
            Self {
                fails: true,
                ..Self::new()
            }
        }
    }

    #[async_trait]
    impl Worker<TestRequest, ()> for GatedWorker {
        async fn run(&self, _key: &str, batch: &BatchHandle<TestRequest, ()>) -> Result<(), ()> {
            let n = {
                let mut c = self.calls.lock().unwrap();
                *c += 1;
                *c
            };
            // The gated calls wait for `release`; subsequent ones flow
            // through. Cancellation is by future-drop: if the dedup
            // machinery aborts the round, this `acquire().await` is
            // dropped at its await point.
            if n <= self.gated_calls
                && let Ok(p) = self.release.acquire().await
            {
                p.forget();
            }
            // `None` means the round lost every caller while this worker was
            // gated: record nothing, since a stopped round must do no work.
            let Some(r) = batch.merged() else {
                return Ok(());
            };
            self.done.lock().unwrap().push(r.counter);
            if self.fails { Err(()) } else { Ok(()) }
        }
    }

    /// Worker that waits (via `changed`) until the merged counter reaches
    /// exactly `target`, exercising mid-flight merging without counting wakeups.
    struct AccumWorker {
        target: i64,
        res: Arc<StdMutex<Vec<i64>>>,
    }

    impl AccumWorker {
        fn new(target: i64) -> Self {
            Self {
                target,
                res: Arc::default(),
            }
        }
    }

    #[async_trait]
    impl Worker<TestRequest, ()> for AccumWorker {
        async fn run(&self, _key: &str, batch: &BatchHandle<TestRequest, ()>) -> Result<(), ()> {
            loop {
                let Some(r) = batch.merged() else {
                    return Ok(());
                };
                if r.counter == self.target {
                    self.res.lock().unwrap().push(r.counter);
                    return Ok(());
                }
                // No in-band cancel check: if the dedup machinery aborts the
                // round (no live members, or shutdown), this `.await` is
                // dropped.
                batch.changed().await;
            }
        }
    }

    /// Its first round absorbs merged work until the counter reaches `target`
    /// and then panics, so tests can lose a round with a live batch. Later
    /// rounds record their merged counter and complete.
    struct PanickingWorker {
        target: i64,
        calls: StdMutex<i64>,
        done: Arc<StdMutex<Vec<i64>>>,
    }

    #[async_trait]
    impl Worker<TestRequest, ()> for PanickingWorker {
        async fn run(&self, _key: &str, batch: &BatchHandle<TestRequest, ()>) -> Result<(), ()> {
            let first = {
                let mut c = self.calls.lock().unwrap();
                *c += 1;
                *c == 1
            };
            if first {
                while batch.merged().is_some_and(|r| r.counter < self.target) {
                    batch.changed().await;
                }
                panic!("the first round panics");
            }
            let Some(r) = batch.merged() else {
                return Ok(());
            };
            self.done.lock().unwrap().push(r.counter);
            Ok(())
        }
    }

    /// Records the task that runs each round.
    #[derive(Default)]
    struct TaskWorker {
        tasks: Arc<StdMutex<Vec<Option<tokio::task::Id>>>>,
    }

    #[async_trait]
    impl Worker<TestRequest, ()> for TaskWorker {
        async fn run(&self, _key: &str, batch: &BatchHandle<TestRequest, ()>) -> Result<(), ()> {
            let _ = batch.merged();
            self.tasks.lock().unwrap().push(tokio::task::try_id());
            Ok(())
        }
    }

    // Regression: a round that loses every caller must stop in band. Handing
    // the worker the batch's former request let a round that reaches no
    // `.await` keep acting on members that were already gone — in the leaf
    // coordinator, publishing a new CAS for an abandoned transaction.
    #[tokio::test]
    async fn a_round_that_lost_every_caller_stops_in_band() {
        let worker = GatedWorker {
            gated_calls: 2,
            ..GatedWorker::new()
        };
        let release = worker.release.clone();
        let done = worker.done.clone();
        let d = Dedup::new(worker);

        let mut a = Box::pin(d.run("key", unmergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", unmergeable(2)));
        assert!(futures::poll!(b.as_mut()).is_pending());
        release.add_permits(1);
        assert!(a.await.is_ok());

        // Drop B only when the owner's round for B waits for `release`. If B
        // went away before, the round would not start, and the worker would
        // not read a batch that lost its caller.
        tokio::time::timeout(Duration::from_secs(2), async {
            while !d.snapshot().first().is_some_and(|key| key.has_active_op) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the owner did not start a round for B");
        drop(b);
        release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !d.snapshot().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the round that lost its caller did not end");
        assert_eq!(*done.lock().unwrap(), vec![1]);
    }

    // Uncontended work runs inline: a lone caller per key never spawns an owner.
    #[tokio::test]
    async fn uncontended_runs_inline_without_spawn() {
        let worker = TaskWorker::default();
        let tasks = worker.tasks.clone();
        let d = Dedup::new(worker);
        let caller = tokio::spawn(async move {
            for i in 0..5 {
                assert!(d.run("key", mergeable(i)).await.is_ok());
            }
            tokio::task::id()
        })
        .await
        .unwrap();
        assert_eq!(*tasks.lock().unwrap(), vec![Some(caller); 5]);
    }

    /// Closing the deduplicator cancels all in-flight work; any subsequent
    /// inline call observes `Cancelled` because the shutdown token propagates
    /// to the worker round.
    #[tokio::test]
    async fn close_surfaces_cancelled() {
        let d = Dedup::new(TaskWorker::default());
        d.close().await;
        let err = d.run("key", mergeable(0)).await;
        assert!(matches!(err, Err(DedupError::Cancelled)), "got {err:?}");
    }

    #[tokio::test]
    async fn concurrent_close_wakes_every_waiter() {
        let d = Arc::new(Dedup::new(GatedWorker::new()));

        let mut driver = Box::pin(d.run("key", unmergeable(1)));
        assert!(futures::poll!(driver.as_mut()).is_pending());
        let mut queued = Box::pin(d.run("key", unmergeable(2)));
        assert!(futures::poll!(queued.as_mut()).is_pending());

        // Cancelling the inline driver hands the queued call to a spawned owner.
        drop(driver);

        // Register both close callers before the owner observes shutdown.
        let mut first = Box::pin(d.close());
        let mut second = Box::pin(d.close());
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());

        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(first, second);
        })
        .await
        .expect("one concurrent close caller remained asleep");
        assert!(matches!(queued.await, Err(DedupError::Cancelled)));
    }

    #[tokio::test]
    async fn merge_do() {
        let worker = AccumWorker::new(2);
        let res = worker.res.clone();
        let d = Arc::new(Dedup::new(worker));

        // A becomes the inline driver and waits for the merged total to reach 2.
        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        // B merges in.
        let mut b = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(b.as_mut()).is_pending());

        assert!(a.await.is_ok());
        assert!(b.await.is_ok());
        assert_eq!(*res.lock().unwrap(), vec![2]);
        assert_eq!(
            d.stats_and_reset(),
            DedupStats {
                submissions: 2,
                rounds: 1,
            }
        );
        assert_eq!(d.stats_and_reset(), DedupStats::default());
    }

    #[tokio::test]
    async fn sequential_do() {
        let worker = GatedWorker::new();
        let release = worker.release.clone();
        let done = worker.done.clone();
        let d = Arc::new(Dedup::new(worker));

        // A is the inline driver (gated); B queues behind it (non-mergeable).
        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", unmergeable(1)));
        assert!(futures::poll!(b.as_mut()).is_pending());

        // Release A: it serves its own batch, then hands B off to a spawned owner.
        release.add_permits(1);
        assert!(a.await.is_ok());
        assert!(b.await.is_ok());
        assert_eq!(*done.lock().unwrap(), vec![1, 1]);
    }

    // A non-mergeable leftover is handed off to a spawned owner.
    #[tokio::test]
    async fn handoff_spawns_owner() {
        let worker = GatedWorker::new();
        let release = worker.release.clone();
        let done = worker.done.clone();
        let d = Arc::new(Dedup::new(worker));

        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", unmergeable(2)));
        assert!(futures::poll!(b.as_mut()).is_pending());

        release.add_permits(1);
        assert!(a.await.is_ok());
        // B is drained by a spawned owner.
        assert!(b.await.is_ok());
        d.close().await;
        assert_eq!(*done.lock().unwrap(), vec![1, 2]);
    }

    // The inline driver hands queued work to an owner after a round that
    // succeeds or fails. The owner serves the queue in FIFO order and then
    // removes the key.
    #[tokio::test]
    async fn owner_drains_queued_work_in_fifo_order() {
        for worker in [GatedWorker::new(), GatedWorker::failing()] {
            let fails = worker.fails;
            let release = worker.release.clone();
            let done = worker.done.clone();
            let d = Dedup::new(worker);

            let mut calls: Vec<_> = (1..=3)
                .map(|c| Box::pin(d.run("key", unmergeable(c))))
                .collect();
            for call in &mut calls {
                assert!(futures::poll!(call.as_mut()).is_pending());
            }

            release.add_permits(1);
            for call in calls {
                let result = call.await;
                assert_eq!(
                    matches!(result, Err(DedupError::Work(_))),
                    fails,
                    "{result:?}"
                );
            }
            assert_eq!(*done.lock().unwrap(), vec![1, 2, 3]);
            assert!(d.snapshot().is_empty(), "{:?}", d.snapshot());
        }
    }

    // The round of a dropped driver continues for its other callers. A worker
    // that started again would not know what the first run already did.
    #[tokio::test]
    async fn a_dropped_driver_does_not_restart_the_round_of_a_live_caller() {
        let worker = AccumWorker::new(4);
        let res = worker.res.clone();
        let d = Dedup::new(worker);

        let mut driver = Box::pin(d.run("key", mergeable(2)));
        assert!(futures::poll!(driver.as_mut()).is_pending());
        let mut member = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(member.as_mut()).is_pending());
        assert!(futures::poll!(driver.as_mut()).is_pending());
        assert_eq!(d.snapshot()[0].batch_count, 2, "{:?}", d.snapshot());

        drop(driver);
        // The continued round still absorbs compatible work, without the
        // request of the dropped driver: 1 + 3.
        let joiner = d.run("key", mergeable(3));
        let (member, joiner) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(member, joiner)
        })
        .await
        .expect("a dropped driver stranded its round");
        assert!(member.is_ok() && joiner.is_ok(), "{member:?} {joiner:?}");
        assert_eq!(*res.lock().unwrap(), vec![4]);
        assert_eq!(d.stats_and_reset().rounds, 1, "the round did not restart");
        d.close().await;
    }

    // A worker that waits for a change sees that the batch lost the request of
    // the dropped driver.
    #[tokio::test]
    async fn a_dropped_driver_wakes_its_continued_round() {
        let worker = AccumWorker::new(1);
        let res = worker.res.clone();
        let d = Dedup::new(worker);

        let mut driver = Box::pin(d.run("key", mergeable(2)));
        assert!(futures::poll!(driver.as_mut()).is_pending());
        let mut member = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(member.as_mut()).is_pending());
        assert!(futures::poll!(driver.as_mut()).is_pending());

        drop(driver);
        let member = tokio::time::timeout(Duration::from_secs(2), member)
            .await
            .expect("the continued round did not see the drop");
        assert!(member.is_ok(), "{member:?}");
        assert_eq!(*res.lock().unwrap(), vec![1]);
        d.close().await;
    }

    /// Lets the worker of the inline driver panic while its running batch holds
    /// `absorbed` and `queued` waits behind it. Returns the merged counter of
    /// each round that the successor owner serves.
    async fn rounds_after_worker_panic(absorbed: TestRequest, queued: TestRequest) -> Vec<i64> {
        use futures::FutureExt;

        let worker = PanickingWorker {
            target: 1 + absorbed.counter,
            calls: StdMutex::new(0),
            done: Arc::default(),
        };
        let done = worker.done.clone();
        let d = Dedup::new(worker);

        let mut driver = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(driver.as_mut()).is_pending());
        let mut absorbed = Box::pin(d.run("key", absorbed));
        assert!(futures::poll!(absorbed.as_mut()).is_pending());
        let mut queued = Box::pin(d.run("key", queued));
        assert!(futures::poll!(queued.as_mut()).is_pending());

        let driver = std::panic::AssertUnwindSafe(driver).catch_unwind().await;
        assert!(driver.is_err(), "the worker did not panic");
        let (absorbed, queued) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(absorbed, queued)
        })
        .await
        .expect("a panicked worker stranded its batch");
        assert!(absorbed.is_ok(), "{absorbed:?}");
        assert!(queued.is_ok(), "{queued:?}");
        done.lock().unwrap().clone()
    }

    // A live FIFO member of a panicked round keeps its place ahead of the work
    // that queued behind the batch.
    #[tokio::test]
    async fn a_worker_panic_requeues_fifo_batch_members_first() {
        let rounds = rounds_after_worker_panic(mergeable(1), unmergeable(5)).await;
        assert_eq!(rounds, vec![1, 5]);
    }

    // A reorderable member of a panicked round does not hold back the FIFO work
    // that queued behind the batch.
    #[tokio::test]
    async fn a_worker_panic_requeues_reorderable_batch_members_as_reorderable() {
        let rounds = rounds_after_worker_panic(reorderable(2), unmergeable(5)).await;
        assert_eq!(rounds, vec![5, 2]);
    }

    #[tokio::test]
    async fn reorder_merge() {
        let worker = GatedWorker::new();
        let release = worker.release.clone();
        let done = worker.done.clone();
        let d = Arc::new(Dedup::new(worker));

        // Seed (gated), a non-mergeable queued request, and a reorderable one.
        let mut a = Box::pin(d.run("key", mergeable(5)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut wa = Box::pin(d.run("key", unmergeable(2)));
        assert!(futures::poll!(wa.as_mut()).is_pending());
        let mut wb = Box::pin(d.run("key", reorderable(3)));
        assert!(futures::poll!(wb.as_mut()).is_pending());

        // Release: the seed merges the reorderable (5+3=8); the non-mergeable (2)
        // is handed off to an owner.
        release.add_permits(1);
        assert!(a.await.is_ok());
        assert!(wb.await.is_ok());
        assert!(wa.await.is_ok());
        assert_eq!(*done.lock().unwrap(), vec![8, 2]);
    }

    // Every merged caller receives the same batch result.
    #[tokio::test]
    async fn result_fans_out_to_all_mergeable_callers() {
        let worker = GatedWorker::new();
        let release = worker.release.clone();
        let done = worker.done.clone();
        let d = Arc::new(Dedup::new(worker));

        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut waiters: Vec<_> = (0..4)
            .map(|_| Box::pin(d.run("key", mergeable(1))))
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }

        release.add_permits(1);
        assert!(a.await.is_ok());
        for w in waiters {
            assert!(w.await.is_ok());
        }
        // One batch served all five mergeable callers: 1 + 4 = 5.
        assert_eq!(*done.lock().unwrap(), vec![5]);
    }

    #[tokio::test]
    async fn work_error_fans_out_to_all_mergeable_callers() {
        let worker = GatedWorker::failing();
        let release = worker.release.clone();
        let done = worker.done.clone();
        let d = Arc::new(Dedup::new(worker));

        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(b.as_mut()).is_pending());

        release.add_permits(1);
        match (a.await, b.await) {
            (Err(DedupError::Work(a)), Err(DedupError::Work(b))) => {
                assert!(Arc::ptr_eq(&a, &b));
            }
            results => panic!("batch did not share its work error: {results:?}"),
        }
        assert_eq!(*done.lock().unwrap(), vec![2]);
    }

    // Regression (defect A): dropping the inline driver mid-round must hand the
    // queued waiter off to a spawned owner instead of orphaning the key.
    #[tokio::test]
    async fn dropped_inline_driver_with_waiters_spawns_owner() {
        let worker = GatedWorker::new();
        let done = worker.done.clone();
        let d = Arc::new(Dedup::new(worker));

        let mut a = Box::pin(d.run("key", unmergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", unmergeable(2)));
        assert!(futures::poll!(b.as_mut()).is_pending());

        // Drop A mid-round: the guard hands B off to a fresh owner.
        drop(a);

        let r = tokio::time::timeout(Duration::from_secs(2), b).await;
        assert!(
            matches!(r, Ok(Ok(()))),
            "dropped driver orphaned the key: {r:?}"
        );
        assert_eq!(*done.lock().unwrap(), vec![2]);
        d.close().await;
    }

    // Regression (defect C): a queued waiter whose future is dropped (receiver
    // gone, context still live) must be pruned, not stranded.
    #[tokio::test]
    async fn dropped_waiter_future_does_not_orphan_key() {
        let worker = GatedWorker::new();
        let release = worker.release.clone();
        let d = Arc::new(Dedup::new(worker));

        let mut a = Box::pin(d.run("key", unmergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        {
            let mut b = std::pin::pin!(d.run("key", unmergeable(2)));
            assert!(futures::poll!(b.as_mut()).is_pending());
        }

        release.add_permits(1);
        let ra = tokio::time::timeout(Duration::from_secs(2), a).await;
        assert!(matches!(ra, Ok(Ok(()))), "driver did not finish: {ra:?}");

        // The key is free for a fresh request.
        let rc = tokio::time::timeout(Duration::from_secs(2), d.run("key", unmergeable(3))).await;
        assert!(matches!(rc, Ok(Ok(()))), "key was orphaned: {rc:?}");
    }

    /// When every caller drops its `run` future mid-flight, the worker's
    /// per-round context is cancelled (no live members remain) so it
    /// abandons the work and the key is removed without an orphan.
    #[tokio::test]
    async fn all_members_dropped_abandons_batch() {
        // The target is never reachable: it forces the worker to wait on
        // `changed` until every caller drops and the round's token is cancelled.
        let worker = AccumWorker::new(i64::MAX);
        let res = worker.res.clone();
        let d = Arc::new(Dedup::new(worker));

        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(b.as_mut()).is_pending());

        // Drop everyone: the inline driver bails on its own future-drop;
        // the waiter pokes `changed` so the spawned owner re-evaluates.
        drop(a);
        drop(b);

        // Wait for the spawned owner to drain its empty batch and remove the
        // key entirely, signalling no orphan.
        let rc = tokio::time::timeout(Duration::from_secs(2), async {
            while !d.snapshot().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(rc.is_ok(), "key was not abandoned: {rc:?}");

        // No work was recorded and nothing leaked.
        assert!(res.lock().unwrap().is_empty());
        d.close().await;
    }

    // Diagnostics smoke test: while a batch is in flight, snapshot reports the
    // key with an active op and the queued/pending counts; after delivery, the
    // key is gone (no orphan).
    #[tokio::test]
    async fn snapshot_reflects_inflight_state_and_clears_after_delivery() {
        let worker = GatedWorker::new();
        let release = worker.release.clone();
        let d = Arc::new(Dedup::new(worker));

        // No state when idle.
        assert!(d.snapshot().is_empty());

        // A is the inline driver (gated). B queues behind, C is reorderable.
        let mut a = Box::pin(d.run("key", mergeable(1)));
        assert!(futures::poll!(a.as_mut()).is_pending());
        let mut b = Box::pin(d.run("key", unmergeable(2)));
        assert!(futures::poll!(b.as_mut()).is_pending());
        let mut c = Box::pin(d.run("key", reorderable(3)));
        assert!(futures::poll!(c.as_mut()).is_pending());

        let snap = d.snapshot();
        assert_eq!(snap.len(), 1, "expected one keyed entry: {snap:?}");
        let s = &snap[0];
        assert_eq!(s.key, "key");
        assert!(s.has_active_op, "worker round should be in flight");
        assert_eq!(s.batch_count, 1, "only A is in the batch");
        assert_eq!(s.queue_count, 1, "B queued");
        assert_eq!(s.pending_count, 1, "C reorderable pending");

        // Drain to completion.
        release.add_permits(1);
        assert!(a.await.is_ok());
        assert!(b.await.is_ok());
        assert!(c.await.is_ok());
        d.close().await;

        // Snapshot is empty once all work is delivered (key removed).
        assert!(
            d.snapshot().is_empty(),
            "post-delivery snapshot: {:?}",
            d.snapshot()
        );
    }
}
