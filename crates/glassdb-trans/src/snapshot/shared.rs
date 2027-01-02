//! The snapshots that an instance keeps for its stale views, and the calls that
//! use them (ADR-133).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use glassdb_concurr::{Background, RetrySchedule, probe, rt};
use glassdb_data::TxId;
use glassdb_storage::{NodeStore, StalenessCutoff};
use tokio::sync::{Notify, Semaphore, oneshot};

use super::objects::SnapshotObjects;
use super::taker::SnapshotTaker;
use super::view_order::ViewOrder;
use super::{Snapshot, SnapshotReads};
use crate::access::AccessSet;
use crate::collections::CatalogAccesses;
use crate::error::TransError;

/// The snapshots that a call can take without a result before it uses read
/// locks.
const COUNTED_SNAPSHOTS: u32 = 3;

/// The longest sleep of a renewal task. A longer wait sleeps again.
const MAX_SLEEP: Duration = Duration::from_secs(3600);

/// How one transaction uses snapshots. Only a stale read-only transaction with
/// a bound above zero uses them.
pub(crate) struct SnapshotUse(Option<StaleCall>);

struct StaleCall {
    order: ViewOrder,
    max_staleness: Duration,
    cutoff: StalenessCutoff,
    current: Option<Current>,
    /// The snapshots that count against [`COUNTED_SNAPSHOTS`], without the
    /// shared one that the call started on.
    counted: u32,
    /// Whether the call needs a snapshot: its validations failed, or the last
    /// call of its view used one (ADR-137). Another call that starts on a shared
    /// snapshot and misses an object runs again without one.
    needs_snapshot: bool,
}

/// The snapshot of the current body execution.
struct Current {
    reads: Arc<SnapshotReads>,
    entry: Arc<SharedSnapshot>,
}

/// What one body execution read, for its validation.
pub(crate) enum Execution {
    /// Each read is from one snapshot, so the reads hold.
    OnSnapshot,
    /// The reads are not from a snapshot, and need validation.
    Ordinary,
    /// The snapshot has only some of the objects that the execution read, or one
    /// of them is lost. The call needs a snapshot that has all of them.
    Missed,
    /// The snapshot has only some of the objects, but the call did not need a
    /// snapshot yet. It runs again without one.
    Replay,
}

impl SnapshotUse {
    /// Returns the use of a transaction that uses no snapshots.
    pub(crate) fn never() -> Self {
        Self(None)
    }

    /// Returns the snapshot that the next body execution reads.
    pub(crate) fn reads(&self) -> Option<Arc<SnapshotReads>> {
        let current = self.0.as_ref()?.current.as_ref()?;
        Some(current.reads.clone())
    }

    /// Records that the transaction used a point that is not a snapshot, after
    /// that point raised the floor of the view.
    pub(crate) fn record_other_point(&self) {
        if let Some(call) = &self.0 {
            call.order.record_cut();
        }
    }
}

impl StaleCall {
    fn use_snapshot(&mut self, entry: Arc<SharedSnapshot>) {
        self.current = Some(Current {
            reads: Arc::new(SnapshotReads::new(entry.snapshot())),
            entry,
        });
    }
}

/// One snapshot in use, which its renewals replace.
struct SharedSnapshot {
    state: Mutex<SharedState>,
    /// Tells the renewal task that the bound became shorter, or that the
    /// instance dropped the snapshot.
    changed: Arc<Notify>,
}

struct SharedState {
    snapshot: Arc<Snapshot>,
    /// The shortest bound of the calls that used the snapshot since its last
    /// renewal, if any did. It decides when to renew the snapshot.
    used: Option<Duration>,
    /// When a call with each bound last used the snapshot, or one that it
    /// replaced. The longest bound decides how long to keep the snapshot.
    last_uses: LastUses,
}

/// The last use of a snapshot by the calls with each bound, without the uses
/// that a later one with a longer bound outlasts.
type LastUses = BTreeMap<Duration, rt::Instant>;

/// Reports whether the views with `bound`, which last called at `used`, still
/// count. A view that does not call during its own bound does not.
fn counts(bound: Duration, used: rt::Instant) -> bool {
    used.elapsed() <= bound
}

impl SharedState {
    /// Reports whether no view of the last users can start to use the snapshot.
    fn is_expired(&self) -> bool {
        self.snapshot.begun.elapsed() > self.longest_bound()
    }

    fn longest_bound(&self) -> Duration {
        let longest = self.last_uses.last_key_value();
        longest.map_or(Duration::ZERO, |(bound, _)| *bound)
    }
}

/// What a renewal task does next.
enum Next {
    Wait(Duration),
    Renew(Arc<Snapshot>),
    Forget,
}

impl SharedSnapshot {
    fn snapshot(&self) -> Arc<Snapshot> {
        self.state.lock().unwrap().snapshot.clone()
    }

    fn record_use(&self, bound: Duration) {
        let mut state = self.state.lock().unwrap();
        // This use counts for longer than the earlier ones with a shorter bound.
        state.last_uses.retain(|earlier, _| *earlier > bound);
        state.last_uses.insert(bound, rt::Instant::now());
        if state.used.is_none_or(|used| bound < used) {
            state.used = Some(bound);
            self.changed.notify_one();
        }
    }

    fn replace(&self, snapshot: Snapshot) {
        let mut state = self.state.lock().unwrap();
        // A renewal can take longer than the bound of a view that used the
        // snapshot.
        let begun = state.snapshot.begun;
        state
            .last_uses
            .retain(|bound, used| *used >= begun || counts(*bound, *used));
        state.used = None;
        state.snapshot = Arc::new(snapshot);
    }

    /// Keeps this snapshot also for the views that used `replaced`.
    fn take_over(&self, replaced: &Self) {
        let replaced = replaced.state.lock().unwrap().last_uses.clone();
        let mut state = self.state.lock().unwrap();
        for (bound, used) in replaced {
            if counts(bound, used) {
                let last = state.last_uses.entry(bound).or_insert(used);
                *last = used.max(*last);
            }
        }
    }

    fn next(&self) -> Next {
        let state = self.state.lock().unwrap();
        let snapshot = &state.snapshot;
        let due = match state.used {
            // After the snapshot ended, the objects have no mark for at least
            // as long as it took, so that merges can go on.
            Some(bound) => (bound / 2).max(snapshot.took.saturating_mul(2)),
            None => state.longest_bound(),
        };
        let wait = due.saturating_sub(snapshot.begun.elapsed());
        if !wait.is_zero() {
            Next::Wait(wait)
        } else if state.used.is_some() {
            Next::Renew(snapshot.clone())
        } else {
            Next::Forget
        }
    }

    fn is_expired(&self) -> bool {
        self.state.lock().unwrap().is_expired()
    }
}

impl Drop for SharedSnapshot {
    fn drop(&mut self) {
        self.changed.notify_one();
    }
}

/// The snapshots of one database instance.
#[derive(Clone)]
pub(crate) struct Snapshots {
    inner: Arc<Inner>,
}

struct Inner {
    taker: SnapshotTaker,
    nodes: NodeStore,
    background: Weak<Background>,
    pending_timeout: Duration,
    retry: RetrySchedule,
    /// One snapshot at a time, so that an instance has one mark on an object,
    /// and calls that need the same objects share it.
    taking: Semaphore,
    /// The snapshots in use, the newest last.
    shared: Mutex<Vec<Arc<SharedSnapshot>>>,
}

impl Snapshots {
    pub(crate) fn new(
        taker: SnapshotTaker,
        nodes: NodeStore,
        background: Weak<Background>,
        pending_timeout: Duration,
        retry: RetrySchedule,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                taker,
                nodes,
                background,
                pending_timeout,
                retry,
                taking: Semaphore::new(1),
                shared: Mutex::default(),
            }),
        }
    }

    /// Starts a stale read-only transaction with the bound `max_staleness` and
    /// its cutoff `cutoff`, on a view with the order `order`. If the view
    /// cannot use its last cut point, the first body execution reads a shared
    /// snapshot that has the recent leaves of the view, if there is one.
    pub(crate) fn begin(
        &self,
        order: ViewOrder,
        max_staleness: Duration,
        cutoff: StalenessCutoff,
    ) -> SnapshotUse {
        if max_staleness.is_zero() {
            return SnapshotUse::never();
        }
        let mut call = StaleCall {
            needs_snapshot: order.last_used_snapshot(),
            order,
            max_staleness,
            cutoff,
            current: None,
            counted: 0,
        };
        if self.inner.has_shared() && call.order.prefers_snapshot(cutoff) {
            let mut objects = SnapshotObjects::default();
            // Without the recent leaves, the ordinary path reports the error.
            if self.inner.add_recent(&call.order, &mut objects).is_ok()
                && let Some(entry) = self.inner.find(&call.order, cutoff, &objects)
            {
                call.use_snapshot(entry);
            }
        }
        SnapshotUse(Some(call))
    }

    /// Ends one body execution. If each read is from a snapshot, this records
    /// the point of the call in its view.
    pub(crate) fn end_execution(&self, snapshot: &mut SnapshotUse) -> Execution {
        let Some(call) = &mut snapshot.0 else {
            return Execution::Ordinary;
        };
        let Some(current) = &call.current else {
            return Execution::Ordinary;
        };
        let seen = current.reads.seen();
        if !seen.missed && !seen.lost {
            current.entry.record_use(call.max_staleness);
            call.order.record_snapshot(&current.reads.snapshot);
            call.order
                .floor()
                .add_recent_leaves(seen.used.leaves.keys());
            return Execution::OnSnapshot;
        }
        if seen.lost {
            probe::count!("snapshot.lost");
        } else {
            probe::count!("snapshot.missed");
        }
        if call.needs_snapshot && (seen.found || seen.lost) {
            return Execution::Missed;
        }
        call.current = None;
        // Only a read that the snapshot answered has no evidence.
        if seen.found {
            Execution::Replay
        } else {
            Execution::Ordinary
        }
    }

    /// Makes the next body execution of the transaction `id` read a snapshot
    /// that has the objects of the last one, `accesses` and `catalog`, and the
    /// recent leaves of its view. Returns whether there is one. If not, the
    /// transaction uses read locks.
    pub(crate) async fn fall_back(
        &self,
        id: &TxId,
        snapshot: &mut SnapshotUse,
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
    ) -> Result<bool, TransError> {
        let inner = &self.inner;
        let Some(call) = &mut snapshot.0 else {
            return Ok(false);
        };
        call.needs_snapshot = true;
        let mut objects = SnapshotObjects::of(accesses, catalog);
        inner.add_recent(&call.order, &mut objects)?;
        if let Some(last) = call.current.take() {
            objects.extend(last.reads.seen().used);
        }
        if objects.is_empty() {
            return Ok(false);
        }
        let priority = id.with_head_start(inner.pending_timeout);
        let mut backoff = inner.retry.backoff();
        while call.counted < COUNTED_SNAPSHOTS {
            let (taken, took) = self.find_or_take(call, &objects, priority).await?;
            match taken {
                Ok(Some(entry)) => {
                    call.counted += 1;
                    call.use_snapshot(entry);
                    return Ok(true);
                }
                Ok(None) => break,
                Err(error) if is_transient(&error) => {
                    // A snapshot that a writer wounds earlier does not count,
                    // because its priority makes sure that it succeeds later.
                    if took > inner.pending_timeout {
                        call.counted += 1;
                    }
                }
                Err(error) => return Err(error),
            }
            rt::sleep(backoff.next_delay()).await;
        }
        probe::count!("snapshot.read_locks");
        Ok(false)
    }

    /// Returns a shared snapshot that `call` can use and that has `objects`. If
    /// there is none, this takes one, as [`SnapshotTaker::take`] does. It also
    /// returns how long that took.
    ///
    /// A task of the instance does the work, because a caller can stop to poll
    /// its call. Other calls and the renewals would then wait for its turn, and
    /// writers for its instant.
    async fn find_or_take(
        &self,
        call: &StaleCall,
        objects: &SnapshotObjects,
        priority: TxId,
    ) -> Result<(Result<Option<Arc<SharedSnapshot>>, TransError>, Duration), TransError> {
        let (this, objects) = (self.clone(), objects.clone());
        let (order, cutoff, bound) = (call.order.clone(), call.cutoff, call.max_staleness);
        let (mut result, taken) = oneshot::channel();
        if let Some(background) = self.inner.background.upgrade() {
            background.spawn(async move {
                let inner = &this.inner;
                let _taking = tokio::select! {
                    biased;
                    // No caller waits for this snapshot any more.
                    () = result.closed() => return,
                    turn = inner.taking.acquire() => turn,
                };
                let begun = rt::Instant::now();
                let entry = match inner.find(&order, cutoff, &objects) {
                    Some(entry) => Ok(Some(entry)),
                    None => {
                        let taken = inner.taker.take(&objects, &priority).await;
                        taken.map(|taken| taken.map(|taken| this.share(taken, bound)))
                    }
                };
                // The caller can be gone. The other views can still use the
                // snapshot.
                let _ = result.send((entry, begun.elapsed()));
            });
        } else {
            drop(result);
        }
        let taken = taken.await;
        taken.map_err(|error| TransError::with_source("taking a snapshot", error))
    }

    /// Shares `snapshot` with the views of the instance, and starts its
    /// renewal. It replaces the snapshots whose objects it has.
    fn share(&self, snapshot: Snapshot, bound: Duration) -> Arc<SharedSnapshot> {
        let changed = Arc::new(Notify::new());
        let state = snapshot.state.clone();
        let entry = Arc::new(SharedSnapshot {
            state: Mutex::new(SharedState {
                snapshot: Arc::new(snapshot),
                used: None,
                last_uses: LastUses::from([(bound, rt::Instant::now())]),
            }),
            changed: changed.clone(),
        });
        {
            let mut shared = self.inner.shared.lock().unwrap();
            for replaced in
                shared.extract_if(.., |other| state.has(&other.snapshot().state.objects()))
            {
                entry.take_over(&replaced);
            }
            shared.push(entry.clone());
        }
        if let Some(background) = self.inner.background.upgrade() {
            let (inner, entry) = (Arc::downgrade(&self.inner), Arc::downgrade(&entry));
            background.spawn(keep_renewed(inner, entry, changed));
        }
        entry
    }
}

/// Renews the snapshot of `entry` while calls use it, until the instance drops
/// it.
async fn keep_renewed(inner: Weak<Inner>, entry: Weak<SharedSnapshot>, changed: Arc<Notify>) {
    loop {
        let wait = {
            let (Some(inner), Some(entry)) = (inner.upgrade(), entry.upgrade()) else {
                return;
            };
            // A call can still use an entry that the instance dropped.
            if !inner.is_shared(&entry) {
                return;
            }
            match entry.next() {
                Next::Wait(wait) => wait.min(MAX_SLEEP),
                Next::Forget => return inner.forget(&entry),
                Next::Renew(snapshot) => {
                    inner.renew(&entry, snapshot).await;
                    continue;
                }
            }
        };
        tokio::select! {
            _ = rt::sleep(wait) => {}
            _ = changed.notified() => {}
        }
    }
}

impl Inner {
    fn has_shared(&self) -> bool {
        !self.shared.lock().unwrap().is_empty()
    }

    /// Returns the newest snapshot that has `objects` and that a call with the
    /// staleness cutoff `cutoff`, on a view with the order `order`, can use.
    fn find(
        &self,
        order: &ViewOrder,
        cutoff: StalenessCutoff,
        objects: &SnapshotObjects,
    ) -> Option<Arc<SharedSnapshot>> {
        let shared = self.shared.lock().unwrap();
        let usable = |entry: &&Arc<SharedSnapshot>| {
            let snapshot = entry.snapshot();
            order.can_use(&snapshot, cutoff) && snapshot.state.has(objects)
        };
        shared.iter().rev().find(usable).cloned()
    }

    /// Adds the recent leaves of the view with `order` to `objects` (ADR-113).
    fn add_recent(
        &self,
        order: &ViewOrder,
        objects: &mut SnapshotObjects,
    ) -> Result<(), TransError> {
        for path in order.floor().recent_leaves() {
            if let Some(leaf) = self.nodes.reads().cached_node(path)? {
                objects.add_observed(&leaf);
            }
        }
        Ok(())
    }

    fn is_shared(&self, entry: &Arc<SharedSnapshot>) -> bool {
        let shared = self.shared.lock().unwrap();
        shared.iter().any(|other| Arc::ptr_eq(other, entry))
    }

    fn forget(&self, entry: &Arc<SharedSnapshot>) {
        let mut shared = self.shared.lock().unwrap();
        shared.retain(|other| !Arc::ptr_eq(other, entry));
    }

    /// Replaces `snapshot`, the snapshot of `entry`, with a newer one. A
    /// failure leaves it. When no view can start to use it any more, the
    /// instance drops it.
    async fn renew(&self, entry: &Arc<SharedSnapshot>, snapshot: Arc<Snapshot>) {
        let _renew = probe::time!("snapshot.renew");
        let priority = TxId::new_at(rt::WallTime::now()).with_head_start(self.pending_timeout);
        let mut backoff = self.retry.backoff();
        loop {
            let renewed = async {
                if let Some(same) = self.taker.revalidate(&snapshot).await? {
                    return Ok(Some(same));
                }
                let _taking = self.taking.acquire().await;
                // A snapshot with all the objects of this one replaced it.
                if !self.is_shared(entry) {
                    return Ok(None);
                }
                let objects = snapshot.state.objects();
                self.taker.take(&objects, &priority).await
            };
            match renewed.await {
                Ok(Some(renewed)) => {
                    return entry.replace(renewed);
                }
                Ok(None) => return self.forget(entry),
                Err(error) => tracing::debug!(
                    target: "glassdb::snapshot",
                    %error,
                    "renewal of a snapshot failed"
                ),
            }
            if entry.is_expired() {
                return self.forget(entry);
            }
            rt::sleep(backoff.next_delay()).await;
        }
    }
}

/// Reports whether another snapshot can work after `error`.
fn is_transient(error: &TransError) -> bool {
    matches!(
        error,
        TransError::Wounded
            | TransError::Retry
            | TransError::AlreadyFinalized
            | TransError::MutationInDoubt(_)
    )
}
