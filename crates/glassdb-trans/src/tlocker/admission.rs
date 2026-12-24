//! Load control for the identities that take locks: locked commits and the
//! locked validation of an error outcome.
//!
//! Under hold-and-wait, a requester that waits keeps its locks, so other
//! requesters can wait for it. When too many locked commits run on the same
//! hot keys, most of them wait for a holder that also waits, and the
//! throughput of the database instance falls far below its peak. The admission
//! limits keep the number of these transactions that hold locks near the peak:
//! one for each hot leaf (see [`leaves`]), and one for the database instance.
//!
//! Only a transaction that waited for a lock holder before needs a lock
//! admission within the instance limit. The first identity of a transaction,
//! and each identity after one that did not wait, gets a lock admission of the
//! instance at once, outside the limit. So a transaction that does not
//! conflict, and that writes no hot leaf, never waits for a lock admission,
//! also when hot keys of the same instance keep the limit low. A lock admission outside the limit does not count in the limit or in
//! its waiting share: the waits of first passes on hot keys would keep the
//! share high, and the limit would then hold back the transactions that need
//! it.
//!
//! A limit adapts to the share of admitted transactions within the limit
//! that wait for a lock, as a congestion window does: it shrinks
//! multiplicatively while more than [`SHRINK_ABOVE`] of them wait, and grows
//! while the limit binds and fewer wait. Below [`FAST_GROWTH_UP_TO`], it grows
//! multiplicatively, so that a workload with few conflicts, which needs many
//! lock admissions, reaches them quickly. Each database instance keeps its own
//! limit, and a wait on a holder of another instance counts as a wait. Waits
//! on key locks and on directory locks count alike.
//!
//! The [`Locker`](super::Locker) owns the limits and gives the lock admissions.
//! The key locker and the collection locker only report waits, through a
//! [`WaitReporter`].
//!
//! Only a transaction that holds no locks waits for a lock admission, so a
//! wait for a lock admission and a lock wait cannot form a cycle: an admitted
//! transaction never waits for one that is not admitted. It takes the lock
//! admissions of its leaves before the one of the instance, so a transaction
//! within the instance limit does not wait for a leaf either.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use glassdb_data::{ObjectPath, TxId};
use tokio::sync::oneshot;

mod leaves;

pub(crate) use leaves::LeafAdmission;
use leaves::{LeafLimits, LeafWaitMark};

/// The admission limit of a new database instance, and the highest first limit
/// of a hot leaf. It is low, so that a burst of new transactions on hot keys does
/// not start a collapse before the limit adapts. Without waits, the limit doubles
/// with each limit of completions.
const INITIAL_LIMIT: f64 = 8.0;

/// The limit shrinks while the waiting share of the admitted transactions is
/// above this ratio. At the peak throughput of the hot keys in
/// `hack/perf/investigations.md`, about 0.3 of them waited, and at a quarter of
/// the peak 0.7 did.
const SHRINK_ABOVE: f64 = 1.0 / 3.0;

/// The limit grows multiplicatively while the waiting share is at most this
/// ratio, and additively above it. With additive growth only, a workload with
/// a few waits, but far from a collapse, stays below the lock admissions that
/// it needs.
const FAST_GROWTH_UP_TO: f64 = 1.0 / 6.0;

/// Gives lock admissions within the admission limit of one database instance,
/// or outside it, and the lock admissions of its leaves.
#[derive(Clone)]
pub(crate) struct AdmissionLimit {
    state: Arc<Mutex<State>>,
    leaves: LeafLimits,
}

/// Reports the waits of lock requesters for lock holders to the admission
/// limits of their database instance.
#[derive(Clone)]
pub(crate) struct WaitReporter {
    state: Arc<Mutex<State>>,
    leaves: LeafLimits,
    /// The leaf of the lock request. A directory lock has none.
    leaf: Option<ObjectPath>,
}

/// An admission limit that adapts to the waiting share as a congestion window
/// does. It stays at 1 or more, so a lock admission is always possible.
struct Limit(f64);

struct State {
    limit: Limit,
    /// The number of lock admissions within the limit.
    admitted: usize,
    /// The identities that have a lock admission.
    identities: HashMap<TxId, Identity>,
    /// The identities within the limit that wait for a lock holder, with the
    /// number of their leaves that wait.
    waiting: HashMap<TxId, usize>,
    /// The transactions that wait for a lock admission.
    queue: Vec<Queued>,
}

struct Identity {
    within_limit: bool,
    /// The identity waited for a lock holder at least once.
    waited: bool,
}

struct Queued {
    id: TxId,
    admit: oneshot::Sender<LockAdmission>,
}

/// One wait for a lock admission within the limit. Dropping it ends the wait,
/// so a cancelled transaction does not stay in the queue.
struct Waiter {
    state: Arc<Mutex<State>>,
    id: TxId,
    receiver: oneshot::Receiver<LockAdmission>,
}

/// The permission of one transaction identity to take locks. Dropping it
/// gives the lock admission back.
#[must_use = "dropping a lock admission gives it back at once"]
pub(crate) struct LockAdmission {
    state: Arc<Mutex<State>>,
    id: TxId,
    /// Whether the end of the lock admission tells how the limit fits the
    /// workload. A lock admission outside the limit, or one that no
    /// transaction received, does not.
    fits_limit: bool,
    /// The lock admissions of the leaves that the identity writes.
    leaves: Option<LeafAdmission>,
}

/// Marks one lock request of a transaction that waits for a lock holder.
#[must_use = "dropping a wait mark ends the wait at once"]
pub(crate) struct WaitMark {
    state: Arc<Mutex<State>>,
    id: TxId,
    within_limit: bool,
    _leaf: Option<LeafWaitMark>,
}

impl AdmissionLimit {
    pub(crate) fn new() -> Self {
        AdmissionLimit {
            state: Arc::new(Mutex::new(State {
                limit: Limit::new(INITIAL_LIMIT),
                admitted: 0,
                identities: HashMap::new(),
                waiting: HashMap::new(),
                queue: Vec::new(),
            })),
            leaves: LeafLimits::default(),
        }
    }

    /// Waits until the transaction identity `id` can lock all of `leaves`,
    /// which are the distinct leaves that it writes. The caller must hold no
    /// locks and no other lock admission. Only the writers of a hot leaf wait.
    pub(crate) async fn admit_leaves(&self, id: TxId, leaves: Vec<ObjectPath>) -> LeafAdmission {
        self.leaves.admit(id, leaves).await
    }

    /// Waits until the transaction identity `id` can take locks within the
    /// limit. The caller must hold no locks, so that no admitted transaction
    /// waits for it. The oldest transaction by priority is admitted first.
    pub(crate) async fn admit(&self, id: TxId) -> LockAdmission {
        let mut waiter = {
            let mut state = self.state.lock().unwrap();
            if state.queue.is_empty() && state.has_room() {
                state.add(id, true);
                return LockAdmission {
                    state: self.state.clone(),
                    id,
                    fits_limit: true,
                    leaves: None,
                };
            }
            let (admit, receiver) = oneshot::channel();
            state.queue.push(Queued { id, admit });
            Waiter {
                state: self.state.clone(),
                id,
                receiver,
            }
        };
        // The queue keeps the sender until `take_admitted` takes it, and then
        // `send_admissions` sends before it drops the sender.
        (&mut waiter.receiver)
            .await
            .expect("a lock admission waiter gets a lock admission")
    }

    /// Admits the transaction identity `id` at once, outside the limit.
    pub(crate) fn admit_outside_limit(&self, id: TxId) -> LockAdmission {
        self.state.lock().unwrap().add(id, false);
        LockAdmission {
            state: self.state.clone(),
            id,
            fits_limit: false,
            leaves: None,
        }
    }

    /// Returns the reporter of the waits for lock holders.
    pub(crate) fn waits(&self) -> WaitReporter {
        WaitReporter {
            state: self.state.clone(),
            leaves: self.leaves.clone(),
            leaf: None,
        }
    }
}

impl WaitReporter {
    /// Returns the reporter of the waits of lock requests on `leaf`.
    pub(crate) fn on_leaf(&self, leaf: &ObjectPath) -> Self {
        Self {
            leaf: Some(leaf.clone()),
            ..self.clone()
        }
    }

    /// Reports whether `admission` comes from the admission limit of this
    /// reporter.
    pub(crate) fn issued(&self, admission: &LockAdmission) -> bool {
        Arc::ptr_eq(&self.state, &admission.state)
    }

    /// Marks a lock request of the transaction `id` as waiting for a lock
    /// holder, until the mark drops.
    pub(crate) fn mark(&self, id: &TxId) -> WaitMark {
        let mut state = self.state.lock().unwrap();
        // An identity with no lock admission, such as in a test of the key
        // locker alone, does not count.
        let within_limit = state.identities.get_mut(id).is_some_and(|identity| {
            identity.waited = true;
            identity.within_limit
        });
        if within_limit {
            *state.waiting.entry(*id).or_default() += 1;
        }
        drop(state);
        WaitMark {
            state: self.state.clone(),
            id: *id,
            within_limit,
            _leaf: self.leaf.as_ref().map(|leaf| self.leaves.mark(id, leaf)),
        }
    }
}

impl Limit {
    fn new(limit: f64) -> Self {
        Self(limit.max(1.0))
    }

    /// The lock admissions that the limit has room for beside `admitted`.
    fn room(&self, admitted: usize) -> usize {
        (self.0 as usize).saturating_sub(admitted)
    }

    /// Fits the limit to the waiting share of the admitted transactions at
    /// the end of one lock admission. One shrink halves the limit over a limit
    /// of completions, and one additive growth adds one over a limit of
    /// completions.
    fn fit(&mut self, admitted: usize, waiting: usize) {
        let share = waiting_share(admitted, waiting);
        if share > SHRINK_ABOVE {
            self.0 = (self.0 - 0.5).max(1.0);
        } else if admitted as f64 + 1.0 >= self.0.floor() {
            // The limit grows only while it binds, or is one lock admission
            // from binding: the count still has the lock admission that ends.
            // A limit far above the lock admissions that the workload uses
            // would admit a burst before it can shrink.
            self.0 += if share > FAST_GROWTH_UP_TO {
                1.0 / self.0
            } else {
                1.0
            };
        }
    }
}

/// The share of the `admitted` identities that wait for a lock holder.
fn waiting_share(admitted: usize, waiting: usize) -> f64 {
    waiting as f64 / admitted.max(1) as f64
}

impl State {
    fn has_room(&self) -> bool {
        self.limit.room(self.admitted) > 0
    }

    fn add(&mut self, id: TxId, within_limit: bool) {
        if within_limit {
            self.admitted += 1;
        }
        let earlier = self.identities.insert(
            id,
            Identity {
                within_limit,
                waited: false,
            },
        );
        // A second lock admission of the same identity would leave the count
        // of the first one behind when both drop.
        debug_assert!(earlier.is_none(), "an identity has one lock admission");
    }

    /// Takes the oldest queued transactions while the limit has room, and
    /// counts them as admitted. The caller sends their lock admissions after it
    /// releases the state, because a send that fails drops the lock admission,
    /// which takes the state again.
    fn take_admitted(&mut self) -> Vec<(TxId, oneshot::Sender<LockAdmission>)> {
        let mut taken = Vec::new();
        while !self.queue.is_empty() && self.has_room() {
            let oldest = (1..self.queue.len()).fold(0, |oldest, i| {
                if self.queue[i].id.older(&self.queue[oldest].id) {
                    i
                } else {
                    oldest
                }
            });
            let queued = self.queue.swap_remove(oldest);
            self.add(queued.id, true);
            taken.push((queued.id, queued.admit));
        }
        taken
    }
}

/// Sends the lock admissions of `taken`. A waiter that is gone gives its lock
/// admission back at once.
fn send_admissions(state: &Arc<Mutex<State>>, taken: Vec<(TxId, oneshot::Sender<LockAdmission>)>) {
    for (id, admit) in taken {
        let admission = LockAdmission {
            state: state.clone(),
            id,
            fits_limit: true,
            leaves: None,
        };
        if let Err(mut admission) = admit.send(admission) {
            admission.fits_limit = false;
        }
    }
}

impl LockAdmission {
    /// Adds the lock admissions of the leaves that the identity writes. The
    /// lock admission keeps them until it ends.
    pub(crate) fn with_leaves(mut self, leaves: LeafAdmission) -> Self {
        debug_assert!(self.leaves.is_none(), "an identity has one leaf admission");
        self.leaves = Some(leaves);
        self
    }

    /// The identity that can take locks.
    pub(crate) fn id(&self) -> &TxId {
        &self.id
    }

    /// Reports whether the identity waited for a lock holder while it had
    /// this lock admission.
    pub(crate) fn waited(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.identities.get(&self.id).is_some_and(|i| i.waited)
    }
}

impl Drop for LockAdmission {
    fn drop(&mut self) {
        let taken = {
            let mut state = self.state.lock().unwrap();
            let Some(identity) = state.identities.remove(&self.id) else {
                return;
            };
            if !identity.within_limit {
                return;
            }
            if self.fits_limit {
                let (admitted, waiting) = (state.admitted, state.waiting.len());
                state.limit.fit(admitted, waiting);
            }
            state.admitted -= 1;
            state.take_admitted()
        };
        send_admissions(&self.state, taken);
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        state.queue.retain(|queued| queued.id != self.id);
        drop(state);
        // The lock admission can arrive before the cancellation.
        if let Ok(mut admission) = self.receiver.try_recv() {
            admission.fits_limit = false;
        }
    }
}

impl Drop for WaitMark {
    fn drop(&mut self) {
        if !self.within_limit {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if let Some(leaves) = state.waiting.get_mut(&self.id) {
            *leaves -= 1;
            if *leaves == 0 {
                state.waiting.remove(&self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    fn tx(priority: u64) -> TxId {
        TxId::with_priority(priority, b"admit")
    }

    /// More lock admissions than any test makes room for. A helper stops there,
    /// so that a limit that does not bind fails a test and does not take
    /// lock admissions forever.
    const MAX_FREE: usize = 64 * INITIAL_LIMIT as usize;

    /// Takes every lock admission that the limit has room for now, for
    /// transactions from priority `first` on.
    fn admit_free_from(admission: &AdmissionLimit, first: u64) -> Vec<LockAdmission> {
        let mut admitted = Vec::new();
        while admitted.len() < MAX_FREE
            && let Some(a) = admission
                .admit(tx(first + admitted.len() as u64))
                .now_or_never()
        {
            admitted.push(a);
        }
        admitted
    }

    fn admit_all_free(admission: &AdmissionLimit) -> Vec<LockAdmission> {
        admit_free_from(admission, 0)
    }

    #[test]
    fn admits_up_to_the_limit_then_queues() {
        let admission = AdmissionLimit::new();
        let mut admitted = admit_all_free(&admission);
        assert_eq!(admitted.len(), INITIAL_LIMIT as usize);

        let mut queued = Box::pin(admission.admit(tx(100)));
        assert!((&mut queued).now_or_never().is_none());
        admitted.pop();
        let queued = queued.now_or_never();
        assert!(queued.is_some());
    }

    #[test]
    fn admits_the_oldest_queued_transaction_first() {
        let admission = AdmissionLimit::new();
        // Exactly the free lock admissions, so that no dropped waiter stays in the
        // queue before the two below.
        let mut admitted: Vec<_> = (0..INITIAL_LIMIT as u64)
            .map(|i| admission.admit(tx(i)).now_or_never().unwrap())
            .collect();
        // A share of waits between the two ratios grows the limit by less than
        // one lock admission, so the completion below makes room for one waiter.
        let waits = 2;
        let share = waits as f64 / admitted.len() as f64;
        assert!(share > FAST_GROWTH_UP_TO && share <= SHRINK_ABOVE);
        let _marks: Vec<_> = (0..waits as u64)
            .map(|i| admission.waits().mark(&tx(i)))
            .collect();
        let mut younger = Box::pin(admission.admit(tx(200)));
        let mut older = Box::pin(admission.admit(tx(100)));
        assert!((&mut younger).now_or_never().is_none());
        assert!((&mut older).now_or_never().is_none());

        admitted.pop();
        let older = (&mut older).now_or_never();
        assert!(older.is_some());
        assert!(younger.now_or_never().is_none());
    }

    #[test]
    fn limit_shrinks_to_one_while_admitted_transactions_wait() {
        let admission = AdmissionLimit::new();
        let mut admitted = admit_all_free(&admission);
        let marks: Vec<_> = (0..admitted.len() as u64)
            .map(|i| admission.waits().mark(&tx(i)))
            .collect();
        // Each completion with all admitted transactions waiting shrinks the
        // limit by one half, and a new transaction takes its place when the
        // limit still has room.
        for i in 0..(4 * INITIAL_LIMIT as u64) {
            admitted.pop();
            admitted.extend(admission.admit(tx(1_000 + i)).now_or_never());
            if admitted.is_empty() {
                admitted.push(admission.admit(tx(2_000 + i)).now_or_never().unwrap());
            }
        }
        drop(marks);
        assert_eq!(admitted.len(), 1);
        assert!(admission.admit(tx(3_000)).now_or_never().is_none());
    }

    #[test]
    fn limit_grows_while_it_binds_and_no_transaction_waits() {
        let admission = AdmissionLimit::new();
        let mut admitted = admit_all_free(&admission);
        for i in 0..(2 * INITIAL_LIMIT as u64) {
            admitted.pop();
            admitted.extend(admit_free_from(&admission, 1_000 * (i + 1)));
        }
        assert!(admitted.len() > INITIAL_LIMIT as usize);
    }

    #[test]
    fn limit_does_not_grow_while_it_does_not_bind() {
        let admission = AdmissionLimit::new();
        for i in 0..(4 * INITIAL_LIMIT as u64) {
            drop(admission.admit(tx(i)).now_or_never().unwrap());
        }
        assert_eq!(admit_all_free(&admission).len(), INITIAL_LIMIT as usize);
    }

    #[test]
    fn a_lock_admission_outside_the_limit_does_not_wait_or_count() {
        let admission = AdmissionLimit::new();
        let mut admitted = admit_all_free(&admission);
        let outside: Vec<_> = (0..4 * INITIAL_LIMIT as u64)
            .map(|i| admission.admit_outside_limit(tx(1_000 + i)))
            .collect();
        let _marks: Vec<_> = (0..outside.len() as u64)
            .map(|i| admission.waits().mark(&tx(1_000 + i)))
            .collect();
        // With no wait within the limit, the limit grows, also while every
        // transaction outside it waits.
        for i in 0..(2 * INITIAL_LIMIT as u64) {
            admitted.pop();
            admitted.extend(admit_free_from(&admission, 10_000 * (i + 1)));
        }
        assert!(admitted.len() > INITIAL_LIMIT as usize);
        drop(outside);
        assert!(admission.admit(tx(1_000_000)).now_or_never().is_none());
    }

    #[test]
    fn a_lock_admission_tells_if_its_identity_waited_for_a_lock_holder() {
        let admission = AdmissionLimit::new();
        let within = admission.admit(tx(0)).now_or_never().unwrap();
        let outside = admission.admit_outside_limit(tx(1));
        assert!(!within.waited());
        assert!(!outside.waited());
        drop(admission.waits().mark(&tx(0)));
        drop(admission.waits().mark(&tx(1)));
        assert!(within.waited());
        assert!(outside.waited());
    }

    #[test]
    fn a_dropped_admission_waiter_leaves_its_admission_free() {
        let admission = AdmissionLimit::new();
        let mut admitted = admit_all_free(&admission);
        let mut queued = Box::pin(admission.admit(tx(100)));
        assert!((&mut queued).now_or_never().is_none());
        drop(queued);

        admitted.pop();
        assert!(admission.admit(tx(200)).now_or_never().is_some());
    }

    // A stall of the admitted transactions can leave many cancelled waiters.
    // The end of the stall must not use stack for each of them.
    #[test]
    fn many_dropped_waiters_leave_the_lock_admission_free() {
        const WAITERS: u64 = 10_000;
        let admission = AdmissionLimit::new();
        let mut admitted = admit_all_free(&admission);
        let mut gone: Vec<_> = (0..WAITERS)
            .map(|i| Box::pin(admission.admit(tx(1_000 + i))))
            .collect();
        for waiter in &mut gone {
            assert!(waiter.now_or_never().is_none());
        }
        let mut queued = Box::pin(admission.admit(tx(1_000 + WAITERS)));
        assert!((&mut queued).now_or_never().is_none());
        drop(gone);
        admitted.pop();
        assert!(queued.now_or_never().is_some());
    }
}
