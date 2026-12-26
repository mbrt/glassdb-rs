//! The admission limits of the hot leaves of one database instance.
//!
//! An identity takes a lock admission of each leaf that it writes, also in the
//! first pass of its transaction. A leaf has no limit until many of its
//! admitted identities wait for a lock holder on it, so only the writers of a
//! hot leaf wait for a lock admission. The state of a leaf goes away with its
//! last admitted or queued identity, and with it the limit.
//!
//! An identity takes the lock admissions of all its leaves at once, or waits
//! and holds none of them. So the waits for them cannot form a cycle. On each
//! leaf, an older queued identity keeps its place before the younger ones, so
//! an identity that writes many hot leaves does not starve.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use glassdb_data::{ObjectPath, TxId};
use tokio::sync::oneshot;

use super::{INITIAL_LIMIT, Limit, waiting_share};

/// A leaf becomes hot when the waiting share of its admitted identities is above
/// this ratio. A lower ratio also limits leaves with moderate conflicts, which
/// slows down the writers of single hot keys. A higher one loses the gain of
/// multi-key writers. `hack/perf/investigations.md` compares the ratios.
const HOT_ABOVE: f64 = 1.0 / 2.0;

/// Gives the lock admissions of the leaves of one database instance.
#[derive(Clone, Default)]
pub(super) struct LeafLimits {
    state: Arc<Mutex<State>>,
}

/// The permission of one transaction identity to lock the leaves that it
/// writes. Dropping it gives the lock admissions of all these leaves back.
#[must_use = "dropping a leaf admission gives it back at once"]
pub(crate) struct LeafAdmission {
    state: Arc<Mutex<State>>,
    id: TxId,
    leaves: Vec<ObjectPath>,
    /// Whether the identity received the leaf admission, so that its end tells
    /// how the limits fit the workload.
    received: bool,
}

/// Marks one leaf on which an admitted identity waits for a lock holder.
pub(super) struct LeafWaitMark {
    state: Arc<Mutex<State>>,
    id: TxId,
    leaf: ObjectPath,
}

/// One wait for a leaf admission. Dropping it ends the wait, so a cancelled
/// transaction does not keep its places in the queues.
struct Waiter {
    state: Arc<Mutex<State>>,
    id: TxId,
    receiver: oneshot::Receiver<LeafAdmission>,
}

#[derive(Default)]
struct State {
    /// The leaves that have an admitted or a queued identity.
    leaves: HashMap<ObjectPath, Leaf>,
    queue: HashMap<TxId, Queued>,
}

#[derive(Default)]
struct Leaf {
    /// `None` until the leaf is hot.
    limit: Option<Limit>,
    admitted: HashSet<TxId>,
    /// The admitted identities that wait for a lock holder on this leaf.
    waiting: HashSet<TxId>,
    /// The queued identities that write this leaf, the oldest first.
    queue: BTreeSet<QueuePlace>,
}

/// The place of an identity in a queue, in the order of
/// [`TxId::cmp_priority`].
#[derive(Clone, Copy, PartialEq, Eq)]
struct QueuePlace(TxId);

impl Ord for QueuePlace {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.cmp_priority(&other.0)
    }
}

impl PartialOrd for QueuePlace {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct Queued {
    leaves: Vec<ObjectPath>,
    admit: oneshot::Sender<LeafAdmission>,
}

impl LeafLimits {
    /// Waits until the identity `id` can lock all of `leaves`, which must be
    /// distinct. The caller must hold no locks, so that no admitted identity
    /// waits for it.
    pub(super) async fn admit(&self, id: TxId, leaves: Vec<ObjectPath>) -> LeafAdmission {
        let mut waiter = {
            let mut state = self.state.lock().unwrap();
            if state.fits(&id, &leaves) {
                state.add(id, &leaves);
                return LeafAdmission {
                    state: self.state.clone(),
                    id,
                    leaves,
                    received: true,
                };
            }
            Waiter {
                state: self.state.clone(),
                id,
                receiver: state.enqueue(id, leaves),
            }
        };
        // The queue keeps the sender until `take_admitted` takes it, and then
        // `send_admissions` sends before it drops the sender.
        (&mut waiter.receiver)
            .await
            .expect("a leaf admission waiter gets a leaf admission")
    }

    /// Marks the identity `id` as waiting for a lock holder on `leaf`, until
    /// the mark drops. An identity that is not admitted on the leaf does not
    /// count: it only reads the leaf, or a split or a replay added the leaf.
    pub(super) fn mark(&self, id: &TxId, leaf: &ObjectPath) -> LeafWaitMark {
        let mut state = self.state.lock().unwrap();
        if let Some(leaf) = state.leaves.get_mut(leaf)
            && leaf.admitted.contains(id)
        {
            leaf.waiting.insert(*id);
        }
        LeafWaitMark {
            state: self.state.clone(),
            id: *id,
            leaf: leaf.clone(),
        }
    }
}

impl State {
    /// Reports whether every leaf in `leaves` has room for `id` after its
    /// admitted identities and the queued identities that are older than `id`.
    fn fits(&self, id: &TxId, leaves: &[ObjectPath]) -> bool {
        leaves.iter().all(|path| {
            let Some(leaf) = self.leaves.get(path) else {
                return true;
            };
            leaf.room()
                .is_none_or(|room| leaf.queue.range(..QueuePlace(*id)).take(room).count() < room)
        })
    }

    fn add(&mut self, id: TxId, leaves: &[ObjectPath]) {
        for path in leaves {
            let leaf = self.leaves.entry(path.clone()).or_default();
            leaf.admitted.insert(id);
        }
    }

    fn enqueue(&mut self, id: TxId, leaves: Vec<ObjectPath>) -> oneshot::Receiver<LeafAdmission> {
        for path in &leaves {
            let leaf = self.leaves.entry(path.clone()).or_default();
            leaf.queue.insert(QueuePlace(id));
        }
        let (admit, receiver) = oneshot::channel();
        self.queue.insert(id, Queued { leaves, admit });
        receiver
    }

    /// Removes the admitted identity `id` from `leaves`. If `fit`, it first
    /// fits the limit of each leaf to its waiting share.
    fn remove(&mut self, id: &TxId, leaves: &[ObjectPath], fit: bool) {
        for path in leaves {
            let Some(leaf) = self.leaves.get_mut(path) else {
                continue;
            };
            if fit {
                leaf.fit_limit();
            }
            leaf.admitted.remove(id);
            leaf.waiting.remove(id);
            if leaf.is_unused() {
                self.leaves.remove(path);
            }
        }
    }

    /// Removes the identity `id` from the queue, if it is still there, and
    /// returns the identities that fit without it, as
    /// [`take_admitted`](Self::take_admitted) does.
    fn dequeue(&mut self, id: &TxId) -> Vec<(TxId, Queued)> {
        let Some(queued) = self.queue.remove(id) else {
            return Vec::new();
        };
        for path in &queued.leaves {
            if let Some(leaf) = self.leaves.get_mut(path) {
                leaf.queue.remove(&QueuePlace(*id));
                if leaf.is_unused() {
                    self.leaves.remove(path);
                }
            }
        }
        self.take_admitted(&queued.leaves)
    }

    /// Takes the queued identities that fit now that `changed` have more room
    /// or fewer queued identities, and counts them as admitted, the oldest
    /// first.
    ///
    /// An admitted identity takes the room that its place in the queue already
    /// reserved. So it does not change which others fit, and one pass over the
    /// changed leaves finds all of them.
    fn take_admitted(&mut self, changed: &[ObjectPath]) -> Vec<(TxId, Queued)> {
        let mut candidates = BTreeSet::new();
        for path in changed {
            // An identity never waits for a leaf that has no limit.
            if let Some(leaf) = self.leaves.get(path)
                && let Some(room) = leaf.room()
            {
                candidates.extend(leaf.queue.iter().take(room).copied());
            }
        }
        candidates.retain(|QueuePlace(id)| self.fits(id, &self.queue[id].leaves));
        let mut taken = Vec::with_capacity(candidates.len());
        for place in candidates {
            let id = place.0;
            let queued = self.queue.remove(&id).expect("a candidate is in the queue");
            for path in &queued.leaves {
                if let Some(leaf) = self.leaves.get_mut(path) {
                    leaf.queue.remove(&place);
                }
            }
            self.add(id, &queued.leaves);
            taken.push((id, queued));
        }
        taken
    }
}

impl Leaf {
    fn is_unused(&self) -> bool {
        self.admitted.is_empty() && self.queue.is_empty()
    }

    /// The lock admissions that the limit has room for, if there is a limit.
    fn room(&self) -> Option<usize> {
        let limit = self.limit.as_ref()?;
        Some(limit.room(self.admitted.len()))
    }

    /// Fits the limit to the waiting share at the end of one lock admission.
    /// A leaf with no limit becomes hot when the share is above [`HOT_ABOVE`].
    fn fit_limit(&mut self) {
        let (admitted, waiting) = (self.admitted.len(), self.waiting.len());
        match &mut self.limit {
            Some(limit) => limit.fit(admitted, waiting),
            None if waiting_share(admitted, waiting) > HOT_ABOVE => {
                self.limit = Some(Limit::new(INITIAL_LIMIT.min(admitted as f64)));
            }
            None => {}
        }
    }
}

/// Sends the leaf admissions of `taken`. A waiter that is gone gives its leaf
/// admission back at once.
fn send_admissions(state: &Arc<Mutex<State>>, taken: Vec<(TxId, Queued)>) {
    for (id, queued) in taken {
        let admission = LeafAdmission {
            state: state.clone(),
            id,
            leaves: queued.leaves,
            received: true,
        };
        if let Err(mut admission) = queued.admit.send(admission) {
            admission.received = false;
        }
    }
}

impl Drop for LeafAdmission {
    fn drop(&mut self) {
        let taken = {
            let mut state = self.state.lock().unwrap();
            state.remove(&self.id, &self.leaves, self.received);
            state.take_admitted(&self.leaves)
        };
        send_admissions(&self.state, taken);
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let taken = self.state.lock().unwrap().dequeue(&self.id);
        send_admissions(&self.state, taken);
        // The leaf admission can arrive before the cancellation. A later one
        // must fail, so that the limits do not count it as received.
        self.receiver.close();
        if let Ok(mut admission) = self.receiver.try_recv() {
            admission.received = false;
        }
    }
}

impl Drop for LeafWaitMark {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if let Some(leaf) = state.leaves.get_mut(&self.leaf) {
            leaf.waiting.remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use glassdb_data::{CollectionAddress, NodeId};

    use super::*;

    fn tx(priority: u64) -> TxId {
        TxId::with_priority(priority, b"leaves")
    }

    fn leaf(n: u8) -> ObjectPath {
        ObjectPath::Node {
            collection: CollectionAddress::root("test"),
            id: NodeId::from_bytes([n; 16]),
        }
    }

    fn admit_now(limits: &LeafLimits, priority: u64, leaves: &[u8]) -> Option<LeafAdmission> {
        let leaves = leaves.iter().copied().map(leaf).collect();
        limits.admit(tx(priority), leaves).now_or_never()
    }

    /// Makes `hot` hot with the smallest limit, and returns the one lock
    /// admission that takes all its room.
    fn heat(limits: &LeafLimits, hot: u8) -> LeafAdmission {
        const WRITERS: u64 = 4 * INITIAL_LIMIT as u64;
        let first = 1_000 * u64::from(hot);
        let mut admitted: Vec<_> = (first..first + WRITERS)
            .map(|i| admit_now(limits, i, &[hot]).expect("a leaf that is not hot has no limit"))
            .collect();
        let _marks: Vec<_> = (first..first + WRITERS)
            .map(|i| limits.mark(&tx(i), &leaf(hot)))
            .collect();
        admitted.truncate(1);
        admitted.remove(0)
    }

    #[test]
    fn a_leaf_without_waits_has_no_limit() {
        let limits = LeafLimits::default();
        let mut admitted: Vec<_> = (0..4 * INITIAL_LIMIT as u64)
            .map(|i| admit_now(&limits, i, &[1]).unwrap())
            .collect();
        admitted.pop();
        assert!(admit_now(&limits, 1_000, &[1]).is_some());
    }

    #[test]
    fn a_leaf_becomes_hot_only_above_the_waiting_share() {
        const WRITERS: u64 = 4 * INITIAL_LIMIT as u64;
        let highest_cold = (HOT_ABOVE * WRITERS as f64) as u64;
        for (waiting, hot) in [(highest_cold, false), (highest_cold + 1, true)] {
            let limits = LeafLimits::default();
            let mut admitted: Vec<_> = (0..WRITERS)
                .map(|i| admit_now(&limits, i, &[1]).unwrap())
                .collect();
            let _marks: Vec<_> = (0..waiting)
                .map(|i| limits.mark(&tx(i), &leaf(1)))
                .collect();
            // The share counts the identity that ends.
            admitted.pop();
            assert_eq!(admit_now(&limits, 1_000, &[1]).is_none(), hot);
        }
    }

    #[test]
    fn a_hot_leaf_holds_back_only_its_writers() {
        let limits = LeafLimits::default();
        let hot = heat(&limits, 1);
        assert!(admit_now(&limits, 10_000, &[2]).is_some());
        let mut queued = Box::pin(limits.admit(tx(10_001), vec![leaf(1), leaf(2)]));
        assert!((&mut queued).now_or_never().is_none());
        drop(hot);
        assert!(queued.now_or_never().is_some());
    }

    #[test]
    fn a_queued_identity_holds_no_lock_admission() {
        let limits = LeafLimits::default();
        let first = heat(&limits, 1);
        let second = heat(&limits, 2);
        // The older identity waits for both leaves, and takes neither when
        // only one of them has room.
        let mut older = Box::pin(limits.admit(tx(10_000), vec![leaf(1), leaf(2)]));
        assert!((&mut older).now_or_never().is_none());
        drop(first);
        assert!((&mut older).now_or_never().is_none());
        drop(second);
        assert!(older.now_or_never().is_some());
    }

    #[test]
    fn an_older_queued_identity_keeps_its_place_on_each_leaf() {
        let limits = LeafLimits::default();
        let first = heat(&limits, 1);
        let second = heat(&limits, 2);
        let mut younger = Box::pin(limits.admit(tx(20_000), vec![leaf(1)]));
        assert!((&mut younger).now_or_never().is_none());
        let mut older = Box::pin(limits.admit(tx(10_000), vec![leaf(1), leaf(2)]));
        assert!((&mut older).now_or_never().is_none());

        // The wait keeps the limit of leaf 1 at its room for one, which is the
        // place of the older identity, although that one still waits for
        // leaf 2.
        let _mark = limits.mark(&first.id, &leaf(1));
        drop(first);
        assert!((&mut younger).now_or_never().is_none());
        drop(second);
        let older = older.now_or_never();
        assert!(older.is_some());
        drop(older);
        assert!(younger.now_or_never().is_some());
    }

    #[test]
    fn a_dropped_waiter_leaves_its_lock_admission_free() {
        let limits = LeafLimits::default();
        let hot = heat(&limits, 1);
        let mut gone = Box::pin(limits.admit(tx(10_000), vec![leaf(1)]));
        assert!((&mut gone).now_or_never().is_none());
        drop(gone);
        let mut queued = Box::pin(limits.admit(tx(10_001), vec![leaf(1)]));
        assert!((&mut queued).now_or_never().is_none());
        drop(hot);
        assert!(queued.now_or_never().is_some());
    }

    #[test]
    fn a_dropped_waiter_does_not_keep_its_place_on_a_leaf() {
        let limits = LeafLimits::default();
        let first = heat(&limits, 1);
        let _second = heat(&limits, 2);
        let mut gone = Box::pin(limits.admit(tx(10_000), vec![leaf(1), leaf(2)]));
        assert!((&mut gone).now_or_never().is_none());
        let mut queued = Box::pin(limits.admit(tx(20_000), vec![leaf(1)]));
        assert!((&mut queued).now_or_never().is_none());

        // The wait keeps the limit of leaf 1 at its room for one.
        let _mark = limits.mark(&first.id, &leaf(1));
        drop(first);
        assert!((&mut queued).now_or_never().is_none());
        // Only the place of the older identity holds the younger one back.
        drop(gone);
        assert!(queued.now_or_never().is_some());
    }

    // A stall of the admitted identities can leave many cancelled waiters. The
    // end of the stall must not use stack for each of them.
    #[test]
    fn many_dropped_waiters_leave_the_lock_admission_free() {
        const WAITERS: u64 = 10_000;
        let limits = LeafLimits::default();
        let hot = heat(&limits, 1);
        let mut gone: Vec<_> = (0..WAITERS)
            .map(|i| Box::pin(limits.admit(tx(10_000 + i), vec![leaf(1)])))
            .collect();
        for waiter in &mut gone {
            assert!(waiter.now_or_never().is_none());
        }
        let mut queued = Box::pin(limits.admit(tx(10_000 + WAITERS), vec![leaf(1)]));
        assert!((&mut queued).now_or_never().is_none());
        drop(gone);
        drop(hot);
        assert!(queued.now_or_never().is_some());
    }

    #[test]
    fn a_leaf_that_no_identity_uses_loses_its_limit() {
        let limits = LeafLimits::default();
        drop(heat(&limits, 1));
        let admitted: Vec<_> = (0..4 * INITIAL_LIMIT as u64)
            .map_while(|i| admit_now(&limits, i, &[1]))
            .collect();
        assert_eq!(admitted.len(), 4 * INITIAL_LIMIT as usize);
    }
}
