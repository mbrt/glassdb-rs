//! The reports of transaction records that GC must check.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use glassdb_data::TxId;
use tokio::sync::Notify;

/// The default limit of reports that wait for GC.
pub(crate) const DEFAULT_CAPACITY: usize = 4096;

/// Reports GC candidates without waiting for GC or queue capacity.
#[derive(Clone)]
pub(crate) struct GcHints {
    capacity: usize,
    queue: Arc<Mutex<VecDeque<TxId>>>,
    wake: Arc<Notify>,
    dropped: Arc<AtomicU64>,
}

impl GcHints {
    /// Creates a queue of at most `capacity` reports, which its clones share.
    /// At capacity, a new report replaces the oldest. Zero drops every report.
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue: Arc::default(),
            wake: Arc::default(),
            dropped: Arc::default(),
        }
    }

    /// Reports one transaction record for a GC check.
    pub(crate) fn schedule(&self, tid: TxId) {
        self.schedule_all([tid]);
    }

    /// Reports transaction records for GC checks.
    pub(crate) fn schedule_all(&self, tids: impl IntoIterator<Item = TxId>) {
        for tid in tids {
            if self.capacity == 0 {
                self.count_dropped();
                continue;
            }
            // A busy consumer must not put a writer behind the GC queue lock.
            let Ok(mut queue) = self.queue.try_lock() else {
                self.count_dropped();
                continue;
            };
            if queue.len() == self.capacity {
                queue.pop_front();
                self.count_dropped();
            }
            let wake = queue.is_empty();
            queue.push_back(tid);
            drop(queue);
            if wake {
                self.wake.notify_one();
            }
        }
    }

    /// Takes the oldest reports, at most `max`. Also returns whether more
    /// reports wait.
    pub(crate) fn drain(&self, max: usize) -> (Vec<TxId>, bool) {
        let mut queue = self.queue.lock().unwrap();
        let count = queue.len().min(max);
        let reports = queue.drain(..count).collect();
        (reports, !queue.is_empty())
    }

    /// Waits until a report arrives in an empty queue.
    pub(crate) async fn reported(&self) {
        self.wake.notified().await;
    }

    /// Returns the counter of the dropped reports, which only grows.
    pub(crate) fn dropped(&self) -> &Arc<AtomicU64> {
        &self.dropped
    }

    // Probe: the GC admits hints in the background, so the queue is the only
    // signal that a test can read at a fixed point.
    #[cfg(test)]
    pub(crate) fn pending(&self) -> Vec<TxId> {
        self.queue.lock().unwrap().iter().cloned().collect()
    }

    fn count_dropped(&self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

// Fixture: a queue with the default limit.
#[cfg(test)]
impl Default for GcHints {
    fn default() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producers_share_capacity_and_keep_the_latest_reports() {
        for capacity in [0, 1, 3] {
            let hints = GcHints::new(capacity);
            let clone = hints.clone();
            let ids: Vec<_> = (0..5).map(|n| TxId::with_priority(0, &[n])).collect();
            hints.schedule_all(ids[..2].iter().cloned());
            clone.schedule_all(ids[2..].iter().cloned());
            let (reports, more) = hints.drain(ids.len());
            assert_eq!(reports, ids[ids.len() - capacity..]);
            assert!(!more);
            assert_eq!(
                hints.dropped().load(Ordering::Relaxed),
                (ids.len() - capacity) as u64
            );
            assert!(clone.drain(ids.len()).0.is_empty());
        }
    }
}
