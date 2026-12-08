//! Index buckets that the persistent cache does not read (ADR-121).
//!
//! A bucket is dirty when a change of one of its paths may not have reached
//! the disk, so the bucket can hold a pointer to a state that the process
//! already superseded. Reads skip a dirty bucket. The next write into the
//! bucket clears it, which makes it clean. The marks last for one open: after
//! a reopen, an older record is safe because its evidence precedes the new
//! timeline.

use std::sync::Mutex;

pub(super) struct DirtyBuckets {
    state: Mutex<DirtyState>,
}

struct DirtyState {
    /// One bit for each bucket.
    bits: Box<[u64]>,
    /// Counts the marks, so that a write does not clean a bucket that became
    /// dirty after its work started.
    epoch: u64,
}

impl DirtyBuckets {
    pub(super) fn new(bucket_count: u64) -> Self {
        let words = usize::try_from(bucket_count.div_ceil(64)).expect("index fits in memory");
        Self {
            state: Mutex::new(DirtyState {
                bits: vec![0; words].into_boxed_slice(),
                epoch: 0,
            }),
        }
    }

    pub(super) fn mark_dirty(&self, bucket: u64) {
        let mut state = self.state.lock().unwrap();
        let (word, bit) = position(bucket);
        state.bits[word] |= bit;
        state.epoch += 1;
    }

    pub(super) fn mark_all_dirty(&self) {
        let mut state = self.state.lock().unwrap();
        state.bits.fill(u64::MAX);
        state.epoch += 1;
    }

    pub(super) fn is_dirty(&self, bucket: u64) -> bool {
        let state = self.state.lock().unwrap();
        let (word, bit) = position(bucket);
        state.bits[word] & bit != 0
    }

    /// The count of marks so far.
    pub(super) fn epoch(&self) -> u64 {
        self.state.lock().unwrap().epoch
    }

    /// Marks clean a bucket that a write cleared, unless a mark came after
    /// `seen`, the epoch at the start of the work that cleared it.
    pub(super) fn mark_clean(&self, bucket: u64, seen: u64) {
        let mut state = self.state.lock().unwrap();
        if state.epoch == seen {
            let (word, bit) = position(bucket);
            state.bits[word] &= !bit;
        }
    }
}

fn position(bucket: u64) -> (usize, u64) {
    (
        usize::try_from(bucket / 64).expect("index fits in memory"),
        1 << (bucket % 64),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mark_clean_keeps_a_mark_that_came_after_the_work_started() {
        let dirty = DirtyBuckets::new(130);
        dirty.mark_dirty(129);
        let seen = dirty.epoch();
        dirty.mark_dirty(3);
        dirty.mark_clean(129, seen);
        assert!(dirty.is_dirty(129));

        let seen = dirty.epoch();
        dirty.mark_clean(129, seen);
        assert!(!dirty.is_dirty(129));
        assert!(dirty.is_dirty(3));
    }

    #[test]
    fn mark_all_dirty_covers_every_bucket() {
        let dirty = DirtyBuckets::new(70);
        dirty.mark_all_dirty();
        assert!((0..70).all(|bucket| dirty.is_dirty(bucket)));
    }
}
