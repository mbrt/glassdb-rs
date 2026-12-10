//! The parallelism limits of one database instance.

use std::num::NonZeroUsize;

/// The parallelism limits of one database instance. Each field limits the
/// concurrent operations of one kind of work. The field says what it counts
/// and where the limit applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Parallelism {
    /// Maximum parallel leaf operations per bounded transaction phase.
    /// Defaults to 16. Concurrent phases each have their own capacity.
    pub transaction_leaf: NonZeroUsize,
    /// Maximum concurrent GC candidate checks. Defaults to 256. GC adjusts
    /// concurrency between one and this maximum: above 8 only while its checks
    /// write, and only within its write budget (see
    /// [`GcLimits::base_write_rate`](crate::GcLimits::base_write_rate)). Each
    /// candidate check can issue multiple backend operations.
    pub gc: NonZeroUsize,
    /// Maximum concurrent requests of each step of a backup. Defaults to 256.
    /// The writes of a backup pause for about the leaf count divided by this
    /// limit, times one backend round trip. After the pause, the backup reads
    /// the values with the same limit, while transactions run again and share
    /// the backend with it.
    pub backup: NonZeroUsize,
}

const DEFAULT_TRANSACTION_LEAF: NonZeroUsize = NonZeroUsize::new(16).unwrap();
// A safety limit for memory and backend connections. The write budget, not the
// parallelism, limits how fast GC writes (ADR-078).
const DEFAULT_GC: NonZeroUsize = NonZeroUsize::new(256).unwrap();
// Leaf freezes of one backup in flight at a time. The pause of writes
// scales with the leaf count divided by this limit (ADR-122). At 256, the
// `backup` experiment pauses writes for about 2 s. The cost to the
// foreground is up to 256 more backend requests in flight while the backup
// freezes, and then while it reads the values, when writes run again.
const DEFAULT_BACKUP: NonZeroUsize = NonZeroUsize::new(256).unwrap();

impl Default for Parallelism {
    fn default() -> Self {
        Self {
            transaction_leaf: DEFAULT_TRANSACTION_LEAF,
            gc: DEFAULT_GC,
            backup: DEFAULT_BACKUP,
        }
    }
}
