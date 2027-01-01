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
    /// Maximum concurrent requests of each step of a backup, and of a snapshot
    /// of a stale view (ADR-133). Defaults to 256.
    /// The backup marks the leaves in about the leaf count divided by this
    /// limit, times one backend round trip. Then it reads the values with the
    /// same limit. Transactions run all the time and share the backend with
    /// it.
    pub backup: NonZeroUsize,
}

const DEFAULT_TRANSACTION_LEAF: NonZeroUsize = NonZeroUsize::new(16).unwrap();
// A safety limit for memory and backend connections. The write budget, not the
// parallelism, limits how fast GC writes (ADR-078).
const DEFAULT_GC: NonZeroUsize = NonZeroUsize::new(256).unwrap();
// Backend requests of one backup step in flight at a time. The time to mark
// scales with the leaf count divided by this limit (ADR-126). The cost to the
// foreground is up to 256 more backend requests in flight while the backup
// marks and reads the values.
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
