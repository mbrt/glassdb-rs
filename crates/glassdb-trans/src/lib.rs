//! Transaction engine. Ported from the Go `internal/trans` package: the commit
//! algorithm, distributed locking, lifecycle monitor, read path, and GC.

mod access;
mod algo;
mod backup;
mod backup_participants;
mod collection_catalog;
mod collection_commit;
mod collection_coordination;
mod collections;
mod engine;
mod error;
mod gc;
mod gc_hints;
mod holder_wait;
mod instant_body_cleanup;
mod instant_reader;
mod key_resolver;
mod key_state_resolver;
mod leaf_coord;
mod leaf_marker;
mod listed_backups;
mod lock_admission;
mod mark_rules;
mod monitor;
mod node_locking;
mod parallelism;
mod reader;
mod retry_timing;
mod snapshot;
mod structural;
mod tlocker;

pub use access::{
    AccessSet, ReadAccess, ReadEvidence, ScanAccess, ScanMutation, ScanRange, WriteAccess,
};
pub use algo::{BodyDecision, DirectCommitStats, LOCKED_READS_AFTER};
pub use backup::{BackupSource, BackupStats};
pub use collection_commit::{CollectionReservationLimitExceeded, CollectionReservations};
pub use collections::{
    CatalogAccesses, CollectionChange, CollectionOp, DirectoryEvidence, DirectoryRead,
    DirectoryReadKind, DirectorySnapshot,
};
pub use engine::{
    Engine, EngineConfig, EngineDiagnostics, EngineStats, EngineTransaction, StaleView,
};
pub use error::TransError;
pub use gc::{GcDiagnostics, GcLimits, GcReport, GcStats};
pub use glassdb_storage::{BackupCollection, BackupEntry, BackupManifest};
pub use key_resolver::ScanResult;
pub use leaf_coord::CoordinatorStats;
pub use monitor::{MonitorStats, ProtocolTiming};
pub use parallelism::Parallelism;
pub use reader::{BodyRead, BodyReader, ReadOutcome, ReadValue};
pub use retry_timing::RetryTiming;
pub use structural::{MergeStats, SplitCauseStats, SplitStats, TopologyPolicy, TopologyStats};
pub use tlocker::LockerStats;
