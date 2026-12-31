//! Decoded, byte-bounded physical-object storage plus leaf/root coordination,
//! transaction-record persistence, and structural intents for split recovery.

mod backup_format;
mod backup_registry;
pub mod cache;
mod cache_stats;
mod cached_store;
mod collection_store;
mod disk_cache;
mod error;
mod inline;
mod instant_body_store;
mod instant_mark;
mod leaf;
mod lock;
mod node;
mod node_store;
mod sequence;
mod stale_view;
mod structural_intent;
mod structural_intent_store;
mod timeline;
pub mod transaction;
mod tree_router;
pub mod txrecord;
mod wire_id;
mod wire_size;
mod yield_request;

/// Persistent-cache media and harnesses for deterministic simulation.
#[cfg(feature = "sim")]
pub mod sim {
    pub use crate::disk_cache::sim_media::{MediaFaultProfile, MediaPause, SimMedia};

    /// Isolated persistent-cache deterministic simulation.
    #[cfg(sim)]
    pub mod disk_cache {
        pub use crate::disk_cache::sim_harness::{DiskCacheEvent, record_disk_cache_program};
    }
}

pub use backup_format::{
    BACKUP_FORMAT_VERSION, BackupCollection, BackupEntry, BackupManifest, BackupObjects,
};
pub use backup_registry::{BackupRegistry, BackupRegistryStore};
pub use cache_stats::CacheStats;
pub use cached_store::{
    CachedStore, CasReceipt, CasResult, CasRetries, Converged, CutSearch, CutTarget, Decision,
    Fenced, Observation, ObservationCheck, Revision,
};
pub use collection_store::{CollectionRecord, CollectionStore};
pub use disk_cache::{
    OpenedPersistentCache, PersistentCache, PersistentCacheConfig, PersistentCacheMedia,
};
pub use error::StorageError;
pub use inline::InlinePolicy;
pub use instant_body_store::{
    InstantBody, InstantBodyPage, InstantBodyStore, SnapshotObject, SnapshotObjectStore,
};
pub use instant_mark::{
    InstantDirectory, InstantLeaf, InstantMark, InstantMarks, MarkIds, MarkKind,
};
pub use leaf::{CurrentState, LeafBody, LeafEntry};
pub use lock::{ExclusiveGate, GroupLock, KeyLockState, LockType, SharedExclusiveLock};
pub use node::{
    IndexNode, InvalidNodeSizePolicy, LeafSize, Node, NodeBody, NodeLocks, NodeSizePolicy,
    NodeSizePolicyBuilder,
};
pub use node_store::{
    LeafEdit, LeafObservation, LeafObservationCheck, LoadedLeaf, NodeCut, NodePage, NodeReads,
    NodeStore,
};
pub use stale_view::{MonotonicFloor, ViewFloors, ViewRead};
pub use structural_intent::{
    MergeTarget, StructuralChange, StructuralIntent, StructuralIntentPhase,
};
pub use structural_intent_store::{StructuralIntentPage, StructuralIntentStore};
pub use timeline::{CurrentnessBarrier, Requirement, SequencePoint, StalenessCutoff, Timeline};
pub use tree_router::{LeafWalk, RoutedLeaf, RoutedLeafGroup, TreeRouter, WalkExtent};
pub use yield_request::{YieldRequest, YieldRequestStore, YieldRequests};
