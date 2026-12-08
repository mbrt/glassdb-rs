use std::sync::Arc;
use std::time::SystemTime;

use glassdb_data::{CollectionAddress, CollectionName, LeafRef, LogicalKey, NodeId, TxId};

use crate::cached_store::Observation;
use crate::error::StorageError;
use crate::lock::LockType;

/// The commit state of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxCommitStatus {
    #[default]
    Unknown,
    Committed,
    Aborted,
    Pending,
    /// A wound that replaced a pending record. The identity never committed.
    Wounded,
    /// A wound that created the record at an empty path. The identity cannot
    /// commit after it, but it can have committed before: GC can have deleted
    /// that record (ADR-104).
    BlindWounded,
}

impl TxCommitStatus {
    /// Reports whether the transaction can still commit under this identity.
    pub fn is_final(self) -> bool {
        matches!(
            self,
            TxCommitStatus::Committed
                | TxCommitStatus::Aborted
                | TxCommitStatus::Wounded
                | TxCommitStatus::BlindWounded
        )
    }

    /// Reports whether the persisted status can no longer change.
    pub fn is_immutable(self) -> bool {
        matches!(self, TxCommitStatus::Committed | TxCommitStatus::Aborted)
    }
}

/// The normalized durable state of a transaction record.
///
/// Missing records are represented explicitly; [`TxCommitStatus::Unknown`] is
/// never a persisted state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxRecordState {
    Missing,
    Pending,
    Wounded,
    BlindWounded,
    Committed,
    Aborted,
}

/// The semantic relationship between two transaction-record states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxLifecycleRelation {
    /// Both sides describe the same semantic state.
    Same,
    /// The durable lifecycle permits advancing from the first state to the second.
    CanAdvance,
    /// Advancing would contradict an existing durable decision.
    Blocks,
    /// No write can make this change: a wound that creates the record is
    /// blind, and a wound that replaces a record is not.
    Invalid,
}

impl TxRecordState {
    /// Normalizes an optional persisted status, rejecting `Unknown`.
    pub fn try_from_status(status: Option<TxCommitStatus>) -> Result<Self, StorageError> {
        match status {
            None => Ok(TxRecordState::Missing),
            Some(TxCommitStatus::Pending) => Ok(TxRecordState::Pending),
            Some(TxCommitStatus::Wounded) => Ok(TxRecordState::Wounded),
            Some(TxCommitStatus::BlindWounded) => Ok(TxRecordState::BlindWounded),
            Some(TxCommitStatus::Committed) => Ok(TxRecordState::Committed),
            Some(TxCommitStatus::Aborted) => Ok(TxRecordState::Aborted),
            Some(TxCommitStatus::Unknown) => Err(StorageError::other(
                "unknown is not a persisted transaction status",
            )),
        }
    }

    /// Returns the normalized state represented by an exact observation.
    pub fn try_from_observation(observed: &Observation<TxRecord>) -> Result<Self, StorageError> {
        Self::try_from_status(observed.value().map(|record| record.status))
    }

    /// Relates this state to a desired durable state using the transaction
    /// lifecycle graph.
    pub fn relation_to(self, desired: TxRecordState) -> TxLifecycleRelation {
        if self == desired {
            return TxLifecycleRelation::Same;
        }
        match (self, desired) {
            (
                TxRecordState::Missing,
                TxRecordState::Pending
                | TxRecordState::BlindWounded
                | TxRecordState::Committed
                | TxRecordState::Aborted,
            )
            | (
                TxRecordState::Pending,
                TxRecordState::Wounded | TxRecordState::Committed | TxRecordState::Aborted,
            )
            | (TxRecordState::Wounded | TxRecordState::BlindWounded, TxRecordState::Aborted)
            | (TxRecordState::Committed | TxRecordState::Aborted, TxRecordState::Missing) => {
                TxLifecycleRelation::CanAdvance
            }
            (TxRecordState::Missing, TxRecordState::Wounded)
            | (TxRecordState::Pending, TxRecordState::BlindWounded) => TxLifecycleRelation::Invalid,
            _ => TxLifecycleRelation::Blocks,
        }
    }
}

/// The full contents of a transaction record.
#[derive(Debug, Clone)]
pub struct TxRecord {
    pub id: TxId,
    /// `None` means "use the current time when persisting".
    pub timestamp: Option<SystemTime>,
    pub status: TxCommitStatus,
    pub writes: Vec<TxWrite>,
    pub locks: Vec<TxLock>,
    pub collection_changes: Vec<TxCollectionChange>,
    pub prepared_collections: Vec<CollectionAddress>,
}

impl TxRecord {
    /// Creates an empty record for the given transaction.
    pub fn new(id: TxId, status: TxCommitStatus) -> Self {
        TxRecord {
            id,
            timestamp: None,
            status,
            writes: Vec::new(),
            locks: Vec::new(),
            collection_changes: Vec::new(),
            prepared_collections: Vec::new(),
        }
    }
}

/// One direct-child directory mutation committed by a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxCollectionChange {
    pub parent: CollectionAddress,
    pub name: CollectionName,
    pub collection: CollectionAddress,
    pub op: TxCollectionOp,
}

/// The effect a transaction applies to one direct-child binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxCollectionOp {
    Create,
    Drop,
}

/// A single write within a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxWrite {
    pub key: LogicalKey,
    pub value: Arc<[u8]>,
    pub deleted: bool,
}

/// One recovery-manifest entry for a transaction lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxLock {
    Key {
        key: LogicalKey,
        typ: LockType,
    },
    Membership {
        leaf: LeafRef,
        typ: LockType,
    },
    Directory {
        collection: CollectionAddress,
        typ: LockType,
    },
    TopologyParticipant {
        collection: CollectionAddress,
    },
    /// The structural gate of the node `node` of `collection`, or of its root
    /// when `node` is `None` (ADR-117).
    StructuralGate {
        collection: CollectionAddress,
        node: Option<NodeId>,
    },
    /// The backup freeze of the record of `collection` (ADR-120).
    BackupFreeze {
        collection: CollectionAddress,
    },
    /// The leaf freezes on every leaf of `collection`, held by the freeze
    /// identity of a backup. One entry covers every leaf (ADR-120).
    LeafFreezes {
        collection: CollectionAddress,
    },
}

impl TxLock {
    /// Returns the lock type recorded for this recovery-manifest entry.
    pub fn typ(&self) -> LockType {
        match self {
            TxLock::Key { typ, .. }
            | TxLock::Membership { typ, .. }
            | TxLock::Directory { typ, .. } => *typ,
            TxLock::TopologyParticipant { .. }
            | TxLock::StructuralGate { .. }
            | TxLock::BackupFreeze { .. }
            | TxLock::LeafFreezes { .. } => LockType::Write,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_relation_defines_the_complete_state_graph() {
        use TxLifecycleRelation::{Blocks, CanAdvance, Invalid, Same};
        use TxRecordState::{Aborted, BlindWounded, Committed, Missing, Pending, Wounded};

        let states = [Missing, Pending, Wounded, BlindWounded, Committed, Aborted];
        let advances = [
            (Missing, Pending),
            (Missing, BlindWounded),
            (Missing, Committed),
            (Missing, Aborted),
            (Pending, Wounded),
            (Pending, Committed),
            (Pending, Aborted),
            (Wounded, Aborted),
            (BlindWounded, Aborted),
            (Committed, Missing),
            (Aborted, Missing),
        ];
        let invalid = [(Missing, Wounded), (Pending, BlindWounded)];

        for current in states {
            for desired in states {
                let expected = if current == desired {
                    Same
                } else if advances.contains(&(current, desired)) {
                    CanAdvance
                } else if invalid.contains(&(current, desired)) {
                    Invalid
                } else {
                    Blocks
                };
                assert_eq!(current.relation_to(desired), expected);
            }
        }
    }
}
