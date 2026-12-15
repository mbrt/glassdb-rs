use std::sync::Arc;
use std::time::SystemTime;

use glassdb_data::{CollectionAddress, CollectionName, LeafRef, LogicalKey, NodeId, TxId};

use crate::cached_store::Observation;
use crate::lock::LockType;

/// The commit state of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxCommitStatus {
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

/// The normalized durable state of a transaction record, with an explicit
/// state for a missing record.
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
    /// Normalizes an optional persisted status. `None` is a missing record.
    pub fn from_status(status: Option<TxCommitStatus>) -> Self {
        match status {
            None => TxRecordState::Missing,
            Some(TxCommitStatus::Pending) => TxRecordState::Pending,
            Some(TxCommitStatus::Wounded) => TxRecordState::Wounded,
            Some(TxCommitStatus::BlindWounded) => TxRecordState::BlindWounded,
            Some(TxCommitStatus::Committed) => TxRecordState::Committed,
            Some(TxCommitStatus::Aborted) => TxRecordState::Aborted,
        }
    }

    /// Returns the normalized state represented by an exact observation.
    pub fn from_observation(observed: &Observation<TxRecord>) -> Self {
        Self::from_status(observed.value().map(|record| record.status))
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
    /// The instant identity of a backup whose instant the transaction is
    /// ordered after (ADR-126). `None` means none.
    pub after_instant: Option<TxId>,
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
            after_instant: None,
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
    /// The backup freeze of the record of `collection` (ADR-122).
    BackupFreeze {
        collection: CollectionAddress,
    },
    /// The leaf freezes on every leaf of `collection`, held by the freeze
    /// identity of a backup. One entry covers every leaf (ADR-122).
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
