//! The marks of backups and snapshots on a leaf or a collection record
//! (ADR-126, ADR-133).
//!
//! A mark names the instant identity and the copy identity of one backup or
//! snapshot. It has an effect only while the copy identity has no final status.
//! The first change of a marked object after the instant keeps the instant
//! body: the state of the object at the instant, in its own object. The mark
//! names the sequence number of that body.

use std::collections::BTreeMap;

use glassdb_data::{CollectionId, CollectionName, NodeId, TxId};
use glassdb_proto as pb;
use prost::Message;

use crate::error::StorageError;
use crate::leaf::LeafBody;
use crate::lock::SharedExclusiveLock;
use crate::wire_id::{decode_id, decode_optional_id};

/// The snapshots that can mark one object at the same time (ADR-133).
const MAX_SNAPSHOT_MARKS: usize = 4;

/// What takes the instant of a mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MarkKind {
    /// A backup of the database (ADR-126).
    Backup,
    /// A snapshot for the stale views of one database instance (ADR-133).
    Snapshot,
}

/// The identities that a mark names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct MarkIds {
    /// What takes the instant.
    pub kind: MarkKind,
    /// The identity whose commit is the instant.
    pub instant: TxId,
    /// The identity that stays pending while the state at the instant is read.
    pub copy: TxId,
}

/// The mark of a backup or a snapshot on one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstantMark {
    ids: MarkIds,
    instant_body: Option<u32>,
}

/// The marks of one object: at most one of a backup, and a few of snapshots.
/// Each one is independent of the others (ADR-133).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InstantMarks(Vec<InstantMark>);

/// The state of a leaf at an instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstantLeaf {
    /// The exclusive upper bound. `None` means +infinity.
    pub high_key: Option<Vec<u8>>,
    /// The right sibling. `None` means none.
    pub right_sibling: Option<NodeId>,
    /// The entries, with their holders.
    pub leaf: LeafBody,
}

/// The directory of a collection record at an instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstantDirectory {
    /// The child bindings.
    pub children: BTreeMap<CollectionName, CollectionId>,
    /// The holders of the directory lock.
    pub directory_lock: SharedExclusiveLock,
}

impl InstantMark {
    /// Creates a mark with the identities `ids` and no instant body.
    pub fn new(ids: MarkIds) -> Self {
        Self {
            ids,
            instant_body: None,
        }
    }

    /// Returns the identities that the mark names.
    pub fn ids(&self) -> &MarkIds {
        &self.ids
    }

    /// Returns the sequence number of the instant body, if a change after the
    /// instant kept one.
    pub fn instant_body(&self) -> Option<u32> {
        self.instant_body
    }

    fn to_pb(self) -> pb::InstantMark {
        pb::InstantMark {
            instant_identity: self.ids.instant.as_bytes().to_vec(),
            copy_identity: self.ids.copy.as_bytes().to_vec(),
            instant_body_sequence: self.instant_body,
            snapshot: self.ids.kind == MarkKind::Snapshot,
        }
    }

    fn from_pb(raw: pb::InstantMark) -> Result<Self, StorageError> {
        let instant = decode_id(
            &raw.instant_identity,
            "instant mark has an invalid instant identity",
        )?;
        let copy = decode_id(
            &raw.copy_identity,
            "instant mark has an invalid copy identity",
        )?;
        if instant == copy {
            return Err(StorageError::other(
                "instant mark has the same instant and copy identity",
            ));
        }
        let kind = if raw.snapshot {
            MarkKind::Snapshot
        } else {
            MarkKind::Backup
        };
        Ok(Self {
            ids: MarkIds {
                kind,
                instant,
                copy,
            },
            instant_body: raw.instant_body_sequence,
        })
    }
}

impl InstantMarks {
    /// Returns the marks.
    pub fn iter(&self) -> impl Iterator<Item = &InstantMark> {
        self.0.iter()
    }

    /// Reports whether the object has no mark.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the mark with the instant identity `instant`.
    pub fn get(&self, instant: &TxId) -> Option<&InstantMark> {
        self.0.iter().find(|mark| mark.ids.instant == *instant)
    }

    /// Puts `mark` on the object if it has room for it. Returns whether the
    /// object has a mark with this instant identity now. The caller removes the
    /// marks that have no effect first.
    #[must_use]
    pub fn install(&mut self, mark: InstantMark) -> bool {
        if self.get(&mark.ids.instant).is_some() {
            return true;
        }
        let of_kind = self
            .0
            .iter()
            .filter(|other| other.ids.kind == mark.ids.kind);
        let room = match mark.ids.kind {
            MarkKind::Backup => 1,
            MarkKind::Snapshot => MAX_SNAPSHOT_MARKS,
        };
        if of_kind.count() >= room {
            return false;
        }
        self.0.push(mark);
        true
    }

    /// Removes the mark with the instant identity `instant`. Returns whether
    /// it did.
    pub fn remove(&mut self, instant: &TxId) -> bool {
        let before = self.0.len();
        self.0.retain(|mark| mark.ids.instant != *instant);
        self.0.len() != before
    }

    /// Names the body at `sequence` as the instant body of the mark with the
    /// instant identity `instant`, unless that mark names one. Returns whether
    /// it named `sequence`.
    pub fn keep_instant_body(&mut self, instant: &TxId, sequence: u32) -> bool {
        match self.0.iter_mut().find(|mark| mark.ids.instant == *instant) {
            Some(mark) if mark.instant_body.is_none() => {
                mark.instant_body = Some(sequence);
                true
            }
            _ => false,
        }
    }

    /// Returns the marks without their instant bodies, for an object that does
    /// not have the bodies of this one.
    #[must_use]
    pub fn without_instant_bodies(&self) -> Self {
        Self(
            self.0
                .iter()
                .map(|mark| InstantMark::new(mark.ids))
                .collect(),
        )
    }

    pub(crate) fn to_pb(&self) -> Vec<pb::InstantMark> {
        self.0.iter().map(|mark| mark.to_pb()).collect()
    }

    pub(crate) fn from_pb(raw: Vec<pb::InstantMark>) -> Result<Self, StorageError> {
        let mut marks = Self::default();
        for raw in raw {
            let mark = InstantMark::from_pb(raw)?;
            if marks.get(&mark.ids.instant).is_some() || !marks.install(mark) {
                return Err(StorageError::other(
                    "an object has too many instant marks, or the same one twice",
                ));
            }
        }
        Ok(marks)
    }
}

impl InstantLeaf {
    /// Encodes the body of its object.
    pub fn encode(&self) -> Vec<u8> {
        pb::InstantLeaf {
            high_key: self.high_key.clone().unwrap_or_default(),
            right_sibling: self
                .right_sibling
                .map(|id| id.as_bytes().to_vec())
                .unwrap_or_default(),
            leaf: Some(self.leaf.to_pb()),
        }
        .encode_to_vec()
    }

    /// Decodes the body of its object.
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::InstantLeaf::decode(bytes)
            .map_err(|error| StorageError::other(format!("invalid instant leaf: {error}")))?;
        Ok(Self {
            high_key: (!raw.high_key.is_empty()).then_some(raw.high_key),
            right_sibling: decode_optional_id(
                &raw.right_sibling,
                "instant leaf has an invalid right-sibling ID",
            )?,
            leaf: LeafBody::from_pb(raw.leaf.unwrap_or_default())?,
        })
    }
}

impl InstantDirectory {
    /// Encodes the body of its object.
    pub fn encode(&self) -> Vec<u8> {
        pb::InstantDirectory {
            children: encode_children(&self.children),
            directory_lock: (!self.directory_lock.is_empty()).then(|| self.directory_lock.to_pb()),
        }
        .encode_to_vec()
    }

    /// Decodes the body of its object.
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::InstantDirectory::decode(bytes)
            .map_err(|error| StorageError::other(format!("invalid instant directory: {error}")))?;
        Ok(Self {
            children: decode_children(raw.children)?,
            directory_lock: SharedExclusiveLock::from_pb(raw.directory_lock)
                .map_err(|_| StorageError::other("instant directory has an invalid lock"))?,
        })
    }
}

/// Encodes child bindings in canonical raw-name order.
pub(crate) fn encode_children(
    children: &BTreeMap<CollectionName, CollectionId>,
) -> Vec<pb::CollectionDirectoryEntry> {
    children
        .iter()
        .map(|(name, id)| pb::CollectionDirectoryEntry {
            name: name.as_bytes().to_vec(),
            collection_id: id.as_bytes().to_vec(),
        })
        .collect()
}

/// Decodes child bindings, and rejects invalid names, the root ID, and
/// duplicate names.
pub(crate) fn decode_children(
    raw: Vec<pb::CollectionDirectoryEntry>,
) -> Result<BTreeMap<CollectionName, CollectionId>, StorageError> {
    let mut children = BTreeMap::new();
    for child in raw {
        let name = CollectionName::new(&child.name)
            .map_err(|_| StorageError::other("collection record contains an invalid child name"))?;
        let id: CollectionId = decode_id(
            &child.collection_id,
            "collection record contains an invalid child ID",
        )?;
        if id.is_root() {
            return Err(StorageError::other(
                "collection record binds a child to the reserved root ID",
            ));
        }
        if children.insert(name, id).is_some() {
            return Err(StorageError::other(
                "collection record contains a duplicate child name",
            ));
        }
    }
    Ok(children)
}
