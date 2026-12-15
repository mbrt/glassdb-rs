//! The mark of a backup on a leaf or a collection record (ADR-126).
//!
//! A mark names the instant identity and the copy identity of one backup. It
//! has an effect only while the copy identity has no final status. The first
//! change of a marked object after the backup instant keeps the instant body:
//! the state of the object at the instant, in its own object. The mark names
//! the sequence number of that body.

use std::collections::BTreeMap;

use glassdb_data::{CollectionId, CollectionName, NodeId, TxId};
use glassdb_proto as pb;
use prost::Message;

use crate::error::StorageError;
use crate::leaf::LeafBody;
use crate::lock::SharedExclusiveLock;
use crate::wire_id::{decode_id, decode_optional_id};

/// The mark of a backup on one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackupMark {
    instant: TxId,
    copy: TxId,
    instant_body: Option<u32>,
}

/// The state of a leaf at the backup instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstantLeaf {
    /// The exclusive upper bound. `None` means +infinity.
    pub high_key: Option<Vec<u8>>,
    /// The right sibling. `None` means none.
    pub right_sibling: Option<NodeId>,
    /// The entries, with their holders.
    pub leaf: LeafBody,
}

/// The directory of a collection record at the backup instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstantDirectory {
    /// The child bindings.
    pub children: BTreeMap<CollectionName, CollectionId>,
    /// The holders of the directory lock.
    pub directory_lock: SharedExclusiveLock,
}

impl BackupMark {
    /// Creates a mark of the backup with these identities and no instant body.
    pub fn new(instant: TxId, copy: TxId) -> Self {
        Self {
            instant,
            copy,
            instant_body: None,
        }
    }

    /// Returns the identity whose commit is the backup instant.
    pub fn instant(&self) -> &TxId {
        &self.instant
    }

    /// Returns the identity that stays pending while the backup copies.
    pub fn copy(&self) -> &TxId {
        &self.copy
    }

    /// Returns the sequence number of the instant body, if a change after the
    /// instant kept one.
    pub fn instant_body(&self) -> Option<u32> {
        self.instant_body
    }

    /// Names the body at `sequence` as the instant body, unless the mark names
    /// one. Returns whether it named `sequence`.
    pub fn keep(&mut self, sequence: u32) -> bool {
        if self.instant_body.is_some() {
            return false;
        }
        self.instant_body = Some(sequence);
        true
    }

    /// Returns the mark without its instant body, for an object that does not
    /// have the body of this one.
    pub(crate) fn without_instant_body(&self) -> Self {
        Self::new(self.instant, self.copy)
    }

    pub(crate) fn to_pb(self) -> pb::BackupMark {
        pb::BackupMark {
            instant_identity: self.instant.as_bytes().to_vec(),
            copy_identity: self.copy.as_bytes().to_vec(),
            instant_body_sequence: self.instant_body,
        }
    }

    pub(crate) fn from_pb(raw: Option<pb::BackupMark>) -> Result<Option<Self>, StorageError> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        let instant = decode_id(
            &raw.instant_identity,
            "backup mark has an invalid instant identity",
        )?;
        let copy = decode_id(
            &raw.copy_identity,
            "backup mark has an invalid copy identity",
        )?;
        if instant == copy {
            return Err(StorageError::other(
                "backup mark has the same instant and copy identity",
            ));
        }
        Ok(Some(Self {
            instant,
            copy,
            instant_body: raw.instant_body_sequence,
        }))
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
