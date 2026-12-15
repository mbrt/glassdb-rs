//! The mark of a backup on a leaf or a collection record (ADR-126).
//!
//! A mark names the instant identity and the copy identity of one backup. It
//! has an effect only while the copy identity has no final status. The first
//! change of a marked object after the backup instant keeps the instant body:
//! the state of the object at the instant, which the copy reads.

use std::collections::BTreeMap;

use glassdb_data::{CollectionId, CollectionName, NodeId, TxId};
use glassdb_proto as pb;

use crate::error::StorageError;
use crate::leaf::LeafBody;
use crate::lock::SharedExclusiveLock;
use crate::wire_id::{decode_id, decode_optional_id};

/// The mark of a backup on one object, with the instant body `B` that the
/// object keeps after the instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupMark<B> {
    instant: TxId,
    copy: TxId,
    instant_body: Option<B>,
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

/// A mark on a leaf.
pub type LeafMark = BackupMark<InstantLeaf>;

/// A mark on a collection record.
pub type RecordMark = BackupMark<InstantDirectory>;

impl<B> BackupMark<B> {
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

    /// Returns the state of the object at the instant, if a change after the
    /// instant kept it.
    pub fn instant_body(&self) -> Option<&B> {
        self.instant_body.as_ref()
    }

    /// Keeps `body` as the state at the instant, unless the mark already
    /// keeps one. Returns whether it kept `body`.
    pub fn keep(&mut self, body: B) -> bool {
        if self.instant_body.is_some() {
            return false;
        }
        self.instant_body = Some(body);
        true
    }

    /// Removes the instant body. The size checks of splits use the rest.
    pub(crate) fn without_instant_body(&self) -> Self {
        Self::new(self.instant, self.copy)
    }
}

impl InstantLeaf {
    fn to_pb(&self) -> pb::InstantLeaf {
        pb::InstantLeaf {
            high_key: self.high_key.clone().unwrap_or_default(),
            right_sibling: self
                .right_sibling
                .map(|id| id.as_bytes().to_vec())
                .unwrap_or_default(),
            leaf: Some(self.leaf.to_pb()),
        }
    }

    fn from_pb(raw: pb::InstantLeaf) -> Result<Self, StorageError> {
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
    fn to_pb(&self) -> pb::InstantDirectory {
        pb::InstantDirectory {
            children: encode_children(&self.children),
            directory_lock: (!self.directory_lock.is_empty()).then(|| self.directory_lock.to_pb()),
        }
    }

    fn from_pb(raw: pb::InstantDirectory) -> Result<Self, StorageError> {
        Ok(Self {
            children: decode_children(raw.children)?,
            directory_lock: SharedExclusiveLock::from_pb(raw.directory_lock)
                .map_err(|_| StorageError::other("instant directory has an invalid lock"))?,
        })
    }
}

impl LeafMark {
    pub(crate) fn to_pb(&self) -> pb::BackupMark {
        pb::BackupMark {
            instant_identity: self.instant.as_bytes().to_vec(),
            copy_identity: self.copy.as_bytes().to_vec(),
            instant_leaf: self.instant_body.as_ref().map(InstantLeaf::to_pb),
            instant_directory: None,
        }
    }

    pub(crate) fn from_pb(raw: Option<pb::BackupMark>) -> Result<Option<Self>, StorageError> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        let (instant, copy) = decode_identities(&raw)?;
        if raw.instant_directory.is_some() {
            return Err(StorageError::other(
                "leaf backup mark has an instant directory",
            ));
        }
        Ok(Some(Self {
            instant,
            copy,
            instant_body: raw.instant_leaf.map(InstantLeaf::from_pb).transpose()?,
        }))
    }
}

impl RecordMark {
    pub(crate) fn to_pb(&self) -> pb::BackupMark {
        pb::BackupMark {
            instant_identity: self.instant.as_bytes().to_vec(),
            copy_identity: self.copy.as_bytes().to_vec(),
            instant_leaf: None,
            instant_directory: self.instant_body.as_ref().map(InstantDirectory::to_pb),
        }
    }

    pub(crate) fn from_pb(raw: Option<pb::BackupMark>) -> Result<Option<Self>, StorageError> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        let (instant, copy) = decode_identities(&raw)?;
        if raw.instant_leaf.is_some() {
            return Err(StorageError::other(
                "collection backup mark has an instant leaf",
            ));
        }
        Ok(Some(Self {
            instant,
            copy,
            instant_body: raw
                .instant_directory
                .map(InstantDirectory::from_pb)
                .transpose()?,
        }))
    }
}

fn decode_identities(raw: &pb::BackupMark) -> Result<(TxId, TxId), StorageError> {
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
    Ok((instant, copy))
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
