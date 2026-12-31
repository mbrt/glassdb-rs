//! Reads the state of a marked object at an instant (ADR-126, ADR-133).
//!
//! The mark of the instant names the instant body that a change after the
//! instant kept. Without one, the current state holds the values at the
//! instant. A state can name holders, and the caller decides on which side of
//! the instant each one is.

use std::collections::BTreeMap;
use std::sync::Arc;

use glassdb_data::{
    CollectionAddress, CollectionId, CollectionName, InstantObject, NodeId, ObjectPath, TxId,
};
use glassdb_storage::{
    CollectionStore, InstantBody, InstantBodyStore, InstantMark, LeafBody, Node, NodeStore,
    Requirement, SharedExclusiveLock, StorageError, Timeline,
};

use crate::error::TransError;

/// Reads objects as they were at an instant whose identity committed.
#[derive(Clone)]
pub(crate) struct InstantReader {
    records: CollectionStore,
    nodes: NodeStore,
    bodies: InstantBodyStore,
    timeline: Timeline,
}

/// A loaded node, with its state at the instant.
pub(crate) struct InstantNode {
    node: Arc<Node>,
    is_marked: bool,
    kept: Option<Arc<InstantBody>>,
}

/// The state of a leaf at an instant.
pub(crate) struct InstantLeafView<'a> {
    pub(crate) high_key: Option<&'a [u8]>,
    pub(crate) right_sibling: Option<NodeId>,
    /// The entries, with their holders.
    pub(crate) leaf: &'a LeafBody,
}

/// The directory of a collection at an instant.
pub(crate) struct InstantDirectoryView {
    pub(crate) children: BTreeMap<CollectionName, CollectionId>,
    pub(crate) directory_lock: SharedExclusiveLock,
    /// The directory generation of the current record, if it still holds the
    /// directory at the instant.
    pub(crate) generation: Option<u64>,
}

impl InstantNode {
    /// Returns the current node.
    pub(crate) fn node(&self) -> &Node {
        &self.node
    }

    /// Returns the membership generation of the current node, if it still holds
    /// its values at the instant.
    pub(crate) fn generation(&self) -> Option<u64> {
        (self.is_marked && self.kept.is_none()).then(|| self.node.locks().membership_generation())
    }

    /// Returns the state of the leaf at the instant. A node without the mark of
    /// the instant has none, and also an index node that was not a leaf at the
    /// instant.
    pub(crate) fn at_instant(&self) -> Option<InstantLeafView<'_>> {
        if !self.is_marked {
            return None;
        }
        match self.kept.as_deref() {
            Some(InstantBody::Leaf(leaf)) => Some(InstantLeafView {
                high_key: leaf.high_key.as_deref(),
                right_sibling: leaf.right_sibling,
                leaf: &leaf.leaf,
            }),
            Some(InstantBody::Directory(_)) => None,
            None => Some(InstantLeafView {
                high_key: self.node.high_key(),
                right_sibling: self.node.right_sibling(),
                leaf: self.node.as_leaf()?,
            }),
        }
    }
}

impl InstantReader {
    pub(crate) fn new(
        records: CollectionStore,
        nodes: NodeStore,
        bodies: InstantBodyStore,
        timeline: Timeline,
    ) -> Self {
        Self {
            records,
            nodes,
            bodies,
            timeline,
        }
    }

    /// Loads the node at `path`, with its state at the instant of `instant`.
    pub(crate) async fn load_node(
        &self,
        path: &ObjectPath,
        instant: &TxId,
    ) -> Result<InstantNode, TransError> {
        // A cached node can miss the instant body of a change after the
        // instant.
        let observation = self
            .nodes
            .reads()
            .load_node_at_state(path, self.fresh())
            .await?;
        let node = observation.value().ok_or(StorageError::NotFound)?.clone();
        let mark = node.locks().marks().get(instant);
        let is_marked = mark.is_some();
        let kept = match mark.and_then(InstantMark::instant_body) {
            Some(sequence) => {
                let (collection, object) = node_object(path)?;
                Some(
                    self.load_body(collection, instant, object, sequence)
                        .await?,
                )
            }
            None => None,
        };
        Ok(InstantNode {
            node,
            is_marked,
            kept,
        })
    }

    /// Loads the directory of `collection` at the instant of `instant`. Returns
    /// `None` if its record does not have the mark of the instant.
    pub(crate) async fn load_directory(
        &self,
        collection: &CollectionAddress,
        instant: &TxId,
    ) -> Result<Option<InstantDirectoryView>, TransError> {
        // A cached record can miss the instant body of a change after the
        // instant.
        let (record, _) = self.records.load_record(collection, self.fresh()).await?;
        let Some(mark) = record.marks().get(instant) else {
            return Ok(None);
        };
        let Some(sequence) = mark.instant_body() else {
            return Ok(Some(InstantDirectoryView {
                children: record
                    .children()
                    .map(|(name, id)| (name.clone(), id))
                    .collect(),
                directory_lock: record.directory_lock().clone(),
                generation: Some(record.directory_generation()),
            }));
        };
        let body = self
            .load_body(collection, instant, InstantObject::Record, sequence)
            .await?;
        let InstantBody::Directory(directory) = body.as_ref() else {
            return Err(TransError::other(
                "an instant body of a record is not a directory",
            ));
        };
        Ok(Some(InstantDirectoryView {
            children: directory.children.clone(),
            directory_lock: directory.directory_lock.clone(),
            generation: None,
        }))
    }

    /// Loads the instant body of `object` of `collection` that the mark of
    /// `instant` names with `sequence`.
    async fn load_body(
        &self,
        collection: &CollectionAddress,
        instant: &TxId,
        object: InstantObject,
        sequence: u32,
    ) -> Result<Arc<InstantBody>, TransError> {
        let path = ObjectPath::InstantBody {
            collection: collection.clone(),
            instant: *instant,
            object,
            sequence,
        };
        Ok(self.bodies.read(path, self.fresh()).await?)
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a change after the instant, or a body that this
        // instance saw absent).
        Requirement::after(self.timeline.currentness_barrier())
    }
}

/// Returns the object that `path`, the path of a tree node, names, and its
/// collection.
pub(crate) fn node_object(
    path: &ObjectPath,
) -> Result<(&CollectionAddress, InstantObject), TransError> {
    match path {
        ObjectPath::TreeRoot { collection } => Ok((collection, InstantObject::Node(None))),
        ObjectPath::Node { collection, id } => Ok((collection, InstantObject::Node(Some(*id)))),
        _ => Err(TransError::other(format!("not a tree node: {path}"))),
    }
}
