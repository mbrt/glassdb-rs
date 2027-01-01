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
    CollectionRecord, CollectionStore, InstantBody, InstantBodyStore, LeafBody, Node, NodeStore,
    Observation, Requirement, SharedExclusiveLock, StorageError, Timeline,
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
    node: Observation<Node>,
    /// `None` for a node without the mark of the instant.
    state: Option<InstantState<Node>>,
}

/// The state of an object of type `V` at an instant.
pub(crate) enum InstantState<V> {
    /// The current object at the load still holds its values at the instant.
    Current(Observation<V>),
    /// A change after the instant kept them in the instant body at `path`.
    Body {
        path: ObjectPath,
        body: Arc<InstantBody>,
    },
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
}

impl InstantNode {
    /// Returns the current node.
    pub(crate) fn node(&self) -> &Node {
        self.node.value().expect("a loaded node exists")
    }

    /// Returns the state of the node at the instant. A node without the mark of
    /// the instant has none.
    pub(crate) fn state(&self) -> Option<&InstantState<Node>> {
        self.state.as_ref()
    }

    /// Returns the state of the leaf at the instant. A node without the mark of
    /// the instant has none, and also an index node that was not a leaf at the
    /// instant.
    pub(crate) fn at_instant(&self) -> Option<InstantLeafView<'_>> {
        self.state.as_ref()?.leaf()
    }
}

impl InstantState<Node> {
    /// Returns the state of the leaf, or `None` for an index node.
    pub(crate) fn leaf(&self) -> Option<InstantLeafView<'_>> {
        match self {
            Self::Current(node) => {
                let node = node.value()?;
                Some(InstantLeafView {
                    high_key: node.high_key(),
                    right_sibling: node.right_sibling(),
                    leaf: node.as_leaf()?,
                })
            }
            Self::Body { body, .. } => match body.as_ref() {
                InstantBody::Leaf(leaf) => Some(InstantLeafView {
                    high_key: leaf.high_key.as_deref(),
                    right_sibling: leaf.right_sibling,
                    leaf: &leaf.leaf,
                }),
                InstantBody::Directory(_) => None,
            },
        }
    }
}

impl InstantState<CollectionRecord> {
    /// Returns the directory.
    pub(crate) fn directory(&self) -> Option<InstantDirectoryView> {
        match self {
            Self::Current(record) => {
                let record = record.value()?;
                let children = record.children().map(|(name, id)| (name.clone(), id));
                Some(InstantDirectoryView {
                    children: children.collect(),
                    directory_lock: record.directory_lock().clone(),
                })
            }
            Self::Body { body, .. } => match body.as_ref() {
                InstantBody::Directory(directory) => Some(InstantDirectoryView {
                    children: directory.children.clone(),
                    directory_lock: directory.directory_lock.clone(),
                }),
                InstantBody::Leaf(_) => None,
            },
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
        let observed = self
            .nodes
            .reads()
            .load_node_at_state(path, self.fresh())
            .await?;
        let node = observed.value().ok_or(StorageError::NotFound)?;
        let state = match node.locks().marks().get(instant) {
            None => None,
            Some(mark) => Some(match mark.instant_body() {
                None => InstantState::Current(observed.clone()),
                Some(sequence) => {
                    let (collection, object) = node_object(path)?;
                    self.load_body(collection, instant, object, sequence)
                        .await?
                }
            }),
        };
        Ok(InstantNode {
            node: observed,
            state,
        })
    }

    /// Loads the directory of `collection` at the instant of `instant`. Returns
    /// `None` if its record does not have the mark of the instant.
    pub(crate) async fn load_directory(
        &self,
        collection: &CollectionAddress,
        instant: &TxId,
    ) -> Result<Option<InstantState<CollectionRecord>>, TransError> {
        // A cached record can miss the instant body of a change after the
        // instant.
        let observed = self
            .records
            .load_record_state(collection, self.fresh())
            .await?;
        let record = observed.value().ok_or(StorageError::NotFound)?;
        let Some(mark) = record.marks().get(instant) else {
            return Ok(None);
        };
        Ok(Some(match mark.instant_body() {
            None => InstantState::Current(observed),
            Some(sequence) => {
                self.load_body(collection, instant, InstantObject::Record, sequence)
                    .await?
            }
        }))
    }

    /// Loads the instant body of `object` of `collection` that the mark of
    /// `instant` names with `sequence`.
    async fn load_body<V>(
        &self,
        collection: &CollectionAddress,
        instant: &TxId,
        object: InstantObject,
        sequence: u32,
    ) -> Result<InstantState<V>, TransError> {
        let path = ObjectPath::InstantBody {
            collection: collection.clone(),
            instant: *instant,
            object,
            sequence,
        };
        // A mark names a body only after its create.
        let body = self.bodies.read(path.clone(), self.fresh()).await?;
        let body =
            body.ok_or_else(|| StorageError::other("a mark names an instant body that is gone"))?;
        Ok(InstantState::Body { path, body })
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a change after the instant, or a body that this
        // instance saw absent).
        Requirement::after(self.timeline.currentness_barrier())
    }
}

/// Returns the object that `path`, the path of a tree node, names, and its
/// collection.
pub(super) fn node_object(
    path: &ObjectPath,
) -> Result<(&CollectionAddress, InstantObject), TransError> {
    match path {
        ObjectPath::TreeRoot { collection } => Ok((collection, InstantObject::Node(None))),
        ObjectPath::Node { collection, id } => Ok((collection, InstantObject::Node(Some(*id)))),
        _ => Err(TransError::other(format!("not a tree node: {path}"))),
    }
}
