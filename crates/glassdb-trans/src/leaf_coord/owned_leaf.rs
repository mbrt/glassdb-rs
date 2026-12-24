//! The leaf that one caller has for itself in a coordinator round.

use glassdb_data::ObjectPath;
use glassdb_storage::{LeafEdit, LeafObservation, Node, NodeStore, Requirement, StorageError};

use super::{StageDraft, StagedLeaf};

/// The loaded leaf of a caller of
/// [`LeafCoordinator::run_alone`](super::LeafCoordinator::run_alone), and the
/// only CAS that the caller can make on it.
///
/// Changes stay in memory until [`Self::publish`].
pub(crate) struct OwnedLeaf {
    nodes: NodeStore,
    edit: LeafEdit,
}

impl OwnedLeaf {
    pub(super) async fn load(
        nodes: NodeStore,
        path: &ObjectPath,
        requirement: Requirement,
    ) -> Result<Self, StorageError> {
        let edit = nodes.load_leaf(path, requirement).await?.into_edit();
        Ok(Self { nodes, edit })
    }

    /// Loads the leaf again with `requirement`, and drops the changes in
    /// memory.
    pub(crate) async fn reload(self, requirement: Requirement) -> Result<Self, StorageError> {
        Self::load(self.nodes, self.edit.path(), requirement).await
    }

    /// Returns the leaf with its changes in memory.
    pub(crate) fn node(&self) -> &Node {
        self.edit.node()
    }

    /// Returns the stored state that [`Self::publish`] expects.
    pub(crate) fn observation(&self) -> &LeafObservation {
        self.edit.observation()
    }

    /// Returns the entries and the node locks as a leaf to draft changes over.
    pub(crate) fn staged(&self) -> StagedLeaf {
        StagedLeaf::new(self.edit.entries(), self.edit.locks())
    }

    /// Applies a draft over [`Self::staged`] in memory.
    pub(crate) fn apply(&mut self, draft: StageDraft<'_>) {
        draft.apply_to(&mut self.edit);
    }

    /// Replaces the leaf with `node` in one CAS on the stored state that was
    /// loaded. Returns `false` if the CAS lost, and then it never lands. After
    /// an error, it can still land.
    pub(crate) async fn publish(self, node: &Node) -> Result<bool, StorageError> {
        let observation = self.edit.observation();
        let installed = self
            .nodes
            .store_node_at(observation.path(), node, observation)
            .await?;
        Ok(installed.is_some())
    }
}
