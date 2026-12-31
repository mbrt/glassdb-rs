//! Typed persistence for B-link tree nodes.
//!
//! Tree roots (`_r`) and standalone nodes (`_n/<node-id>`) are the coordination
//! units. Mutations use create-if-absent, revision-conditional replace,
//! or exact-revision deletion (ADR-023/ADR-031/ADR-042), all through the decoded
//! [`CachedStore`].

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb_backend as backend;
use glassdb_data::{CollectionAddress, NodeId, ObjectPath, TxId};

use crate::cached_store::{
    CachedStore, CasResult, CasRetries, Codec, CutSearch, Decision, Fenced, Observation,
    ObservationCheck, Requirement, Sequenced,
};
use crate::error::StorageError;
use crate::leaf::LeafBody;
use crate::lock::LockType;
use crate::node::{Node, NodeLocks};
use crate::stale_view::{MonotonicFloor, ViewRead};

mod cut;
mod parts;

pub use cut::NodeCut;
use parts::LeafParts;

const NODE_LIST_PAGE_SIZE: usize = 128;

/// Reads and compare-and-swaps B-link nodes.
#[derive(Clone)]
pub struct NodeStore {
    nodes: crate::cached_store::TypedCachedStore<Node>,
    parallelism: NonZeroUsize,
    reads: NodeReads,
}

/// Reads B-link nodes, and never writes them. Routing reads through it.
///
/// For a stale read-only transaction of a stale view, it reads each leaf at
/// the floor of the view when the decoded cache has a state that covers the
/// floor, and marks each leaf that it reads, so that the cache keeps the
/// earlier states of the leaf (ADR-103). It reads index nodes at their latest
/// state.
#[derive(Clone)]
pub struct NodeReads {
    nodes: crate::cached_store::TypedCachedStore<Node>,
    view: Option<ViewRead>,
}

/// One bounded page of standalone node observations.
pub struct NodePage {
    pub nodes: Vec<(NodeId, Observation<Node>)>,
    pub next: Option<backend::ListCursor>,
}

/// A B-link leaf loaded for one coordination round.
pub struct LoadedLeaf {
    edit: LeafEdit,
}

/// A leaf mutation bound to the exact node state it will compare-and-swap.
pub struct LeafEdit {
    observation: LeafObservation,
    node: Node,
}

/// The exact node state from which a leaf was decoded.
pub type LeafObservation = Observation<Node>;

/// The outcome of checking a retained leaf observation.
pub type LeafObservationCheck = ObservationCheck<Node>;

impl LoadedLeaf {
    /// Returns the object path of this loaded leaf.
    pub fn path(&self) -> &ObjectPath {
        self.edit.path()
    }

    /// Returns the complete node carrying this leaf's entries and coordination.
    pub fn node(&self) -> &Node {
        self.edit.node()
    }

    /// Returns the loaded leaf entries.
    pub fn entries(&self) -> &LeafBody {
        self.edit.entries()
    }

    /// Returns the loaded node-level coordination state.
    pub fn locks(&self) -> &NodeLocks {
        self.edit.locks()
    }

    /// Returns the exact observation from which this leaf was loaded.
    pub fn observation(&self) -> &LeafObservation {
        self.edit.observation()
    }

    /// Reports whether this loaded leaf still covers `key` below its high-key.
    /// A `false` result means a split moved `key` to a right
    /// sibling after the key was routed here, so a caller must re-descend.
    pub fn covers(&self, key: &[u8]) -> bool {
        self.edit.covers(key)
    }

    /// Converts this loaded leaf into an observation-bound mutation.
    pub fn into_edit(self) -> LeafEdit {
        self.edit
    }
}

impl LeafEdit {
    /// Returns the immutable object path to which this edit is bound.
    pub fn path(&self) -> &ObjectPath {
        self.observation.path()
    }

    /// Returns the complete node carrying this edit's topology and contents.
    pub fn node(&self) -> &Node {
        &self.node
    }

    /// Returns the staged leaf entries.
    pub fn entries(&self) -> &LeafBody {
        self.node
            .as_leaf()
            .expect("LeafEdit is always created from a leaf node")
    }

    /// Replaces the staged leaf entries without changing topology.
    pub fn set_entries(&mut self, entries: LeafBody) {
        self.node
            .set_leaf(entries)
            .expect("LeafEdit is always created from a leaf node");
    }

    /// Returns the staged node-level coordination state.
    pub fn locks(&self) -> &NodeLocks {
        self.node.locks()
    }

    /// Replaces the staged node-level coordination state without changing topology.
    pub fn set_locks(&mut self, locks: NodeLocks) {
        self.node.set_locks(locks);
    }

    /// Returns the exact observation against which this edit will commit.
    pub fn observation(&self) -> &LeafObservation {
        &self.observation
    }

    /// Reports whether this edited leaf still covers `key`.
    pub fn covers(&self, key: &[u8]) -> bool {
        self.node.covers(key)
    }
}

impl Codec for Node {
    type Value = Node;
    type Parts = LeafParts;

    fn decode(_path: &ObjectPath, body: &[u8]) -> Result<Self::Value, StorageError> {
        Node::decode(body)
    }

    fn encode(_path: &ObjectPath, node: &Self::Value) -> Result<Vec<u8>, StorageError> {
        Ok(node.encode())
    }

    fn size(node: &Self::Value) -> usize {
        node.encoded_len()
    }

    fn accepts(path: &ObjectPath) -> bool {
        matches!(path, ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. })
    }

    fn name() -> &'static str {
        "node"
    }
}

impl NodeReads {
    /// Returns the reads of one stale read-only transaction of a stale view
    /// over the nodes of `store` (ADR-103).
    pub fn for_view(store: &NodeStore, view: ViewRead) -> Self {
        Self {
            nodes: store.nodes.clone(),
            view: Some(view),
        }
    }

    /// Captures a currentness barrier after the node observations made so far.
    pub(crate) fn currentness_barrier(&self) -> crate::CurrentnessBarrier {
        self.nodes.currentness_barrier()
    }

    /// Loads the fixed tree root's exact observation, including absence.
    pub async fn load_root_state(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<LeafObservation, StorageError> {
        self.load_node_at_state(
            &ObjectPath::TreeRoot {
                collection: collection.clone(),
            },
            requirement,
        )
        .await
    }

    /// Loads an exact `_r` or `_n/<node-id>` node observation, including absence.
    pub async fn load_node_at_state(
        &self,
        path: &ObjectPath,
        requirement: Requirement,
    ) -> Result<LeafObservation, StorageError> {
        validate_node_path(path)?;
        let Some(view) = self.view else {
            return self.nodes.read(path, requirement).await;
        };
        let observed = match view.point() {
            Some(point) => self.nodes.read_at(path, requirement, point).await?,
            None => self.nodes.read(path, requirement).await?,
        };
        match observed.value() {
            Some(node) if node.as_leaf().is_some() => self.nodes.keep_earlier_states(path),
            // A split turns the tree root into an index node in place. Its
            // index states need no earlier states.
            Some(_) if matches!(path, ObjectPath::TreeRoot { .. }) => {
                self.nodes.drop_earlier_states(path)
            }
            _ => {}
        }
        Ok(observed)
    }

    /// Loads the non-root node's exact observation.
    pub async fn load_node_state(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
        requirement: Requirement,
    ) -> Result<LeafObservation, StorageError> {
        let path = ObjectPath::Node {
            collection: collection.clone(),
            id: *id,
        };
        let observed = self.load_node_at_state(&path, requirement).await?;
        if observed.is_absent() {
            return Err(StorageError::NotFound);
        }
        Ok(observed)
    }
}

impl From<NodeStore> for NodeReads {
    fn from(store: NodeStore) -> Self {
        store.reads
    }
}

impl NodeStore {
    /// Creates an empty tree root of `collection` directly on `backend` if
    /// the path is empty, and checks that a present root decodes. It needs no
    /// store. Like every create, it starts at a random node sequence
    /// (ADR-109).
    pub async fn ensure_root_on<B>(
        backend: &B,
        collection: &CollectionAddress,
    ) -> Result<(), StorageError>
    where
        B: backend::Backend + ?Sized,
    {
        let path = ObjectPath::TreeRoot {
            collection: collection.clone(),
        }
        .to_string();
        match backend
            .write_if_not_exists(&path, Node::leaf(LeafBody::new()).created().encode())
            .await
        {
            Ok(_) => Ok(()),
            Err(backend::BackendError::Precondition) => {
                Node::decode(&backend.read(&path).await?.contents)?;
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Creates a node store that reads and compare-and-swaps through `objects`.
    pub fn new(objects: CachedStore, parallelism: NonZeroUsize) -> Self {
        let nodes = objects.typed();
        Self {
            reads: NodeReads {
                nodes: nodes.clone(),
                view: None,
            },
            nodes,
            parallelism,
        }
    }

    /// Checks whether a retained leaf observation satisfies `requirement`.
    pub async fn check_leaf_current(
        &self,
        observed: &LeafObservation,
        requirement: Requirement,
    ) -> Result<LeafObservationCheck, StorageError> {
        self.nodes.check_current(observed, requirement).await
    }

    /// Checks retained leaf observations against `requirement` with bounded
    /// work on distinct paths.
    pub async fn check_leaves_current(
        &self,
        observations: &[LeafObservation],
        requirement: Requirement,
    ) -> Vec<Result<LeafObservationCheck, StorageError>> {
        self.nodes
            .check_many_current(observations, requirement, self.parallelism)
            .await
    }

    /// Starts a cut search on the timeline of the node cache (ADR-097).
    pub fn cut_search(&self) -> CutSearch {
        self.nodes.cut_search()
    }

    /// Starts to collect the leaf states of a cut search, for the stale view
    /// of `floor` if there is one.
    pub fn cut<'a>(&'a self, floor: Option<&'a MonotonicFloor>) -> NodeCut<'a> {
        NodeCut::new(self, floor)
    }

    /// Returns the cached states of the recent leaves of the stale view of
    /// `floor` (ADR-113), without backend I/O.
    pub fn recent_leaves(
        &self,
        floor: &MonotonicFloor,
    ) -> Result<Vec<LeafObservation>, StorageError> {
        let mut leaves = Vec::new();
        for path in floor.recent_leaves() {
            if let Some(cached) = self.nodes.peek(path)?
                && cached.exists()
            {
                leaves.push(cached);
            }
        }
        Ok(leaves)
    }

    /// Adds `paths` to the recent leaves of the stale view of `floor`
    /// (ADR-113).
    pub fn add_recent_leaves<'a>(
        &self,
        floor: &MonotonicFloor,
        paths: impl IntoIterator<Item = &'a ObjectPath>,
    ) {
        floor.add_recent_leaves(paths, self.parallelism);
    }

    /// Returns the reads of this store, which never write.
    pub fn reads(&self) -> &NodeReads {
        &self.reads
    }

    /// Loads an existing node at an exact `_r` or `_n/<node-id>` path.
    pub async fn load_node_at(
        &self,
        path: &ObjectPath,
        requirement: Requirement,
    ) -> Result<(Node, LeafObservation), StorageError> {
        let observed = self.reads.load_node_at_state(path, requirement).await?;
        let node = observed
            .value()
            .map(|node| node.as_ref().clone())
            .ok_or(StorageError::NotFound)?;
        Ok((node, observed))
    }

    /// Loads the non-root node named `id` (`{prefix}/_n/<node-id>`, ADR-031). A
    /// [`StorageError::NotFound`] means the node is missing — a dangling child or
    /// right-sibling reference, which a descent surfaces rather than silently
    /// skips.
    pub async fn load_node(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
        requirement: Requirement,
    ) -> Result<(Node, LeafObservation), StorageError> {
        let observation = self
            .reads
            .load_node_state(collection, id, requirement)
            .await?;
        let node = observation
            .value()
            .expect("load_node_state rejects absence")
            .as_ref()
            .clone();
        Ok((node, observation))
    }

    /// Compare-and-swaps the non-root node named `id`. `expected = None` means
    /// create-if-absent (a freshly split-out sibling). Returns `false` on a
    /// precondition miss, `true` on success.
    pub async fn store_node(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
        node: &Node,
        expected: Option<&LeafObservation>,
    ) -> Result<bool, StorageError> {
        let path = ObjectPath::Node {
            collection: collection.clone(),
            id: *id,
        };
        let res = match expected {
            Some(observed) if observed.path() == &path => {
                debug_assert!(no_key_lock_outlives_membership(observed, node));
                let node = following(observed, node.clone())?;
                self.nodes.replace(observed, Arc::new(node)).await
            }
            Some(_) => return Err(StorageError::other("node observation path changed")),
            None => {
                self.nodes
                    .create(path, None, Arc::new(node.clone().created()))
                    .await
            }
        };
        match res {
            Ok(CasResult::Applied(_)) => Ok(true),
            Ok(CasResult::Rejected) | Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Compare-and-swaps an exact `_r` or `_n/<node-id>` node path, reporting the
    /// observation of the state it installed, or `None` on a lost CAS.
    ///
    /// Callers that go on to mutate the node need that observation rather than a
    /// re-read: it is the only state that pairs the body they wrote with the
    /// revision they wrote it at.
    pub async fn store_node_at(
        &self,
        path: &ObjectPath,
        node: &Node,
        expected: &LeafObservation,
    ) -> Result<Option<LeafObservation>, StorageError> {
        validate_node_path(path)?;
        if expected.path() != path {
            return Err(StorageError::other("node observation path changed"));
        }
        debug_assert!(no_key_lock_outlives_membership(expected, node));
        let node = following(expected, node.clone())?;
        match self.nodes.replace(expected, Arc::new(node)).await {
            Ok(CasResult::Applied(receipt)) => Ok(Some(receipt.into_installed())),
            Ok(CasResult::Rejected) | Err(StorageError::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Changes the `_r` or `_n/<node-id>` node at `path` with one writer until
    /// `decide` gives a result: the step loads the node, `decide` changes a
    /// copy of it, and a [`Decision::Write`] lands with a CAS on the loaded
    /// state.
    ///
    /// The first load is at [`Requirement::ANY`], so a cached state costs no
    /// backend call, and so is each load after a CAS. A CAS that loses loads
    /// the node again. A [`Decision::Done`] and a missing node need a state
    /// that satisfies `proof`, so the step loads again at `proof` when the
    /// loaded state does not satisfy it. [`Decision::Reload`] and
    /// [`Decision::Wait`] set the requirement of the next load. A landed CAS proves its own premise, because the CAS
    /// rejects a stale state. Give `proof` from the observation or the event
    /// that the decision depends on, for example a barrier captured after the
    /// read that shows the premise. Use [`Requirement::ANY`] only when this
    /// cache already holds a state that is as new as the premise, for example
    /// because this caller wrote it.
    ///
    /// Each CAS that comes back in doubt is fenced before the convergence
    /// decides again (ADR-117), so `decide` must give the same result on a
    /// state that its own CAS changed, for example "already held". Returns
    /// [`Fenced::InDoubt`] when the fence of a CAS is in doubt too, so that CAS
    /// can still land. A caller whose CAS adds a holder must then keep its
    /// owner pinned. Any other error comes from a read or from `decide`, and
    /// no CAS of the convergence can land after it.
    pub async fn converge<T, E, F, Fut>(
        &self,
        path: &ObjectPath,
        proof: Requirement,
        retries: CasRetries,
        mut decide: F,
    ) -> Result<Fenced<Node, T>, E>
    where
        E: From<StorageError>,
        F: FnMut(Node, LeafObservation) -> Fut,
        Fut: Future<Output = Result<Decision<Node, T>, E>>,
    {
        validate_node_path(path)?;
        self.nodes
            .converge_fenced(path.clone(), proof, retries, |node, observation| {
                let decided = decide(node, observation.clone());
                async move {
                    let decision = decided.await?;
                    if let Decision::Write(node, _) | Decision::Advance(node) = &decision {
                        debug_assert!(no_key_lock_outlives_membership(&observation, node));
                    }
                    Ok(decision)
                }
            })
            .await
    }

    /// Deletes the exact observed `_r` or `_n/<node-id>` node, converging if it
    /// is missing.
    pub async fn delete_node(&self, expected: &Observation<Node>) -> Result<(), StorageError> {
        self.nodes.delete(expected).await?;
        Ok(())
    }

    /// Deletes the node of `observed`, or its current state if another writer
    /// changed it, and returns whether the node existed.
    ///
    /// The caller must prove two things: that no reader can reach the node,
    /// so the current state is safe to delete, and that other writers change
    /// it a bounded number of times, so the loop ends.
    pub async fn delete_current_node(
        &self,
        mut observed: LeafObservation,
    ) -> Result<bool, StorageError> {
        while observed.exists() {
            match self.delete_node(&observed).await {
                Ok(()) => return Ok(true),
                // Another writer changed the node after this instance cached
                // it.
                Err(StorageError::Precondition) => {}
                Err(error) => return Err(error),
            }
            // Proof for a missing node: shared local knowledge (same cache).
            // The rejected delete removed the old state from the cache, so an
            // absence comes from a read or a delete after the rejection.
            observed = self
                .reads()
                .load_node_at_state(observed.path(), Requirement::ANY)
                .await?;
        }
        Ok(false)
    }

    /// Lists observed standalone nodes under one collection-ID prefix
    /// prefix, including temporarily unreachable structural nodes.
    ///
    /// Uses the same body requirements and absence rules as [`Self::scan_nodes`].
    pub async fn list_nodes(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Vec<(NodeId, Observation<Node>)>, StorageError> {
        let mut cursor = None;
        let mut nodes = Vec::new();
        loop {
            let page = self
                .scan_nodes(collection, cursor.as_ref(), requirement)
                .await?;
            nodes.extend(page.nodes);
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(nodes),
            }
        }
    }

    /// Lists the identities of the standalone nodes under one collection,
    /// including unreachable structural nodes. It reads no node body. The
    /// listing is not a snapshot, and a listed node can be gone.
    pub async fn list_node_ids(
        &self,
        collection: &CollectionAddress,
    ) -> Result<Vec<NodeId>, StorageError> {
        let list_prefix = ObjectPath::nodes_prefix(collection);
        let limit = backend::ListLimit::new(NODE_LIST_PAGE_SIZE).unwrap();
        let mut cursor = None;
        let mut ids = Vec::new();
        loop {
            let page = self
                .nodes
                .list(&list_prefix, cursor.as_ref(), limit)
                .await?;
            for path in page.objects {
                match path.object_path() {
                    ObjectPath::Node {
                        collection: listed,
                        id,
                    } if listed == collection => ids.push(*id),
                    _ => {
                        return Err(StorageError::other(
                            "node listing returned a path of another object",
                        ));
                    }
                }
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(ids),
            }
        }
    }

    /// Reads one page of standalone nodes, including unreachable structural nodes.
    ///
    /// Listing names does not validate their bodies. A present body can come
    /// from the cache. A listed node that the cache shows as absent is read
    /// again under `requirement`, and the page omits it only if that read
    /// finds it absent too. With `ANY`, a cached absence can therefore omit a
    /// listed node. Callers must justify that omission from publication and
    /// lifecycle rules. Pages are not a snapshot.
    pub async fn scan_nodes(
        &self,
        collection: &CollectionAddress,
        cursor: Option<&backend::ListCursor>,
        requirement: Requirement,
    ) -> Result<NodePage, StorageError> {
        let list_prefix = ObjectPath::nodes_prefix(collection);
        let limit = backend::ListLimit::new(NODE_LIST_PAGE_SIZE).unwrap();
        let page = self.nodes.list(&list_prefix, cursor, limit).await?;
        let mut nodes = Vec::new();
        for path in page.objects {
            let ObjectPath::Node {
                collection: listed_collection,
                id,
            } = path.object_path()
            else {
                return Err(StorageError::other("node listing returned a non-node path"));
            };
            if listed_collection != collection {
                return Err(StorageError::other(
                    "node listing returned a different collection",
                ));
            }
            let id = *id;
            // A listing gives candidates, not absence.
            let mut observed = self.nodes.read(path.clone(), Requirement::ANY).await?;
            if !observed.exists() {
                observed = self.nodes.read(path, requirement).await?;
            }
            if observed.exists() {
                nodes.push((id, observed));
            }
        }
        Ok(NodePage {
            nodes,
            next: page.next,
        })
    }

    /// Loads the leaf node at `_r` or `_n/<node-id>`.
    pub async fn load_leaf(
        &self,
        path: &ObjectPath,
        requirement: Requirement,
    ) -> Result<LoadedLeaf, StorageError> {
        validate_node_path(path)?;
        let observed = self.nodes.read(path, requirement).await?;
        match observed.value() {
            Some(node) => {
                let node = node.as_ref().clone();
                node.as_leaf().ok_or(StorageError::Precondition)?;
                Ok(LoadedLeaf {
                    edit: LeafEdit {
                        observation: observed,
                        node,
                    },
                })
            }
            None => Err(StorageError::NotFound),
        }
    }

    /// Compare-and-swaps a leaf edit, retaining proof of the successful mutation.
    pub async fn commit_leaf(&self, edit: LeafEdit) -> Result<CasResult<Node>, StorageError> {
        let LeafEdit { observation, node } = edit;
        debug_assert!(no_key_lock_outlives_membership(&observation, &node));
        let node = following(&observation, node)?;
        let result = self.nodes.replace(&observation, Arc::new(node)).await;
        match result {
            Ok(result) => Ok(result),
            Err(StorageError::NotFound) => Ok(CasResult::Rejected),
            Err(error) => Err(error),
        }
    }

    /// Loads the fixed tree root under `prefix`.
    pub async fn load_root(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<(Node, LeafObservation), StorageError> {
        self.load_node_at(
            &ObjectPath::TreeRoot {
                collection: collection.clone(),
            },
            requirement,
        )
        .await
    }

    /// Compare-and-swaps the fixed tree root.
    pub async fn store_root(
        &self,
        collection: &CollectionAddress,
        root: &Node,
        expected: &LeafObservation,
    ) -> Result<bool, StorageError> {
        Ok(self
            .store_node_at(
                &ObjectPath::TreeRoot {
                    collection: collection.clone(),
                },
                root,
                expected,
            )
            .await?
            .is_some())
    }

    /// Creates the fixed tree root if absent.
    pub async fn create_root(
        &self,
        collection: &CollectionAddress,
        root: &Node,
    ) -> Result<bool, StorageError> {
        let path = ObjectPath::TreeRoot {
            collection: collection.clone(),
        };
        match self
            .nodes
            .create(path, None, Arc::new(root.clone().created()))
            .await
        {
            Ok(CasResult::Applied(_)) => Ok(true),
            Ok(CasResult::Rejected) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

/// Returns `node` as the change that follows the observed state, so that the
/// replace never restores an earlier state of the node (ADR-105).
fn following(expected: &LeafObservation, node: Node) -> Result<Node, StorageError> {
    let current = expected
        .value()
        .ok_or_else(|| StorageError::other("a node replace needs an observed node"))?;
    Ok(node.following(current))
}

/// Tells whether no holder left the membership write lock of the replaced node
/// while it still holds a write lock or create lock in the new leaf.
///
/// Range scans decide the key membership from the leaf for a key holder that
/// holds no membership lock (ADR-077), so such a write would hide a committed
/// create or delete from them. Only an engine bug can break the rule, so callers
/// run the check inside `debug_assert!`, which the tests use.
fn no_key_lock_outlives_membership(expected: &LeafObservation, node: &Node) -> bool {
    let (Some(old), Some(leaf)) = (expected.value(), node.as_leaf()) else {
        return true;
    };
    let before = old.locks().membership();
    if before.lock_type() != LockType::Write {
        return true;
    }
    let after = node.locks().membership();
    let left: Vec<&TxId> = before
        .holders()
        .iter()
        .filter(|holder| !(after.lock_type() == LockType::Write && after.contains(holder)))
        .collect();
    !leaf.entries().any(|entry| {
        matches!(entry.lock_type(), LockType::Write | LockType::Create)
            && left.iter().any(|holder| entry.is_locked_by(holder))
    })
}

fn validate_node_path(path: &ObjectPath) -> Result<(), StorageError> {
    match path {
        ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. } => Ok(()),
        _ => Err(StorageError::other("expected a tree-node object path")),
    }
}

#[cfg(test)]
mod tests;
