//! Tree descent over the B-link tree (ADR-031).
//!
//! The [`TreeRouter`] routes a key to an observed leaf by descending from
//! the tree root `_r` through index nodes, and it enumerates the leaves
//! in key order for listing. Descent is **self-correcting**: every node carries
//! a high-key and a right-sibling, so a lookup that lands too far left —
//! because a split moved the key rightward after the cache was taken — steps
//! along the right-sibling link (the B-link property) instead of restarting
//! from the root.
//!
//! This layer is pure routing: it reads nodes through [`NodeReads`] (hence
//! the decoded object store, so index nodes stay cached and off the hot
//! path) and never mutates the tree. Splitting and locking live above it.

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use glassdb_data::{CollectionAddress, LogicalKey, NodeId, ObjectPath};

use crate::cached_store::Requirement;
use crate::error::StorageError;
use crate::node::{Node, NodeBody};
use crate::node_store::{LeafObservation, NodeReads};

/// Bounds a self-correcting right-link walk, which steps right only to pass
/// splits that moved a key after the descent read its parent, so it is expected
/// to be a few hops. A longer chain means a cycle or corrupt right-links.
/// Ordered scans follow the same links unbounded, because their length is the
/// collection's width rather than a sign of corruption.
const MAX_SELF_CORRECTING_HOPS: usize = 4096;

/// A routing result for a key or range endpoint.
///
/// The result retains the observed physical path and leaf observation. It does
/// not prove that the placement stays stable after the observation.
#[derive(Debug, Clone)]
pub struct RoutedLeaf {
    pub path: ObjectPath,
    pub observation: LeafObservation,
}

impl RoutedLeaf {
    /// Returns the observed node.
    pub fn node(&self) -> Option<&Node> {
        self.observation.value().map(AsRef::as_ref)
    }
}

/// A group of keys routed to one leaf by
/// [`TreeRouter::route_keys_checking_leaf`], with raw keys and their
/// payloads grouped by observed leaf path.
pub struct RoutedLeafGroup<T> {
    pub observation: LeafObservation,
    pub keys: Vec<(Vec<u8>, T)>,
}

impl<T> RoutedLeafGroup<T> {
    /// Returns the observed leaf's physical object path.
    pub fn path(&self) -> &ObjectPath {
        self.observation.path()
    }

    /// Returns the observed node.
    pub fn node(&self) -> Option<&Node> {
        self.observation.value().map(AsRef::as_ref)
    }
}

struct RoutedItem<T> {
    ordinal: usize,
    key: LogicalKey,
    raw_key: Vec<u8>,
    payload: T,
    stage: RouteStage,
    right_hops: usize,
    /// Set while the item reads its next node again because a copy of it was
    /// older than a merge (ADR-073).
    refresh: Option<Requirement>,
}

impl<T> RoutedItem<T> {
    fn requirement(&self, leaf: Requirement) -> Requirement {
        let stage = route_requirement(self.stage, leaf);
        self.refresh
            .map_or(stage, |refresh| stage.stricter(refresh))
    }
}

#[derive(Clone, Copy)]
enum RouteStage {
    Index,
    /// The next node ends the descent: a leaf, or a node that a load showed
    /// as absent.
    Leaf,
}

struct PendingPath<T> {
    items: Vec<RoutedItem<T>>,
}

impl<T> PendingPath<T> {
    fn first_ordinal(&self) -> usize {
        self.items
            .iter()
            .map(|item| item.ordinal)
            .min()
            .expect("a routed path has at least one item")
    }

    fn requirement(&self, leaf: Requirement) -> Requirement {
        self.items
            .iter()
            .map(|item| item.requirement(leaf))
            .fold(Requirement::ANY, Requirement::stricter)
    }
}

struct CompletedPath<T> {
    observation: LeafObservation,
    items: Vec<RoutedItem<T>>,
}

struct RoutingError {
    ordinal: usize,
    path: ObjectPath,
    error: StorageError,
}

type PathLoad = (ObjectPath, Result<LeafObservation, StorageError>);

struct BatchRouting<T> {
    leaf: Requirement,
    pending: BTreeMap<ObjectPath, PendingPath<T>>,
    active: BTreeMap<ObjectPath, PendingPath<T>>,
    completed: BTreeMap<ObjectPath, CompletedPath<T>>,
    /// Items that reached a copy older than a merge (ADR-073). They read the
    /// node again only after a currentness barrier from the caller.
    stale: Vec<(ObjectPath, RoutedItem<T>)>,
    first_error: Option<RoutingError>,
}

impl<T> BatchRouting<T> {
    fn new(items: impl IntoIterator<Item = (LogicalKey, T)>, leaf: Requirement) -> Self {
        let mut routing = Self {
            leaf,
            pending: BTreeMap::new(),
            active: BTreeMap::new(),
            completed: BTreeMap::new(),
            stale: Vec::new(),
            first_error: None,
        };
        for (ordinal, (key, payload)) in items.into_iter().enumerate() {
            let path = ObjectPath::TreeRoot {
                collection: key.collection().clone(),
            };
            routing.enqueue(
                path,
                RoutedItem {
                    ordinal,
                    raw_key: key.key().to_vec(),
                    key,
                    payload,
                    stage: RouteStage::Index,
                    right_hops: 0,
                    refresh: None,
                },
            );
        }
        routing
    }

    fn has_work(&self) -> bool {
        !self.pending.is_empty() || !self.active.is_empty() || self.has_stale_copies()
    }

    fn has_stale_copies(&self) -> bool {
        !self.stale.is_empty()
    }

    /// Reads the nodes of stale copies again at `requirement`, which follows
    /// a currentness barrier captured after their routes were observed.
    fn reload_stale(&mut self, requirement: Requirement) {
        for (path, mut item) in std::mem::take(&mut self.stale) {
            item.refresh = Some(requirement);
            self.enqueue(path, item);
        }
    }

    fn admit(&mut self) -> Option<(ObjectPath, Requirement)> {
        let path = self
            .pending
            .iter()
            .filter(|(path, _)| !self.active.contains_key(*path))
            .min_by(|(left_path, left), (right_path, right)| {
                (left.first_ordinal(), *left_path).cmp(&(right.first_ordinal(), *right_path))
            })
            .map(|(path, _)| path.clone())?;
        let batch = self
            .pending
            .remove(&path)
            .expect("an admitted path has pending items");
        let requirement = batch.requirement(self.leaf);
        let previous = self.active.insert(path.clone(), batch);
        debug_assert!(previous.is_none(), "a path has at most one active load");
        Some((path, requirement))
    }

    fn complete(&mut self, path: ObjectPath, result: Result<LeafObservation, StorageError>) {
        let batch = self
            .active
            .remove(&path)
            .expect("every completed load has an active path batch");
        let observation = match result {
            Ok(observation) if observation.exists() => observation,
            // An absent node ends the route only at the `leaf` requirement.
            // An index read at `ANY` can find an absence from any cached
            // state.
            Ok(observation) if !observation.satisfies(self.leaf) => {
                for mut item in batch.items {
                    item.stage = RouteStage::Leaf;
                    self.enqueue(path.clone(), item);
                }
                return;
            }
            Ok(_) => {
                self.record_load_error(path, &batch, StorageError::NotFound);
                return;
            }
            Err(error) => {
                self.record_load_error(path, &batch, error);
                return;
            }
        };
        self.route_loaded(path, batch, observation);
    }

    fn finish(self) -> Result<Vec<RoutedLeafGroup<T>>, StorageError> {
        debug_assert!(self.pending.is_empty());
        debug_assert!(self.active.is_empty());
        debug_assert!(self.stale.is_empty());
        if let Some(error) = self.first_error {
            return Err(error.error);
        }
        Ok(self
            .completed
            .into_values()
            .map(|mut group| {
                group.items.sort_by_key(|item| item.ordinal);
                RoutedLeafGroup {
                    observation: group.observation,
                    keys: group
                        .items
                        .into_iter()
                        .map(|item| (item.raw_key, item.payload))
                        .collect(),
                }
            })
            .collect())
    }

    fn enqueue(&mut self, path: ObjectPath, item: RoutedItem<T>) {
        self.pending
            .entry(path)
            .or_insert_with(|| PendingPath { items: Vec::new() })
            .items
            .push(item);
    }

    fn route_loaded(
        &mut self,
        path: ObjectPath,
        batch: PendingPath<T>,
        observation: LeafObservation,
    ) {
        let mut routed_items = batch.items;
        if let Some(previous) = self.completed.remove(&path) {
            routed_items.extend(previous.items);
        }
        routed_items.sort_by_key(|item| item.ordinal);

        let node = observation
            .value()
            .cloned()
            .expect("present node observations have a decoded node");
        let mut finished = Vec::new();
        for item in routed_items {
            if let Some(item) = self.route_item(&path, &observation, &node, item) {
                finished.push(item);
            }
        }
        if !finished.is_empty() {
            self.completed.insert(
                path,
                CompletedPath {
                    observation,
                    items: finished,
                },
            );
        }
    }

    fn route_item(
        &mut self,
        path: &ObjectPath,
        observation: &LeafObservation,
        node: &Node,
        mut item: RoutedItem<T>,
    ) -> Option<RoutedItem<T>> {
        if item.right_hops >= MAX_SELF_CORRECTING_HOPS {
            self.record_error(
                item.ordinal,
                path.clone(),
                StorageError::other("routing exceeded the right-link hop bound"),
            );
            return None;
        }
        let required = item.requirement(self.leaf);
        if !observation.satisfies(required) {
            self.enqueue(path.clone(), item);
            return None;
        }
        if node.is_below_range(&item.raw_key) {
            if item.refresh.is_some() {
                self.record_error(
                    item.ordinal,
                    path.clone(),
                    StorageError::other("routing reached a node whose range starts above the key"),
                );
                return None;
            }
            self.stale.push((path.clone(), item));
            return None;
        }
        item.refresh = None;

        if !node.covers(&item.raw_key) {
            let Some(right) = node.right_sibling() else {
                return Some(item);
            };
            let target = routed_node_path(&item, right);
            item.stage = match node.body() {
                NodeBody::Leaf(_) => RouteStage::Leaf,
                NodeBody::Index(_) => RouteStage::Index,
            };
            item.right_hops += 1;
            self.enqueue(target, item);
            return None;
        }

        match node.body() {
            NodeBody::Index(index) => {
                let Some(child) = index.child_for(&item.raw_key) else {
                    self.record_error(
                        item.ordinal,
                        path.clone(),
                        StorageError::other("descent reached an empty index node"),
                    );
                    return None;
                };
                let target = routed_node_path(&item, child);
                item.stage = RouteStage::Index;
                item.right_hops = 0;
                self.enqueue(target, item);
                None
            }
            NodeBody::Leaf(_) if observation.satisfies(self.leaf) => Some(item),
            NodeBody::Leaf(_) => {
                item.stage = RouteStage::Leaf;
                self.enqueue(path.clone(), item);
                None
            }
        }
    }

    fn record_load_error(&mut self, path: ObjectPath, batch: &PendingPath<T>, error: StorageError) {
        let first = batch
            .items
            .iter()
            .min_by_key(|item| item.ordinal)
            .expect("a routed path has at least one item");
        let error = error.classify_collection_absence(first.key.collection());
        self.record_error(first.ordinal, path, error);
    }

    fn record_error(&mut self, ordinal: usize, path: ObjectPath, error: StorageError) {
        let replace = match &self.first_error {
            Some(first) => (ordinal, &path) < (first.ordinal, &first.path),
            None => true,
        };
        if replace {
            self.first_error = Some(RoutingError {
                ordinal,
                path,
                error,
            });
        }
    }
}

/// One node reached during a descent: its decoded body, object path, and
/// retained physical observation.
#[derive(Clone)]
struct Located {
    path: ObjectPath,
    observation: LeafObservation,
}

impl Located {
    fn node(&self) -> &Node {
        self.observation
            .value()
            .map(AsRef::as_ref)
            .expect("Located is only constructed for present objects")
    }

    fn into_locator(self) -> RoutedLeaf {
        RoutedLeaf {
            path: self.path,
            observation: self.observation,
        }
    }
}

/// Stateful keyed descent through one collection tree.
struct DescentCursor<'a> {
    router: &'a TreeRouter,
    collection: &'a CollectionAddress,
    requirement: Requirement,
    current: Located,
}

impl<'a> DescentCursor<'a> {
    fn new(
        router: &'a TreeRouter,
        collection: &'a CollectionAddress,
        requirement: Requirement,
        current: Located,
    ) -> Self {
        DescentCursor {
            router,
            collection,
            requirement,
            current,
        }
    }

    fn into_locator(self) -> RoutedLeaf {
        self.current.into_locator()
    }

    /// Moves right until the current node covers `key`.
    async fn normalize_at(&mut self, key: &[u8]) -> Result<(), StorageError> {
        for _ in 0..MAX_SELF_CORRECTING_HOPS {
            self.refresh_if_older_than_merge(key).await?;
            if self.current.node().covers(key) {
                return Ok(());
            }
            let Some(right) = self.current.node().right_sibling() else {
                return Ok(());
            };
            self.current = self
                .router
                .load_child(self.collection, &right, self.requirement)
                .await?;
        }
        Err(StorageError::other(
            "routing exceeded the right-link hop bound",
        ))
    }

    /// Advances one index level and returns the normalized index it left.
    async fn advance_for(&mut self, key: &[u8]) -> Result<Option<Located>, StorageError> {
        let child_id = match self.current.node().body() {
            NodeBody::Leaf(_) => return Ok(None),
            NodeBody::Index(index) => index
                .child_for(key)
                .ok_or_else(|| StorageError::other("descent reached an empty index node"))?,
        };
        let child = self
            .router
            .load_child(self.collection, &child_id, self.requirement)
            .await?;
        Ok(Some(std::mem::replace(&mut self.current, child)))
    }

    /// Continues the keyed descent until it reaches a leaf.
    async fn descend_to_leaf(mut self, key: &[u8]) -> Result<Self, StorageError> {
        loop {
            self.normalize_at(key).await?;
            if self.advance_for(key).await?.is_none() {
                return Ok(self);
            }
        }
    }

    async fn run_until<S: DescentStop>(
        mut self,
        key: &[u8],
        mut stop: S,
    ) -> Result<S::Output, StorageError> {
        loop {
            self.normalize_at(key).await?;
            if let Some(output) = stop.stop_at(&self.current) {
                return Ok(output);
            }
            let Some(index) = self.advance_for(key).await? else {
                return Ok(stop.finish_at_leaf());
            };
            stop.descended_from(index);
        }
    }

    /// Reloads the exact current path at a new freshness requirement.
    async fn reload_current(&mut self, requirement: Requirement) -> Result<(), StorageError> {
        self.load_current(requirement).await?;
        self.requirement = requirement;
        Ok(())
    }

    /// Reads the current node again when its copy is older than a merge that
    /// moved `key` into it (ADR-073).
    async fn refresh_if_older_than_merge(&mut self, key: &[u8]) -> Result<(), StorageError> {
        if !self.current.node().is_below_range(key) {
            return Ok(());
        }
        // Barrier: after the proving read (the route that reached this
        // copy). The route exists only after the merge landed, so any read
        // after this barrier holds the lowered low key.
        let fresh = Requirement::after(self.router.nodes.currentness_barrier());
        self.load_current(self.requirement.stricter(fresh)).await?;
        if self.current.node().is_below_range(key) {
            return Err(StorageError::other(
                "routing reached a node whose range starts above the key",
            ));
        }
        Ok(())
    }

    async fn load_current(&mut self, requirement: Requirement) -> Result<(), StorageError> {
        let path = self.current.path.clone();
        let observation = self
            .router
            .nodes
            .load_node_at_state(&path, requirement)
            .await?;
        // Proof: publication and lifecycle (nodes outlive links). Only the
        // reclamation of a dropped collection removes a node.
        if observation.is_absent() {
            return Err(StorageError::NotFound);
        }
        self.current = Located { path, observation };
        Ok(())
    }
}

trait DescentStop {
    type Output;

    fn stop_at(&mut self, current: &Located) -> Option<Self::Output>;

    fn finish_at_leaf(self) -> Self::Output;

    fn descended_from(&mut self, _index: Located) {}
}

struct ReachTarget {
    target: ObjectPath,
}

impl DescentStop for ReachTarget {
    type Output = bool;

    fn stop_at(&mut self, current: &Located) -> Option<Self::Output> {
        (current.path == self.target).then_some(true)
    }

    fn finish_at_leaf(self) -> Self::Output {
        false
    }
}

struct FindParent {
    target: ObjectPath,
    parent: Option<Located>,
}

impl DescentStop for FindParent {
    type Output = Option<RoutedLeaf>;

    fn stop_at(&mut self, current: &Located) -> Option<Self::Output> {
        (current.path == self.target).then(|| self.parent.take().map(Located::into_locator))
    }

    fn finish_at_leaf(self) -> Self::Output {
        None
    }

    fn descended_from(&mut self, index: Located) {
        self.parent = Some(index);
    }
}

/// Finds the index node above `leaf`. It stops at an index node that lists
/// `leaf` under any separator, because a stale one can list a merged leaf for
/// the low key of `leaf`.
struct FindIndexAbove<'a> {
    leaf: &'a ObjectPath,
    index: Option<Located>,
}

impl DescentStop for FindIndexAbove<'_> {
    type Output = Option<Located>;

    fn stop_at(&mut self, current: &Located) -> Option<Self::Output> {
        let NodeBody::Index(index) = current.node().body() else {
            return None;
        };
        let ObjectPath::Node { id, .. } = self.leaf else {
            return None;
        };
        index
            .children()
            .any(|(_, child)| child == *id)
            .then(|| Some(current.clone()))
    }

    fn finish_at_leaf(self) -> Self::Output {
        self.index
    }

    fn descended_from(&mut self, index: Located) {
        self.index = Some(index);
    }
}

/// How much of its range a [`LeafWalk`] uses, which decides how many leaves
/// it loads at the same time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalkExtent {
    /// The caller uses every leaf of the range.
    WholeRange,
    /// The caller can stop the walk before the end of the range.
    CanStopEarly,
}

/// Walks the leaves of a range in key order through their right-sibling links.
///
/// The right links alone decide which leaf comes next. The index nodes above
/// the leaves only tell which leaves to load early, so a stale index node can
/// cost reads but cannot change the walk.
pub struct LeafWalk<'a> {
    router: &'a TreeRouter,
    collection: &'a CollectionAddress,
    /// The inclusive end of the range, or `None` for positive infinity.
    end: Option<&'a [u8]>,
    requirement: Requirement,
    /// `None` loads one leaf at a time.
    extent: Option<WalkExtent>,
    /// The leaves that the caller got from the walk, with the first one.
    used: usize,
    /// The index node that listed the last batch.
    index: Option<Located>,
    /// The leaves of the last batch that the walk did not reach yet, in key
    /// order, with their separators. The walk keeps them, so that a small
    /// cache cannot evict them first.
    loaded: VecDeque<(Vec<u8>, Located)>,
}

impl<'a> LeafWalk<'a> {
    fn new(
        router: &'a TreeRouter,
        collection: &'a CollectionAddress,
        end: Option<&'a [u8]>,
        requirement: Requirement,
        extent: Option<WalkExtent>,
    ) -> Self {
        LeafWalk {
            router,
            collection,
            end,
            requirement,
            extent,
            used: 0,
            index: None,
            loaded: VecDeque::new(),
        }
    }

    /// Returns the first live leaf to the right of `leaf`, or `None` if `leaf`
    /// covers the end of the range or is the rightmost leaf. `leaf` is the leaf
    /// that the walk returned last, or the first leaf of the range.
    pub async fn next(&mut self, leaf: &RoutedLeaf) -> Result<Option<RoutedLeaf>, StorageError> {
        let Some(node) = leaf.node() else {
            return Ok(None);
        };
        if self.end.is_some_and(|end| node.covers(end)) {
            return Ok(None);
        }
        self.used += 1;
        let mut right = node.right_sibling();
        for _ in 0..MAX_SELF_CORRECTING_HOPS {
            let Some(id) = right else {
                return Ok(None);
            };
            let next = self.load_linked(leaf, &id, node.high_key()).await?;
            if !next.node().is_drained() {
                return Ok(Some(next.into_locator()));
            }
            right = next.node().right_sibling();
        }
        Err(StorageError::other(
            "leaf chain exceeded the right-link hop bound",
        ))
    }

    /// Collects the leaves of the range, from its first leaf `leaf`.
    async fn collect(mut self, mut leaf: RoutedLeaf) -> Result<Vec<RoutedLeaf>, StorageError> {
        let mut out = Vec::new();
        loop {
            let next = self.next(&leaf).await?;
            out.push(leaf);
            match next {
                Some(right) => leaf = right,
                None => return Ok(out),
            }
        }
    }

    /// Loads a linked node that must cover `first_key` or keys after it. A
    /// copy older than a merge into the node is read again (ADR-073).
    async fn load_linked(
        &mut self,
        leaf: &RoutedLeaf,
        id: &NodeId,
        first_key: Option<&[u8]>,
    ) -> Result<Located, StorageError> {
        let Some(first_key) = first_key else {
            return self
                .router
                .load_child(self.collection, id, self.requirement)
                .await;
        };
        let linked = match self.take_loaded(id, first_key) {
            Some(linked) => linked,
            None => self.load_batch(leaf, id, first_key).await?,
        };
        if !linked.node().is_below_range(first_key) {
            return Ok(linked);
        }
        // Barrier: after the proving read (the right link that reached this
        // copy), as in `refresh_if_older_than_merge`.
        let fresh = Requirement::after(self.router.nodes.currentness_barrier());
        let linked = self
            .router
            .load_child(self.collection, id, self.requirement.stricter(fresh))
            .await?;
        if linked.node().is_below_range(first_key) {
            return Err(StorageError::other(
                "a leaf chain reached a node whose range starts above the previous leaf",
            ));
        }
        Ok(linked)
    }

    /// Takes the loaded node `id`, which the walk reached at `first_key`, and
    /// drops the loaded nodes that the walk passed without a visit. A loaded
    /// node at `first_key` itself can be the target of a merge of `id`, which
    /// is the next node of the walk.
    fn take_loaded(&mut self, id: &NodeId, first_key: &[u8]) -> Option<Located> {
        let path = self.node_path(id);
        if let Some(position) = self.loaded.iter().position(|(_, node)| node.path == path) {
            self.loaded.drain(..position);
            return self.loaded.pop_front().map(|(_, node)| node);
        }
        while self
            .loaded
            .front()
            .is_some_and(|(separator, _)| separator.as_slice() < first_key)
        {
            self.loaded.pop_front();
        }
        None
    }

    /// Loads the node `id`, which the walk reached at `first_key`, and keeps
    /// the next leaves that it loads in the same batch.
    async fn load_batch(
        &mut self,
        leaf: &RoutedLeaf,
        id: &NodeId,
        first_key: &[u8],
    ) -> Result<Located, StorageError> {
        let ahead = self.leaves_ahead(leaf, id, first_key).await;
        // The batch ends before the walk continues. A load that no task polls
        // would block the other readers that joined it.
        let load = |id| {
            self.router
                .load_child(self.collection, id, self.requirement)
        };
        let (needed, nodes) = futures::future::join(
            load(id),
            futures::future::join_all(ahead.iter().map(|(_, id)| load(id))),
        )
        .await;
        let needed = needed?;
        // If the walk reaches a leaf whose early load failed, it loads the
        // leaf again and reports the error then.
        self.loaded.extend(
            ahead
                .into_iter()
                .zip(nodes)
                .filter_map(|((separator, _), node)| Some((separator, node.ok()?))),
        );
        Ok(needed)
    }

    /// Returns the leaves to load together with the node `id`, which the walk
    /// reached at `first_key`, with their separators.
    async fn leaves_ahead(
        &mut self,
        leaf: &RoutedLeaf,
        id: &NodeId,
        first_key: &[u8],
    ) -> Vec<(Vec<u8>, NodeId)> {
        let ahead = self.batch_size() - 1;
        // The index node did not list `id` between the loaded leaves, for
        // example after a split. The walk still uses the loaded ones next.
        if ahead == 0 || !self.loaded.is_empty() {
            return Vec::new();
        }
        self.seek_index(leaf, first_key).await;
        let Some(NodeBody::Index(index)) = self.index.as_ref().map(|index| index.node().body())
        else {
            return Vec::new();
        };
        index
            .children_from(first_key)
            .take_while(|(separator, _)| self.end.is_none_or(|end| *separator <= end))
            .filter(|(_, child)| child != id)
            .take(ahead)
            .map(|(separator, child)| (separator.to_vec(), child))
            .collect()
    }

    /// Returns the number of leaves to load in one batch.
    ///
    /// A walk that can stop early loads at most as many leaves as it used
    /// before: 1, 2, 4, and so on. One of them is the next leaf. So if the
    /// index is current, the walk always uses more leaves than it wastes.
    fn batch_size(&self) -> usize {
        let limit = self.router.parallelism.get();
        match self.extent {
            None => 1,
            Some(WalkExtent::CanStopEarly) => self.used.min(limit),
            Some(WalkExtent::WholeRange) => limit,
        }
    }

    /// Moves to the index node above the leaves whose range has `first_key`.
    /// `leaf` is the leaf before `first_key`. An index node that cannot be
    /// loaded only makes the walk slower, so this drops the error.
    async fn seek_index(&mut self, leaf: &RoutedLeaf, first_key: &[u8]) {
        let mut index = match self.index.take() {
            Some(index) => Some(index),
            None => self
                .router
                .index_above(self.collection, leaf)
                .await
                .unwrap_or_default(),
        };
        for _ in 0..MAX_SELF_CORRECTING_HOPS {
            let Some(current) = index else {
                return;
            };
            if current.node().covers(first_key) {
                self.index = Some(current);
                return;
            }
            let Some(right) = current.node().right_sibling() else {
                return;
            };
            index = self
                .router
                .load_child(self.collection, &right, Requirement::ANY)
                .await
                .ok();
        }
    }

    fn node_path(&self, id: &NodeId) -> ObjectPath {
        ObjectPath::Node {
            collection: self.collection.clone(),
            id: *id,
        }
    }
}

/// Descends and scans a collection's B-link tree.
#[derive(Clone)]
pub struct TreeRouter {
    nodes: NodeReads,
    parallelism: NonZeroUsize,
}

impl TreeRouter {
    /// Creates a router that reads nodes through `nodes`: the reads of a
    /// [`NodeStore`](crate::NodeStore), or [`NodeReads::for_view`].
    pub fn new(nodes: impl Into<NodeReads>, parallelism: NonZeroUsize) -> Self {
        TreeRouter {
            nodes: nodes.into(),
            parallelism,
        }
    }

    /// Routes `key` to a leaf by descending from the root `_r` and
    /// following right-sibling links to self-correct past in-progress splits.
    ///
    /// A missing tree root is reported as [`StorageError::NotFound`].
    pub async fn route_key(
        &self,
        collection: &CollectionAddress,
        key: &[u8],
        requirement: Requirement,
    ) -> Result<RoutedLeaf, StorageError> {
        self.leaf_cursor(collection, key, requirement)
            .await?
            .map(DescentCursor::into_locator)
            .ok_or(StorageError::NotFound)
    }

    /// Returns the routed leaf for `key`, or `None` when the collection
    /// does not exist.
    pub async fn first_leaf_at(
        &self,
        collection: &CollectionAddress,
        key: &[u8],
        requirement: Requirement,
    ) -> Result<Option<RoutedLeaf>, StorageError> {
        Ok(self
            .leaf_cursor(collection, key, requirement)
            .await?
            .map(DescentCursor::into_locator))
    }

    /// Starts a walk over the leaves of a range that ends at the inclusive
    /// `end`, or at positive infinity for `None`. The caller already has the
    /// first leaf of the range. Each leaf of the walk meets `requirement`.
    pub fn walk_leaves<'a>(
        &'a self,
        collection: &'a CollectionAddress,
        end: Option<&'a [u8]>,
        extent: WalkExtent,
        requirement: Requirement,
    ) -> LeafWalk<'a> {
        LeafWalk::new(self, collection, end, requirement, Some(extent))
    }

    /// Returns the routed leaves from `start` through the inclusive `end`.
    /// `None` scans through positive infinity. Like
    /// [`route_key_checking_leaf`](Self::route_key_checking_leaf), it checks
    /// only the leaves at `requirement`.
    pub async fn leaves_through(
        &self,
        collection: &CollectionAddress,
        start: &[u8],
        end: Option<&[u8]>,
        requirement: Requirement,
    ) -> Result<Vec<RoutedLeaf>, StorageError> {
        let first = self
            .route_key_checking_leaf(collection, start, requirement)
            .await?;
        LeafWalk::new(self, collection, end, requirement, None)
            .collect(first)
            .await
    }

    /// Routes a key to a leaf while keeping index-node currentness checks off
    /// the hot path (ADR-031): descends the index nodes from any cached state
    /// (a stale misroute self-corrects via right-links) and checks only the
    /// terminal leaf — the coordination/CAS unit — at `leaf` requirement. A
    /// grown tree thus never checks the root `_r` on every key coordination; a
    /// current lower bound stays where a CAS depends on it.
    ///
    /// The `leaf` requirement applies to the node that ends the descent: the
    /// leaf, or an absent root or child. A negative route thus proves the
    /// absence at `leaf`. With `Requirement::ANY`, a caller must give its own
    /// proof for a negative route.
    ///
    /// With `Requirement::ANY` this is exactly [`route_key`](Self::route_key).
    pub async fn route_key_checking_leaf(
        &self,
        collection: &CollectionAddress,
        key: &[u8],
        leaf: Requirement,
    ) -> Result<RoutedLeaf, StorageError> {
        let descent = self.leaf_cursor(collection, key, Requirement::ANY).await;
        // An `ANY` leaf requirement needs no terminal refresh.
        if leaf == Requirement::ANY {
            return Ok(descent?.ok_or(StorageError::NotFound)?.into_locator());
        }
        let mut cursor = match descent {
            Ok(Some(cursor)) => cursor,
            // The absence comes from an index read at `ANY`. Descend again at
            // `leaf`, which also checks the leaf.
            Ok(None) | Err(StorageError::NotFound) => {
                return self
                    .leaf_cursor(collection, key, leaf)
                    .await?
                    .map(DescentCursor::into_locator)
                    .ok_or(StorageError::NotFound);
            }
            Err(error) => return Err(error),
        };
        // Check the terminal node at the stricter requirement and resume the
        // descent from it: the cached index read may have routed us to `_r`
        // as a leaf while a concurrent split has since rewritten `_r` into an
        // index (or split the leaf), so we must keep descending — never hand
        // back an index masquerading as a leaf.
        cursor.reload_current(leaf).await?;
        Ok(cursor.descend_to_leaf(key).await?.into_locator())
    }

    /// Returns the leftmost leaf of the collection, or `None` if the collection
    /// does not exist. The entry point for an ordered/range scan.
    pub async fn leftmost_leaf(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<RoutedLeaf>, StorageError> {
        Ok(self
            .leaf_cursor(collection, b"", requirement)
            .await?
            .map(DescentCursor::into_locator))
    }

    /// Collects every leaf of the collection in key order, following the leaf
    /// right-sibling chain from the leftmost leaf. Empty when the collection does
    /// not exist.
    pub async fn leaves(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Vec<RoutedLeaf>, StorageError> {
        let Some(first) = self.leftmost_leaf(collection, requirement).await? else {
            return Ok(Vec::new());
        };
        LeafWalk::new(self, collection, None, requirement, None)
            .collect(first)
            .await
    }

    /// Routes `(key, payload)` items to observed leaves, returning one
    /// group per touched leaf with its leaf observation. Callers hand it
    /// logical keys and never compute a location themselves; routing is by
    /// descent from the tree root, not by any fixed hash (ADR-031).
    ///
    /// Like [`route_key_checking_leaf`], it checks only the terminal leaves at
    /// `leaf`, so the coordination hot path routes keys without checking the
    /// root `_r`.
    /// Its negative-route contract also applies here.
    /// Groups are keyed by leaf object path, so keys from different collections
    /// (distinct `_r`) never collide; input order is preserved within a group.
    /// Missing non-root collection trees are reported as
    /// [`StorageError::StaleCollection`] while the failing key still identifies
    /// its collection.
    ///
    /// [`route_key_checking_leaf`]: Self::route_key_checking_leaf
    pub async fn route_keys_checking_leaf<T>(
        &self,
        items: impl IntoIterator<Item = (LogicalKey, T)>,
        leaf: Requirement,
    ) -> Result<Vec<RoutedLeafGroup<T>>, StorageError> {
        let mut items = items.into_iter();
        let Some(first) = items.next() else {
            return Ok(Vec::new());
        };
        let Some(second) = items.next() else {
            let (key, payload) = first;
            let raw_key = key.key().to_vec();
            let locator = self
                .route_key_checking_leaf(key.collection(), &raw_key, leaf)
                .await
                .map_err(|error| error.classify_collection_absence(key.collection()))?;
            return Ok(vec![RoutedLeafGroup {
                observation: locator.observation,
                keys: vec![(raw_key, payload)],
            }]);
        };

        self.group_keys_by_leaf_batched(
            std::iter::once(first)
                .chain(std::iter::once(second))
                .chain(items),
            leaf,
        )
        .await
    }

    async fn group_keys_by_leaf_batched<T>(
        &self,
        items: impl IntoIterator<Item = (LogicalKey, T)>,
        leaf: Requirement,
    ) -> Result<Vec<RoutedLeafGroup<T>>, StorageError> {
        let mut routing = BatchRouting::new(items, leaf);
        let mut in_flight = FuturesUnordered::<BoxFuture<'static, PathLoad>>::new();

        while routing.has_work() {
            while in_flight.len() < self.parallelism.get() {
                let Some((path, requirement)) = routing.admit() else {
                    break;
                };
                let nodes = self.nodes.clone();
                in_flight.push(
                    async move {
                        let result = nodes.load_node_at_state(&path, requirement).await;
                        (path, result)
                    }
                    .boxed(),
                );
            }
            let (path, result) = in_flight
                .next()
                .await
                .expect("routing work keeps an active path load");
            routing.complete(path, result);
            if routing.has_stale_copies() {
                // Barrier: after the proving read (the routes to these
                // copies). Only a merge that landed creates them, so a read
                // after this barrier holds their lowered low keys.
                let fresh = Requirement::after(self.nodes.currentness_barrier());
                routing.reload_stale(fresh);
            }
        }
        routing.finish()
    }

    /// Reports whether descent for `key` reaches the node named `target`.
    ///
    /// A split's new right sibling covers its recorded split key, so recovery can
    /// prove publication by following one B-link path instead of walking the
    /// collection's whole tree.
    pub async fn node_reachable_at_key(
        &self,
        collection: &CollectionAddress,
        key: &[u8],
        target: &NodeId,
        requirement: Requirement,
    ) -> Result<bool, StorageError> {
        let Some(cursor) = self.start_descent(collection, requirement).await? else {
            return Ok(false);
        };
        match cursor
            .run_until(
                key,
                ReachTarget {
                    target: ObjectPath::Node {
                        collection: collection.clone(),
                        id: *target,
                    },
                },
            )
            .await
        {
            Ok(reachable) => Ok(reachable),
            Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Finds the index node from which the descent toward `key` reaches the
    /// node named `target`, directly or through right links: the parent that a
    /// parent reconciliation for `key` changes (ADR-073). Returns `None` when
    /// the descent does not reach `target`.
    pub async fn parent_of(
        &self,
        collection: &CollectionAddress,
        key: &[u8],
        target: &NodeId,
        requirement: Requirement,
    ) -> Result<Option<RoutedLeaf>, StorageError> {
        let Some(cursor) = self.start_descent(collection, requirement).await? else {
            return Ok(None);
        };
        let stop = FindParent {
            target: ObjectPath::Node {
                collection: collection.clone(),
                id: *target,
            },
            parent: None,
        };
        cursor.run_until(key, stop).await
    }

    /// Returns the observed node named `id`, without descending to it.
    ///
    /// Routing by key self-corrects rightward past a node a split has moved, so
    /// a caller holding a child ID from an index reads that exact child here.
    pub async fn leaf_at(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
        requirement: Requirement,
    ) -> Result<RoutedLeaf, StorageError> {
        let located = self.load_child(collection, id, requirement).await?;
        if located.observation.is_absent() {
            return Err(StorageError::NotFound);
        }
        Ok(located.into_locator())
    }

    async fn start_descent<'a>(
        &'a self,
        collection: &'a CollectionAddress,
        requirement: Requirement,
    ) -> Result<Option<DescentCursor<'a>>, StorageError> {
        let observation = self.nodes.load_root_state(collection, requirement).await?;
        if observation.is_absent() {
            return Ok(None);
        }
        let current = Located {
            path: ObjectPath::TreeRoot {
                collection: collection.clone(),
            },
            observation,
        };
        Ok(Some(DescentCursor::new(
            self,
            collection,
            requirement,
            current,
        )))
    }

    async fn leaf_cursor<'a>(
        &'a self,
        collection: &'a CollectionAddress,
        key: &[u8],
        requirement: Requirement,
    ) -> Result<Option<DescentCursor<'a>>, StorageError> {
        let Some(cursor) = self.start_descent(collection, requirement).await? else {
            return Ok(None);
        };
        Ok(Some(cursor.descend_to_leaf(key).await?))
    }

    /// Returns the cached index node that lists `leaf`, or the one from which
    /// right links lead to `leaf`. Returns `None` if the leaf is the tree root.
    async fn index_above(
        &self,
        collection: &CollectionAddress,
        leaf: &RoutedLeaf,
    ) -> Result<Option<Located>, StorageError> {
        let key = leaf.node().map_or(&[][..], Node::low_key);
        let Some(cursor) = self.start_descent(collection, Requirement::ANY).await? else {
            return Ok(None);
        };
        let stop = FindIndexAbove {
            leaf: &leaf.path,
            index: None,
        };
        cursor.run_until(key, stop).await
    }

    async fn load_child(
        &self,
        collection: &CollectionAddress,
        id: &NodeId,
        requirement: Requirement,
    ) -> Result<Located, StorageError> {
        let observation = self
            .nodes
            .load_node_state(collection, id, requirement)
            .await?;
        Ok(Located {
            path: ObjectPath::Node {
                collection: collection.clone(),
                id: *id,
            },
            observation,
        })
    }
}

/// Index nodes route from any cached state (ADR-031). Only the node that ends
/// the descent, a leaf or an absent node, must meet the caller's requirement.
fn route_requirement(stage: RouteStage, leaf: Requirement) -> Requirement {
    match stage {
        RouteStage::Index => Requirement::ANY,
        RouteStage::Leaf => leaf,
    }
}

fn routed_node_path<T>(item: &RoutedItem<T>, id: NodeId) -> ObjectPath {
    ObjectPath::Node {
        collection: item.key.collection().clone(),
        id,
    }
}

#[cfg(test)]
mod tests;
