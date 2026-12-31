//! The B-link tree node: in-memory view and canonical protobuf encoding
//! (ADR-031).
//!
//! A node is the unit of the dynamic, range-partitioned collection tree.
//! It is either a **leaf** — the per-key coordination entries of ADR-017 (a
//! [`LeafBody`]) for a contiguous key range — or an **index**, an ordered map from
//! separator keys to child node IDs. Every node self-describes the range it
//! covers through a **high-key** (the exclusive upper bound; absent means
//! +infinity) and a **right-sibling** pointer, the two fields that let a descent
//! detect a concurrent split and self-correct by stepping right rather than
//! restarting from the root.
//!
//! Like the leaf and root objects, a node body is a compare-and-swap unit, so
//! the encoding is canonical (leaf entries and index separators sorted, holder
//! sets sorted) and golden-anchored. This module is inert data plus encode/
//! decode, pure lookups, and the in-memory split primitives ([`Node::split`]);
//! descent lives in `directory.rs` and the background split protocol in the
//! `glassdb-trans` `split` module.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};

use glassdb_proto as pb;
use prost::Message;

use crate::error::StorageError;
use crate::instant_mark::{InstantLeaf, InstantMarks};
use crate::leaf::{LeafBody, LeafEntry};
use crate::lock::{ExclusiveGate, GroupLock, LockType};
use crate::wire_id::{decode_id, decode_optional_id};
use crate::wire_size::{length_delimited_field, nonempty_length_delimited_field};
use glassdb_data::{ID_BYTES, NodeId, StructuralIntentId, TxId};

const LEAF_ENTRIES_TAG: u32 = 1;
const INDEX_ENTRIES_TAG: u32 = 1;
const INDEX_SEPARATOR_TAG: u32 = 1;
const INDEX_CHILD_TAG: u32 = 2;
const NODE_LEAF_TAG: u32 = 3;
const NODE_INDEX_TAG: u32 = 4;

/// The fewest children of an index that is a soft cap split candidate. Each
/// half of its split keeps at least two children, so each index level has at
/// most half the nodes of the level below it, and the tree height stays
/// bounded also when long keys keep every index over the soft cap.
const INDEX_MIN_SOFT_SPLIT_CHILDREN: usize = 4;

/// An index node body: the separator keys of an index node, each mapping the
/// inclusive lower bound of a key range to its routed child node.
///
/// Separators are held sorted, so iteration and encoding are canonical and the
/// routed child for a key is found by a single predecessor lookup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexNode {
    children: BTreeMap<Vec<u8>, NodeId>,
}

impl IndexNode {
    /// Builds an index node from `(separator, child)` pairs. The separator is the
    /// inclusive lower bound of the child's range; the leftmost child usually
    /// carries the empty separator (the node's own low bound).
    pub fn from_children<I: IntoIterator<Item = (Vec<u8>, NodeId)>>(children: I) -> Self {
        IndexNode {
            children: children.into_iter().collect(),
        }
    }

    /// Returns the node ID of the routed child for `key`: the child whose
    /// separator is the greatest one not exceeding `key`. Falls back to the
    /// leftmost child when `key` precedes every separator (a defensive case a
    /// well-formed descent never hits, since the node's low bound is its first
    /// separator).
    pub fn child_for(&self, key: &[u8]) -> Option<NodeId> {
        self.children
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()
            .map(|(_, child)| *child)
            .or_else(|| self.children.values().next().copied())
    }

    /// Returns the node ID of the routed child for keys just below `key`: the
    /// child whose separator is the greatest one below `key`. Falls back to the
    /// leftmost child like [`child_for`](Self::child_for).
    pub fn child_before(&self, key: &[u8]) -> Option<NodeId> {
        self.children
            .range::<[u8], _>((Unbounded, Excluded(key)))
            .next_back()
            .map(|(_, child)| *child)
            .or_else(|| self.children.values().next().copied())
    }

    /// Makes the separators of one right-link path of children agree with that
    /// path (ADR-073). `path` lists the children in link order, from the child
    /// routed for keys just below a key through the child that covers the key.
    pub fn reconcile(&mut self, path: &[(NodeId, &Node)]) {
        let mut live = Vec::with_capacity(path.len());
        for (position, (id, node)) in path.iter().enumerate() {
            if !node.is_drained() {
                live.push((*id, *node));
                continue;
            }
            let Some((target, _)) = path[position + 1..].iter().find(|(_, n)| !n.is_drained())
            else {
                continue;
            };
            for child in self.children.values_mut().filter(|child| *child == id) {
                *child = *target;
            }
        }
        for pair in live.windows(2) {
            let ((_, previous), (id, _)) = (pair[0], pair[1]);
            if let Some(separator) = previous.high_key() {
                self.children.entry(separator.to_vec()).or_insert(id);
            }
        }
        // Two adjacent entries that name the same child route like the first one.
        let mut previous: Option<NodeId> = None;
        self.children.retain(|_, child| {
            let duplicate = previous == Some(*child);
            previous = Some(*child);
            !duplicate
        });
    }

    /// Iterates the `(separator, child)` pairs in canonical (separator-sorted)
    /// order.
    pub fn children(&self) -> impl Iterator<Item = (&[u8], NodeId)> {
        self.children
            .iter()
            .map(|(separator, child)| (separator.as_slice(), *child))
    }

    /// Iterates the `(separator, child)` pairs whose separator is `key` or
    /// after it, in separator order.
    pub fn children_from(&self, key: &[u8]) -> impl Iterator<Item = (&[u8], NodeId)> {
        self.children
            .range::<[u8], _>((Included(key), Unbounded))
            .map(|(separator, child)| (separator.as_slice(), *child))
    }

    /// Number of children (separators) in the node.
    pub fn len(&self) -> usize {
        self.children.len()
    }

    /// Reports whether the node has no children.
    pub fn is_empty(&self) -> bool {
        self.children.is_empty()
    }

    /// Inserts a `(separator, child)` pair, the parent-side effect of a child
    /// split (ADR-031). A separator already present is overwritten, so a
    /// re-driven insert is idempotent.
    pub fn insert_child(&mut self, separator: Vec<u8>, child: NodeId) {
        self.children.insert(separator, child);
    }

    /// Splits the index at its median separator: retains the lower children in
    /// `self` and returns the upper children together with the separator that
    /// bounds them (the first separator of the upper half). Used for interior
    /// and in-place root splits (ADR-031). Requires at least two children.
    pub fn split_off_median(&mut self) -> (IndexNode, Vec<u8>) {
        debug_assert!(
            self.children.len() >= 2,
            "cannot split an index with fewer than two children"
        );
        let mid = self.children.len() / 2;
        let separator = self
            .children
            .keys()
            .nth(mid)
            .cloned()
            .expect("median index is in range");
        let upper = self.children.split_off(&separator);
        (IndexNode { children: upper }, separator)
    }

    fn to_pb(&self) -> pb::IndexNode {
        pb::IndexNode {
            entries: self
                .children
                .iter()
                .map(|(separator, child)| pb::IndexEntry {
                    separator_key: separator.clone(),
                    child: child.as_bytes().to_vec(),
                })
                .collect(),
        }
    }

    fn from_pb(raw: pb::IndexNode) -> Result<Self, StorageError> {
        let children = raw
            .entries
            .into_iter()
            .map(|entry| {
                let child = decode_id(&entry.child, "index node has an invalid child ID")?;
                Ok((entry.separator_key, child))
            })
            .collect::<Result<_, StorageError>>()?;
        Ok(IndexNode { children })
    }
}

/// Size admission limits and soft thresholds for coordination-node splits and
/// merges.
///
/// The hard cap and split headroom are shared database settings. Soft
/// thresholds tune each database instance's background splits and merges
/// (ADR-031, ADR-072, ADR-073).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeSizePolicy {
    /// Maximum leaf entries before it is a split candidate.
    leaf_max_entries: usize,
    /// Maximum encoded content bytes before either a leaf or index node is a
    /// split candidate.
    node_soft_max_bytes: usize,
    /// Maximum index children (fan-out) before it is a split candidate. An
    /// index with fewer than [`INDEX_MIN_SOFT_SPLIT_CHILDREN`] children is
    /// never one.
    index_max_children: usize,
    /// Minimum live leaf entries below which a leaf is a merge candidate.
    leaf_min_entries: usize,
    /// Minimum index children below which an index is a merge candidate.
    index_min_children: usize,
    /// Maximum encoded coordination-object size, including transient locks.
    node_max_bytes: usize,
    /// Bytes reserved for transient node-lock metadata at the hard cap.
    split_headroom_bytes: usize,
    /// The most leaf content that one stage of the local transactions can
    /// add. Leaves keep room for one such stage (ADR-093).
    largest_stage: usize,
}

/// Builds a validated [`NodeSizePolicy`], starting from production defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeSizePolicyBuilder {
    leaf_max_entries: usize,
    node_soft_max_bytes: usize,
    index_max_children: usize,
    leaf_min_entries: usize,
    index_min_children: usize,
    node_max_bytes: usize,
    split_headroom_bytes: usize,
}

/// A node size policy whose split headroom exceeds its hard cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "split headroom ({split_headroom_bytes} bytes) exceeds the node hard cap ({node_max_bytes} bytes)"
)]
pub struct InvalidNodeSizePolicy {
    node_max_bytes: usize,
    split_headroom_bytes: usize,
}

impl NodeSizePolicy {
    /// Starts building a policy from the production defaults.
    pub fn builder() -> NodeSizePolicyBuilder {
        NodeSizePolicyBuilder::default()
    }

    /// Maximum leaf entries before a leaf is a split candidate.
    pub fn leaf_max_entries(&self) -> usize {
        self.leaf_max_entries
    }

    /// Maximum encoded content bytes before either node kind is a split candidate.
    pub fn node_soft_max_bytes(&self) -> usize {
        self.node_soft_max_bytes
    }

    /// Maximum index children before an index is a split candidate. An index
    /// with fewer than four children is never one.
    pub fn index_max_children(&self) -> usize {
        self.index_max_children
    }

    /// Minimum live leaf entries below which a leaf is a merge candidate.
    pub fn leaf_min_entries(&self) -> usize {
        self.leaf_min_entries
    }

    /// Minimum index children below which an index is a merge candidate.
    pub fn index_min_children(&self) -> usize {
        self.index_min_children
    }

    /// Maximum encoded coordination-object size, including transient locks.
    pub fn node_max_bytes(&self) -> usize {
        self.node_max_bytes
    }

    /// Bytes reserved for transient node-lock metadata at the hard cap.
    pub fn split_headroom_bytes(&self) -> usize {
        self.split_headroom_bytes
    }

    /// The encoded content size a node's entries must stay under, reserving
    /// headroom for transient locks and the split's shrink CAS.
    pub fn content_limit(&self) -> usize {
        self.node_max_bytes - self.split_headroom_bytes
    }

    /// Returns this policy with room for stages of up to `bytes` bytes.
    pub fn with_largest_stage(mut self, bytes: usize) -> Self {
        self.largest_stage = bytes;
        self
    }

    /// Returns this policy with room for the largest stage of a transaction
    /// that accesses at most `entries` keys with at most `key_bytes` bytes in
    /// total (ADR-093). The database applies its transaction limits when it
    /// opens.
    pub fn with_stage_limits(self, entries: usize, key_bytes: usize) -> Self {
        self.with_largest_stage(Node::worst_case_stage_len(entries, key_bytes))
    }

    /// The leaf content above which a stage that adds leaf entries waits for a
    /// split (ADR-093). It keeps room for one largest stage under the content
    /// limit. It is never below the byte soft cap, so that ordinary leaves
    /// keep their creates when the largest stage does not fit the hard cap.
    pub fn create_limit(&self) -> usize {
        self.content_limit()
            .saturating_sub(self.largest_stage)
            .max(self.node_soft_max_bytes)
            .min(self.content_limit())
    }

    /// Reports whether one exact leaf entry fits the per-entry budget that
    /// preserves room for another independently admissible entry.
    pub fn entry_fits_split_budget(&self, entry: &LeafEntry) -> bool {
        Node::leaf_entry_content_encoded_len(entry) <= self.entry_budget()
    }

    /// Reports whether `key` can fit in both a splittable leaf entry and its
    /// eventual parent separator under this policy.
    pub fn key_fits(&self, key: &[u8]) -> bool {
        Node::worst_case_leaf_entry_len(key.len()) <= self.entry_budget()
            && self.parent_separator_fits(key)
    }

    /// The largest content of a leaf with one entry. A leaf has room for two
    /// such entries and for its two bound keys, which a split copies from
    /// existing keys (ADR-124). A bound key is shorter than its entry by more
    /// than the other node fields take, so a quarter of the content limit
    /// leaves room for all of them.
    fn entry_budget(&self) -> usize {
        self.content_limit() / 4
    }

    fn parent_separator_fits(&self, key: &[u8]) -> bool {
        Node::worst_case_parent_separator_len(key.len()) <= self.content_limit()
    }
}

impl NodeSizePolicyBuilder {
    /// Sets the maximum leaf entry count before a split is requested.
    pub fn leaf_max_entries(mut self, value: usize) -> Self {
        self.leaf_max_entries = value;
        self
    }

    /// Sets the shared encoded-content soft cap for leaf and index nodes.
    pub fn node_soft_max_bytes(mut self, value: usize) -> Self {
        self.node_soft_max_bytes = value;
        self
    }

    /// Sets the maximum index fan-out before a split is requested. An index
    /// with fewer than four children never asks for a split.
    pub fn index_max_children(mut self, value: usize) -> Self {
        self.index_max_children = value;
        self
    }

    /// Sets the live leaf entry count below which a merge is requested. Zero
    /// disables these merges.
    pub fn leaf_min_entries(mut self, value: usize) -> Self {
        self.leaf_min_entries = value;
        self
    }

    /// Sets the index fan-out below which a merge is requested. Zero disables
    /// index merges.
    pub fn index_min_children(mut self, value: usize) -> Self {
        self.index_min_children = value;
        self
    }

    /// Sets the hard encoded size cap for a coordination node.
    pub fn node_max_bytes(mut self, value: usize) -> Self {
        self.node_max_bytes = value;
        self
    }

    /// Sets the hard-cap space reserved for transient split coordination.
    pub fn split_headroom_bytes(mut self, value: usize) -> Self {
        self.split_headroom_bytes = value;
        self
    }

    /// Validates the hard-cap relationship and returns the completed policy.
    pub fn build(self) -> Result<NodeSizePolicy, InvalidNodeSizePolicy> {
        if self.split_headroom_bytes > self.node_max_bytes {
            return Err(InvalidNodeSizePolicy {
                node_max_bytes: self.node_max_bytes,
                split_headroom_bytes: self.split_headroom_bytes,
            });
        }
        Ok(NodeSizePolicy {
            leaf_max_entries: self.leaf_max_entries,
            node_soft_max_bytes: self.node_soft_max_bytes,
            index_max_children: self.index_max_children,
            leaf_min_entries: self.leaf_min_entries,
            index_min_children: self.index_min_children,
            node_max_bytes: self.node_max_bytes,
            split_headroom_bytes: self.split_headroom_bytes,
            // No room for a large stage until the database sets it.
            largest_stage: 0,
        })
    }
}

impl Default for NodeSizePolicyBuilder {
    fn default() -> Self {
        Self {
            // Moderate leaves for random point access (ADR-084).
            leaf_max_entries: 48,
            node_soft_max_bytes: 256 * 1024,
            index_max_children: 256,
            leaf_min_entries: 12,
            index_min_children: 64,
            // With the default transaction limits, this leaves room for the
            // largest stage above a create limit well over the byte soft cap
            // (ADR-093). A leaf over the create limit exists only until its
            // splits finish.
            node_max_bytes: 2304 * 1024,
            split_headroom_bytes: 64 * 1024,
        }
    }
}

impl Default for NodeSizePolicy {
    fn default() -> Self {
        NodeSizePolicyBuilder::default()
            .build()
            .expect("default node size policy is valid")
    }
}

/// The node-level coordination state threaded through a leaf CAS round.
///
/// Keeping this separate from the node's topology prevents transaction-engine
/// member policies from replacing bounds, sibling links, or the node body while they
/// only intend to change locks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeLocks {
    structure: ExclusiveGate,
    membership: GroupLock,
    membership_generation: u64,
    drop_intent: SoleHolder<TxId>,
    merge_reservation: SoleHolder<StructuralIntentId>,
    marks: InstantMarks,
}

/// A claim on a node that at most one holder has at a time. Another holder
/// gets the claim only after an explicit release of the current one, which
/// the caller does after it resolves that holder.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SoleHolder<T>(Option<T>);

impl<T> Default for SoleHolder<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T: PartialEq> SoleHolder<T> {
    fn holder(&self) -> Option<&T> {
        self.0.as_ref()
    }

    /// Gives the claim to `id` if no other holder has it. Returns whether
    /// `id` holds the claim now.
    fn install(&mut self, id: T) -> bool {
        if self.0.as_ref().is_some_and(|holder| *holder != id) {
            return false;
        }
        self.0 = Some(id);
        true
    }

    /// Removes the claim if `id` holds it. Returns whether it did.
    fn release(&mut self, id: &T) -> bool {
        if self.0.as_ref() != Some(id) {
            return false;
        }
        self.0 = None;
        true
    }
}

impl NodeLocks {
    /// Returns the exclusive gate guarding changes to the node's physical shape.
    pub fn structural_gate(&self) -> &ExclusiveGate {
        &self.structure
    }

    /// Returns the membership lock guarding a leaf's live key set.
    pub fn membership(&self) -> &GroupLock {
        &self.membership
    }

    /// Returns the membership generation used by scans and unmarked point absence.
    pub fn membership_generation(&self) -> u64 {
        self.membership_generation
    }

    /// Records one logical membership change without installing a holder.
    ///
    /// Direct commits have no prepare/release lock lifecycle, so their commit
    /// CAS advances the scan-validation generation directly (ADR-061).
    pub fn advance_membership_generation(&mut self) {
        self.membership_generation = self.membership_generation.wrapping_add(1);
    }

    /// Returns the transaction preparing a drop of the containing collection.
    pub fn drop_intent(&self) -> Option<&TxId> {
        self.drop_intent.holder()
    }

    /// Installs the drop intent of `id` if no other transaction holds one.
    /// Returns whether `id` holds it now.
    #[must_use]
    pub fn install_drop_intent(&mut self, id: TxId) -> bool {
        self.drop_intent.install(id)
    }

    /// Removes the drop intent when it is owned by `id`.
    pub fn release_drop_intent(&mut self, id: &TxId) -> bool {
        self.drop_intent.release(id)
    }

    /// Returns the marks of backups and snapshots on this leaf (ADR-126,
    /// ADR-133).
    pub fn marks(&self) -> &InstantMarks {
        &self.marks
    }

    /// Returns the marks of this leaf for a change.
    pub fn marks_mut(&mut self) -> &mut InstantMarks {
        &mut self.marks
    }

    /// Closes the structural gate for one structural operation.
    pub fn set_structural_gate(&mut self, id: TxId) {
        if self.structure.holders() == std::slice::from_ref(&id) {
            return;
        }
        self.structure.set_writer(id);
        // Merges and scan validation compare the membership generation, so
        // the increase shows them that the node changes its structure: an
        // absorb that recorded the earlier generation stops (ADR-073). The
        // node sequence alone stops a late copy of this CAS (ADR-105).
        self.advance_membership_generation();
    }

    /// Opens the structural gate when held by `id`.
    pub fn remove_structural_gate(&mut self, id: &TxId) -> bool {
        self.structure.remove(id)
    }

    /// Returns the structural intent of a merge into this node that can still
    /// land or be abandoned.
    pub fn merge_reservation(&self) -> Option<&StructuralIntentId> {
        self.merge_reservation.holder()
    }

    /// Installs the merge reservation of `intent` if no other merge holds
    /// one. Returns whether `intent` holds it now.
    #[must_use]
    pub fn install_merge_reservation(&mut self, intent: StructuralIntentId) -> bool {
        if self.merge_reservation.holder() == Some(&intent) {
            return true;
        }
        if !self.merge_reservation.install(intent) {
            return false;
        }
        // Same increase as a structural gate installation.
        self.advance_membership_generation();
        true
    }

    /// Removes the merge reservation when it names `intent`.
    pub fn release_merge_reservation(&mut self, intent: &StructuralIntentId) -> bool {
        self.merge_reservation.release(intent)
    }

    /// Installs a shared membership holder without recording write activity.
    pub fn add_membership_reader(&mut self, id: TxId) {
        self.membership.add_reader(id);
    }

    /// Adds a membership writer and records the activity. Writers share the
    /// lock (ADR-119), so the caller removes only the foreign readers and a
    /// foreign exclusive holder first.
    pub fn add_membership_writer(&mut self, id: TxId) {
        if self.membership.add_writer(id) {
            self.membership_generation = self.membership_generation.wrapping_add(1);
        }
    }

    /// Makes `id` the exclusive membership holder, a writer that also reads
    /// the key membership (ADR-119), and records the activity of a new
    /// writer. The caller removes every foreign holder first.
    pub fn set_membership_exclusive(&mut self, id: TxId) {
        if self.membership.set_exclusive(id) {
            self.membership_generation = self.membership_generation.wrapping_add(1);
        }
    }

    /// Removes one membership holder and records released write activity.
    pub fn remove_membership_holder(&mut self, id: &TxId) -> bool {
        let was_writer =
            self.membership.lock_type() == LockType::Write && self.membership.contains(id);
        let removed = self.membership.remove(id);
        if removed && was_writer {
            self.membership_generation = self.membership_generation.wrapping_add(1);
        }
        removed
    }

    /// Clears transient holders while preserving the membership generation.
    ///
    /// The marks of instants stay, so a split copies them to the new right sibling,
    /// without the instant body of the source.
    fn clear_holders(&mut self) {
        self.structure.clear();
        self.membership.clear();
        self.merge_reservation = SoleHolder::default();
    }
}

/// The body of a [`Node`]: either a leaf's per-key entries or an index's
/// separators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeBody {
    /// A leaf: the ADR-017 coordination entries for the node's key range.
    Leaf(LeafBody),
    /// An index: separator keys mapping ranges to child nodes.
    Index(IndexNode),
}

/// A decoded B-link tree node: a body plus the high-key and right-sibling that
/// make descent self-correcting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// Inclusive lower bound of the covered key range; empty for the first node
    /// at its level.
    low_key: Vec<u8>,
    /// Exclusive upper bound of the covered key range; `None` means +infinity.
    high_key: Option<Vec<u8>>,
    /// Right-sibling node ID at the same level; `None` means none (rightmost).
    right_sibling: Option<NodeId>,
    body: NodeBody,
    locks: NodeLocks,
    /// Set after a merge moved the range and entries into the right sibling.
    drained: bool,
    /// Changes on each change of the node, from a random start at its
    /// creation (ADR-105, ADR-109). Only the node store sets it.
    node_sequence: u32,
}

/// The encoded size of a leaf node while its entries change.
///
/// Each encoded entry is independent of the others, so a change costs only the
/// entries that it replaces, not an encoding of the leaf. Vestigial entries have
/// no size, because a write of the leaf drops them.
#[derive(Debug, Clone)]
pub struct LeafSize {
    /// The leaf node without its entries and its node locks.
    frame: Node,
    entry_count: usize,
    /// The encoded size of all entries, with their field framing.
    entries_len: usize,
}

impl LeafSize {
    /// Returns the size of `node`, which must be a leaf.
    pub fn new(node: &Node) -> Self {
        let leaf = node.as_leaf().expect("only a leaf has a leaf size");
        let mut size = LeafSize {
            frame: Node {
                low_key: node.low_key.clone(),
                high_key: node.high_key.clone(),
                right_sibling: node.right_sibling,
                body: NodeBody::Leaf(LeafBody::new()),
                locks: NodeLocks::default(),
                drained: node.drained,
                node_sequence: node.node_sequence,
            },
            entry_count: 0,
            entries_len: 0,
        };
        for entry in leaf.entries() {
            size.replace(None, entry);
        }
        size
    }

    /// Replaces the entry `before` of the leaf, if any, with `after`.
    pub fn replace(&mut self, before: Option<&LeafEntry>, after: &LeafEntry) {
        if let Some(before) = before.filter(|entry| !entry.is_vestigial()) {
            self.entry_count -= 1;
            self.entries_len -= Self::entry_len(before);
        }
        if !after.is_vestigial() {
            self.entry_count += 1;
            self.entries_len += Self::entry_len(after);
        }
    }

    /// Returns the number of entries.
    pub fn entry_count(&self) -> usize {
        self.entry_count
    }

    /// Returns [`Node::encoded_len`] of the leaf node with the node locks
    /// `locks`.
    pub fn encoded_len(&self, locks: &NodeLocks) -> usize {
        self.len_with(locks.clone())
    }

    /// Returns [`Node::content_encoded_len`] of the leaf node with the node
    /// locks `locks`.
    pub fn content_encoded_len(&self, locks: &NodeLocks) -> usize {
        let mut locks = locks.clone();
        locks.clear_holders();
        self.len_with(locks)
    }

    fn len_with(&self, locks: NodeLocks) -> usize {
        let mut frame = self.frame.clone();
        frame.set_locks(locks);
        frame.encoded_len() - length_delimited_field(NODE_LEAF_TAG, 0)
            + length_delimited_field(NODE_LEAF_TAG, self.entries_len)
    }

    fn entry_len(entry: &LeafEntry) -> usize {
        length_delimited_field(LEAF_ENTRIES_TAG, entry.encoded_len())
    }
}

impl crate::cached_store::Sequenced for Node {
    fn sequence(&self) -> u32 {
        self.node_sequence
    }

    fn following(mut self, expected: &Node) -> Self {
        self.node_sequence = expected.node_sequence.wrapping_add(1);
        self
    }
}

impl Node {
    /// Creates a leaf node that covers the whole key space (high-key +infinity, no
    /// right sibling) from `leaf` — the shape of a brand-new root.
    pub fn leaf(leaf: LeafBody) -> Self {
        Node {
            low_key: Vec::new(),
            high_key: None,
            right_sibling: None,
            body: NodeBody::Leaf(leaf),
            locks: NodeLocks::default(),
            drained: false,
            node_sequence: 0,
        }
    }

    /// Creates an index node that covers the whole key space from `index`.
    pub fn index(index: IndexNode) -> Self {
        Node {
            low_key: Vec::new(),
            high_key: None,
            right_sibling: None,
            body: NodeBody::Index(index),
            locks: NodeLocks::default(),
            drained: false,
            node_sequence: 0,
        }
    }

    /// Returns the node with the given inclusive lower range bound.
    #[must_use]
    pub fn with_low_key(mut self, low_key: Vec<u8>) -> Self {
        self.low_key = low_key;
        self
    }

    /// Returns the node with the given exclusive upper range bound.
    #[must_use]
    pub fn with_high_key(mut self, high_key: Option<Vec<u8>>) -> Self {
        self.high_key = high_key;
        self
    }

    /// Returns the node with the given right-sibling link.
    #[must_use]
    pub fn with_right_sibling(mut self, right_sibling: Option<NodeId>) -> Self {
        self.right_sibling = right_sibling;
        self
    }

    /// The inclusive lower bound of the covered range; empty for the first node
    /// at its level.
    pub fn low_key(&self) -> &[u8] {
        &self.low_key
    }

    /// Replaces the inclusive lower range bound. Only a merge changes the low
    /// key of an existing node (ADR-073).
    pub fn set_low_key(&mut self, low_key: Vec<u8>) {
        self.low_key = low_key;
    }

    /// Reports whether this copy of the node is older than a merge that moved
    /// `key` into it, because its low key is above `key`. A reader must read the
    /// node again at a new currentness barrier (ADR-073).
    pub fn is_below_range(&self, key: &[u8]) -> bool {
        key < self.low_key.as_slice()
    }

    /// The exclusive upper bound of the covered range, or `None` for +infinity.
    pub fn high_key(&self) -> Option<&[u8]> {
        self.high_key.as_deref()
    }

    /// The right-sibling node ID, or `None` if this is the rightmost node at
    /// its level.
    pub fn right_sibling(&self) -> Option<NodeId> {
        self.right_sibling
    }

    /// The node body.
    pub fn body(&self) -> &NodeBody {
        &self.body
    }

    /// Reports whether a merge moved this node's range and entries into its
    /// right sibling.
    pub fn is_drained(&self) -> bool {
        self.drained
    }

    /// Empties the node and links it to the `target` that absorbed its entries,
    /// keeping its level.
    pub fn drain(&mut self, target: NodeId) {
        self.body = match self.body {
            NodeBody::Leaf(_) => NodeBody::Leaf(LeafBody::new()),
            NodeBody::Index(_) => NodeBody::Index(IndexNode::default()),
        };
        self.right_sibling = Some(target);
        self.locks.clear_holders();
        self.drained = true;
    }

    /// Adds the range and entries of `left`, the gated left sibling, to this
    /// node and reserves this node for the merge of `intent` (ADR-073). Fails,
    /// and changes nothing, if another merge holds the reservation. Fails if
    /// the two nodes are at different levels.
    pub fn absorb(&mut self, left: &Node, intent: StructuralIntentId) -> Result<(), StorageError> {
        if self
            .locks
            .merge_reservation()
            .is_some_and(|reserved| *reserved != intent)
        {
            return Err(StorageError::other(
                "the merge target is reserved by another merge",
            ));
        }
        self.body = match (&self.body, &left.body) {
            (NodeBody::Leaf(right), NodeBody::Leaf(left)) => NodeBody::Leaf(
                LeafBody::from_entries(left.entries().chain(right.entries()).cloned()),
            ),
            (NodeBody::Index(right), NodeBody::Index(left)) => NodeBody::Index(IndexNode {
                children: left
                    .children
                    .iter()
                    .chain(&right.children)
                    .map(|(separator, child)| (separator.clone(), *child))
                    .collect(),
            }),
            _ => return Err(StorageError::other("merge nodes are at different levels")),
        };
        self.low_key = left.low_key.clone();
        assert!(self.locks.install_merge_reservation(intent));
        // An absence read of the left range made while the left node was gated
        // recorded its generation, and stays valid because nothing changed.
        self.locks.membership_generation = self
            .locks
            .membership_generation
            .max(left.locks.membership_generation);
        Ok(())
    }

    /// Reverts the absorb of the merge of `intent`, after its drain can no
    /// longer land: restores `boundary` as the low key and removes the entries
    /// below it (ADR-073). Returns `false` and changes nothing if this node
    /// does not hold the merge reservation of `intent`.
    pub fn abandon_merge(&mut self, intent: &StructuralIntentId, boundary: &[u8]) -> bool {
        if !self.locks.release_merge_reservation(intent) {
            return false;
        }
        match &mut self.body {
            NodeBody::Leaf(leaf) => {
                *leaf = LeafBody::from_entries(
                    leaf.entries()
                        .filter(|entry| entry.key.as_slice() >= boundary)
                        .cloned(),
                );
            }
            NodeBody::Index(index) => index
                .children
                .retain(|separator, _| separator.as_slice() >= boundary),
        }
        self.low_key = boundary.to_vec();
        true
    }

    /// Replaces the leaf body while preserving bounds and node coordination.
    pub fn set_leaf(&mut self, leaf: LeafBody) -> Result<(), StorageError> {
        if matches!(self.body, NodeBody::Leaf(_)) {
            self.body = NodeBody::Leaf(leaf);
            Ok(())
        } else {
            Err(StorageError::other("node is not a leaf"))
        }
    }

    /// Replaces the index body while preserving bounds and node coordination.
    pub fn set_index(&mut self, index: IndexNode) -> Result<(), StorageError> {
        if matches!(self.body, NodeBody::Index(_)) {
            self.body = NodeBody::Index(index);
            Ok(())
        } else {
            Err(StorageError::other("node is not an index"))
        }
    }

    /// Returns the complete node-level coordination state.
    pub fn locks(&self) -> &NodeLocks {
        &self.locks
    }

    /// Returns the node-level coordination state to change it.
    pub fn locks_mut(&mut self) -> &mut NodeLocks {
        &mut self.locks
    }

    /// Replaces the node-level coordination state.
    pub fn set_locks(&mut self, locks: NodeLocks) {
        self.locks = locks;
    }

    /// Returns the node sequence. A state of the node never repeats while the
    /// node exists (ADR-105), also when its path is created again (ADR-109).
    pub fn node_sequence(&self) -> u32 {
        self.node_sequence
    }

    /// Returns the canonical encoded size without transient node locks.
    pub fn content_encoded_len(&self) -> usize {
        let mut content = self.clone();
        content.clear_node_locks();
        content.encoded_len()
    }

    /// Returns the exact node-content size of a leaf containing only `entry`.
    pub fn leaf_entry_content_encoded_len(entry: &LeafEntry) -> usize {
        let leaf_len = length_delimited_field(LEAF_ENTRIES_TAG, entry.encoded_len());
        length_delimited_field(NODE_LEAF_TAG, leaf_len)
    }

    /// Returns the node-content size of a leaf containing the largest fixed
    /// coordination shape GlassDB can add for a key of `key_len` bytes.
    pub fn worst_case_leaf_entry_len(key_len: usize) -> usize {
        let leaf_len =
            length_delimited_field(LEAF_ENTRIES_TAG, LeafEntry::worst_case_encoded_len(key_len));
        length_delimited_field(NODE_LEAF_TAG, leaf_len)
    }

    /// Returns an upper bound of the leaf content that one stage adds when it
    /// accesses at most `entries` keys with at most `key_bytes` bytes in total.
    pub(crate) fn worst_case_stage_len(entries: usize, key_bytes: usize) -> usize {
        // The fixed part of an entry grows with its key length, so the
        // longest possible key gives the bound for every entry.
        let fixed = Node::worst_case_leaf_entry_len(key_bytes) - key_bytes;
        key_bytes.saturating_add(entries.saturating_mul(fixed))
    }

    /// Returns the node-content size of the smallest parent that can contain a
    /// separator of `key_len` bytes.
    pub fn worst_case_parent_separator_len(key_len: usize) -> usize {
        let child_len = length_delimited_field(INDEX_CHILD_TAG, ID_BYTES);
        let entry_len = |separator_len| {
            nonempty_length_delimited_field(INDEX_SEPARATOR_TAG, separator_len) + child_len
        };
        let candidate_len = length_delimited_field(INDEX_ENTRIES_TAG, entry_len(key_len));
        let index_len = if key_len == 0 {
            // The candidate is itself the leftmost separator; a BTreeMap cannot
            // contain a second entry with the same empty key.
            candidate_len
        } else {
            length_delimited_field(INDEX_ENTRIES_TAG, entry_len(0)) + candidate_len
        };
        length_delimited_field(NODE_INDEX_TAG, index_len)
    }

    /// The leaf body, or `None` if this is an index node.
    pub fn as_leaf(&self) -> Option<&LeafBody> {
        match &self.body {
            NodeBody::Leaf(s) => Some(s),
            NodeBody::Index(_) => None,
        }
    }

    /// The index body, or `None` if this is a leaf node.
    pub fn as_index(&self) -> Option<&IndexNode> {
        match &self.body {
            NodeBody::Index(i) => Some(i),
            NodeBody::Leaf(_) => None,
        }
    }

    /// Reports whether the node still covers `key`, i.e. the node is live and
    /// `key` is below the high-key. A `false` result means a split or a merge
    /// has moved `key` to the right and the descent must follow the
    /// right-sibling link (the B-link property).
    pub fn covers(&self, key: &[u8]) -> bool {
        if self.drained {
            return false;
        }
        match &self.high_key {
            None => true,
            Some(hk) => key < hk.as_slice(),
        }
    }

    /// Reports whether the node is over any of `policy`'s soft caps, making it a
    /// background split candidate (ADR-031). A leaf with fewer than two
    /// entries can never be split, so it is never a candidate however large a
    /// single entry is (single-hot-key relief is out of scope). An index with
    /// fewer than [`INDEX_MIN_SOFT_SPLIT_CHILDREN`] children is never a
    /// candidate, so that its split cannot repeat without end.
    pub fn over_soft_cap(&self, policy: &NodeSizePolicy) -> bool {
        match &self.body {
            NodeBody::Leaf(leaf) => {
                leaf.len() >= 2
                    && (leaf.len() > policy.leaf_max_entries()
                        || self.content_encoded_len() > policy.node_soft_max_bytes())
            }
            NodeBody::Index(index) => {
                index.len() >= INDEX_MIN_SOFT_SPLIT_CHILDREN
                    && (index.len() > policy.index_max_children()
                        || self.content_encoded_len() > policy.node_soft_max_bytes())
            }
        }
    }

    /// Halves the node for a B-link split (ADR-031): retains the lower half in
    /// `self` (bounded above by the split key and linked to `right_id`) and
    /// returns the newly created right sibling — which inherits `self`'s former
    /// high-key and right-sibling — together with the split key to promote into
    /// the parent. Returns `None` when the node is too small to divide (fewer
    /// than two entries/children), so a caller never produces an empty node.
    ///
    /// This is a pure in-memory transform; persisting the two nodes (create the
    /// sibling, then CAS the shrunk source — the linearization point) is the
    /// caller's multi-step protocol.
    pub fn split(&mut self, right_id: NodeId) -> Option<(Node, Vec<u8>)> {
        let (right_body, split_key) = match &mut self.body {
            NodeBody::Leaf(leaf) => {
                if leaf.len() < 2 {
                    return None;
                }
                let (upper, split_key) = leaf.split_off_median();
                (NodeBody::Leaf(upper), split_key)
            }
            NodeBody::Index(index) => {
                if index.len() < 2 {
                    return None;
                }
                let (upper, separator) = index.split_off_median();
                (NodeBody::Index(upper), separator)
            }
        };
        Some(self.link_right_sibling(right_id, right_body, split_key))
    }

    /// Divides a leaf at `split_key` like [`Node::split`]. Returns `None` when
    /// the node is not a leaf, or when one half would be empty.
    pub fn split_leaf_at(&mut self, right_id: NodeId, split_key: &[u8]) -> Option<(Node, Vec<u8>)> {
        let NodeBody::Leaf(leaf) = &mut self.body else {
            return None;
        };
        let upper = leaf.split_off_at(split_key)?;
        Some(self.link_right_sibling(right_id, NodeBody::Leaf(upper), split_key.to_vec()))
    }

    /// Returns the state of this leaf as an instant body (ADR-126), or `None`
    /// for an index.
    pub fn instant_leaf(&self) -> Option<InstantLeaf> {
        Some(InstantLeaf {
            high_key: self.high_key.clone(),
            right_sibling: self.right_sibling,
            leaf: self.as_leaf()?.clone(),
        })
    }

    /// Encodes the node to its canonical protobuf body (the CAS unit).
    pub fn encode(&self) -> Vec<u8> {
        self.to_pb().encode_to_vec()
    }

    /// Returns the canonical protobuf size without allocating the encoded body.
    pub fn encoded_len(&self) -> usize {
        self.to_pb().encoded_len()
    }

    /// Decodes a node from its protobuf body. A message with no body is treated
    /// as an empty leaf spanning the whole key space (the shape of a fresh root).
    pub fn decode(buf: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::Node::decode(buf)
            .map_err(|e| StorageError::with_source("unmarshalling node", e))?;
        Node::from_pb(raw)
    }

    /// Clears node locks before a split-created node becomes visible.
    pub(crate) fn clear_node_locks(&mut self) {
        self.locks.clear_holders();
    }

    /// Returns the node as a newly created one, with a random start of its
    /// node sequence.
    pub(crate) fn created(mut self) -> Self {
        self.node_sequence = crate::sequence::random_start();
        self
    }

    pub(crate) fn to_pb(&self) -> pb::Node {
        let body = match &self.body {
            NodeBody::Leaf(leaf) => pb::node::Body::Leaf(leaf.to_pb()),
            NodeBody::Index(index) => pb::node::Body::Index(index.to_pb()),
        };
        pb::Node {
            high_key: self.high_key.clone().unwrap_or_default(),
            right_sibling: self
                .right_sibling
                .map(|id| id.as_bytes().to_vec())
                .unwrap_or_default(),
            body: Some(body),
            structural_gate: (!self.locks.structure.is_empty())
                .then(|| self.locks.structure.to_pb()),
            membership_lock: (!self.locks.membership.is_empty())
                .then(|| self.locks.membership.to_pb()),
            membership_generation: self.locks.membership_generation,
            drop_intent: self
                .locks
                .drop_intent()
                .map(|id| id.as_bytes().to_vec())
                .unwrap_or_default(),
            drained: self.drained,
            merge_reservation: self
                .locks
                .merge_reservation()
                .map(|intent| intent.as_bytes().to_vec())
                .unwrap_or_default(),
            low_key: self.low_key.clone(),
            node_sequence: self.node_sequence,
            instant_marks: self.locks.marks().to_pb(),
        }
    }

    pub(crate) fn from_pb(raw: pb::Node) -> Result<Self, StorageError> {
        let body = match raw.body {
            Some(pb::node::Body::Index(index)) => NodeBody::Index(IndexNode::from_pb(index)?),
            Some(pb::node::Body::Leaf(leaf)) => NodeBody::Leaf(LeafBody::from_pb(leaf)?),
            None => NodeBody::Leaf(LeafBody::new()),
        };
        let structure = ExclusiveGate::from_pb(raw.structural_gate)
            .map_err(|_| StorageError::other("node has an invalid structural gate"))?;
        let membership = GroupLock::from_pb(raw.membership_lock)
            .map_err(|_| StorageError::other("node has invalid membership lock"))?;
        let drop_intent = decode_optional_id(&raw.drop_intent, "node has an invalid drop intent")?;
        let right_sibling =
            decode_optional_id(&raw.right_sibling, "node has an invalid right-sibling ID")?;
        let merge_reservation = decode_optional_id(
            &raw.merge_reservation,
            "node has an invalid merge reservation",
        )?;
        let body_is_empty = match &body {
            NodeBody::Leaf(leaf) => leaf.is_empty(),
            NodeBody::Index(index) => index.is_empty(),
        };
        if raw.drained && (!body_is_empty || right_sibling.is_none()) {
            return Err(StorageError::other(
                "drained node must have an empty body and a right sibling",
            ));
        }
        Ok(Node {
            low_key: raw.low_key,
            high_key: (!raw.high_key.is_empty()).then_some(raw.high_key),
            right_sibling,
            body,
            locks: NodeLocks {
                structure,
                membership,
                membership_generation: raw.membership_generation,
                drop_intent: SoleHolder(drop_intent),
                merge_reservation: SoleHolder(merge_reservation),
                marks: InstantMarks::from_pb(raw.instant_marks)?,
            },
            drained: raw.drained,
            node_sequence: raw.node_sequence,
        })
    }

    /// Makes `right_body` the right sibling of the node, above `split_key`,
    /// and returns it with the split key.
    fn link_right_sibling(
        &mut self,
        right_id: NodeId,
        right_body: NodeBody,
        split_key: Vec<u8>,
    ) -> (Node, Vec<u8>) {
        // The right sibling takes over the upper range: the old high-key and the
        // old right-sibling link now bound and follow it.
        let right = Node {
            low_key: split_key.clone(),
            high_key: self.high_key.take(),
            right_sibling: self.right_sibling.take(),
            body: right_body,
            locks: {
                let mut locks = self.locks.clone();
                locks.clear_holders();
                // The instant bodies are states of this node, not of the new
                // sibling.
                locks.marks = locks.marks.without_instant_bodies();
                locks
            },
            drained: false,
            node_sequence: 0,
        };
        // The retained lower half is now bounded by the split key and links to
        // the new sibling.
        self.high_key = Some(split_key.clone());
        self.right_sibling = Some(right_id);
        (right, split_key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instant_mark::{InstantMark, MarkIds, MarkKind};

    use glassdb_data::TxId;

    use crate::leaf::{CurrentState, LeafEntry};

    fn tx_id(prefix: &[u8]) -> TxId {
        TxId::with_priority(0, prefix)
    }

    // ADR-124: a leaf with two entries of the longest key, and with two bound
    // keys of the same length, fits under the content limit, also when every
    // other node field that stays in the content has its largest value.
    #[test]
    fn the_longest_key_leaves_room_for_two_entries_and_two_bound_keys() {
        for node_max_bytes in [512, 4096, NodeSizePolicy::default().node_max_bytes()] {
            let policy = NodeSizePolicy::builder()
                .node_max_bytes(node_max_bytes)
                .split_headroom_bytes(node_max_bytes / 4)
                .build()
                .unwrap();
            let fits = |len| policy.key_fits(&vec![b'k'; len]);
            let (mut longest, mut too_long) = (0, policy.content_limit());
            assert!(fits(longest) && !fits(too_long));
            while too_long - longest > 1 {
                let middle = longest + (too_long - longest) / 2;
                if fits(middle) {
                    longest = middle;
                } else {
                    too_long = middle;
                }
            }

            let holder = tx_id(b"holder");
            let entries = b"bc".map(|fill| {
                let mut entry = LeafEntry::new(vec![fill; longest])
                    .with_current(CurrentState::External { writer: holder });
                entry.replace_write_lock(holder);
                entry
            });
            let mut node = Node::leaf(LeafBody::from_entries(entries))
                .with_low_key(vec![b'a'; longest])
                .with_high_key(Some(vec![b'z'; longest]))
                .with_right_sibling(Some(id("right")));
            node.node_sequence = u32::MAX;
            node.locks.membership_generation = u64::MAX;
            node.locks.drop_intent = SoleHolder(Some(holder));

            assert!(
                node.content_encoded_len() <= policy.content_limit(),
                "a leaf with the longest keys must fit for a hard cap of {node_max_bytes}"
            );
        }
    }

    /// A node ID that shows `name` in its bytes, so tests stay readable.
    fn id(name: &str) -> NodeId {
        let mut bytes = [0; ID_BYTES];
        bytes[..name.len()].copy_from_slice(name.as_bytes());
        NodeId::from_bytes(bytes)
    }

    fn intent_id(byte: u8) -> StructuralIntentId {
        StructuralIntentId::from_bytes([byte; ID_BYTES])
    }

    fn entry(key: &[u8], writer: u8) -> LeafEntry {
        LeafEntry::new(key).with_current(CurrentState::External {
            writer: tx_id(&[writer]),
        })
    }

    fn golden_entry() -> LeafEntry {
        let mut entry = LeafEntry::new(b"Hello").with_current(CurrentState::External {
            writer: TxId::from_bytes([0xaa; 16]),
        });
        entry.replace_write_lock(TxId::from_bytes([1; 16]));
        entry
    }

    /// Returns the encoded leaf body field of a node holding [`golden_entry`].
    fn golden_entry_bytes() -> Vec<u8> {
        [
            [
                0x1a, 0x33, 0x0a, 0x31, 0x0a, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x10, 0x03, 0x1a,
                0x10,
            ]
            .as_slice(),
            &[1; 16],
            &[0x22, 0x14, 0x0a, 0x10],
            &[0xaa; 16],
            &[0x10, 0x01],
        ]
        .concat()
    }

    #[test]
    fn leaf_round_trip_preserves_bounds() {
        let node = Node::leaf(LeafBody::from_entries([
            entry(b"apple", 1),
            entry(b"cat", 2),
        ]))
        .with_low_key(b"a".to_vec())
        .with_high_key(Some(b"m".to_vec()))
        .with_right_sibling(Some(id("sib")));

        let decoded = Node::decode(&node.encode()).unwrap();
        assert_eq!(decoded, node);
        assert_eq!(decoded.low_key(), b"a");
        assert_eq!(decoded.high_key(), Some(b"m".as_slice()));
        assert_eq!(decoded.right_sibling(), Some(id("sib")));
        assert!(decoded.as_leaf().is_some());
    }

    #[test]
    fn round_trip_preserves_node_locks_and_membership_generation() {
        let gate = tx_id(&[2]);
        let writer = tx_id(&[1]);
        let mut node = Node::leaf(LeafBody::new());
        node.locks_mut().set_structural_gate(gate);
        node.locks_mut().add_membership_writer(writer);

        let decoded = Node::decode(&node.encode()).unwrap();
        assert_eq!(decoded.locks().structural_gate().holders(), &[gate]);
        assert_eq!(decoded.locks().membership().holders(), &[writer]);
        assert_eq!(decoded.locks().membership_generation(), 2);
    }

    #[test]
    fn round_trip_preserves_merge_fields() {
        let intent = intent_id(3);
        let mut target = Node::leaf(LeafBody::from_entries([entry(b"a", 1)]));
        let mut locks = target.locks().clone();
        assert!(locks.install_merge_reservation(intent));
        target.set_locks(locks);
        let decoded = Node::decode(&target.encode()).unwrap();
        assert_eq!(decoded, target);
        assert_eq!(decoded.locks().merge_reservation(), Some(&intent));

        let mut source = Node::index(IndexNode::from_children([(b"".to_vec(), id("L0"))]))
            .with_high_key(Some(b"m".to_vec()));
        source.drain(id("target"));
        let decoded = Node::decode(&source.encode()).unwrap();
        assert_eq!(decoded, source);
        assert!(decoded.is_drained());
    }

    #[test]
    fn drain_keeps_level_bounds_and_generation() {
        let gate = tx_id(&[2]);
        let mut source = Node::leaf(LeafBody::from_entries([entry(b"a", 1)]))
            .with_high_key(Some(b"m".to_vec()))
            .with_right_sibling(Some(id("drained")));
        source.locks_mut().set_structural_gate(gate);
        let generation = source.locks().membership_generation();

        source.drain(id("target"));

        assert!(source.as_leaf().is_some_and(LeafBody::is_empty));
        assert_eq!(source.high_key(), Some(b"m".as_slice()));
        assert_eq!(source.right_sibling(), Some(id("target")));
        assert!(source.locks().structural_gate().is_empty());
        assert_eq!(source.locks().membership_generation(), generation);
        assert!(!source.covers(b"a"));
        assert!(source.split(id("sibling")).is_none());
    }

    #[test]
    fn absorb_takes_the_left_range_and_abandon_restores_the_target() {
        let intent = intent_id(3);
        let mut left = Node::leaf(LeafBody::from_entries([entry(b"b", 1)]))
            .with_low_key(b"a".to_vec())
            .with_high_key(Some(b"m".to_vec()));
        for _ in 0..5 {
            left.locks_mut().advance_membership_generation();
        }
        let original = Node::leaf(LeafBody::from_entries([entry(b"n", 2)]))
            .with_low_key(b"m".to_vec())
            .with_high_key(Some(b"t".to_vec()));
        let mut right = original.clone();

        right.absorb(&left, intent).unwrap();

        let keys: Vec<_> = right
            .as_leaf()
            .unwrap()
            .entries()
            .map(|e| e.key.clone())
            .collect();
        assert_eq!(keys, [b"b".to_vec(), b"n".to_vec()]);
        assert_eq!(right.low_key(), b"a");
        assert_eq!(right.high_key(), Some(b"t".as_slice()));
        assert_eq!(right.locks().merge_reservation(), Some(&intent));
        // max(g_L, g_R + 1): absence reads of the gated left range stay valid.
        assert_eq!(right.locks().membership_generation(), 5);

        let other = intent_id(4);
        assert!(!right.clone().abandon_merge(&other, b"m"));
        assert!(right.abandon_merge(&intent, b"m"));
        assert_eq!(right.as_leaf(), original.as_leaf());
        assert_eq!(right.low_key(), b"m");
        assert_eq!(right.locks().merge_reservation(), None);
        assert_eq!(right.locks().membership_generation(), 5);
    }

    #[test]
    fn absorb_fails_on_a_target_reserved_by_another_merge() {
        let left = Node::leaf(LeafBody::from_entries([entry(b"b", 1)]))
            .with_low_key(b"a".to_vec())
            .with_high_key(Some(b"m".to_vec()));
        let mut right =
            Node::leaf(LeafBody::from_entries([entry(b"n", 2)])).with_low_key(b"m".to_vec());
        assert!(right.locks_mut().install_merge_reservation(intent_id(4)));
        let reserved = right.clone();

        assert!(right.absorb(&left, intent_id(3)).is_err());
        assert_eq!(right, reserved, "a refused absorb changes nothing");
    }

    #[test]
    fn absorb_joins_index_children_at_one_level() {
        let intent = intent_id(3);
        let left = Node::index(IndexNode::from_children([(b"".to_vec(), id("A"))]))
            .with_high_key(Some(b"m".to_vec()));
        let mut right = Node::index(IndexNode::from_children([(b"m".to_vec(), id("B"))]))
            .with_low_key(b"m".to_vec());

        right.absorb(&left, intent).unwrap();
        let children: Vec<_> = right.as_index().unwrap().children().collect();
        assert_eq!(
            children,
            [(b"".as_slice(), id("A")), (b"m".as_slice(), id("B"))]
        );
        assert_eq!(right.as_index().unwrap().child_for(b"c"), Some(id("A")));
        assert_eq!(right.locks().membership_generation(), 1);

        assert!(Node::leaf(LeafBody::new()).absorb(&left, intent).is_err());
    }

    #[test]
    fn decode_rejects_drained_nodes_with_content_or_without_target() {
        let with_entries = pb::Node {
            right_sibling: id("target").as_bytes().to_vec(),
            body: Some(pb::node::Body::Leaf(
                LeafBody::from_entries([entry(b"a", 1)]).to_pb(),
            )),
            drained: true,
            ..pb::Node::default()
        };
        let without_target = pb::Node {
            drained: true,
            ..pb::Node::default()
        };
        for raw in [with_entries, without_target] {
            assert!(Node::decode(&raw.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn decode_rejects_ids_that_are_not_16_bytes() {
        // IDs of the older string format have 22 bytes.
        for bad in [vec![7; 15], vec![7; 17], b"0000000000000000000000".to_vec()] {
            let holder = |lock_type: pb::lock::LockType| {
                Some(pb::NodeLock {
                    lock_type: lock_type as i32,
                    locked_by: vec![bad.clone()],
                })
            };
            let gate = pb::Node {
                structural_gate: holder(pb::lock::LockType::Write),
                ..pb::Node::default()
            };
            let membership = pb::Node {
                membership_lock: holder(pb::lock::LockType::Read),
                ..pb::Node::default()
            };
            let drop = pb::Node {
                drop_intent: bad.clone(),
                ..pb::Node::default()
            };
            let index = pb::Node {
                body: Some(pb::node::Body::Index(pb::IndexNode {
                    entries: vec![pb::IndexEntry {
                        separator_key: Vec::new(),
                        child: bad.clone(),
                    }],
                })),
                ..pb::Node::default()
            };
            let sibling = pb::Node {
                right_sibling: bad.clone(),
                ..pb::Node::default()
            };
            let reservation = pb::Node {
                merge_reservation: bad,
                ..pb::Node::default()
            };
            for raw in [index, sibling, reservation, gate, membership, drop] {
                assert!(Node::decode(&raw.encode_to_vec()).is_err());
            }
        }

        let empty_child = pb::Node {
            body: Some(pb::node::Body::Index(pb::IndexNode {
                entries: vec![pb::IndexEntry::default()],
            })),
            ..pb::Node::default()
        };
        assert!(Node::decode(&empty_child.encode_to_vec()).is_err());
    }

    #[test]
    fn installations_advance_the_generation_once() {
        let gate = tx_id(&[2]);
        let intent = intent_id(3);
        let mut locks = NodeLocks::default();

        locks.set_structural_gate(gate);
        locks.set_structural_gate(gate);
        assert_eq!(locks.membership_generation(), 1);
        assert!(locks.install_merge_reservation(intent));
        assert!(locks.install_merge_reservation(intent));
        assert_eq!(locks.membership_generation(), 2);
        assert!(
            !locks.install_merge_reservation(intent_id(4)),
            "another merge waits for the release"
        );
        assert_eq!(locks.membership_generation(), 2);

        assert!(locks.remove_structural_gate(&gate));
        assert!(locks.release_merge_reservation(&intent));
        assert!(!locks.release_merge_reservation(&intent));
        assert_eq!(locks.membership_generation(), 2);
    }

    #[test]
    fn decode_rejects_invalid_structural_gate_states() {
        for gate in [
            pb::NodeLock {
                lock_type: pb::lock::LockType::Read as i32,
                locked_by: vec![vec![1; 16]],
            },
            pb::NodeLock {
                lock_type: pb::lock::LockType::Create as i32,
                locked_by: vec![vec![1; 16]],
            },
            pb::NodeLock {
                lock_type: pb::lock::LockType::Write as i32,
                locked_by: vec![vec![1; 16], vec![2; 16]],
            },
        ] {
            let raw = pb::Node {
                structural_gate: Some(gate),
                ..pb::Node::default()
            };
            assert!(Node::decode(&raw.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn decode_rejects_create_membership_lock() {
        let raw = pb::Node {
            membership_lock: Some(pb::NodeLock {
                lock_type: pb::lock::LockType::Create as i32,
                locked_by: vec![vec![1; 16]],
            }),
            ..pb::Node::default()
        };

        assert!(Node::decode(&raw.encode_to_vec()).is_err());
    }

    #[test]
    fn decode_rejects_duplicate_node_lock_holders() {
        let raw = pb::Node {
            membership_lock: Some(pb::NodeLock {
                lock_type: pb::lock::LockType::Read as i32,
                locked_by: vec![vec![2; 16], vec![1; 16], vec![1; 16]],
            }),
            ..pb::Node::default()
        };

        assert!(Node::decode(&raw.encode_to_vec()).is_err());
    }

    #[test]
    fn membership_generation_tracks_write_lock_activity() {
        let id = tx_id(&[1]);
        let mut node = Node::leaf(LeafBody::new());

        node.locks_mut().add_membership_reader(id);
        assert_eq!(node.locks().membership_generation(), 0);
        assert!(node.locks_mut().remove_membership_holder(&id));
        assert_eq!(node.locks().membership_generation(), 0);

        node.locks_mut().add_membership_writer(id);
        assert_eq!(node.locks().membership_generation(), 1);
        node.locks_mut().add_membership_writer(id);
        assert_eq!(node.locks().membership_generation(), 1);
        assert!(node.locks_mut().remove_membership_holder(&id));
        assert_eq!(node.locks().membership_generation(), 2);
        assert!(!node.locks_mut().remove_membership_holder(&id));
        assert_eq!(node.locks().membership_generation(), 2);

        node.locks_mut().advance_membership_generation();
        assert_eq!(node.locks().membership_generation(), 3);

        let mut wrapping = Node::from_pb(pb::Node {
            membership_generation: u64::MAX,
            ..node.to_pb()
        })
        .unwrap();
        wrapping.locks_mut().add_membership_writer(id);
        assert_eq!(wrapping.locks().membership_generation(), 0);
    }

    #[test]
    fn index_round_trip_and_child_lookup() {
        let index = IndexNode::from_children([
            (b"".to_vec(), id("L0")),
            (b"f".to_vec(), id("L1")),
            (b"m".to_vec(), id("L2")),
        ]);
        let node = Node::index(index);
        let decoded = Node::decode(&node.encode()).unwrap();
        assert_eq!(decoded, node);

        let idx = decoded.as_index().unwrap();
        // The routed child is the greatest separator not exceeding the key.
        assert_eq!(idx.child_for(b"apple"), Some(id("L0")));
        assert_eq!(idx.child_for(b"f"), Some(id("L1")));
        assert_eq!(idx.child_for(b"kiwi"), Some(id("L1")));
        assert_eq!(idx.child_for(b"mango"), Some(id("L2")));
        // The child for keys just below a separator is the one before it.
        assert_eq!(idx.child_before(b"f"), Some(id("L0")));
        assert_eq!(idx.child_before(b"kiwi"), Some(id("L1")));
        assert_eq!(idx.child_before(b""), Some(id("L0")));
    }

    fn linked(high_key: &[u8], right: &str) -> Node {
        Node::leaf(LeafBody::new())
            .with_high_key(Some(high_key.to_vec()))
            .with_right_sibling(Some(id(right)))
    }

    fn drained(high_key: &[u8], target: &str) -> Node {
        let mut node = linked(high_key, "unused");
        node.drain(id(target));
        node
    }

    fn index(children: &[(&[u8], &str)]) -> IndexNode {
        IndexNode::from_children(
            children
                .iter()
                .map(|(separator, child)| (separator.to_vec(), id(child))),
        )
    }

    #[test]
    fn reconcile_adds_the_separators_of_every_live_child_on_the_path() {
        let (l0, l1, l4) = (
            linked(b"m", "L1"),
            linked(b"t", "L4"),
            Node::leaf(LeafBody::new()),
        );
        let path = [(id("L0"), &l0), (id("L1"), &l1), (id("L4"), &l4)];
        let mut parent = index(&[(b"", "L0")]);

        parent.reconcile(&path);
        let reconciled = index(&[(b"", "L0"), (b"m", "L1"), (b"t", "L4")]);
        assert_eq!(parent, reconciled);
        parent.reconcile(&path);
        assert_eq!(parent, reconciled, "reconciliation is idempotent");
    }

    #[test]
    fn reconcile_routes_the_range_of_a_drained_child_to_its_merge_target() {
        let (source, target) = (drained(b"m", "R"), linked(b"t", "S"));
        let mut parent = index(&[(b"", "A"), (b"f", "L"), (b"m", "R"), (b"t", "S")]);

        parent.reconcile(&[(id("L"), &source), (id("R"), &target)]);
        assert_eq!(parent, index(&[(b"", "A"), (b"f", "R"), (b"t", "S")]));
    }

    #[test]
    fn reconcile_handles_a_merge_and_an_unpublished_split_on_one_path() {
        let (source, target, split) = (
            drained(b"m", "R"),
            linked(b"t", "S"),
            Node::leaf(LeafBody::new()),
        );
        let mut parent = index(&[(b"", "L"), (b"m", "R")]);

        parent.reconcile(&[(id("L"), &source), (id("R"), &target), (id("S"), &split)]);
        assert_eq!(parent, index(&[(b"", "R"), (b"t", "S")]));
    }

    #[test]
    fn leaf_split_moves_upper_half_and_relinks() {
        // A leaf with an existing high-key and right-sibling splits: the new
        // sibling inherits both bounds, the source is rebounded to the split key
        // and linked to the sibling.
        let mut src = Node::leaf(LeafBody::from_entries([
            entry(b"apple", 1),
            entry(b"cat", 2),
            entry(b"mango", 3),
            entry(b"pear", 4),
        ]))
        .with_low_key(b"ant".to_vec())
        .with_high_key(Some(b"tiger".to_vec()))
        .with_right_sibling(Some(id("oldRight")));

        let (right, split_key) = src.split(id("newRight")).expect("splittable");
        assert_eq!(split_key, b"mango");
        assert_eq!(src.low_key(), b"ant");
        assert_eq!(right.low_key(), b"mango");

        // Source keeps the lower half, bounded by the split key, linked to the
        // new sibling.
        let src_keys: Vec<&[u8]> = src
            .as_leaf()
            .unwrap()
            .entries()
            .map(|e| e.key.as_slice())
            .collect();
        assert_eq!(src_keys, vec![b"apple".as_slice(), b"cat"]);
        assert_eq!(src.high_key(), Some(b"mango".as_slice()));
        assert_eq!(src.right_sibling(), Some(id("newRight")));

        // The sibling holds the upper half and inherits the source's former
        // high-key and right-sibling.
        let right_keys: Vec<&[u8]> = right
            .as_leaf()
            .unwrap()
            .entries()
            .map(|e| e.key.as_slice())
            .collect();
        assert_eq!(right_keys, vec![b"mango".as_slice(), b"pear"]);
        assert_eq!(right.high_key(), Some(b"tiger".as_slice()));
        assert_eq!(right.right_sibling(), Some(id("oldRight")));
    }

    fn mark(kind: MarkKind, instant: &[u8], copy: &[u8]) -> InstantMark {
        InstantMark::new(MarkIds {
            kind,
            instant: tx_id(instant),
            copy: tx_id(copy),
        })
    }

    // ADR-126: a mark round-trips with the sequence number of its instant
    // body, it names one body once, and a split gives the new sibling the
    // mark without the body.
    #[test]
    fn a_mark_names_its_instant_body_once_and_a_split_does_not_copy_it() {
        let instant = tx_id(b"instant");
        let mut node = Node::leaf(LeafBody::from_entries([entry(b"a", 1), entry(b"m", 2)]))
            .with_high_key(Some(b"z".to_vec()))
            .with_right_sibling(Some(id("next")));
        let marks = node.locks_mut().marks_mut();
        assert!(marks.install(mark(MarkKind::Backup, b"instant", b"copy")));
        assert!(marks.keep_instant_body(&instant, 7));
        assert!(!marks.keep_instant_body(&instant, 8));
        let marked = *node.locks().marks().get(&instant).unwrap();
        assert_eq!(marked.instant_body(), Some(7));
        assert_eq!(Node::decode(&node.encode()).unwrap(), node);

        let (right, _) = node.split(id("right")).expect("splittable");
        assert_eq!(node.locks().marks().get(&instant), Some(&marked));
        let right_mark = right.locks().marks().get(&instant).unwrap();
        assert!(right_mark.instant_body().is_none());

        assert!(node.locks_mut().marks_mut().remove(&instant));
        assert!(node.locks().marks().is_empty());
    }

    // ADR-133: a leaf has at most one mark of a backup and four of snapshots,
    // and each mark names its own instant body.
    #[test]
    fn a_leaf_has_marks_of_one_backup_and_four_snapshots() {
        let mut node = Node::leaf(LeafBody::from_entries([entry(b"a", 1)]));
        let marks = node.locks_mut().marks_mut();
        assert!(marks.install(mark(MarkKind::Backup, b"backup", b"copy")));
        assert!(!marks.install(mark(MarkKind::Backup, b"other", b"copy")));
        for instant in [b"s1", b"s2", b"s3", b"s4"] {
            assert!(marks.install(mark(MarkKind::Snapshot, instant, b"copy")));
        }
        assert!(!marks.install(mark(MarkKind::Snapshot, b"s5", b"copy")));
        // A mark that the leaf already has needs no room.
        assert!(marks.install(mark(MarkKind::Snapshot, b"s4", b"copy")));
        assert!(marks.keep_instant_body(&tx_id(b"s2"), 3));
        assert!(marks.keep_instant_body(&tx_id(b"backup"), 5));

        let decoded = Node::decode(&node.encode()).unwrap();
        assert_eq!(decoded, node);
        let bodies: Vec<_> = decoded
            .locks()
            .marks()
            .iter()
            .map(|mark| (mark.ids().kind, mark.instant_body()))
            .collect();
        assert_eq!(
            bodies,
            [
                (MarkKind::Backup, Some(5)),
                (MarkKind::Snapshot, None),
                (MarkKind::Snapshot, Some(3)),
                (MarkKind::Snapshot, None),
                (MarkKind::Snapshot, None),
            ]
        );
    }

    // ADR-126: an instant body holds the leaf with its bounds.
    #[test]
    fn an_instant_leaf_round_trips() {
        let node = Node::leaf(LeafBody::from_entries([entry(b"a", 1), entry(b"m", 2)]))
            .with_high_key(Some(b"z".to_vec()))
            .with_right_sibling(Some(id("next")));
        let body = node.instant_leaf().unwrap();
        assert_eq!(body.leaf, *node.as_leaf().unwrap());
        assert_eq!(body.high_key.as_deref(), Some(b"z".as_slice()));
        assert_eq!(body.right_sibling, Some(id("next")));
        assert_eq!(InstantLeaf::decode(&body.encode()).unwrap(), body);
    }

    // ADR-126: a mark names two different identities, and a node has it once.
    #[test]
    fn a_node_rejects_an_invalid_mark() {
        let mut node = Node::leaf(LeafBody::from_entries([entry(b"a", 1)]));
        assert!(
            node.locks_mut()
                .marks_mut()
                .install(mark(MarkKind::Backup, b"instant", b"copy"))
        );
        let valid = node.to_pb();
        let reject = |change: fn(&mut pb::InstantMark)| {
            let mut raw = valid.clone();
            change(&mut raw.instant_marks[0]);
            Node::decode(&raw.encode_to_vec()).unwrap_err();
        };

        reject(|mark| mark.instant_identity = b"short".to_vec());
        reject(|mark| mark.copy_identity.clear());
        reject(|mark| mark.copy_identity = mark.instant_identity.clone());
        let mut twice = valid.clone();
        twice.instant_marks.push(valid.instant_marks[0].clone());
        Node::decode(&twice.encode_to_vec()).unwrap_err();
    }

    #[test]
    fn leaf_split_preserves_membership_generation_in_both_outputs() {
        let mut src = Node::leaf(LeafBody::from_entries([
            entry(b"a", 1),
            entry(b"b", 2),
            entry(b"c", 3),
            entry(b"d", 4),
        ]));
        let mut locks = src.locks().clone();
        locks.advance_membership_generation();
        locks.advance_membership_generation();
        src.set_locks(locks);

        let (right, _) = src.split(id("newRight")).expect("splittable");
        assert_eq!(src.locks().membership_generation(), 2);
        assert_eq!(right.locks().membership_generation(), 2);
    }

    #[test]
    fn leaf_split_at_a_key_divides_there_and_relinks() {
        let leaf = LeafBody::from_entries([entry(b"a", 1), entry(b"b", 2), entry(b"c", 3)]);
        let mut src = Node::leaf(leaf).with_right_sibling(Some(id("oldRight")));
        assert!(src.clone().split_leaf_at(id("newRight"), b"a").is_none());

        let (right, split_key) = src.split_leaf_at(id("newRight"), b"c").unwrap();
        assert_eq!(split_key, b"c");
        assert_eq!(src.as_leaf().unwrap().len(), 2);
        assert_eq!(src.high_key(), Some(b"c".as_slice()));
        assert_eq!(src.right_sibling(), Some(id("newRight")));
        assert_eq!(right.low_key(), b"c");
        assert_eq!(right.as_leaf().unwrap().len(), 1);
        assert_eq!(right.right_sibling(), Some(id("oldRight")));

        let mut index = Node::index(IndexNode::from_children([
            (b"".to_vec(), id("L0")),
            (b"m".to_vec(), id("L1")),
        ]));
        assert!(index.split_leaf_at(id("newRight"), b"m").is_none());
    }

    #[test]
    fn index_split_promotes_separator_and_relinks() {
        let mut src = Node::index(IndexNode::from_children([
            (b"".to_vec(), id("L0")),
            (b"f".to_vec(), id("L1")),
            (b"m".to_vec(), id("L2")),
            (b"t".to_vec(), id("L3")),
        ]));
        let (right, sep) = src.split(id("newRight")).expect("splittable");
        assert_eq!(
            sep, b"m",
            "promoted separator is the right half's low bound"
        );

        let left_seps: Vec<&[u8]> = src.as_index().unwrap().children().map(|(s, _)| s).collect();
        assert_eq!(left_seps, vec![b"".as_slice(), b"f"]);
        assert_eq!(src.high_key(), Some(b"m".as_slice()));
        assert_eq!(src.right_sibling(), Some(id("newRight")));

        let right_seps: Vec<&[u8]> = right
            .as_index()
            .unwrap()
            .children()
            .map(|(s, _)| s)
            .collect();
        assert_eq!(right_seps, vec![b"m".as_slice(), b"t"]);
    }

    #[test]
    fn split_of_undersized_node_is_none() {
        assert!(
            Node::leaf(LeafBody::from_entries([entry(b"only", 1)]))
                .split(id("r"))
                .is_none()
        );
        assert!(Node::leaf(LeafBody::new()).split(id("r")).is_none());
        let one_child = Node::index(IndexNode::from_children([(b"".to_vec(), id("L0"))]));
        assert!(one_child.clone().split(id("r")).is_none());
    }

    #[test]
    fn over_soft_cap_respects_policy_and_min_size() {
        let tiny = NodeSizePolicy::builder()
            .leaf_max_entries(2)
            .node_soft_max_bytes(1 << 20)
            .index_max_children(2)
            .build()
            .unwrap();
        let two = Node::leaf(LeafBody::from_entries([entry(b"a", 1), entry(b"b", 2)]));
        assert!(!two.over_soft_cap(&tiny), "at the cap is not over it");
        let three = Node::leaf(LeafBody::from_entries([
            entry(b"a", 1),
            entry(b"b", 2),
            entry(b"c", 3),
        ]));
        assert!(three.over_soft_cap(&tiny));
        let index_of = |len: usize| {
            Node::index(IndexNode::from_children(
                (0..len).map(|i| (vec![b'a' + i as u8], id(&format!("L{i}")))),
            ))
        };
        let at_cap = NodeSizePolicy::builder()
            .index_max_children(4)
            .build()
            .unwrap();
        assert!(
            !index_of(4).over_soft_cap(&at_cap),
            "index at the child cap is not over it"
        );
        assert!(index_of(5).over_soft_cap(&at_cap));
        // Each half of a soft cap split keeps two children.
        assert!(
            !index_of(3).over_soft_cap(&tiny),
            "an index with three children is never a candidate"
        );
        assert!(index_of(4).over_soft_cap(&tiny));

        // A single oversized entry is never a candidate: it cannot be split.
        let byte_policy = NodeSizePolicy::builder()
            .leaf_max_entries(1000)
            .node_soft_max_bytes(1)
            .index_max_children(1000)
            .build()
            .unwrap();
        assert!(
            !Node::leaf(LeafBody::from_entries([entry(b"solo", 1)])).over_soft_cap(&byte_policy)
        );
        for (kind, node) in [("leaf", two), ("index", index_of(4))] {
            let at_limit = NodeSizePolicy::builder()
                .leaf_max_entries(usize::MAX)
                .node_soft_max_bytes(node.content_encoded_len())
                .index_max_children(usize::MAX)
                .build()
                .unwrap();
            assert!(
                !node.over_soft_cap(&at_limit),
                "{kind} at the encoded-content cap is not over it"
            );
            assert!(
                node.over_soft_cap(
                    &NodeSizePolicy::builder()
                        .leaf_max_entries(usize::MAX)
                        .node_soft_max_bytes(at_limit.node_soft_max_bytes() - 1)
                        .index_max_children(usize::MAX)
                        .build()
                        .unwrap(),
                ),
                "{kind} one byte over the encoded-content cap splits"
            );
        }
    }

    #[test]
    fn exact_entry_split_budget_is_a_quarter_of_the_content_limit() {
        let exact_headroom = NodeSizePolicy::builder()
            .node_max_bytes(128)
            .split_headroom_bytes(128)
            .build()
            .unwrap();
        assert_eq!(exact_headroom.content_limit(), 0);
        assert!(
            NodeSizePolicy::builder()
                .node_max_bytes(128)
                .split_headroom_bytes(129)
                .build()
                .is_err()
        );

        let entry = entry(b"boundary", 1);
        let entry_len = Node::leaf(LeafBody::from_entries([entry.clone()])).content_encoded_len();
        let admitting = NodeSizePolicy::builder()
            .node_max_bytes(entry_len * 4)
            .split_headroom_bytes(0)
            .build()
            .unwrap();
        assert!(admitting.entry_fits_split_budget(&entry));

        let rejecting = NodeSizePolicy::builder()
            .node_max_bytes(entry_len * 4 - 1)
            .split_headroom_bytes(0)
            .build()
            .unwrap();
        assert!(!rejecting.entry_fits_split_budget(&entry));
    }

    #[test]
    fn maximum_key_admission_matches_real_nodes_at_the_exact_limit() {
        let maximum_key = vec![b'k'; 128];
        let writer = TxId::with_priority(7, b"maximum");
        let mut entry =
            LeafEntry::new(maximum_key.clone()).with_current(CurrentState::External { writer });
        entry.replace_write_lock(writer);
        let leaf = Node::leaf(LeafBody::from_entries([entry]));

        let parent = Node::index(IndexNode::from_children([
            (Vec::new(), id("L0")),
            (maximum_key.clone(), id("L1")),
        ]));
        assert_eq!(parent.as_index().unwrap().len(), 2);

        let leaf_requirement = leaf
            .content_encoded_len()
            .checked_mul(4)
            .expect("test leaf size fits usize");
        let required_limit = leaf_requirement.max(parent.content_encoded_len());
        let headroom = 17;
        let exact = NodeSizePolicy::builder()
            .node_max_bytes(
                required_limit
                    .checked_add(headroom)
                    .expect("test node size fits usize"),
            )
            .split_headroom_bytes(headroom)
            .build()
            .unwrap();
        assert_eq!(exact.content_limit(), required_limit);
        assert!(exact.key_fits(&maximum_key));

        let one_byte_over = NodeSizePolicy::builder()
            .node_max_bytes(exact.node_max_bytes() - 1)
            .split_headroom_bytes(headroom)
            .build()
            .unwrap();
        assert_eq!(one_byte_over.content_limit(), required_limit - 1);
        assert!(!one_byte_over.key_fits(&maximum_key));

        let mut above_maximum = maximum_key;
        above_maximum.push(b'k');
        assert!(!exact.key_fits(&above_maximum));
    }

    #[test]
    fn covers_reflects_high_key() {
        let plus_inf = Node::leaf(LeafBody::new());
        assert!(plus_inf.covers(b"anything"));

        let bounded = Node::leaf(LeafBody::new()).with_high_key(Some(b"m".to_vec()));
        assert!(bounded.covers(b"apple"));
        // The high-key is an exclusive upper bound.
        assert!(!bounded.covers(b"m"));
        assert!(!bounded.covers(b"zebra"));

        let mut drained = Node::leaf(LeafBody::new());
        drained.drain(id("target"));
        assert!(!drained.covers(b""));
        assert!(!drained.covers(b"anything"));
    }

    #[test]
    fn a_key_below_the_low_key_marks_a_copy_older_than_a_merge() {
        let node = Node::leaf(LeafBody::new()).with_low_key(b"f".to_vec());
        assert!(node.is_below_range(b"a"));
        assert!(!node.is_below_range(b"f"));
        assert!(!node.is_below_range(b"z"));
        assert!(!Node::leaf(LeafBody::new()).is_below_range(b""));
    }

    #[test]
    fn encoding_is_canonical_regardless_of_input_order() {
        let a = Node::index(IndexNode::from_children([
            (b"m".to_vec(), id("L2")),
            (b"".to_vec(), id("L0")),
            (b"f".to_vec(), id("L1")),
        ]));
        let b = Node::index(IndexNode::from_children([
            (b"".to_vec(), id("L0")),
            (b"f".to_vec(), id("L1")),
            (b"m".to_vec(), id("L2")),
        ]));
        assert_eq!(a.encode(), b.encode());
    }

    #[test]
    fn codec_size_predictions_match_varint_boundaries() {
        let writer = TxId::from_bytes([0; ID_BYTES]);
        let child = id("child");

        for key_len in [
            0, 1, 81, 82, 83, 84, 127, 128, 16_335, 16_336, 16_338, 16_339, 16_383, 16_384,
        ] {
            let mut entry =
                LeafEntry::new(vec![b'k'; key_len]).with_current(CurrentState::External { writer });
            entry.replace_write_lock(writer);
            let actual = Node::leaf(LeafBody::from_entries([entry.clone()])).content_encoded_len();

            assert_eq!(
                Node::leaf_entry_content_encoded_len(&entry),
                actual,
                "exact leaf entry with {key_len}-byte key"
            );
            assert_eq!(
                Node::worst_case_leaf_entry_len(key_len),
                actual,
                "worst-case leaf entry with {key_len}-byte key"
            );
        }

        for key_len in [
            0, 1, 85, 86, 107, 108, 127, 128, 16_339, 16_340, 16_362, 16_363, 16_383, 16_384,
        ] {
            let actual = Node::index(IndexNode::from_children([
                (Vec::new(), child),
                (vec![b'k'; key_len], child),
            ]))
            .content_encoded_len();

            assert_eq!(
                Node::worst_case_parent_separator_len(key_len),
                actual,
                "parent separator with {key_len}-byte key"
            );
        }
    }

    // The coordinator admits a stage by this size instead of an encoding, so a
    // difference would admit a leaf over its limit.
    #[test]
    fn leaf_size_follows_the_encoding_through_changes() {
        let writer = TxId::from_bytes([7; ID_BYTES]);
        let entry = |key: &str| {
            LeafEntry::new(key.as_bytes().to_vec()).with_current(CurrentState::External { writer })
        };
        let mut locked = entry("b");
        locked.replace_write_lock(writer);
        let long = "k".repeat(16_384);
        let mut locks = NodeLocks::default();
        locks.add_membership_writer(writer);
        locks.advance_membership_generation();

        // A leaf in the middle of a chain, so that each field of the node has a size.
        let mut first = Node::leaf(LeafBody::from_entries([entry("0"), entry("a"), entry("b")]));
        let (mut node, _) = first.split_leaf_at(id("middle"), b"a").unwrap();
        node.split_leaf_at(id("right"), b"b").unwrap();
        node.node_sequence = 0x0403_0201;
        node.drained = true;
        let mut size = LeafSize::new(&node);
        let mut entries: BTreeMap<Vec<u8>, LeafEntry> =
            [(b"a".to_vec(), entry("a"))].into_iter().collect();
        for after in [
            entry("b"),
            locked,
            entry(&long),
            LeafEntry::new(b"a".to_vec()),
            entry("a"),
            LeafEntry::new(b"never".to_vec()),
            LeafEntry::new(long.into_bytes()),
        ] {
            size.replace(entries.get(&after.key), &after);
            entries.insert(after.key.clone(), after);
            let kept = entries.values().filter(|entry| !entry.is_vestigial());
            let leaf = LeafBody::from_entries(kept.cloned());
            assert_eq!(size.entry_count(), leaf.len());
            node.set_leaf(leaf).unwrap();
            node.set_locks(locks.clone());
            assert_eq!(size.encoded_len(&locks), node.encoded_len());
            assert_eq!(size.content_encoded_len(&locks), node.content_encoded_len());
        }
    }

    #[test]
    fn empty_body_decodes_as_empty_leaf() {
        // A Node protobuf with no body (the wire default) is a fresh empty root.
        let raw = pb::Node::default();
        let node = Node::from_pb(raw).unwrap();
        assert!(node.as_leaf().is_some_and(LeafBody::is_empty));
        assert_eq!(node.high_key(), None);
        assert_eq!(node.right_sibling(), None);
    }

    // Golden vectors: a fixed node must always encode to these exact bytes.
    // Changing the on-disk format must break these tests.
    #[test]
    fn golden_leaf_encoding() {
        let node = Node::leaf(LeafBody::from_entries([golden_entry()]))
            .with_high_key(Some(b"m".to_vec()))
            .with_right_sibling(Some(NodeId::from_bytes([7; 16])));
        let node = Node::from_pb(pb::Node {
            node_sequence: 0x0403_0201,
            ..node.to_pb()
        })
        .unwrap();
        let got = node.encode();
        let want = [
            [0x0a, 0x01, 0x6d, 0x12, 0x10].as_slice(),
            &[7; 16],
            &golden_entry_bytes(),
            // field 12 (varint).
            &[0x60, 0x81, 0x84, 0x8c, 0x20],
        ]
        .concat();
        assert_eq!(got, want, "leaf node encoding drifted: {got:02x?}");
    }

    // ADR-043 lets a late conditional write land when its expected revision comes
    // back, and content-based revisions come back with the same bytes. Removing
    // a gate or reservation must therefore never restore the earlier encoding.
    #[test]
    fn released_installations_never_restore_the_earlier_encoding() {
        let never_locked = Node::leaf(LeafBody::from_entries([entry(b"a", 1)]));
        let mut advanced = never_locked.clone();
        let mut locks = advanced.locks().clone();
        locks.advance_membership_generation();
        advanced.set_locks(locks);

        let holder = tx_id(&[0x11]);
        let mut released_gate = never_locked.clone();
        released_gate.locks_mut().set_structural_gate(holder);
        assert!(released_gate.locks_mut().remove_structural_gate(&holder));

        let intent = intent_id(3);
        let mut released_reservation = never_locked.clone();
        let mut locks = released_reservation.locks().clone();
        assert!(locks.install_merge_reservation(intent));
        assert!(locks.release_merge_reservation(&intent));
        released_reservation.set_locks(locks);

        for released in [released_gate, released_reservation] {
            assert_ne!(released.encode(), never_locked.encode());
            // Only the generation remains of the released installation.
            assert_eq!(released.encode(), advanced.encode());
        }
    }

    // Golden vector for the ADR-032 node-lock fields. Changing their tags,
    // lock-type values, holder encoding, or membership-generation encoding must
    // break this test.
    #[test]
    fn golden_node_locks_encoding() {
        let mut node = Node::leaf(LeafBody::from_entries([golden_entry()]));
        node.locks_mut()
            .set_structural_gate(TxId::from_bytes([0x11; 16]));
        node.locks_mut()
            .add_membership_writer(TxId::from_bytes([0x22; 16]));

        let got = node.encode();
        let want = [
            golden_entry_bytes().as_slice(),
            &[0x2a, 0x14, 0x08, 0x03, 0x12, 0x10],
            &[0x11; 16],
            &[0x32, 0x14, 0x08, 0x03, 0x12, 0x10],
            &[0x22; 16],
            &[0x38, 0x02],
        ]
        .concat();
        assert_eq!(got, want, "node-lock encoding drifted: {got:02x?}");
    }

    // Golden vectors for the ADR-073 merge fields.
    #[test]
    fn golden_merge_fields_encoding() {
        let mut drained = Node::leaf(LeafBody::new())
            .with_low_key(b"a".to_vec())
            .with_high_key(Some(b"m".to_vec()));
        drained.drain(NodeId::from_bytes([8; 16]));
        let got = drained.encode();
        let want = [
            [0x0a, 0x01, 0x6d, 0x12, 0x10].as_slice(),
            &[8; 16],
            &[0x1a, 0x00, 0x48, 0x01, 0x5a, 0x01, 0x61],
        ]
        .concat();
        assert_eq!(got, want, "drained node encoding drifted: {got:02x?}");

        let mut reserved = Node::leaf(LeafBody::new());
        let mut locks = reserved.locks().clone();
        assert!(locks.install_merge_reservation(StructuralIntentId::from_bytes([3; 16])));
        reserved.set_locks(locks);
        let got = reserved.encode();
        let want = [[0x1a, 0x00, 0x38, 0x01, 0x52, 0x10].as_slice(), &[3; 16]].concat();
        assert_eq!(got, want, "merge reservation encoding drifted: {got:02x?}");
    }

    #[test]
    fn golden_index_encoding() {
        let node = Node::index(IndexNode::from_children([
            (b"".to_vec(), NodeId::from_bytes([1; 16])),
            (b"m".to_vec(), NodeId::from_bytes([2; 16])),
        ]));
        let got = node.encode();
        let want = [
            [0x22, 0x2b, 0x0a, 0x12, 0x12, 0x10].as_slice(),
            &[1; 16],
            &[0x0a, 0x15, 0x0a, 0x01, 0x6d, 0x12, 0x10],
            &[2; 16],
        ]
        .concat();
        assert_eq!(got, want, "index node encoding drifted: {got:02x?}");
    }

    #[test]
    fn a_sole_holder_claim_refuses_another_holder() {
        let (first, second) = (tx_id(&[1]), tx_id(&[2]));
        let mut locks = NodeLocks::default();
        assert!(locks.install_drop_intent(first));
        assert!(locks.install_drop_intent(first));
        assert!(!locks.install_drop_intent(second));
        assert!(!locks.release_drop_intent(&second));
        assert!(locks.release_drop_intent(&first));
        assert!(locks.install_drop_intent(second));
        assert_eq!(locks.drop_intent(), Some(&second));
    }
}
