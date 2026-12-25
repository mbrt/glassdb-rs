//! The staged leaf of one coordinator round, and the stage that one member
//! drafts over it.

use std::collections::BTreeMap;

use glassdb_storage::{LeafBody, LeafEdit, LeafEntry, LeafSize, Node, NodeLocks};

use super::{MemberOutcome, ProposedStage, StageAdmission, Step};

/// The entries and node locks of one leaf after the loaded state and the
/// admitted stages of the earlier members of the round (ADR-028).
///
/// Members read the leaf only through it, and the coordinator alone applies
/// an admitted stage to it.
pub(crate) struct StagedLeaf {
    entries: BTreeMap<Vec<u8>, LeafEntry>,
    locks: NodeLocks,
    /// The size of the leaf that the staged entries make.
    size: LeafSize,
}

impl StagedLeaf {
    /// Starts from the entries and the node locks of `node`, which must be a
    /// leaf.
    pub(crate) fn new(node: &Node) -> Self {
        let leaf = node.as_leaf().expect("a staged leaf starts from a leaf");
        Self {
            entries: leaf
                .entries()
                .cloned()
                .map(|entry| (entry.key.clone(), entry))
                .collect(),
            locks: node.locks().clone(),
            size: LeafSize::new(node),
        }
    }

    /// Returns the staged entry of `key`.
    pub(crate) fn entry(&self, key: &[u8]) -> Option<&LeafEntry> {
        self.entries.get(key)
    }

    /// Returns every staged entry, in key order. Vestigial entries are
    /// included until the leaf is written.
    pub(crate) fn entries(&self) -> &BTreeMap<Vec<u8>, LeafEntry> {
        &self.entries
    }

    /// Returns the staged node locks.
    pub(crate) fn locks(&self) -> &NodeLocks {
        &self.locks
    }

    /// Starts the stage of one member over this leaf.
    pub(crate) fn draft(&self) -> StageDraft<'_> {
        StageDraft {
            staged: self,
            entries: BTreeMap::new(),
            locks: self.locks.clone(),
        }
    }

    /// Applies an admitted stage: its entries replace the staged entries of
    /// the same keys, and its locks replace the staged locks.
    pub(super) fn apply(&mut self, entries: Vec<(Vec<u8>, LeafEntry)>, locks: NodeLocks) {
        self.size = self.size_with(&entries);
        self.entries.extend(entries);
        self.locks = locks;
    }

    /// Reports whether `changes` change the value of a staged key. A key has
    /// one value for each writer, and a delete has the value of an absent
    /// key (ADR-126).
    pub(super) fn changes_values(&self, changes: &[(Vec<u8>, LeafEntry)]) -> bool {
        let value = |entry: Option<&LeafEntry>| {
            entry
                .filter(|entry| entry.current.exists())
                .and_then(|entry| entry.current.writer().copied())
        };
        changes
            .iter()
            .any(|(key, entry)| value(self.entries.get(key)) != value(Some(entry)))
    }

    /// Returns the size of the leaf that [`Self::leaf_with`] makes, without a
    /// pass over the leaf. `changes` has at most one entry for each key.
    pub(super) fn size_with(&self, changes: &[(Vec<u8>, LeafEntry)]) -> LeafSize {
        let mut size = self.size.clone();
        for (key, entry) in changes {
            size.replace(self.entries.get(key), entry);
        }
        size
    }

    /// Takes the staged entries out as the leaf body to write, as
    /// [`Self::leaf_with`] makes it. The staged leaf has no entries after it.
    pub(super) fn take_leaf(&mut self) -> LeafBody {
        LeafBody::from_entries(
            std::mem::take(&mut self.entries)
                .into_values()
                .filter(|entry| !entry.is_vestigial()),
        )
    }

    /// Returns the leaf body that the staged entries make with `changes`
    /// applied. It drops vestigial entries: they name no transaction and read as
    /// absent (ADR-029).
    pub(super) fn leaf_with(&self, changes: &[(Vec<u8>, LeafEntry)]) -> LeafBody {
        let mut entries: BTreeMap<&[u8], &LeafEntry> = self
            .entries
            .iter()
            .map(|(key, entry)| (key.as_slice(), entry))
            .collect();
        for (key, entry) in changes {
            entries.insert(key, entry);
        }
        LeafBody::from_entries(
            entries
                .into_values()
                .filter(|entry| !entry.is_vestigial())
                .cloned(),
        )
    }
}

/// The changes that one member drafts over a [`StagedLeaf`]: entries that
/// replace staged entries, and the node locks that replace the staged locks.
pub(crate) struct StageDraft<'a> {
    staged: &'a StagedLeaf,
    entries: BTreeMap<Vec<u8>, LeafEntry>,
    locks: NodeLocks,
}

impl<'a> StageDraft<'a> {
    /// Returns the staged leaf that this draft changes.
    pub(crate) fn staged(&self) -> &'a StagedLeaf {
        self.staged
    }

    /// Reports whether this draft already changes the entry of `key`.
    pub(crate) fn drafts(&self, key: &[u8]) -> bool {
        self.entries.contains_key(key)
    }

    /// Replaces the entry of `key`, also an entry that this draft already
    /// changed.
    pub(crate) fn put(&mut self, key: Vec<u8>, entry: LeafEntry) {
        self.entries.insert(key, entry);
    }

    /// Reports whether this draft changes any entry.
    pub(crate) fn changes_entries(&self) -> bool {
        !self.entries.is_empty()
    }

    /// Returns the drafted node locks.
    pub(crate) fn locks(&self) -> &NodeLocks {
        &self.locks
    }

    /// Returns the drafted node locks for a change.
    pub(crate) fn locks_mut(&mut self) -> &mut NodeLocks {
        &mut self.locks
    }

    /// Reports whether this draft leaves the staged leaf as it is: the same
    /// node locks, and each drafted entry equal to the staged one.
    pub(crate) fn is_unchanged(&self) -> bool {
        self.locks == self.staged.locks
            && self
                .entries
                .iter()
                .all(|(key, entry)| self.staged.entry(key) == Some(entry))
    }

    /// Reports whether this draft advanced the membership generation of the
    /// staged leaf, for example by removing a membership writer.
    pub(crate) fn membership_moved(&self) -> bool {
        self.locks.membership_generation() != self.staged.locks.membership_generation()
    }

    /// Applies this draft to `edit`, the leaf that the staged leaf started
    /// from.
    pub(super) fn apply_to(self, edit: &mut LeafEdit) {
        let changes: Vec<_> = self.entries.into_iter().collect();
        edit.set_entries(self.staged.leaf_with(&changes));
        edit.set_locks(self.locks);
    }

    /// Proposes this draft as the member's stage.
    pub(crate) fn stage(self, admission: StageAdmission, outcome: MemberOutcome) -> Step {
        Step::Stage(ProposedStage {
            entries: self.entries.into_iter().collect(),
            locks: self.locks,
            admission,
            outcome,
        })
    }
}
