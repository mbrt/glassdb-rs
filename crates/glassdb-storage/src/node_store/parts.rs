//! The parts of a leaf state that a stale view cuts with intervals of their
//! own: the keys that a read uses (ADR-103), the key membership that a scan
//! uses (ADR-114), and the starts that each part carries (ADR-115).

use glassdb_data::TxId;

use crate::cached_store::ValueParts;
use crate::leaf::LeafBody;
use crate::lock::LockType;
use crate::node::Node;

/// The parts of a leaf state: its keys with a committed writer, the
/// membership generation that its absent keys share, and its key membership.
/// An index node has none. [`key`](Self::key) and
/// [`membership`](Self::membership) select a part and its slot.
pub(crate) struct LeafParts;

impl ValueParts<Node> for LeafParts {
    fn same_parts(old: &Node, new: &Node) -> Vec<Option<usize>> {
        let (Some(old_leaf), Some(new_leaf)) = (old.as_leaf(), new.as_leaf()) else {
            return Vec::new();
        };
        let old_slots = LeafSlots::of(old_leaf);
        let mut same = Vec::with_capacity(LeafSlots::of(new_leaf).len());
        // Both leaves iterate in key order, so one pass finds each key of
        // `new` in `old`.
        let mut old_entries = old_leaf.entries().enumerate().peekable();
        for entry in new_leaf.entries() {
            while old_entries
                .next_if(|(_, old_entry)| old_entry.key < entry.key)
                .is_some()
            {}
            let slot = old_entries
                .peek()
                .filter(|(_, old_entry)| old_entry.key == entry.key)
                .map(|(slot, _)| *slot)
                .filter(|_| {
                    let state = key_state(new, &entry.key);
                    state.is_some_and(|(writer, _)| writer.is_some())
                        && key_state(old, &entry.key) == state
                });
            same.push(slot);
        }
        same.push(
            absent_key_state(new)
                .filter(|state| absent_key_state(old) == Some(*state))
                .map(|_| old_slots.generation()),
        );
        same.push(
            membership_state(new)
                .filter(|state| membership_state(old).as_ref() == Some(state))
                .map(|_| old_slots.membership()),
        );
        same
    }
}

impl LeafParts {
    /// The state of `key` in a leaf state and its part slot: the slot of its
    /// entry for a key with a writer, and the slot of the membership
    /// generation for a key with none.
    pub(super) fn key(node: &Node, key: &[u8]) -> Option<(KeyState, usize)> {
        let state = key_state(node, key)?;
        let leaf = node.as_leaf()?;
        let slot = match state {
            (Some(_), _) => leaf.entries().position(|entry| entry.key == key)?,
            (None, _) => LeafSlots::of(leaf).generation(),
        };
        Some((state, slot))
    }

    /// The key membership of a leaf state and its part slot.
    pub(super) fn membership(node: &Node) -> Option<(MembershipState, usize)> {
        let state = membership_state(node)?;
        Some((state, LeafSlots::of(node.as_leaf()?).membership()))
    }
}

/// The key membership of a leaf state: its membership generation and its
/// range. Returns `None` for a state that is not a leaf, for a drained leaf,
/// and for a leaf with a drop intent or a membership writer, because the
/// status of the holder at a past point is unknown (ADR-114).
///
/// A range scan returns keys only, and only a membership writer changes the
/// key membership (ADR-077), so the generation covers the keys and the gaps of
/// the leaf. The range is part of the state because an abandoned merge
/// restores the range of a leaf without a new generation. A drain keeps the
/// generation and the range, but the keys of the range move to the target.
pub(super) fn membership_state(node: &Node) -> Option<MembershipState> {
    if node.as_leaf().is_none() || node.is_drained() || is_dropping(node) {
        return None;
    }
    let lock = node.locks().membership();
    if lock.lock_type() == LockType::Write && !lock.holders().is_empty() {
        return None;
    }
    Some((
        node.locks().membership_generation(),
        node.low_key().to_vec(),
        node.high_key().map(<[u8]>::to_vec),
    ))
}

/// The key membership of a leaf state, as [`membership_state`] gives it.
pub(super) type MembershipState = (u64, Vec<u8>, Option<Vec<u8>>);

/// The state of a key in a leaf state, as [`key_state`] gives it.
pub(super) type KeyState = (Option<TxId>, Option<u64>);

/// The part slots of a leaf state (ADR-115): one for each entry, in key
/// order, then one for the membership generation, which the absent keys
/// share, and one for the key membership.
struct LeafSlots {
    entries: usize,
}

impl LeafSlots {
    fn of(leaf: &LeafBody) -> Self {
        Self {
            entries: leaf.len(),
        }
    }

    fn generation(&self) -> usize {
        self.entries
    }

    fn membership(&self) -> usize {
        self.entries + 1
    }

    fn len(&self) -> usize {
        self.entries + 2
    }
}

/// The state of `key` in one leaf state, for the key interval of a read
/// (ADR-103): its committed writer, or the membership generation of the leaf
/// for a key with no writer. A writer does not come back after the key
/// changes, and the generation only grows, so two leaf states with the same
/// key state show the key unchanged between them. It is `None` when the leaf
/// state does not hold the key, or when an exclusive holder or a drop can change
/// the key without a new leaf state.
pub(super) fn key_state(node: &Node, key: &[u8]) -> Option<KeyState> {
    let leaf = node.as_leaf()?;
    if is_dropping(node) || node.is_below_range(key) || !node.covers(key) {
        return None;
    }
    let entry = leaf.lookup(key);
    if entry.is_some_and(|entry| {
        matches!(entry.lock_type(), LockType::Write | LockType::Create)
            && !entry.lock_holders().is_empty()
    }) {
        return None;
    }
    match entry.and_then(|entry| entry.current.writer()) {
        Some(writer) => Some((Some(*writer), None)),
        None => Some((None, Some(absent_key_state(node)?))),
    }
}

/// The state that every absent key of a leaf state shares: its membership
/// generation, which changes with each create or delete in the leaf. It is
/// `None` when a drop can remove the keys without a new leaf state.
fn absent_key_state(node: &Node) -> Option<u64> {
    (!is_dropping(node)).then(|| node.locks().membership_generation())
}

/// Reports whether a leaf state has a drop intent. The commit of the drop
/// removes every key of the leaf without a new leaf state, so the status of
/// the keys at a past point is unknown.
fn is_dropping(node: &Node) -> bool {
    node.locks().drop_intent().is_some()
}

#[cfg(test)]
mod tests {
    use glassdb_data::NodeId;

    use super::*;
    use crate::{CurrentState, LeafEntry};

    #[test]
    fn key_state_is_the_writer_or_the_generation_of_an_absent_key() {
        let writer = TxId::with_priority(1, b"writer");
        let holder = TxId::with_priority(2, b"holder");
        let leaf = |entries: Vec<LeafEntry>| {
            Node::leaf(LeafBody::from_entries(entries)).with_high_key(Some(b"m".to_vec()))
        };
        let written = LeafEntry::new(b"a".to_vec()).with_current(CurrentState::External { writer });
        let node = leaf(vec![written.clone()]);
        assert_eq!(key_state(&node, b"a"), Some((Some(writer), None)));
        // An absent key has the generation of the leaf, which changes with
        // its key membership.
        let generation = node.locks().membership_generation();
        assert_eq!(key_state(&node, b"b"), Some((None, Some(generation))));
        let mut grown = node.clone();
        let mut locks = grown.locks().clone();
        locks.advance_membership_generation();
        grown.set_locks(locks);
        assert_ne!(key_state(&grown, b"b"), key_state(&node, b"b"));
        // The leaf state does not hold a key at or after its high key.
        assert_eq!(key_state(&node, b"z"), None);

        // A read lock does not change the key, and a write lock can.
        let mut read_locked = written.clone();
        read_locked.acquire_read_lock(holder);
        assert_eq!(
            key_state(&leaf(vec![read_locked]), b"a"),
            Some((Some(writer), None))
        );
        let mut write_locked = written;
        write_locked.replace_write_lock(holder);
        assert_eq!(key_state(&leaf(vec![write_locked]), b"a"), None);
    }

    #[test]
    fn a_leaf_carries_the_parts_that_keep_their_value() {
        let writer = |n: u8| TxId::with_priority(u64::from(n), &[n]);
        let entry = |key: &[u8], n: u8| {
            LeafEntry::new(key.to_vec()).with_current(CurrentState::External { writer: writer(n) })
        };
        let leaf = |entries: Vec<LeafEntry>| {
            Node::leaf(LeafBody::from_entries(entries)).with_high_key(Some(b"m".to_vec()))
        };
        let old = leaf(vec![entry(b"a", 1), entry(b"b", 2)]);
        let new = leaf(vec![entry(b"a", 1), entry(b"b", 3), entry(b"c", 4)]);
        // The slots of `old` are a, b, the generation, and the membership.
        assert_eq!(
            LeafParts::same_parts(&old, &new),
            vec![Some(0), None, None, Some(2), Some(3)]
        );
        assert_eq!(
            LeafParts::key(&new, b"a"),
            Some(((Some(writer(1)), None), 0))
        );
        // An absent key uses the slot of the generation.
        let generation = new.locks().membership_generation();
        assert_eq!(
            LeafParts::key(&new, b"d"),
            Some(((None, Some(generation)), 3))
        );
        assert_eq!(LeafParts::membership(&new).map(|(_, slot)| slot), Some(4));

        // A key with an exclusive holder does not carry its start.
        let mut locked = entry(b"a", 1);
        locked.replace_write_lock(writer(5));
        assert_eq!(LeafParts::same_parts(&old, &leaf(vec![locked]))[0], None);

        // A new generation ends the start of the absent keys and of the key
        // membership.
        let mut grown = old.clone();
        let mut locks = grown.locks().clone();
        locks.advance_membership_generation();
        grown.set_locks(locks);
        assert_eq!(
            LeafParts::same_parts(&old, &grown),
            vec![Some(0), Some(1), None, None]
        );
    }

    #[test]
    fn a_leaf_with_a_drop_intent_keeps_no_part() {
        let writer = TxId::with_priority(1, b"writer");
        let written = LeafEntry::new(b"a".to_vec()).with_current(CurrentState::External { writer });
        let live = Node::leaf(LeafBody::from_entries(vec![written]));
        let mut dropping = live.clone();
        assert!(
            dropping
                .locks_mut()
                .install_drop_intent(TxId::with_priority(2, b"drop"))
        );

        assert_eq!(key_state(&dropping, b"a"), None);
        assert_eq!(key_state(&dropping, b"b"), None);
        assert_eq!(membership_state(&dropping), None);
        for (old, new) in [(&live, &dropping), (&dropping, &live)] {
            assert!(LeafParts::same_parts(old, new).iter().all(Option::is_none));
        }
    }

    #[test]
    fn membership_state_is_the_generation_and_the_range_of_a_leaf() {
        let writer = TxId::with_priority(1, b"writer");
        let holder = TxId::with_priority(2, b"holder");
        let written = LeafEntry::new(b"a".to_vec()).with_current(CurrentState::External { writer });
        let node = Node::leaf(LeafBody::from_entries(vec![written.clone()]))
            .with_high_key(Some(b"m".to_vec()));
        let state = membership_state(&node);
        assert!(state.is_some());

        // An overwrite of a key keeps the key membership.
        let mut overwritten = written;
        overwritten.replace_write_lock(holder);
        let overwritten = Node::leaf(LeafBody::from_entries(vec![overwritten]))
            .with_high_key(Some(b"m".to_vec()));
        assert_eq!(membership_state(&overwritten), state);

        // A new generation or a new range is a new key membership.
        let mut grown = node.clone();
        let mut locks = grown.locks().clone();
        locks.advance_membership_generation();
        grown.set_locks(locks);
        assert_ne!(membership_state(&grown), state);
        assert_ne!(
            membership_state(&node.clone().with_high_key(Some(b"z".to_vec()))),
            state
        );
        assert_ne!(
            membership_state(&node.clone().with_low_key(b"0".to_vec())),
            state
        );

        // A membership writer can change the key membership at an unknown
        // point.
        let mut held = node.clone();
        held.locks_mut().add_membership_writer(holder);
        assert_eq!(membership_state(&held), None);

        // A drain moves the keys of the range to the target of the merge.
        let mut drained = node;
        drained.drain(NodeId::from_bytes([1; 16]));
        assert_eq!(membership_state(&drained), None);
    }
}
