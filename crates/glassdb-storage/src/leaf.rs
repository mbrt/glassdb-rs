//! A leaf body: its in-memory view and canonical protobuf encoding (ADR-017).
//!
//! A leaf is the coordination unit for a contiguous range of keys (the leaf
//! body of the ADR-031 B-link tree): it is at once the per-key lock table, the
//! MVCC current-writer index, and the key directory. Its body is the
//! compare-and-swap unit, so the encoding is canonical (entries sorted by key,
//! holder sets sorted) and golden-anchored.
//!
//! This module defines inert data types, their pure lock transitions, and
//! canonical encoding. It contains no conflict policy and performs no I/O.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use glassdb_data::{ID_BYTES, TxId};
use glassdb_proto as pb;
use prost::Message;

use crate::error::StorageError;
use crate::lock::{KeyLockState, LockType, lock_type_to_proto};
use crate::wire_id::decode_id;
use crate::wire_size::{
    length_delimited_field, nonempty_length_delimited_field, nonzero_varint_field,
    present_varint_field,
};

const ENTRY_KEY_TAG: u32 = 1;
const ENTRY_LOCK_TYPE_TAG: u32 = 2;
const ENTRY_LOCKED_BY_TAG: u32 = 3;
const ENTRY_CURRENT_TAG: u32 = 4;
const CURRENT_WRITER_TAG: u32 = 1;
const CURRENT_EXTERNAL_TAG: u32 = 2;
const CURRENT_INLINE_TAG: u32 = 3;
const CURRENT_TOMBSTONE_TAG: u32 = 4;

/// A key's committed current value (ADR-051): the writer that produced it plus
/// where the value itself lives.
///
/// `writer` is the optimistic-validation token the commit path compares. It
/// identifies the writer, but it does not always refer to a transaction
/// record: a direct commit publishes [`CurrentState::Inline`] without ever
/// writing one.
///
/// An inline value is authoritative latest-value evidence. Readers return it
/// directly, without consulting the writer's transaction status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CurrentState {
    /// The key has no committed value yet.
    #[default]
    Absent,
    /// The value lives in the writer's transaction record.
    External { writer: TxId },
    /// The value is authoritative here in the leaf entry.
    Inline { writer: TxId, value: Arc<[u8]> },
    /// The writer deleted the key.
    Tombstone { writer: TxId },
}

impl CurrentState {
    /// The writer of this value, or `None` when the key has no committed value.
    pub fn writer(&self) -> Option<&TxId> {
        match self {
            CurrentState::Absent => None,
            CurrentState::External { writer }
            | CurrentState::Inline { writer, .. }
            | CurrentState::Tombstone { writer } => Some(writer),
        }
    }

    /// The authoritative inline bytes, or `None` when the value is not inline.
    pub fn inline(&self) -> Option<&Arc<[u8]>> {
        match self {
            CurrentState::Inline { value, .. } => Some(value),
            _ => None,
        }
    }

    /// The inline payload's size, or zero when the value is not inline. The
    /// unit of the per-leaf inline budget.
    pub fn inline_len(&self) -> usize {
        self.inline().map_or(0, |value| value.len())
    }

    /// Reports whether the current state is a tombstone.
    pub fn is_tombstone(&self) -> bool {
        matches!(self, CurrentState::Tombstone { .. })
    }

    /// Reports whether the key currently exists: it has a committed value that
    /// is not a tombstone.
    pub fn exists(&self) -> bool {
        matches!(
            self,
            CurrentState::External { .. } | CurrentState::Inline { .. }
        )
    }
}

/// One key's coordination state within a leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafEntry {
    /// Raw user key bytes; also the entry's sort key.
    pub key: Vec<u8>,
    /// The key's committed current value, separate from the lock state above.
    pub current: CurrentState,
    lock: KeyLockState,
}

impl LeafEntry {
    /// Creates an unlocked entry for `key` with no committed value.
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        LeafEntry {
            key: key.into(),
            current: CurrentState::Absent,
            lock: KeyLockState::default(),
        }
    }

    /// Sets the committed current state while preserving this entry's lock.
    pub fn with_current(mut self, current: CurrentState) -> Self {
        self.current = current;
        self
    }

    /// Returns the lock type currently held on this entry.
    pub fn lock_type(&self) -> LockType {
        self.lock.lock_type()
    }

    /// Returns the transactions holding this entry's lock.
    pub fn lock_holders(&self) -> &[TxId] {
        self.lock.holders()
    }

    /// Reports whether `id` holds this entry's lock.
    pub fn is_locked_by(&self, id: &TxId) -> bool {
        self.lock.contains(id)
    }

    /// Acquires a shared-read hold for `holder`.
    pub fn acquire_read_lock(&mut self, holder: TxId) {
        self.lock.acquire_read(holder);
    }

    /// Replaces the key lock with one exclusive writer.
    pub fn replace_write_lock(&mut self, holder: TxId) {
        self.replace_lock(KeyLockState::write(holder));
    }

    /// Replaces the key lock with one exclusive creator.
    pub fn replace_create_lock(&mut self, holder: TxId) {
        self.replace_lock(KeyLockState::create(holder));
    }

    /// Replaces the key lock with a validated state.
    pub fn replace_lock(&mut self, lock: KeyLockState) {
        self.lock = lock;
    }

    /// Releases `holder` from this entry's lock.
    pub fn release_lock(&mut self, holder: &TxId) -> bool {
        self.lock.release(holder)
    }

    /// Reports whether the key exists: it has a committed value and is not
    /// tombstoned.
    pub fn exists(&self) -> bool {
        self.current.exists()
    }

    /// Returns this entry's exact canonical protobuf size without allocating a
    /// protobuf message.
    pub fn encoded_len(&self) -> usize {
        let lock_type = lock_type_to_proto(self.lock_type()) as u64;
        nonempty_length_delimited_field(ENTRY_KEY_TAG, self.key.len())
            + nonzero_varint_field(ENTRY_LOCK_TYPE_TAG, lock_type)
            + self
                .lock_holders()
                .iter()
                .map(|holder| length_delimited_field(ENTRY_LOCKED_BY_TAG, holder.as_bytes().len()))
                .sum::<usize>()
            + current_state_field_len(&self.current)
    }

    /// Reports whether an ordinary mutation left no coordination or committed
    /// state to retain. Tombstones are excluded here because only the
    /// restructurer's generation-aware compaction may reclaim them (ADR-062).
    pub fn is_vestigial(&self) -> bool {
        self.lock_holders().is_empty() && matches!(self.current, CurrentState::Absent)
    }

    /// Returns the encoded size of the largest fixed coordination shape GlassDB
    /// can add for `key_len`: one write holder and an external current writer.
    /// Inline payloads are sized exactly through [`LeafEntry::encoded_len`]
    /// instead.
    pub(crate) fn worst_case_encoded_len(key_len: usize) -> usize {
        let id_len = ID_BYTES;
        let current_len = nonempty_length_delimited_field(CURRENT_WRITER_TAG, id_len)
            + present_varint_field(CURRENT_EXTERNAL_TAG, 1);
        nonempty_length_delimited_field(ENTRY_KEY_TAG, key_len)
            + nonzero_varint_field(
                ENTRY_LOCK_TYPE_TAG,
                lock_type_to_proto(LockType::Write) as u64,
            )
            + length_delimited_field(ENTRY_LOCKED_BY_TAG, id_len)
            + length_delimited_field(ENTRY_CURRENT_TAG, current_len)
    }
}

fn current_state_field_len(current: &CurrentState) -> usize {
    let (writer, state_len) = match current {
        CurrentState::Absent => return 0,
        CurrentState::External { writer } => {
            (writer, present_varint_field(CURRENT_EXTERNAL_TAG, 1))
        }
        CurrentState::Inline { writer, value } => (
            writer,
            length_delimited_field(CURRENT_INLINE_TAG, value.len()),
        ),
        CurrentState::Tombstone { writer } => {
            (writer, present_varint_field(CURRENT_TOMBSTONE_TAG, 1))
        }
    };
    let current_len =
        nonempty_length_delimited_field(CURRENT_WRITER_TAG, writer.as_bytes().len()) + state_len;
    length_delimited_field(ENTRY_CURRENT_TAG, current_len)
}

/// A decoded leaf: the leaf entries for the keys that map to it.
///
/// Entries are stored keyed by their raw key bytes, so iteration and encoding
/// are in canonical key order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeafBody {
    entries: BTreeMap<Vec<u8>, LeafEntry>,
}

impl LeafBody {
    /// Creates an empty leaf.
    pub fn new() -> Self {
        LeafBody::default()
    }

    /// Builds a leaf from entries, keyed by their `key`. If two entries share a
    /// key the later one wins.
    pub fn from_entries<I: IntoIterator<Item = LeafEntry>>(entries: I) -> Self {
        let entries = entries.into_iter().map(|e| (e.key.clone(), e)).collect();
        LeafBody { entries }
    }

    /// Returns the entry for `key`, or `None` if the leaf has no record of it.
    pub fn lookup(&self, key: &[u8]) -> Option<&LeafEntry> {
        self.entries.get(key)
    }

    /// Reports whether `key` exists (has a committed value and is not
    /// tombstoned).
    pub fn exists(&self, key: &[u8]) -> bool {
        self.lookup(key).is_some_and(LeafEntry::exists)
    }

    /// Iterates the entries in canonical (key-sorted) order.
    pub fn entries(&self) -> impl Iterator<Item = &LeafEntry> {
        self.entries.values()
    }

    /// Number of entries in the leaf.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Reports whether the leaf has no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Splits the leaf at its median key: retains the lower half in `self` and
    /// returns the upper half together with the split key — the first key of the
    /// upper half, which is the inclusive lower bound of the returned leaf (and
    /// the exclusive high-key of the retained one). The single home for the
    /// B-link leaf half-split (ADR-031). Requires at least two entries; the
    /// caller must not split a leaf that cannot be divided (a single hot key).
    pub fn split_off_median(&mut self) -> (LeafBody, Vec<u8>) {
        debug_assert!(
            self.entries.len() >= 2,
            "cannot split a leaf with fewer than two entries"
        );
        let mid = self.entries.len() / 2;
        let split_key = self
            .entries
            .keys()
            .nth(mid)
            .cloned()
            .expect("median index is in range");
        // `split_off` keeps keys < split_key in `self` and returns keys >=.
        let upper = self.entries.split_off(&split_key);
        (LeafBody { entries: upper }, split_key)
    }

    /// Splits the leaf at `split_key` like [`LeafBody::split_off_median`], and
    /// returns the upper half. Returns none, and keeps the leaf, when one half
    /// would be empty.
    pub fn split_off_at(&mut self, split_key: &[u8]) -> Option<LeafBody> {
        if !self.divides_at(split_key) {
            return None;
        }
        let upper = self.entries.split_off(split_key);
        Some(LeafBody { entries: upper })
    }

    /// Reports whether a split at `split_key` leaves entries in both halves.
    pub fn divides_at(&self, split_key: &[u8]) -> bool {
        let lower = (Bound::Unbounded, Bound::Excluded(split_key));
        let upper = (Bound::Included(split_key), Bound::Unbounded);
        self.entries.range::<[u8], _>(lower).next().is_some()
            && self.entries.range::<[u8], _>(upper).next().is_some()
    }

    /// Returns the split key of [`LeafBody::split_off_median`], or none when
    /// the leaf has fewer than two entries.
    pub fn median_key(&self) -> Option<&[u8]> {
        if self.entries.len() < 2 {
            return None;
        }
        self.entries
            .keys()
            .nth(self.entries.len() / 2)
            .map(Vec::as_slice)
    }

    /// Encodes the leaf to its canonical protobuf body (the CAS unit).
    pub fn encode(&self) -> Vec<u8> {
        self.to_pb().encode_to_vec()
    }

    /// The encoded body length in bytes without materializing the bytes — a
    /// cheap byte-cap check for the split-candidate feed (ADR-031).
    pub fn encoded_len(&self) -> usize {
        self.to_pb().encoded_len()
    }

    /// Decodes a leaf from its protobuf body.
    pub fn decode(buf: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::LeafBody::decode(buf)
            .map_err(|e| StorageError::with_source("unmarshalling leaf", e))?;
        LeafBody::from_pb(raw)
    }

    /// Builds the canonical protobuf message for the leaf's entries. Shared with
    /// the B-link leaf encoding (ADR-031), where a leaf embeds this as a node
    /// body.
    pub(crate) fn to_pb(&self) -> pb::LeafBody {
        let entries = self.entries.values().map(entry_to_proto).collect();
        pb::LeafBody { entries }
    }

    /// Rebuilds a leaf from its protobuf message, the inverse of [`to_pb`].
    ///
    /// [`to_pb`]: Self::to_pb
    pub(crate) fn from_pb(raw: pb::LeafBody) -> Result<Self, StorageError> {
        let mut entries = BTreeMap::new();
        for e in raw.entries {
            let entry = entry_from_proto(e)?;
            if entries.insert(entry.key.clone(), entry).is_some() {
                return Err(StorageError::other(
                    "leaf contains duplicate entries for a key",
                ));
            }
        }
        Ok(LeafBody { entries })
    }
}

fn entry_to_proto(e: &LeafEntry) -> pb::LeafEntry {
    let (lock_type, locked_by) = e.lock.to_wire();
    pb::LeafEntry {
        key: e.key.clone(),
        lock_type,
        locked_by,
        current: current_to_proto(&e.current),
    }
}

fn entry_from_proto(e: pb::LeafEntry) -> Result<LeafEntry, StorageError> {
    let lock = KeyLockState::from_wire(e.lock_type, e.locked_by)
        .map_err(|_| StorageError::other("leaf entry has an invalid lock"))?;
    Ok(LeafEntry {
        key: e.key,
        lock,
        current: current_from_proto(e.current)?,
    })
}

fn current_to_proto(current: &CurrentState) -> Option<pb::CurrentState> {
    use pb::current_state::State;

    let (writer, state) = match current {
        CurrentState::Absent => return None,
        CurrentState::External { writer } => (writer, State::External(true)),
        CurrentState::Inline { writer, value } => (writer, State::Inline(value.to_vec())),
        CurrentState::Tombstone { writer } => (writer, State::Tombstone(true)),
    };
    Some(pb::CurrentState {
        writer: writer.as_bytes().to_vec(),
        state: Some(state),
    })
}

fn current_from_proto(raw: Option<pb::CurrentState>) -> Result<CurrentState, StorageError> {
    use pb::current_state::State;

    let Some(raw) = raw else {
        return Ok(CurrentState::Absent);
    };
    // A current value without a valid writer or without a state tag is not a
    // state any mutation can produce: reject it rather than guess which half is
    // authoritative.
    let writer = decode_id(
        &raw.writer,
        "leaf entry current value has an invalid writer",
    )?;
    match raw.state {
        Some(State::External(_)) => Ok(CurrentState::External { writer }),
        Some(State::Inline(value)) => Ok(CurrentState::Inline {
            writer,
            value: Arc::from(value),
        }),
        Some(State::Tombstone(_)) => Ok(CurrentState::Tombstone { writer }),
        None => Err(StorageError::other(
            "leaf entry current value has no state tag",
        )),
    }
}

#[cfg(test)]
mod tests;
