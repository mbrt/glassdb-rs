//! Collection record representation and compare-and-swap storage (ADR-050).
//!
//! The collection record (`{prefix}/_i`) contains the subcollection directory
//! and lifecycle/topology coordination. The B-link tree begins independently at
//! `{prefix}/_r`, so data-path mutations cannot conflict with this record.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb_data::{CollectionAddress, CollectionId, CollectionName, ObjectPath, TxId};
use glassdb_proto as pb;
use prost::Message;

use crate::backup_mark::{InstantDirectory, RecordMark, decode_children, encode_children};
use crate::cached_store::{
    CachedStore, CasResult, CasRetries, Codec, CutSearch, CutTarget, Decision, Fenced, NoParts,
    Observation, Requirement, Sequenced,
};
use crate::error::StorageError;
use crate::lock::SharedExclusiveLock;
use crate::wire_id::{decode_id, decode_optional_id};

/// A decoded collection record.
///
/// Child bindings are held in a sorted map so iteration and encoding are
/// canonical regardless of insertion order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionRecord {
    children: BTreeMap<CollectionName, CollectionId>,
    directory_lock: SharedExclusiveLock,
    directory_generation: u64,
    topology_freeze: Option<TxId>,
    backup_freeze: Option<TxId>,
    backup_mark: Option<RecordMark>,
    topology_participants: BTreeSet<TxId>,
    /// Changes on each change of the record, from a random start at its
    /// creation (ADR-106, ADR-109). Only the collection store sets it.
    record_sequence: u32,
}

impl Sequenced for CollectionRecord {
    fn sequence(&self) -> u32 {
        self.record_sequence
    }

    fn following(mut self, expected: &CollectionRecord) -> Self {
        self.record_sequence = expected.record_sequence.wrapping_add(1);
        self
    }
}

impl CollectionRecord {
    /// Creates an empty collection record with no child bindings.
    pub fn new() -> Self {
        CollectionRecord {
            children: BTreeMap::new(),
            directory_lock: SharedExclusiveLock::default(),
            directory_generation: 0,
            topology_freeze: None,
            backup_freeze: None,
            backup_mark: None,
            topology_participants: BTreeSet::new(),
            record_sequence: 0,
        }
    }

    /// Returns the record as a newly created one, with a random start of its
    /// record sequence.
    fn created(mut self) -> Self {
        self.record_sequence = crate::sequence::random_start();
        self
    }

    /// Returns the collection ID bound to direct child `name`.
    pub fn child(&self, name: &CollectionName) -> Option<CollectionId> {
        self.children.get(name).copied()
    }

    /// Adds a valid direct child binding, returning whether the name was vacant.
    pub fn add_child(
        &mut self,
        name: CollectionName,
        id: CollectionId,
    ) -> Result<bool, StorageError> {
        use std::collections::btree_map::Entry;

        if id.is_root() {
            return Err(StorageError::other(
                "a child cannot use the reserved root collection ID",
            ));
        }
        Ok(match self.children.entry(name) {
            Entry::Vacant(entry) => {
                entry.insert(id);
                true
            }
            Entry::Occupied(_) => false,
        })
    }

    /// Removes a direct child binding, returning its former collection ID.
    pub fn remove_child(&mut self, name: &CollectionName) -> Option<CollectionId> {
        self.children.remove(name)
    }

    /// Iterates child bindings in canonical raw-name order.
    pub fn children(&self) -> impl Iterator<Item = (&CollectionName, CollectionId)> {
        self.children.iter().map(|(name, id)| (name, *id))
    }

    /// Returns the lock coordinating the direct-child directory.
    pub fn directory_lock(&self) -> &SharedExclusiveLock {
        &self.directory_lock
    }

    /// Returns the directory activity generation.
    pub fn directory_generation(&self) -> u64 {
        self.directory_generation
    }

    /// Installs a shared directory holder.
    pub fn add_directory_reader(&mut self, id: TxId) {
        self.directory_lock.add_reader(id);
    }

    /// Installs an exclusive directory holder.
    pub fn set_directory_writer(&mut self, id: TxId) {
        self.directory_lock.set_writer(id);
    }

    /// Removes one directory holder.
    pub fn remove_directory_holder(&mut self, id: &TxId) -> bool {
        self.directory_lock.remove(id)
    }

    /// Records one committed directory mutation batch.
    pub fn advance_directory_generation(&mut self) {
        self.directory_generation = self.directory_generation.wrapping_add(1);
    }

    /// Returns the transaction currently freezing collection topology.
    pub fn topology_freeze(&self) -> Option<&TxId> {
        self.topology_freeze.as_ref()
    }

    /// Installs a topology freeze if no other transaction owns it.
    pub fn set_topology_freeze(&mut self, id: TxId) -> bool {
        if self
            .topology_freeze
            .as_ref()
            .is_some_and(|holder| holder != &id)
        {
            return false;
        }
        self.topology_freeze = Some(id);
        true
    }

    /// Clears a topology freeze owned by `id`.
    pub fn remove_topology_freeze(&mut self, id: &TxId) -> bool {
        if self.topology_freeze.as_ref() != Some(id) {
            return false;
        }
        self.topology_freeze = None;
        true
    }

    /// Returns the freeze identity of a backup that allows no new topology
    /// participant (ADR-122).
    pub fn backup_freeze(&self) -> Option<&TxId> {
        self.backup_freeze.as_ref()
    }

    /// Installs the backup freeze of `id` if no other backup holds one.
    pub fn set_backup_freeze(&mut self, id: TxId) -> bool {
        if self
            .backup_freeze
            .as_ref()
            .is_some_and(|holder| holder != &id)
        {
            return false;
        }
        self.backup_freeze = Some(id);
        true
    }

    /// Clears a backup freeze held by `id`.
    pub fn remove_backup_freeze(&mut self, id: &TxId) -> bool {
        if self.backup_freeze.as_ref() != Some(id) {
            return false;
        }
        self.backup_freeze = None;
        true
    }

    /// Returns the mark of a backup on this record (ADR-126).
    pub fn backup_mark(&self) -> Option<&RecordMark> {
        self.backup_mark.as_ref()
    }

    /// Puts `mark` on the record if it has no mark of another backup.
    /// Returns whether the record has `mark` now. The caller removes a mark
    /// that has no effect first.
    #[must_use]
    pub fn install_backup_mark(&mut self, mark: RecordMark) -> bool {
        match &self.backup_mark {
            Some(current) => current.instant() == mark.instant(),
            None => {
                self.backup_mark = Some(mark);
                true
            }
        }
    }

    /// Removes the mark of the backup with the instant identity `instant`,
    /// with its instant body. Returns whether it did.
    pub fn remove_backup_mark(&mut self, instant: &TxId) -> bool {
        if self.backup_mark.as_ref().map(RecordMark::instant) != Some(instant) {
            return false;
        }
        self.backup_mark = None;
        true
    }

    /// Keeps `observed`, the state of this record before a change, as the
    /// instant body of its backup mark, unless the mark keeps one (ADR-126).
    /// Call it for a change of the directory after the backup instant.
    /// Returns whether it kept `observed`.
    pub fn keep_instant_directory(&mut self, observed: &CollectionRecord) -> bool {
        let Some(mark) = self.backup_mark.as_mut() else {
            return false;
        };
        mark.keep(InstantDirectory {
            children: observed.children.clone(),
            directory_lock: observed.directory_lock.clone(),
        })
    }

    /// Returns structural operations that joined collection topology.
    pub fn topology_participants(&self) -> impl Iterator<Item = &TxId> {
        self.topology_participants.iter()
    }

    /// Joins collection topology unless a different transaction froze it.
    pub fn add_topology_participant(&mut self, id: TxId) -> bool {
        let frozen = |freeze: &Option<TxId>| freeze.as_ref().is_some_and(|holder| holder != &id);
        if frozen(&self.topology_freeze) || frozen(&self.backup_freeze) {
            return false;
        }
        self.topology_participants.insert(id);
        true
    }

    /// Removes a structural topology participant.
    pub fn remove_topology_participant(&mut self, id: &TxId) -> bool {
        self.topology_participants.remove(id)
    }

    /// Encodes the record to its canonical protobuf body.
    pub fn encode(&self) -> Vec<u8> {
        self.to_pb().encode_to_vec()
    }

    /// Returns the canonical protobuf size without allocating the encoded body.
    pub fn encoded_len(&self) -> usize {
        self.to_pb().encoded_len()
    }

    /// Returns the encoded size without transient coordination holders.
    pub fn content_encoded_len(&self) -> usize {
        let mut record = self.clone();
        record.directory_lock = SharedExclusiveLock::default();
        record.topology_freeze = None;
        record.backup_freeze = None;
        record.topology_participants.clear();
        record.encoded_len()
    }

    /// Decodes a collection record from its protobuf body.
    pub fn decode(buf: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::CollectionRecord::decode(buf)
            .map_err(|e| StorageError::with_source("unmarshalling collection record", e))?;
        Ok(CollectionRecord {
            children: decode_children(raw.children)?,
            directory_lock: SharedExclusiveLock::from_pb(raw.directory_lock).map_err(|_| {
                StorageError::other("collection record has an invalid directory lock")
            })?,
            directory_generation: raw.directory_generation,
            topology_freeze: decode_optional_id(
                &raw.topology_freeze,
                "collection record has an invalid topology freeze",
            )?,
            backup_freeze: decode_optional_id(
                &raw.backup_freeze,
                "collection record has an invalid backup freeze",
            )?,
            backup_mark: RecordMark::from_pb(raw.backup_mark)?,
            topology_participants: raw
                .topology_participants
                .iter()
                .map(|id| decode_id(id, "collection record has an invalid topology participant"))
                .collect::<Result<_, _>>()?,
            record_sequence: raw.record_sequence,
        })
    }

    fn to_pb(&self) -> pb::CollectionRecord {
        // Children are already canonical via the BTreeMap.
        pb::CollectionRecord {
            children: encode_children(&self.children),
            directory_lock: (!self.directory_lock.is_empty()).then(|| self.directory_lock.to_pb()),
            directory_generation: self.directory_generation,
            topology_freeze: self
                .topology_freeze
                .as_ref()
                .map(|id| id.as_bytes().to_vec())
                .unwrap_or_default(),
            topology_participants: self
                .topology_participants
                .iter()
                .map(|id| id.as_bytes().to_vec())
                .collect(),
            record_sequence: self.record_sequence,
            backup_freeze: self
                .backup_freeze
                .as_ref()
                .map(|id| id.as_bytes().to_vec())
                .unwrap_or_default(),
            backup_mark: self.backup_mark.as_ref().map(RecordMark::to_pb),
        }
    }
}

impl Default for CollectionRecord {
    fn default() -> Self {
        CollectionRecord::new()
    }
}

impl Codec for CollectionRecord {
    type Value = CollectionRecord;
    type Parts = NoParts;

    fn decode(_path: &ObjectPath, body: &[u8]) -> Result<Self::Value, StorageError> {
        CollectionRecord::decode(body)
    }

    fn encode(_path: &ObjectPath, record: &Self::Value) -> Result<Vec<u8>, StorageError> {
        Ok(record.encode())
    }

    fn size(record: &Self::Value) -> usize {
        record.encoded_len()
    }

    fn accepts(path: &ObjectPath) -> bool {
        matches!(path, ObjectPath::CollectionRecord { .. })
    }

    fn name() -> &'static str {
        "collection record"
    }
}

/// Reads and compare-and-swaps collection metadata records.
#[derive(Clone)]
pub struct CollectionStore {
    records: crate::cached_store::TypedCachedStore<CollectionRecord>,
    /// The bound on the parallel checks of one batch of records.
    parallelism: NonZeroUsize,
}

impl CollectionStore {
    /// Creates an empty record of `collection` directly on `backend` if the
    /// path is empty, and checks that a present record decodes. It needs no
    /// store. Like every create, it starts at a random record sequence
    /// (ADR-109).
    pub async fn ensure_record_on<B>(
        backend: &B,
        collection: &CollectionAddress,
    ) -> Result<(), StorageError>
    where
        B: glassdb_backend::Backend + ?Sized,
    {
        let path = ObjectPath::CollectionRecord {
            collection: collection.clone(),
        }
        .to_string();
        match backend
            .write_if_not_exists(&path, CollectionRecord::new().created().encode())
            .await
        {
            Ok(_) => Ok(()),
            Err(glassdb_backend::BackendError::Precondition) => {
                CollectionRecord::decode(&backend.read(&path).await?.contents)?;
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Creates a collection store over the shared decoded-object cache. A
    /// batch of record checks runs at most `parallelism` checks at a time.
    pub fn new(objects: CachedStore, parallelism: NonZeroUsize) -> Self {
        CollectionStore {
            records: objects.typed(),
            parallelism,
        }
    }

    /// Adds retained record observations to a cut search (ADR-097).
    pub fn add_records_to_cut(
        &self,
        search: &mut CutSearch,
        observations: &[Observation<CollectionRecord>],
    ) -> Result<(), StorageError> {
        self.records.add_to_cut(search, observations)
    }

    /// Checks the record observations that do not reach a cut target.
    pub async fn refresh_records_for_cut(
        &self,
        observations: &[Observation<CollectionRecord>],
        target: &CutTarget,
    ) -> Result<bool, StorageError> {
        self.records
            .refresh_for_cut(observations, target, self.parallelism)
            .await
    }

    /// Loads a collection record, or returns [`StorageError::NotFound`].
    pub async fn load_record(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<(CollectionRecord, Observation<CollectionRecord>), StorageError> {
        let observed = self.load_record_state(collection, requirement).await?;
        let record = observed
            .value()
            .map(|record| record.as_ref().clone())
            .ok_or(StorageError::NotFound)?;
        Ok((record, observed))
    }

    /// Loads the exact record observation, including observed absence.
    pub async fn load_record_state(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<Observation<CollectionRecord>, StorageError> {
        self.records
            .read(
                ObjectPath::CollectionRecord {
                    collection: collection.clone(),
                },
                requirement,
            )
            .await
    }

    /// Compare-and-swaps a collection record.
    pub async fn store_record(
        &self,
        record: &CollectionRecord,
        expected: &Observation<CollectionRecord>,
    ) -> Result<bool, StorageError> {
        let record = following(expected, record.clone())?;
        match self.records.replace(expected, Arc::new(record)).await {
            Ok(CasResult::Applied(_)) => Ok(true),
            Ok(CasResult::Rejected) | Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Changes the record of `collection` with one writer until `decide` gives
    /// a result, as [`NodeStore::converge`](crate::NodeStore::converge) does
    /// for a node. Each CAS that comes back in doubt is fenced before the
    /// convergence decides again (ADR-106), so `decide` must give the same
    /// result on a state that its own CAS changed.
    ///
    /// Returns [`Fenced::InDoubt`] when the fence of a CAS is in doubt too, so
    /// that CAS can still land. Any other error comes from a read or from
    /// `decide`, and no CAS of the convergence can land after it.
    ///
    /// `retries` applies to each run between two fences. A fence starts a new
    /// run, so a [`CasRetries::Bounded`] budget can lose more CASes in total.
    pub async fn converge<T, E, F, Fut>(
        &self,
        collection: &CollectionAddress,
        proof: Requirement,
        retries: CasRetries,
        decide: F,
    ) -> Result<Fenced<CollectionRecord, T>, E>
    where
        E: From<StorageError>,
        F: FnMut(CollectionRecord, Observation<CollectionRecord>) -> Fut,
        Fut: Future<Output = Result<Decision<CollectionRecord, T>, E>>,
    {
        let path = ObjectPath::CollectionRecord {
            collection: collection.clone(),
        };
        self.records
            .converge_fenced(path, proof, retries, decide)
            .await
    }

    /// Creates a collection record if absent.
    pub async fn create_record(
        &self,
        collection: &CollectionAddress,
        record: &CollectionRecord,
    ) -> Result<bool, StorageError> {
        Ok(self
            .create_record_observed(collection, record)
            .await?
            .is_some())
    }

    /// Creates a record and returns its installed observation.
    pub async fn create_record_observed(
        &self,
        collection: &CollectionAddress,
        record: &CollectionRecord,
    ) -> Result<Option<Observation<CollectionRecord>>, StorageError> {
        let path = ObjectPath::CollectionRecord {
            collection: collection.clone(),
        };
        match self
            .records
            .create(path, None, Arc::new(record.clone().created()))
            .await?
        {
            CasResult::Applied(receipt) => Ok(Some(receipt.into_installed())),
            CasResult::Rejected => Ok(None),
        }
    }

    /// Deletes an exact record observation, converging if it is missing.
    pub async fn delete_record(
        &self,
        expected: &Observation<CollectionRecord>,
    ) -> Result<(), StorageError> {
        self.records.delete(expected).await?;
        Ok(())
    }
}

/// Returns `record` as the change that follows the observed state, so that the
/// replace never restores an earlier state of the record (ADR-106).
fn following(
    expected: &Observation<CollectionRecord>,
    record: CollectionRecord,
) -> Result<CollectionRecord, StorageError> {
    let current = expected.value().ok_or_else(|| {
        StorageError::other("a collection record replace needs an observed record")
    })?;
    Ok(record.following(current))
}

#[cfg(test)]
mod tests;
