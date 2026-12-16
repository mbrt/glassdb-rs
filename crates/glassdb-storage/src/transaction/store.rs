//! Transaction-record persistence. Ported from the Go
//! `internal/storage/tlogger.go`. Records are protobuf bodies; the commit status
//! and timestamp live in the body itself (ADR-019/ADR-023), not in object tags.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use glassdb_backend as backend;
use glassdb_concurr::rt;
use glassdb_data::{DbPrefix, ObjectPath, TxId};

use crate::backup_registry::BackupRegistryStore;
use crate::cached_store::{CachedStore, CasResult, ObjectKey, Observation, Requirement};
use crate::error::StorageError;
use crate::transaction::{
    TxCommitStatus, TxLifecycleRelation, TxRecord, TxRecordCodec, TxRecordState,
};

const TRANSACTION_PREFIX_COUNT: usize = 64 * 64;

/// The commit status of a transaction along with its timestamp and revision.
#[derive(Debug, Clone)]
pub struct TxStatus {
    pub last_update: SystemTime,
    pub observation: Observation<TxRecord>,
}

impl TxStatus {
    /// Creates a transaction status view from an observed transaction record.
    pub fn from_observation(observation: Observation<TxRecord>) -> Self {
        let last_update = observation
            .value()
            .map_or(UNIX_EPOCH, |record| record.timestamp.unwrap_or(UNIX_EPOCH));
        Self {
            last_update,
            observation,
        }
    }

    /// The stored status, or `None` for a missing record.
    pub fn status(&self) -> Option<TxCommitStatus> {
        self.observation.value().map(|record| record.status)
    }
}

/// One backend page of transaction identities from a scan prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxListPage {
    pub ids: Vec<TxId>,
    pub next: Option<backend::ListCursor>,
}

/// Reads and writes transaction records under a path prefix.
#[derive(Clone)]
pub struct TxRecordStore {
    db_prefix: DbPrefix,
    records: crate::cached_store::TypedCachedStore<TxRecordCodec>,
    backups: BackupRegistryStore,
}

impl TxRecordStore {
    /// Creates a store for transaction records under `db_prefix`.
    pub fn new(objects: CachedStore, db_prefix: DbPrefix) -> Self {
        TxRecordStore {
            db_prefix,
            backups: BackupRegistryStore::new(objects.clone()),
            records: objects.typed(),
        }
    }

    /// Reports whether the backup registry lists the copy identity `copy` at
    /// `requirement`. GC keeps the records of the identities of a listed
    /// backup (ADR-126).
    pub async fn backup_listed(
        &self,
        copy: &TxId,
        requirement: Requirement,
    ) -> Result<bool, StorageError> {
        let registry = self.backups.read(&self.db_prefix, requirement).await?;
        Ok(registry.copy_identities().any(|id| id == copy))
    }

    /// Returns transaction status, revalidating mutable state at `requirement`.
    ///
    /// Cached committed and aborted statuses remain valid after object deletion.
    /// Their observations can predate `requirement`.
    pub async fn commit_status_at(
        &self,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<TxStatus, StorageError> {
        let path = ObjectKey::from(ObjectPath::Transaction {
            db_prefix: self.db_prefix.clone(),
            id: *id,
        });
        let observation = match self.cached_final(&path)? {
            Some(observation) => observation,
            None => self.records.read(path, requirement).await?,
        };
        Ok(TxStatus::from_observation(observation))
    }

    /// Reads transaction contents, revalidating mutable state at `requirement`.
    ///
    /// Cached committed and aborted contents remain valid after object deletion.
    /// Their observations can predate `requirement` and do not prove presence.
    pub async fn get_at(
        &self,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<Observation<TxRecord>, StorageError> {
        let path = ObjectKey::from(ObjectPath::Transaction {
            db_prefix: self.db_prefix.clone(),
            id: *id,
        });
        let observation = match self.cached_final(&path)? {
            Some(observation) => observation,
            None => self.records.read(path, requirement).await?,
        };
        if observation.is_absent() {
            Err(StorageError::NotFound)
        } else {
            Ok(observation)
        }
    }

    /// Creates a transaction's initial record, failing if one already exists.
    ///
    /// A wound created here must be `BlindWounded`. The path can be empty
    /// because GC deleted a final record, so the wound proves only that the
    /// identity cannot commit after it.
    pub async fn set(&self, l: &TxRecord) -> Result<Observation<TxRecord>, StorageError> {
        validate_lifecycle_transition(None, Some(l.status))?;
        let ts = l.timestamp.unwrap_or_else(rt::system_now);
        let mut persisted = l.clone();
        persisted.timestamp = Some(ts);
        let path = ObjectPath::Transaction {
            db_prefix: self.db_prefix.clone(),
            id: l.id,
        };
        match self.records.create(path, None, Arc::new(persisted)).await? {
            CasResult::Applied(receipt) => Ok(receipt.into_installed()),
            CasResult::Rejected => Err(StorageError::Precondition),
        }
    }

    /// Transitions a mutable record if its current revision matches `expected`.
    ///
    /// Immutable records are not replaceable. A wounded record has one permitted
    /// transition to aborted when its owner acknowledges retirement.
    pub async fn set_if(
        &self,
        l: &TxRecord,
        expected: &Observation<TxRecord>,
    ) -> Result<Observation<TxRecord>, StorageError> {
        let current = expected.value().ok_or_else(|| {
            StorageError::other("transaction record replace requires a present value")
        })?;
        validate_lifecycle_transition(Some(current.status), Some(l.status))?;
        let ts = l.timestamp.unwrap_or_else(rt::system_now);
        let mut persisted = l.clone();
        persisted.timestamp = Some(ts);
        match self.records.replace(expected, Arc::new(persisted)).await? {
            CasResult::Applied(receipt) => Ok(receipt.into_installed()),
            CasResult::Rejected => Err(StorageError::Precondition),
        }
    }

    /// Returns the index of every transaction prefix.
    pub fn transaction_prefix_indexes(&self) -> impl Iterator<Item = usize> {
        0..TRANSACTION_PREFIX_COUNT
    }

    /// Returns the index of the transaction prefix that contains `id`.
    pub fn transaction_prefix_index(&self, id: &TxId) -> usize {
        ObjectPath::transaction_prefix_index(id)
    }

    /// Lists one page of transaction identities from the transaction prefix at
    /// `index`.
    pub async fn list_transaction_ids(
        &self,
        index: usize,
        cursor: Option<&backend::ListCursor>,
        limit: backend::ListLimit,
    ) -> Result<TxListPage, StorageError> {
        self.scan_transaction_ids(2, index, cursor, limit).await
    }

    /// Lists transaction identities at the requested prefix depth.
    pub async fn scan_transaction_ids(
        &self,
        depth: u8,
        index: usize,
        cursor: Option<&backend::ListCursor>,
        limit: backend::ListLimit,
    ) -> Result<TxListPage, StorageError> {
        let prefix = ObjectPath::transaction_scan_prefix(&self.db_prefix, depth, index)
            .map_err(|error| StorageError::with_source("transaction scan prefix", error))?;
        let page = self.records.list(&prefix, cursor, limit).await?;
        let ids = page
            .objects
            .iter()
            .filter_map(|path| match path.object_path() {
                ObjectPath::Transaction { db_prefix, id } if db_prefix == &self.db_prefix => {
                    Some(*id)
                }
                _ => None,
            })
            .collect();
        Ok(TxListPage {
            ids,
            next: page.next,
        })
    }

    /// Removes an exact immutable record during GC, converging if it is missing.
    ///
    /// Pending and wounded records must first transition to aborted; deleting one
    /// directly fails locally with [`StorageError::Precondition`].
    pub async fn delete(&self, expected: &Observation<TxRecord>) -> Result<(), StorageError> {
        let current = expected.value().ok_or_else(|| {
            StorageError::other("transaction record deletion requires a present value")
        })?;
        validate_lifecycle_transition(Some(current.status), None)?;
        self.records.delete(expected).await?;
        Ok(())
    }

    fn cached_final(
        &self,
        path: &ObjectKey,
    ) -> Result<Option<Observation<TxRecord>>, StorageError> {
        Ok(self.records.peek(path)?.filter(|observation| {
            observation
                .value()
                .is_some_and(|record| record.status.is_immutable())
        }))
    }
}

/// Validates the durable transaction lifecycle before any backend operation.
///
/// Immutable objects are cached indefinitely, so replacing one would invalidate
/// knowledge held by every database instance that has observed it. `Wounded`
/// is a final status for transaction semantics but remains mutable until its owner
/// acknowledges it as `Aborted`.
fn validate_lifecycle_transition(
    current: Option<TxCommitStatus>,
    next: Option<TxCommitStatus>,
) -> Result<(), StorageError> {
    let current = TxRecordState::from_status(current);
    let next = TxRecordState::from_status(next);
    if current == TxRecordState::Missing && next == TxRecordState::Missing {
        return Err(StorageError::other(
            "transaction lifecycle transition has no source or destination",
        ));
    }

    match current.relation_to(next) {
        TxLifecycleRelation::CanAdvance => Ok(()),
        TxLifecycleRelation::Same
            if current == TxRecordState::Pending && next == TxRecordState::Pending =>
        {
            Ok(())
        }
        TxLifecycleRelation::Same | TxLifecycleRelation::Blocks => Err(StorageError::Precondition),
        // A caller bug, not a race: a retry cannot make it valid (ADR-104).
        TxLifecycleRelation::Invalid => Err(StorageError::other(
            "a wound that creates a record is blind, and one that replaces a record is not",
        )),
    }
}

#[cfg(test)]
mod tests;
