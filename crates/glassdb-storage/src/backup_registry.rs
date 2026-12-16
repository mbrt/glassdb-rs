//! Typed persistence for the backup registry of a database (ADR-122).

use std::collections::BTreeSet;
use std::sync::Arc;

use glassdb_data::{DbPrefix, ObjectPath, TxId};
use glassdb_proto as pb;
use prost::Message;

use crate::cached_store::{CachedStore, CasResult, Codec, NoParts, Observation, TypedCachedStore};
use crate::error::StorageError;
use crate::timeline::Requirement;
use crate::wire_id::decode_id;

/// The copy identities of the backups of one database whose marks can exist
/// (ADR-126).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupRegistry {
    copy_identities: BTreeSet<TxId>,
}

impl BackupRegistry {
    /// Returns the listed copy identities.
    pub fn copy_identities(&self) -> impl Iterator<Item = &TxId> {
        self.copy_identities.iter()
    }

    /// Returns whether the registry lists the copy identity `copy`.
    pub fn lists(&self, copy: &TxId) -> bool {
        self.copy_identities.contains(copy)
    }

    /// Returns whether the registry lists no copy identity.
    pub fn is_empty(&self) -> bool {
        self.copy_identities.is_empty()
    }

    /// Returns the registry with `id` added.
    pub fn with(&self, id: TxId) -> Self {
        let mut copy_identities = self.copy_identities.clone();
        copy_identities.insert(id);
        Self { copy_identities }
    }

    /// Returns the registry without the identities that `remove` selects.
    pub fn without(&self, remove: impl Fn(&TxId) -> bool) -> Self {
        Self {
            copy_identities: self
                .copy_identities
                .iter()
                .filter(|id| !remove(id))
                .copied()
                .collect(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        pb::BackupRegistry {
            copy_identities: self
                .copy_identities
                .iter()
                .map(|id| id.as_bytes().to_vec())
                .collect(),
        }
        .encode_to_vec()
    }

    fn decode(body: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::BackupRegistry::decode(body)
            .map_err(|e| StorageError::with_source("unmarshalling the backup registry", e))?;
        let copy_identities = raw
            .copy_identities
            .iter()
            .map(|id| decode_id(id, "backup registry has an invalid copy identity"))
            .collect::<Result<_, _>>()?;
        Ok(Self { copy_identities })
    }
}

impl Codec for BackupRegistry {
    type Value = BackupRegistry;
    type Parts = NoParts;

    fn decode(_path: &ObjectPath, body: &[u8]) -> Result<Self::Value, StorageError> {
        BackupRegistry::decode(body)
    }

    fn encode(_path: &ObjectPath, value: &Self::Value) -> Result<Vec<u8>, StorageError> {
        Ok(value.encode())
    }

    fn size(value: &Self::Value) -> usize {
        std::mem::size_of::<Self::Value>()
            + value.copy_identities.len() * std::mem::size_of::<TxId>()
    }

    fn accepts(path: &ObjectPath) -> bool {
        matches!(path, ObjectPath::BackupRegistry { .. })
    }

    fn name() -> &'static str {
        "backup registry"
    }
}

/// Reads and conditionally changes the backup registry of a database.
#[derive(Clone)]
pub struct BackupRegistryStore {
    registry: TypedCachedStore<BackupRegistry>,
}

impl BackupRegistryStore {
    /// Creates a backup-registry store over `objects`.
    pub fn new(objects: CachedStore) -> Self {
        Self {
            registry: objects.typed(),
        }
    }

    /// Reads the backup registry of `db_prefix` at `requirement`. An absent
    /// registry lists no copy identity.
    pub async fn read(
        &self,
        db_prefix: &DbPrefix,
        requirement: Requirement,
    ) -> Result<BackupRegistry, StorageError> {
        let observed = self
            .registry
            .read(Self::path(db_prefix), requirement)
            .await?;
        Ok(observed
            .value()
            .map(|registry| (**registry).clone())
            .unwrap_or_default())
    }

    /// Replaces the registry with the result of `change` on its current
    /// state, until a write lands. `change` returns `None` when the registry
    /// already has the wanted state. An in-doubt write is an error: the
    /// caller decides whether its effect can stay.
    pub async fn change(
        &self,
        db_prefix: &DbPrefix,
        change: impl Fn(&BackupRegistry) -> Option<BackupRegistry>,
    ) -> Result<(), StorageError> {
        loop {
            // Barrier: fresh state (any instance can change the registry, so
            // a write from a cached state can lose for nothing).
            let requirement = Requirement::after(self.registry.currentness_barrier());
            let observed = self
                .registry
                .read(Self::path(db_prefix), requirement)
                .await?;
            let current = observed
                .value()
                .map(|registry| (**registry).clone())
                .unwrap_or_default();
            let Some(next) = change(&current) else {
                return Ok(());
            };
            if self.write(&observed, next).await? {
                return Ok(());
            }
        }
    }

    async fn write(
        &self,
        expected: &Observation<BackupRegistry>,
        next: BackupRegistry,
    ) -> Result<bool, StorageError> {
        let result = if expected.is_absent() {
            let key = expected.path().clone();
            self.registry
                .create(key, Some(expected), Arc::new(next))
                .await
        } else if next.is_empty() {
            return match self.registry.delete(expected).await {
                Ok(_) => Ok(true),
                Err(StorageError::Precondition | StorageError::NotFound) => Ok(false),
                Err(error) => Err(error),
            };
        } else {
            self.registry.replace(expected, Arc::new(next)).await
        };
        match result {
            Ok(CasResult::Applied(_)) => Ok(true),
            Ok(CasResult::Rejected) | Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn path(db_prefix: &DbPrefix) -> ObjectPath {
        ObjectPath::BackupRegistry {
            db_prefix: db_prefix.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use glassdb_backend::memory::MemoryBackend;

    use super::*;
    use crate::Timeline;

    fn store() -> BackupRegistryStore {
        let objects = CachedStore::new(
            Arc::new(MemoryBackend::new()),
            1 << 20,
            Timeline::new(),
            None,
        );
        BackupRegistryStore::new(objects)
    }

    fn id(n: u64) -> TxId {
        TxId::new_at(UNIX_EPOCH + Duration::from_secs(n))
    }

    fn db() -> DbPrefix {
        DbPrefix::try_from("db").unwrap()
    }

    #[test]
    fn registry_round_trips() {
        let registry = BackupRegistry::default().with(id(2)).with(id(1));
        assert_eq!(
            BackupRegistry::decode(&registry.encode()).unwrap(),
            registry
        );
    }

    #[tokio::test]
    async fn changes_add_and_remove_copy_identities() {
        let store = store();
        let any = Requirement::ANY;
        assert!(store.read(&db(), any).await.unwrap().is_empty());

        let (a, b) = (id(1), id(2));
        store
            .change(&db(), |registry| Some(registry.with(a)))
            .await
            .unwrap();
        store
            .change(&db(), |registry| Some(registry.with(b)))
            .await
            .unwrap();
        let listed: Vec<TxId> = store
            .read(&db(), any)
            .await
            .unwrap()
            .copy_identities()
            .copied()
            .collect();
        assert_eq!(listed.len(), 2);

        store
            .change(&db(), |registry| Some(registry.without(|id| *id == a)))
            .await
            .unwrap();
        store
            .change(&db(), |registry| Some(registry.without(|id| *id == b)))
            .await
            .unwrap();
        assert!(store.read(&db(), any).await.unwrap().is_empty());
    }
}
