//! Typed persistence for the backup registry of a database (ADR-122).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use glassdb_data::{DbPrefix, ObjectPath, TxId};
use glassdb_proto as pb;
use prost::Message;

use crate::cached_store::{CachedStore, CasResult, Codec, NoParts, Observation, TypedCachedStore};
use crate::error::StorageError;
use crate::timeline::Requirement;
use crate::wire_id::{decode_id, decode_optional_id};

/// The backups of one database whose marks can exist, by their copy
/// identities, with the backup participants of each one (ADR-126, ADR-132).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupRegistry {
    backups: BTreeMap<TxId, ListedBackup>,
    /// Changes on each change of the registry, from a random start at its
    /// creation (ADR-106, ADR-109). Only the registry store sets it.
    sequence: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ListedBackup {
    /// The instant identity that participants can join.
    open_instant: Option<TxId>,
    /// The participants of the last instant identity that was open.
    participants: BTreeSet<TxId>,
}

impl BackupRegistry {
    /// Returns the listed copy identities.
    pub fn copy_identities(&self) -> impl Iterator<Item = &TxId> {
        self.backups.keys()
    }

    /// Returns whether the registry lists the copy identity `copy`.
    pub fn lists(&self, copy: &TxId) -> bool {
        self.backups.contains_key(copy)
    }

    /// Lists the copy identity `copy`.
    pub fn add(&mut self, copy: TxId) {
        self.backups.entry(copy).or_default();
    }

    /// Removes the copy identities that `select` selects.
    pub fn remove(&mut self, select: impl Fn(&TxId) -> bool) {
        self.backups.retain(|copy, _| !select(copy));
    }

    /// Returns whether participants can join the instant identity `instant` of
    /// the backup of `copy`.
    pub fn is_open(&self, copy: &TxId, instant: &TxId) -> bool {
        self.backups
            .get(copy)
            .is_some_and(|backup| backup.open_instant.as_ref() == Some(instant))
    }

    /// Returns the participants of the last instant identity of the backup of
    /// `copy` that was open.
    pub fn participants(&self, copy: &TxId) -> impl Iterator<Item = &TxId> {
        self.backups
            .get(copy)
            .into_iter()
            .flat_map(|backup| &backup.participants)
    }

    /// Lets participants join `instant` of the backup of `copy`, and drops the
    /// participants of its last instant identity. Does nothing if `instant` is
    /// already open or the backup is not listed.
    pub fn open(&mut self, copy: &TxId, instant: TxId) {
        if let Some(backup) = self.backups.get_mut(copy)
            && backup.open_instant != Some(instant)
        {
            *backup = ListedBackup {
                open_instant: Some(instant),
                participants: BTreeSet::new(),
            };
        }
    }

    /// Lets no further participant join the backup of `copy`. Its participants
    /// stay listed.
    pub fn close(&mut self, copy: &TxId) {
        if let Some(backup) = self.backups.get_mut(copy) {
            backup.open_instant = None;
        }
    }

    /// Adds `participant` to the backup of `copy` if `instant` is open.
    pub fn join(&mut self, copy: &TxId, instant: &TxId, participant: TxId) {
        if let Some(backup) = self.backups.get_mut(copy)
            && backup.open_instant.as_ref() == Some(instant)
        {
            backup.participants.insert(participant);
        }
    }

    fn is_empty(&self) -> bool {
        self.backups.is_empty()
    }

    fn encode(&self) -> Vec<u8> {
        let bytes = |id: &TxId| id.as_bytes().to_vec();
        pb::BackupRegistry {
            backups: self
                .backups
                .iter()
                .map(|(copy, backup)| pb::ListedBackup {
                    copy_identity: bytes(copy),
                    open_instant: backup.open_instant.as_ref().map(bytes).unwrap_or_default(),
                    participants: backup.participants.iter().map(bytes).collect(),
                })
                .collect(),
            registry_sequence: self.sequence,
        }
        .encode_to_vec()
    }

    fn decode(body: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::BackupRegistry::decode(body)
            .map_err(|e| StorageError::with_source("unmarshalling the backup registry", e))?;
        let mut backups = BTreeMap::new();
        for backup in &raw.backups {
            let copy = decode_id(
                &backup.copy_identity,
                "backup registry has an invalid copy identity",
            )?;
            let open_instant = decode_optional_id(
                &backup.open_instant,
                "backup registry has an invalid instant identity",
            )?;
            let participants = backup
                .participants
                .iter()
                .map(|id| decode_id(id, "backup registry has an invalid participant"))
                .collect::<Result<_, _>>()?;
            backups.insert(
                copy,
                ListedBackup {
                    open_instant,
                    participants,
                },
            );
        }
        Ok(Self {
            backups,
            sequence: raw.registry_sequence,
        })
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
            + value
                .backups
                .values()
                .map(|backup| {
                    std::mem::size_of::<(TxId, ListedBackup)>()
                        + backup.participants.len() * std::mem::size_of::<TxId>()
                })
                .sum::<usize>()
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

    /// Applies `change` to the current registry, until a write lands or `change`
    /// has no effect. Returns the resulting registry. An in-doubt write is an
    /// error: the caller decides whether its effect can stay.
    pub async fn change(
        &self,
        db_prefix: &DbPrefix,
        change: impl Fn(&mut BackupRegistry),
    ) -> Result<BackupRegistry, StorageError> {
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
            let mut next = current.clone();
            change(&mut next);
            if next == current || self.write(&observed, next.clone()).await? {
                return Ok(next);
            }
        }
    }

    async fn write(
        &self,
        expected: &Observation<BackupRegistry>,
        mut next: BackupRegistry,
    ) -> Result<bool, StorageError> {
        next.sequence = match expected.value() {
            Some(current) => current.sequence.wrapping_add(1),
            None => crate::sequence::random_start(),
        };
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
    use glassdb_backend::Backend;
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_backend::middleware::RecordingBackend;
    use glassdb_concurr::rt::WallTime;

    use super::*;
    use crate::Timeline;

    fn store() -> BackupRegistryStore {
        store_over(Arc::new(MemoryBackend::new()))
    }

    fn store_over(backend: Arc<dyn Backend>) -> BackupRegistryStore {
        BackupRegistryStore::new(CachedStore::new(backend, 1 << 20, Timeline::new(), None))
    }

    fn id(n: u64) -> TxId {
        TxId::new_at(WallTime::from_unix_nanos(n))
    }

    fn db() -> DbPrefix {
        DbPrefix::try_from("db").unwrap()
    }

    /// Returns `registry` after `change`.
    fn after(registry: &BackupRegistry, change: impl Fn(&mut BackupRegistry)) -> BackupRegistry {
        let mut next = registry.clone();
        change(&mut next);
        next
    }

    #[test]
    fn registry_round_trips() {
        let mut registry = BackupRegistry {
            sequence: 7,
            ..BackupRegistry::default()
        };
        registry.add(id(2));
        registry.add(id(1));
        assert_eq!(
            BackupRegistry::decode(&registry.encode()).unwrap(),
            registry
        );
    }

    #[test]
    fn participants_round_trip() {
        let (copy, instant) = (id(1), id(2));
        let mut open = BackupRegistry::default();
        open.add(copy);
        open.open(&copy, instant);
        open.join(&copy, &instant, id(3));
        let closed = after(&open, |registry| registry.close(&copy));
        assert_ne!(open, closed);
        for registry in [open, closed] {
            assert_eq!(registry.participants(&copy).count(), 1);
            assert_eq!(
                BackupRegistry::decode(&registry.encode()).unwrap(),
                registry
            );
        }
    }

    #[test]
    fn participants_join_only_the_open_instant() {
        let (copy, first, second) = (id(1), id(2), id(3));
        let (participant, late) = (id(4), id(5));
        let listed = after(&BackupRegistry::default(), |r| r.add(copy));
        assert_eq!(
            after(&listed, |r| r.join(&copy, &first, participant)),
            listed
        );

        let joined = after(&listed, |r| {
            r.open(&copy, first);
            r.join(&copy, &first, participant);
        });
        assert!(joined.is_open(&copy, &first));
        assert!(joined.participants(&copy).eq([&participant]));
        // Each change is idempotent, so a caller can repeat it when it is in
        // doubt.
        assert_eq!(after(&joined, |r| r.add(copy)), joined);
        assert_eq!(after(&joined, |r| r.open(&copy, first)), joined);
        assert_eq!(
            after(&joined, |r| r.join(&copy, &first, participant)),
            joined
        );

        let closed = after(&joined, |r| r.close(&copy));
        assert!(!closed.is_open(&copy, &first));
        assert!(closed.participants(&copy).eq([&participant]));
        assert_eq!(after(&closed, |r| r.close(&copy)), closed);
        assert_eq!(after(&closed, |r| r.join(&copy, &first, late)), closed);

        let next = after(&closed, |r| r.open(&copy, second));
        assert!(next.is_open(&copy, &second));
        assert_eq!(next.participants(&copy).count(), 0);
        assert_eq!(after(&next, |r| r.join(&copy, &first, late)), next);
        let rejoined = after(&next, |r| r.join(&copy, &second, late));
        assert!(rejoined.participants(&copy).eq([&late]));
    }

    #[test]
    fn participants_need_a_listed_backup() {
        let empty = BackupRegistry::default();
        assert_eq!(after(&empty, |r| r.open(&id(1), id(2))), empty);
    }

    #[tokio::test]
    async fn changes_add_and_remove_copy_identities() {
        let store = store();
        let any = Requirement::ANY;
        assert!(store.read(&db(), any).await.unwrap().is_empty());

        let (a, b) = (id(1), id(2));
        store
            .change(&db(), |registry| registry.add(a))
            .await
            .unwrap();
        store
            .change(&db(), |registry| registry.add(b))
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
            .change(&db(), |registry| registry.remove(|id| *id == a))
            .await
            .unwrap();
        store
            .change(&db(), |registry| registry.remove(|id| *id == b))
            .await
            .unwrap();
        assert!(store.read(&db(), any).await.unwrap().is_empty());
    }

    // The write that opens the list of participants is in doubt, and a second
    // attempt lands. After the close, the first write must not open the list
    // again, because no instance can join after the close (ADR-132).
    #[tokio::test]
    async fn a_late_open_does_not_land_after_the_close() {
        let store = store();
        let (db, copy, instant) = (db(), id(1), id(2));
        let listed = store.change(&db, |registry| registry.add(copy));
        listed.await.unwrap();
        let path = BackupRegistryStore::path(&db);
        let expected = store.registry.read(path, Requirement::ANY).await.unwrap();
        let late = after(expected.value().unwrap(), |registry| {
            registry.open(&copy, instant)
        });
        let open = store.change(&db, |registry| registry.open(&copy, instant));
        assert!(open.await.unwrap().is_open(&copy, &instant));
        let closed = store.change(&db, |registry| registry.close(&copy));
        closed.await.unwrap();

        assert!(!store.write(&expected, late).await.unwrap());

        let now = Requirement::after(store.registry.currentness_barrier());
        let current = store.read(&db, now).await.unwrap();
        assert!(!current.is_open(&copy, &instant));
    }

    // ADR-109: a registry that is created again starts at another sequence, so
    // a late CAS that expected the state of the first create cannot land.
    #[tokio::test]
    async fn a_registry_created_again_does_not_repeat_its_first_state() {
        let store = store();
        let (db, copy) = (db(), id(1));
        let listed = store.change(&db, |registry| registry.add(copy));
        listed.await.unwrap();
        let path = BackupRegistryStore::path(&db);
        let first = store.registry.read(path, Requirement::ANY).await.unwrap();
        let removed = store.change(&db, |registry| registry.remove(|id| *id == copy));
        removed.await.unwrap();
        let again = store.change(&db, |registry| registry.add(copy));
        again.await.unwrap();

        let late = after(first.value().unwrap(), |registry| registry.add(id(2)));
        assert!(!store.write(&first, late).await.unwrap());
    }

    #[tokio::test]
    async fn a_change_without_effect_writes_nothing() {
        let recording = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = recording.log();
        let store = store_over(recording);
        let writes = || {
            let ops = log.lock().unwrap();
            ops.iter().filter(|op| !op.op.starts_with("read")).count()
        };

        let (db, copy) = (db(), id(1));
        let absent = store.change(&db, |registry| registry.close(&copy));
        assert_eq!(absent.await.unwrap(), BackupRegistry::default());
        assert_eq!(writes(), 0);

        for _ in 0..2 {
            let listed = store.change(&db, |registry| registry.add(copy));
            assert!(listed.await.unwrap().lists(&copy));
            assert_eq!(writes(), 1);
        }
    }
}
