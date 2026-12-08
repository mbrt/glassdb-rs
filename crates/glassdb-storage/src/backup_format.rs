//! The logical format of a backup and its objects at the destination
//! (ADR-120).
//!
//! A backup named `name` has these objects:
//!
//! - `name/c/<collection>/<chunk>`: the keys of one collection, in key order.
//! - `name/manifest`: the collections and their chunk counts. The backup
//!   writes it last, so a backup without a manifest is not valid.

use std::sync::Arc;

use glassdb_backend::{Backend, BackendError, ListLimit};
use glassdb_concurr::{RetrySchedule, rt};
use glassdb_data::DbPrefix;
use glassdb_proto as pb;
use prost::Message;

use crate::error::StorageError;

/// The format version that this build writes and reads.
pub const BACKUP_FORMAT_VERSION: &str = "glassdb-backup-1";

/// The collections of a backup, parents before their children.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupManifest {
    /// The collections. The root collection is first.
    pub collections: Vec<BackupCollection>,
}

/// One collection of a backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupCollection {
    /// The ID of the collection inside this backup only. The root has 0.
    pub id: u64,
    /// The ID of the parent. The root repeats its own ID.
    pub parent: u64,
    /// The raw name in the parent. Empty for the root.
    pub name: Vec<u8>,
    /// The number of chunks.
    pub chunks: u64,
}

/// A key and its value in a backup.
pub type BackupEntry = (Vec<u8>, Vec<u8>);

impl BackupManifest {
    fn encode(&self) -> Vec<u8> {
        pb::BackupManifest {
            version: BACKUP_FORMAT_VERSION.to_string(),
            collections: self
                .collections
                .iter()
                .map(|c| pb::BackupCollection {
                    id: c.id,
                    parent: c.parent,
                    name: c.name.clone(),
                    chunks: c.chunks,
                })
                .collect(),
        }
        .encode_to_vec()
    }

    fn decode(body: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::BackupManifest::decode(body)
            .map_err(|e| StorageError::with_source("unmarshalling the backup manifest", e))?;
        if raw.version != BACKUP_FORMAT_VERSION {
            return Err(StorageError::other(format!(
                "backup format version {:?} is not supported",
                raw.version
            )));
        }
        let collections = raw
            .collections
            .into_iter()
            .map(|c| BackupCollection {
                id: c.id,
                parent: c.parent,
                name: c.name,
                chunks: c.chunks,
            })
            .collect::<Vec<_>>();
        if collections
            .first()
            .is_none_or(|root| root.id != root.parent)
        {
            return Err(StorageError::other(
                "backup manifest does not start with the root collection",
            ));
        }
        Ok(Self { collections })
    }
}

fn encode_chunk(entries: &[BackupEntry]) -> Vec<u8> {
    pb::BackupChunk {
        entries: entries
            .iter()
            .map(|(key, value)| pb::BackupEntry {
                key: key.clone(),
                value: value.clone(),
            })
            .collect(),
    }
    .encode_to_vec()
}

fn decode_chunk(body: &[u8]) -> Result<Vec<BackupEntry>, StorageError> {
    let raw = pb::BackupChunk::decode(body)
        .map_err(|e| StorageError::with_source("unmarshalling a backup chunk", e))?;
    Ok(raw
        .entries
        .into_iter()
        .map(|entry| (entry.key, entry.value))
        .collect())
}

/// The retries of one request to a backup destination in an outage. A
/// longer outage fails the backup or the restore, which the caller can start
/// again.
const UNAVAILABLE_RETRIES: usize = 5;

/// The objects of one backup at its destination.
#[derive(Clone)]
pub struct BackupObjects {
    backend: Arc<dyn Backend>,
    name: DbPrefix,
    retry: RetrySchedule,
}

impl BackupObjects {
    /// Addresses the backup `name` at `backend`. An outage is retried with
    /// `retry`, a few times for each request.
    pub fn new(backend: Arc<dyn Backend>, name: DbPrefix, retry: RetrySchedule) -> Self {
        Self {
            backend,
            name,
            retry,
        }
    }

    fn manifest_path(&self) -> String {
        format!("{}/manifest", self.name.as_ref())
    }

    fn chunk_path(&self, collection: u64, chunk: u64) -> String {
        format!("{}/c/{collection}/{chunk}", self.name.as_ref())
    }

    /// Reports whether the destination has no object of this backup.
    pub async fn is_empty(&self) -> Result<bool, StorageError> {
        let prefix = format!("{}/", self.name.as_ref());
        let limit = ListLimit::new(1).unwrap();
        let mut cursor = None;
        loop {
            let page = self
                .retried(|| self.backend.list(&prefix, cursor.as_ref(), limit))
                .await?;
            if !page.objects.is_empty() {
                return Ok(false);
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(true),
            }
        }
    }

    /// Writes chunk `chunk` of the collection `collection`.
    pub async fn write_chunk(
        &self,
        collection: u64,
        chunk: u64,
        entries: &[BackupEntry],
    ) -> Result<(), StorageError> {
        self.create(&self.chunk_path(collection, chunk), encode_chunk(entries))
            .await
    }

    /// Writes the manifest. Call it after every chunk is written.
    pub async fn write_manifest(&self, manifest: &BackupManifest) -> Result<(), StorageError> {
        self.create(&self.manifest_path(), manifest.encode()).await
    }

    /// Reads the manifest. A missing manifest is an error: the backup is not
    /// complete.
    pub async fn read_manifest(&self) -> Result<BackupManifest, StorageError> {
        BackupManifest::decode(&self.read(&self.manifest_path()).await?)
    }

    /// Reads chunk `chunk` of the collection `collection`.
    pub async fn read_chunk(
        &self,
        collection: u64,
        chunk: u64,
    ) -> Result<Vec<BackupEntry>, StorageError> {
        decode_chunk(&self.read(&self.chunk_path(collection, chunk)).await?)
    }

    async fn read(&self, path: &str) -> Result<Vec<u8>, StorageError> {
        match self.retried(|| self.backend.read(path)).await {
            Ok(reply) => Ok(reply.contents),
            Err(StorageError::NotFound) => Err(StorageError::other(format!(
                "backup object {path} is missing"
            ))),
            Err(error) => Err(error),
        }
    }

    /// Creates `path` with `body`. A create that is in doubt is sent again.
    /// If the object exists, it must have the same body: a create from an
    /// earlier attempt of this call landed.
    async fn create(&self, path: &str, body: Vec<u8>) -> Result<(), StorageError> {
        match self
            .retried(|| self.backend.write_if_not_exists(path, body.clone()))
            .await
        {
            Ok(_) => Ok(()),
            Err(StorageError::Precondition) if self.read(path).await? == body => Ok(()),
            Err(StorageError::Precondition) => Err(StorageError::other(format!(
                "backup object {path} exists with other contents"
            ))),
            Err(error) => Err(error),
        }
    }

    async fn retried<T, F, Fut>(&self, op: F) -> Result<T, StorageError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, BackendError>>,
    {
        let mut backoff = self.retry.backoff();
        let mut retries = 0;
        loop {
            match op().await {
                Err(BackendError::Unavailable(_)) if retries < UNAVAILABLE_RETRIES => {
                    retries += 1;
                    rt::sleep(backoff.next_delay()).await;
                }
                result => return result.map_err(StorageError::from),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use glassdb_backend::memory::MemoryBackend;

    use super::*;

    fn objects(backend: Arc<dyn Backend>) -> BackupObjects {
        BackupObjects::new(
            backend,
            DbPrefix::try_from("bk").unwrap(),
            RetrySchedule::default(),
        )
    }

    #[tokio::test]
    async fn round_trip() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let objects = objects(backend);
        assert!(objects.is_empty().await.unwrap());
        let entries = vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), vec![])];
        objects.write_chunk(0, 0, &entries).await.unwrap();
        // A create that landed before is accepted again.
        objects.write_chunk(0, 0, &entries).await.unwrap();
        assert!(objects.write_chunk(0, 0, &[]).await.is_err());
        let manifest = BackupManifest {
            collections: vec![BackupCollection {
                id: 0,
                parent: 0,
                name: vec![],
                chunks: 1,
            }],
        };
        objects.write_manifest(&manifest).await.unwrap();
        assert!(!objects.is_empty().await.unwrap());
        assert_eq!(objects.read_manifest().await.unwrap(), manifest);
        assert_eq!(objects.read_chunk(0, 0).await.unwrap(), entries);
    }

    #[tokio::test]
    async fn missing_manifest_is_an_error() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        assert!(objects(backend).read_manifest().await.is_err());
    }
}
