//! Typed persistence for the instant bodies of backups and snapshots
//! (ADR-126, ADR-133).
//!
//! An instant body is the state of a marked object at an instant. The first
//! change of the object after the instant creates it, before the CAS
//! that names its sequence number in the mark. Its path names the instant,
//! the object, and that sequence number, so a body never changes after its
//! create.

use std::sync::Arc;

use glassdb_backend as backend;
use glassdb_data::{InstantObject, ObjectPath};

use crate::cached_store::{CachedStore, CasResult, Codec, NoParts, TypedCachedStore};
use crate::error::StorageError;
use crate::instant_mark::{InstantDirectory, InstantLeaf};
use crate::timeline::Requirement;

const INSTANT_LIST_PAGE_SIZE: usize = 1000;

/// The state of one object at an instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstantBody {
    /// The state of a leaf.
    Leaf(InstantLeaf),
    /// The directory of a collection record.
    Directory(InstantDirectory),
}

impl Codec for InstantBody {
    type Value = InstantBody;
    type Parts = NoParts;

    fn decode(path: &ObjectPath, body: &[u8]) -> Result<Self::Value, StorageError> {
        match path {
            ObjectPath::InstantBody {
                object: InstantObject::Record,
                ..
            } => InstantDirectory::decode(body).map(InstantBody::Directory),
            ObjectPath::InstantBody { .. } => InstantLeaf::decode(body).map(InstantBody::Leaf),
            _ => Err(non_instant_path()),
        }
    }

    fn encode(path: &ObjectPath, body: &Self::Value) -> Result<Vec<u8>, StorageError> {
        match (path, body) {
            (
                ObjectPath::InstantBody {
                    object: InstantObject::Record,
                    ..
                },
                InstantBody::Directory(directory),
            ) => Ok(directory.encode()),
            (
                ObjectPath::InstantBody {
                    object: InstantObject::Node(_),
                    ..
                },
                InstantBody::Leaf(leaf),
            ) => Ok(leaf.encode()),
            (ObjectPath::InstantBody { .. }, _) => Err(StorageError::other(
                "instant body does not match the object of its path",
            )),
            _ => Err(non_instant_path()),
        }
    }

    fn size(body: &Self::Value) -> usize {
        match body {
            InstantBody::Leaf(leaf) => leaf.encode().len(),
            InstantBody::Directory(directory) => directory.encode().len(),
        }
    }

    fn accepts(path: &ObjectPath) -> bool {
        matches!(path, ObjectPath::InstantBody { .. })
    }

    fn name() -> &'static str {
        "instant body"
    }
}

/// Creates, reads, and deletes instant bodies.
#[derive(Clone)]
pub struct InstantBodyStore {
    bodies: TypedCachedStore<InstantBody>,
}

impl InstantBodyStore {
    /// Creates an instant-body store over `objects`.
    pub fn new(objects: CachedStore) -> Self {
        Self {
            bodies: objects.typed(),
        }
    }

    /// Creates `body` at `path`, unless an object exists there. An object
    /// that exists is a body of the same state of the same object, because
    /// the path names the sequence number of that state.
    pub async fn create(&self, path: ObjectPath, body: InstantBody) -> Result<(), StorageError> {
        match self.bodies.create(path, None, Arc::new(body)).await? {
            CasResult::Applied(_) | CasResult::Rejected => Ok(()),
        }
    }

    /// Reads the instant body at `path`, or returns `None` if it is gone. The
    /// cache can still have a body that the backend does not have any more.
    pub async fn read(
        &self,
        path: ObjectPath,
        requirement: Requirement,
    ) -> Result<Option<Arc<InstantBody>>, StorageError> {
        // Proof: stable fact (a body never changes after its create). Only an
        // absence needs `requirement`.
        let mut observed = self.bodies.read(path.clone(), Requirement::ANY).await?;
        if !observed.exists() {
            observed = self.bodies.read(path, requirement).await?;
        }
        Ok(observed.value().cloned())
    }

    /// Lists one page of the instant bodies under `prefix`, from `cursor`.
    pub async fn list(
        &self,
        prefix: &str,
        cursor: Option<&backend::ListCursor>,
    ) -> Result<InstantBodyPage, StorageError> {
        let limit = backend::ListLimit::new(INSTANT_LIST_PAGE_SIZE).unwrap();
        let page = self.bodies.list(prefix, cursor, limit).await?;
        Ok(InstantBodyPage {
            paths: page
                .objects
                .iter()
                .map(|key| key.object_path().clone())
                .collect(),
            next: page.next,
        })
    }

    /// Deletes the instant body at `path`. A missing body is deleted already.
    /// A body that a writer creates again after the read of `requirement`
    /// stays for the next delete. The cache keeps the body, because a snapshot
    /// can still use it (ADR-133).
    pub async fn delete(
        &self,
        path: ObjectPath,
        requirement: Requirement,
    ) -> Result<(), StorageError> {
        // Proof: the caller gives a fresh requirement. A writer that does not
        // know that the copy ended can create the body again after a delete,
        // so a cached revision can be gone.
        let observed = self.bodies.read(path, requirement).await?;
        if observed.exists() {
            match self.bodies.delete_immutable(&observed).await {
                Ok(()) | Err(StorageError::NotFound) | Err(StorageError::Precondition) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// One page of the instant bodies that a listing finds.
pub struct InstantBodyPage {
    /// The paths of the bodies in the page.
    pub paths: Vec<ObjectPath>,
    /// The cursor of the next page, if there is one.
    pub next: Option<backend::ListCursor>,
}

fn non_instant_path() -> StorageError {
    StorageError::other("instant body path is not an instant-body path")
}

#[cfg(test)]
mod tests {
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_data::{CollectionAddress, TxId};

    use super::*;
    use crate::leaf::LeafBody;
    use crate::timeline::Timeline;

    #[tokio::test]
    async fn a_deleted_body_stays_only_in_the_cache() {
        let backend = Arc::new(MemoryBackend::new());
        let store = || {
            let objects = CachedStore::new(backend.clone(), 1 << 20, Timeline::new(), None);
            InstantBodyStore::new(objects)
        };
        let path = ObjectPath::InstantBody {
            collection: CollectionAddress::root("db"),
            instant: TxId::from_bytes([1; 16]),
            object: InstantObject::Node(None),
            sequence: 0,
        };
        let body = InstantBody::Leaf(InstantLeaf {
            high_key: None,
            right_sibling: None,
            leaf: LeafBody::from_entries([]),
        });
        let (own, other) = (store(), store());
        own.create(path.clone(), body.clone()).await.unwrap();
        own.delete(path.clone(), Requirement::ANY).await.unwrap();

        let cached = own.read(path.clone(), Requirement::ANY).await.unwrap();
        assert_eq!(*cached.unwrap(), body);
        let stored = other.read(path, Requirement::ANY).await.unwrap();
        assert_eq!(stored, None);
    }
}
