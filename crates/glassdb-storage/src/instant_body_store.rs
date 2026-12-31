//! Typed persistence for the instant bodies of backups and snapshots
//! (ADR-126, ADR-133).
//!
//! An instant body is the state of a marked object at an instant. The first
//! change of the object after the instant creates it, before the CAS
//! that names its sequence number in the mark. Its path names the instant,
//! the object, and that sequence number, so a body never changes after its
//! create.
//!
//! The objects of a snapshot have the same form, but only the cache of a database
//! instance has them.

use std::sync::Arc;

use glassdb_backend as backend;
use glassdb_data::{CollectionAddress, InstantObject, ObjectPath, TxId};

use crate::cached_store::{CacheOnly, CachedStore, CasResult, Codec, NoParts, TypedCachedStore};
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
        match instant_object(path)? {
            InstantObject::Record => InstantDirectory::decode(body).map(InstantBody::Directory),
            InstantObject::Node(_) => InstantLeaf::decode(body).map(InstantBody::Leaf),
        }
    }

    fn encode(path: &ObjectPath, body: &Self::Value) -> Result<Vec<u8>, StorageError> {
        match (instant_object(path)?, body) {
            (InstantObject::Record, InstantBody::Directory(directory)) => Ok(directory.encode()),
            (InstantObject::Node(_), InstantBody::Leaf(leaf)) => Ok(leaf.encode()),
            _ => Err(StorageError::other(
                "instant body does not match the object of its path",
            )),
        }
    }

    fn size(body: &Self::Value) -> usize {
        match body {
            InstantBody::Leaf(leaf) => leaf.encode().len(),
            InstantBody::Directory(directory) => directory.encode().len(),
        }
    }

    fn accepts(path: &ObjectPath) -> bool {
        instant_object(path).is_ok()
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

    /// Reads the instant body at `path`, which a mark names. A mark names a
    /// body only after its create, so a missing body is an error.
    pub async fn read(
        &self,
        path: ObjectPath,
        requirement: Requirement,
    ) -> Result<Arc<InstantBody>, StorageError> {
        // Proof: stable fact (a body never changes after its create). Only an
        // absence needs `requirement`.
        let mut observed = self.bodies.read(path.clone(), Requirement::ANY).await?;
        if !observed.exists() {
            observed = self.bodies.read(path, requirement).await?;
        }
        observed
            .into_value()
            .ok_or_else(|| StorageError::other("a mark names an instant body that is gone"))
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
    /// stays for the next delete.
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
            match self.bodies.delete(&observed).await {
                Ok(_) | Err(StorageError::NotFound) | Err(StorageError::Precondition) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// Puts the objects of snapshots in the cache of a database instance (ADR-133).
#[derive(Clone)]
pub struct SnapshotObjectStore {
    objects: TypedCachedStore<InstantBody>,
}

/// An object of a snapshot, as it was at the instant. The cache drops it with
/// this handle, and can evict it earlier.
pub struct SnapshotObject(CacheOnly<InstantBody>);

impl SnapshotObjectStore {
    /// Creates a store over the cache of `objects`.
    pub fn new(objects: CachedStore) -> Self {
        Self {
            objects: objects.typed(),
        }
    }

    /// Puts `body` in the cache as the state of `object` of `collection` at the
    /// instant of `instant`. Each live handle is of another object or instant.
    pub fn insert(
        &self,
        collection: &CollectionAddress,
        instant: &TxId,
        object: InstantObject,
        body: InstantBody,
    ) -> Result<SnapshotObject, StorageError> {
        let path = ObjectPath::SnapshotObject {
            collection: collection.clone(),
            instant: *instant,
            object,
        };
        Ok(SnapshotObject(self.objects.insert_cache_only(path, body)?))
    }
}

impl SnapshotObject {
    /// Returns the state at the instant, or `None` if the cache evicted it.
    pub async fn load(&self) -> Option<Arc<InstantBody>> {
        self.0.load().await
    }
}

/// One page of the instant bodies that a listing finds.
pub struct InstantBodyPage {
    /// The paths of the bodies in the page.
    pub paths: Vec<ObjectPath>,
    /// The cursor of the next page, if there is one.
    pub next: Option<backend::ListCursor>,
}

/// Returns the object whose state at an instant `path` names.
fn instant_object(path: &ObjectPath) -> Result<InstantObject, StorageError> {
    match path {
        ObjectPath::InstantBody { object, .. } | ObjectPath::SnapshotObject { object, .. } => {
            Ok(*object)
        }
        _ => Err(StorageError::other(
            "instant body path is not an instant-body path",
        )),
    }
}
