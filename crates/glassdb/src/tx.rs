//! Active transaction state. Ported from the Go `tx.go`: staged writes and
//! tracked reads (to provide repeatable reads and avoid phantom reads), plus
//! access collection for the commit algorithm.
//!
//! [`Transaction`] is a cheap, `Send` handle over shared, interior-mutable state
//! (`Arc<Mutex<TransactionInner>>`). It is passed *by value* into the transaction
//! body so the resulting future is `Send` and can be `tokio::spawn`-ed; the
//! framework keeps its own handle (see [`Transaction::handle`]) to read the collected
//! accesses after the body returns. Each body execution has fresh access state. All methods
//! take `&self` and only hold the lock briefly — never across an `.await` — so
//! several reads can run concurrently within a single transaction.

mod access_overlay;
mod catalog;
mod read;

use std::sync::{Arc, Mutex};

use glassdb_data::{CollectionAddress, CollectionName, LogicalKey, TxId};
use glassdb_trans::{AccessSet, BodyRead, BodyReader, CatalogAccesses, CollectionReservations};

use self::access_overlay::{AccessOverlay, OverlayRead};
use self::catalog::CatalogOverlay;
pub(crate) use self::catalog::CreateMode;
pub use self::read::ReadTransaction;
use crate::collection::{Collection, CollectionPath, collection_name};
use crate::db::DbInner;
use crate::error::Error;
use crate::iter::{CollectionEntry, CollectionIter};
use crate::scan::{KeyPage, KeyScan};

/// An active database transaction. Reads and writes are buffered and only
/// applied atomically when the surrounding [`crate::Database::tx`] commits.
///
/// Awaiting [`Transaction::read`] (and the enclosing [`crate::Database::tx`] future) is
/// durability-safe to cancel by being dropped (`tokio::time::timeout`,
/// `select!`, or `JoinHandle::abort`). When the future is dropped mid-flight
/// the surrounding `Database::tx` uses an internal RAII guard to hand any
/// active transaction identity to managed retirement. Panics use the same handoff.
/// Durable helpers and garbage collection may reclaim physical resources
/// asynchronously.
pub struct Transaction {
    db: Arc<DbInner>,
    /// The engine identity that commits this body execution.
    identity: TxId,
    /// Reads the keys of this body execution. The first execution of a stale
    /// view call reads at the floor of the view (ADR-103).
    reader: BodyReader,
    inner: Arc<Mutex<TransactionInner>>,
}

struct TransactionInner {
    accesses: AccessOverlay,
    catalog: CatalogOverlay,
    operations: usize,
    write_bytes: usize,
    key_access_bytes: usize,
}

impl Transaction {
    /// Reads the value for `key` within the transaction, returning `None` when
    /// the key is absent. Repeatable: a value read once is returned consistently,
    /// and a key not found stays not found (avoiding phantom reads).
    ///
    /// Takes `&self`, so multiple reads can be polled concurrently (e.g. with
    /// `futures::future::join_all`) to fetch keys in parallel.
    pub async fn read(&self, c: &Collection, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.admit_operation(c)?;
        self.admit_key_access(key)?;
        let key = LogicalKey::new(c.address().clone(), key);
        // Brief lock to consult the per-transaction cache. The guard is dropped
        // before the backend read below so it is never held across `.await`.
        {
            let inner = self.inner.lock().unwrap();
            match inner.accesses.read(&key) {
                OverlayRead::Known(value) => return Ok(value),
                OverlayRead::Unknown => {}
            }
            if inner.catalog.is_dropped(c.address()) {
                return Err(Error::StaleCollection);
            }
            if inner.catalog.is_created(c.address()) {
                return Ok(None);
            }
        }

        match self.reader.read(&key).await {
            Ok(BodyRead { value, evidence }) => {
                let mut inner = self.inner.lock().unwrap();
                match value {
                    None => {
                        inner.accesses.record_not_found(key, evidence);
                        Ok(None)
                    }
                    Some(value) => {
                        inner.accesses.record_found(key, value.clone(), evidence);
                        Ok(Some(value.to_vec()))
                    }
                }
            }
            // A read is side-effect-free; `from_read` centralizes the mapping
            // (notably a sustained outage becomes the retry-safe
            // `Error::Unavailable` rather than `InDoubt`).
            Err(e) => Err(self.observe_error(Error::from_read(e))),
        }
    }

    /// Materializes one sorted page of keys within this transaction.
    ///
    /// The scan participates in serializable validation and reflects writes and
    /// deletes staged before this call. Values remain separate tracked reads.
    pub async fn scan_keys(&self, c: &Collection, scan: KeyScan<'_>) -> Result<KeyPage, Error> {
        self.admit_operation(c)?;
        let range = scan.normalize()?;
        let limit = range.limit;
        let (overlay, created) = {
            let inner = self.inner.lock().unwrap();
            if inner.catalog.is_dropped(c.address()) {
                return Err(Error::StaleCollection);
            }
            let overlay = inner.accesses.scan_mutations(c.address());
            (overlay, inner.catalog.is_created(c.address()))
        };

        if created {
            let keys = overlay
                .iter()
                .filter(|mutation| mutation.present && range.contains(&mutation.key))
                .map(|mutation| mutation.key.clone())
                .take(limit.unwrap_or(usize::MAX))
                .collect();
            return Ok(KeyPage::new(keys, limit));
        }

        let result = self
            .reader
            .scan(c.address(), &range, &overlay)
            .await
            .map_err(|e| self.observe_error(Error::from_read(e)))?;
        let keys = result.keys().to_vec();
        let access = result.into_access(c.address().clone(), range, overlay);
        self.inner.lock().unwrap().accesses.record_scan(access);
        Ok(KeyPage::new(keys, limit))
    }

    /// Stages a write of `value` to `key`.
    pub fn write(&self, c: &Collection, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.admit_operation(c)?;
        self.admit_key_access(key)?;
        self.db.transaction_limits.check_write_key(key)?;
        self.db.transaction_limits.check_value(value)?;
        let mut inner = self.inner.lock().unwrap();
        if inner.catalog.is_dropped(c.address()) {
            return Err(Error::InvalidInput(
                "cannot write a collection after dropping it".into(),
            ));
        }
        inner.admit_write(
            key.len(),
            value.len(),
            self.db.transaction_limits.max_write_bytes,
        )?;
        let key = LogicalKey::new(c.address().clone(), key);
        inner.accesses.write(key, Arc::from(value));
        Ok(())
    }

    /// Marks `key` for deletion within the transaction.
    pub fn delete(&self, c: &Collection, key: &[u8]) -> Result<(), Error> {
        self.admit_operation(c)?;
        self.admit_key_access(key)?;
        let mut inner = self.inner.lock().unwrap();
        if inner.catalog.is_dropped(c.address()) {
            return Err(Error::InvalidInput(
                "cannot write a collection after dropping it".into(),
            ));
        }
        inner.admit_write(key.len(), 0, self.db.transaction_limits.max_write_bytes)?;
        let key = LogicalKey::new(c.address().clone(), key);
        inner.accesses.delete(key);
        Ok(())
    }

    /// Returns this transaction's handle to the root collection.
    pub fn root_collection(&self) -> Collection {
        Collection::new_root(self.db.clone())
    }

    /// Strictly creates and binds a direct child collection.
    pub async fn create_collection(
        &self,
        parent: &Collection,
        name: impl AsRef<[u8]>,
    ) -> Result<Collection, Error> {
        let name = collection_name(name.as_ref())?;
        let (collection, _) = self.create_child(parent, &name, CreateMode::Strict).await?;
        Ok(collection)
    }

    /// Opens or creates a direct child and reports whether this transaction
    /// created it.
    pub async fn create_collection_if_absent(
        &self,
        parent: &Collection,
        name: impl AsRef<[u8]>,
    ) -> Result<(Collection, bool), Error> {
        let name = collection_name(name.as_ref())?;
        self.create_child(parent, &name, CreateMode::IfAbsent).await
    }

    /// Opens the direct child currently bound to `name`.
    pub async fn open_collection(
        &self,
        parent: &Collection,
        name: impl AsRef<[u8]>,
    ) -> Result<Collection, Error> {
        self.open_child(parent, &collection_name(name.as_ref())?)
            .await
    }

    /// Reports whether a direct child is currently bound to `name`.
    pub async fn collection_exists(
        &self,
        parent: &Collection,
        name: impl AsRef<[u8]>,
    ) -> Result<bool, Error> {
        let name = collection_name(name.as_ref())?;
        Ok(self.resolve_child(parent, &name).await?.is_some())
    }

    /// Resolves an unresolved collection path from the permanent root.
    pub async fn open_collection_path<P>(&self, path: P) -> Result<Collection, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        let path = path.try_into().map_err(Into::into)?;
        let mut parent = self.root_collection();
        for name in path.names() {
            parent = self.open_child(&parent, name).await?;
        }
        Ok(parent)
    }

    /// Reports whether every component of an unresolved path is bound.
    pub async fn collection_path_exists<P>(&self, path: P) -> Result<bool, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        let path = path.try_into().map_err(Into::into)?;
        let mut parent = self.root_collection();
        for name in path.names() {
            let Some(child) = self.resolve_child(&parent, name).await? else {
                return Ok(false);
            };
            parent = child;
        }
        Ok(true)
    }

    /// Returns an owned iterator over direct child bindings in raw-name order.
    ///
    /// The directory observation and materialization complete before the
    /// iterator is returned; the enclosing transaction validates that
    /// observation when it commits. Each yielded handle remains
    /// bound to the listed collection ID.
    pub async fn iter_collections(&self, parent: &Collection) -> Result<CollectionIter, Error> {
        self.admit_operation(parent)?;
        self.ensure_directory(parent.address()).await?;
        let current = {
            let mut inner = self.inner.lock().unwrap();
            inner.catalog.children(parent.address())?
        };
        let entries = current
            .into_iter()
            .map(|(name, id)| {
                CollectionEntry::new(
                    name.as_bytes().to_vec(),
                    Collection::new_child(
                        CollectionAddress::new(self.db.name.as_str(), id),
                        parent.address().clone(),
                        name,
                        self.db.clone(),
                    ),
                )
            })
            .collect();
        Ok(CollectionIter::new(entries))
    }

    /// Non-recursively drops the exact collection bound by `collection`.
    ///
    /// The drop takes effect at the commit. A background task then deletes the
    /// stored objects of the collection. If the database shuts down before the
    /// task ends, garbage collection deletes the objects that stay.
    pub async fn drop_collection(&self, collection: &Collection) -> Result<(), Error> {
        self.admit_operation(collection)?;
        if collection.address().id().is_root() {
            return Err(Error::InvalidInput(
                "the permanent root collection cannot be dropped".into(),
            ));
        }
        let (parent, name) = collection
            .binding()
            .ok_or_else(|| Error::InvalidInput("collection has no direct binding".into()))?;
        let (parent, name) = (parent.clone(), name.clone());
        self.ensure_directory(&parent).await?;
        self.ensure_directory(collection.address()).await?;

        let mut inner = self.inner.lock().unwrap();
        let has_key_writes = inner.accesses.has_writes_for(collection.address());
        inner
            .catalog
            .drop_collection(parent, name, collection.address(), has_key_writes)
    }

    /// Returns the error for an explicit abort.
    pub fn abort(&self) -> Result<(), Error> {
        Err(Error::Aborted)
    }

    pub(crate) fn new(
        db: Arc<DbInner>,
        identity: TxId,
        reservations: CollectionReservations,
        reader: BodyReader,
    ) -> Self {
        Transaction {
            db,
            identity,
            reader,
            inner: Arc::new(Mutex::new(TransactionInner {
                accesses: AccessOverlay::default(),
                catalog: CatalogOverlay::new(reservations),
                operations: 0,
                write_bytes: 0,
                key_access_bytes: 0,
            })),
        }
    }

    /// Returns another handle to the same transaction state. The framework
    /// passes a handle to the transaction body while keeping one
    /// to inspect the staged accesses after the body returns.
    pub(crate) fn handle(&self) -> Transaction {
        Transaction {
            db: self.db.clone(),
            identity: self.identity,
            reader: self.reader.clone(),
            inner: self.inner.clone(),
        }
    }

    /// The number of keys that the body read.
    pub(crate) fn read_count(&self) -> usize {
        self.inner.lock().unwrap().accesses.read_count()
    }

    pub(crate) fn collect_accesses(&self) -> (AccessSet, CatalogAccesses) {
        let inner = self.inner.lock().unwrap();
        (inner.accesses.accesses(), inner.catalog.accesses())
    }

    /// Binds a direct child according to `mode` and reports whether this
    /// transaction created it.
    pub(crate) async fn create_child(
        &self,
        parent: &Collection,
        name: &CollectionName,
        mode: CreateMode,
    ) -> Result<(Collection, bool), Error> {
        self.admit_operation(parent)?;
        self.ensure_directory(parent.address()).await?;
        let mut inner = self.inner.lock().unwrap();
        let (address, created) = inner.catalog.create_child(parent.address(), name, mode)?;
        Ok((
            Collection::new_child(
                address,
                parent.address().clone(),
                name.clone(),
                self.db.clone(),
            ),
            created,
        ))
    }

    /// Opens the direct child currently bound to `name`.
    pub(crate) async fn open_child(
        &self,
        parent: &Collection,
        name: &CollectionName,
    ) -> Result<Collection, Error> {
        self.resolve_child(parent, name)
            .await?
            .ok_or(Error::NotFound)
    }

    /// Returns the direct child currently bound to `name`, if any.
    pub(crate) async fn resolve_child(
        &self,
        parent: &Collection,
        name: &CollectionName,
    ) -> Result<Option<Collection>, Error> {
        self.admit_operation(parent)?;
        self.ensure_directory(parent.address()).await?;
        let id = self
            .inner
            .lock()
            .unwrap()
            .catalog
            .child(parent.address(), name)?;
        Ok(id.map(|id| {
            Collection::new_child(
                CollectionAddress::new(self.db.name.as_str(), id),
                parent.address().clone(),
                name.clone(),
                self.db.clone(),
            )
        }))
    }

    async fn ensure_directory(&self, parent: &CollectionAddress) -> Result<(), Error> {
        {
            let mut inner = self.inner.lock().unwrap();
            if !inner.catalog.prepare_directory(parent)? {
                return Ok(());
            }
        }

        let snapshot = self
            .reader
            .directory(parent, &self.identity)
            .await
            .map_err(|e| self.observe_error(Error::from_read_trans(e)))?;
        let mut inner = self.inner.lock().unwrap();
        inner.catalog.install_snapshot(parent.clone(), snapshot);
        Ok(())
    }

    /// Records what a failed engine read observed, and returns its error.
    ///
    /// A missing collection is an observation without a currentness interval
    /// (ADR-097).
    fn observe_error(&self, error: Error) -> Error {
        if matches!(error, Error::StaleCollection) {
            self.inner
                .lock()
                .unwrap()
                .catalog
                .record_missing_collection();
        }
        error
    }

    fn admit_key_access(&self, key: &[u8]) -> Result<(), Error> {
        let limit = self.db.transaction_limits.max_key_access_bytes;
        let mut inner = self.inner.lock().unwrap();
        inner.key_access_bytes = inner
            .key_access_bytes
            .checked_add(key.len())
            .filter(|&bytes| bytes <= limit)
            .ok_or(Error::LimitExceeded {
                resource: "transaction key access bytes",
                limit,
            })?;
        Ok(())
    }

    fn admit_operation(&self, collection: &Collection) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap();
        let limit = self.db.transaction_limits.max_operations;
        if inner.operations >= limit {
            return Err(Error::LimitExceeded {
                resource: "transaction operations",
                limit,
            });
        }
        inner.operations += 1;
        if collection.database_id() != self.db.database_id
            || collection.address().db_prefix() != self.db.name
        {
            return Err(Error::InvalidInput(
                "collection handle belongs to a different database".into(),
            ));
        }
        Ok(())
    }
}

impl TransactionInner {
    fn admit_write(
        &mut self,
        key_bytes: usize,
        value_bytes: usize,
        limit: usize,
    ) -> Result<(), Error> {
        let total = self
            .write_bytes
            .checked_add(key_bytes)
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .filter(|&bytes| bytes <= limit)
            .ok_or(Error::LimitExceeded {
                resource: "transaction write bytes",
                limit,
            })?;
        self.write_bytes = total;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::{Backend, CollectionPath, Database, KeyScan, memory::MemoryBackend};

    // ADR-031 phantom prevention, the in-flight case: when another instance
    // creates a key *while* a listing transaction is running — after it scanned
    // a leaf state cached before the call, but before it validated — the
    // create rewrites the covered leaf, which gives it a new revision. No cut
    // point after the start of the call covers the scanned state, so the
    // listing's validation detects the changed snapshot and replays the body.
    // The replay re-scans a current leaf observation and includes the racing
    // key. A create is never silently dropped from a listing it raced.
    #[tokio::test]
    async fn listing_replays_to_include_a_key_added_during_the_scan() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let db = Database::open("example", backend.clone()).await.unwrap();
        let path = CollectionPath::new(b"phantom-replay").unwrap();
        let coll = db.create_collection(&path).await.unwrap();
        let writer = Database::open("example", backend.clone()).await.unwrap();
        let writer_coll = writer.open_collection(&path).await.unwrap();

        let seed: Vec<Vec<u8>> = (0u32..5).map(|i| i.to_be_bytes().to_vec()).collect();
        for k in &seed {
            coll.write(k, b"v").await.unwrap();
        }
        coll.scan_keys(KeyScan::all()).await.unwrap();

        let extra = 999u32.to_be_bytes().to_vec();
        let first_execution = AtomicBool::new(true);

        // The listing runs in a read-only transaction. On its first body execution
        // the other instance commits a new key *after* the scan recorded the
        // leaf observation revision, modeling a create that lands mid-listing. That
        // invalidates the recorded snapshot, forcing a body replay.
        let listed = db
            .tx(|tx| {
                let coll = coll.clone();
                let writer_coll = writer_coll.clone();
                let extra = extra.clone();
                let first_execution = &first_execution;
                async move {
                    let keys = tx.scan_keys(&coll, KeyScan::all()).await?.into_keys();
                    if first_execution.swap(false, Ordering::SeqCst) {
                        writer_coll.write(&extra, b"v").await?;
                    }
                    Ok(keys)
                }
            })
            .await
            .unwrap();

        assert!(
            listed.contains(&extra),
            "the key created during the listing is included after the replay"
        );
        let mut expected: Vec<Vec<u8>> = seed;
        expected.push(extra);
        expected.sort();
        assert_eq!(
            listed, expected,
            "the listing observes the full, sorted committed set"
        );
        assert!(
            db.stats().transactions.replays >= 1,
            "the listing must have been replayed after its snapshot was invalidated"
        );
    }
}
