//! The database entry point. Ported from the Go `db.go`: opening a database,
//! the body replay loop, collections, and stats.

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_concurr::rt;
use glassdb_data::{DatabaseId, DbPrefix};
use glassdb_storage::{InlinePolicy, NodeSizePolicy, PersistentCacheConfig, PersistentCacheMedia};
use glassdb_trans::{
    AccessSet, BackupStats, BodyDecision, CatalogAccesses, Engine, EngineConfig, EngineTransaction,
    GcLimits, GcReport, Parallelism, ProtocolTiming, RetryTiming, StaleView, TopologyPolicy,
    TransError,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::collection::{Collection, CollectionPath};
use crate::diagnostics::Diagnostics;
use crate::error::Error;
use crate::limits::TransactionLimits;
use crate::stats::{Stats, TransactionStats};
use crate::tx::{CreateMode, ReadTransaction, Transaction};
use crate::version::check_or_create_db_meta;

/// Builds and opens a [`Database`], tweaking optional settings before opening.
///
/// Start from [`Database::builder`], chain any setters, then call
/// [`DatabaseBuilder::open`]. For the default configuration, [`Database::open`] is a
/// shorthand.
#[derive(Clone)]
pub struct DatabaseBuilder {
    name: String,
    backend: Arc<dyn Backend>,
    engine_config: EngineConfig,
    node_size_policy: NodeSizePolicy,
    protocol_timing: ProtocolTiming,
    transaction_limits: TransactionLimits,
}

impl DatabaseBuilder {
    /// Sets local transaction admission limits. See [`TransactionLimits`] for defaults.
    pub fn transaction_limits(mut self, limits: TransactionLimits) -> Self {
        self.engine_config
            .set_collection_reservation_limit(limits.max_collection_reservations);
        self.transaction_limits = limits;
        self
    }

    /// Sets the parallelism limits: the leaf operations of each transaction
    /// phase, the GC candidate checks, and the requests of each backup step.
    /// See [`Parallelism`] for defaults.
    pub fn parallelism(mut self, parallelism: Parallelism) -> Self {
        self.engine_config.set_parallelism(parallelism);
        self
    }

    /// Sets GC limits per database instance: the hint queues and the base write
    /// rate of background GC. See [`GcLimits`] for defaults.
    /// Cloned database handles share the queues; separate opens have independent limits.
    pub fn gc_limits(mut self, limits: GcLimits) -> Self {
        self.engine_config.set_gc_limits(limits);
        self
    }

    /// Sets the number of bytes dedicated to caching objects and metadata.
    /// Setting this too small may impact performance, as more backend calls are
    /// necessary. Zero disables decoded object caching.
    pub fn cache_size(mut self, bytes: usize) -> Self {
        self.engine_config.set_cache_size(bytes);
        self
    }

    /// Enables the best-effort persistent encoded-body cache.
    ///
    /// The cache identity is derived automatically from the database name and
    /// its persistent ID. Production capacities must be at least 131 MiB.
    pub fn persistent_cache(self, config: PersistentCacheConfig) -> Self {
        self.configure_persistent_cache(config, None)
    }

    /// Sets the retry schedules: one for a CAS round that lost to the write of
    /// another transaction, and one for a backend that fails or a wait for
    /// other transactions. Defaults to [`RetryTiming::default`].
    pub fn retry_timing(mut self, timing: RetryTiming) -> Self {
        self.engine_config.set_retry_timing(timing);
        self
    }

    /// Sets the batching window: how long a change of a leaf waits before it
    /// loads the leaf. Changes of the same leaf that arrive during the window
    /// share one write of the leaf: locks, commits, write-backs, and lock
    /// releases. A longer window batches more changes, and it adds its length
    /// to each of them. The window is local to each database instance. Zero
    /// disables it. Defaults to 1 ms.
    pub fn batching_window(mut self, window: Duration) -> Self {
        self.engine_config.set_batching_window(window);
        self
    }

    /// Sets local split and merge thresholds and proposes hard limits for a new
    /// database.
    /// Existing databases load their hard limits from metadata, ignoring the
    /// proposed hard cap and split headroom. Soft thresholds remain local.
    /// Creation fails if the hard limits cannot admit even an empty key.
    pub fn node_size_policy(mut self, policy: NodeSizePolicy) -> Self {
        self.node_size_policy = policy;
        self
    }

    /// Overrides the budgets for direct commits whose authoritative value is
    /// stored in the leaf (ADR-051, ADR-054). Values outside the budgets take
    /// locked commit. Budgets are local to each database instance. Aggregate
    /// pressure requests shared tree splits (ADR-056).
    pub fn inline_policy(mut self, policy: InlinePolicy) -> Self {
        self.engine_config.set_inline_policy(policy);
        self
    }

    /// Sets the policy that decides when leaves split and merge. The policy is
    /// local to each database instance, and database instances with different
    /// policies can share one database. Defaults to
    /// [`TopologyPolicy::Writers`]. The soft caps of [`NodeSizePolicy`] apply
    /// to every policy.
    pub fn topology_policy(mut self, policy: TopologyPolicy) -> Self {
        self.engine_config.set_topology_policy(policy);
        self
    }

    /// Proposes transaction timing for a new database. Existing databases load
    /// their timing from metadata and ignore this proposal. The clock-skew
    /// allowance must bound every database instance using the database.
    ///
    /// Durations must fit in unsigned 64-bit nanoseconds, and the pending
    /// timeout must be at least two nanoseconds so its refresh interval is nonzero.
    pub fn protocol_timing(mut self, timing: ProtocolTiming) -> Self {
        self.protocol_timing = timing;
        self
    }

    /// Opens the database, validating the name and creating its metadata if
    /// needed.
    /// Names must contain 1–255 ASCII letters or digits.
    ///
    /// The open retries a storage outage in place with the `wait` schedule of
    /// [`RetryTiming`], and returns [`Error::Unavailable`] when the outage
    /// lasts longer.
    pub async fn open(self) -> Result<Database, Error> {
        let DatabaseBuilder {
            name,
            backend: b,
            mut engine_config,
            node_size_policy,
            protocol_timing,
            transaction_limits,
        } = self;

        DbPrefix::try_from(name.as_str())
            .map_err(|error| Error::InvalidInput(error.to_string()))?;
        let backend = Arc::new(glassdb_backend::StatsBackend::new(b));
        let metadata = check_or_create_db_meta(
            &backend,
            &name,
            node_size_policy,
            protocol_timing,
            engine_config.retry_timing().wait,
        )
        .await?;
        let database_id = metadata.id;
        engine_config.set_node_size_policy(
            transaction_limits.size_policy(metadata.node_size_policy(node_size_policy)?),
        );
        engine_config.set_protocol_timing(metadata.timing);
        let engine = Engine::open(&name, database_id, backend, engine_config)
            .await
            .map_err(Error::from_read)?;

        let inner = Arc::new(DbInner {
            name,
            database_id,
            engine,
            transaction_limits,
            stats: Mutex::new(Stats::default()),
            operations: OperationLifecycle::new(),
        });
        Ok(Database { inner })
    }

    /// Configures the persistent cache with an optional explicit media.
    pub(crate) fn configure_persistent_cache(
        mut self,
        config: PersistentCacheConfig,
        media: Option<PersistentCacheMedia>,
    ) -> Self {
        self.engine_config.set_persistent_cache(config, media);
        self
    }

    fn new(name: impl Into<String>, backend: Arc<dyn Backend>) -> Self {
        DatabaseBuilder {
            name: name.into(),
            backend,
            engine_config: EngineConfig::default(),
            node_size_policy: NodeSizePolicy::default(),
            protocol_timing: ProtocolTiming::default(),
            transaction_limits: TransactionLimits::default(),
        }
    }
}

pub(crate) struct DbInner {
    pub(crate) name: String,
    pub(crate) database_id: DatabaseId,
    pub(crate) engine: Engine,
    pub(crate) transaction_limits: TransactionLimits,
    stats: Mutex<Stats>,
    // Admission and drain cover every public asynchronous operation, including
    // the few APIs that do not run through a transaction.
    operations: OperationLifecycle,
}

/// An open GlassDB database instance.
#[derive(Clone)]
pub struct Database {
    inner: Arc<DbInner>,
}

impl Database {
    /// Starts building a database with the given name and backend. Chain setters
    /// on the returned [`DatabaseBuilder`], then call [`DatabaseBuilder::open`].
    ///
    /// `b` may be any concrete backend (`MemoryBackend::new()`, etc.) or a
    /// pre-erased `Arc<dyn Backend>` (covered by the crate's `impl Backend for
    /// Arc<B>` blanket).
    pub fn builder<B>(name: impl Into<String>, b: B) -> DatabaseBuilder
    where
        B: Backend + 'static,
    {
        DatabaseBuilder::new(name, Arc::new(b))
    }

    /// Opens a database with the given name using default options. Shorthand for
    /// `Database::builder(name, b).open()`.
    pub async fn open<B>(name: &str, b: B) -> Result<Database, Error>
    where
        B: Backend + 'static,
    {
        Database::builder(name, b).open().await
    }

    /// Gracefully shuts the database down: refuses new public asynchronous
    /// operations (they return [`Error::ShuttingDown`]) and awaits admitted
    /// operations and background protocol work. Post-commit key write-back is
    /// drained as a finite pass; a leaf blocked by a live structural holder is
    /// deferred to lazy recovery rather than waited on.
    /// Idempotent; safe to call from multiple [`Database`] clones concurrently.
    /// Managed transaction retirement is part of the drain and can wait
    /// indefinitely on storage or protocol recovery. Cancelling this future is
    /// safe; a later call resumes the shutdown.
    ///
    /// Dropping the last [`Database`] still aborts background work, but
    /// `shutdown` additionally waits for those tasks to stop. It cannot wait for
    /// a backend mutation whose future was previously cancelled.
    pub async fn shutdown(&self) {
        self.inner.operations.shutdown().await;
        self.inner.engine.shutdown().await;
    }

    /// Returns the permanent, key-bearing root collection.
    pub fn root_collection(&self) -> Collection {
        Collection::new_root(self.inner.clone())
    }

    /// Resolves a logical path to its currently bound collection ID.
    ///
    /// A string names one top-level collection; use [`CollectionPath`] for a
    /// nested path.
    pub async fn open_collection<P>(&self, path: P) -> Result<Collection, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        self.strong_reads().open_collection(path).await
    }

    /// Reports whether every component of a logical collection path is bound.
    ///
    /// A string names one top-level collection; use [`CollectionPath`] for a
    /// nested path.
    pub async fn collection_exists<P>(&self, path: P) -> Result<bool, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        self.strong_reads().collection_exists(path).await
    }

    /// Strictly creates the final component of `path`.
    ///
    /// Every ancestor must already exist. A string names one top-level
    /// collection; use [`CollectionPath`] for a nested path.
    pub async fn create_collection<P>(&self, path: P) -> Result<Collection, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        let path = path.try_into().map_err(Into::into)?;
        self.inner
            .tx(move |tx| create_path_in_transaction(tx, path.clone(), CreateMode::Strict))
            .await
    }

    /// Returns the final component of `path`, creating it when absent.
    ///
    /// Every ancestor must already exist. A string names one top-level
    /// collection; use [`CollectionPath`] for a nested path.
    pub async fn create_collection_if_absent<P>(&self, path: P) -> Result<Collection, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        let path = path.try_into().map_err(Into::into)?;
        self.inner
            .tx(move |tx| create_path_in_transaction(tx, path.clone(), CreateMode::IfAbsent))
            .await
    }

    /// Executes `f` within a serializable transaction, replaying it on conflicts.
    /// The value returned by `f` on a successful commit is returned to the
    /// caller.
    ///
    /// `f` receives the [`Transaction`] handle by value and returns a future, so the
    /// transaction future is `Send` and can be `tokio::spawn`-ed. Write the body
    /// as `|tx| async move { ... }`. The framework owns body replay and may
    /// invoke `f` multiple times, so `f` must be `FnMut`.
    ///
    /// `f` must not await another transaction on the same database. The other
    /// transaction can wait for this one to end, and then both block forever.
    ///
    /// When `f` only reads, the transaction takes effect at one point after
    /// the start of this call. It sees every transaction that committed before
    /// the call started.
    ///
    /// # Error outcomes
    ///
    /// When `f` returns an error outcome, the writes of that execution are
    /// discarded and its reads are validated. If those reads were inconsistent,
    /// `f` is replayed; otherwise the original error is returned. Conditions derived from
    /// transaction reads must therefore return an error, for example with
    /// [`crate::ensure_tx!`], rather than assert or panic.
    ///
    /// # Explicit abort
    ///
    /// [`Transaction::abort`] returns [`Error::Aborted`]. When `f` returns this
    /// error, GlassDB rejects the staged changes and validates the reads like it
    /// does for other error outcomes. If `f` handles the error and returns a
    /// commit outcome, the transaction can commit.
    ///
    /// # Panics
    ///
    /// A panic from `f` propagates with its original payload. It is neither
    /// read-validated nor replayed, even when the execution observed an
    /// inconsistent snapshot. Uncommitted database changes stay unpublished.
    /// If an earlier execution left a transaction identity active for a
    /// body replay, unwinding synchronously hands that identity to managed
    /// recovery; physical lock and prepared-object reclamation may finish later.
    ///
    /// # Cancellation
    ///
    /// This future is durability-safe to cancel: dropping it cannot produce a
    /// partial logical commit. The resources of an active transaction identity
    /// are handed to managed recovery before the future is destroyed.
    /// Cancellation does not guarantee rollback, because a transaction-record
    /// commit or direct-commit leaf CAS already dispatched when the future is
    /// dropped may still commit even though the caller receives no result.
    pub async fn tx<T, F, Fut>(&self, f: F) -> Result<T, Error>
    where
        F: FnMut(Transaction) -> Fut + Send,
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        self.inner.tx(f).await
    }

    /// Returns a new view that runs stale read-only transactions with the
    /// bound `max_staleness`.
    ///
    /// Each call returns a view with its own order, so the calls through two
    /// views are not ordered with each other. While a view lives, the cache
    /// keeps the earlier states that its cut point can use. See
    /// [`StaleDatabaseView::read_tx`].
    ///
    /// Each collection helper of the view is the same as a
    /// [`StaleDatabaseView::read_tx`] whose body does the work of the strong
    /// helper of this database, with the same guarantees.
    pub fn stale(&self, max_staleness: Duration) -> StaleDatabaseView {
        StaleDatabaseView {
            inner: self.inner.clone(),
            state: self.inner.engine.new_stale_view(max_staleness),
        }
    }

    /// Runs one full GC and returns when it is complete.
    ///
    /// A full GC lists every transaction record of the database once and checks
    /// each one with the same safety rules as background GC, with at most
    /// `parallelism` checks at the same time. It does not wait for records
    /// inside their retention period: the report counts them as deferred and
    /// gives the time after which a check of the first one can succeed. To remove all
    /// garbage of a finished load, call it again until the report has no
    /// deferred records and no records with reclaimed effects.
    ///
    /// Background GC, transactions, and other database instances continue
    /// while it runs. Records that transactions create during a full GC can be
    /// missed. A full GC makes backend reads, LISTs, and deletes at the rate
    /// that `parallelism` permits, so it can slow down transactions that run
    /// at the same time.
    ///
    /// # Errors
    ///
    /// A LIST retries a storage outage in place with the `wait` schedule of
    /// [`RetryTiming`]. A LIST that still fails ends the full GC with an
    /// error. Failed checks do not: the report counts them.
    ///
    /// # Cancellation
    ///
    /// Dropping the future stops the full GC, also in the middle of a check.
    /// This is safe: the steps of a check are idempotent, the delete of the
    /// record is the last step, and a later check repeats the steps that
    /// remain.
    pub async fn collect_garbage(&self, parallelism: NonZeroUsize) -> Result<GcReport, Error> {
        let _guard = self.inner.admit_operation()?;
        self.inner
            .engine
            .collect_garbage(parallelism)
            .await
            .map_err(Error::from_read_trans)
    }

    /// Addresses the backup `name` at `source` for [`crate::restore`], with
    /// the retry timing of this database.
    pub(crate) fn backup_source(
        &self,
        source: Arc<dyn Backend>,
        name: &str,
    ) -> Result<glassdb_trans::BackupSource, Error> {
        Ok(self.inner.engine.backup_source(source, name)?)
    }

    /// Writes a backup of the database at one instant to the objects under
    /// `name/` in `dest` (ADR-126). `name` must have no object in `dest`.
    /// Restore the backup with [`crate::restore`].
    ///
    /// The backup contains every key and child collection that committed
    /// before its instant, and nothing that committed after it. Reads and
    /// writes continue while it runs. Collection drops wait until the backup
    /// ends. First the backup marks each leaf and each collection record,
    /// which takes about the leaf count divided by [`Parallelism::backup`],
    /// times one backend round trip. The first write
    /// of a [`Database`] on a marked leaf waits a few round trips. Writes on
    /// marked leaves also wait for a short time when the backup takes its
    /// instant, or longer if another database instance stopped. Then the backup
    /// reads the values, and writes them to `dest`. The first write of each
    /// object after the instant writes one more object, which the backup
    /// deletes when it ends.
    ///
    /// The memory of the backup does not grow with the size of the database.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidInput`] if `name` is not a valid name, or if `name`
    /// has objects in `dest`. [`Error::Unavailable`] if another backup of the
    /// database runs, if the backup lost its lease, if other database
    /// instances stopped in each of its attempts, or if `dest` stays
    /// unavailable, for example in an outage.
    /// [`Error::ShuttingDown`] if [`Database::shutdown`] started. A failed
    /// backup can leave objects under `name` without the manifest. A restore
    /// rejects such a backup, and a new backup needs another name.
    ///
    /// # Cancellation
    ///
    /// Dropping the future stops the backup. Its identities then get a final
    /// status in the background, so writes do not wait for it, and
    /// [`Database::shutdown`] waits only for that cleanup. A stopped backup
    /// leaves objects under `name` without the manifest.
    ///
    /// [`Database::shutdown`] stops a running backup in the same way, and the
    /// backup returns [`Error::ShuttingDown`].
    pub async fn backup(&self, dest: Arc<dyn Backend>, name: &str) -> Result<BackupStats, Error> {
        let _guard = self.inner.admit_operation()?;
        let result = tokio::select! {
            result = self.inner.engine.backup(dest, name) => result,
            () = self.inner.operations.stopping.cancelled() => return Err(Error::ShuttingDown),
        };
        result.map_err(|error| match error {
            // The lease of the backup expired, usually in an outage, or an
            // instance stopped in each attempt (ADR-134).
            TransError::Wounded => Error::Unavailable(
                "the backup lost its lease, or another database instance did not answer it; \
                 take it again with a new name"
                    .to_string(),
            ),
            TransError::Retry | TransError::ValidateRetry(_) | TransError::LockTimeout => {
                Error::internal(format!("the backup was interrupted: {error}"))
            }
            error => error.into(),
        })
    }

    /// Retrieves cumulative foreground and background performance stats.
    ///
    /// Counters only increase; subtract snapshots for intervals. Collection is
    /// not an atomic cut across concurrently active engine components.
    pub fn stats(&self) -> Stats {
        let engine = self.inner.engine.stats_and_reset();
        let delta = Stats {
            backend: engine.backend,
            cache: engine.cache,
            monitor: engine.monitor,
            locker: engine.locker,
            coordinator: engine.coordinator,
            direct_commit: engine.direct_commit,
            topology: engine.topology,
            gc: engine.gc,
            ..Default::default()
        };
        let mut stats = self.inner.stats.lock().unwrap();
        *stats += delta;
        *stats
    }

    /// Returns local GC work and the leaf coordinator's live state for
    /// operators investigating GC backlog, hangs, or contention. See
    /// [`crate::diagnostics`] for the snapshot shape and how to enable the
    /// complementary `tracing` events.
    pub fn diagnostics(&self) -> Diagnostics {
        let engine = self.inner.engine.diagnostics();
        Diagnostics {
            gc: engine.gc,
            coordinator_dedup: engine.coordinator_dedup,
        }
    }

    fn strong_reads(&self) -> DatabaseReads<'_> {
        DatabaseReads {
            inner: &self.inner,
            stale: None,
        }
    }
}

/// Runs stale read-only transactions of one database with one staleness
/// bound. [`Database::stale`] returns it.
///
/// A view is cheap to clone. Clones share the order of the view.
#[derive(Clone)]
pub struct StaleDatabaseView {
    inner: Arc<DbInner>,
    state: StaleView,
}

impl StaleDatabaseView {
    /// Runs `f` as a stale read-only transaction and returns its result.
    ///
    /// The body sees the state of the database at one instant, its cut point.
    /// The cut point is at most the bound of this view older than the start of
    /// this call, on the clock of this instance, and `Duration::MAX` accepts
    /// any age. The result is serializable.
    ///
    /// The calls through this view and through its clones are ordered: a call
    /// sees every transaction whose effect an earlier call saw. Calls through
    /// two different views are not ordered. A call through a new view can
    /// miss, on one key, a write that a call through another view saw on
    /// another key.
    ///
    /// A view keeps the cut point of its earlier calls while that point is
    /// within the bound and the cache still has the states of that point. So a
    /// call can miss a write that this instance committed within the bound
    /// before the call, also a write that an earlier transaction of this
    /// instance saw. With `Duration::MAX`, the view gives one consistent state
    /// that changes only when the cache does not have a state at its cut
    /// point. Use a new view to read newer data.
    ///
    /// With a warm cache, a stale read-only transaction can finish with no
    /// backend operation. When the cache cannot supply a cut point, it
    /// validates its reads like [`Database::tx`]. The body can run more than
    /// once, as in [`Database::tx`].
    ///
    /// If other instances write the same data all the time, this validation
    /// fails. After a few times, the call takes a snapshot of the objects that
    /// the body read. Writers of these objects wait for a short time. The
    /// instance keeps the snapshot in its cache and renews it in the background
    /// while calls use it, so later calls with the same reads do not wait. Use the
    /// same bound for these calls.
    ///
    /// With a view whose bound is `Duration::ZERO`, the result and the cost
    /// are the same as those of a read-only [`Database::tx`]. The result
    /// contains every transaction of any instance that committed before the
    /// call started. Use a view with a zero bound, or [`Database::tx`], when
    /// the reads must follow everything that this instance wrote or
    /// observed.
    pub async fn read_tx<T, F, Fut>(&self, mut f: F) -> Result<T, Error>
    where
        F: FnMut(ReadTransaction) -> Fut + Send,
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        self.inner
            .tx_with(Some(&self.state), |tx| f(ReadTransaction::new(tx)))
            .await
    }

    /// Resolves a logical path to its bound collection ID.
    ///
    /// A string names one top-level collection; use [`CollectionPath`] for a
    /// nested path.
    pub async fn open_collection<P>(&self, path: P) -> Result<Collection, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        self.reads().open_collection(path).await
    }

    /// Reports whether every component of a logical collection path is bound.
    ///
    /// A string names one top-level collection; use [`CollectionPath`] for a
    /// nested path.
    pub async fn collection_exists<P>(&self, path: P) -> Result<bool, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        self.reads().collection_exists(path).await
    }

    fn reads(&self) -> DatabaseReads<'_> {
        DatabaseReads {
            inner: &self.inner,
            stale: Some(&self.state),
        }
    }
}

/// The collection helpers of one database, as strong transactions or as
/// stale read-only transactions.
struct DatabaseReads<'a> {
    inner: &'a Arc<DbInner>,
    /// `None` runs each helper as a strong transaction, so that the strong
    /// helpers of [`Database`] share these bodies.
    stale: Option<&'a StaleView>,
}

impl DatabaseReads<'_> {
    async fn open_collection<P>(&self, path: P) -> Result<Collection, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        let path = path.try_into().map_err(Into::into)?;
        self.inner
            .tx_with(self.stale, move |tx| {
                open_path_in_transaction(tx, path.clone())
            })
            .await
    }

    async fn collection_exists<P>(&self, path: P) -> Result<bool, Error>
    where
        P: TryInto<CollectionPath>,
        P::Error: Into<Error>,
    {
        let path = path.try_into().map_err(Into::into)?;
        self.inner
            .tx_with(self.stale, move |tx| {
                path_exists_in_transaction(tx, path.clone())
            })
            .await
    }
}

/// Resolves `path` through one transaction.
async fn open_path_in_transaction(
    tx: Transaction,
    path: CollectionPath,
) -> Result<Collection, Error> {
    tx.open_collection_path(&path).await
}

/// Checks every binding in `path` through one transaction.
async fn path_exists_in_transaction(tx: Transaction, path: CollectionPath) -> Result<bool, Error> {
    tx.collection_path_exists(&path).await
}

/// Creates the final binding in `path` through one serializable transaction.
async fn create_path_in_transaction(
    tx: Transaction,
    path: CollectionPath,
    mode: CreateMode,
) -> Result<Collection, Error> {
    let (name, ancestors) = path
        .names()
        .split_last()
        .expect("CollectionPath always has one segment");
    let mut parent = tx.root_collection();
    for ancestor in ancestors {
        parent = tx.open_child(&parent, ancestor).await?;
    }
    Ok(tx.create_child(&parent, name, mode).await?.0)
}

struct OperationLifecycle {
    state: Mutex<OperationState>,
    drained: Notify,
    // Cancelled when shutdown starts, so that long operations stop early.
    stopping: CancellationToken,
}

struct OperationState {
    shutting_down: bool,
    active: usize,
}

impl OperationLifecycle {
    fn new() -> Self {
        Self {
            state: Mutex::new(OperationState {
                shutting_down: false,
                active: 0,
            }),
            drained: Notify::new(),
            stopping: CancellationToken::new(),
        }
    }

    fn admit(&self) -> Result<OperationGuard<'_>, Error> {
        let mut state = self.state.lock().unwrap();
        if state.shutting_down {
            return Err(Error::ShuttingDown);
        }
        state.active += 1;
        Ok(OperationGuard { lifecycle: self })
    }

    async fn shutdown(&self) {
        self.stopping.cancel();
        loop {
            let notified = self.drained.notified();
            {
                let mut state = self.state.lock().unwrap();
                state.shutting_down = true;
                if state.active == 0 {
                    return;
                }
            }
            notified.await;
        }
    }
}

pub(crate) struct OperationGuard<'a> {
    lifecycle: &'a OperationLifecycle,
}

impl Drop for OperationGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.lifecycle.state.lock().unwrap();
        state.active -= 1;
        if state.active == 0 {
            self.lifecycle.drained.notify_waiters();
        }
    }
}

impl DbInner {
    /// Admits a transaction call or stale read while shutdown has not begun.
    pub(crate) fn admit_operation(&self) -> Result<OperationGuard<'_>, Error> {
        self.operations.admit()
    }

    pub(crate) async fn tx<T, F, Fut>(self: &Arc<Self>, f: F) -> Result<T, Error>
    where
        F: FnMut(Transaction) -> Fut + Send,
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        self.tx_with(None, f).await
    }

    pub(crate) async fn tx_with<T, F, Fut>(
        self: &Arc<Self>,
        stale: Option<&StaleView>,
        f: F,
    ) -> Result<T, Error>
    where
        F: FnMut(Transaction) -> Fut + Send,
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        let _guard = self.admit_operation()?;

        let mut stats = TransactionStats {
            completed: 1,
            ..Default::default()
        };
        let begin = rt::Instant::now();
        let res = self.tx_impl(stale, f, &mut stats).await;
        stats.elapsed = begin.elapsed();
        self.update_transaction_stats(stats);
        res
    }

    fn update_transaction_stats(&self, transaction: TransactionStats) {
        let mut stats = self.stats.lock().unwrap();
        stats.transactions += transaction;
    }

    async fn tx_impl<T, F, Fut>(
        self: &Arc<Self>,
        stale: Option<&StaleView>,
        mut f: F,
        stats: &mut TransactionStats,
    ) -> Result<T, Error>
    where
        F: FnMut(Transaction) -> Fut + Send,
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        let mut driver = TransactionDriver::new(&self.engine, stale);

        let result: Result<T, Error> = loop {
            let tx = Transaction::new(
                self.clone(),
                *driver.handle.id(),
                driver.handle.collection_reservations(),
                self.engine.body_reader(&mut driver.handle),
            );
            let body_outcome = f(tx.handle()).await;

            // Collect the accesses produced by the transaction body.
            let (accesses, catalog_accesses) = tx.collect_accesses();
            stats.reads += tx.read_count() as u64;
            stats.writes += accesses.write_count() as u64;

            if body_outcome.is_ok() {
                // Only the accesses of the latest body execution are
                // committed, so only they can put a change of the caller in
                // doubt.
                let stages_change = accesses.write_count() > 0 || catalog_accesses.has_writes();
                driver.install_accesses(accesses, catalog_accesses);
                match driver.commit().await {
                    Ok(BodyDecision::ReturnOutcome) => break body_outcome,
                    Ok(BodyDecision::ReplayBody) => {}
                    // A body that staged no change leaves nothing of the
                    // caller in doubt when its commit fails (ADR-015).
                    Err(e) if !stages_change => break Err(Error::from_read_trans(e)),
                    Err(e) => break Err(e.into()),
                }
            } else {
                // The transaction body returned an error outcome. It might be based
                // on a spurious read, so validate only the reads. The error may
                // escape only once validation has certified that snapshot: a
                // validation that could not finish proves nothing about the reads
                // behind the error, so the caller learns about the failed
                // validation instead.
                match driver
                    .validate_error_outcome(accesses, catalog_accesses)
                    .await
                {
                    Ok(BodyDecision::ReplayBody) => {}
                    Ok(BodyDecision::ReturnOutcome) => break body_outcome,
                    Err(e) => break Err(Error::from_read_trans(e)),
                }
            }
            stats.replays += 1;
        };

        let end_result = driver.finish().await;
        if let Err(e) = end_result
            && result.is_ok()
        {
            return Err(e.into());
        }
        result
    }
}

/// Drives the engine-side transitions for one public transaction.
struct TransactionDriver<'a> {
    engine: &'a Engine,
    handle: EngineTransaction,
}

impl<'a> TransactionDriver<'a> {
    fn new(engine: &'a Engine, stale: Option<&StaleView>) -> Self {
        let handle = match stale {
            Some(stale) => engine.begin_stale_transaction(stale),
            None => engine.begin_transaction(AccessSet::default(), CatalogAccesses::default()),
        };
        Self { engine, handle }
    }

    /// Installs the accesses collected from the latest transaction-body
    /// execution.
    fn install_accesses(&mut self, accesses: AccessSet, catalog_accesses: CatalogAccesses) {
        self.engine
            .reset_transaction(&mut self.handle, accesses, catalog_accesses);
    }

    /// Validates the reads that led the transaction body to return an error.
    async fn validate_error_outcome(
        &mut self,
        accesses: AccessSet,
        catalog_accesses: CatalogAccesses,
    ) -> Result<BodyDecision, TransError> {
        self.install_accesses(accesses.into_read_only(), catalog_accesses.into_read_only());
        self.engine.validate_reads(&mut self.handle).await
    }

    /// Commits the accesses installed for the latest transaction-body execution.
    async fn commit(&mut self) -> Result<BodyDecision, TransError> {
        self.engine.commit(&mut self.handle).await
    }

    /// Finalizes the active transaction identity, if any.
    async fn finish(mut self) -> Result<(), TransError> {
        self.engine.end(&mut self.handle).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use glassdb_backend::memory::MemoryBackend;
    use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture};
    use glassdb_backend::{Backend, BackendError};
    use glassdb_data::{ObjectPath, TxId};

    use super::*;

    // `SERIAL_FALLBACK_AFTER` (3, in `algo`) acquisition passes of
    // `CAS_RETRIES` (50, in `leaf_coord`) root conflicts each, from
    // glassdb-trans. Parallel acquisition gives up at that threshold or at its
    // parallel timeout, whichever comes first. The tests assert that the
    // transaction renewed its identity, so if these constants change and
    // parallel acquisition absorbs the conflicts, the tests fail. They do not
    // pass without serial acquisition.
    const SERIAL_TRANSITION_CONFLICTS: usize = 3 * 50;

    /// The conflicts that the hook can still inject, and the identities that
    /// wrote a transaction record.
    struct RootConflicts {
        remaining: Arc<AtomicUsize>,
        identities: Arc<Mutex<BTreeSet<TxId>>>,
    }

    fn fail_root_conflicts(backend: &HookBackend, failures: usize) -> RootConflicts {
        let remaining = Arc::new(AtomicUsize::new(failures));
        let identities = Arc::new(Mutex::new(BTreeSet::new()));
        let hook_remaining = remaining.clone();
        let hook_identities = identities.clone();
        backend.set_before(move |operation| {
            if let BackendOp::WriteIf { path, .. } | BackendOp::WriteIfNotExists { path, .. } =
                operation
                && let Ok(ObjectPath::Transaction { id, .. }) = ObjectPath::try_from(*path)
            {
                hook_identities.lock().unwrap().insert(id);
            }
            let fail = matches!(
                operation,
                BackendOp::WriteIf { path, .. } if path.ends_with("/_r")
            ) && hook_remaining
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                    count.checked_sub(1)
                })
                .is_ok();
            let result = if fail {
                Err(BackendError::Precondition)
            } else {
                Ok(())
            };
            let future: HookFuture = Box::pin(async move { result });
            future
        });
        RootConflicts {
            remaining,
            identities,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn serial_renewal_does_not_replay_a_point_transaction_body() {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()) as Arc<dyn Backend>);
        let db = Database::builder("serialpoint", backend.clone())
            .inline_policy(InlinePolicy::none())
            .open()
            .await
            .unwrap();
        let conflicts = fail_root_conflicts(&backend, SERIAL_TRANSITION_CONFLICTS);
        let bodies = Arc::new(AtomicUsize::new(0));

        db.tx({
            let bodies = bodies.clone();
            move |tx| {
                bodies.fetch_add(1, Ordering::SeqCst);
                async move {
                    let root = tx.root_collection();
                    tx.write(&root, b"key", b"value")
                }
            }
        })
        .await
        .unwrap();

        assert_eq!(conflicts.remaining.load(Ordering::SeqCst), 0);
        // Each identity that acquires locks writes a transaction record. A
        // second identity shows the renewal for serial acquisition happened.
        assert!(
            conflicts.identities.lock().unwrap().len() >= 2,
            "the transaction must renew its identity for serial acquisition"
        );
        assert_eq!(bodies.load(Ordering::SeqCst), 1);
        db.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn body_replay_reuses_collection_ids_owned_by_the_same_identity() {
        let backend = Arc::new(MemoryBackend::new());
        let db = Database::open("collectionreplay", backend.clone())
            .await
            .unwrap();
        let peer = Database::open("collectionreplay", backend).await.unwrap();
        let peer_root = peer.root_collection();
        peer_root.write(b"key", b"initial").await.unwrap();
        let collection_ids = Arc::new(Mutex::new(Vec::new()));
        let bodies = Arc::new(AtomicUsize::new(0));

        let child = db
            .tx({
                let collection_ids = collection_ids.clone();
                let bodies = bodies.clone();
                move |tx| {
                    let collection_ids = collection_ids.clone();
                    let peer_root = peer_root.clone();
                    let first = bodies.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        let root = tx.root_collection();
                        tx.read(&root, b"key").await?;
                        let child = tx.create_collection(&root, b"child").await?;
                        collection_ids.lock().unwrap().push(child.address().clone());
                        if first {
                            peer_root.write(b"key", b"changed").await?;
                        }
                        tx.write(&root, b"key", b"committed")?;
                        Ok(child)
                    }
                }
            })
            .await
            .unwrap();

        assert_eq!(bodies.load(Ordering::SeqCst), 2);
        {
            let collection_ids = collection_ids.lock().unwrap();
            assert_eq!(collection_ids[0], collection_ids[1]);
            assert_eq!(child.address(), &collection_ids[1]);
        }
        child.write(b"child-key", b"value").await.unwrap();
        assert_eq!(child.read(b"child-key").await.unwrap().unwrap(), b"value");
        db.shutdown().await;
        peer.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn serial_renewal_replays_a_collection_change_body() {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()) as Arc<dyn Backend>);
        let db = Database::builder("serialcollection", backend.clone())
            .inline_policy(InlinePolicy::none())
            .open()
            .await
            .unwrap();
        let conflicts = fail_root_conflicts(&backend, SERIAL_TRANSITION_CONFLICTS);
        let bodies = Arc::new(AtomicUsize::new(0));
        let collection_ids = Arc::new(Mutex::new(Vec::new()));

        let child = db
            .tx({
                let bodies = bodies.clone();
                let collection_ids = collection_ids.clone();
                move |tx| {
                    bodies.fetch_add(1, Ordering::SeqCst);
                    let collection_ids = collection_ids.clone();
                    async move {
                        let root = tx.root_collection();
                        let child = tx.create_collection(&root, b"child").await?;
                        collection_ids.lock().unwrap().push(child.address().clone());
                        tx.write(&root, b"key", b"value")?;
                        Ok(child)
                    }
                }
            })
            .await
            .unwrap();

        assert_eq!(conflicts.remaining.load(Ordering::SeqCst), 0);
        // See `serial_renewal_does_not_replay_a_point_transaction_body`.
        assert!(
            conflicts.identities.lock().unwrap().len() >= 2,
            "the transaction must renew its identity for serial acquisition"
        );
        assert_eq!(bodies.load(Ordering::SeqCst), 2);
        {
            let collection_ids = collection_ids.lock().unwrap();
            assert_ne!(collection_ids[0], collection_ids[1]);
        }
        assert_eq!(child.name(), Some(b"child".as_slice()));
        db.shutdown().await;
    }
}
