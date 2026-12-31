//! The transaction engine and its runtime graph.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use glassdb_backend::{Backend, BackendStats, StatsBackend};
use glassdb_concurr::{Background, DedupKeySnapshot, RetrySchedule, rt};
use glassdb_data::{CollectionAddress, CollectionId, DatabaseId, DbPrefix, TxId};
use glassdb_storage::transaction::TxRecordStore;
use glassdb_storage::{
    BackupObjects, BackupRegistryStore, CacheStats, CachedStore, CollectionStore, InlinePolicy,
    InstantBodyStore, NodeReads, NodeSizePolicy, NodeStore, PersistentCache, PersistentCacheConfig,
    PersistentCacheMedia, Requirement, StorageError, StructuralIntentStore, Timeline, TreeRouter,
    ViewRead, YieldRequestStore,
};

use crate::access::AccessSet;
use crate::algo::{
    Algo, BodyDecision, CommitSides, DirectCommit, DirectCommitStats, Handle, LockAcquisition,
    ReadValidator, TxIdentities,
};
use crate::backup::{BackupSource, BackupStats, Backups, backup_name};
use crate::backup_participants::BackupParticipants;
use crate::collection_catalog::CollectionCatalog;
use crate::collection_commit::{CollectionCommit, CollectionReservations};
use crate::collection_coordination::CollectionStateResolver;
use crate::collections::{CatalogAccesses, CollectionLifecycle};
use crate::error::TransError;
use crate::gc::{Gc, GcDiagnostics, GcLimits, GcReport, GcStats, Reclaimer};
use crate::gc_hints::GcHints;
use crate::instant_body_cleanup::InstantBodyCleanup;
use crate::instant_reader::InstantReader;
use crate::key_resolver::KeyResolver;
use crate::key_state_resolver::KeyStateResolver;
use crate::leaf_coord::{
    CoordinatorConfig, CoordinatorStats, DEFAULT_BATCHING_WINDOW, LeafCoordinator,
};
use crate::leaf_marker::LeafMarker;
use crate::listed_backups::ListedBackups;
use crate::mark_rules::MarkRules;
use crate::monitor::{Monitor, MonitorStats, ProtocolTiming};
use crate::node_locking::GateLocker;
use crate::parallelism::Parallelism;
use crate::reader::BodyReader;
use crate::retry_timing::RetryTiming;
use crate::snapshot::{SnapshotTaker, Snapshots, ViewOrder};
use crate::structural::{Restructurer, TopologyMembership, TopologyPolicy, TopologyStats};
use crate::tlocker::{Locker, LockerStats};

/// Balances backend traffic and memory use for a default production database instance.
const DEFAULT_CACHE_SIZE: usize = 512 * 1024 * 1024;
/// The snapshots of stale views use at most the cache size divided by this, in
/// addition to the cache (ADR-133). So they stay small next to the cache.
const SNAPSHOT_CACHE_DIVISOR: usize = 8;
const DEFAULT_COLLECTION_RESERVATION_LIMIT: usize = 1024;
/// The in-place retries of the permanent-collection check of an open.
const CHECK_UNAVAILABLE_RETRIES: usize = 5;

#[derive(Clone)]
struct PersistentCacheSetup {
    config: PersistentCacheConfig,
    media: Option<PersistentCacheMedia>,
}

/// Coherent configuration for opening a transaction engine.
#[derive(Clone)]
pub struct EngineConfig {
    cache_size: usize,
    persistent_cache: Option<PersistentCacheSetup>,
    retry: RetryTiming,
    batching_window: Duration,
    node_size_policy: NodeSizePolicy,
    inline_policy: InlinePolicy,
    topology_policy: TopologyPolicy,
    protocol_timing: ProtocolTiming,
    parallelism: Parallelism,
    collection_reservation_limit: usize,
    gc_limits: GcLimits,
}

impl EngineConfig {
    /// Sets the decoded-object cache capacity.
    pub fn set_cache_size(&mut self, bytes: usize) {
        self.cache_size = bytes;
    }

    /// Enables the persistent encoded-body cache.
    pub fn set_persistent_cache(
        &mut self,
        config: PersistentCacheConfig,
        media: Option<PersistentCacheMedia>,
    ) {
        self.persistent_cache = Some(PersistentCacheSetup { config, media });
    }

    /// Sets the retry schedules.
    pub fn set_retry_timing(&mut self, timing: RetryTiming) {
        self.retry = timing;
    }

    /// Returns the retry schedules.
    pub fn retry_timing(&self) -> RetryTiming {
        self.retry
    }

    /// Sets the time that a coordinator round waits before its first leaf load
    /// (ADR-087).
    pub fn set_batching_window(&mut self, window: Duration) {
        self.batching_window = window;
    }

    /// Sets the shared node size policy.
    pub fn set_node_size_policy(&mut self, policy: NodeSizePolicy) {
        self.node_size_policy = policy;
    }

    /// Sets the direct-commit inline-value policy.
    pub fn set_inline_policy(&mut self, policy: InlinePolicy) {
        self.inline_policy = policy;
    }

    /// Sets the policy that decides when leaves split and merge.
    pub fn set_topology_policy(&mut self, policy: TopologyPolicy) {
        self.topology_policy = policy;
    }

    /// Sets transaction-liveness timing.
    pub fn set_protocol_timing(&mut self, timing: ProtocolTiming) {
        self.protocol_timing = timing;
    }

    /// Sets the parallelism limits.
    pub fn set_parallelism(&mut self, parallelism: Parallelism) {
        self.parallelism = parallelism;
    }

    /// Sets the maximum new collection bindings reserved by one transaction identity.
    pub fn set_collection_reservation_limit(&mut self, limit: usize) {
        self.collection_reservation_limit = limit;
    }

    /// Sets the GC limits.
    pub fn set_gc_limits(&mut self, limits: GcLimits) {
        self.gc_limits = limits;
    }
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            cache_size: DEFAULT_CACHE_SIZE,
            persistent_cache: None,
            retry: RetryTiming::default(),
            batching_window: DEFAULT_BATCHING_WINDOW,
            node_size_policy: NodeSizePolicy::default(),
            inline_policy: InlinePolicy::default(),
            topology_policy: TopologyPolicy::default(),
            protocol_timing: ProtocolTiming::default(),
            parallelism: Parallelism::default(),
            collection_reservation_limit: DEFAULT_COLLECTION_RESERVATION_LIMIT,
            gc_limits: GcLimits::default(),
        }
    }
}

/// A stale view: a staleness bound and the order of the stale read-only
/// transactions of the view. Clones share the order (ADR-102), and read at its
/// last point while it is within the bound (ADR-103, ADR-133).
#[derive(Clone)]
pub struct StaleView {
    max_staleness: Duration,
    order: ViewOrder,
}

/// An opaque transaction handle owned by [`Engine`]. It lives across all body
/// replays and identity renewals of one transaction.
pub struct EngineTransaction(Handle);

impl EngineTransaction {
    /// Returns the current transaction identity.
    pub fn id(&self) -> &TxId {
        self.0.id()
    }

    /// Returns collection-ID reservations owned by the current identity.
    pub fn collection_reservations(&self) -> CollectionReservations {
        self.0.collection_reservations()
    }
}

/// Runtime counters collected from one engine snapshot.
pub struct EngineStats {
    /// Backend object operations.
    pub backend: BackendStats,
    /// Decoded and persistent cache activity.
    pub cache: CacheStats,
    /// Transaction final-status cache activity.
    pub monitor: MonitorStats,
    /// Distributed-locker activity.
    pub locker: LockerStats,
    /// Shared leaf-coordinator activity.
    pub coordinator: CoordinatorStats,
    /// Direct-commit coverage.
    pub direct_commit: DirectCommitStats,
    /// Background split and merge activity.
    pub topology: TopologyStats,
    /// Garbage collection activity.
    pub gc: GcStats,
}

/// Live coordination state collected from one engine snapshot.
pub struct EngineDiagnostics {
    /// Local GC queues and scan scope.
    pub gc: GcDiagnostics,
    /// Per-object deduplication state inside the leaf coordinator.
    pub coordinator_dedup: Vec<DedupKeySnapshot>,
}

/// Builds the body readers of a stale view, which read leaves through
/// [`NodeReads::for_view`] (ADR-103).
struct ViewReaders {
    nodes: NodeStore,
    key_state: KeyStateResolver,
    catalog: CollectionCatalog,
    parallelism: NonZeroUsize,
    timeline: Timeline,
    wait: RetrySchedule,
}

impl ViewReaders {
    fn body_reader(&self, view: ViewRead) -> BodyReader {
        let router = TreeRouter::new(NodeReads::for_view(&self.nodes, view), self.parallelism);
        let resolver = KeyResolver::new(router, self.key_state.clone(), self.parallelism);
        BodyReader::new(
            resolver,
            self.catalog.clone(),
            self.timeline.clone(),
            self.wait,
        )
    }
}

/// Owns and mediates access to one database's transaction runtime.
pub struct Engine {
    backend: Arc<StatsBackend>,
    objects: CachedStore,
    monitor: Monitor,
    body: BodyReader,
    views: ViewReaders,
    algo: Algo,
    coord: LeafCoordinator,
    locker: Locker,
    restructurer: Restructurer,
    gc: Gc,
    backups: Backups,
    retry_wait: RetrySchedule,
    // Subsystems hold weak references so this sole strong owner breaks task
    // capture cycles when the engine is dropped.
    background: Arc<Background>,
}

impl Engine {
    /// Opens and starts the transaction runtime for an initialized database.
    pub async fn open(
        name: &str,
        database_id: DatabaseId,
        backend: Arc<StatsBackend>,
        config: EngineConfig,
    ) -> Result<Self, StorageError> {
        let dormant = DormantEngine::open(name, database_id, backend, config).await?;
        Ok(dormant.start())
    }

    /// Creates or verifies the permanent collection objects before metadata is published.
    pub async fn prepare_permanent_collection<B>(
        backend: &B,
        name: &str,
    ) -> Result<(), StorageError>
    where
        B: Backend + ?Sized,
    {
        let collection = CollectionAddress::root(name);
        CollectionStore::ensure_record_on(backend, &collection).await?;
        NodeStore::ensure_root_on(backend, &collection).await
    }

    /// Returns the reader of the next execution of the body of `tx`. A stale
    /// read-only transaction reads at a point of its stale view (ADR-103,
    /// ADR-133). Call it once for each execution.
    pub fn body_reader(&self, tx: &mut EngineTransaction) -> BodyReader {
        let reader = match tx.0.next_view_read() {
            Some(view) => self.views.body_reader(view),
            None => self.body.clone(),
        };
        reader.on_snapshot(tx.0.snapshot_reads())
    }

    /// Creates a stale view with the staleness bound `max_staleness`. While
    /// the view lives, the decoded cache keeps the earlier states that its
    /// floor can use (ADR-103).
    pub fn new_stale_view(&self, max_staleness: Duration) -> StaleView {
        StaleView {
            max_staleness,
            order: ViewOrder::new(self.objects.view_floors().new_floor(self.views.parallelism)),
        }
    }

    /// Starts a transaction from its collected logical accesses.
    pub fn begin_transaction(
        &self,
        accesses: AccessSet,
        catalog_accesses: CatalogAccesses,
    ) -> EngineTransaction {
        EngineTransaction(self.algo.begin(accesses, catalog_accesses))
    }

    /// Starts a stale read-only transaction of `view`. It accepts a cut point
    /// no older than the staleness bound of the view before this call
    /// (ADR-097), and not before the monotonic floor of the view (ADR-102).
    pub fn begin_stale_transaction(&self, view: &StaleView) -> EngineTransaction {
        EngineTransaction(self.algo.begin_stale(view.max_staleness, &view.order))
    }

    /// Replaces the logical accesses of an uncommitted transaction.
    pub fn reset_transaction(
        &self,
        tx: &mut EngineTransaction,
        accesses: AccessSet,
        catalog_accesses: CatalogAccesses,
    ) {
        self.algo
            .reset_with_collections(&mut tx.0, accesses, catalog_accesses);
    }

    /// Validates read-only accesses and reports whether the body must run again.
    pub async fn validate_reads(
        &self,
        tx: &mut EngineTransaction,
    ) -> Result<BodyDecision, TransError> {
        self.algo.validate_reads(&mut tx.0).await
    }

    /// Commits a transaction or reports that the body must run again.
    pub async fn commit(&self, tx: &mut EngineTransaction) -> Result<BodyDecision, TransError> {
        self.algo.commit(&mut tx.0).await
    }

    /// Finalizes a transaction, aborting its current identity when necessary.
    pub async fn end(&self, tx: &mut EngineTransaction) -> Result<(), TransError> {
        self.algo.end(&mut tx.0).await
    }

    /// Runs one full GC with at most `parallelism` checks at the same time.
    pub async fn collect_garbage(&self, parallelism: NonZeroUsize) -> Result<GcReport, TransError> {
        self.gc.collect(parallelism).await
    }

    /// Addresses the backup `name` at `source` for a restore. An outage is
    /// retried as in [`Self::backup`].
    pub fn backup_source(
        &self,
        source: Arc<dyn Backend>,
        name: &str,
    ) -> Result<BackupSource, TransError> {
        BackupSource::new(source, name, self.retry_wait)
    }

    /// Writes the backup `name` of the database to `dest`, where `name` must
    /// have no object (ADR-122, ADR-126). Dropping the future stops the
    /// backup, and a waited background task gives its identities a final
    /// status.
    pub async fn backup(
        &self,
        dest: Arc<dyn Backend>,
        name: &str,
    ) -> Result<BackupStats, TransError> {
        let dest = BackupObjects::new(dest, backup_name(name)?, self.retry_wait);
        self.backups.backup(dest).await
    }

    /// Gracefully drains background work and closes engine storage.
    pub async fn shutdown(&self) {
        self.background.shutdown().await;
        self.coord.close().await;
        self.objects.shutdown().await;
    }

    /// Returns and resets all runtime component counters.
    pub fn stats_and_reset(&self) -> EngineStats {
        EngineStats {
            backend: self.backend.stats_and_reset(),
            cache: self.objects.cache_stats_and_reset(),
            monitor: self.monitor.stats_and_reset(),
            locker: self.locker.stats_and_reset(),
            coordinator: self.coord.stats_and_reset(),
            direct_commit: self.algo.direct_commit_stats_and_reset(),
            topology: self.restructurer.stats_and_reset(),
            gc: self.gc.stats_and_reset(),
        }
    }

    /// Returns the engine's live coordination diagnostics.
    pub fn diagnostics(&self) -> EngineDiagnostics {
        EngineDiagnostics {
            gc: self.gc.diagnostics(),
            coordinator_dedup: self.coord.dedup_snapshot(),
        }
    }
}

/// Shared storage, time, monitoring, and task ownership for an engine graph.
///
/// Focused unit fixtures use this foundation and add only the collaborator that
/// they exercise. Production construction extends it into the complete graph.
#[derive(Clone)]
struct AssemblyFoundation {
    backend: Arc<StatsBackend>,
    objects: CachedStore,
    records: CollectionStore,
    nodes: NodeStore,
    structural_intents: StructuralIntentStore,
    yield_requests: YieldRequestStore,
    timeline: Timeline,
    tx_records: TxRecordStore,
    instant_bodies: InstantBodyStore,
    listed_backups: ListedBackups,
    background: Arc<Background>,
    monitor: Monitor,
    marks: MarkRules,
    gc_hints: GcHints,
}

impl AssemblyFoundation {
    fn new(
        backend: Arc<StatsBackend>,
        persistent: Option<PersistentCache>,
        timeline: Timeline,
        db_prefix: DbPrefix,
        config: &EngineConfig,
    ) -> Self {
        let dyn_backend: Arc<dyn Backend> = backend.clone();
        let objects =
            CachedStore::new(dyn_backend, config.cache_size, timeline.clone(), persistent);
        let records = CollectionStore::new(objects.clone(), config.parallelism.transaction_leaf);
        let nodes = NodeStore::new(objects.clone(), config.parallelism.transaction_leaf);
        let structural_intents = StructuralIntentStore::new(objects.clone());
        let yield_requests = YieldRequestStore::new(objects.clone());
        let tx_records = TxRecordStore::new(objects.clone(), db_prefix.clone());
        let instant_bodies = InstantBodyStore::new(objects.clone());
        let background = Arc::new(Background::new());
        let gc_hints = GcHints::new(config.gc_limits.max_pending_hints);
        let monitor = Monitor::with_config(
            tx_records.clone(),
            timeline.clone(),
            Arc::downgrade(&background),
            config.retry,
            config.protocol_timing,
            gc_hints.clone(),
        );
        let listed_backups = ListedBackups::new(
            db_prefix,
            BackupRegistryStore::new(objects.clone()),
            monitor.clone(),
            timeline.clone(),
            config.retry.contention,
        );
        let marks = MarkRules::new(
            monitor.clone(),
            instant_bodies.clone(),
            listed_backups.clone(),
        );
        Self {
            backend,
            objects,
            records,
            nodes,
            structural_intents,
            yield_requests,
            timeline,
            tx_records,
            instant_bodies,
            listed_backups,
            background,
            monitor,
            marks,
            gc_hints,
        }
    }
}

// Fixture: the stores of a dormant engine, for unit tests.
/// Direct runtime access for focused unit fixtures.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct AssemblyFixture {
    foundation: AssemblyFoundation,
    pub(crate) objects: CachedStore,
    pub(crate) records: CollectionStore,
    pub(crate) nodes: NodeStore,
    pub(crate) structural_intents: StructuralIntentStore,
    pub(crate) yield_requests: YieldRequestStore,
    pub(crate) timeline: Timeline,
    pub(crate) tx_records: TxRecordStore,
    pub(crate) background: Arc<Background>,
    pub(crate) monitor: Monitor,
    pub(crate) marks: MarkRules,
    pub(crate) listed_backups: ListedBackups,
    pub(crate) gc_hints: GcHints,
}

// Fixture: see `AssemblyFixture`.
#[cfg(test)]
impl AssemblyFixture {
    /// Creates a dormant test foundation over the supplied backend.
    pub(crate) fn new(
        backend: Arc<dyn Backend>,
        db_prefix: DbPrefix,
        config: &EngineConfig,
    ) -> Self {
        let foundation = AssemblyFoundation::new(
            Arc::new(StatsBackend::new(backend)),
            None,
            Timeline::new(),
            db_prefix,
            config,
        );
        Self {
            objects: foundation.objects.clone(),
            records: foundation.records.clone(),
            nodes: foundation.nodes.clone(),
            structural_intents: foundation.structural_intents.clone(),
            yield_requests: foundation.yield_requests.clone(),
            timeline: foundation.timeline.clone(),
            tx_records: foundation.tx_records.clone(),
            background: foundation.background.clone(),
            monitor: foundation.monitor.clone(),
            marks: foundation.marks.clone(),
            listed_backups: foundation.listed_backups.clone(),
            gc_hints: foundation.gc_hints.clone(),
            foundation,
        }
    }

    /// Creates a monitor that follows a focused fixture's task owner.
    pub(crate) fn monitor_for(
        &self,
        background: &Arc<Background>,
        retry: glassdb_concurr::RetrySchedule,
        protocol_timing: ProtocolTiming,
    ) -> Monitor {
        Monitor::with_config(
            self.tx_records.clone(),
            self.timeline.clone(),
            Arc::downgrade(background),
            RetryTiming::uniform(retry),
            protocol_timing,
            self.foundation.gc_hints.clone(),
        )
    }
}

/// A complete engine whose maintenance tasks have not started.
struct DormantEngine {
    engine: Engine,
}

impl DormantEngine {
    /// Opens storage and constructs the transaction runtime without starting work.
    async fn open(
        name: &str,
        database_id: DatabaseId,
        backend: Arc<StatsBackend>,
        config: EngineConfig,
    ) -> Result<Self, StorageError> {
        let db_prefix = DbPrefix::try_from(name)
            .map_err(|error| StorageError::with_source("validating database prefix", error))?;
        let (persistent, timeline) = match config.persistent_cache.clone() {
            Some(setup) => {
                let opened =
                    PersistentCache::open(setup.config, name, database_id, setup.media).await;
                // Persistent evidence must establish the next timeline before
                // any database object can be observed.
                let timeline = Timeline::starting_after(opened.last_sequence_point);
                (Some(opened.cache), timeline)
            }
            None => (None, Timeline::new()),
        };
        let foundation =
            AssemblyFoundation::new(backend, persistent, timeline, db_prefix.clone(), &config);
        verify_permanent_collection(&db_prefix, &foundation, config.retry.wait).await?;
        Ok(Self::from_foundation(foundation, db_prefix, config, true))
    }

    /// Starts maintenance work and returns the live engine.
    fn start(self) -> Engine {
        self.engine.gc.start(&self.engine.background);
        self.engine.restructurer.start();
        self.engine
    }

    fn from_foundation(
        foundation: AssemblyFoundation,
        db_prefix: DbPrefix,
        config: EngineConfig,
        managed_retirement: bool,
    ) -> Self {
        let EngineConfig {
            cache_size,
            retry,
            batching_window,
            node_size_policy,
            inline_policy,
            topology_policy,
            parallelism,
            gc_limits,
            collection_reservation_limit,
            ..
        } = config;
        let AssemblyFoundation {
            backend,
            objects,
            records,
            nodes,
            structural_intents,
            yield_requests,
            timeline,
            tx_records,
            instant_bodies,
            listed_backups,
            background,
            monitor,
            marks,
            gc_hints,
        } = foundation;
        let background_weak = Arc::downgrade(&background);
        let collection_state = CollectionStateResolver::new(
            records.clone(),
            tx_records.clone(),
            timeline.clone(),
            monitor.clone(),
            marks.clone(),
            retry.contention,
        );
        let collection_catalog = CollectionCatalog::new(collection_state.clone(), timeline.clone());
        let key_state = KeyStateResolver::new(monitor.clone());
        let router = TreeRouter::new(nodes.clone(), parallelism.transaction_leaf);
        // Structural changes and GC remove the same topology participants.
        let topology = TopologyMembership::new(
            records.clone(),
            monitor.clone(),
            timeline.clone(),
            retry.contention,
        );
        let (coord, restructurer) = Restructurer::with_coordinator(
            background_weak.clone(),
            topology.clone(),
            nodes.clone(),
            yield_requests.clone(),
            structural_intents.clone(),
            timeline.clone(),
            monitor.clone(),
            marks.clone(),
            key_state.clone(),
            CoordinatorConfig {
                retry,
                batching_window,
                node_size_policy,
            },
            db_prefix.clone(),
            inline_policy,
            topology_policy,
            gc_hints.clone(),
        );
        let views = ViewReaders {
            nodes: nodes.clone(),
            key_state: key_state.clone(),
            catalog: collection_catalog.clone(),
            parallelism: parallelism.transaction_leaf,
            timeline: timeline.clone(),
            wait: retry.wait,
        };
        let gates = GateLocker::new(
            nodes.clone(),
            coord.clone(),
            key_state.clone(),
            monitor.clone(),
        );
        let resolver = KeyResolver::new(router.clone(), key_state, parallelism.transaction_leaf);
        let body = BodyReader::new(
            resolver.clone(),
            collection_catalog.clone(),
            timeline.clone(),
            retry.wait,
        );
        let locker = Locker::new(
            coord.clone(),
            TreeRouter::new(nodes.clone(), parallelism.transaction_leaf),
            gates,
            collection_state,
            monitor.clone(),
            retry,
            parallelism.transaction_leaf,
        );
        let collection_lifecycle = CollectionLifecycle::new(
            records.clone(),
            nodes.clone(),
            yield_requests,
            monitor.clone(),
            marks.clone(),
            timeline.clone(),
            retry.contention,
            parallelism.transaction_leaf,
            Arc::new(restructurer.clone()),
        );
        let marker = LeafMarker::new(
            nodes.clone(),
            coord.clone(),
            marks.clone(),
            monitor.clone(),
            timeline.clone(),
            retry.contention,
        );
        let body_cleanup = InstantBodyCleanup::new(
            db_prefix.clone(),
            instant_bodies.clone(),
            tx_records.clone(),
            marks.clone(),
            timeline.clone(),
            parallelism.backup,
        );
        let instant_reader = InstantReader::new(
            records.clone(),
            nodes.clone(),
            instant_bodies,
            timeline.clone(),
        );
        let max_snapshot_bytes = cache_size / SNAPSHOT_CACHE_DIVISOR;
        let snapshots = Snapshots::new(
            SnapshotTaker {
                records: records.clone(),
                nodes: nodes.clone(),
                router: router.clone(),
                tx_records: tx_records.clone(),
                marker: marker.clone(),
                rules: marks.clone(),
                reader: instant_reader.clone(),
                cleanup: body_cleanup.clone(),
                monitor: monitor.clone(),
                timeline: timeline.clone(),
                background: background_weak.clone(),
                retry: retry.contention,
                parallelism: parallelism.backup,
                max_bytes: max_snapshot_bytes,
            },
            nodes.clone(),
            background_weak.clone(),
            monitor.protocol_timing().pending_timeout(),
            retry.contention,
            max_snapshot_bytes,
        );
        let backups = Backups::new(
            db_prefix,
            records.clone(),
            nodes.clone(),
            tx_records.clone(),
            listed_backups.clone(),
            body_cleanup.clone(),
            instant_reader,
            marks.clone(),
            marker.clone(),
            locker.clone(),
            monitor.clone(),
            timeline.clone(),
            retry.contention,
            parallelism.backup,
            background_weak.clone(),
        );
        let reclaimer = Reclaimer::new(
            tx_records.clone(),
            nodes.clone(),
            structural_intents,
            timeline.clone(),
            locker.clone(),
            topology,
            collection_lifecycle.clone(),
            monitor.clone(),
            listed_backups.clone(),
            marks.clone(),
        );
        let gc = Gc::new(
            tx_records.clone(),
            reclaimer,
            gc_hints.clone(),
            gc_limits,
            parallelism.gc,
            Some(backend.write_meter()),
            retry.wait,
            body_cleanup,
        );
        let collection_commit =
            CollectionCommit::new(collection_lifecycle.clone(), monitor.clone());
        let validator = ReadValidator::new(
            nodes,
            records,
            resolver.clone(),
            collection_catalog.clone(),
            node_size_policy,
            monitor.clone(),
            timeline.clone(),
        );
        let background_weak = managed_retirement.then_some(background_weak);
        let participants = BackupParticipants::new(
            marks.clone(),
            listed_backups,
            coord.clone(),
            monitor.clone(),
            timeline.clone(),
            background_weak.clone(),
            retry.contention,
            parallelism.transaction_leaf,
        );
        let sides = CommitSides::new(
            locker.clone(),
            collection_lifecycle,
            marker,
            marks,
            participants.clone(),
        );
        let locks = LockAcquisition::new(
            locker.clone(),
            restructurer.landed_splits(),
            monitor.clone(),
            timeline,
            retry.wait,
        );
        let identities = TxIdentities::new(
            monitor.clone(),
            locker.clone(),
            collection_commit.clone(),
            gc_hints.clone(),
            background_weak,
            collection_reservation_limit,
        );
        let direct_commit = DirectCommit::new(
            router,
            coord.clone(),
            inline_policy,
            restructurer.hint_sink(),
            gc_hints,
            participants,
        );
        let algo = Algo::new(
            validator,
            direct_commit,
            locks,
            identities,
            collection_commit,
            sides,
            snapshots,
            restructurer.hint_sink(),
            node_size_policy,
        );
        let engine = Engine {
            backend,
            objects,
            monitor,
            body,
            views,
            algo,
            coord,
            locker,
            restructurer,
            gc,
            backups,
            retry_wait: retry.wait,
            background,
        };
        Self { engine }
    }
}

// Fixture: the components of a dormant engine, for Algo tests.
/// Direct handles from a dormant complete engine for Algo tests.
#[cfg(test)]
pub(crate) struct EngineFixture {
    pub(crate) algo: Algo,
    pub(crate) locker: Locker,
    pub(crate) gc: Gc,
    _engine: DormantEngine,
}

// Fixture: see `EngineFixture`.
/// Extends a focused foundation into the complete dormant engine.
#[cfg(test)]
pub(crate) fn engine_fixture(
    fixture: &AssemblyFixture,
    db_prefix: DbPrefix,
    config: EngineConfig,
    managed_retirement: bool,
) -> EngineFixture {
    let dormant = DormantEngine::from_foundation(
        fixture.foundation.clone(),
        db_prefix,
        config,
        managed_retirement,
    );
    EngineFixture {
        algo: dormant.engine.algo.clone(),
        locker: dormant.engine.locker.clone(),
        gc: dormant.engine.gc.clone(),
        _engine: dormant,
    }
}

/// Checks that the permanent collection exists. The check only reads, so an
/// outage is retried in place with `retry`.
async fn verify_permanent_collection(
    db_prefix: &DbPrefix,
    foundation: &AssemblyFoundation,
    retry: RetrySchedule,
) -> Result<(), StorageError> {
    let mut backoff = retry.backoff();
    let mut retries = 0;
    loop {
        match check_permanent_collection(db_prefix, foundation).await {
            Err(StorageError::Unavailable(_)) if retries < CHECK_UNAVAILABLE_RETRIES => {
                retries += 1;
                rt::sleep(backoff.next_delay()).await;
            }
            result => return result,
        }
    }
}

/// Makes one attempt of [`verify_permanent_collection`].
async fn check_permanent_collection(
    db_prefix: &DbPrefix,
    foundation: &AssemblyFoundation,
) -> Result<(), StorageError> {
    let collection = CollectionAddress::from_db_prefix(db_prefix.clone(), CollectionId::root());
    // Barrier: fresh state (the persistent cache can hold a record from an
    // earlier open).
    let requirement = Requirement::after(foundation.timeline.currentness_barrier());
    match foundation
        .records
        .load_record(&collection, requirement)
        .await
    {
        Ok(_) => {}
        Err(StorageError::NotFound) => {
            return Err(StorageError::other(
                "initialized database is missing its permanent collection record",
            ));
        }
        Err(error) => return Err(error),
    }
    match foundation.nodes.load_root(&collection, requirement).await {
        Ok(_) => Ok(()),
        Err(StorageError::NotFound) => Err(StorageError::other(
            "initialized database is missing its permanent tree root",
        )),
        Err(error) => Err(error),
    }
}
