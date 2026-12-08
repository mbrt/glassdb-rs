//! Persistent-cache work queues, lifecycle, and worker policy.

use std::io;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb_concurr::rt;
use glassdb_data::DatabaseId;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::cache_stats::CacheMetrics;
use crate::timeline::SequencePoint;

use super::admission::{Admission, OptionalReservation, PayloadReservation, PromotionReservation};
use super::change::{PathChangeOwner, PathChanges, PendingChange, PendingChangeLimit};
use super::disk::{Disk, WriterState, open_disk};
use super::format::CacheGeometry;
use super::media::CacheMedia;
use super::{EncodedBody, OpenedPersistentCache, PersistentCache, PersistentCacheConfig};

const WORK_QUEUE_ITEMS: usize = 4096;
const SYNC_INTERVAL: Duration = Duration::from_secs(5);
// One token per seven admission bytes bounds promotions to one eighth of
// combined append traffic; the segment cap also limits short bursts.
const PROMOTION_EARN_DIVISOR: u64 = 7;
const PROMOTION_CAP_DIVISOR: u64 = 8;

impl PersistentCache {
    pub(super) fn attach_worker(
        opened: OpenedPersistentCache,
        worker: rt::JoinHandle<()>,
    ) -> OpenedPersistentCache {
        if let Some(inner) = &opened.cache.inner {
            inner.attach_worker(worker);
        }
        opened
    }

    pub(super) fn spawn_worker(
        config: PersistentCacheConfig,
        database_name: String,
        database_id: DatabaseId,
        geometry: CacheGeometry,
        metrics: Arc<CacheMetrics>,
        media: Arc<dyn CacheMedia>,
        completion: oneshot::Sender<OpenedPersistentCache>,
    ) -> rt::JoinHandle<()> {
        rt::spawn(async move {
            Self::run_opening_worker(
                config,
                database_name,
                database_id,
                geometry,
                metrics,
                media,
                completion,
            )
            .await;
        })
    }

    async fn run_opening_worker(
        config: PersistentCacheConfig,
        database_name: String,
        database_id: DatabaseId,
        geometry: CacheGeometry,
        metrics: Arc<CacheMetrics>,
        media: Arc<dyn CacheMedia>,
        completion: oneshot::Sender<OpenedPersistentCache>,
    ) {
        let shutdown_timeout = config.shutdown_timeout;
        let (disk, writer, last_sequence_point) = match open_disk(
            config,
            &database_name,
            database_id,
            geometry,
            metrics.clone(),
            media,
        )
        .await
        {
            Ok(opened) => opened,
            Err(error) => {
                metrics.l2_error();
                tracing::warn!(error = %error, "persistent cache disabled during initialization");
                let _ = completion.send(Self::disabled_open(metrics));
                return;
            }
        };
        let (inner, worker) = CacheInner::prepare(disk, writer, metrics.clone(), shutdown_timeout);
        let opened = OpenedPersistentCache {
            cache: Self {
                inner: Some(Arc::new(inner)),
                metrics,
            },
            last_sequence_point,
        };
        // A timed-out opener drops the receiver, so the worker must release the
        // file lock instead of becoming an unreachable detached cache.
        if completion.send(opened).is_ok() {
            worker.run().await;
        }
    }
}

pub(super) struct CacheInner {
    pub(super) shared: Arc<Shared>,
    sender: mpsc::Sender<Work>,
    // Orders producers against shutdown so no work enters after shutdown starts.
    enqueue_gate: Mutex<()>,
    shutdown_started: AtomicBool,
    pub(super) completion: Arc<Completion>,
    worker_joined: Completion,
    worker: Mutex<Option<rt::JoinHandle<()>>>,
    pub(super) shutdown_timeout: Duration,
}

impl CacheInner {
    pub(super) fn abort_worker(&self) {
        if let Some(worker) = self.worker.lock().unwrap().as_ref() {
            worker.abort();
        }
    }

    pub(super) async fn shutdown(&self) {
        if self
            .shutdown_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.shared
                .shutdown_requested
                .store(true, Ordering::Release);
            // A full queue already wakes the worker; the sentinel is only
            // needed to wake an idle receiver.
            self.wake_for_shutdown();
        }
        self.completion.wait().await;
        self.join_worker().await;
    }

    /// Queues the required work of a path change. When the queue is full,
    /// marks the bucket of the path dirty before the change ends.
    pub(super) fn enqueue_required(&self, work: Work) {
        let _gate = self.enqueue_gate.lock().unwrap();
        if self.shared.shutdown_requested.load(Ordering::Acquire) {
            return;
        }
        match self.sender.try_send(work) {
            Ok(()) => {}
            Err(TrySendError::Full(work)) => {
                if let Some(path) = work.changed_path() {
                    self.shared.disk.mark_path_dirty(path);
                }
                self.shared
                    .report_error("persistent-cache required-work queue is full");
                drop(work);
            }
            // No worker reads the file again, so the work has no effect.
            Err(TrySendError::Closed(_)) => {
                self.shared.report_error("persistent-cache worker stopped");
            }
        }
    }

    /// Queues work that holds no reservation. Returns whether it was queued;
    /// a full queue drops it.
    pub(super) fn enqueue_unreserved(&self, work: Work) -> bool {
        let _gate = self.enqueue_gate.lock().unwrap();
        if self.shared.shutdown_requested.load(Ordering::Acquire) {
            return false;
        }
        self.sender.try_send(work).is_ok()
    }

    pub(super) fn enqueue_optional(
        &self,
        build_work: impl FnOnce(OptionalReservation) -> Work,
    ) -> bool {
        let _gate = self.enqueue_gate.lock().unwrap();
        if self.shared.shutdown_requested.load(Ordering::Acquire) {
            return false;
        }
        let Some(optional) = self.shared.admission.reserve_optional() else {
            return false;
        };
        match self.sender.try_send(build_work(optional)) {
            Ok(()) => true,
            Err(TrySendError::Full(_) | TrySendError::Closed(_)) => false,
        }
    }

    fn prepare(
        disk: Arc<Disk>,
        writer: WriterState,
        metrics: Arc<CacheMetrics>,
        shutdown_timeout: Duration,
    ) -> (Self, CacheWorker) {
        let (sender, receiver) = mpsc::channel(WORK_QUEUE_ITEMS);
        let completion = Arc::new(Completion::new());
        let shared = Arc::new(Shared {
            disk,
            stalled: AtomicBool::new(false),
            failing: AtomicBool::new(false),
            metrics,
            admission: Arc::new(Admission::new(writer.filter.clone())),
            change_limit: PendingChangeLimit::new(),
            shutdown_requested: AtomicBool::new(false),
        });
        (
            Self {
                shared: shared.clone(),
                sender,
                enqueue_gate: Mutex::new(()),
                shutdown_started: AtomicBool::new(false),
                completion: completion.clone(),
                worker_joined: Completion::new(),
                worker: Mutex::new(None),
                shutdown_timeout,
            },
            CacheWorker {
                shared,
                writer,
                receiver,
                completion,
            },
        )
    }

    fn attach_worker(&self, worker: rt::JoinHandle<()>) {
        *self.worker.lock().unwrap() = Some(worker);
    }

    async fn join_worker(&self) {
        let worker = self.worker.lock().unwrap().take();
        if let Some(worker) = worker {
            let _ = worker.await;
            self.worker_joined.finish();
        } else {
            self.worker_joined.wait().await;
        }
    }

    fn wake_for_shutdown(&self) {
        let _gate = self.enqueue_gate.lock().unwrap();
        let _ = self.sender.try_send(Work::Shutdown);
    }
}

impl Drop for CacheInner {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.get_mut().unwrap().take() {
            worker.abort();
        }
    }
}

struct CacheWorker {
    shared: Arc<Shared>,
    writer: WriterState,
    receiver: mpsc::Receiver<Work>,
    completion: Arc<Completion>,
}

impl CacheWorker {
    async fn run(self) {
        let _completion = CompletionGuard(self.completion);
        run_worker(self.shared, self.writer, self.receiver).await;
    }
}

pub(super) struct Shared {
    pub(super) disk: Arc<Disk>,
    /// Whether a lookup timed out while the worker runs one media call. New
    /// lookups then miss at once, instead of each waiting for the timeout.
    pub(super) stalled: AtomicBool,
    /// Whether an error came after the last successful sync. Only the first
    /// error of a series is a warning, so a failing disk does not flood the
    /// log.
    failing: AtomicBool,
    metrics: Arc<CacheMetrics>,
    pub(super) admission: Arc<Admission>,
    pub(super) change_limit: PendingChangeLimit,
    shutdown_requested: AtomicBool,
}

impl Shared {
    pub(super) fn is_open(&self) -> bool {
        !self.shutdown_requested.load(Ordering::Acquire)
    }

    pub(super) fn report_error(&self, message: &'static str) {
        self.metrics.l2_error();
        if !self.failing.swap(true, Ordering::AcqRel) {
            tracing::warn!("{message}");
        } else {
            tracing::debug!("{message}");
        }
    }

    fn report_io_error(&self, message: &'static str, error: &io::Error) {
        self.metrics.l2_error();
        if !self.failing.swap(true, Ordering::AcqRel) {
            tracing::warn!(%error, "{message}");
        } else {
            tracing::debug!(%error, "{message}");
        }
    }

    fn report_synced(&self) {
        if self.failing.swap(false, Ordering::AcqRel) {
            tracing::info!("persistent cache synced again after errors");
        }
    }

    /// Marks the bucket of `path` dirty after a failed write: the bucket
    /// can hold a pointer that the write had to replace or clear.
    fn mark_dirty_after_write_error(&self, path: &str, result: io::Result<()>) {
        if let Err(error) = result {
            self.disk.mark_path_dirty(path);
            self.report_io_error(
                "persistent-cache write failed; its index bucket is dirty",
                &error,
            );
        }
    }
}

pub(super) struct Completion {
    done: AtomicBool,
    notify: Notify,
}

impl Completion {
    pub(super) async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn finish(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }
}

struct CompletionGuard(Arc<Completion>);

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        self.0.finish();
    }
}

pub(super) enum Work {
    Lookup {
        path: Arc<str>,
        completion: oneshot::Sender<Option<EncodedBody>>,
        optional: OptionalReservation,
    },
    Replace {
        path: Arc<str>,
        encoded: EncodedBody,
        // Drop ends the path change only after publication finishes.
        change: PendingChange,
        payload: PayloadReservation,
    },
    Invalidate {
        path: Arc<str>,
        // Drop ends the path change only after invalidation finishes.
        change: PendingChange,
    },
    Promote {
        owner: Arc<dyn PathChangeOwner>,
        latest: u64,
        optional: OptionalReservation,
        promotion: PromotionReservation,
    },
    Advance {
        path: Arc<str>,
        owner: Arc<dyn PathChangeOwner>,
        latest: u64,
        revision: Vec<u8>,
        current_after: SequencePoint,
        optional: OptionalReservation,
    },
    /// A record that [`super::PersistentCache::store`] queued (ADR-116).
    Store {
        path: Arc<str>,
        owner: Arc<dyn PathChangeOwner>,
        latest: u64,
        encoded: EncodedBody,
        optional: OptionalReservation,
        payload: PayloadReservation,
    },
    /// The advances of a clean shutdown, as one item so that they do not
    /// compete for optional reservations.
    AdvanceBatch(Vec<WatermarkAdvance>),
    Shutdown,
}

impl Work {
    /// The path of the required work of a path change.
    fn changed_path(&self) -> Option<&str> {
        match self {
            Self::Replace { path, .. } | Self::Invalidate { path, .. } => Some(path),
            _ => None,
        }
    }
}

/// One newer watermark for the persistent copy of one state.
pub(crate) struct WatermarkAdvance {
    pub(crate) path: Arc<str>,
    pub(crate) owner: Arc<dyn PathChangeOwner>,
    pub(crate) latest: u64,
    pub(crate) revision: Vec<u8>,
    pub(crate) current_after: SequencePoint,
}

async fn lookup(shared: &Shared, path: &str) -> Option<EncodedBody> {
    match shared.disk.lookup(path).await {
        Ok(Some(record)) => {
            shared.metrics.l2_hit();
            Some(record.encoded)
        }
        Ok(None) => {
            shared.metrics.l2_miss();
            None
        }
        Err(error) => {
            shared.report_io_error("persistent-cache lookup failed", &error);
            None
        }
    }
}

async fn run_worker(
    shared: Arc<Shared>,
    mut writer: WriterState,
    mut receiver: mpsc::Receiver<Work>,
) {
    let mut last_sync = rt::Instant::now();
    loop {
        let work = if shared.shutdown_requested.load(Ordering::Acquire) {
            match receiver.try_recv() {
                Ok(work) => work,
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => Work::Shutdown,
            }
        } else {
            tokio::select! {
                biased;
                work = receiver.recv() => {
                    let Some(work) = work else {
                        break;
                    };
                    work
                }
                _ = rt::sleep(SYNC_INTERVAL) => {
                    sync_writer_if_needed(&shared, &mut writer, &mut last_sync, true).await;
                    shared.stalled.store(false, Ordering::Release);
                    continue;
                }
            }
        };
        writer.begin_work();
        if handle_work(&shared, &mut writer, work).await.is_break() {
            break;
        }
        sync_writer_if_needed(&shared, &mut writer, &mut last_sync, false).await;
        shared.stalled.store(false, Ordering::Release);
    }
}

async fn handle_work(shared: &Shared, writer: &mut WriterState, work: Work) -> ControlFlow<()> {
    match work {
        Work::Lookup {
            path,
            completion,
            optional,
        } => handle_lookup(shared, path, completion, optional).await,
        Work::Replace {
            path,
            encoded,
            change,
            payload,
        } => handle_replace(shared, writer, path, encoded, change, payload).await,
        Work::Invalidate { path, change } => handle_invalidate(shared, writer, path, change).await,
        Work::Promote {
            owner,
            latest,
            optional,
            promotion,
        } => handle_promote(shared, writer, owner, latest, optional, promotion).await,
        Work::Advance {
            path,
            owner,
            latest,
            revision,
            current_after,
            optional,
        } => {
            // Queue pressure excludes work once its handler starts running.
            drop(optional);
            let result = advance(
                shared,
                writer,
                &path,
                owner.path_changes(),
                latest,
                &revision,
                current_after,
            )
            .await;
            shared.mark_dirty_after_write_error(&path, result);
            ControlFlow::Continue(())
        }
        Work::Store {
            path,
            owner,
            latest,
            encoded,
            optional,
            payload,
        } => {
            // Queue pressure excludes work once its handler starts running.
            drop(optional);
            drop(payload);
            let result =
                store_if_unchanged(writer, &path, owner.path_changes(), latest, &encoded).await;
            shared.mark_dirty_after_write_error(&path, result);
            ControlFlow::Continue(())
        }
        Work::AdvanceBatch(advances) => {
            for item in advances {
                let result = advance(
                    shared,
                    writer,
                    &item.path,
                    item.owner.path_changes(),
                    item.latest,
                    &item.revision,
                    item.current_after,
                )
                .await;
                shared.mark_dirty_after_write_error(&item.path, result);
            }
            ControlFlow::Continue(())
        }
        Work::Shutdown => handle_shutdown(shared, writer).await,
    }
}

async fn handle_lookup(
    shared: &Shared,
    path: Arc<str>,
    completion: oneshot::Sender<Option<EncodedBody>>,
    optional: OptionalReservation,
) -> ControlFlow<()> {
    // Queue pressure excludes work once its handler starts running.
    drop(optional);
    let result = lookup(shared, &path).await;
    // The caller can look up again as soon as it has the result.
    shared.stalled.store(false, Ordering::Release);
    let _ = completion.send(result);
    ControlFlow::Continue(())
}

async fn handle_replace(
    shared: &Shared,
    writer: &mut WriterState,
    path: Arc<str>,
    encoded: EncodedBody,
    change: PendingChange,
    payload: PayloadReservation,
) -> ControlFlow<()> {
    // Payload pressure bounds queued bytes, not the worker's active append.
    drop(payload);
    let result = if change.is_latest() {
        let result = writer.append(&path, &encoded).await;
        if let Ok(slot) = result {
            let earned = slot.record_bytes / PROMOTION_EARN_DIVISOR;
            let cap = writer.disk.format.maximum_record_bytes() / PROMOTION_CAP_DIVISOR;
            writer.promotion_tokens = writer.promotion_tokens.saturating_add(earned).min(cap);
        }
        result.map(|_| ())
    } else {
        Ok(())
    };
    // The mark must come before the change ends.
    shared.mark_dirty_after_write_error(&path, result);
    drop(change);
    ControlFlow::Continue(())
}

async fn handle_invalidate(
    shared: &Shared,
    writer: &mut WriterState,
    path: Arc<str>,
    change: PendingChange,
) -> ControlFlow<()> {
    let result = writer.invalidate(&path).await;
    // The mark must come before the change ends.
    shared.mark_dirty_after_write_error(&path, result);
    drop(change);
    ControlFlow::Continue(())
}

async fn handle_promote(
    shared: &Shared,
    writer: &mut WriterState,
    owner: Arc<dyn PathChangeOwner>,
    latest: u64,
    optional: OptionalReservation,
    promotion: PromotionReservation,
) -> ControlFlow<()> {
    // Queue pressure excludes work once its handler starts running.
    drop(optional);
    let result = promote(
        shared,
        writer,
        promotion.path(),
        owner.path_changes(),
        latest,
    )
    .await;
    shared.mark_dirty_after_write_error(promotion.path(), result);
    drop(promotion);
    ControlFlow::Continue(())
}

async fn handle_shutdown(shared: &Shared, writer: &mut WriterState) -> ControlFlow<()> {
    clean_shutdown(shared, writer).await;
    ControlFlow::Break(())
}

async fn sync_writer_if_needed(
    shared: &Shared,
    writer: &mut WriterState,
    last_sync: &mut rt::Instant,
    force: bool,
) {
    let force = force || last_sync.elapsed() >= SYNC_INTERVAL;
    let result = if force {
        writer.sync().await
    } else {
        writer.sync_if_needed().await
    };
    match result {
        Ok(true) => {
            *last_sync = rt::Instant::now();
            shared.report_synced();
        }
        Ok(false) => {}
        Err(error) => {
            // Any write since the last sync can read back as its old bytes,
            // in any bucket, so the whole index is untrusted.
            shared.disk.dirty_buckets.mark_all_dirty();
            shared.report_io_error(
                "persistent-cache sync failed; every index bucket is dirty",
                &error,
            );
        }
    }
}

async fn clean_shutdown(shared: &Shared, writer: &mut WriterState) {
    if let Err(error) = writer.clean_shutdown().await {
        shared.report_io_error("persistent cache clean shutdown failed", &error);
    }
}

async fn promote(
    shared: &Shared,
    writer: &mut WriterState,
    path: &str,
    path_changes: &PathChanges,
    latest: u64,
) -> io::Result<()> {
    if path_changes.snapshot() != (latest, false) {
        return Ok(());
    }
    let Some(slot) = shared.disk.current_slot(path).await? else {
        return Ok(());
    };
    let mut generations = shared
        .disk
        .segment_generations
        .iter()
        .map(|generation| generation.load(Ordering::Acquire))
        .filter(|generation| *generation != 0)
        .collect::<Vec<_>>();
    generations.sort_unstable();
    if generations.len() < 2
        || generations
            .iter()
            .position(|generation| *generation == slot.generation)
            .is_none_or(|rank| rank >= generations.len() / 2)
    {
        return Ok(());
    }
    if writer.promotion_tokens < slot.record_bytes {
        return Ok(());
    }
    let Some(record) = shared.disk.read_record(path, slot).await? else {
        return Ok(());
    };
    if path_changes.snapshot() != (latest, false)
        || shared.disk.current_slot(path).await? != Some(slot)
    {
        return Ok(());
    }
    let promoted = writer.append(path, &record.encoded).await?;
    writer.promotion_tokens -= promoted.record_bytes;
    Ok(())
}

/// Writes a newer watermark into the slot of the current record of `path`,
/// when that record holds `revision` and no path change started since the
/// work was queued.
async fn advance(
    shared: &Shared,
    writer: &mut WriterState,
    path: &str,
    path_changes: &PathChanges,
    latest: u64,
    revision: &[u8],
    current_after: SequencePoint,
) -> io::Result<()> {
    if path_changes.snapshot() != (latest, false) {
        return Ok(());
    }
    let Some(location) = shared.disk.locate(path, revision).await? else {
        return Ok(());
    };
    if path_changes.snapshot() != (latest, false) {
        return Ok(());
    }
    writer.advance(path, location, current_after).await
}

/// Writes `encoded` as the record of `path`, when no change of the path
/// started since the work was queued.
async fn store_if_unchanged(
    writer: &mut WriterState,
    path: &str,
    path_changes: &PathChanges,
    latest: u64,
    encoded: &EncodedBody,
) -> io::Result<()> {
    if path_changes.snapshot() != (latest, false) {
        return Ok(());
    }
    writer.append(path, encoded).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::super::PersistedEvidence;
    use super::super::format::COMPACT_GEOMETRY;
    use super::super::sim_media::{MediaFaultProfile, SimMedia};
    use super::*;
    use crate::timeline::PartStarts;

    const TEST_CAPACITY: u64 = 2 * 1024 * 1024;
    // Tests that reopen the directory must not depend on disk speed: a timed-out
    // shutdown drops the clean-shutdown record and keeps the lock until the
    // blocked I/O returns.
    const TEST_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);

    struct Fixture {
        _directory: TempDir,
        media: SimMedia,
        inner: CacheInner,
        worker: Option<CacheWorker>,
    }

    async fn fixture() -> Fixture {
        let directory = TempDir::new().unwrap();
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 1);
        let metrics = Arc::new(CacheMetrics::new());
        let config = PersistentCacheConfig {
            directory: directory.path().to_path_buf(),
            capacity_bytes: TEST_CAPACITY,
            open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
            shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
        };
        let (disk, writer, _) = open_disk(
            config,
            "db",
            DatabaseId::from_bytes([1; 16]),
            COMPACT_GEOMETRY,
            metrics.clone(),
            Arc::new(media.clone()),
        )
        .await
        .unwrap();
        let (inner, worker) = CacheInner::prepare(disk, writer, metrics, TEST_SHUTDOWN_TIMEOUT);
        Fixture {
            _directory: directory,
            media,
            inner,
            worker: Some(worker),
        }
    }

    fn point(value: u64) -> SequencePoint {
        SequencePoint::from_raw(value)
    }

    fn assert_no_reservations(shared: &Shared) {
        assert_eq!(shared.admission.reservation_counts(), (0, 0, 0));
        assert_eq!(shared.change_limit.pending_count(), 0);
    }

    async fn fail_work(fixture: &mut Fixture, work: Work) -> ControlFlow<()> {
        fixture.media.make_permanently_unavailable();
        let shared = fixture.inner.shared.clone();
        let CacheWorker { mut writer, .. } = fixture.worker.take().unwrap();
        let flow = handle_work(&shared, &mut writer, work).await;
        assert_no_reservations(&shared);
        flow
    }

    async fn cancel_work(
        fixture: &mut Fixture,
        work: Work,
        in_flight_admission: (u64, usize, usize),
        pending_changes: usize,
    ) {
        let mut pause = fixture.media.pause_next_operation();
        let shared = fixture.inner.shared.clone();
        let task_shared = shared.clone();
        let CacheWorker { mut writer, .. } = fixture.worker.take().unwrap();
        let task = tokio::spawn(async move { handle_work(&task_shared, &mut writer, work).await });
        pause.wait_until_entered().await;
        assert_eq!(shared.admission.reservation_counts(), in_flight_admission);
        assert_eq!(shared.change_limit.pending_count(), pending_changes);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        pause.resume();
        assert_no_reservations(&shared);
    }

    #[tokio::test]
    async fn rejected_enqueues_release_all_work_reservations() {
        let mut fixture = fixture().await;
        drop(fixture.worker.take());
        let shared = fixture.inner.shared.clone();

        let path = Arc::<str>::from("db/promote");
        let promotion = shared.admission.reserve_promotion(&path).unwrap();
        let owner = Arc::new(PathChanges::default());
        let (latest, pending) = owner.snapshot();
        assert!(!pending);
        assert!(
            !fixture
                .inner
                .enqueue_optional(move |optional| Work::Promote {
                    owner,
                    latest,
                    optional,
                    promotion,
                })
        );
        assert_no_reservations(&shared);

        let owner = Arc::new(PathChanges::default());
        let change = shared.change_limit.begin(owner.clone()).unwrap();
        let payload = shared.admission.reserve_payload(123).unwrap();
        fixture.inner.enqueue_required(Work::Replace {
            path: Arc::from("db/replace"),
            encoded: EncodedBody {
                revision: b"r1".to_vec(),
                body: b"body".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(1),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            change,
            payload,
        });
        assert_no_reservations(&shared);
        assert!(!owner.is_pending());
    }

    #[tokio::test]
    async fn handler_errors_release_all_work_reservations() {
        let mut lookup = fixture().await;
        let shared = lookup.inner.shared.clone();
        let optional = shared.admission.reserve_optional().unwrap();
        let (completion, result) = oneshot::channel();
        assert_eq!(
            fail_work(
                &mut lookup,
                Work::Lookup {
                    path: Arc::from("db/lookup"),
                    completion,
                    optional,
                },
            )
            .await,
            ControlFlow::Continue(())
        );
        assert!(result.await.unwrap().is_none());

        let mut replace = fixture().await;
        let shared = replace.inner.shared.clone();
        let owner = Arc::new(PathChanges::default());
        let change = shared.change_limit.begin(owner.clone()).unwrap();
        let payload = shared.admission.reserve_payload(123).unwrap();
        assert_eq!(
            fail_work(
                &mut replace,
                Work::Replace {
                    path: Arc::from("db/replace"),
                    encoded: EncodedBody {
                        revision: b"r1".to_vec(),
                        body: b"body".to_vec(),
                        evidence: PersistedEvidence {
                            current_after: point(1),
                            start: None,
                            parts: PartStarts::default()
                        }
                    },
                    change,
                    payload,
                },
            )
            .await,
            ControlFlow::Continue(())
        );
        assert!(!owner.is_pending());

        let mut invalidate = fixture().await;
        let shared = invalidate.inner.shared.clone();
        let owner = Arc::new(PathChanges::default());
        let change = shared.change_limit.begin(owner.clone()).unwrap();
        assert_eq!(
            fail_work(
                &mut invalidate,
                Work::Invalidate {
                    path: Arc::from("db/invalidate"),
                    change,
                },
            )
            .await,
            ControlFlow::Continue(())
        );
        assert!(!owner.is_pending());

        let mut promote = fixture().await;
        let shared = promote.inner.shared.clone();
        let path = Arc::<str>::from("db/promote");
        let optional = shared.admission.reserve_optional().unwrap();
        let promotion = shared.admission.reserve_promotion(&path).unwrap();
        let owner = Arc::new(PathChanges::default());
        let (latest, pending) = owner.snapshot();
        assert!(!pending);
        assert_eq!(
            fail_work(
                &mut promote,
                Work::Promote {
                    owner,
                    latest,
                    optional,
                    promotion,
                },
            )
            .await,
            ControlFlow::Continue(())
        );

        let mut shutdown = fixture().await;
        assert_eq!(
            fail_work(&mut shutdown, Work::Shutdown).await,
            ControlFlow::Break(())
        );
    }

    #[tokio::test]
    async fn cancelling_each_handler_releases_all_work_reservations() {
        let mut lookup = fixture().await;
        let shared = lookup.inner.shared.clone();
        let optional = shared.admission.reserve_optional().unwrap();
        let (completion, result) = oneshot::channel();
        cancel_work(
            &mut lookup,
            Work::Lookup {
                path: Arc::from("db/lookup"),
                completion,
                optional,
            },
            (0, 0, 0),
            0,
        )
        .await;
        assert!(result.await.is_err());

        let mut replace = fixture().await;
        let shared = replace.inner.shared.clone();
        let owner = Arc::new(PathChanges::default());
        let change = shared.change_limit.begin(owner.clone()).unwrap();
        let payload = shared.admission.reserve_payload(123).unwrap();
        cancel_work(
            &mut replace,
            Work::Replace {
                path: Arc::from("db/replace"),
                encoded: EncodedBody {
                    revision: b"r1".to_vec(),
                    body: b"body".to_vec(),
                    evidence: PersistedEvidence {
                        current_after: point(1),
                        start: None,
                        parts: PartStarts::default(),
                    },
                },
                change,
                payload,
            },
            (0, 0, 0),
            1,
        )
        .await;
        assert!(!owner.is_pending());

        let mut invalidate = fixture().await;
        let shared = invalidate.inner.shared.clone();
        let owner = Arc::new(PathChanges::default());
        let change = shared.change_limit.begin(owner.clone()).unwrap();
        cancel_work(
            &mut invalidate,
            Work::Invalidate {
                path: Arc::from("db/invalidate"),
                change,
            },
            (0, 0, 0),
            1,
        )
        .await;
        assert!(!owner.is_pending());

        let mut promote = fixture().await;
        let shared = promote.inner.shared.clone();
        let path = Arc::<str>::from("db/promote");
        let optional = shared.admission.reserve_optional().unwrap();
        let promotion = shared.admission.reserve_promotion(&path).unwrap();
        let owner = Arc::new(PathChanges::default());
        let (latest, pending) = owner.snapshot();
        assert!(!pending);
        cancel_work(
            &mut promote,
            Work::Promote {
                owner,
                latest,
                optional,
                promotion,
            },
            (0, 0, 1),
            0,
        )
        .await;

        let mut shutdown = fixture().await;
        cancel_work(&mut shutdown, Work::Shutdown, (0, 0, 0), 0).await;
    }

    #[tokio::test]
    async fn cancelling_worker_drops_in_flight_and_queued_reservations() {
        let mut fixture = fixture().await;
        let shared = fixture.inner.shared.clone();
        let mut pause = fixture.media.pause_next_operation();

        let active_owner = Arc::new(PathChanges::default());
        let active_change = shared.change_limit.begin(active_owner.clone()).unwrap();
        let active_payload = shared.admission.reserve_payload(111).unwrap();
        fixture.inner.enqueue_required(Work::Replace {
            path: Arc::from("db/active"),
            encoded: EncodedBody {
                revision: b"r1".to_vec(),
                body: b"body".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(1),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            change: active_change,
            payload: active_payload,
        });
        let worker = fixture.worker.take().unwrap();
        let task = tokio::spawn(worker.run());
        pause.wait_until_entered().await;

        let (lookup_completion, lookup_result) = oneshot::channel();
        assert!(
            fixture
                .inner
                .enqueue_optional(move |optional| Work::Lookup {
                    path: Arc::from("db/lookup"),
                    completion: lookup_completion,
                    optional,
                })
        );

        let replace_owner = Arc::new(PathChanges::default());
        let replace_change = shared.change_limit.begin(replace_owner.clone()).unwrap();
        let replace_payload = shared.admission.reserve_payload(123).unwrap();
        fixture.inner.enqueue_required(Work::Replace {
            path: Arc::from("db/replace"),
            encoded: EncodedBody {
                revision: b"r2".to_vec(),
                body: b"queued".to_vec(),
                evidence: PersistedEvidence {
                    current_after: point(2),
                    start: None,
                    parts: PartStarts::default(),
                },
            },
            change: replace_change,
            payload: replace_payload,
        });

        let invalidate_owner = Arc::new(PathChanges::default());
        let invalidate_change = shared.change_limit.begin(invalidate_owner.clone()).unwrap();
        fixture.inner.enqueue_required(Work::Invalidate {
            path: Arc::from("db/invalidate"),
            change: invalidate_change,
        });

        let promotion_path = Arc::<str>::from("db/promote");
        let promotion = shared.admission.reserve_promotion(&promotion_path).unwrap();
        let promotion_owner = Arc::new(PathChanges::default());
        let (latest, pending) = promotion_owner.snapshot();
        assert!(!pending);
        assert!(
            fixture
                .inner
                .enqueue_optional(move |optional| Work::Promote {
                    owner: promotion_owner,
                    latest,
                    optional,
                    promotion,
                })
        );

        assert_eq!(shared.admission.reservation_counts(), (123, 2, 1));
        assert_eq!(shared.change_limit.pending_count(), 3);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        pause.resume();

        assert_no_reservations(&shared);
        assert!(!active_owner.is_pending());
        assert!(!replace_owner.is_pending());
        assert!(!invalidate_owner.is_pending());
        assert!(lookup_result.await.is_err());
    }
}
