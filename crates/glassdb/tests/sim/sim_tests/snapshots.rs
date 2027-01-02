//! The snapshots of stale views (ADR-133), in scenarios with a fixed order.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::backend::memory::MemoryBackend;
use glassdb::backend::{BackendError, ListLimit};
use glassdb::exec::block_on;
use glassdb::middleware::{BackendOp, HookBackend};
use glassdb::{
    Backend, Collection, CollectionPath, Database, Error, InlinePolicy, KeyScan, ReadTransaction,
    StaleDatabaseView,
};
use glassdb_concurr::rt;
use glassdb_data::{DbPrefix, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxRecord, TxRecordStore};
use glassdb_storage::{CachedStore, Requirement, Timeline};
use glassdb_trans::LOCKED_READS_AFTER;
use tokio::sync::{Notify, Semaphore};

const BOUND: Duration = Duration::from_secs(10);
/// Longer than the head start of a snapshot, which is one pending timeout, and
/// shorter than the lease of a transaction that its instance does not refresh.
const HEAD_START: Duration = Duration::from_secs(20);

async fn open_top(db: &Database, name: &[u8]) -> Collection {
    let path = CollectionPath::new(name).unwrap();
    db.open_collection(&path).await.unwrap()
}

async fn create_top(db: &Database, name: &[u8]) -> Collection {
    let path = CollectionPath::new(name).unwrap();
    db.create_collection_if_absent(&path).await.unwrap()
}

/// Parks the first operation that a test selects.
#[derive(Clone)]
struct Park {
    armed: Arc<AtomicBool>,
    arrived: Arc<Notify>,
    release: Arc<Semaphore>,
}

impl Park {
    fn new() -> Self {
        Self {
            armed: Arc::default(),
            arrived: Arc::default(),
            release: Arc::new(Semaphore::new(0)),
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    /// Waits until an operation is parked.
    async fn arrived(&self) {
        self.arrived.notified().await;
    }

    fn release(&self) {
        self.release.close();
    }

    /// Parks the operation if it is the first one where `matches` holds after
    /// [`Self::arm`].
    async fn pass(self, matches: bool) {
        if matches && self.armed.swap(false, Ordering::SeqCst) {
            self.arrived.notify_one();
            // The release closes the semaphore.
            let _ = self.release.acquire().await;
        }
    }
}

/// A reader instance and a writer instance of the collections `x` and `z`.
/// Each has its own leaf, with the keys `k` and `other`.
struct Fixture {
    backend: Arc<dyn Backend>,
    reader: Database,
    x: Collection,
    z: Collection,
    writer: Database,
    written: AtomicUsize,
    /// The paths of the objects that the reader wrote.
    reader_writes: Arc<Mutex<Vec<String>>>,
    /// Parks the commit of a transaction record of the reader, before and after
    /// it lands.
    before_commit: Park,
    after_commit: Park,
    /// Parks a listing of the instant bodies of the whole database by the reader.
    before_pass: Park,
    /// How many of the next reads of transaction records by the reader find
    /// none.
    missing_records: Arc<AtomicUsize>,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_reader_cache(64 << 20).await
    }

    async fn with_reader_cache(cache_bytes: usize) -> Self {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let writer = Database::open("example", backend.clone()).await.unwrap();
        for name in [b"x", b"z"] {
            let c = create_top(&writer, name).await;
            c.write(b"k", b"0").await.unwrap();
            c.write(b"other", b"old").await.unwrap();
        }
        let hooked = HookBackend::new(backend.clone());
        let reader_writes = Arc::new(Mutex::new(Vec::new()));
        let (before_commit, after_commit) = (Park::new(), Park::new());
        let before_pass = Park::new();
        let missing_records = Arc::new(AtomicUsize::new(0));
        hooked.set_before({
            let (writes, park) = (reader_writes.clone(), before_commit.clone());
            let (missing, pass_park) = (missing_records.clone(), before_pass.clone());
            move |op| {
                if let BackendOp::WriteIf { path, .. } | BackendOp::WriteIfNotExists { path, .. } =
                    op
                {
                    writes.lock().unwrap().push((*path).to_string());
                }
                let commit = matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_t/"));
                let pass = matches!(op, BackendOp::List { path, .. } if path.ends_with("/_v/"));
                let is_missing = matches!(op, BackendOp::Read { path, .. } if path.contains("/_t/"))
                    && missing
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok();
                let (park, pass_park) = (park.clone(), pass_park.clone());
                Box::pin(async move {
                    if is_missing {
                        return Err(BackendError::NotFound);
                    }
                    park.pass(commit).await;
                    pass_park.pass(pass).await;
                    Ok(())
                })
            }
        });
        hooked.set_after({
            let park = after_commit.clone();
            move |op, outcome| {
                let commit = outcome.is_success()
                    && matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_t/"));
                let park = park.clone();
                Box::pin(async move {
                    park.pass(commit).await;
                    Ok(())
                })
            }
        });
        let reader = Database::builder("example", hooked).cache_size(cache_bytes);
        let reader = reader.open().await.unwrap();
        Self {
            x: open_top(&reader, b"x").await,
            z: open_top(&reader, b"z").await,
            backend,
            reader,
            writer,
            written: AtomicUsize::new(0),
            reader_writes,
            before_commit,
            after_commit,
            before_pass,
            missing_records,
        }
    }

    /// Writes the next number to `k` of both collections in one transaction,
    /// and returns the number.
    async fn write_both(&self) -> Vec<u8> {
        let n = self.written.fetch_add(1, Ordering::SeqCst) + 1;
        let value = n.to_string().into_bytes();
        let x = open_top(&self.writer, b"x").await;
        let z = open_top(&self.writer, b"z").await;
        let (x, z, v) = (&x, &z, &value);
        self.writer
            .tx(|tx| async move {
                tx.write(x, b"k", v)?;
                tx.write(z, b"k", v)
            })
            .await
            .unwrap();
        // The deferred write-back does not compete with the marks of a snapshot.
        rt::sleep(Duration::from_millis(100)).await;
        value
    }

    /// Reads `k` of `x` and of `z`. During the first [`LOCKED_READS_AFTER`]
    /// executions of a body, that `runs` counts, another instance writes both
    /// between the two reads, so their validations fail.
    async fn read_both(
        &self,
        tx: &ReadTransaction,
        runs: &AtomicUsize,
    ) -> Result<(Vec<u8>, Vec<u8>), Error> {
        let run = runs.fetch_add(1, Ordering::SeqCst);
        let x = tx.read(&self.x, b"k").await?.unwrap_or_default();
        if run < LOCKED_READS_AFTER {
            self.write_both().await;
            // The cache of the reader then has the new state of `z`.
            let z = &self.z;
            let strong = self.reader.tx(|tx| async move { tx.read(z, b"k").await });
            strong.await?;
        }
        let z = tx.read(&self.z, b"k").await?.unwrap_or_default();
        Ok((x, z))
    }

    /// Reads both keys through `view` in a call that needs a snapshot. Returns
    /// their value.
    async fn contended_read(&self, view: &StaleDatabaseView) -> Vec<u8> {
        let runs = &AtomicUsize::new(0);
        let read = view.read_tx(|tx| async move { self.read_both(&tx, runs).await });
        let (x, z) = read.await.unwrap();
        assert_eq!(x, z);
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 1);
        x
    }

    /// As [`Self::contended_read`], with a read of `k` of `extra`. The call
    /// starts on a shared snapshot that does not have `extra`.
    async fn contended_read_with(&self, view: &StaleDatabaseView, extra: &Collection) -> Vec<u8> {
        let runs = &AtomicUsize::new(0);
        let read = view.read_tx(|tx| async move {
            // Nothing disturbs the first run, which reads the shared snapshot.
            let run = runs.fetch_add(1, Ordering::SeqCst);
            let disturbed = &AtomicUsize::new(run.checked_sub(1).unwrap_or(LOCKED_READS_AFTER));
            let pair = self.read_both(&tx, disturbed).await?;
            Ok((pair, tx.read(extra, b"k").await?))
        });
        let ((x, z), value) = read.await.unwrap();
        assert_eq!(x, z);
        assert_eq!(value.as_deref(), Some(b"v".as_slice()));
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 2);
        x
    }

    /// Reads both keys through `view` in a call that nothing disturbs.
    async fn read(&self, view: &StaleDatabaseView) -> Vec<u8> {
        let runs = &AtomicUsize::new(LOCKED_READS_AFTER);
        let read = view.read_tx(|tx| async move { self.read_both(&tx, runs).await });
        let (x, z) = read.await.unwrap();
        assert_eq!(x, z);
        x
    }

    /// Reads both keys through `view` while writers continue. The call does not
    /// need a new snapshot, because the instance still has one that it can use.
    async fn read_on_kept_snapshot(&self, view: &StaleDatabaseView) {
        let runs = &AtomicUsize::new(0);
        let read = view.read_tx(|tx| async move { self.read_both(&tx, runs).await });
        let (x, z) = read.await.unwrap();
        assert_eq!(x, z);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    /// Reads both keys through each of `views` for `time`, with less than the
    /// half of [`BOUND`] between the calls, while writers continue.
    async fn read_during(&self, views: &[&StaleDatabaseView], time: Duration) {
        let begun = rt::Instant::now();
        while begun.elapsed() < time {
            for view in views {
                self.read(view).await;
            }
            self.write_both().await;
            rt::sleep(BOUND * 3 / 10).await;
        }
    }

    /// Returns the transaction of the record that the reader wrote last.
    fn last_written_record(&self) -> TxId {
        let path = self.reader_writes.lock().unwrap().last().unwrap().clone();
        match ObjectPath::try_from(path.as_str()) {
            Ok(ObjectPath::Transaction { id, .. }) => id,
            _ => panic!("{path} is not a transaction record"),
        }
    }

    /// Returns the transaction records, as another instance sees them.
    fn peer_records(&self) -> TxRecordStore {
        let objects = CachedStore::new(self.backend.clone(), 1 << 20, Timeline::new(), None);
        TxRecordStore::new(objects, DbPrefix::try_from("example").unwrap())
    }

    /// Returns the writes of the reader since the last call: the ones of
    /// transaction records, and the ones of leaves.
    fn take_writes(&self) -> (usize, usize) {
        let writes = std::mem::take(&mut *self.reader_writes.lock().unwrap());
        let count = |part: &str| writes.iter().filter(|path| path.contains(part)).count();
        (count("/_t/"), count("/_r"))
    }

    /// Opens a third instance that parks the commit of a transaction that holds
    /// its locks, before the commit lands or after it.
    async fn parked_writer(&self, lands: bool) -> (Database, Park) {
        let hooked = HookBackend::new(self.backend.clone());
        let park = Park::new();
        let is_commit = |op: &BackendOp| matches!(op, BackendOp::WriteIfNotExists { path, .. } if path.contains("/_t/"));
        hooked.set_before({
            let park = park.clone();
            move |op| {
                let (park, commit) = (park.clone(), !lands && is_commit(op));
                Box::pin(async move {
                    park.pass(commit).await;
                    Ok(())
                })
            }
        });
        hooked.set_after({
            let park = park.clone();
            move |op, _| {
                let (park, commit) = (park.clone(), lands && is_commit(op));
                Box::pin(async move {
                    park.pass(commit).await;
                    Ok(())
                })
            }
        });
        let builder = Database::builder("example", hooked).inline_policy(InlinePolicy::none());
        (builder.open().await.unwrap(), park)
    }
}

/// Aborts the pending identity `id`, as a peer does after its lease expired.
async fn abort_as_peer(records: &TxRecordStore, id: TxId) {
    let pending = records.get_at(&id, Requirement::ANY).await.unwrap();
    let aborted = TxRecord::new(id, TxCommitStatus::Aborted);
    records.set_if(&aborted, &pending).await.unwrap();
}

/// Reads `other` of `x` in the execution on the snapshot of a contended call.
async fn read_other(f: &Fixture, view: &StaleDatabaseView, runs: &AtomicUsize) -> Vec<u8> {
    view.read_tx(|tx| async move {
        let run = runs.load(Ordering::SeqCst);
        f.read_both(&tx, runs).await?;
        if run < LOCKED_READS_AFTER {
            return Ok(Vec::new());
        }
        Ok(tx.read(&f.x, b"other").await?.unwrap_or_default())
    })
    .await
    .unwrap()
}

#[test]
fn a_contended_view_takes_one_snapshot_and_shares_it() {
    block_on(async {
        let f = Fixture::new().await;
        f.take_writes();
        let view = f.reader.stale(BOUND);
        let value = f.contended_read(&view).await;
        assert_eq!(value, b"3");
        // The records of its two identities, each pending and then committed, and
        // one mark on each leaf.
        assert_eq!(f.take_writes(), (4, 2));

        // Later writers do not change what the views of the instance read while the
        // bound covers the snapshot.
        f.write_both().await;
        let before = f.reader.stats().backend;
        assert_eq!(f.read(&view).await, value);
        assert_eq!(f.read(&f.reader.stale(BOUND)).await, value);
        let after = f.reader.stats().backend;
        assert_eq!((after - before).reads, 0);
        // A stricter view needs a newer state.
        assert_eq!(f.read(&f.reader.stale(Duration::ZERO)).await, b"4");
    });
}

#[test]
fn a_zero_bound_uses_read_locks() {
    block_on(async {
        let f = Fixture::new().await;
        f.take_writes();
        f.contended_read(&f.reader.stale(Duration::ZERO)).await;
        let (records, _) = f.take_writes();
        assert!(records < 4, "a snapshot writes 4 records, not {records}");
    });
}

#[test]
fn a_view_on_a_snapshot_sees_a_later_point_of_its_own() {
    block_on(async {
        let f = Fixture::new().await;
        let view = f.reader.stale(BOUND);
        f.contended_read(&view).await;
        let newest = f.write_both().await;
        // The snapshot is older than the bound of the clone of the other view, so
        // that view moves on. The first view can still use the snapshot.
        let strict = f.reader.stale(Duration::from_nanos(1));
        rt::sleep(Duration::from_millis(1)).await;
        assert_eq!(f.read(&strict).await, newest);
        assert_eq!(f.read(&view).await, b"3");
    });
}

#[test]
fn a_snapshot_wounds_a_writer_that_started_after_its_head_start() {
    block_on(async {
        let f = Fixture::new().await;
        let (parked, park) = f.parked_writer(false).await;
        let x = open_top(&parked, b"x").await;
        park.arm();
        let write = rt::spawn(async move { x.write(b"other", b"new").await });
        park.arrived().await;

        let view = f.reader.stale(BOUND);
        let start = rt::Instant::now();
        assert_eq!(
            read_other(&f, &view, &AtomicUsize::new(0)).await,
            b"old",
            "the writer did not commit"
        );
        assert!(start.elapsed() < Duration::from_secs(5));
        // The writer commits when it runs again.
        park.release();
        write.await.unwrap().unwrap();
        assert_eq!(f.x.read(b"other").await.unwrap().unwrap(), b"new");
    });
}

#[test]
fn a_snapshot_waits_for_an_older_writer_and_shows_its_commit() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let (parked, park) = f.parked_writer(false).await;
        let x = open_top(&parked, b"x").await;
        park.arm();
        let write = rt::spawn(async move { x.write(b"other", b"new").await });
        park.arrived().await;
        rt::sleep(HEAD_START).await;

        let mut read = rt::spawn({
            let f = f.clone();
            async move { read_other(&f, &f.reader.stale(BOUND), &AtomicUsize::new(0)).await }
        });
        let early = rt::timeout(Duration::from_secs(5), &mut read).await;
        assert!(early.is_err(), "the snapshot waits for the writer");
        park.release();
        write.await.unwrap().unwrap();
        assert_eq!(read.await.unwrap(), b"new");
    });
}

/// The execution on the snapshot reads more than the ones before it, so the
/// call takes a second one.
#[test]
fn a_body_that_misses_an_object_takes_a_snapshot_that_has_it() {
    block_on(async {
        let f = &Fixture::new().await;
        let extra = &create_top(&f.reader, b"extra").await;
        extra.write(b"k", b"v").await.unwrap();
        f.take_writes();
        let view = f.reader.stale(BOUND);
        let runs = &AtomicUsize::new(0);
        let (pair, value) = view
            .read_tx(|tx| async move {
                let run = runs.load(Ordering::SeqCst);
                let pair = f.read_both(&tx, runs).await?;
                let value = match run < LOCKED_READS_AFTER {
                    true => None,
                    false => tx.read(extra, b"k").await?,
                };
                Ok((pair, value))
            })
            .await
            .unwrap();
        assert_eq!(pair.0, pair.1);
        assert_eq!(value.as_deref(), Some(b"v".as_slice()));
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 2);
        // Two marks, and then three.
        assert_eq!(f.take_writes(), (8, 5));
    });
}

/// A body that needs another object each time cannot finish on a snapshot, so
/// the call goes on with read locks.
#[test]
fn three_snapshots_that_miss_an_object_lead_to_read_locks() {
    block_on(async {
        let f = &Fixture::new().await;
        let extra = &create_top(&f.reader, b"extra").await;
        let parts: Vec<_> = (0..8)
            .map(|i| {
                let (reader, name) = (f.reader.clone(), format!("part{i}"));
                async move { create_top(&reader, name.as_bytes()).await }
            })
            .collect();
        let parts = &futures::future::join_all(parts).await;
        let runs = &AtomicUsize::new(0);
        f.reader
            .stale(BOUND)
            .read_tx(|tx| async move {
                let run = runs.load(Ordering::SeqCst);
                f.read_both(&tx, runs).await?;
                if run >= LOCKED_READS_AFTER {
                    tx.read(&parts[run - LOCKED_READS_AFTER], b"k").await?;
                }
                tx.read(extra, b"k").await
            })
            .await
            .unwrap();
        // Three on snapshots, and one under locks.
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 4);
    });
}

/// A call that starts on a snapshot of the instance and needs one more object
/// runs again without a snapshot. It does not make writers wait for a new one.
#[test]
fn a_call_that_misses_an_object_of_a_shared_snapshot_runs_without_one() {
    block_on(async {
        let f = &Fixture::new().await;
        let extra = &create_top(&f.reader, b"extra").await;
        extra.write(b"k", b"v").await.unwrap();
        assert_eq!(f.contended_read(&f.reader.stale(BOUND)).await, b"3");
        f.take_writes();

        let runs = &AtomicUsize::new(0);
        let view = f.reader.stale(BOUND);
        let value = view.read_tx(|tx| async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tx.read(&f.x, b"k").await?;
            tx.read(extra, b"k").await
        });
        assert_eq!(value.await.unwrap().as_deref(), Some(b"v".as_slice()));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(f.take_writes(), (0, 0), "no snapshot and no locks");
    });
}

/// If the validations of such a call fail too, it takes a snapshot that has all
/// its objects.
#[test]
fn a_contended_call_that_missed_a_shared_snapshot_takes_a_new_one() {
    block_on(async {
        let f = &Fixture::new().await;
        let extra = &create_top(&f.reader, b"extra").await;
        extra.write(b"k", b"v").await.unwrap();
        assert_eq!(f.contended_read(&f.reader.stale(BOUND)).await, b"3");
        f.take_writes();

        let view = &f.reader.stale(BOUND);
        assert_eq!(f.contended_read_with(view, extra).await, b"6");
        assert_eq!(f.take_writes(), (4, 3), "a snapshot of three leaves");
    });
}

/// If the last call of the view used a snapshot, such a call takes a new one
/// immediately.
#[test]
fn a_view_that_used_a_snapshot_takes_a_new_one_after_a_miss() {
    block_on(async {
        let f = &Fixture::new().await;
        let extra = &create_top(&f.reader, b"extra").await;
        extra.write(b"k", b"v").await.unwrap();
        let view = f.reader.stale(BOUND);
        assert_eq!(f.contended_read(&view).await, b"3");
        f.take_writes();

        let runs = &AtomicUsize::new(0);
        let value = view.read_tx(|tx| async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tx.read(&f.x, b"k").await?;
            tx.read(extra, b"k").await
        });
        assert_eq!(value.await.unwrap().as_deref(), Some(b"v".as_slice()));
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(f.take_writes(), (4, 3), "a snapshot of three leaves");
    });
}

/// The shared snapshot that a call starts on is not one of the three that the
/// call can take.
#[test]
fn the_shared_snapshot_of_a_call_does_not_lead_to_read_locks_earlier() {
    block_on(async {
        let f = &Fixture::new().await;
        let parts = &futures::future::join_all((0..8).map(|i| {
            let (reader, name) = (f.reader.clone(), format!("part{i}"));
            async move { create_top(&reader, name.as_bytes()).await }
        }))
        .await;
        let view = f.reader.stale(BOUND);
        f.contended_read(&view).await;

        let runs = &AtomicUsize::new(0);
        let read = view.read_tx(|tx| async move {
            let run = runs.fetch_add(1, Ordering::SeqCst);
            tx.read(&f.x, b"k").await?;
            tx.read(&parts[run], b"k").await
        });
        read.await.unwrap();
        // One on the shared snapshot, three on new ones, and one under locks.
        assert_eq!(runs.load(Ordering::SeqCst), 5);
    });
}

/// The drop of a collection that the body reads is a failed validation like any
/// other one. It does not make the call use read locks.
#[test]
fn a_dropped_collection_does_not_lead_to_read_locks() {
    block_on(async {
        let f = &Fixture::new().await;
        create_top(&f.writer, b"child").await;
        let child = &open_top(&f.reader, b"child").await;
        f.take_writes();
        let runs = &AtomicUsize::new(0);
        let view = f.reader.stale(BOUND);
        let value = view.read_tx(|tx| async move {
            let run = runs.fetch_add(1, Ordering::SeqCst);
            let value = tx.read(&f.x, b"k").await?;
            let children = tx.iter_collections(&tx.root_collection()).await?;
            if children.count() == 3 {
                assert_eq!(run, 0);
                tx.read(child, b"k").await?;
                // The validation then finds the drop.
                let child = open_top(&f.writer, b"child").await;
                child.drop_collection().await?;
            }
            Ok(value)
        });
        assert!(value.await.unwrap().is_some());
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(f.take_writes(), (0, 0), "no locks");
    });
}

/// Drops that never stop cannot make a call replay its body without a limit: the
/// third one leads to a snapshot.
#[test]
fn the_third_dropped_collection_leads_to_a_snapshot() {
    block_on(async {
        let f = &Fixture::new().await;
        create_top(&f.writer, b"child").await;
        // A stale view can use an older cached directory.
        open_top(&f.reader, b"child").await;
        f.take_writes();
        let runs = &AtomicUsize::new(0);
        let view = f.reader.stale(BOUND);
        let read = view.read_tx(|tx| async move {
            let run = runs.fetch_add(1, Ordering::SeqCst);
            let child = tx.open_collection(&tx.root_collection(), b"child").await?;
            tx.read(&child, b"k").await?;
            if run < LOCKED_READS_AFTER {
                let child = open_top(&f.writer, b"child").await;
                child.drop_collection().await?;
                create_top(&f.writer, b"child").await;
            }
            Ok(())
        });
        read.await.unwrap();
        // The first snapshot does not have the leaf of the last collection.
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 2);
        assert_ne!(f.take_writes(), (0, 0), "the marks of a snapshot");
    });
}

/// A caller that stops to poll its call does not hold up another call that needs
/// a snapshot.
#[test]
fn a_paused_call_does_not_block_the_snapshot_of_another_call() {
    block_on(async {
        let f = &Fixture::new().await;
        let (paused, view) = (f.reader.stale(BOUND), f.reader.stale(BOUND));
        f.before_commit.arm();
        let paused = f.contended_read(&paused);
        let mut paused = std::pin::pin!(paused);
        tokio::select! {
            _ = &mut paused => panic!("the snapshot is parked"),
            () = f.before_commit.arrived() => {}
        }
        f.before_commit.release();
        let read = rt::timeout(Duration::from_secs(5), f.contended_read(&view));
        assert!(read.await.is_ok(), "the paused call keeps the turn");
    });
}

/// A call that ends while it waits for the turn of its snapshot takes none.
#[test]
fn a_dropped_call_leaves_the_queue_for_a_snapshot() {
    block_on(async {
        let f = &Fixture::new().await;
        let (parked, waiting) = (f.reader.stale(BOUND), f.reader.stale(BOUND));
        f.before_commit.arm();
        let mut parked = std::pin::pin!(f.contended_read(&parked));
        tokio::select! {
            _ = &mut parked => panic!("the snapshot is parked"),
            () = f.before_commit.arrived() => {}
        }
        // Other collections, so that the call cannot share the first snapshot, and
        // its writers do not wait for the instant.
        let (a, b) = (
            &create_top(&f.writer, b"a").await,
            &create_top(&f.writer, b"b").await,
        );
        let runs = &AtomicUsize::new(0);
        let read = waiting.read_tx(|tx| async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tx.read(a, b"k").await?;
            let write = f.writer.tx(|tx| async move {
                tx.write(a, b"k", b"v")?;
                tx.write(b, b"k", b"v")
            });
            write.await?;
            let strong = f.reader.tx(|tx| async move { tx.read(b, b"k").await });
            strong.await?;
            tx.read(b, b"k").await
        });
        let ended = rt::timeout(Duration::from_secs(1), read).await;
        assert!(ended.is_err(), "the first snapshot keeps the turn");
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER);

        f.take_writes();
        f.before_commit.release();
        parked.await;
        rt::sleep(Duration::from_secs(1)).await;
        let (records, leaves) = f.take_writes();
        assert!(
            records <= 2 && leaves == 0,
            "{records} records, {leaves} leaves"
        );
    });
}

/// Scans and listings read the snapshot too, and agree with its point reads.
#[test]
fn scans_and_listings_read_the_snapshot() {
    block_on(async {
        let f = &Fixture::new().await;
        let runs = &AtomicUsize::new(0);
        let (keys, names) = f
            .reader
            .stale(BOUND)
            .read_tx(|tx| async move {
                let run = runs.load(Ordering::SeqCst);
                let root = &tx.root_collection();
                let x = &tx.open_collection(root, b"x").await?;
                let page = tx.scan_keys(x, KeyScan::all()).await?;
                f.read_both(&tx, runs).await?;
                if run == LOCKED_READS_AFTER {
                    // These are after the instant.
                    f.x.write(b"later", b"v").await?;
                    create_top(&f.writer, b"later").await;
                }
                let again = tx.scan_keys(x, KeyScan::all()).await?;
                assert!(run < LOCKED_READS_AFTER || page.keys() == again.keys());
                let keys = again.keys().to_vec();
                let names: Vec<_> = tx
                    .iter_collections(root)
                    .await?
                    .map(|entry| entry.name)
                    .collect();
                Ok((keys, names))
            })
            .await
            .unwrap();
        assert_eq!(keys, [b"k".to_vec(), b"other".to_vec()]);
        assert_eq!(names, [b"x".to_vec(), b"z".to_vec()]);
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 1);
    });
}

/// A drop that commits before the instant is in the snapshot, also when a call
/// has a handle of the collection.
#[test]
fn a_snapshot_shows_a_drop_before_its_instant() {
    block_on(async {
        let f = &Fixture::new().await;
        let gone = &create_top(&f.writer, b"gone").await;
        gone.write(b"k", b"v").await.unwrap();
        let handle = &open_top(&f.reader, b"gone").await;
        let runs = &AtomicUsize::new(0);
        let result = f
            .reader
            .stale(BOUND)
            .read_tx(|tx| async move {
                let run = runs.load(Ordering::SeqCst);
                tx.read(handle, b"k").await?;
                f.read_both(&tx, runs).await?;
                if run + 1 == LOCKED_READS_AFTER {
                    gone.drop_collection().await?;
                }
                Ok(())
            })
            .await;
        assert!(
            matches!(result, Err(Error::StaleCollection)),
            "{result:?} after {runs:?} runs"
        );
    });
}

/// While calls use a snapshot, the instance renews it, so later calls find a
/// new state with no wait. When no call uses it, the renewals stop.
#[test]
fn an_instance_renews_a_snapshot_in_use() {
    block_on(async {
        let f = Fixture::new().await;
        let view = f.reader.stale(BOUND);
        let mut last = f.contended_read(&view).await;
        for _ in 0..4 {
            let written = f.write_both().await;
            rt::sleep(BOUND * 3 / 5).await;
            let before = f.reader.stats().backend;
            let value = f.read(&view).await;
            assert_eq!((f.reader.stats().backend - before).reads, 0);
            assert_ne!(value, last);
            assert_eq!(value, written);
            last = value;
        }

        rt::sleep(BOUND * 3).await;
        f.take_writes();
        f.write_both().await;
        rt::sleep(BOUND * 10).await;
        assert_eq!(f.take_writes(), (0, 0));
    });
}

/// A shutdown that stops a renewal ends its snapshot, so that no writer has to
/// wait until its lease expires.
#[test]
fn a_shutdown_ends_the_snapshot_of_a_renewal() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let view = f.reader.stale(BOUND);
        f.contended_read(&view).await;
        f.write_both().await;
        f.read(&view).await;
        f.before_commit.arm();
        f.before_commit.arrived().await;
        let shutdown = rt::spawn({
            let f = f.clone();
            async move { f.reader.shutdown().await }
        });
        rt::sleep(Duration::from_millis(100)).await;
        f.before_commit.release();
        shutdown.await.unwrap();

        let written = rt::timeout(Duration::from_secs(5), f.write_both()).await;
        assert!(written.is_ok(), "the writer waits for a snapshot");
    });
}

/// Without writers, a renewal only reads.
#[test]
fn a_renewal_of_unchanged_leaves_puts_no_marks() {
    block_on(async {
        let f = Fixture::new().await;
        let view = f.reader.stale(BOUND);
        let value = f.contended_read(&view).await;
        // The first renewal can find the write-back of the last writer.
        rt::sleep(BOUND * 3 / 5).await;
        assert_eq!(f.read(&view).await, value);
        rt::sleep(BOUND * 3 / 5).await;
        f.take_writes();
        for _ in 0..4 {
            let before = f.reader.stats().backend;
            assert_eq!(f.read(&view).await, value);
            assert_eq!((f.reader.stats().backend - before).reads, 0);
            rt::sleep(BOUND * 3 / 5).await;
        }
        assert_eq!(f.take_writes(), (0, 0));
    });
}

/// Starts a contended read through `view`, whose snapshot parks at `park`, one
/// of the parks of `f`, when it commits its instant.
async fn park_at_instant(
    f: &Arc<Fixture>,
    view: &StaleDatabaseView,
    park: &Park,
) -> rt::JoinHandle<Vec<u8>> {
    let read = rt::spawn({
        let (f, view, park) = (f.clone(), view.clone(), park.clone());
        async move {
            let runs = &AtomicUsize::new(0);
            let read = view.read_tx(|tx| {
                let (f, park) = (&f, &park);
                async move {
                    let pair = f.read_both(&tx, runs).await?;
                    if runs.load(Ordering::SeqCst) == LOCKED_READS_AFTER {
                        park.arm();
                    }
                    Ok(pair)
                }
            });
            let (x, z) = read.await.unwrap();
            assert_eq!(x, z);
            x
        }
    });
    park.arrived().await;
    read
}

/// A writer that finds the mark of a pending snapshot commits after its instant.
#[test]
fn a_younger_writer_waits_for_the_instant() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let read = park_at_instant(&f, &f.reader.stale(BOUND), &f.before_commit).await;
        let mut write = rt::spawn({
            let f = f.clone();
            async move { f.write_both().await }
        });
        let early = rt::timeout(Duration::from_secs(2), &mut write).await;
        assert!(early.is_err(), "the writer waits for the instant");
        f.before_commit.release();
        assert_eq!(read.await.unwrap(), b"3");
        assert_eq!(write.await.unwrap(), b"4");
        assert_eq!(f.read(&f.reader.stale(Duration::ZERO)).await, b"4");
    });
}

/// A writer that started before the head start of a snapshot does not wait for
/// it. The call then takes another snapshot, which shows the writer.
#[test]
fn an_older_writer_wounds_the_snapshot() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let (go, started) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let write = rt::spawn({
            let (f, go, started) = (f.clone(), go.clone(), started.clone());
            async move {
                let (x, z) = (
                    &open_top(&f.writer, b"x").await,
                    &open_top(&f.writer, b"z").await,
                );
                let (go, started) = (&go, &started);
                let write = f.writer.tx(|tx| async move {
                    started.notify_one();
                    go.notified().await;
                    tx.write(x, b"k", b"older")?;
                    tx.write(z, b"k", b"older")
                });
                write.await.unwrap();
            }
        });
        started.notified().await;
        rt::sleep(HEAD_START).await;
        let read = park_at_instant(&f, &f.reader.stale(BOUND), &f.before_commit).await;
        go.notify_one();
        let written = rt::timeout(Duration::from_secs(2), write).await;
        written.expect("the writer does not wait").unwrap();
        f.before_commit.release();
        assert_eq!(read.await.unwrap(), b"older");
    });
}

/// Without a pending copy identity, a writer does not keep the state at the
/// instant. So the call does not use a snapshot whose copy identity a peer ended,
/// and takes another one.
#[test]
fn a_call_does_not_use_a_snapshot_whose_copy_identity_ended() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let read = park_at_instant(&f, &f.reader.stale(BOUND), &f.after_commit).await;
        f.before_commit.arm();
        f.after_commit.release();
        f.before_commit.arrived().await;
        let copy = f.last_written_record();
        abort_as_peer(&f.peer_records(), copy).await;

        f.write_both().await;
        f.before_commit.release();
        assert_eq!(read.await.unwrap(), b"4");
    });
}

/// After a peer ended the copy identity, it can delete the instant bodies while
/// the snapshot still reads them. The call then takes another snapshot.
#[test]
fn a_call_takes_a_new_snapshot_if_a_peer_deleted_its_instant_bodies() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let read = park_at_instant(&f, &f.reader.stale(BOUND), &f.after_commit).await;
        f.write_both().await;
        let records = f.peer_records();
        let instant = f.last_written_record();
        let instant = records.get_at(&instant, Requirement::ANY).await.unwrap();
        abort_as_peer(&records, instant.value().unwrap().copy_identity.unwrap()).await;
        let limit = ListLimit::new(100).unwrap();
        let bodies = f.backend.list("example/_v/", None, limit).await.unwrap();
        assert_eq!(bodies.objects.len(), 2);
        for body in &bodies.objects {
            let revision = f.backend.read(body).await.unwrap().revision;
            f.backend.delete_if(body, &revision).await.unwrap();
        }

        f.after_commit.release();
        assert_eq!(read.await.unwrap(), b"4");
    });
}

/// A renewal finds a writer that committed and did not write its values back
/// yet. Without that, the snapshot would miss a commit that is older than its
/// new point.
#[test]
fn a_renewal_finds_a_commit_that_is_not_written_back() {
    block_on(async {
        let f = Fixture::new().await;
        let view = f.reader.stale(BOUND);
        f.contended_read(&view).await;
        // One renewal without a change, which finds the state of each leaf.
        rt::sleep(BOUND * 3 / 5).await;
        assert_eq!(f.read(&view).await, b"3");

        let (parked, park) = f.parked_writer(true).await;
        let (x, z) = (open_top(&parked, b"x").await, open_top(&parked, b"z").await);
        park.arm();
        let write = rt::spawn(async move {
            let (x, z) = (&x, &z);
            let write = parked.tx(|tx| async move {
                tx.write(x, b"k", b"new")?;
                tx.write(z, b"k", b"new")
            });
            write.await.unwrap();
        });
        park.arrived().await;
        rt::sleep(BOUND * 3 / 5).await;
        assert_eq!(f.read(&view).await, b"new");
        park.release();
        write.await.unwrap();
    });
}

/// A cut point at the end of a snapshot can show a writer that the snapshot does
/// not have. A later call of the view must then show it too.
#[test]
fn a_view_does_not_go_back_to_a_snapshot_after_a_cut_point() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let y = create_top(&f.reader, b"y").await;
        let view = f.reader.stale(BOUND);
        let read = park_at_instant(&f, &view, &f.after_commit).await;
        let (wx, wy) = (
            &open_top(&f.writer, b"x").await,
            &open_top(&f.writer, b"y").await,
        );
        let write = f.writer.tx(|tx| async move {
            tx.write(wx, b"other", b"new")?;
            tx.write(wy, b"k", b"new")
        });
        write.await.unwrap();
        // The cache of the instance has the new state of `y` before the snapshot
        // ends, so the next cut point of the view is that end.
        assert_eq!(y.read(b"k").await.unwrap().unwrap(), b"new");
        f.after_commit.release();
        assert_eq!(read.await.unwrap(), b"3");

        assert_eq!(view_read(&view, &y, b"k").await.unwrap(), b"new");
        assert_eq!(view_read(&view, &f.x, b"other").await.unwrap(), b"new");
    });
}

/// Reads `key` of `c` through `view`.
async fn view_read(view: &StaleDatabaseView, c: &Collection, key: &[u8]) -> Option<Vec<u8>> {
    view.read_tx(|tx| async move { tx.read(c, key).await })
        .await
        .unwrap()
}

/// The cache holds nothing and the leaves change after each instant, so no
/// execution on a snapshot has a result, and the call goes on with read locks.
#[test]
fn three_snapshots_that_the_cache_cannot_hold_lead_to_read_locks() {
    block_on(async {
        let f = &Fixture::with_reader_cache(64).await;
        let view = &f.reader.stale(BOUND);
        let runs = &AtomicUsize::new(0);
        f.take_writes();
        let read = view.read_tx(|tx| async move {
            let run = runs.load(Ordering::SeqCst);
            if (LOCKED_READS_AFTER..LOCKED_READS_AFTER + 3).contains(&run) {
                f.write_both().await;
            }
            f.read_both(&tx, runs).await
        });
        assert_eq!(read.await.unwrap(), (b"6".to_vec(), b"6".to_vec()));
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 4);
        assert!(f.take_writes().0 >= 12, "each snapshot writes 4 records");
        // No call used a snapshot, so the instance renews none.
        rt::sleep(BOUND * 10).await;
        assert_eq!(f.take_writes().0, 0);
    });
}

/// The backend still has the state of an object that did not change, so the
/// snapshot is good also with a cache that holds nothing.
#[test]
fn a_snapshot_of_unchanged_objects_needs_no_room_in_the_cache() {
    block_on(async {
        let f = &Fixture::with_reader_cache(64).await;
        assert_eq!(f.contended_read(&f.reader.stale(BOUND)).await, b"3");
    });
}

/// Without the state of an object, a snapshot has no use for a call that needs
/// it. A call of a new view runs without one. If the last call of the view used
/// the snapshot, the call takes a new one.
#[test]
fn a_call_that_finds_an_evicted_object_does_not_use_the_snapshot() {
    block_on(async {
        for (new_view, writes) in [(true, (0, 0)), (false, (4, 2))] {
            let f = &Fixture::with_reader_cache(1 << 20).await;
            let view = f.reader.stale(BOUND);
            assert_eq!(f.contended_read(&view).await, b"3");
            let newest = f.write_both().await;
            assert_eq!(f.read(&view).await, b"3");

            // Other objects take all of the cache.
            let mut large = Vec::new();
            for i in 0..32 {
                let c = create_top(&f.writer, format!("large-{i}").as_bytes()).await;
                c.write(b"k", &vec![0; 128 << 10]).await.unwrap();
                large.push(open_top(&f.reader, format!("large-{i}").as_bytes()).await);
            }
            for _ in 0..3 {
                for c in &large {
                    c.read(b"k").await.unwrap();
                }
            }
            f.take_writes();
            let view = if new_view {
                f.reader.stale(BOUND)
            } else {
                view
            };
            assert_eq!(f.read(&view).await, newest);
            assert_eq!(f.take_writes(), writes, "new view: {new_view}");
        }
    });
}

/// GC does not keep the records of writers for a snapshot. Without the record,
/// the call does not know the value, and takes another snapshot.
#[test]
fn a_snapshot_without_the_record_of_a_value_is_not_used() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        // The value is only in the record.
        let (external, _) = f.parked_writer(false).await;
        let x = open_top(&external, b"x").await;
        x.write(b"other", b"new").await.unwrap();
        f.take_writes();

        let read = park_at_instant(&f, &f.reader.stale(BOUND), &f.after_commit).await;
        // A cached read, and then a fresh one.
        f.missing_records.store(2, Ordering::SeqCst);
        f.after_commit.release();
        assert_eq!(read.await.unwrap(), b"3");
        assert_eq!(f.missing_records.load(Ordering::SeqCst), 0);
        // The cleanup of a snapshot also reads records, so there can be three.
        assert!(f.take_writes().0 >= 8, "the call takes another snapshot");
        let view = &f.reader.stale(BOUND);
        assert_eq!(view_read(view, &f.x, b"other").await.unwrap(), b"new");
    });
}

/// GC can also delete the record after the snapshot, when a newer value replaced
/// the one that it holds. A call that needs it takes another snapshot.
#[test]
fn a_call_that_finds_no_record_of_a_value_takes_a_new_snapshot() {
    block_on(async {
        // The cache holds no record.
        let f = &Fixture::with_reader_cache(64).await;
        // The value is only in the record.
        let (external, _) = f.parked_writer(false).await;
        let x = &open_top(&external, b"x").await;
        x.write(b"other", b"new").await.unwrap();

        let view = &f.reader.stale(BOUND);
        let runs = &AtomicUsize::new(0);
        let read = view.read_tx(|tx| async move {
            let pair = f.read_both(&tx, runs).await?;
            if runs.load(Ordering::SeqCst) <= LOCKED_READS_AFTER {
                return Ok((pair, None));
            }
            if runs.load(Ordering::SeqCst) == LOCKED_READS_AFTER + 1 {
                x.write(b"other", b"newer").await?;
                // A cached read, and then a fresh one.
                f.missing_records.store(2, Ordering::SeqCst);
            }
            Ok((pair, tx.read(&f.x, b"other").await?))
        });
        let (pair, other) = read.await.unwrap();
        assert_eq!(pair, (b"3".to_vec(), b"3".to_vec()));
        assert_eq!(other.unwrap(), b"newer");
        assert_eq!(f.missing_records.load(Ordering::SeqCst), 0);
        assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 2);
    });
}

/// The view with the short bound decides when the instance renews the snapshot,
/// and the one with the long bound decides how long the instance keeps it.
#[test]
fn a_view_with_a_long_bound_keeps_a_snapshot_that_a_short_bound_renewed() {
    block_on(async {
        let f = &Fixture::new().await;
        let (long, short) = (&f.reader.stale(BOUND * 10), &f.reader.stale(BOUND));
        assert_eq!(f.contended_read(long).await, b"3");
        // In the second interval, only the view with the short bound uses it.
        for _ in 0..2 {
            f.read(short).await;
            f.write_both().await;
            rt::sleep(BOUND * 6 / 10).await;
        }
        f.write_both().await;

        // No call used the last renewed snapshot during the short bound.
        rt::sleep(BOUND * 2).await;
        f.read_on_kept_snapshot(long).await;
    });
}

#[test]
fn a_view_with_a_long_bound_keeps_a_snapshot_that_replaced_its_own() {
    block_on(async {
        let f = &Fixture::new().await;
        let (long, short) = (&f.reader.stale(BOUND * 10), &f.reader.stale(BOUND));
        f.contended_read(long).await;
        rt::sleep(BOUND * 2).await;
        f.write_both().await;
        // The snapshot is too old for this view, so it takes a new one.
        f.contended_read(short).await;
        f.write_both().await;
        rt::sleep(BOUND * 3).await;
        f.read_on_kept_snapshot(long).await;
    });
}

#[test]
fn a_view_keeps_a_snapshot_after_a_view_with_a_longer_bound_stops() {
    block_on(async {
        let f = &Fixture::new().await;
        let view = |bounds: u32| f.reader.stale(BOUND * bounds);
        let (longest, long, short) = (&view(6), &view(4), &view(1));
        f.contended_read(longest).await;
        f.read_during(&[long, short], BOUND * 6).await;
        f.read_during(&[short], BOUND).await;
        f.write_both().await;
        rt::sleep(BOUND * 2).await;
        f.read_on_kept_snapshot(long).await;
    });
}

/// The last call of the view is then longer ago than its bound, but the renewed
/// snapshot is not.
#[test]
fn a_view_uses_the_snapshot_of_a_slow_renewal() {
    block_on(async {
        let f = &Fixture::new().await;
        let view = &f.reader.stale(BOUND);
        f.contended_read(view).await;
        f.write_both().await;
        f.before_commit.arm();
        f.before_commit.arrived().await;
        rt::sleep(BOUND * 7 / 10).await;
        f.before_commit.release();
        rt::sleep(BOUND / 10).await;
        f.read_on_kept_snapshot(view).await;
    });
}

/// A renewal after the bound of a view forgets that bound.
#[test]
fn a_view_does_not_keep_snapshots_after_its_bound() {
    block_on(async {
        let f = &Fixture::new().await;
        let (long, short) = (&f.reader.stale(BOUND * 4), &f.reader.stale(BOUND));
        f.contended_read(long).await;
        f.read_during(&[short], BOUND * 5).await;
        f.write_both().await;
        rt::sleep(BOUND * 2).await;
        // The call needs a new snapshot.
        f.contended_read(long).await;
    });
}

/// A call that still reads a replaced snapshot keeps it alive, but the instance
/// does not renew it.
#[test]
fn an_instance_does_not_renew_a_replaced_snapshot() {
    block_on(async {
        let f = Arc::new(Fixture::new().await);
        let extra = create_top(&f.reader, b"extra").await;
        extra.write(b"k", b"v").await.unwrap();
        let view = f.reader.stale(BOUND);
        f.contended_read(&view).await;
        f.read(&view).await;
        let hold = Arc::new(Notify::new());
        let held = rt::spawn({
            let (f, view, hold) = (f.clone(), view.clone(), hold.clone());
            async move {
                let (x, hold) = (&f.x, &hold);
                let read = view.read_tx(|tx| async move {
                    let value = tx.read(x, b"k").await?;
                    hold.notified().await;
                    Ok(value)
                });
                read.await.unwrap()
            }
        });
        rt::sleep(Duration::from_millis(1)).await;

        // This call of another view takes a snapshot that has more objects.
        let other = f.reader.stale(BOUND);
        assert_eq!(f.contended_read_with(&other, &extra).await, b"6");
        f.write_both().await;
        f.take_writes();
        // The new snapshot has one renewal: 4 records, and a mark on 3 leaves.
        rt::sleep(BOUND * 3).await;
        assert_eq!(f.take_writes(), (4, 3));
        hold.notify_one();
        assert_eq!(held.await.unwrap().unwrap(), b"3");
    });
}

#[test]
fn a_shutdown_does_not_wait_for_a_pass_over_all_instant_bodies() {
    block_on(async {
        let f = Fixture::new().await;
        f.before_pass.arm();
        f.contended_read(&f.reader.stale(BOUND)).await;
        f.before_pass.arrived().await;
        let shutdown = rt::timeout(Duration::from_secs(5), f.reader.shutdown()).await;
        assert!(shutdown.is_ok(), "the shutdown waits for the pass");
    });
}
