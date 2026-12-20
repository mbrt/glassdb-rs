//! A backup that loses its lease (ADR-122).
//!
//! This binary installs paused model time for the whole process, so that a
//! lease expires when the paused clock advances. Keep it apart from tests
//! that use real time.
#![cfg(not(sim))]

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use glassdb::backend::Backend;
use glassdb::backend::memory::MemoryBackend;
use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture, HookOutcome};
use glassdb::{Database, Error, NodeSizePolicy, Parallelism};
use glassdb_concurr::rt;
use tokio::sync::{Semaphore, oneshot};

const KEYS: u32 = 20;

/// Installs paused model time, which a process can install only once.
fn install_paused_model_time() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| rt::set_paused_model_time().unwrap());
}

async fn open(backend: Arc<dyn Backend>) -> Database {
    let nodes = NodeSizePolicy::builder()
        .leaf_max_entries(4)
        .leaf_min_entries(1)
        .index_max_children(4)
        .index_min_children(2)
        .build()
        .unwrap();
    Database::builder("db", backend)
        .node_size_policy(nodes)
        .open()
        .await
        .unwrap()
}

/// Writes every key in one transaction, with values of `byte` that are too
/// large to be inline. So each leaf names the record of the transaction.
async fn write_external(db: &Database, byte: u8) {
    let root = &db.root_collection();
    db.tx(|tx| async move {
        for i in 0..KEYS {
            tx.write(root, format!("k{i:02}").as_bytes(), &[byte; 8192])?;
        }
        Ok(())
    })
    .await
    .unwrap();
}

/// A backend that, once armed, parks each read of a transaction record that
/// its instance did not create. After the first parked read, it also parks
/// each write of a record that its instance created, so the backup cannot
/// refresh its leases.
struct ParkedRecordRead {
    backend: Arc<dyn Backend>,
    armed: Arc<AtomicBool>,
    /// Fires at the first parked read.
    parked: oneshot::Receiver<()>,
    /// Closed at the release of the parked operations.
    release: Arc<Semaphore>,
    /// For each read of a foreign record after the arm, whether it found the
    /// record.
    found: Arc<Mutex<Vec<bool>>>,
}

impl ParkedRecordRead {
    fn new(inner: Arc<dyn Backend>) -> Self {
        let backend = HookBackend::new(inner);
        let (arrived, parked) = oneshot::channel();
        let arrived = Arc::new(Mutex::new(Some(arrived)));
        let armed = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Semaphore::new(0));
        let created = Arc::new(Mutex::new(BTreeSet::new()));
        let found = Arc::new(Mutex::new(Vec::new()));
        let foreign_read = {
            let created = created.clone();
            move |op: &BackendOp<'_>| {
                matches!(op, BackendOp::Read { path } | BackendOp::ReadIfModified { path, .. }
                    if path.contains("/_t/") && !created.lock().unwrap().contains(*path))
            }
        };
        // Set at the first parked read.
        let reading = Arc::new(AtomicBool::new(false));
        backend.set_before({
            let armed = armed.clone();
            let release = release.clone();
            let foreign_read = foreign_read.clone();
            move |op| {
                if let BackendOp::WriteIfNotExists { path, .. } = op
                    && path.contains("/_t/")
                {
                    created.lock().unwrap().insert(path.to_string());
                }
                let read = armed.load(Ordering::SeqCst) && foreign_read(op);
                if read {
                    reading.store(true, Ordering::SeqCst);
                }
                let own_write = matches!(op, BackendOp::WriteIf { path, .. }
                    if created.lock().unwrap().contains(*path));
                let park = read || (own_write && reading.load(Ordering::SeqCst));
                let arrived = read.then(|| arrived.lock().unwrap().take()).flatten();
                let release = release.clone();
                let future: HookFuture = Box::pin(async move {
                    if let Some(arrived) = arrived {
                        let _ = arrived.send(());
                    }
                    if park {
                        // The release closes the semaphore.
                        let _ = release.acquire().await;
                    }
                    Ok(())
                });
                future
            }
        });
        backend.set_after({
            let armed = armed.clone();
            let found = found.clone();
            move |op, outcome: HookOutcome<'_>| {
                if armed.load(Ordering::SeqCst) && foreign_read(op) {
                    found.lock().unwrap().push(outcome.is_success());
                }
                let future: HookFuture = Box::pin(async { Ok(()) });
                future
            }
        });
        Self {
            backend: Arc::new(backend),
            armed,
            parked,
            release,
            found,
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    fn release(&self) {
        self.release.close();
    }
}

// The copy identity of a backup can lose its lease while the backup reads the
// values. GC then deletes a record that the backup reads. The backup must
// report the lost lease, not a broken backup. Here the backup instance does not
// know the status of the writer, so the read of the deleted record gives a
// pending writer. An instance that knows the final status instead finds no
// value. The backup checks its copy identity after either error.
#[tokio::test(start_paused = true)]
async fn a_backup_that_loses_its_lease_during_the_copy_is_unavailable() {
    install_paused_model_time();
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let mut park = ParkedRecordRead::new(memory.clone());
    let writer = open(memory).await;
    write_external(&writer, 1).await;
    // Let the background splits make several leaves.
    rt::sleep(Duration::from_secs(10)).await;
    // The backup instance opens now, so that its cache holds no record.
    let db = open(park.backend.clone()).await;
    park.arm();

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (result, ()) = tokio::join!(db.backup(dest, "b1"), async {
        rt::timeout(Duration::from_secs(60), &mut park.parked)
            .await
            .expect("the backup reads a record of a value")
            .unwrap();
        // A later commit replaces the values, so no leaf names the record
        // that the backup reads.
        write_external(&writer, 2).await;
        // The lease of the copy identity expires, and GC wounds it.
        rt::sleep(Duration::from_secs(120)).await;
        writer
            .collect_garbage(NonZeroUsize::new(4).unwrap())
            .await
            .unwrap();
        park.release();
    });

    assert!(
        park.found.lock().unwrap().contains(&false),
        "GC deleted a record that the backup reads"
    );
    assert!(matches!(result, Err(Error::Unavailable(_))), "{result:?}");
}

/// A backend that parks the read of the second leaf of the copy of a backup,
/// and each later write of a record of its instance, so the backup cannot
/// refresh its leases.
struct ParkedLeafRead {
    backend: Arc<dyn Backend>,
    /// Fires at the parked read.
    parked: oneshot::Receiver<()>,
    /// Closed at the release of the parked operations.
    release: Arc<Semaphore>,
}

impl ParkedLeafRead {
    /// More reads of nodes than a copy of the tree of the test needs.
    const MAX_READS: usize = 1000;

    /// Only the backup uses this backend. The first transaction record that it
    /// creates is the copy identity, and the second one is the instant
    /// identity, whose first change is its commit. The copy starts then.
    fn new(inner: Arc<dyn Backend>) -> Self {
        let backend = HookBackend::new(inner);
        let (arrived, parked) = oneshot::channel();
        let arrived = Mutex::new(Some(arrived));
        let release = Arc::new(Semaphore::new(0));
        let created = Mutex::new(Vec::new());
        let copying = AtomicBool::new(false);
        let reads = AtomicUsize::new(0);
        backend.set_before({
            let release = release.clone();
            move |op| {
                let park = match op {
                    BackendOp::WriteIfNotExists { path, .. } if path.contains("/_t/") => {
                        created.lock().unwrap().push(path.to_string());
                        false
                    }
                    BackendOp::WriteIf { path, .. } if path.contains("/_t/") => {
                        if created.lock().unwrap().get(1).is_some_and(|id| id == path) {
                            copying.store(true, Ordering::SeqCst);
                        }
                        reads.load(Ordering::SeqCst) >= 2
                    }
                    BackendOp::Read { path } | BackendOp::ReadIfModified { path, .. }
                        if path.contains("/_n/") && copying.load(Ordering::SeqCst) =>
                    {
                        let read = reads.fetch_add(1, Ordering::SeqCst) + 1;
                        assert!(read < Self::MAX_READS, "the copy reads nodes without end");
                        read == 2
                    }
                    _ => false,
                };
                let arrived = (park && copying.load(Ordering::SeqCst))
                    .then(|| arrived.lock().unwrap().take())
                    .flatten();
                let release = release.clone();
                let future: HookFuture = Box::pin(async move {
                    if let Some(arrived) = arrived {
                        let _ = arrived.send(());
                    }
                    if park {
                        // The release closes the semaphore.
                        let _ = release.acquire().await;
                    }
                    Ok(())
                });
                future
            }
        });
        Self {
            backend: Arc::new(backend),
            parked,
            release,
        }
    }
}

// Regression: merges start again when a backup loses its lease. If a leaf that
// the copy read merged into the next leaf, the next leaf started below the end
// of the copied leaves, and the copy read it again without end.
#[tokio::test(start_paused = true)]
async fn a_backup_that_loses_its_lease_before_a_merge_is_unavailable() {
    install_paused_model_time();
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    // The root links each leaf, so each other node that the copy reads is a
    // leaf.
    let nodes = NodeSizePolicy::builder()
        .leaf_max_entries(4)
        .leaf_min_entries(2)
        .index_max_children(64)
        .index_min_children(2)
        .build()
        .unwrap();
    let writer = Database::builder("db", memory.clone())
        .node_size_policy(nodes)
        .open()
        .await
        .unwrap();
    write_external(&writer, 1).await;
    // Let the background splits make several leaves.
    rt::sleep(Duration::from_secs(10)).await;
    let mut park = ParkedLeafRead::new(memory);
    let db = Database::builder("db", park.backend.clone())
        .node_size_policy(nodes)
        .parallelism(Parallelism {
            backup: NonZeroUsize::MIN,
            ..Parallelism::default()
        })
        .open()
        .await
        .unwrap();

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (result, ()) = tokio::join!(db.backup(dest, "b1"), async {
        rt::timeout(Duration::from_secs(60), &mut park.parked)
            .await
            .expect("the copy reads a second leaf")
            .unwrap();
        // The lease of the copy identity expires, so the leaves at the start
        // of the tree can merge.
        rt::sleep(Duration::from_secs(120)).await;
        let root = writer.root_collection();
        for i in (0..10).rev() {
            root.delete(format!("k{i:02}").as_bytes()).await.unwrap();
        }
        // The removal of the tombstones asks for no merge, but a write of an
        // underfull leaf does.
        rt::sleep(Duration::from_secs(10)).await;
        root.write(b"k00", b"v").await.unwrap();
        rt::sleep(Duration::from_secs(10)).await;
        // Each other leaf has too many keys to merge, so this is the merge of
        // the leaf that the copy read into the leaf that it reads next.
        assert_eq!(writer.stats().topology.merges.completed, 1);
        park.release.close();
    });

    assert!(matches!(result, Err(Error::Unavailable(_))), "{result:?}");
}
