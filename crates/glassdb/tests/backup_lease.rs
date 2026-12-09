//! A backup that loses its lease (ADR-122).
//!
//! This binary installs paused model time for the whole process, so that a
//! lease expires when the paused clock advances. Keep it apart from tests
//! that use real time.
#![cfg(not(sim))]

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::backend::Backend;
use glassdb::backend::memory::MemoryBackend;
use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture, HookOutcome};
use glassdb::{Database, Error, NodeSizePolicy};
use glassdb_concurr::rt;
use tokio::sync::{Semaphore, oneshot};

const KEYS: u32 = 20;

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
    rt::set_paused_model_time().unwrap();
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
