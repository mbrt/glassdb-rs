//! The order of a backup, a locked commit in flight at its instant, and a
//! read-only transaction (ADR-134).
#![cfg(not(sim))]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::backend::Backend;
use glassdb::backend::memory::MemoryBackend;
use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture};
use glassdb::{Database, Error, restore};
use tokio::sync::{Notify, Semaphore};

/// Less than the lease of a transaction, so that nobody wounds the change.
const SHORT: Duration = Duration::from_secs(5);
/// More than the lease of a transaction, and than each wait of the backup.
const LONG: Duration = Duration::from_secs(60);

/// What the locked commit of a test changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    /// It writes the keys of two collections.
    Keys,
    Create,
    Drop,
}

/// Parks the first backend operation that a test selects.
struct Park {
    armed: AtomicBool,
    arrived: Notify,
    release: Semaphore,
}

impl Park {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false),
            arrived: Notify::new(),
            release: Semaphore::new(0),
        })
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    /// Holds the operation if it is the first one where `matches` holds after
    /// [`Self::arm`].
    fn pass(self: &Arc<Self>, matches: bool) -> HookFuture {
        let held = matches && self.armed.swap(false, Ordering::SeqCst);
        let park = self.clone();
        Box::pin(async move {
            if held {
                park.arrived.notify_one();
                // The release closes the semaphore.
                let _ = park.release.acquire().await;
            }
            Ok(())
        })
    }
}

async fn open(backend: Arc<dyn Backend>) -> Database {
    Database::open("db", backend).await.unwrap()
}

/// What a reader sees of the later write, and of the change.
type Seen = (bool, bool);

/// Reads the later write and the change in one read-only transaction.
async fn see(db: &Database, change: Change) -> Result<Seen, Error> {
    let root = &db.root_collection();
    let a = &root.open_collection(b"a").await?;
    db.tx(|tx| async move {
        let later = tx.read(root, b"later").await?.is_some();
        let changed = match change {
            Change::Keys => tx.read(a, b"key").await?.is_some(),
            Change::Create => tx.collection_exists(root, b"new").await?,
            Change::Drop => !tx.collection_exists(root, b"old").await?,
        };
        Ok((later, changed))
    })
    .await
}

async fn commit(db: &Database, change: Change) -> Result<(), Error> {
    let root = db.root_collection();
    match change {
        Change::Keys => {
            let a = &root.open_collection(b"a").await?;
            let b = &root.open_collection(b"b").await?;
            db.tx(|tx| async move {
                tx.write(a, b"key", b"value")?;
                tx.write(b, b"key", b"value")
            })
            .await
        }
        Change::Create => root.create_collection(b"new").await.map(drop),
        Change::Drop => root.open_collection(b"old").await?.drop_collection().await,
    }
}

/// Holds the committed record of `change` for the time `hold`, while a backup
/// takes its instant, another transaction writes, and a reader reads both. The
/// change takes its locks before the marks of the backup, or after all of them.
/// Asserts that the reader and the backup agree on the order of the two writers.
async fn check(change: Change, locks_before_marks: bool, hold: Duration) {
    let context = format!("{change:?}, {locks_before_marks}, {hold:?}");
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    let root = writer.root_collection();
    for name in [b"a".as_slice(), b"b", b"old"] {
        root.create_collection(name).await.unwrap();
    }

    let record = Park::new();
    let changer = HookBackend::new(memory.clone());
    changer.set_before({
        let record = record.clone();
        // A change of a collection first creates a pending record.
        move |op| {
            record.pass(match op {
                BackendOp::WriteIfNotExists { path, .. } => {
                    change == Change::Keys && path.contains("/_t/")
                }
                BackendOp::WriteIf { path, .. } => path.contains("/_t/"),
                _ => false,
            })
        }
    });
    let changer = open(Arc::new(changer)).await;
    // The change must not write other records, for example of a split.
    record.arm();

    // The backup opens its list of participants after it creates the instant
    // identity, and closes it after the last mark. The next change of a record
    // is the commit of the instant identity. The backup learns of that commit
    // late, so that its copy does not wound the change at once.
    let marked = Park::new();
    let backup = HookBackend::new(memory.clone());
    let closed = Arc::new(AtomicBool::new(false));
    backup.set_after({
        let closed = closed.clone();
        move |op, outcome| {
            let instant = matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_t/"))
                && outcome.is_success()
                && closed.swap(false, Ordering::SeqCst);
            Box::pin(async move {
                if instant {
                    tokio::time::sleep(2 * SHORT).await;
                }
                Ok(())
            })
        }
    });
    backup.set_before({
        let marked = marked.clone();
        let (records, changes) = (AtomicUsize::new(0), AtomicUsize::new(0));
        move |op| {
            let mut closes = false;
            match op {
                BackendOp::WriteIfNotExists { path, .. } if path.contains("/_t/") => {
                    records.fetch_add(1, Ordering::SeqCst);
                }
                BackendOp::WriteIf { path, .. } if path.ends_with("/_b") => {
                    closes = records.load(Ordering::SeqCst) == 2
                        && changes.fetch_add(1, Ordering::SeqCst) == 1;
                    closed.fetch_or(closes, Ordering::SeqCst);
                }
                _ => {}
            }
            marked.pass(closes)
        }
    });
    let backup = open(Arc::new(backup)).await;
    marked.arm();

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let taken = Mutex::new(None);
    let reader = open(memory.clone()).await;
    let start_change = || tokio::spawn(async move { commit(&changer, change).await });
    let start_backup = || {
        let dest = dest.clone();
        tokio::spawn(async move { backup.backup(dest, "b1").await })
    };
    let (changing, backing) = if locks_before_marks {
        let changing = start_change();
        record.arrived.notified().await;
        (changing, start_backup())
    } else {
        let backing = start_backup();
        marked.arrived.notified().await;
        let changing = start_change();
        record.arrived.notified().await;
        (changing, backing)
    };
    marked.release.close();

    let later = async {
        tokio::time::sleep(SHORT / 2).await;
        root.write(b"later", b"value").await.unwrap();
        *taken.lock().unwrap() = Some(see(&reader, change).await.unwrap());
    };
    let release = async {
        tokio::time::sleep(hold).await;
        record.release.close();
    };
    tokio::time::timeout(4 * LONG, async { tokio::join!(later, release) })
        .await
        .unwrap_or_else(|_| panic!("{context}: the later write does not end"));
    changing.await.unwrap().unwrap();
    backing.await.unwrap().unwrap();
    assert_eq!(
        see(&reader, change).await.unwrap(),
        (true, true),
        "{context}"
    );

    let target = open(Arc::new(MemoryBackend::new())).await;
    restore(&target, dest, "b1").await.unwrap();
    let seen = taken.into_inner().unwrap().unwrap();
    let backed_up = see(&target, change).await.unwrap();
    let covers = |a: Seen, b: Seen| a.0 >= b.0 && a.1 >= b.1;
    assert!(
        covers(seen, backed_up) || covers(backed_up, seen),
        "{context}: the reader saw {seen:?} and the backup has {backed_up:?}"
    );
}

async fn check_each_change(locks_before_marks: bool, hold: Duration) {
    for change in [Change::Keys, Change::Create, Change::Drop] {
        check(change, locks_before_marks, hold).await;
    }
}

// The writer of a commit does not know of a mark that lands after its locks. The
// backup waits for it before its instant.
#[tokio::test(start_paused = true)]
async fn a_commit_that_locked_before_the_marks_has_one_order() {
    check_each_change(true, SHORT).await;
}

// The participant of the instance acknowledges only after the commit.
#[tokio::test(start_paused = true)]
async fn a_commit_that_locked_after_the_marks_has_one_order() {
    check_each_change(false, SHORT).await;
}

// The commit loses its lease, as in an instance that stops, and its write arrives
// after the instant. It must not land.
#[tokio::test(start_paused = true)]
async fn a_late_commit_that_locked_before_the_marks_has_one_order() {
    check_each_change(true, LONG).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_commit_that_locked_after_the_marks_has_one_order() {
    check_each_change(false, LONG).await;
}
