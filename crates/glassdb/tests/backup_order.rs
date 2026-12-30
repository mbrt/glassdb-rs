//! The order of a backup, a locked commit in flight at its instant, and a
//! read-only transaction (ADR-134).
#![cfg(not(sim))]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::backend::memory::MemoryBackend;
use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture};
use glassdb::backend::{Backend, BackendError};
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

/// The failed validations after which a transaction locks its reads.
const LOCKED_READS_AFTER: usize = 3;
/// The failed reads of each object in a short failure.
const FAILED_READS: usize = 3;

/// Returns a backend that fails the first reads of each object whose path has one
/// of `parts`, if another instance created the object.
fn flaky(inner: Arc<dyn Backend>, parts: &'static [&'static str]) -> Arc<HookBackend> {
    let hooked = HookBackend::new(inner);
    let (own, failed) = (Mutex::new(BTreeSet::new()), Mutex::new(BTreeMap::new()));
    hooked.set_before(move |op| {
        let path = op.path();
        let mut fail = false;
        match op {
            BackendOp::WriteIfNotExists { .. } => {
                own.lock().unwrap().insert(path.to_string());
            }
            BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                if parts.iter().any(|part| path.contains(part))
                    && !own.lock().unwrap().contains(path) =>
            {
                let mut failed = failed.lock().unwrap();
                let count = failed.entry(path.to_string()).or_insert(0);
                *count += 1;
                fail = *count <= FAILED_READS;
            }
            _ => {}
        }
        Box::pin(async move {
            if fail {
                return Err(BackendError::Unavailable("a failed read".into()));
            }
            Ok(())
        })
    });
    hooked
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

/// Whether `op` writes the committed record of `change`, if `op` is the first write
/// of a record that matches. A change of a collection first creates a pending
/// record.
fn commits(op: &BackendOp<'_>, change: Change) -> bool {
    match op {
        BackendOp::WriteIfNotExists { path, .. } => change == Change::Keys && path.contains("/_t/"),
        BackendOp::WriteIf { path, .. } => path.contains("/_t/"),
        _ => false,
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
        move |op| record.pass(commits(op, change))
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

/// Takes a backup through a short failure of its status reads, while the committed
/// record of `change` is in flight.
async fn check_short_failure(change: Change) {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let record = Park::new();
    let hooked = HookBackend::new(memory.clone());
    hooked.set_before({
        let record = record.clone();
        move |op| record.pass(commits(op, change))
    });
    let writer = open(hooked).await;
    for name in [b"a".as_slice(), b"b", b"old"] {
        writer
            .root_collection()
            .create_collection(name)
            .await
            .unwrap();
    }
    record.arm();
    let changing = tokio::spawn(async move { commit(&writer, change).await });
    record.arrived.notified().await;

    let backup = open(flaky(memory, &["/_t/", "/_r"])).await;
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backed_up, ()) = tokio::join!(backup.backup(dest, "b1"), async {
        tokio::time::sleep(SHORT).await;
        record.release.close();
    });
    backed_up.unwrap_or_else(|error| panic!("{change:?}: {error}"));
    changing.await.unwrap().unwrap();
}

// The marks can take hours, so a short failure of the reads of leaves and of
// statuses must not end the backup.
#[tokio::test(start_paused = true)]
async fn a_short_failure_does_not_end_a_backup_that_waits_for_a_writer() {
    for change in [Change::Keys, Change::Create, Change::Drop] {
        check_short_failure(change).await;
    }
}

/// Returns a database whose backup parks at the commit of its instant identity,
/// after it closed its list of participants.
async fn parked_at_instant(memory: Arc<dyn Backend>) -> (Database, Arc<Park>) {
    let instant = Park::new();
    let hooked = HookBackend::new(memory);
    hooked.set_before({
        let instant = instant.clone();
        move |op| {
            instant.pass(matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_t/")))
        }
    });
    let backup = open(hooked).await;
    instant.arm();
    (backup, instant)
}

// A commit that waits for the instant holds its locks, so it does not fail at a
// short failure of its status reads.
#[tokio::test(start_paused = true)]
async fn a_short_failure_does_not_end_a_commit_that_waits_for_the_instant() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(flaky(memory.clone(), &["/_t/"])).await;
    for name in [b"a".as_slice(), b"b"] {
        writer
            .root_collection()
            .create_collection(name)
            .await
            .unwrap();
    }
    let (backup, instant) = parked_at_instant(memory).await;
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backing = tokio::spawn(async move { backup.backup(dest, "b1").await });
    instant.arrived.notified().await;
    let (committed, ()) = tokio::join!(commit(&writer, Change::Keys), async {
        tokio::time::sleep(SHORT).await;
        instant.release.close();
    });
    committed.unwrap();
    backing.await.unwrap().unwrap();
}

// A read-only transaction that locks its reads is on no side of an instant. So
// it does not wait while the participants stop, although writers do.
#[tokio::test(start_paused = true)]
async fn a_read_only_transaction_with_locks_does_not_wait_for_the_instant() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    let writer = &writer;
    let root = &writer.root_collection();
    root.write(b"key", b"0").await.unwrap();

    let (backup, instant) = parked_at_instant(memory.clone()).await;
    let reader = open(memory).await;
    let read_root = &reader.root_collection();
    let runs = &AtomicUsize::new(0);
    let (at_instant, reads_can_end) = (&Notify::new(), &Notify::new());
    let reading = reader.tx(|tx| async move {
        tx.read(read_root, b"key").await?;
        let run = runs.fetch_add(1, Ordering::SeqCst);
        if run < LOCKED_READS_AFTER {
            // The transaction reads the old value of one key and the new value
            // of the other one, so its validation fails.
            let new = &[b'1' + run as u8];
            writer
                .tx(|tx| async move {
                    tx.write(root, b"key", new)?;
                    tx.write(root, b"second", new)
                })
                .await?;
            read_root.read(b"second").await?;
        } else {
            reads_can_end.notify_one();
            at_instant.notified().await;
        }
        tx.read(read_root, b"second").await
    });
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backing = async {
        reads_can_end.notified().await;
        backup.backup(dest, "b1").await.unwrap();
    };
    let check = async {
        instant.arrived.notified().await;
        let write = tokio::time::timeout(SHORT / 5, root.write(b"other", b"value"));
        assert!(write.await.is_err(), "a write waits for the instant");
        at_instant.notify_one();
    };
    let reading = async {
        tokio::join!(
            async {
                tokio::time::timeout(2 * SHORT, reading)
                    .await
                    .expect("the reader does not wait for the instant")
                    .unwrap();
                instant.release.close();
            },
            check
        )
    };
    tokio::time::timeout(LONG, async { tokio::join!(reading, backing) })
        .await
        .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), LOCKED_READS_AFTER + 1);
}
