//! Direct commits while a backup marks the database (ADR-132). The tests in
//! `backup_order.rs` cover the locked commits (ADR-134).
#![cfg(not(sim))]

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::backend::memory::MemoryBackend;
use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture};
use glassdb::backend::{Backend, BackendError, Revision};
use glassdb::{Database, Error, NodeSizePolicy, restore};
use glassdb_concurr::rt;
use tokio::sync::{Notify, Semaphore};

const KEYS: u32 = 20;
/// Long enough for any step that does not wait for a parked operation.
const SOON: Duration = Duration::from_secs(120);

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

fn key(i: u32) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

/// A place where backend operations wait until the test releases them.
#[derive(Clone)]
struct Gate {
    armed: Arc<AtomicBool>,
    arrived: Arc<Notify>,
    release: Arc<Semaphore>,
}

impl Gate {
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

    /// Waits until an operation is at the gate.
    async fn arrival(&self) {
        rt::timeout(SOON, self.arrived.notified())
            .await
            .expect("an operation arrives at the gate");
    }

    /// Lets one operation pass.
    fn open_once(&self) {
        self.release.add_permits(1);
    }

    /// Lets each operation pass, now and later.
    fn open(&self) {
        self.release.close();
    }

    /// Holds the operation if the gate is armed and `matches` holds.
    fn pass(&self, matches: bool) -> HookFuture {
        let hold = matches && self.armed.load(Ordering::SeqCst);
        let gate = self.clone();
        Box::pin(async move {
            if hold {
                gate.arrived.notify_one();
                if let Ok(permit) = gate.release.acquire().await {
                    permit.forget();
                }
            }
            Ok(())
        })
    }
}

/// The backend of the instance that runs the backup.
struct BackupBackend {
    backend: Arc<dyn Backend>,
    /// Holds each change of the registry that follows the marks of an attempt.
    marks_end: Gate,
    /// The transaction records that the instance created.
    created: Arc<Mutex<BTreeSet<String>>>,
}

impl BackupBackend {
    fn new(inner: Arc<dyn Backend>) -> Self {
        let backend = HookBackend::new(inner);
        let marks_end = Gate::new();
        let created = Arc::new(Mutex::new(BTreeSet::new()));
        backend.set_before({
            let (gate, created) = (marks_end.clone(), created.clone());
            // In an attempt, the first replace of the registry opens the
            // instant identity, and the second one closes it. A later one
            // tries again after a conflict with a participant.
            let replaces = AtomicUsize::new(0);
            move |op| {
                match op {
                    BackendOp::WriteIfNotExists { path, .. } if path.contains("/_t/") => {
                        created.lock().unwrap().insert(path.to_string());
                        replaces.store(0, Ordering::SeqCst);
                    }
                    BackendOp::WriteIf { path, .. } if path.ends_with("/_b") => {
                        return gate.pass(replaces.fetch_add(1, Ordering::SeqCst) == 1);
                    }
                    _ => {}
                }
                gate.pass(false)
            }
        });
        Self {
            backend: Arc::new(backend),
            marks_end,
            created,
        }
    }

    /// The instant identities that the backup tried. The other record that
    /// the instance creates is the copy identity.
    fn attempts(&self) -> usize {
        self.created.lock().unwrap().len() - 1
    }
}

fn is_leaf_cas(op: &BackendOp<'_>) -> bool {
    matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_n/") || path.ends_with("/_r"))
}

/// Writes key `i` in `db` until the commit stays direct. The instance then
/// takes part in the backup, and its cached leaf of the key has the mark. A CAS
/// from a leaf without the mark cannot land, so it tests nothing.
async fn wait_for_direct_commits(db: &Database, i: u32) {
    rt::timeout(SOON, async {
        loop {
            let before = db.stats().direct_commit.completed;
            db.root_collection().write(&key(i), b"v").await.unwrap();
            if db.stats().direct_commit.completed > before {
                return;
            }
            rt::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("direct commits stay direct while a backup marks");
}

/// An instance that writes.
struct Writer {
    db: Database,
    /// Holds the leaf CASes of the instance.
    leaf_cas: Gate,
    /// Holds every operation of the instance.
    all: Gate,
    /// Makes each leaf CAS of the instance in doubt. The request does not reach
    /// the store.
    lose_cas: Arc<AtomicBool>,
    /// The leaf CASes that the instance sent.
    sent: Arc<Mutex<Vec<LeafCas>>>,
    /// Holds every operation on the first transaction record that the instance
    /// creates while the gate is armed.
    record: Gate,
    /// That create.
    created: Arc<Mutex<Option<NewRecord>>>,
}

/// The create of a transaction record that the test can send to the store.
#[derive(Clone)]
struct NewRecord {
    path: String,
    value: Vec<u8>,
}

/// A leaf CAS that the test can send to the store again.
struct LeafCas {
    path: String,
    value: Vec<u8>,
    expected: Revision,
}

impl Writer {
    async fn open(inner: Arc<dyn Backend>) -> Self {
        let hooked = HookBackend::new(inner);
        let (leaf_cas, all) = (Gate::new(), Gate::new());
        let lose_cas = Arc::new(AtomicBool::new(false));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let record = Gate::new();
        let created = Arc::new(Mutex::new(None::<NewRecord>));
        hooked.set_before({
            let (record, created) = (record.clone(), created.clone());
            let (leaf_cas, all) = (leaf_cas.clone(), all.clone());
            let (lose_cas, sent) = (lose_cas.clone(), sent.clone());
            move |op| {
                if is_leaf_cas(op)
                    && let BackendOp::WriteIf {
                        path,
                        value,
                        expected,
                    } = *op
                {
                    sent.lock().unwrap().push(LeafCas {
                        path: path.to_string(),
                        value: value.to_vec(),
                        expected: expected.clone(),
                    });
                }
                if all.armed.load(Ordering::SeqCst) {
                    return all.pass(true);
                }
                if record.armed.load(Ordering::SeqCst) {
                    let mut created = created.lock().unwrap();
                    if let BackendOp::WriteIfNotExists { path, value } = *op
                        && path.contains("/_t/")
                    {
                        created.get_or_insert_with(|| NewRecord {
                            path: path.to_string(),
                            value: value.to_vec(),
                        });
                    }
                    if created.as_ref().is_some_and(|new| new.path == op.path()) {
                        return record.pass(true);
                    }
                }
                if is_leaf_cas(op) && lose_cas.load(Ordering::SeqCst) {
                    return Box::pin(async { Err(BackendError::Unavailable("lost".into())) });
                }
                leaf_cas.pass(is_leaf_cas(op))
            }
        });
        Self {
            db: open(Arc::new(hooked)).await,
            leaf_cas,
            all,
            lose_cas,
            sent,
            record,
            created,
        }
    }
}

struct Setup {
    memory: Arc<dyn Backend>,
    writer: Writer,
    backup: BackupBackend,
    backup_db: Database,
    dest: Arc<dyn Backend>,
}

/// Fills a database, and opens one instance that writes and one that takes
/// the backup.
async fn setup() -> Setup {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = Writer::open(memory.clone()).await;
    for i in 0..KEYS {
        writer
            .db
            .root_collection()
            .write(&key(i), b"v")
            .await
            .unwrap();
    }
    // Let the background splits make several leaves.
    rt::sleep(Duration::from_secs(10)).await;
    let backup = BackupBackend::new(memory.clone());
    let backup_db = open(backup.backend.clone()).await;
    Setup {
        memory,
        writer,
        backup,
        backup_db,
        dest: Arc::new(MemoryBackend::new()),
    }
}

impl Setup {
    /// Runs the backup together with `during`, which starts when every leaf has
    /// a mark and before the backup stops its participants.
    async fn backup_with(&self, during: impl Future<Output = ()>) {
        self.backup.marks_end.arm();
        // The futures are large, so they do not go on the test stack.
        let backup = Box::pin(self.backup_db.backup(self.dest.clone(), "b1"));
        let during = Box::pin(during);
        let (result, ()) = rt::timeout(5 * SOON, async {
            tokio::join!(backup, async {
                self.backup.marks_end.arrival().await;
                during.await;
            })
        })
        .await
        .expect("the backup ends");
        result.unwrap();
    }

    async fn restored(&self, i: u32) -> Vec<u8> {
        let target = open(Arc::new(MemoryBackend::new())).await;
        restore(&target, self.dest.clone(), "b1").await.unwrap();
        target
            .root_collection()
            .read(&key(i))
            .await
            .unwrap()
            .unwrap()
    }
}

// Each direct commit on a marked leaf before the instant stays one CAS, and
// the backup has its value.
#[tokio::test(start_paused = true)]
async fn direct_commits_stay_direct_while_a_backup_marks() {
    let s = setup().await;
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        let start = s.writer.db.stats().direct_commit;
        for i in 0..KEYS {
            let root = s.writer.db.root_collection();
            root.write(&key(i), b"before").await.unwrap();
        }
        let direct = s.writer.db.stats().direct_commit - start;
        assert_eq!(direct.completed, u64::from(KEYS));
        s.backup.marks_end.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 1);
    for i in [0, KEYS / 2, KEYS - 1] {
        assert_eq!(s.restored(i).await, b"before");
    }
}

// The backup instant waits for a direct commit in flight, and the backup has
// its value.
#[tokio::test(start_paused = true)]
async fn the_instant_waits_for_a_direct_commit_in_flight() {
    let s = setup().await;
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.leaf_cas.arm();
        let root = s.writer.db.root_collection();
        let k = key(5);
        let (written, ()) = tokio::join!(root.write(&k, b"in flight"), async {
            s.writer.leaf_cas.arrival().await;
            s.backup.marks_end.open();
            // The backup wounds the participant, which is alive, and waits.
            rt::sleep(Duration::from_secs(5)).await;
            s.writer.leaf_cas.open();
        });
        written.unwrap();
    })
    .await;

    assert_eq!(s.backup.attempts(), 1);
    assert_eq!(s.restored(5).await, b"in flight");
}

/// Sends each CAS of `late` to the store, and asserts that none can land.
async fn assert_fenced(memory: &Arc<dyn Backend>, late: Vec<LeafCas>) {
    assert!(!late.is_empty(), "no leaf CAS was sent");
    for cas in late {
        let landed = memory.write_if(&cas.path, cas.value, &cas.expected).await;
        assert!(
            matches!(landed, Err(BackendError::Precondition)),
            "{landed:?}"
        );
    }
}

// A caller can drop its commit while the CAS is in flight, for example at a
// timeout. The participant fences the leaf, so the backup does not mark
// again, and the CAS cannot land after the instant.
#[tokio::test(start_paused = true)]
async fn a_dropped_direct_commit_does_not_stop_the_instant() {
    let s = setup().await;
    let late = Mutex::new(Vec::new());
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.leaf_cas.arm();
        s.writer.sent.lock().unwrap().clear();
        let (root, k) = (s.writer.db.root_collection(), key(5));
        tokio::select! {
            _ = root.write(&k, b"dropped") => panic!("the commit passed the gate"),
            () = s.writer.leaf_cas.arrival() => {}
        }
        *late.lock().unwrap() = std::mem::take(&mut *s.writer.sent.lock().unwrap());
        s.writer.leaf_cas.open();
        s.backup.marks_end.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 1);
    assert_fenced(&s.memory, late.into_inner().unwrap()).await;
    assert_eq!(s.restored(5).await, b"v");
}

// A caller can also drop a locked commit while its committed record is in flight.
// The participant acknowledges only when the transaction has a final status. So
// the record that lands late is before the instant, and the backup has the
// commit.
#[tokio::test(start_paused = true)]
async fn the_instant_waits_for_a_dropped_locked_commit() {
    let s = setup().await;
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.record.arm();
        let root = &s.writer.db.root_collection();
        // The keys are on two leaves, so the commit is a locked commit.
        let commit = s.writer.db.tx(|tx| async move {
            tx.write(root, &key(5), b"dropped")?;
            tx.write(root, &key(15), b"dropped")
        });
        tokio::select! {
            _ = commit => panic!("the commit passed the gate"),
            () = s.writer.record.arrival() => {}
        }
        s.backup.marks_end.open();
        // Shorter than a lease, so the backup still waits for the participant.
        rt::sleep(Duration::from_secs(5)).await;
        let new = s.writer.created.lock().unwrap().clone().unwrap();
        s.memory
            .write_if_not_exists(&new.path, new.value)
            .await
            .unwrap();
        s.writer.record.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 1);
    assert_eq!(s.restored(5).await, b"dropped");
    assert_eq!(s.restored(15).await, b"dropped");
}

// A direct commit can end in doubt, and then its CAS can still land. The
// participant fences the leaf before it acknowledges, so the CAS cannot land
// after the instant.
#[tokio::test(start_paused = true)]
async fn an_in_doubt_direct_commit_cannot_land_after_the_instant() {
    let s = setup().await;
    let late = Mutex::new(Vec::new());
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.sent.lock().unwrap().clear();
        s.writer.lose_cas.store(true, Ordering::SeqCst);
        let written = s
            .writer
            .db
            .root_collection()
            .write(&key(5), b"in doubt")
            .await;
        assert!(matches!(written, Err(Error::InDoubt(_))), "{written:?}");
        *late.lock().unwrap() = std::mem::take(&mut *s.writer.sent.lock().unwrap());
        s.writer.lose_cas.store(false, Ordering::SeqCst);
        s.backup.marks_end.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 1);
    assert_fenced(&s.memory, late.into_inner().unwrap()).await;
    assert_eq!(s.restored(5).await, b"v");
}

// An instance that stops with a direct commit in flight does not acknowledge.
// The backup marks again, and that fences the CAS: it does not land after a
// transaction that is after the instant.
#[tokio::test(start_paused = true)]
async fn the_marks_of_the_next_attempt_fence_a_stopped_instance() {
    let s = setup().await;
    let other = open(s.memory.clone()).await;
    let (root, k) = (s.writer.db.root_collection(), key(5));
    let mut stopped = Box::pin(root.write(&k, b"late"));
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.all.arm();
        tokio::select! {
            _ = &mut stopped => panic!("the commit passed the gate"),
            () = s.writer.all.arrival() => {}
        }
        s.backup.marks_end.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 2);
    assert_eq!(s.restored(5).await, b"v");
    // The instance continues. Its old CAS fails, and its commit runs again.
    let read = other.root_collection().read(&k).await.unwrap().unwrap();
    assert_eq!(read, b"v");
    s.writer.all.open();
    rt::timeout(SOON, stopped).await.unwrap().unwrap();
    let read = other.root_collection().read(&k).await.unwrap().unwrap();
    assert_eq!(read, b"late");
}

// A backup marks again after each instance that stops, for a bounded number of
// attempts, so a few instances that stop do not make the backup fail.
#[tokio::test(start_paused = true)]
async fn instances_that_stop_do_not_stop_the_backup() {
    let s = setup().await;
    let second = Writer::open(s.memory.clone()).await;
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.all.arm();
        s.backup.marks_end.open_once();
        // The backup marks again.
        s.backup.marks_end.arrival().await;
        wait_for_direct_commits(&second.db, 5).await;
        second.all.arm();
        s.backup.marks_end.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 3);
    assert_eq!(s.restored(5).await, b"v");
}

// An instance that closes while a backup marks acknowledges, so the backup
// does not mark again.
#[tokio::test(start_paused = true)]
async fn an_instance_that_closes_does_not_stop_the_instant() {
    let s = setup().await;
    s.backup_with(async {
        wait_for_direct_commits(&s.writer.db, 5).await;
        s.writer.db.shutdown().await;
        s.backup.marks_end.open();
    })
    .await;

    assert_eq!(s.backup.attempts(), 1);
}
