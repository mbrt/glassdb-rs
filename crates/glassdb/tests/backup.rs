//! Backups and restores (ADR-122, ADR-126).

use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb::backend::Backend;
use glassdb::backend::memory::MemoryBackend;
use glassdb::{Collection, Database, Error, KeyScan, NodeSizePolicy, Parallelism, restore};

fn small_nodes() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .leaf_max_entries(4)
        .leaf_min_entries(1)
        .index_max_children(4)
        .index_min_children(2)
        .build()
        .unwrap()
}

async fn open(backend: Arc<dyn Backend>) -> Database {
    Database::builder("db", backend)
        .node_size_policy(small_nodes())
        .open()
        .await
        .unwrap()
}

/// Returns every key and value of `collection`, in key order.
async fn contents(collection: &Collection) -> Vec<(Vec<u8>, Vec<u8>)> {
    let keys = collection.scan_keys(KeyScan::all()).await.unwrap();
    let mut out = Vec::new();
    for key in keys.into_keys() {
        let value = collection.read(&key).await.unwrap().unwrap();
        out.push((key, value));
    }
    out
}

#[tokio::test]
async fn restore_gives_the_state_at_the_backup() {
    backup_and_restore().await;
}

// A current-thread runtime polls each task on the thread that runs it, and a
// debug build polls the deepest structural sweep of this scenario there. A
// 1.5 MiB stack shows that its frames leave room under the 2 MiB stack of a
// test thread. A failure here can come from a compiler update that makes the
// frames larger.
#[test]
fn backup_and_restore_fit_a_small_stack() {
    std::thread::Builder::new()
        .stack_size(1536 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(backup_and_restore());
        })
        .unwrap()
        .join()
        .unwrap();
}

/// Backs up a database with nested collections and split trees, restores it,
/// and checks that the restored state is the state at the backup.
async fn backup_and_restore() {
    let db = open(Arc::new(MemoryBackend::new())).await;
    let root = db.root_collection();
    let users = root.create_collection(b"users").await.unwrap();
    let nested = users.create_collection(b"nested").await.unwrap();
    for i in 0..40u32 {
        root.write(format!("r{i:03}").as_bytes(), &i.to_be_bytes())
            .await
            .unwrap();
        users
            .write(format!("u{i:03}").as_bytes(), &vec![i as u8; 600])
            .await
            .unwrap();
    }
    nested.write(b"n", b"value").await.unwrap();
    root.delete(b"r005").await.unwrap();

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let stats = db.backup(dest.clone(), "b1").await.unwrap();
    assert_eq!(stats.collections, 3);
    assert_eq!(stats.keys, 39 + 40 + 1);
    assert!(stats.leaves > 3, "the tree has split: {stats:?}");

    // A write after the backup is not in it.
    root.write(b"after", b"x").await.unwrap();

    let target = open(Arc::new(MemoryBackend::new())).await;
    let restored = restore(&target, dest.clone(), "b1").await.unwrap();
    assert_eq!(restored.keys, stats.keys);
    assert_eq!(restored.collections, 2);

    let root_after = target.root_collection();
    let mut expected = contents(&root).await;
    expected.retain(|(key, _)| key != b"after");
    assert_eq!(contents(&root_after).await, expected);
    let users_after = root_after.open_collection(b"users").await.unwrap();
    assert_eq!(contents(&users_after).await, contents(&users).await);
    let nested_after = users_after.open_collection(b"nested").await.unwrap();
    assert_eq!(contents(&nested_after).await, contents(&nested).await);

    // A second backup works after the first one: the marks of the first one
    // have no effect after it ends.
    db.backup(dest.clone(), "b2").await.unwrap();
    root.write(b"later", b"y").await.unwrap();
}

#[tokio::test]
async fn backup_needs_an_empty_destination() {
    let db = open(Arc::new(MemoryBackend::new())).await;
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    db.backup(dest.clone(), "b").await.unwrap();
    assert!(matches!(
        db.backup(dest.clone(), "b").await,
        Err(Error::InvalidInput(_))
    ));
}

#[tokio::test]
async fn an_invalid_name_is_invalid_input() {
    let db = open(Arc::new(MemoryBackend::new())).await;
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    assert!(matches!(
        db.backup(dest.clone(), "a/b").await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        restore(&db, dest, "a/b").await,
        Err(Error::InvalidInput(_))
    ));
}

#[tokio::test]
async fn restore_needs_an_empty_database() {
    let db = open(Arc::new(MemoryBackend::new())).await;
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    db.backup(dest.clone(), "b").await.unwrap();
    db.root_collection().write(b"k", b"v").await.unwrap();
    assert!(matches!(
        restore(&db, dest, "b").await,
        Err(Error::InvalidInput(_))
    ));
}

/// Decodes the balance of an account.
fn balance(value: Option<Vec<u8>>) -> Result<u64, Error> {
    let bytes: [u8; 8] = value
        .ok_or(Error::NotFound)?
        .try_into()
        .map_err(|_| Error::internal("a balance has a wrong size"))?;
    Ok(u64::from_be_bytes(bytes))
}

#[tokio::test]
async fn concurrent_transfers_keep_the_total() {
    const ACCOUNTS: u32 = 32;
    const TOTAL: u64 = ACCOUNTS as u64 * 100;
    let db = Database::builder("db", Arc::new(MemoryBackend::new()) as Arc<dyn Backend>)
        .node_size_policy(small_nodes())
        .parallelism(Parallelism {
            backup: NonZeroUsize::new(4).unwrap(),
            ..Parallelism::default()
        })
        .open()
        .await
        .unwrap();
    let root = db.root_collection();
    for i in 0..ACCOUNTS {
        root.write(&i.to_be_bytes(), &100u64.to_be_bytes())
            .await
            .unwrap();
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut workers = Vec::new();
    for w in 0..4u32 {
        let db = db.clone();
        let stop = stop.clone();
        workers.push(tokio::spawn(async move {
            let mut n = w;
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                n = n.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                let from = n % ACCOUNTS;
                let to = (n / ACCOUNTS) % ACCOUNTS;
                if from == to {
                    continue;
                }
                db.tx(|tx| async move {
                    let root = tx.root_collection();
                    let a = balance(tx.read(&root, &from.to_be_bytes()).await?)?;
                    let b = balance(tx.read(&root, &to.to_be_bytes()).await?)?;
                    if a > 0 {
                        tx.write(&root, &from.to_be_bytes(), &(a - 1).to_be_bytes())?;
                        tx.write(&root, &to.to_be_bytes(), &(b + 1).to_be_bytes())?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            }
        }));
    }
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    for i in 0..3 {
        let name = format!("b{i}");
        db.backup(dest.clone(), &name).await.unwrap();
        let target = open(Arc::new(MemoryBackend::new())).await;
        restore(&target, dest.clone(), &name).await.unwrap();
        let mut total = 0;
        for (_, value) in contents(&target.root_collection()).await {
            total += u64::from_be_bytes(value.try_into().unwrap());
        }
        assert_eq!(total, TOTAL, "backup {name}");
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    for worker in workers {
        worker.await.unwrap();
    }
}

#[allow(dead_code)]
fn backup_future_is_send(db: &Database, dest: Arc<dyn Backend>) {
    fn assert_send<T: Send>(_: T) {}
    assert_send(db.backup(dest, "b"));
}

/// A backend that parks one mark of a backup forever.
struct ParkedMark {
    backend: Arc<dyn Backend>,
    armed: Arc<std::sync::atomic::AtomicBool>,
    parked: tokio::sync::oneshot::Receiver<()>,
}

impl ParkedMark {
    /// Once armed, parks the second CAS on a tree node, so that one object has
    /// a mark and the instant identity is pending. `parked` fires then.
    fn new() -> Self {
        use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture};
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let (arrived, parked) = tokio::sync::oneshot::channel();
        let arrived = Mutex::new(Some(arrived));
        let armed = Arc::new(AtomicBool::new(false));
        let tree_writes = AtomicUsize::new(0);
        backend.set_before({
            let armed = armed.clone();
            move |op| {
                // During a backup, a mark is the only CAS on a tree node.
                let tree_cas = matches!(op, BackendOp::WriteIf { path, .. }
                    if path.ends_with("/_r") || path.contains("/_n/"));
                let park = armed.load(Ordering::SeqCst)
                    && tree_cas
                    && tree_writes.fetch_add(1, Ordering::SeqCst) == 1;
                let arrived = park.then(|| arrived.lock().unwrap().take()).flatten();
                let future: HookFuture = Box::pin(async move {
                    if let Some(arrived) = arrived {
                        let _ = arrived.send(());
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                });
                future
            }
        });
        Self {
            backend: Arc::new(backend),
            armed,
            parked,
        }
    }

    fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The number of keys that `fill` writes.
const FILLED: u32 = 20;

/// Writes keys that fill several leaves.
async fn fill(db: &Database) {
    let root = db.root_collection();
    for i in 0..FILLED {
        root.write(format!("k{i:02}").as_bytes(), b"v")
            .await
            .unwrap();
    }
    // Let the background splits make several leaves.
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
}

/// Writes all the keys of `fill` again in one transaction.
async fn rewrite_all(db: &Database) -> Result<(), Error> {
    let root = &db.root_collection();
    db.tx(|tx| async move {
        for i in 0..FILLED {
            tx.write(root, format!("k{i:02}").as_bytes(), b"w")?;
        }
        Ok(())
    })
    .await
}

// The writes must not wait for the lease of a backup identity to expire.
const SOON: std::time::Duration = std::time::Duration::from_secs(5);

#[tokio::test(start_paused = true)]
async fn a_dropped_backup_ends_its_identities() {
    let park = ParkedMark::new();
    let db = open(park.backend.clone()).await;
    fill(&db).await;
    park.arm();

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    tokio::select! {
        result = db.backup(dest.clone(), "b1") => panic!("the parked backup returned {result:?}"),
        _ = park.parked => {}
    }

    tokio::time::timeout(SOON, rewrite_all(&db))
        .await
        .expect("a write waits for a dropped backup")
        .unwrap();
    // The marks of the dropped backup stay, so GC keeps the records of its
    // instant and copy identities until the instant of the next backup.
    let records = async || {
        // Past the retention of the final records.
        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        db.collect_garbage(NonZeroUsize::new(4).unwrap())
            .await
            .unwrap();
        objects(&park.backend, "db/_t/").await
    };
    let dropped = records().await;
    tokio::time::timeout(SOON, db.backup(dest, "b2"))
        .await
        .expect("a backup waits for a dropped backup")
        .unwrap();
    // The leaves still name the committed record of the last writes, so GC
    // keeps it in both lists.
    let after = records().await;
    let deleted = dropped.iter().filter(|path| !after.contains(path)).count();
    let added = after.iter().filter(|path| !dropped.contains(path)).count();
    assert_eq!(
        (deleted, added),
        (2, 2),
        "GC replaced the records of the dropped backup with those of the next one, \
         from {dropped:?} to {after:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_stops_a_running_backup() {
    let park = ParkedMark::new();
    let db = open(park.backend.clone()).await;
    fill(&db).await;
    park.arm();

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (result, ()) = tokio::time::timeout(SOON, async {
        tokio::join!(db.backup(dest, "b1"), async {
            park.parked.await.unwrap();
            db.shutdown().await;
        })
    })
    .await
    .expect("shutdown waits for a running backup");
    assert!(matches!(result, Err(Error::ShuttingDown)), "{result:?}");

    let db = open(park.backend.clone()).await;
    tokio::time::timeout(SOON, rewrite_all(&db))
        .await
        .expect("a write waits for a stopped backup")
        .unwrap();
}

/// A backend that parks the commit of the instant identity of a backup twice:
/// before the write, and after the write but before the backup sees it.
struct ParkedInstant {
    backend: Arc<dyn Backend>,
    /// Fires when the commit is about to be written.
    before: tokio::sync::oneshot::Receiver<()>,
    release_before: Arc<tokio::sync::Semaphore>,
    /// Fires when the commit is written.
    after: tokio::sync::oneshot::Receiver<()>,
    release_after: Arc<tokio::sync::Semaphore>,
}

impl ParkedInstant {
    /// Only the backup writes transaction records through this backend: the
    /// first record that it creates is the copy identity, and the second one
    /// is the instant identity.
    fn new(inner: Arc<dyn Backend>) -> Self {
        use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture, HookOutcome};
        use std::sync::Mutex;
        use tokio::sync::{Semaphore, oneshot};

        /// Fires `signal` once, then waits for `release`.
        fn park(
            signal: &Mutex<Option<oneshot::Sender<()>>>,
            release: &Arc<Semaphore>,
        ) -> HookFuture {
            let signal = signal.lock().unwrap().take();
            let release = release.clone();
            Box::pin(async move {
                if let Some(signal) = signal {
                    let _ = signal.send(());
                    // The release closes the semaphore.
                    let _ = release.acquire().await;
                }
                Ok(())
            })
        }

        let backend = HookBackend::new(inner);
        let created = Arc::new(Mutex::new(Vec::<String>::new()));
        let is_commit = {
            let created = created.clone();
            move |op: &BackendOp<'_>| {
                matches!(op, BackendOp::WriteIf { path, .. }
                    if created.lock().unwrap().get(1).is_some_and(|instant| instant == path))
            }
        };
        let (before_tx, before) = oneshot::channel();
        let before_tx = Mutex::new(Some(before_tx));
        let release_before = Arc::new(Semaphore::new(0));
        let (after_tx, after) = oneshot::channel();
        let after_tx = Mutex::new(Some(after_tx));
        let release_after = Arc::new(Semaphore::new(0));
        backend.set_before({
            let is_commit = is_commit.clone();
            let release = release_before.clone();
            move |op| {
                if let BackendOp::WriteIfNotExists { path, .. } = op
                    && path.contains("/_t/")
                {
                    created.lock().unwrap().push(path.to_string());
                }
                if is_commit(op) {
                    return park(&before_tx, &release);
                }
                Box::pin(async { Ok(()) })
            }
        });
        backend.set_after({
            let release = release_after.clone();
            move |op, outcome: HookOutcome<'_>| {
                if is_commit(op) && outcome.is_success() {
                    return park(&after_tx, &release);
                }
                Box::pin(async { Ok(()) })
            }
        });
        Self {
            backend: Arc::new(backend),
            before,
            release_before,
            after,
            release_after,
        }
    }
}

/// Takes the backup `b1` of `db` to `dest`. It runs `before` while the commit
/// of the instant identity is parked before its write, and `after` while it is
/// parked after its write. So `before` commits before the instant, and
/// `after` commits after it, before the copy reads anything.
async fn backup_around_instant(
    park: &mut ParkedInstant,
    db: &Database,
    dest: Arc<dyn Backend>,
    before: impl std::future::Future<Output = ()>,
    after: impl std::future::Future<Output = ()>,
) -> Result<glassdb::BackupStats, Error> {
    let (result, ()) = tokio::join!(db.backup(dest, "b1"), async {
        (&mut park.before).await.unwrap();
        tokio::time::timeout(SOON, before)
            .await
            .expect("a write waits for the backup instant");
        park.release_before.close();
        (&mut park.after).await.unwrap();
        tokio::time::timeout(SOON * 4, after)
            .await
            .expect("a write waits for the copy");
        park.release_after.close();
    });
    result
}

/// Restores the backup `b1` at `dest` to a new database.
async fn restored(dest: Arc<dyn Backend>) -> Database {
    let target = open(Arc::new(MemoryBackend::new())).await;
    restore(&target, dest, "b1").await.unwrap();
    target
}

/// Returns the paths under `prefix` in `backend`.
async fn objects(backend: &Arc<dyn Backend>, prefix: &str) -> Vec<String> {
    backend
        .list(prefix, None, NonZeroUsize::new(1000).unwrap())
        .await
        .unwrap()
        .objects
}

const ROOT_NODES: &str = "db/_c/0000000000000000000000/_n/";
const INSTANT_BODIES: &str = "db/_v/";

// A write that commits before the backup instant is in the backup, also when
// it commits after the marks. A write after the instant is not in the backup,
// also when it commits before the copy reads its leaf. The backup deletes the
// instant bodies of the writes after the instant when it ends.
#[tokio::test(start_paused = true)]
async fn the_backup_has_the_writes_before_its_instant() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    fill(&writer).await;
    let mut park = ParkedInstant::new(memory.clone());
    let db = open(park.backend.clone()).await;

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let root = writer.root_collection();
    let after = async {
        writer
            .tx(|tx| async move {
                let root = tx.root_collection();
                tx.write(&root, b"k05", b"after")?;
                tx.write(&root, b"k06", b"after")?;
                tx.write(&root, b"new", b"after")?;
                Ok(())
            })
            .await
            .unwrap();
        // The write-back of the changes keeps the instant bodies.
        while objects(&memory, INSTANT_BODIES).await.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        // A writer that loses its CAS leaves a body at the sequence that it
        // read. The copy reads only the body at the sequence of the mark.
        for path in objects(&memory, INSTANT_BODIES).await {
            let (object, sequence) = path.rsplit_once('/').unwrap();
            let sequence = u32::from_str_radix(sequence, 16).unwrap();
            for stale in [sequence.wrapping_sub(1), sequence + 1] {
                let stale = format!("{object}/{stale:08x}");
                // An empty leaf.
                memory
                    .write_if_not_exists(&stale, Vec::new())
                    .await
                    .unwrap();
            }
        }
    };
    backup_around_instant(
        &mut park,
        &db,
        dest.clone(),
        async { root.write(b"k05", b"before").await.unwrap() },
        after,
    )
    .await
    .unwrap();

    let restored = restored(dest).await.root_collection();
    assert_eq!(restored.read(b"k05").await.unwrap().unwrap(), b"before");
    assert_eq!(restored.read(b"k06").await.unwrap().unwrap(), b"v");
    assert_eq!(restored.read(b"new").await.unwrap(), None);
    assert_eq!(contents(&restored).await.len(), FILLED as usize);
    assert!(objects(&memory, INSTANT_BODIES).await.is_empty());
}

/// Writes `count` new keys after `prefix` in one transaction, and waits for
/// the background splits that they cause.
async fn grow(db: &Database, prefix: &str, count: u32) {
    db.tx(|tx| async move {
        let root = tx.root_collection();
        for i in 0..count {
            tx.write(&root, format!("{prefix}{i:02}").as_bytes(), b"grown")?;
        }
        Ok(())
    })
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
}

// A split after the instant moves keys out of a leaf. The leaf keeps its
// instant body, and the copy does not read the new leaf.
#[tokio::test(start_paused = true)]
async fn a_split_after_the_instant_keeps_the_instant_body() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    fill(&writer).await;
    let expected = contents(&writer.root_collection()).await;
    let mut park = ParkedInstant::new(memory.clone());
    let db = open(park.backend.clone()).await;

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let after = async {
        let nodes = objects(&memory, ROOT_NODES).await.len();
        grow(&writer, "k05-", 12).await;
        assert!(objects(&memory, ROOT_NODES).await.len() > nodes, "no split");
    };
    backup_around_instant(&mut park, &db, dest.clone(), async {}, after)
        .await
        .unwrap();

    let restored = restored(dest).await.root_collection();
    assert_eq!(contents(&restored).await, expected);
}

// A root split after the instant makes the root an index. The root keeps the
// whole leaf at the instant as its instant body.
#[tokio::test(start_paused = true)]
async fn a_root_split_after_the_instant_keeps_the_instant_body() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    for key in [b"a", b"b", b"c"] {
        writer.root_collection().write(key, b"v").await.unwrap();
    }
    assert!(
        objects(&memory, ROOT_NODES).await.is_empty(),
        "the root split"
    );
    let expected = contents(&writer.root_collection()).await;
    let mut park = ParkedInstant::new(memory.clone());
    let db = open(park.backend.clone()).await;

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let after = async {
        grow(&writer, "d", 12).await;
        assert!(!objects(&memory, ROOT_NODES).await.is_empty(), "no split");
    };
    backup_around_instant(&mut park, &db, dest.clone(), async {}, after)
        .await
        .unwrap();

    let restored = restored(dest).await.root_collection();
    assert_eq!(contents(&restored).await, expected);
}

// A collection that a transaction creates while the backup marks gets the
// mark of its parent, also below another collection that the same
// transaction creates. A collection created after the instant is not in the
// backup.
#[tokio::test(start_paused = true)]
async fn the_backup_has_the_collections_created_before_its_instant() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    fill(&writer).await;
    let mut park = ParkedInstant::new(memory.clone());
    let db = open(park.backend.clone()).await;

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let before = async {
        writer
            .tx(|tx| async move {
                let parent = tx
                    .create_collection(&tx.root_collection(), b"parent")
                    .await?;
                let child = tx.create_collection(&parent, b"child").await?;
                tx.write(&child, b"key", b"value")?;
                Ok(())
            })
            .await
            .unwrap();
    };
    let after = async {
        writer
            .root_collection()
            .create_collection(b"late")
            .await
            .unwrap();
    };
    backup_around_instant(&mut park, &db, dest.clone(), before, after)
        .await
        .unwrap();

    let restored = restored(dest).await.root_collection();
    let child = restored
        .open_collection(b"parent")
        .await
        .unwrap()
        .open_collection(b"child")
        .await
        .unwrap();
    assert_eq!(child.read(b"key").await.unwrap().unwrap(), b"value");
    assert!(matches!(
        restored.open_collection(b"late").await,
        Err(Error::NotFound)
    ));
}

/// A backend that parks the second CAS on a collection record, so that the
/// backup marked the root record and not its child yet. `parked` gives the
/// path of the parked record.
struct ParkedRecordMark {
    backend: Arc<dyn Backend>,
    parked: tokio::sync::oneshot::Receiver<String>,
    release: Arc<tokio::sync::Semaphore>,
}

impl ParkedRecordMark {
    fn new(inner: Arc<dyn Backend>) -> Self {
        use glassdb::backend::middleware::{BackendOp, HookBackend, HookFuture};
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let backend = HookBackend::new(inner);
        let (arrived, parked) = tokio::sync::oneshot::channel();
        let arrived = Mutex::new(Some(arrived));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let record_writes = AtomicUsize::new(0);
        backend.set_before({
            let release = release.clone();
            move |op| {
                let park = matches!(op, BackendOp::WriteIf { path, .. } if path.ends_with("/_i"))
                    && record_writes.fetch_add(1, Ordering::SeqCst) == 1;
                let arrived = park.then(|| arrived.lock().unwrap().take()).flatten();
                let path = op.path().to_string();
                let release = release.clone();
                let future: HookFuture = Box::pin(async move {
                    if let Some(arrived) = arrived {
                        let _ = arrived.send(path);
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

// A drop that commits while the backup marks is before the instant. GC can
// reclaim the record before the backup marks it, and the backup then has no
// state of the collection.
#[tokio::test(start_paused = true)]
async fn a_collection_dropped_while_the_backup_marks_is_not_in_it() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    let gone = writer
        .root_collection()
        .create_collection(b"gone")
        .await
        .unwrap();
    gone.write(b"key", b"value").await.unwrap();
    writer.root_collection().write(b"kept", b"v").await.unwrap();
    let park = ParkedRecordMark::new(memory.clone());
    let db = open(park.backend.clone()).await;

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (result, ()) = tokio::join!(db.backup(dest.clone(), "b1"), async {
        let path = park.parked.await.unwrap();
        gone.drop_collection().await.unwrap();
        tokio::time::timeout(SOON * 4, async {
            while memory.read(&path).await.is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the record of the dropped collection stays");
        park.release.close();
    });
    result.unwrap();

    let restored = restored(dest).await.root_collection();
    assert_eq!(
        contents(&restored).await,
        vec![(b"kept".to_vec(), b"v".to_vec())]
    );
    assert!(matches!(
        restored.open_collection(b"gone").await,
        Err(Error::NotFound)
    ));
}

// The marks of a backup stay on the objects after it ends, so GC keeps the
// records of its identities, the instant and the copy identity. Another
// instance takes a second backup, whose marks replace the old ones. After its
// instant, GC deletes the records of the first backup and keeps its own.
#[tokio::test(start_paused = true)]
async fn gc_keeps_the_records_of_the_newest_backup() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let first = open(memory.clone()).await;
    fill(&first).await;
    let records = async || {
        // Past the retention of the final records.
        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        first
            .collect_garbage(NonZeroUsize::new(4).unwrap())
            .await
            .unwrap();
        objects(&memory, "db/_t/").await
    };
    first
        .backup(Arc::new(MemoryBackend::new()), "b1")
        .await
        .unwrap();
    let kept = records().await;
    assert_eq!(kept.len(), 2, "GC kept {kept:?}");

    let second = open(memory.clone()).await;
    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    tokio::time::timeout(SOON, second.backup(dest.clone(), "b1"))
        .await
        .expect("a backup waits for an old backup")
        .unwrap();
    let after = records().await;
    assert_eq!(after.len(), 2, "GC kept {after:?}");
    assert!(
        after.iter().all(|path| !kept.contains(path)),
        "GC kept a record of the first backup"
    );
    let restored = restored(dest).await.root_collection();
    assert_eq!(contents(&restored).await.len(), FILLED as usize);
}

// A full GC deletes the instant bodies that a stopped backup leaves, when no
// copy runs.
#[tokio::test(start_paused = true)]
async fn a_full_gc_deletes_the_instant_bodies_of_a_stopped_backup() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let db = open(memory.clone()).await;
    let left = "db/_v/0000000000000000000000/0000000000000000000000/r/00000000";
    memory.write_if_not_exists(left, Vec::new()).await.unwrap();

    let report = db
        .collect_garbage(NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(report.instant_bodies, 1);
    assert!(objects(&memory, INSTANT_BODIES).await.is_empty());
}

// The copy reads the values of a fixed number of leaf entries at a time, 4096
// in this version. A collection with more keys reads them in several batches,
// and the backup still has each key once, with its own value.
#[tokio::test(start_paused = true)]
async fn the_backup_has_each_key_of_a_large_collection() {
    const KEYS: u32 = 10_000;
    const KEYS_PER_TX: u32 = 500;
    let db = Database::builder("db", Arc::new(MemoryBackend::new()))
        .open()
        .await
        .unwrap();
    for start in (0..KEYS).step_by(KEYS_PER_TX as usize) {
        db.tx(|tx| async move {
            let root = tx.root_collection();
            for i in start..start + KEYS_PER_TX {
                tx.write(
                    &root,
                    format!("k{i:05}").as_bytes(),
                    format!("v{i}").as_bytes(),
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
    }
    let expected = contents(&db.root_collection()).await;
    assert_eq!(expected.len(), KEYS as usize);

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let stats = db.backup(dest.clone(), "b1").await.unwrap();
    assert_eq!(stats.keys, u64::from(KEYS));
    let restored = restored(dest).await.root_collection();
    assert_eq!(contents(&restored).await, expected);
}

// A transaction that creates a collection while the backup marks gives the
// mark to each leaf of the new collection. The collection has more keys than
// one leaf holds, so splits change its tree around the backup instant, and
// the backup still has all of its keys.
#[tokio::test(start_paused = true)]
async fn the_backup_has_a_large_collection_created_while_it_marks() {
    const KEYS: u32 = 40;
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let writer = open(memory.clone()).await;
    fill(&writer).await;
    let mut park = ParkedInstant::new(memory.clone());
    let db = open(park.backend.clone()).await;

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let before = async {
        writer
            .tx(|tx| async move {
                let big = tx.create_collection(&tx.root_collection(), b"big").await?;
                for i in 0..KEYS {
                    tx.write(&big, format!("k{i:02}").as_bytes(), b"v")?;
                }
                Ok(())
            })
            .await
            .unwrap();
    };
    backup_around_instant(&mut park, &db, dest.clone(), before, async {})
        .await
        .unwrap();

    let big = restored(dest)
        .await
        .root_collection()
        .open_collection(b"big")
        .await
        .unwrap();
    assert_eq!(contents(&big).await.len(), KEYS as usize);
}

// Regression: a merge leaves a drained leaf that the leaf on its left still
// links, while the index node links only the merge target. The backup followed
// the index, took the two links for a gap, and failed on every try.
#[tokio::test(start_paused = true)]
async fn a_backup_passes_a_leaf_that_a_merge_drained() {
    let db = open(Arc::new(MemoryBackend::new())).await;
    fill(&db).await;
    let root = db.root_collection();
    for i in 6..14 {
        root.delete(format!("k{i:02}").as_bytes()).await.unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert!(db.stats().topology.merges.completed >= 1, "no leaf merged");

    let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    db.backup(dest.clone(), "b").await.unwrap();
    let target = open(Arc::new(MemoryBackend::new())).await;
    restore(&target, dest, "b").await.unwrap();
    assert_eq!(
        contents(&target.root_collection()).await,
        contents(&root).await
    );
}
