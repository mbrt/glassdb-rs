//! Backups and restores (ADR-122).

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

    // A second backup works after the first one: its freezes are released.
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

/// A backend that parks one leaf freeze of a backup forever.
struct ParkedFreeze {
    backend: Arc<dyn Backend>,
    armed: Arc<std::sync::atomic::AtomicBool>,
    parked: tokio::sync::oneshot::Receiver<()>,
}

impl ParkedFreeze {
    /// Once armed, parks the second CAS on a tree node, so that one leaf is
    /// frozen and the freeze identity is pending. `parked` fires then.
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
                // During a backup, a leaf freeze is the only CAS on a tree node.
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

/// Writes keys that fill several leaves.
async fn fill(db: &Database) {
    let root = db.root_collection();
    for i in 0..20u32 {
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
        for i in 0..20u32 {
            tx.write(root, format!("k{i:02}").as_bytes(), b"w")?;
        }
        Ok(())
    })
    .await
}

// The writes must not wait for the lease of the freeze identity to expire.
const SOON: std::time::Duration = std::time::Duration::from_secs(5);

#[tokio::test(start_paused = true)]
async fn a_dropped_backup_releases_its_freeze() {
    let park = ParkedFreeze::new();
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
    tokio::time::timeout(SOON, db.backup(dest, "b2"))
        .await
        .expect("a backup waits for a dropped backup")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_stops_a_running_backup() {
    let park = ParkedFreeze::new();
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
