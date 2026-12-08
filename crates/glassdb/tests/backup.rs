//! Backups and restores (ADR-120).

use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb::backend::Backend;
use glassdb::backend::memory::MemoryBackend;
use glassdb::{Collection, Database, Error, KeyScan, NodeSizePolicy, restore};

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
        .backup_parallelism(NonZeroUsize::new(4).unwrap())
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
