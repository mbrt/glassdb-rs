//! Restore of a backup from [`Database::backup`] (ADR-120).

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb_backend::Backend;
use glassdb_concurr::map_all_bounded;
use glassdb_trans::BackupEntry;

use crate::collection::Collection;
use crate::db::Database;
use crate::error::Error;
use crate::scan::KeyScan;

/// The maximum keys that one restore transaction writes. A transaction
/// locks each key on its leaf, so a larger batch locks more leaves at once.
const RESTORE_BATCH_KEYS: usize = 256;
/// The maximum key and value bytes that one restore transaction writes. The
/// transaction record holds these values, so this limit keeps it small.
const RESTORE_BATCH_BYTES: usize = 1 << 20;
/// The restore transactions in flight at a time. A restore writes into a new
/// database, so its only foreground cost is the shared backend: at most 16
/// transactions and their records of up to 1 MiB each.
const RESTORE_PARALLELISM: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// What one restore wrote.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestoreStats {
    /// The collections that the restore created, without the root collection.
    pub collections: u64,
    /// The keys that the restore wrote.
    pub keys: u64,
    /// The bytes of the keys and values that the restore wrote.
    pub bytes: u64,
}

/// Restores the backup under `name/` in `source` into `db`.
///
/// `db` must be empty: the root collection has no key and no child
/// collection. Open a new database for the restore, so that it gets a new
/// database ID. The restore writes the keys with ordinary transactions, so
/// it is not atomic. A restore that fails leaves a part of the backup in
/// `db`. Delete that database and restore again into a new one.
///
/// # Errors
///
/// [`Error::InvalidInput`] if `db` is not empty, or if `name` is not a valid
/// name. An error if the backup has no manifest, because a backup that did
/// not complete has none.
pub async fn restore(
    db: &Database,
    source: Arc<dyn Backend>,
    name: &str,
) -> Result<RestoreStats, Error> {
    let root = db.root_collection();
    let keys = root.scan_keys(KeyScan::all().limit(1)).await?;
    if !keys.is_empty() || root.iter_collections().await?.next().is_some() {
        return Err(Error::InvalidInput(
            "the database of a restore must be empty".to_string(),
        ));
    }
    let source = db.backup_source(source, name)?;
    let manifest = source.manifest().await.map_err(Error::from_read_trans)?;
    let mut stats = RestoreStats::default();
    let mut collections: BTreeMap<u64, Collection> = BTreeMap::new();
    // The manifest decode checks that the first entry is the root.
    for (index, entry) in manifest.collections.iter().enumerate() {
        let collection = if index == 0 {
            root.clone()
        } else {
            let parent = collections.get(&entry.parent).ok_or_else(|| {
                Error::internal("the backup manifest names a parent after its child")
            })?;
            stats.collections += 1;
            parent.create_collection(&entry.name).await?
        };
        for chunk in 0..entry.chunks {
            let entries = source
                .chunk(entry.id, chunk)
                .await
                .map_err(Error::from_read_trans)?;
            for (key, value) in &entries {
                stats.keys += 1;
                stats.bytes += (key.len() + value.len()) as u64;
            }
            write_entries(db, &collection, entries).await?;
        }
        collections.insert(entry.id, collection);
    }
    Ok(stats)
}

/// Writes `entries` into `collection` in batches.
async fn write_entries(
    db: &Database,
    collection: &Collection,
    entries: Vec<BackupEntry>,
) -> Result<(), Error> {
    let mut batches: Vec<Vec<BackupEntry>> = Vec::new();
    let mut bytes = 0;
    for entry in entries {
        let size = entry.0.len() + entry.1.len();
        let full = batches.last().is_none_or(|batch| {
            batch.len() >= RESTORE_BATCH_KEYS || bytes + size > RESTORE_BATCH_BYTES
        });
        if full {
            batches.push(Vec::new());
            bytes = 0;
        }
        bytes += size;
        batches.last_mut().unwrap().push(entry);
    }
    let results = map_all_bounded(batches, RESTORE_PARALLELISM, |batch| async move {
        db.tx(|tx| {
            let batch = &batch;
            async move {
                for (key, value) in batch {
                    tx.write(collection, key, value)?;
                }
                Ok(())
            }
        })
        .await
    })
    .await;
    results.into_iter().collect()
}
