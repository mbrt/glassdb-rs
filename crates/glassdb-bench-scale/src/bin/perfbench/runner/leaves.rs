//! The sizes of the leaves in the storage of a cell.

use std::error::Error;

use glassdb_backend::{Backend, BackendError, ListLimit};
use glassdb_data::ObjectPath;
use glassdb_storage::Node;
use serde::Serialize;

/// The leaves of all collections of a database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LeavesResult {
    pub(crate) count: usize,
    /// The entries of the largest leaf.
    pub(crate) max_entries: usize,
}

/// Reads every leaf of `database` in `storage`.
pub(crate) async fn measure(
    storage: &dyn Backend,
    database: &str,
) -> Result<LeavesResult, Box<dyn Error>> {
    let mut leaves = LeavesResult::default();
    let mut cursor = None;
    loop {
        let page = storage
            .list(&format!("{database}/"), cursor.as_ref(), ListLimit::MAX)
            .await?;
        for path in &page.objects {
            if !matches!(
                path.as_str().try_into(),
                Ok(ObjectPath::TreeRoot { .. } | ObjectPath::Node { .. })
            ) {
                continue;
            }
            // A merge can delete a node after the list.
            let object = match storage.read(path).await {
                Err(BackendError::NotFound) => continue,
                object => object?,
            };
            if let Some(leaf) = Node::decode(&object.contents)?.as_leaf() {
                leaves.count += 1;
                leaves.max_entries = leaves.max_entries.max(leaf.len());
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            return Ok(leaves);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use glassdb::Database;
    use glassdb::backend::memory::MemoryBackend;

    use super::*;

    #[tokio::test]
    async fn the_largest_leaf_has_the_entries_of_its_collection() -> Result<(), Box<dyn Error>> {
        let storage = Arc::new(MemoryBackend::new());
        let db = Database::open("bench", storage.clone()).await?;
        for (name, keys) in [(b"small", 3u8), (b"large", 10)] {
            let collection = db
                .root_collection()
                .create_collection_if_absent(name)
                .await?;
            let collection = &collection;
            db.tx(|tx| async move {
                for key in 0..keys {
                    tx.write(collection, &[key], b"value")?;
                }
                Ok(())
            })
            .await?;
        }

        let leaves = measure(storage.as_ref(), "bench").await?;

        // The root collection has an empty leaf.
        assert_eq!(
            leaves,
            LeavesResult {
                count: 3,
                max_entries: 10
            }
        );
        db.shutdown().await;
        Ok(())
    }
}
