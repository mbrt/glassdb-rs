use std::sync::Arc;

use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::RecordingBackend;
use glassdb_data::CollectionAddress;

use super::*;
use crate::Timeline;
use crate::node_store::NodeStore;

// ADR-097: one state needs no interval, also when a call reads it twice.
#[tokio::test]
async fn a_cut_of_one_leaf_state_read_twice_needs_no_check() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let collection = CollectionAddress::root("coll");
    NodeStore::ensure_root_on(&backend, &collection)
        .await
        .unwrap();
    let objects = CachedStore::new(backend, 1 << 20, Timeline::new(), None);
    let cuts = ReadCuts::new(&objects, NonZeroUsize::MIN);
    let observed = NodeStore::new(objects, NonZeroUsize::MIN)
        .reads()
        .load_root_state(&collection, Requirement::ANY)
        .await
        .unwrap();
    log.lock().unwrap().clear();

    let mut cut = cuts.start(None);
    cut.add_key(observed.clone(), b"a");
    cut.add_key(observed, b"b");
    let cut = cut.plan(StalenessCutoff::ANY).unwrap().unwrap();
    assert!(cut.refresh().await.unwrap());
    assert!(log.lock().unwrap().is_empty(), "{:?}", log.lock().unwrap());
}
