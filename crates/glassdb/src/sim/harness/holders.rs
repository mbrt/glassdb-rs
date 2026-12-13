//! End-of-run check that no node or collection record keeps a stray holder.
//!
//! A stray holder is a holder whose transaction record GC deleted (ADR-079).
//! After a full GC, each holder that a node or a collection record names, and
//! whose record existed, must still have it. No CAS that adds a holder can land
//! after GC deleted the record of its identity (ADR-105, ADR-106, ADR-117), so
//! the check runs also with transport failures and slow mutations.
//!
//! A lock holder whose identity never wrote a record is not a stray holder. Its
//! owner crashed before the record, and a later writer wounds it (ADR-024). A
//! structural gate, a drop intent, a leaf freeze, and a backup freeze always
//! have a record first, because their holder writes its record before the CAS
//! that adds them (ADR-117, ADR-122).
//!
//! Without transport failures, no instance crashes, so no structural change
//! stops halfway for good. Structural recovery finishes each change that the
//! run left, so a structural intent or a topology participant that stays shows
//! work that nothing finishes. For the same reason, every owner gives its
//! record a final status, so a pending record that stays shows an owner that
//! nothing finishes.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use glassdb_backend::middleware::OpLog;
use glassdb_backend::{Backend, BackendError, ListCursor, ListLimit};
use glassdb_concurr::rt;
use glassdb_data::{ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{CachedStore, CollectionRecord, Node, Requirement, Timeline};

use crate::Database;

const LIST_PAGE: ListLimit = NonZeroUsize::new(1000).unwrap();
const GC_PARALLELISM: NonZeroUsize = NonZeroUsize::new(4).unwrap();
/// How long the background work can take to finish the work of a run.
const UNFINISHED_WORK_LIMIT: Duration = Duration::from_secs(60);
const UNFINISHED_WORK_POLL: Duration = Duration::from_secs(1);

/// Runs full GCs on `db` until no garbage is left, then panics if a GC check
/// failed, or if a node in `backend` names a holder without a transaction
/// record. `log` is the log of every operation on `backend`. With `crashes`,
/// a lock holder whose identity never wrote a record is allowed.
pub(super) async fn assert_no_stray_holders(
    db: &Database,
    backend: &dyn Backend,
    db_name: &str,
    log: &OpLog,
    crashes: bool,
) {
    collect_all_garbage(db).await;
    let stored = stored_holders(backend, db_name).await;
    let stray = stray_holders(backend, crashes.then_some(log), stored.leaves).await;
    assert!(
        stray.is_empty(),
        "leaves keep lock holders without a transaction record: {stray:?}"
    );
    let stray = stray_holders(backend, None, stored.structural).await;
    assert!(
        stray.is_empty(),
        "nodes keep structural holders without a transaction record: {stray:?}"
    );
    let records = stored.records;
    let stray = stray_holders(backend, crashes.then_some(log), records).await;
    assert!(
        stray.is_empty(),
        "collection records name holders without a transaction record \
         (path, field, holder): {stray:?}"
    );
}

/// Waits until `backend` holds no structural intent, no topology participant,
/// and no pending transaction record, and panics if some are still left after
/// [`UNFINISHED_WORK_LIMIT`]. The background work of `db` finishes them
/// meanwhile, and a full GC after each poll releases what it leaves.
pub(super) async fn assert_work_finished(db: &Database, backend: &Arc<dyn Backend>, db_name: &str) {
    let deadline = rt::Instant::now() + UNFINISHED_WORK_LIMIT;
    loop {
        let mut left = unfinished_structural_work(backend.as_ref(), db_name).await;
        left.extend(pending_records(backend, db_name).await);
        if left.is_empty() {
            return;
        }
        assert!(
            rt::Instant::now() < deadline,
            "work is left {UNFINISHED_WORK_LIMIT:?} after the run: {left:?}"
        );
        rt::sleep(UNFINISHED_WORK_POLL).await;
        collect_all_garbage(db).await;
    }
}

/// Returns the pending transaction records in `backend`.
async fn pending_records(backend: &Arc<dyn Backend>, db_name: &str) -> Vec<String> {
    let mut pending = Vec::new();
    let mut records: Option<TxRecordStore> = None;
    let mut cursor: Option<ListCursor> = None;
    loop {
        let page = backend
            .list(&format!("{db_name}/"), cursor.as_ref(), LIST_PAGE)
            .await
            .expect("listing the stored objects");
        for object in &page.objects {
            let Ok(ObjectPath::Transaction { db_prefix, id }) =
                ObjectPath::try_from(object.as_str())
            else {
                continue;
            };
            // Each run has one database, so all records share one prefix.
            let records = records.get_or_insert_with(|| {
                TxRecordStore::new(
                    CachedStore::new(backend.clone(), 0, Timeline::new(), None),
                    db_prefix,
                )
            });
            let Some(record) = records
                .get_at(&id, Requirement::ANY)
                .await
                .expect("reading a transaction record")
                .value()
                .cloned()
            else {
                continue;
            };
            if record.status == TxCommitStatus::Pending {
                pending.push(format!("pending {id} {:?}", record.locks));
            }
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => return pending,
        }
    }
}

/// Returns the structural intents and the topology participants in `backend`.
async fn unfinished_structural_work(backend: &dyn Backend, db_name: &str) -> Vec<String> {
    let mut left: Vec<String> = stored_holders(backend, db_name)
        .await
        .records
        .into_iter()
        .filter(|(_, field, _)| *field == "topology_participants")
        .map(|(path, field, holder)| format!("{path} {field} {holder}"))
        .collect();
    let mut cursor: Option<ListCursor> = None;
    loop {
        let page = backend
            .list(&format!("{db_name}/"), cursor.as_ref(), LIST_PAGE)
            .await
            .expect("listing the stored objects");
        left.extend(page.objects.into_iter().filter(|object| {
            matches!(
                ObjectPath::try_from(object.as_str()),
                Ok(ObjectPath::StructuralIntent { .. })
            )
        }));
        match page.next {
            Some(next) => cursor = Some(next),
            None => return left,
        }
    }
}

/// Returns each `(path, field, holder)` of `holders` whose holder has no
/// transaction record, except a holder that never wrote one under `crashes`.
async fn stray_holders(
    backend: &dyn Backend,
    crashes: Option<&OpLog>,
    holders: Vec<(ObjectPath, &'static str, TxId)>,
) -> Vec<(String, &'static str, TxId)> {
    let mut stray = Vec::new();
    for (path, field, holder) in holders {
        let record = ObjectPath::Transaction {
            db_prefix: path_db_prefix(&path),
            id: holder,
        }
        .to_string();
        match backend.read(&record).await {
            Ok(_) => {}
            Err(BackendError::NotFound)
                if crashes.is_some_and(|log| !was_written(log, &record)) => {}
            Err(BackendError::NotFound) => stray.push((path.to_string(), field, holder)),
            Err(error) => panic!("reading the record of holder {holder}: {error}"),
        }
    }
    stray
}

/// Reports whether `log` has a write of `path`. Every operation in `log`
/// reached the faultless backend, and a write of a record path applies unless
/// the record already exists, so the record existed.
fn was_written(log: &OpLog, path: &str) -> bool {
    log.lock()
        .unwrap()
        .iter()
        .any(|op| op.path == path && op.op.starts_with("write"))
}

/// Repeats full GCs until a GC defers nothing and makes no progress, then
/// panics if a check of that GC failed. The records of the last retention
/// period are deferred, so this waits for it. A check can fail until a later
/// record of the same GC is deleted, for example a lock release on a dropped
/// collection that the drop did not reclaim yet. So a GC that deletes records
/// is repeated too.
async fn collect_all_garbage(db: &Database) {
    loop {
        let report = db
            .collect_garbage(GC_PARALLELISM)
            .await
            .expect("full GC after the run");
        if report.deferred == 0 && report.reclaimed_effects == 0 && report.deleted == 0 {
            assert_eq!(report.failed, 0, "full GC checks failed: {report:?}");
            return;
        }
        rt::sleep(report.retry_after.unwrap_or_default()).await;
    }
}

/// The holders that the stored objects name, as `(path, field, holder)`.
struct StoredHolders {
    /// The entry locks and the membership lock of each leaf.
    leaves: Vec<(ObjectPath, &'static str, TxId)>,
    /// The structural gate, the drop intent, and the leaf freeze of each node.
    structural: Vec<(ObjectPath, &'static str, TxId)>,
    /// The directory lock, the topology freeze, the backup freeze, and the
    /// topology participants of each collection record.
    records: Vec<(ObjectPath, &'static str, TxId)>,
}

/// Returns the holders that the stored nodes and collection records name.
async fn stored_holders(backend: &dyn Backend, db_name: &str) -> StoredHolders {
    let mut stored = StoredHolders {
        leaves: Vec::new(),
        structural: Vec::new(),
        records: Vec::new(),
    };
    let mut cursor: Option<ListCursor> = None;
    loop {
        let page = backend
            .list(&format!("{db_name}/"), cursor.as_ref(), LIST_PAGE)
            .await
            .expect("listing the stored objects");
        for object in &page.objects {
            let Ok(path) = ObjectPath::try_from(object.as_str()) else {
                continue;
            };
            if !matches!(
                path,
                ObjectPath::TreeRoot { .. }
                    | ObjectPath::Node { .. }
                    | ObjectPath::CollectionRecord { .. }
            ) {
                continue;
            }
            let reply = match backend.read(object).await {
                Ok(reply) => reply,
                Err(BackendError::NotFound) => continue,
                Err(error) => panic!("reading {object}: {error}"),
            };
            if matches!(path, ObjectPath::CollectionRecord { .. }) {
                let record = CollectionRecord::decode(&reply.contents)
                    .expect("decoding a stored collection record");
                let holders = record
                    .directory_lock()
                    .holders()
                    .iter()
                    .map(|id| ("directory_lock", *id))
                    .chain(record.topology_freeze().map(|id| ("topology_freeze", *id)))
                    .chain(record.backup_freeze().map(|id| ("backup_freeze", *id)))
                    .chain(
                        record
                            .topology_participants()
                            .map(|id| ("topology_participants", *id)),
                    );
                stored
                    .records
                    .extend(holders.map(|(field, id)| (path.clone(), field, id)));
                continue;
            }
            let node = Node::decode(&reply.contents).expect("decoding a stored node");
            let structural = node
                .locks()
                .structural_gate()
                .holders()
                .iter()
                .map(|id| ("structural_gate", *id))
                .chain(node.locks().drop_intent().map(|id| ("drop_intent", *id)))
                .chain(node.locks().leaf_freeze().map(|id| ("leaf_freeze", *id)));
            stored
                .structural
                .extend(structural.map(|(field, id)| (path.clone(), field, id)));
            let Some(leaf) = node.as_leaf() else {
                continue;
            };
            let holders: BTreeSet<TxId> = leaf
                .entries()
                .flat_map(|entry| entry.lock_holders().iter().copied())
                .chain(node.locks().membership().holders().iter().copied())
                .collect();
            stored.leaves.extend(
                holders
                    .into_iter()
                    .map(|holder| (path.clone(), "leaf", holder)),
            );
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => return stored,
        }
    }
}

fn path_db_prefix(path: &ObjectPath) -> glassdb_data::DbPrefix {
    match path {
        ObjectPath::TreeRoot { collection }
        | ObjectPath::Node { collection, .. }
        | ObjectPath::CollectionRecord { collection } => collection.db_prefix_component().clone(),
        _ => unreachable!("only nodes and collection records have holders"),
    }
}
