//! How a backup takes its instant: it marks each object, stops the backup
//! participants, and commits the instant identity (ADR-126, ADR-132, ADR-134).

use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::Duration;

use glassdb_concurr::{RetrySchedule, map_all_bounded, probe, rt};
use glassdb_data::{CollectionAddress, CollectionId, DbPrefix, ObjectPath, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxRecordStore};
use glassdb_storage::{
    LockType, MarkIds, MarkKind, Node, NodeStore, Requirement, StorageError, Timeline,
};

use super::abort;
use super::record_marker::RecordMarker;
use crate::error::TransError;
use crate::leaf_marker::{LeafMarker, linked_nodes};
use crate::listed_backups::RunningBackup;
use crate::monitor::{Monitor, TxFinalStatus, TxRecoveryManifest};

/// The backup instants that a backup tries before it fails, when the lease of
/// its instant identity expires before the commit, or when a participant does
/// not acknowledge its wound.
const INSTANT_ATTEMPTS: u32 = 3;

/// The attempts of one step of the marks while the backend is unavailable. The
/// marks before the step can have taken hours, so a few attempts cover a short
/// failure of its reads and waits. An outage still ends the backup. In each
/// attempt, a leaf mark also retries its own CAS round.
const STEP_ATTEMPTS: u32 = 8;

/// The time between two checks for the acknowledgement of a participant. It is
/// about one round trip to an object store.
const ACKNOWLEDGEMENT_POLL: Duration = Duration::from_millis(50);

/// Takes backup instants of one database.
#[derive(Clone)]
pub(super) struct BackupInstants {
    pub(super) db_prefix: DbPrefix,
    pub(super) nodes: NodeStore,
    pub(super) record_marker: RecordMarker,
    pub(super) leaf_marker: LeafMarker,
    pub(super) retry: RetrySchedule,
    pub(super) tx_records: TxRecordStore,
    pub(super) monitor: Monitor,
    pub(super) timeline: Timeline,
    pub(super) parallelism: NonZeroUsize,
}

impl BackupInstants {
    /// Takes the instant of `backup`. Returns the identities of the marks and
    /// the time from the first mark to the instant. `slot` holds the instant
    /// identity while it has no final status, so that the caller can end it
    /// after a cancellation.
    pub(super) async fn take(
        &self,
        backup: &RunningBackup,
        slot: &Mutex<Option<TxId>>,
    ) -> Result<(MarkIds, Duration), TransError> {
        let mut attempts = 0;
        loop {
            attempts += 1;
            match self.try_take(backup, slot).await {
                // The lease of the instant identity expired, for example in an
                // outage, or a participant did not acknowledge its wound. The
                // marks of that identity have no effect, so the backup marks
                // again with a new identity. Each new mark is a CAS, which
                // fences the direct commits of the old participants, and finds
                // the locks of their locked commits.
                Err(TransError::Wounded) if attempts < INSTANT_ATTEMPTS => {}
                result => return result,
            }
        }
    }

    /// Marks each object and commits a new instant identity: the backup
    /// instant. Returns the identities of the marks and the time from the
    /// first mark to the instant. `slot` holds the instant identity while it
    /// has no final status.
    async fn try_take(
        &self,
        backup: &RunningBackup,
        slot: &Mutex<Option<TxId>>,
    ) -> Result<(MarkIds, Duration), TransError> {
        let instant = TxId::new_at(rt::WallTime::now());
        *slot.lock().unwrap() = Some(instant);
        let ids = MarkIds {
            kind: MarkKind::Backup,
            instant,
            copy: *backup.copy(),
        };
        // The record names the copy identity, so GC keeps it while marks can
        // name it, and writers can read its status.
        let recovery = TxRecoveryManifest {
            copy_identity: Some(ids.copy),
            ..TxRecoveryManifest::default()
        };
        self.monitor.begin_persisted_tx(&instant, recovery).await?;
        let first_mark = rt::Instant::now();
        let ready = async {
            backup.open(instant).await?;
            self.mark_all(&ids).await?;
            self.stop_participants(backup).await
        };
        if let Err(error) = ready.await {
            abort(&self.monitor, &instant).await;
            *slot.lock().unwrap() = None;
            return Err(error);
        }
        let _commit = probe::time!("backup.commit");
        let committed = self.monitor.finish_persisted_tx(&instant).await;
        if committed.is_err() {
            abort(&self.monitor, &instant).await;
        }
        *slot.lock().unwrap() = None;
        match committed? {
            TxFinalStatus::Committed => {
                backup.forget_replaced().await;
                Ok((ids, first_mark.elapsed()))
            }
            TxFinalStatus::Aborted => Err(TransError::Wounded),
        }
    }

    /// Lets no further participant join `backup`, wounds each one that joined,
    /// and waits until all of them acknowledge. After that, no commit with a
    /// permit is in flight (ADR-132, ADR-134). Returns
    /// [`TransError::Wounded`] if one does not acknowledge in time.
    async fn stop_participants(&self, backup: &RunningBackup) -> Result<(), TransError> {
        let _stop = probe::time!("backup.participants");
        let participants = backup.close().await?;
        map_all_bounded(participants, self.parallelism, |participant| async move {
            self.stop_participant(&participant).await
        })
        .await
        .into_iter()
        .collect()
    }

    /// Wounds `participant` and waits until it acknowledges, for at most one
    /// pending timeout: a longer silence is the same as an expired lease.
    async fn stop_participant(&self, participant: &TxId) -> Result<(), TransError> {
        let started = rt::Instant::now();
        let timeout = self.monitor.protocol_timing().pending_timeout();
        // Every commit on a marked object waits for this answer, so the
        // interval does not grow.
        let poll = ACKNOWLEDGEMENT_POLL.min(timeout / 8);
        loop {
            // A wound of a wounded identity changes nothing. A transient error
            // uses only a part of the time.
            let status = match self.monitor.preempt_tx(participant).await {
                Ok(_) => {
                    let read = self.tx_records.commit_status_at(participant, self.fresh());
                    read.await.ok().and_then(|status| status.status())
                }
                Err(_) => None,
            };
            // Only the owner writes this status, after its last CAS (ADR-059).
            if status == Some(TxCommitStatus::Aborted) {
                return Ok(());
            }
            if started.elapsed() >= timeout {
                tracing::debug!(
                    target: "glassdb::backup",
                    %participant,
                    "a backup participant did not acknowledge"
                );
                return Err(TransError::Wounded);
            }
            rt::sleep(poll).await;
        }
    }

    /// Puts the marks of `ids` on each collection record, parents first, and
    /// then on each leaf.
    async fn mark_all(&self, ids: &MarkIds) -> Result<(), TransError> {
        let records = probe::time!("backup.records");
        let collections = self.mark_records(ids).await?;
        drop(records);
        let _leaves = probe::time!("backup.leaves");
        let mut paths = Vec::new();
        for collection in &collections {
            paths.push(ObjectPath::tree_node(collection, None));
            // Proof: publication and lifecycle (created before seen, nodes
            // outlive links). A node that the listing does not show is new:
            // the mark of the node that links it finds it.
            let nodes = self
                .retry_step(|| async move { Ok(self.nodes.list_node_ids(collection).await?) })
                .await?;
            for node in nodes {
                paths.push(ObjectPath::tree_node(collection, Some(&node)));
            }
        }
        let mut seen: BTreeSet<ObjectPath> = paths.iter().cloned().collect();
        // A split that the listing does not show links its new node from a
        // node that the listing shows, or from another new node.
        while !paths.is_empty() {
            let linked = map_all_bounded(paths, self.parallelism, |path| async move {
                let _leaf = probe::time!("backup.leaf");
                self.retry_step(|| self.mark_leaf(&path, ids)).await
            })
            .await;
            paths = Vec::new();
            for linked in linked {
                for path in linked? {
                    if seen.insert(path.clone()) {
                        paths.push(path);
                    }
                }
            }
        }
        Ok(())
    }

    /// Marks the node at `path`, and returns the nodes that it links. It waits
    /// for each writer that held a lock on the leaf when the mark landed. Such
    /// a writer does not know of the mark, so without this wait it can commit
    /// after the instant, and count as before it (ADR-134).
    async fn mark_leaf(
        &self,
        path: &ObjectPath,
        ids: &MarkIds,
    ) -> Result<Vec<ObjectPath>, TransError> {
        let Some(node) = self.leaf_marker.mark_node(path, ids).await? else {
            return Ok(Vec::new());
        };
        for writer in &key_writers(&node) {
            // The wait wounds a writer whose lease expired.
            self.monitor.await_tx_final(writer).await?;
        }
        Ok(linked_nodes(path, &node))
    }

    /// Marks the record of each collection, one level of the hierarchy at a
    /// time, parents first. Returns the collections.
    async fn mark_records(&self, ids: &MarkIds) -> Result<Vec<CollectionAddress>, TransError> {
        let root = CollectionAddress::from_db_prefix(self.db_prefix.clone(), CollectionId::root());
        let mut level = vec![root];
        let mut collections = Vec::new();
        while !level.is_empty() {
            let children = map_all_bounded(level.clone(), self.parallelism, |address| async move {
                self.retry_step(|| self.record_marker.mark(&address, ids))
                    .await
            })
            .await;
            let mut next = Vec::new();
            for children in children {
                next.extend(
                    children?.into_iter().map(|child| {
                        CollectionAddress::from_db_prefix(self.db_prefix.clone(), child)
                    }),
                );
            }
            collections.extend(level);
            level = next;
        }
        Ok(collections)
    }

    /// Runs the idempotent `step`, and again while the backend is unavailable.
    async fn retry_step<T, F>(&self, step: impl Fn() -> F) -> Result<T, TransError>
    where
        F: Future<Output = Result<T, TransError>>,
    {
        let mut backoff = self.retry.backoff();
        for _ in 1..STEP_ATTEMPTS {
            match step().await {
                Err(TransError::Storage(StorageError::Unavailable(_))) => {
                    rt::sleep(backoff.next_delay()).await;
                }
                result => return result,
            }
        }
        step().await
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (an acknowledgement of a participant).
        Requirement::after(self.timeline.currentness_barrier())
    }
}

/// Returns the writers that hold a key lock of `node`. One that locked its keys
/// before a mark does not know of the mark.
fn key_writers(node: &Node) -> BTreeSet<TxId> {
    node.as_leaf()
        .into_iter()
        .flat_map(|leaf| leaf.entries())
        .filter(|entry| matches!(entry.lock_type(), LockType::Write | LockType::Create))
        .flat_map(|entry| entry.lock_holders().iter().copied())
        .collect()
}
