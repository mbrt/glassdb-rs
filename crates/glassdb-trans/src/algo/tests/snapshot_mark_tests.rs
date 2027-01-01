//! Commits on objects with the mark of a snapshot (ADR-133).

use glassdb_storage::{InstantMark, MarkIds, MarkKind};

use super::*;

/// A time in which each commit that does not wait for a snapshot ends.
const SOON: Duration = Duration::from_secs(5);

/// The snapshot of a peer that marked an object, and did not take its instant.
struct PendingSnapshot {
    peer: Tctx,
    ids: MarkIds,
}

impl PendingSnapshot {
    async fn begin(backend: &Arc<dyn Backend>) -> Self {
        let (_, peer) = new_algo_from_backend(backend.clone()).await;
        let now = rt::WallTime::now();
        let ids = MarkIds {
            kind: MarkKind::Snapshot,
            instant: TxId::new_at(now),
            copy: TxId::new_at(now),
        };
        for id in [ids.copy, ids.instant] {
            let recovery = TxRecoveryManifest {
                copy_identity: Some(ids.copy),
                ..TxRecoveryManifest::default()
            };
            peer.tmon.begin_persisted_tx(&id, recovery).await.unwrap();
        }
        Self { peer, ids }
    }

    fn fresh(&self) -> Requirement {
        Requirement::after(self.peer.timeline.currentness_barrier())
    }

    async fn mark_root(&self) {
        let nodes = &self.peer.nodes;
        let (mut root, observed) = nodes
            .load_root(&test_collection(), self.fresh())
            .await
            .unwrap();
        let mark = InstantMark::new(self.ids);
        assert!(root.locks_mut().marks_mut().install(mark));
        let stored = nodes.store_node_at(observed.path(), &root, &observed).await;
        assert!(stored.unwrap().is_some());
    }

    async fn mark_record(&self, collection: &CollectionAddress) {
        let records = &self.peer.records;
        let (mut record, observed) = records.load_record(collection, self.fresh()).await.unwrap();
        assert!(record.marks_mut().install(InstantMark::new(self.ids)));
        let stored = records.store_record(&record, &observed).await;
        assert!(stored.unwrap());
    }

    async fn finish(&self, id: &TxId) {
        self.peer.tmon.finish_persisted_tx(id).await.unwrap();
    }

    /// Returns the stored status of the instant identity.
    async fn instant_status(&self) -> Option<TxCommitStatus> {
        let records = &self.peer.tx_records;
        let status = records.commit_status_at(&self.ids.instant, self.fresh());
        status.await.unwrap().status()
    }

    /// Returns the instants that the committed transaction `id` is after.
    async fn after_instants(&self, id: &TxId) -> Vec<TxId> {
        let record = self.peer.tx_records.get_at(id, self.fresh()).await.unwrap();
        record.value().unwrap().after_instants.clone()
    }
}

fn put() -> AccessSet {
    AccessSet::new(Vec::new(), vec![wa(&logical_key(b"k"), b"v")], Vec::new())
}

fn child() -> CollectionAddress {
    CollectionAddress::new(TEST_DB, CollectionId::from_bytes([3; 16]))
}

/// Creates or drops the collection [`child`].
fn change(op: CollectionOp) -> CatalogAccesses {
    CatalogAccesses {
        changes: vec![CollectionChange {
            parent: test_collection(),
            name: CollectionName::new("child").unwrap(),
            collection: child(),
            expected: (op == CollectionOp::Drop).then(|| child().id()),
            op,
        }],
        ..CatalogAccesses::default()
    }
}

// The snapshot can wait for a lock of the commit, so a commit with a higher
// priority must not wait for its instant.
#[tokio::test(start_paused = true)]
async fn an_older_commit_wounds_a_pending_snapshot() {
    let (tm, tctx) = new_algo().await;
    let mut tx = begin_accesses(&tm, put());
    rt::sleep(Duration::from_secs(1)).await;
    let snapshot = PendingSnapshot::begin(&tctx.backend).await;
    snapshot.mark_root().await;

    rt::timeout(SOON, tm.commit(&mut tx))
        .await
        .expect("the commit does not wait")
        .unwrap();
    tm.end(&mut tx).await.unwrap();

    assert_eq!(
        snapshot.instant_status().await,
        Some(TxCommitStatus::Wounded)
    );
    assert!(snapshot.after_instants(tx.id()).await.is_empty());
}

// A commit never lands before the instant of a snapshot that it found pending.
// It lands after the instant, and keeps the instant body until the snapshot
// ends.
#[tokio::test(start_paused = true)]
async fn a_younger_commit_waits_for_the_instant_of_a_snapshot() {
    let (tm, tctx) = new_algo().await;
    let snapshot = PendingSnapshot::begin(&tctx.backend).await;
    snapshot.mark_root().await;
    rt::sleep(Duration::from_secs(1)).await;
    let mut tx = begin_accesses(&tm, put());
    {
        let mut commit = std::pin::pin!(tm.commit(&mut tx));
        assert!(rt::timeout(SOON, &mut commit).await.is_err());
        snapshot.finish(&snapshot.ids.instant).await;
        rt::timeout(SOON, commit)
            .await
            .expect("the commit lands after the instant")
            .unwrap();
    }
    tm.end(&mut tx).await.unwrap();
    assert_eq!(
        snapshot.after_instants(tx.id()).await,
        [snapshot.ids.instant]
    );

    let parallelism = std::num::NonZeroUsize::MIN;
    let report = tctx.gc.collect(parallelism).await.unwrap();
    assert_eq!((report.failed, report.instant_bodies), (0, 0));
    snapshot.finish(&snapshot.ids.copy).await;
    let report = tctx.gc.collect(parallelism).await.unwrap();
    assert_eq!((report.failed, report.instant_bodies), (0, 1));
}

// A snapshot of a collection does not mark the record of the parent, so the
// drop must find the mark on the record of the dropped collection.
#[tokio::test(start_paused = true)]
async fn a_drop_waits_for_the_snapshot_of_the_dropped_collection() {
    let (tm, tctx) = new_algo().await;
    let dropped = child();
    let mut create = tm.begin(AccessSet::default(), change(CollectionOp::Create));
    tm.commit(&mut create).await.unwrap();
    tm.end(&mut create).await.unwrap();

    let snapshot = PendingSnapshot::begin(&tctx.backend).await;
    snapshot.mark_record(&dropped).await;
    rt::sleep(Duration::from_secs(1)).await;
    let mut drop = tm.begin(AccessSet::default(), change(CollectionOp::Drop));
    {
        let mut commit = std::pin::pin!(tm.commit(&mut drop));
        assert!(rt::timeout(SOON, &mut commit).await.is_err());
        snapshot.finish(&snapshot.ids.instant).await;
        rt::timeout(SOON, commit)
            .await
            .expect("the drop lands after the instant")
            .unwrap();
    }
    assert_eq!(
        snapshot.after_instants(drop.id()).await,
        [snapshot.ids.instant]
    );
}

// The wait for one snapshot must not delay the wound of another one, which can
// wait for the locks of the commit.
#[tokio::test(start_paused = true)]
async fn a_commit_wounds_a_snapshot_while_it_waits_for_another() {
    let (tm, tctx) = new_algo().await;
    let older = PendingSnapshot::begin(&tctx.backend).await;
    rt::sleep(Duration::from_secs(1)).await;
    let mut tx = begin_accesses(&tm, put());
    rt::sleep(Duration::from_secs(1)).await;
    let younger = PendingSnapshot::begin(&tctx.backend).await;
    older.mark_root().await;
    younger.mark_root().await;

    assert!(rt::timeout(SOON, tm.commit(&mut tx)).await.is_err());

    assert_eq!(older.instant_status().await, Some(TxCommitStatus::Pending));
    assert_eq!(
        younger.instant_status().await,
        Some(TxCommitStatus::Wounded)
    );
}

// A snapshot shows only the objects that it marked, so a collection that is
// created after the mark of its parent does not get the mark.
#[tokio::test(start_paused = true)]
async fn a_created_collection_does_not_get_the_mark_of_a_snapshot() {
    let (tm, tctx) = new_algo().await;
    let snapshot = PendingSnapshot::begin(&tctx.backend).await;
    snapshot.mark_record(&test_collection()).await;
    snapshot.finish(&snapshot.ids.instant).await;

    let mut create = tm.begin(AccessSet::default(), change(CollectionOp::Create));
    tm.commit(&mut create).await.unwrap();

    let peer = &snapshot.peer;
    let (record, _) = peer
        .records
        .load_record(&child(), snapshot.fresh())
        .await
        .unwrap();
    assert!(record.marks().is_empty());
    let (root, _) = peer
        .nodes
        .load_root(&child(), snapshot.fresh())
        .await
        .unwrap();
    assert!(root.locks().marks().is_empty());
}
