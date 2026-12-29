use glassdb_backend::memory::MemoryBackend;
use glassdb_storage::transaction::{TxCommitStatus, TxRecord};
use glassdb_storage::{BackupRegistryStore, Requirement};

use std::collections::BTreeSet;

use super::*;
use crate::engine::{AssemblyFixture, EngineConfig};

fn db() -> DbPrefix {
    DbPrefix::try_from("db").unwrap()
}

fn id(byte: u8) -> TxId {
    TxId::from_bytes([byte; 16])
}

// After its instant commits, a backup removes from the registry each other
// backup that ended, because its marks replaced theirs. A backup that is
// still pending, for example one that started at the same time, stays listed:
// its copy can still run, and its marks can still have an effect (ADR-126).
#[tokio::test]
async fn an_instant_keeps_the_pending_backups_listed() {
    let config = EngineConfig::default();
    let fixture = AssemblyFixture::new(Arc::new(MemoryBackend::new()), db(), &config);
    let (ended, pending, current) = (id(1), id(2), id(3));
    for (copy, status) in [
        (ended, TxCommitStatus::Aborted),
        (pending, TxCommitStatus::Pending),
        (current, TxCommitStatus::Pending),
    ] {
        let mut record = TxRecord::new(copy, status);
        record.timestamp = Some(rt::WallTime::now());
        fixture.tx_records.set(&record).await.unwrap();
    }
    let registry = BackupRegistryStore::new(fixture.objects.clone());
    for copy in [ended, pending, current] {
        registry
            .change(&db(), |listed| listed.add(copy))
            .await
            .unwrap();
    }

    fixture.listed_backups.forget_replaced(&current).await;

    let listed: BTreeSet<TxId> = registry
        .read(
            &db(),
            Requirement::after(fixture.timeline.currentness_barrier()),
        )
        .await
        .unwrap()
        .copy_identities()
        .copied()
        .collect();
    assert_eq!(listed, BTreeSet::from([pending, current]));
}
