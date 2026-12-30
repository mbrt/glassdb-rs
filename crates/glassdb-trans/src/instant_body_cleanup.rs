//! The deletion of the instant bodies that no backup or snapshot needs
//! (ADR-126, ADR-133).

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use glassdb_concurr::map_all_bounded;
use glassdb_data::{DbPrefix, ObjectPath, TxId};
use glassdb_storage::transaction::TxRecordStore;
use glassdb_storage::{InstantBodyStore, Requirement, StorageError, Timeline};

use crate::error::TransError;
use crate::monitor::Monitor;

/// Deletes the instant bodies that ended backups and snapshots leave.
#[derive(Clone)]
pub(crate) struct InstantBodyCleanup {
    db_prefix: DbPrefix,
    bodies: InstantBodyStore,
    tx_records: TxRecordStore,
    monitor: Monitor,
    timeline: Timeline,
    parallelism: NonZeroUsize,
}

impl InstantBodyCleanup {
    pub(crate) fn new(
        db_prefix: DbPrefix,
        bodies: InstantBodyStore,
        tx_records: TxRecordStore,
        monitor: Monitor,
        timeline: Timeline,
        parallelism: NonZeroUsize,
    ) -> Self {
        Self {
            db_prefix,
            bodies,
            tx_records,
            monitor,
            timeline,
            parallelism,
        }
    }

    /// Deletes each instant body of the database whose backup or snapshot
    /// ended. Returns the number of bodies that it deleted.
    ///
    /// A copy identity does not come back from a final status, so nothing reads
    /// a body after that. A late create can still leave a body for a later call.
    pub(crate) async fn delete_ended(&self) -> Result<usize, TransError> {
        let store = &self.bodies;
        let prefix = ObjectPath::instant_bodies_prefix(&self.db_prefix);
        let mut cursor = None;
        let mut deleted = 0;
        loop {
            let page = store.list(&prefix, cursor.as_ref()).await?;
            let mut by_instant: BTreeMap<TxId, Vec<ObjectPath>> = BTreeMap::new();
            for path in page.paths {
                if let ObjectPath::InstantBody { instant, .. } = &path {
                    by_instant.entry(*instant).or_default().push(path);
                }
            }
            let ended = map_all_bounded(
                by_instant,
                self.parallelism,
                |(instant, paths)| async move {
                    let ended = self.has_ended(&instant).await?;
                    Ok::<_, TransError>(if ended { paths } else { Vec::new() })
                },
            )
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
            let paths: Vec<_> = ended.into_iter().flatten().collect();
            deleted += paths.len();
            let fresh = self.fresh();
            map_all_bounded(paths, self.parallelism, |path| store.delete(path, fresh))
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?;
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(deleted),
            }
        }
    }

    /// Reports whether the backup or snapshot of the instant identity `instant`
    /// ended.
    async fn has_ended(&self, instant: &TxId) -> Result<bool, TransError> {
        let record = match self.tx_records.get_at(instant, self.fresh()).await {
            Ok(record) => record,
            // GC keeps the record until the copy identity has a final status.
            Err(StorageError::NotFound) => return Ok(true),
            Err(error) => return Err(error.into()),
        };
        match record.value().and_then(|record| record.copy_identity) {
            Some(copy) => Ok(self.monitor.persisted_status(&copy).await?.is_final()),
            // A peer wounded the identity after GC reclaimed its record.
            None => Ok(true),
        }
    }

    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a record that another instance changed, or a
        // body that this instance saw absent).
        Requirement::after(self.timeline.currentness_barrier())
    }
}
