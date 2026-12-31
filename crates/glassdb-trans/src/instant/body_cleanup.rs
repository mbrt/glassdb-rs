//! The deletion of the instant bodies that no backup or snapshot needs
//! (ADR-126, ADR-133).

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use glassdb_concurr::map_all_bounded;
use glassdb_data::{DbPrefix, ObjectPath, TxId};
use glassdb_storage::{InstantBodyStore, Requirement, Timeline};

use super::MarkRules;
use crate::error::TransError;

/// Deletes the instant bodies that ended backups and snapshots leave.
#[derive(Clone)]
pub(crate) struct InstantBodyCleanup {
    db_prefix: DbPrefix,
    bodies: InstantBodyStore,
    marks: MarkRules,
    timeline: Timeline,
    parallelism: NonZeroUsize,
}

impl InstantBodyCleanup {
    pub(crate) fn new(
        db_prefix: DbPrefix,
        bodies: InstantBodyStore,
        marks: MarkRules,
        timeline: Timeline,
        parallelism: NonZeroUsize,
    ) -> Self {
        Self {
            db_prefix,
            bodies,
            marks,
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
                    let ended = self.marks.has_ended(&instant).await?;
                    Ok::<_, TransError>(if ended { paths } else { Vec::new() })
                },
            )
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
            let paths = ended.concat();
            deleted += paths.len();
            // Barrier: fresh state (a body that this instance saw absent).
            let fresh = Requirement::after(self.timeline.currentness_barrier());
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
}
