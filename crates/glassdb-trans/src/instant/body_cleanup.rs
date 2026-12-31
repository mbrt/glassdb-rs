//! The deletion of the instant bodies that no backup needs (ADR-126).

use std::num::NonZeroUsize;

use glassdb_concurr::map_all_bounded;
use glassdb_data::{DbPrefix, ObjectPath};
use glassdb_storage::{InstantBodyStore, Requirement, Timeline};

use crate::error::TransError;
use crate::listed_backups::ListedBackups;

/// Deletes the instant bodies that ended backups leave.
#[derive(Clone)]
pub(crate) struct InstantBodyCleanup {
    db_prefix: DbPrefix,
    bodies: InstantBodyStore,
    listed: ListedBackups,
    timeline: Timeline,
    parallelism: NonZeroUsize,
}

impl InstantBodyCleanup {
    pub(crate) fn new(
        db_prefix: DbPrefix,
        bodies: InstantBodyStore,
        listed: ListedBackups,
        timeline: Timeline,
        parallelism: NonZeroUsize,
    ) -> Self {
        Self {
            db_prefix,
            bodies,
            listed,
            timeline,
            parallelism,
        }
    }

    /// Deletes the instant bodies of the database, if no copy identity in the
    /// registry is pending. Returns the number of bodies that it deleted.
    ///
    /// It lists each page of bodies before it reads the registry. A backup
    /// that registers after the read creates its bodies after it, so the page
    /// does not have them.
    pub(crate) async fn delete_all(&self) -> Result<usize, TransError> {
        let store = &self.bodies;
        let prefix = ObjectPath::instant_bodies_prefix(&self.db_prefix);
        let mut cursor = None;
        let mut deleted = 0;
        loop {
            let page = store.list(&prefix, cursor.as_ref()).await?;
            if page.paths.is_empty() || self.listed.copy_in_progress().await? {
                return Ok(deleted);
            }
            deleted += page.paths.len();
            // Barrier: fresh state (a body that this instance saw absent).
            let fresh = Requirement::after(self.timeline.currentness_barrier());
            map_all_bounded(page.paths, self.parallelism, |path| {
                store.delete(path, fresh)
            })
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
