//! The deletion of the instant bodies that no backup or snapshot needs
//! (ADR-126, ADR-133).

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb_concurr::{map_all_bounded, rt};
use glassdb_data::{DbPrefix, ObjectPath, TxId};
use glassdb_storage::{InstantBodyStore, Requirement, Timeline};

use super::MarkRules;
use crate::error::TransError;

/// The shortest time between two passes of
/// [`InstantBodyCleanup::delete_ended_if_due`]. Leftover bodies are rare, and a
/// pass lists the bodies of all instants, also those of a running backup.
const PASS_INTERVAL: Duration = Duration::from_secs(60);

/// Deletes the instant bodies that ended backups and snapshots leave.
#[derive(Clone)]
pub(crate) struct InstantBodyCleanup {
    db_prefix: DbPrefix,
    bodies: InstantBodyStore,
    marks: MarkRules,
    timeline: Timeline,
    parallelism: NonZeroUsize,
    /// When the last pass over the bodies of all instants started.
    last_pass: Arc<Mutex<Option<rt::Instant>>>,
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
            last_pass: Arc::default(),
        }
    }

    /// Deletes the instant bodies of the instant identity `instant`, if its
    /// backup or snapshot ended.
    pub(crate) async fn delete_of(&self, instant: &TxId) -> Result<(), TransError> {
        let prefix = ObjectPath::instant_bodies_of(&self.db_prefix, instant);
        self.delete_ended_under(&prefix).await?;
        Ok(())
    }

    /// Does [`Self::delete_ended`], unless this instance started a pass in the
    /// last [`PASS_INTERVAL`].
    pub(crate) async fn delete_ended_if_due(&self) -> Result<(), TransError> {
        let last = *self.last_pass.lock().unwrap();
        if last.is_none_or(|last| last.elapsed() >= PASS_INTERVAL) {
            self.delete_ended().await?;
        }
        Ok(())
    }

    /// Deletes each instant body of the database whose backup or snapshot
    /// ended. Returns the number of bodies that it deleted.
    ///
    /// A copy identity does not come back from a final status, so nothing reads
    /// a body after that. A late create can still leave a body for a later call.
    pub(crate) async fn delete_ended(&self) -> Result<usize, TransError> {
        *self.last_pass.lock().unwrap() = Some(rt::Instant::now());
        self.delete_ended_under(&ObjectPath::instant_bodies_prefix(&self.db_prefix))
            .await
    }

    async fn delete_ended_under(&self, prefix: &str) -> Result<usize, TransError> {
        let store = &self.bodies;
        let mut cursor = None;
        let mut deleted = 0;
        loop {
            let page = store.list(prefix, cursor.as_ref()).await?;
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

#[cfg(test)]
mod tests {
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_data::{CollectionAddress, InstantObject};
    use glassdb_storage::{InstantBody, InstantLeaf, LeafBody};

    use super::*;
    use crate::engine::{AssemblyFixture, EngineConfig};

    // No instant has a record, so each of them ended.
    #[tokio::test(start_paused = true)]
    async fn a_pass_over_all_instants_runs_once_per_interval() {
        let prefix = DbPrefix::try_from("db").unwrap();
        let backend = Arc::new(MemoryBackend::new());
        let fixture = AssemblyFixture::new(backend, prefix.clone(), &EngineConfig::default());
        let foundation = &fixture;
        let bodies = InstantBodyStore::new(foundation.objects.clone());
        let cleanup = InstantBodyCleanup::new(
            prefix.clone(),
            bodies.clone(),
            foundation.marks.clone(),
            foundation.timeline.clone(),
            NonZeroUsize::MIN,
        );
        let (own, other) = (TxId::from_bytes([1; 16]), TxId::from_bytes([2; 16]));
        let create = |instant| {
            let path = ObjectPath::InstantBody {
                collection: CollectionAddress::root("db"),
                instant,
                object: InstantObject::Node(None),
                sequence: 0,
            };
            let leaf = InstantLeaf {
                high_key: None,
                right_sibling: None,
                leaf: LeafBody::from_entries([]),
            };
            bodies.create(path, InstantBody::Leaf(leaf))
        };
        let left = || async {
            let all = ObjectPath::instant_bodies_prefix(&prefix);
            bodies.list(&all, None).await.unwrap().paths.len()
        };

        create(own).await.unwrap();
        create(other).await.unwrap();
        cleanup.delete_of(&own).await.unwrap();
        assert_eq!(left().await, 1);
        cleanup.delete_ended_if_due().await.unwrap();
        assert_eq!(left().await, 0);

        create(other).await.unwrap();
        cleanup.delete_ended_if_due().await.unwrap();
        assert_eq!(left().await, 1);
        tokio::time::sleep(PASS_INTERVAL).await;
        cleanup.delete_ended_if_due().await.unwrap();
        assert_eq!(left().await, 0);
    }
}
