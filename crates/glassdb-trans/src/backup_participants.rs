//! How a database instance takes part in a backup, so that its direct commits
//! stay direct before the backup instant (ADR-132).
//!
//! An instance that meets the mark of a pending instant identity joins it with
//! a backup participant: a transaction identity that the backup registry
//! lists. While the participant is open, each direct commit on a marked leaf
//! holds a [`DirectPermit`]. Before its instant, the backup wounds each
//! participant and waits until it acknowledges the wound. The participant
//! acknowledges only when no leaf CAS of a permit can still land. So each of
//! these direct commits lands before the instant.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures::FutureExt;
use glassdb_concurr::{Background, RetrySchedule, StopSignal, map_all_bounded, rt};
use glassdb_data::{ObjectPath, TxId};
use glassdb_storage::{Requirement, StorageError, Timeline};
use tokio::sync::Notify;

use crate::backup_marks::{BackupMarks, MarkState};
use crate::error::TransError;
use crate::leaf_coord::LeafCoordinator;
use crate::listed_backups::{ListedBackups, MarkIds};
use crate::monitor::{Monitor, OwnerOperation, TxRecoveryManifest};

/// The longest time between two checks of a participant for the wound of its
/// backup. All direct commits on marked leaves take the locked commit from the
/// first check that finds the wound until the instant, so a longer time
/// extends that slow period. Each check costs two reads, and only while a
/// backup marks.
const MAX_WOUND_POLL: Duration = Duration::from_millis(200);

/// The attempts to fence a leaf before the participant gives up, and leaves
/// the wound unacknowledged. A few attempts cover a short backend failure.
const FENCE_ATTEMPTS: u32 = 8;

/// The backup participants of one database instance.
#[derive(Clone)]
pub(crate) struct BackupParticipants {
    inner: Arc<Inner>,
}

struct Inner {
    marks: BackupMarks,
    backups: ListedBackups,
    coord: LeafCoordinator,
    monitor: Monitor,
    timeline: Timeline,
    background: Option<Weak<Background>>,
    retry: RetrySchedule,
    parallelism: NonZeroUsize,
    /// The part of this instance in each instant identity that it met.
    parts: Mutex<BTreeMap<TxId, Part>>,
}

/// The part of this database instance in one instant identity.
enum Part {
    /// Direct commits get no permit: the participant did not join yet, could
    /// not join, or stopped.
    Outside,
    /// The participant is open.
    Open(Arc<Permits>),
}

/// The permits of one participant.
#[derive(Default)]
struct Permits {
    state: Mutex<PermitState>,
    ended: Notify,
}

#[derive(Default)]
struct PermitState {
    active: usize,
    /// The leaves of the permits that ended while their CAS could still land.
    unfenced: BTreeSet<ObjectPath>,
}

impl Permits {
    fn begin(self: &Arc<Self>, instant: TxId, leaf: ObjectPath) -> DirectPermit {
        self.state.lock().unwrap().active += 1;
        DirectPermit {
            permits: self.clone(),
            instant,
            leaf,
            settled: false,
        }
    }

    fn is_idle(&self) -> bool {
        self.state.lock().unwrap().active == 0
    }

    /// Waits until no permit is active.
    async fn idle(&self) {
        while !self.is_idle() {
            // Only the participant waits, and `Notify` keeps a notification
            // that comes before the wait.
            self.ended.notified().await;
        }
    }
}

/// Lets one direct commit land on a leaf with the mark of a pending instant
/// identity. The backup instant does not come before the permit ends.
#[must_use = "a dropped permit makes the participant fence its leaf"]
pub(crate) struct DirectPermit {
    permits: Arc<Permits>,
    instant: TxId,
    leaf: ObjectPath,
    settled: bool,
}

impl DirectPermit {
    /// The instant identity that the permit is for.
    pub(crate) fn instant(&self) -> &TxId {
        &self.instant
    }

    /// Ends the permit when no CAS of its direct commit can still land.
    pub(crate) fn settle(mut self) {
        self.settled = true;
    }
}

impl Drop for DirectPermit {
    fn drop(&mut self) {
        let mut state = self.permits.state.lock().unwrap();
        state.active -= 1;
        // A caller can drop its commit while the CAS is in flight.
        if !self.settled {
            state.unfenced.insert(self.leaf.clone());
        }
        drop(state);
        self.permits.ended.notify_one();
    }
}

impl BackupParticipants {
    /// Creates the participants of one database instance. Without
    /// `background`, the instance joins no backup.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        marks: BackupMarks,
        backups: ListedBackups,
        coord: LeafCoordinator,
        monitor: Monitor,
        timeline: Timeline,
        background: Option<Weak<Background>>,
        retry: RetrySchedule,
        parallelism: NonZeroUsize,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                marks,
                backups,
                coord,
                monitor,
                timeline,
                background,
                retry,
                parallelism,
                parts: Mutex::default(),
            }),
        }
    }

    /// Returns a permit for a direct commit on `leaf`, which has the mark
    /// `ids` of an instant identity with no known final status. Without an open
    /// participant, it returns `None`, and starts to join in the background if
    /// this instance did not try yet.
    pub(crate) fn permit(&self, ids: &MarkIds, leaf: &ObjectPath) -> Option<DirectPermit> {
        let mut parts = self.inner.parts.lock().unwrap();
        match parts.get(&ids.instant) {
            Some(Part::Open(permits)) => return Some(permits.begin(ids.instant, leaf.clone())),
            Some(Part::Outside) => return None,
            None => {}
        }
        let background = self.inner.background.as_ref()?.upgrade()?;
        // Nobody asks for a permit of an instant identity with a known final
        // status.
        parts.retain(|instant, _| self.inner.monitor.known_final_status(instant).is_none());
        parts.insert(ids.instant, Part::Outside);
        drop(parts);
        let (this, ids) = (self.clone(), *ids);
        // Clean-shutdown work, so that a backup does not mark again because an
        // instance closed.
        background.spawn_waited(|stop| async move { this.take_part(&ids, &stop).await }.boxed());
        None
    }

    /// Joins the instant identity of `ids`, and stays until its backup wounds
    /// the participant, the instant identity has a final status, or the
    /// database shuts down.
    async fn take_part(&self, ids: &MarkIds, stop: &StopSignal) {
        let mut backoff = self.inner.retry.backoff();
        while !stop.is_raised() {
            match self.join(ids).await {
                Ok(Some(operation)) => return self.stay(ids, operation, stop).await,
                Ok(None) => return,
                Err(error) => {
                    tracing::debug!(target: "glassdb::backup", %error, "joining a backup failed");
                    tokio::select! {
                        () = stop.raised() => {}
                        () = rt::sleep(backoff.next_delay()) => {}
                    }
                }
            }
        }
    }

    /// Creates a participant and adds it to the backup registry. Returns
    /// `None` if the backup accepts no participant for the instant identity.
    async fn join(&self, ids: &MarkIds) -> Result<Option<OwnerOperation>, TransError> {
        let inner = &self.inner;
        if inner.marks.refreshed(ids).await? != MarkState::Unknown
            || !inner.backups.accepts_participants(ids).await?
        {
            return Ok(None);
        }
        let participant = TxId::new_at(rt::WallTime::now());
        // The operation covers the whole time in which permits can exist.
        let operation = inner.monitor.begin_owner_operation(&participant)?;
        let joined = async {
            // The record names the copy identity, so GC keeps it until the
            // backup read the acknowledgement.
            let recovery = TxRecoveryManifest {
                backup_copy: Some(ids.copy),
                ..TxRecoveryManifest::default()
            };
            inner
                .monitor
                .begin_persisted_tx(&participant, recovery)
                .await?;
            inner.monitor.start_refresh_tx(&participant);
            inner.backups.add_participant(ids, participant).await
        };
        match joined.await {
            Ok(true) => Ok(Some(operation)),
            // The registry can list the participant after an error. It has no
            // permit, so its abort is an acknowledgement.
            failed => {
                operation.settle(false);
                self.abort(&participant).await;
                failed.map(|_| None)
            }
        }
    }

    /// Gives permits until the participant of `operation` must stop, and then
    /// acknowledges.
    async fn stay(&self, ids: &MarkIds, operation: OwnerOperation, stop: &StopSignal) {
        let inner = &self.inner;
        let participant = *operation.id();
        let permits = Arc::new(Permits::default());
        self.set_part(ids, Part::Open(permits.clone()));
        let poll = MAX_WOUND_POLL.min(inner.monitor.protocol_timing().pending_timeout() / 8);
        loop {
            tokio::select! {
                () = stop.raised() => break,
                () = rt::sleep(poll) => {}
            }
            // A failed read only delays the next check. The fences keep the
            // set of leaves short, and leave less work for the end.
            let (wounded, instant, _) = futures::join!(
                inner.monitor.is_wounded(&participant),
                inner.monitor.tx_status(&ids.instant),
                self.fence_leaves(&permits),
            );
            if matches!(wounded, Ok(true)) || instant.is_ok_and(|status| status.is_final()) {
                break;
            }
        }
        self.set_part(ids, Part::Outside);
        permits.idle().await;
        let quiescent = self.fence_leaves(&permits).await;
        operation.settle(!quiescent);
        self.abort(&participant).await;
    }

    fn set_part(&self, ids: &MarkIds, part: Part) {
        self.inner.parts.lock().unwrap().insert(ids.instant, part);
    }

    async fn abort(&self, participant: &TxId) {
        // The monitor retries a failed abort.
        if let Err(error) = self.inner.monitor.abort_owned_tx(participant).await {
            tracing::debug!(target: "glassdb::backup", %error, "abort of a participant failed");
        }
    }

    /// Fences each leaf that a permit left unfenced. Returns whether all of
    /// them are fenced. A leaf that is not fenced stays in the set.
    async fn fence_leaves(&self, permits: &Permits) -> bool {
        let leaves = std::mem::take(&mut permits.state.lock().unwrap().unfenced);
        let failed: Vec<_> = map_all_bounded(leaves, self.inner.parallelism, |leaf| async move {
            match self.fence(&leaf).await {
                Ok(()) => None,
                Err(error) => {
                    tracing::debug!(target: "glassdb::backup", %leaf, %error, "fence failed");
                    Some(leaf)
                }
            }
        })
        .await
        .into_iter()
        .flatten()
        .collect();
        let fenced = failed.is_empty();
        permits.state.lock().unwrap().unfenced.extend(failed);
        fenced
    }

    /// Changes the node sequence of `leaf`, so that no CAS that was sent before
    /// this call can land after it (ADR-105).
    async fn fence(&self, leaf: &ObjectPath) -> Result<(), TransError> {
        let inner = &self.inner;
        let mut backoff = inner.retry.backoff();
        for attempt in 1.. {
            // Barrier: fresh state (any CAS sent before this call). Each such
            // CAS expects this state or an older one, so a change of this
            // state fences it, also when another writer makes the change.
            let requirement = Requirement::after(inner.timeline.currentness_barrier());
            let fenced = inner
                .coord
                .run_alone(leaf, |owned| async move {
                    let owned = owned.reload(requirement).await?;
                    let node = owned.node().clone();
                    owned.publish(&node).await
                })
                .await;
            let error = match fenced {
                Ok(Some(Ok(_))) => return Ok(()),
                Ok(None) => return Err(TransError::other("the leaf coordinator shut down")),
                Ok(Some(Err(error))) => error,
                Err(TransError::Storage(error)) => error,
                Err(error) => return Err(error),
            };
            match error {
                // Proof: publication and lifecycle (one-way states, created
                // before seen). The CAS read a leaf at this path. A missing
                // object was deleted since, and a deleted node does not come
                // back. An index does not become a leaf again. So also a cached
                // state from before the barrier proves that the CAS cannot land.
                StorageError::NotFound | StorageError::Precondition => return Ok(()),
                error if attempt == FENCE_ATTEMPTS => return Err(error.into()),
                _ => rt::sleep(backoff.next_delay()).await,
            }
        }
        unreachable!("the loop ends with a return")
    }
}
