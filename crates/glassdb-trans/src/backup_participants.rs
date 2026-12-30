//! How a database instance takes part in a backup, so that each commit that is
//! before the backup instant also lands before it (ADR-132, ADR-134).
//!
//! An instance that meets the mark of a pending instant identity joins it with
//! a backup participant: a transaction identity that the backup registry
//! lists. While the participant is open, each commit on a marked object
//! holds a [`CommitPermit`]. Before its instant, the backup wounds each
//! participant and waits until it acknowledges the wound. The participant
//! acknowledges only when no commit of a permit can still land.
//!
//! Without an open participant, a direct commit takes the locked commit, and a
//! locked commit waits for the participant or for the instant.
//!
//! A snapshot accepts no participant (ADR-133). So a commit never lands before
//! the instant of a snapshot that it found pending: it waits for the instant,
//! or wounds the instant identity if it has priority over the snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures::FutureExt;
use glassdb_concurr::{Background, RetrySchedule, StopSignal, map_all_bounded, probe, rt};
use glassdb_data::{ObjectPath, TxId};
use glassdb_storage::{MarkIds, MarkKind, Requirement, StorageError, Timeline};
use tokio::sync::Notify;

use crate::error::TransError;
use crate::holder_wait::Reclaim;
use crate::leaf_coord::LeafCoordinator;
use crate::listed_backups::ListedBackups;
use crate::mark_rules::{MarkRules, MarkState};
use crate::monitor::{Monitor, OwnerOperation, TxRecoveryManifest};

/// The longest time between two checks of a participant for the wound of its
/// backup. The instances that found their wound commit nothing on marked
/// objects until the slowest instance found its own, so a longer time extends
/// that pause. Each check costs two reads, and only while a backup marks.
const MAX_WOUND_POLL: Duration = Duration::from_millis(200);

/// The time between two checks for the instant, after the participant stopped.
/// Commits on marked objects wait for it, so the interval does not grow.
const INSTANT_POLL: Duration = Duration::from_millis(50);

/// The attempts to fence a leaf before the participant gives up, and leaves
/// the wound unacknowledged. A few attempts cover a short backend failure.
const FENCE_ATTEMPTS: u32 = 8;

/// The backup participants of one database instance.
#[derive(Clone)]
pub(crate) struct BackupParticipants {
    inner: Arc<Inner>,
}

struct Inner {
    marks: MarkRules,
    backups: ListedBackups,
    coord: LeafCoordinator,
    monitor: Monitor,
    timeline: Timeline,
    background: Option<Weak<Background>>,
    retry: RetrySchedule,
    parallelism: NonZeroUsize,
    /// The part of this instance in each instant identity that it met.
    parts: Mutex<BTreeMap<TxId, Part>>,
    /// Tells the locked commits that wait that a part opened, or that an
    /// instant identity got a final status.
    changed: Notify,
}

/// The part of this database instance in one instant identity.
enum Part {
    /// Commits get no permit: the participant did not join yet, could not
    /// join, or stopped.
    Outside,
    /// The participant is open.
    Open(Arc<Permits>),
}

/// Where a locked commit is, relative to one instant.
pub(crate) enum Admitted {
    /// The backup or snapshot ended, so the commit takes no side of it.
    Unaffected,
    /// The commit is before the instant while it holds the permit.
    Before(CommitPermit),
    /// The instant came, and the commit is after it.
    After,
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
    /// The commits of the permits that ended while they could still land.
    unfenced: BTreeSet<PermittedCommit>,
}

/// The write that a commit with a permit lands with.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum PermittedCommit {
    /// The CAS of a direct commit on this leaf.
    Direct(ObjectPath),
    /// The committed record of this locked commit.
    Locked(TxId),
}

impl Permits {
    fn begin(self: &Arc<Self>, instant: TxId, commit: PermittedCommit) -> CommitPermit {
        self.state.lock().unwrap().active += 1;
        CommitPermit {
            permits: self.clone(),
            instant,
            commit: Some(commit),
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

/// Lets one commit land on objects with the mark of a pending instant identity.
/// The backup instant does not come before the permit ends.
#[must_use = "a dropped permit makes the participant fence its commit"]
pub(crate) struct CommitPermit {
    permits: Arc<Permits>,
    instant: TxId,
    /// The commit that can still land. Settled permits have none.
    commit: Option<PermittedCommit>,
}

impl CommitPermit {
    /// The instant identity that the permit is for.
    pub(crate) fn instant(&self) -> &TxId {
        &self.instant
    }

    /// Ends the permit when its commit landed, or cannot land any more.
    pub(crate) fn settle(mut self) {
        self.commit = None;
    }
}

impl Drop for CommitPermit {
    fn drop(&mut self) {
        let mut state = self.permits.state.lock().unwrap();
        state.active -= 1;
        // A caller can drop its commit while the write is in flight.
        state.unfenced.extend(self.commit.take());
        drop(state);
        self.permits.ended.notify_one();
    }
}

impl BackupParticipants {
    /// Creates the participants of one database instance. Without
    /// `background`, the instance joins no backup.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        marks: MarkRules,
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
                changed: Notify::new(),
            }),
        }
    }

    /// Returns a permit for a direct commit on `leaf`, which has the mark `ids`
    /// of an instant identity with no known final status. Without an open
    /// participant, it returns `None`, and starts to join in the background if
    /// this instance did not try yet.
    pub(crate) fn permit(&self, ids: &MarkIds, leaf: &ObjectPath) -> Option<CommitPermit> {
        self.permit_commit(ids, || PermittedCommit::Direct(leaf.clone()))
    }

    fn permit_commit(
        &self,
        ids: &MarkIds,
        commit: impl FnOnce() -> PermittedCommit,
    ) -> Option<CommitPermit> {
        let mut parts = self.inner.parts.lock().unwrap();
        match parts.get(&ids.instant) {
            Some(Part::Open(permits)) => return Some(permits.begin(ids.instant, commit())),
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

    /// Returns on which side of the instant of `ids` the locked commit `id` is,
    /// which holds all its locks.
    ///
    /// A commit before a pending instant gets a permit, so that it lands before
    /// it. Without an open participant, this waits until the participant of this
    /// instance joined, or until the instant identity has a final status. The
    /// backup closes its list of participants only after its last mark, so it
    /// never waits for the locks of the commit while the commit waits for the
    /// instant.
    ///
    /// A snapshot can wait for the locks of the commit, so the commit wounds
    /// the instant identity of a snapshot that it has priority over (ADR-133).
    pub(crate) async fn admit_locked(
        &self,
        ids: &MarkIds,
        id: &TxId,
    ) -> Result<Admitted, TransError> {
        let inner = &self.inner;
        let priority = inner.monitor.holder_wait().of(id);
        loop {
            let mut changed = pin!(inner.changed.notified());
            changed.as_mut().enable();
            match inner.marks.known(ids) {
                MarkState::Ended => return Ok(Admitted::Unaffected),
                MarkState::AfterInstant => return Ok(Admitted::After),
                MarkState::Unknown => {}
            }
            if let Some(permit) = self.permit_commit(ids, || PermittedCommit::Locked(*id)) {
                return Ok(Admitted::Before(permit));
            }
            match inner.marks.refreshed(ids).await? {
                MarkState::Ended => return Ok(Admitted::Unaffected),
                MarkState::AfterInstant => return Ok(Admitted::After),
                MarkState::Unknown => {}
            }
            // If the wound loses to the instant, the next check finds the
            // instant.
            if ids.kind == MarkKind::Snapshot
                && let Reclaim::Wounded = priority.wound(&ids.instant).await?
            {
                return Ok(Admitted::Unaffected);
            }
            probe::count!("instant.commit_wait");
            // The wait for the status also ends the wait if the other side
            // stopped:
            // it wounds the instant identity when its lease expires.
            tokio::select! {
                () = changed => {}
                ended = inner.monitor.await_tx_final(&ids.instant) => drop(ended?),
            }
        }
    }

    /// Joins the instant identity of `ids`, and stays until it has a final
    /// status or the database shuts down.
    async fn take_part(&self, ids: &MarkIds, stop: &StopSignal) {
        let mut backoff = self.inner.retry.backoff();
        while !stop.is_raised() {
            match self.join(ids).await {
                // A slow instance can lose the lease of its participant before
                // the backup closes the list. Then it joins again.
                Ok(Some(operation)) => self.stay(ids, operation, stop).await,
                Ok(None) => return self.watch_instant(ids, stop).await,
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

    /// Waits for the final status of the instant identity of `ids`, which
    /// accepts no participants, and tells the commits that wait for it. One
    /// reader for each instance can read more often than each of the commits.
    async fn watch_instant(&self, ids: &MarkIds, stop: &StopSignal) {
        let inner = &self.inner;
        // A failed read only delays the next check.
        while !matches!(inner.marks.refreshed(ids).await, Ok(state) if state != MarkState::Unknown)
        {
            tokio::select! {
                () = stop.raised() => return,
                () = rt::sleep(INSTANT_POLL) => {}
            }
        }
        inner.changed.notify_waiters();
    }

    /// Creates a participant and adds it to the backup registry. Returns
    /// `None` if the backup accepts no participant for the instant identity.
    async fn join(&self, ids: &MarkIds) -> Result<Option<OwnerOperation>, TransError> {
        let inner = &self.inner;
        if ids.kind == MarkKind::Snapshot
            || inner.marks.refreshed(ids).await? != MarkState::Unknown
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
                copy_identity: Some(ids.copy),
                ..TxRecoveryManifest::default()
            };
            inner
                .monitor
                .begin_persisted_tx(&participant, recovery)
                .await?;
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
            // set of commits short, and leave less work for the end.
            let (wounded, instant, _) = futures::join!(
                inner.monitor.is_wounded(&participant),
                inner.monitor.tx_status(&ids.instant),
                self.fence_commits(&permits),
            );
            if matches!(wounded, Ok(true)) || instant.is_ok_and(|status| status.is_final()) {
                break;
            }
        }
        self.set_part(ids, Part::Outside);
        permits.idle().await;
        let quiescent = self.fence_commits(&permits).await;
        operation.settle(!quiescent);
        self.abort(&participant).await;
    }

    fn set_part(&self, ids: &MarkIds, part: Part) {
        self.inner.parts.lock().unwrap().insert(ids.instant, part);
        self.inner.changed.notify_waiters();
    }

    async fn abort(&self, participant: &TxId) {
        // The monitor retries a failed abort.
        if let Err(error) = self.inner.monitor.abort_owned_tx(participant).await {
            tracing::debug!(target: "glassdb::backup", %error, "abort of a participant failed");
        }
    }

    /// Fences each commit that a permit left unfenced. Returns whether all of
    /// them are fenced. A commit that is not fenced stays in the set.
    async fn fence_commits(&self, permits: &Permits) -> bool {
        let commits = std::mem::take(&mut permits.state.lock().unwrap().unfenced);
        let failed: Vec<_> =
            map_all_bounded(commits, self.inner.parallelism, |commit| async move {
                let fenced = match &commit {
                    PermittedCommit::Direct(leaf) => self.fence_leaf(leaf).await,
                    // The final status stops each write of the committed record.
                    PermittedCommit::Locked(id) => {
                        self.inner.monitor.preempt_tx(id).await.map(drop)
                    }
                };
                match fenced {
                    Ok(()) => None,
                    Err(error) => {
                        tracing::debug!(target: "glassdb::backup", ?commit, %error, "fence failed");
                        Some(commit)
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
    async fn fence_leaf(&self, leaf: &ObjectPath) -> Result<(), TransError> {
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
