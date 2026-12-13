//! Admission and departure of topology participants (ADR-049).

use std::future::ready;

use glassdb_concurr::RetrySchedule;
use glassdb_data::{CollectionAddress, NodeId, TxId};
use glassdb_storage::transaction::{TxCommitStatus, TxLock};
use glassdb_storage::{
    CasRetries, CollectionRecord, CollectionStore, Converged, Decision, Fenced, Requirement,
    Timeline,
};

use crate::error::TransError;
use crate::monitor::{Monitor, OwnerOperation, TxRecoveryManifest};

/// Adds and removes the topology participants of collection records.
#[derive(Clone)]
pub(crate) struct TopologyMembership {
    records: CollectionStore,
    mon: Monitor,
    timeline: Timeline,
    // Paces collection-record CAS retries. Transaction-status polling remains
    // entirely owned by Monitor.
    retry: RetrySchedule,
}

impl TopologyMembership {
    pub(crate) fn new(
        records: CollectionStore,
        mon: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
    ) -> Self {
        Self {
            records,
            mon,
            timeline,
            retry,
        }
    }

    /// Opens the owner operation of the owned participant `id` for one attempt
    /// of its change, before the attempt publishes `id` anywhere. While the
    /// operation is open, a wound of `id` stays pinned. The attempt settles
    /// the operation as complete when no write of `id` can still land, and as
    /// unresolved otherwise, so that the abort of `id` stays pinned (ADR-059,
    /// ADR-106).
    pub(super) fn begin_attempt(&self, id: &TxId) -> Result<OwnerOperation, TransError> {
        self.mon.begin_owner_operation(id)
    }

    /// Persists the recovery manifest of a topology participant, whose
    /// change gates the node `source` of `collection` (ADR-117).
    pub(super) async fn begin(
        &self,
        collection: &CollectionAddress,
        source: Option<&NodeId>,
        id: &TxId,
    ) -> Result<(), TransError> {
        self.mon
            .begin_persisted_tx(
                id,
                TxRecoveryManifest {
                    locks: vec![
                        TxLock::TopologyParticipant {
                            collection: collection.clone(),
                        },
                        TxLock::StructuralGate {
                            collection: collection.clone(),
                            node: source.copied(),
                        },
                    ],
                    ..TxRecoveryManifest::default()
                },
            )
            .await
    }

    /// Admits the identities of `participants` as topology participants of
    /// `collection`, with one CAS for all of them. Each participant joins
    /// under its owner operation, so that a wound during the CAS stays pinned
    /// (ADR-059, ADR-106).
    pub(super) async fn join(
        &self,
        collection: &CollectionAddress,
        participants: &[&OwnerOperation],
    ) -> Result<(), TransError> {
        let ids: Vec<TxId> = participants.iter().map(|owner| *owner.id()).collect();
        let ids = &ids[..];
        let decide = |mut record: CollectionRecord, _| async move {
            // Proof: shared local knowledge (same cache, one
            // acquisition, final before foreign removal). An admitted
            // participant is the admission of this change. A new
            // admission needs the CAS below.
            let missing: Vec<TxId> = ids
                .iter()
                .filter(|id| {
                    !record
                        .topology_participants()
                        .any(|admitted| admitted == *id)
                })
                .copied()
                .collect();
            if missing.is_empty() {
                return Ok(Decision::Done(()));
            }
            if let Some(holder) = record.topology_freeze().copied() {
                return match self.mon.tx_status(&holder).await? {
                    // The CAS on the record checks that the freeze is
                    // current, so a blind wound holds no committed
                    // effect here.
                    TxCommitStatus::Aborted
                    | TxCommitStatus::Wounded
                    | TxCommitStatus::BlindWounded => {
                        record.remove_topology_freeze(&holder);
                        Ok(Decision::Advance(record))
                    }
                    TxCommitStatus::Committed => Err(TransError::StaleCollection),
                    TxCommitStatus::Pending => Err(TransError::Retry),
                };
            }
            if let Some(holder) = record.backup_freeze().copied() {
                // A backup freeze changes no binding, so any final status
                // releases it (ADR-122).
                if !self.mon.tx_status(&holder).await?.is_final() {
                    return Err(TransError::Retry);
                }
                record.remove_backup_freeze(&holder);
                return Ok(Decision::Advance(record));
            }
            for id in missing {
                if !record.add_topology_participant(id) {
                    return Err(TransError::Retry);
                }
            }
            Ok::<_, TransError>(Decision::Write(record, ()))
        };
        let converge = |proof| async move {
            // A join adds a holder, so its owner must know whether it can
            // still land (ADR-106).
            match self
                .records
                .converge(
                    collection,
                    proof,
                    CasRetries::Unbounded(self.retry),
                    &decide,
                )
                .await?
            {
                Fenced::Converged(converged) => Ok(converged),
                Fenced::InDoubt => Err(TransError::MutationInDoubt(format!(
                    "topology join on {collection:?}"
                ))),
            }
        };
        let mut joined = converge(Requirement::ANY).await?;
        if matches!(joined, Converged::Missing) {
            // Barrier: fresh state (a missing record can be a cached
            // absence). Only a bounded absence reports a dropped collection.
            joined = converge(Requirement::after(self.timeline.currentness_barrier())).await?;
        }
        match joined {
            Converged::Written { .. } | Converged::Done(()) => Ok(()),
            Converged::Missing => Err(TransError::StaleCollection),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    /// Removes participants whose structural intents have settled, with one
    /// CAS for all of them.
    ///
    /// Returns whether a removal CAS applied. A record without any of the
    /// participants, or a missing record, must satisfy `requirement`. Local
    /// admission or topology-freeze evidence permits `ANY`.
    pub(crate) async fn leave(
        &self,
        collection: &CollectionAddress,
        ids: &[TxId],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let left = self
            .records
            .converge(
                collection,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut record, _| {
                    let mut removed = false;
                    for id in ids {
                        removed |= record.remove_topology_participant(id);
                    }
                    ready(Ok::<_, TransError>(if removed {
                        Decision::Write(record, ())
                    } else {
                        Decision::Done(())
                    }))
                },
            )
            .await?
            .or_unavailable()?;
        match left {
            Converged::Written { .. } => Ok(true),
            Converged::Done(()) | Converged::Missing => Ok(false),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    /// Aborts `id`, whose join can still land. Its attempt left its owner
    /// operation unresolved, so the abort stays pinned (ADR-106). GC then
    /// keeps its record, so a late join cannot leave a participant without
    /// one.
    pub(super) async fn abandon_in_doubt(&self, id: &TxId) {
        if let Err(e) = self.mon.abort_owned_tx(id).await {
            tracing::debug!(
                target: "glassdb::restructurer",
                participant = %id,
                error = %e,
                "abandoning topology participant failed"
            );
        }
    }

    /// Gives a topology participant its final status, so that recovery does
    /// not treat it as in-flight work. If a peer wounded the participant, this
    /// acknowledges the wound, so that GC can delete the record (ADR-059). If
    /// the final write fails, the participant hands `id` to the owner abort,
    /// as a transaction does.
    pub(super) async fn finalize(&self, id: &TxId) {
        let Err(error) = self.mon.finish_persisted_tx(id).await else {
            return;
        };
        tracing::debug!(
            target: "glassdb::restructurer",
            participant = %id,
            error = %error,
            "finalizing topology participant failed"
        );
        if let Err(error) = self.mon.abort_owned_tx(id).await {
            tracing::debug!(
                target: "glassdb::restructurer",
                participant = %id,
                error = %error,
                "aborting topology participant failed"
            );
        }
    }
}
