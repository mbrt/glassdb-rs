//! What the owner of a transaction identity did in this database instance, and
//! which abort-side transition it can prove (ADR-059).

use glassdb_storage::Observation;
use glassdb_storage::transaction::{TxCommitStatus, TxRecord};

use super::TxRecoveryManifest;
use crate::error::TransError;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RefreshState {
    NotStarted,
    Running,
    Stopped,
}

pub(super) struct TxStatusEntry {
    pub(super) status: TxCommitStatus,
    pub(super) last_observation: Option<Observation<TxRecord>>,
    pub(super) refresh_state: RefreshState,
    pub(super) recovery: TxRecoveryManifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum OwnerOperations {
    #[default]
    Internal,
    Guarded {
        active: usize,
        unresolved: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum OwnerAdmission {
    #[default]
    Open,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum CommitWrite {
    #[default]
    NotStarted,
    InFlight,
    Finished,
    /// Commit recovery proved that the commit did not land.
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct OwnerLifecycle {
    operations: OwnerOperations,
    pub(super) admission: OwnerAdmission,
    pub(super) commit_write: CommitWrite,
    /// A create of the committed record ended in doubt, so it can still land
    /// on an empty path. No later write can clear this. The owner then never
    /// acknowledges a wound, so GC keeps the record that fences the create
    /// (ADR-080). [`Self::pending_creates_may_land`] guards the pending
    /// record instead.
    commit_create_may_land: bool,
    /// The creates of the pending record that can still land on an empty
    /// path: sent and not answered yet, or ended in doubt. Only a create that
    /// landed or was rejected leaves the count. While it is not zero, the
    /// identity does not commit, so a late create cannot bring back the
    /// pending record of a committed identity (ADR-111).
    /// [`Self::commit_create_may_land`] guards the committed record instead.
    pub(super) pending_creates_may_land: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnerCloseReason {
    Preemption,
    OwnerAbort,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerRecordState {
    NotEngaged,
    Wounded,
    BlindWounded,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerRetirementProof {
    Internal,
    Guarded,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnerClosePlan {
    Transition(AbortTransition),
    PreserveCommit,
    AlreadyFinished,
}

impl OwnerLifecycle {
    pub(super) fn begin_operation(&mut self) -> Result<(), TransError> {
        if self.admission == OwnerAdmission::Closed {
            return Err(TransError::Wounded);
        }
        match &mut self.operations {
            OwnerOperations::Internal => {
                self.operations = OwnerOperations::Guarded {
                    active: 1,
                    unresolved: false,
                };
            }
            OwnerOperations::Guarded { active, .. } => *active += 1,
        }
        Ok(())
    }

    pub(super) fn finish_operation(&mut self, unresolved: bool) {
        let OwnerOperations::Guarded {
            active,
            unresolved: has_unresolved,
        } = &mut self.operations
        else {
            return;
        };
        debug_assert!(*active > 0, "owner operation finished more than once");
        *active = active.saturating_sub(1);
        *has_unresolved |= unresolved;
    }

    pub(super) fn begin_commit_write(&mut self) -> Result<(), TransError> {
        // A create of the pending record that can still land would land on
        // the empty path after GC deleted the committed record, and a wound of
        // it would state that this identity never committed (ADR-111).
        if self.admission == OwnerAdmission::Closed || self.pending_creates_may_land > 0 {
            return Err(TransError::AlreadyFinalized);
        }
        self.commit_write = CommitWrite::InFlight;
        Ok(())
    }

    pub(super) fn finish_commit_write(&mut self, create_may_land: bool, lost: bool) {
        debug_assert_eq!(
            self.commit_write,
            CommitWrite::InFlight,
            "commit write finished without a matching begin"
        );
        self.commit_write = if lost {
            CommitWrite::Lost
        } else {
            CommitWrite::Finished
        };
        self.commit_create_may_land |= create_may_land;
    }

    pub(super) fn close(
        &mut self,
        reason: OwnerCloseReason,
        record: OwnerRecordState,
    ) -> OwnerClosePlan {
        self.admission = OwnerAdmission::Closed;
        if reason == OwnerCloseReason::OwnerAbort && record == OwnerRecordState::NotEngaged {
            return OwnerClosePlan::AlreadyFinished;
        }

        let retirement = match self.operations {
            OwnerOperations::Internal => OwnerRetirementProof::Internal,
            OwnerOperations::Guarded {
                active: 0,
                unresolved: false,
            } => OwnerRetirementProof::Guarded,
            OwnerOperations::Guarded { .. } => OwnerRetirementProof::Unavailable,
        };
        let commit_write_started = self.commit_write != CommitWrite::NotStarted;
        let commit_write_fenced = match self.commit_write {
            CommitWrite::NotStarted => true,
            // GC can delete an acknowledged abort, and then a delayed create
            // lands on the empty path (ADR-059).
            _ if self.commit_create_may_land => false,
            CommitWrite::Lost => true,
            // A wound changes the revision that a conditional commit expects.
            // A create in flight is not fenced by a wound, but its owner
            // operation is still active or unresolved, so the retirement proof
            // already refuses an acknowledgement. A blind wound can follow a
            // landed commit whose record GC reclaimed, so only commit recovery
            // can prove that it fenced the commit (ADR-104).
            CommitWrite::InFlight | CommitWrite::Finished => record == OwnerRecordState::Wounded,
        };

        match reason {
            OwnerCloseReason::Preemption => {
                if record != OwnerRecordState::NotEngaged
                    && retirement == OwnerRetirementProof::Guarded
                    && commit_write_fenced
                    // Commit recovery can still read the record. If GC deletes
                    // an acknowledged abort first, a blind wound follows, and
                    // recovery takes it for a reclaimed commit (ADR-104). The
                    // owner acknowledges after the recovery ends.
                    && self.commit_write != CommitWrite::InFlight
                {
                    OwnerClosePlan::Transition(AbortTransition::Acknowledge)
                } else {
                    OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
                }
            }
            OwnerCloseReason::OwnerAbort
                if commit_write_started
                    && !matches!(
                        record,
                        OwnerRecordState::Wounded | OwnerRecordState::BlindWounded
                    ) =>
            {
                if retirement != OwnerRetirementProof::Unavailable {
                    OwnerClosePlan::PreserveCommit
                } else {
                    OwnerClosePlan::Transition(AbortTransition::WoundIfPresent)
                }
            }
            OwnerCloseReason::OwnerAbort => {
                if retirement != OwnerRetirementProof::Unavailable && commit_write_fenced {
                    OwnerClosePlan::Transition(AbortTransition::Acknowledge)
                } else {
                    OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
                }
            }
        }
    }

    /// Reports whether the owner can prove that no operation of the identity
    /// is active or can still publish an effect.
    fn is_quiescent(&self) -> bool {
        matches!(
            self.operations,
            OwnerOperations::Internal
                | OwnerOperations::Guarded {
                    active: 0,
                    unresolved: false,
                }
        )
    }

    pub(super) fn has_active_operations(&self) -> bool {
        matches!(
            self.operations,
            OwnerOperations::Guarded { active, .. } if active > 0
        )
    }
}

pub(super) struct OwnedTxRuntime {
    pub(super) record: Option<TxStatusEntry>,
    pub(super) lifecycle: OwnerLifecycle,
    /// An owner abort failed, and the `Monitor` retries it in the background
    /// (see [`Monitor::abort_owned_tx`]).
    pub(super) abort_retrying: bool,
}

impl OwnedTxRuntime {
    pub(super) fn new(record: Option<TxStatusEntry>) -> Self {
        Self {
            record,
            lifecycle: OwnerLifecycle::default(),
            abort_retrying: false,
        }
    }

    /// Reports whether the identity sent no record write, holds no recovery
    /// manifest, and has a retirement proof. Then a later wound of it can be
    /// acknowledged after its owner state is gone (ADR-059).
    pub(super) fn retires_without_record(&self) -> bool {
        let Some(record) = &self.record else {
            return false;
        };
        record.status == TxCommitStatus::Pending
            && record.last_observation.is_none()
            && record.refresh_state == RefreshState::NotStarted
            && record.recovery == TxRecoveryManifest::default()
            && self.lifecycle.commit_write == CommitWrite::NotStarted
            && self.lifecycle.is_quiescent()
    }

    /// Reports whether this database instance knows that the engaged identity
    /// cannot commit, although its record can still be pending: a wound or an
    /// owner abort closed its owner admission before its commit write. An engaged
    /// identity commits only through its record write, and
    /// `begin_commit_write` refuses it now. So a local waiter treats it as
    /// aborted at once. The owner abort makes the outcome durable, and other
    /// instances still wait for the stored status.
    pub(super) fn cannot_commit(&self) -> bool {
        self.lifecycle.admission == OwnerAdmission::Closed
            && self.lifecycle.commit_write == CommitWrite::NotStarted
            && self
                .record
                .as_ref()
                .is_some_and(|record| !record.status.is_final())
    }

    /// Closes owner admission and selects the close plan. With an
    /// acknowledgement, it also returns a copy of the recovery manifest for
    /// the `Aborted` record. An acknowledgement needs a quiescent owner: no
    /// owner operation is active, or an internal protocol closes only after
    /// its mutations. So the manifest cannot grow after this copy. The copy
    /// stays valid when this owner state becomes foreign before the write,
    /// which removes the manifest from the state.
    pub(super) fn close(
        &mut self,
        reason: OwnerCloseReason,
    ) -> (OwnerClosePlan, TxRecoveryManifest) {
        let record = match self.record.as_mut() {
            Some(record) => {
                record.refresh_state = RefreshState::Stopped;
                match record.status {
                    TxCommitStatus::Wounded => OwnerRecordState::Wounded,
                    TxCommitStatus::BlindWounded => OwnerRecordState::BlindWounded,
                    _ => OwnerRecordState::Other,
                }
            }
            None => OwnerRecordState::NotEngaged,
        };
        let plan = self.lifecycle.close(reason, record);
        let recovery = match (plan, &self.record) {
            (OwnerClosePlan::Transition(AbortTransition::Acknowledge), Some(record)) => {
                record.recovery.clone()
            }
            _ => TxRecoveryManifest::default(),
        };
        (plan, recovery)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AbortTransition {
    Acknowledge,
    EnsureWounded,
    WoundIfPresent,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_lifecycle_close_plans_match_retirement_proof() {
        let mut internal = OwnerLifecycle::default();
        assert_eq!(
            internal.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
            OwnerClosePlan::Transition(AbortTransition::Acknowledge)
        );

        let mut unengaged_preemption = OwnerLifecycle::default();
        assert_eq!(
            unengaged_preemption.close(OwnerCloseReason::Preemption, OwnerRecordState::NotEngaged,),
            OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
        );

        let mut quiescent = OwnerLifecycle::default();
        quiescent.begin_operation().unwrap();
        quiescent.finish_operation(false);
        assert_eq!(
            quiescent.close(OwnerCloseReason::Preemption, OwnerRecordState::Other),
            OwnerClosePlan::Transition(AbortTransition::Acknowledge)
        );

        let mut active = OwnerLifecycle::default();
        active.begin_operation().unwrap();
        assert_eq!(
            active.close(OwnerCloseReason::Preemption, OwnerRecordState::Other),
            OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
        );

        let mut dropped = OwnerLifecycle::default();
        dropped.begin_operation().unwrap();
        dropped.finish_operation(true);
        assert_eq!(
            dropped.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
            OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
        );

        let mut dispatched = OwnerLifecycle::default();
        dispatched.begin_operation().unwrap();
        dispatched.finish_operation(false);
        dispatched.begin_commit_write().unwrap();
        assert_eq!(
            dispatched.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
            OwnerClosePlan::PreserveCommit
        );

        let mut unresolved_dispatch = OwnerLifecycle::default();
        unresolved_dispatch.begin_operation().unwrap();
        unresolved_dispatch.begin_commit_write().unwrap();
        assert_eq!(
            unresolved_dispatch.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::Other),
            OwnerClosePlan::Transition(AbortTransition::WoundIfPresent)
        );

        // A blind wound after a commit write proves a lost commit only when
        // commit recovery proved it (ADR-104).
        for (lost, plan) in [
            (
                false,
                OwnerClosePlan::Transition(AbortTransition::EnsureWounded),
            ),
            (
                true,
                OwnerClosePlan::Transition(AbortTransition::Acknowledge),
            ),
        ] {
            for reason in [OwnerCloseReason::OwnerAbort, OwnerCloseReason::Preemption] {
                let mut blind = OwnerLifecycle::default();
                blind.begin_operation().unwrap();
                blind.finish_operation(false);
                blind.begin_commit_write().unwrap();
                blind.finish_commit_write(false, lost);
                assert_eq!(
                    blind.close(reason, OwnerRecordState::BlindWounded),
                    plan,
                    "lost: {lost}, {reason:?}"
                );
            }
        }

        // Commit recovery can still read the record during a preemption. An
        // owner abort during the write means that the recovery was dropped.
        for (reason, transition) in [
            (OwnerCloseReason::OwnerAbort, AbortTransition::Acknowledge),
            (OwnerCloseReason::Preemption, AbortTransition::EnsureWounded),
        ] {
            let mut in_flight = OwnerLifecycle::default();
            in_flight.begin_operation().unwrap();
            in_flight.finish_operation(false);
            in_flight.begin_commit_write().unwrap();
            assert_eq!(
                in_flight.close(reason, OwnerRecordState::Wounded),
                OwnerClosePlan::Transition(transition)
            );
        }

        // A delayed create can land after GC deletes an acknowledged abort.
        for reason in [OwnerCloseReason::OwnerAbort, OwnerCloseReason::Preemption] {
            let mut create_in_doubt = OwnerLifecycle::default();
            create_in_doubt.begin_operation().unwrap();
            create_in_doubt.finish_operation(false);
            create_in_doubt.begin_commit_write().unwrap();
            create_in_doubt.finish_commit_write(true, false);
            assert_eq!(
                create_in_doubt.close(reason, OwnerRecordState::Wounded),
                OwnerClosePlan::Transition(AbortTransition::EnsureWounded)
            );
        }

        let mut never_engaged = OwnerLifecycle::default();
        assert_eq!(
            never_engaged.close(OwnerCloseReason::OwnerAbort, OwnerRecordState::NotEngaged,),
            OwnerClosePlan::AlreadyFinished
        );
    }
}
