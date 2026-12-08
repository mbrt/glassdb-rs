//! Mutation outcome normalization and cancellation-safe reconciliation.

use glassdb_backend::BackendError;

use super::ObjectKey;
use super::latest::{Expected, LatestStates};
use super::path_lane::PathPermit;
use super::persistent_bridge::{PersistentBridge, PersistentChange};
use crate::error::StorageError;
use crate::timeline::SequencePoint;

/// The knowledge transition implied by a completed backend mutation call.
pub(super) enum MutationOutcome<T> {
    Applied {
        value: T,
        current_at: Option<SequencePoint>,
    },
    Rejected,
    DefiniteFailure(StorageError),
    InDoubt(StorageError),
}

impl<T> MutationOutcome<T> {
    pub(super) fn applied(value: T, current_at: Option<SequencePoint>) -> Self {
        Self::Applied { value, current_at }
    }

    pub(super) fn rejected() -> Self {
        Self::Rejected
    }

    pub(super) fn failed(error: BackendError) -> Self {
        match error {
            BackendError::Unavailable(message) => Self::InDoubt(StorageError::Unavailable(message)),
            error => Self::DefiniteFailure(error.into()),
        }
    }
}

/// Owns one admitted mutation until its knowledge and persistent state agree.
pub(super) struct MutationRound {
    latest: LatestStates,
    persistent: PersistentBridge,
    key: ObjectKey,
    expected: Expected,
    permit: Option<PathPermit>,
    persistent_change: Option<PersistentChange>,
    armed: bool,
}

impl MutationRound {
    pub(super) fn new(
        latest: LatestStates,
        persistent: PersistentBridge,
        key: ObjectKey,
        mut expected: Expected,
        permit: PathPermit,
    ) -> Self {
        latest.capture_expected(&key, &mut expected);
        Self {
            latest,
            persistent,
            key,
            expected,
            permit: Some(permit),
            persistent_change: None,
            armed: true,
        }
    }

    /// Reconciles one normalized backend outcome before releasing its path lane.
    pub(super) fn finish<T, R>(
        mut self,
        outcome: MutationOutcome<T>,
        apply_success: impl FnOnce(T) -> R,
    ) -> Result<Option<R>, StorageError> {
        match outcome {
            MutationOutcome::Applied { value, current_at } => {
                self.begin_path_change();
                let result = apply_success(value);
                if let Some(current_at) = current_at {
                    self.latest.advance_expected(&self.expected, current_at);
                }
                self.invalidate_l2();
                self.complete();
                Ok(Some(result))
            }
            MutationOutcome::Rejected => {
                self.begin_path_change();
                self.latest.invalidate_expected(&self.key, &self.expected);
                self.invalidate_l2();
                self.complete();
                Ok(None)
            }
            MutationOutcome::DefiniteFailure(error) => {
                self.complete();
                Err(error)
            }
            MutationOutcome::InDoubt(error) => {
                self.begin_path_change();
                self.latest.invalidate(&self.key);
                self.invalidate_l2();
                self.complete();
                Err(error)
            }
        }
    }

    fn begin_path_change(&mut self) {
        if self.persistent_change.is_some() {
            return;
        }
        let permit = self
            .permit
            .as_ref()
            .expect("an active mutation retains its path permit");
        self.persistent_change = Some(
            self.persistent
                .begin_change(self.key.encoded(), permit.state()),
        );
    }

    fn invalidate_l2(&mut self) {
        let Some(change) = self.persistent_change.take() else {
            return;
        };
        change.invalidate(self.key.encoded().clone());
    }

    fn complete(&mut self) {
        self.armed = false;
        self.permit.take();
    }
}

impl Drop for MutationRound {
    fn drop(&mut self) {
        if self.armed {
            self.begin_path_change();
            self.latest.invalidate(&self.key);
            self.invalidate_l2();
        }
        self.permit.take();
    }
}
