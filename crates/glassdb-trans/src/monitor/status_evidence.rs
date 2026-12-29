//! What one resolution of a transaction status is based on.

use glassdb_storage::Observation;
use glassdb_storage::transaction::{TxCommitStatus, TxRecord, TxStatus};

/// Transaction status together with the exact evidence used to resolve it.
pub(super) struct TxStatusEvidence {
    /// The persisted status, or `None` for a missing record.
    pub(super) stored: Option<TxCommitStatus>,
    pub(super) observation: Option<Observation<TxRecord>>,
    /// The owner is in this database instance and cannot commit (see
    /// [`super::owner::OwnedTxRuntime::cannot_commit`]). The record can still be pending.
    pub(super) aborted_locally: bool,
}

impl TxStatusEvidence {
    pub(super) fn observed(status: TxStatus) -> Self {
        Self {
            stored: status.status(),
            observation: Some(status.observation),
            aborted_locally: false,
        }
    }

    pub(super) fn cached_final(status: TxCommitStatus) -> Self {
        Self {
            stored: Some(status),
            observation: None,
            aborted_locally: false,
        }
    }

    pub(super) fn status(&self) -> TxCommitStatus {
        if self.aborted_locally {
            return TxCommitStatus::Aborted;
        }
        match self.stored {
            // Missing is exposed as pending only during the observer-relative
            // appearance grace. Once the grace expires, resolution first pins
            // the identity as wounded and returns that exact observation.
            None => TxCommitStatus::Pending,
            Some(status) => status,
        }
    }
}
