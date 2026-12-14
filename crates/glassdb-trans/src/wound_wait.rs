//! Shared wound-wait policy for transaction lock holders.

use glassdb_data::TxId;
use glassdb_storage::transaction::TxCommitStatus;

use crate::error::TransError;
use crate::monitor::{HolderWait, Monitor, TxFinalStatus};

/// Result of applying wound-wait to one live holder.
pub(crate) enum Reclaim {
    Wounded,
    Wait,
}

/// Applies transaction priority to one pending holder without waiting.
pub(crate) async fn try_reclaim(
    monitor: &Monitor,
    requester: &TxId,
    holder: &TxId,
) -> Result<Reclaim, TransError> {
    if !requester.older(holder) {
        return Ok(Reclaim::Wait);
    }
    let status = monitor.preempt_tx(holder).await?;
    tracing::debug!(
        target: "glassdb::lock",
        tx = %requester,
        %holder,
        ?status,
        "wounded holder"
    );
    if status == TxFinalStatus::Aborted {
        Ok(Reclaim::Wounded)
    } else {
        Ok(Reclaim::Wait)
    }
}

/// Resolves a conflicting holder according to transaction priority. Returns
/// `None` when the holder has no final status after one step of `wait`: the
/// caller then reads the object again.
pub(crate) async fn resolve_tx_conflict(
    wait: &HolderWait<'_>,
    requester: &TxId,
    holder: &TxId,
) -> Result<Option<TxFinalStatus>, TransError> {
    let monitor = wait.monitor();
    match monitor.tx_status(holder).await? {
        TxCommitStatus::Committed => Ok(Some(TxFinalStatus::Committed)),
        // The caller removes the holder with a CAS on the current object, so a
        // blind wound holds no committed effect there.
        TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded => {
            Ok(Some(TxFinalStatus::Aborted))
        }
        TxCommitStatus::Pending => {
            if matches!(
                try_reclaim(monitor, requester, holder).await?,
                Reclaim::Wounded
            ) {
                Ok(Some(TxFinalStatus::Aborted))
            } else {
                wait.final_status(holder).await
            }
        }
    }
}

#[cfg(test)]
mod tests;
