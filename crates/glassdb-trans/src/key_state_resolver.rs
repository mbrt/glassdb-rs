//! Transaction-aware interpretation of already-loaded key and node state.

use std::num::NonZeroUsize;
use std::sync::Arc;

use glassdb_concurr::map_all_bounded;
use glassdb_data::{LogicalKey, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{CurrentState, LeafEntry, LockType, Node, Requirement, StorageError};

use crate::error::{TransError, trans_to_storage};
use crate::monitor::{CommittedValue, KeyCommitStatus, Monitor, TxFinalStatus};

/// What a load does with a pending drop intent on a node.
#[derive(Clone, Copy)]
pub(crate) enum PendingHolders {
    /// Returns the loaded node with the pending holder still in it.
    Skip,
    /// Returns the loaded node if the transaction record of the holder proves
    /// that it was pending at the requirement of the load. Otherwise, waits
    /// for its final status (ADR-127).
    ProveOrWait,
}

/// What is known about the effective writer's value alongside its identity.
///
/// A leaf entry that names the effective writer is authoritative about its own
/// value (ADR-051), so resolution can answer whether that state is inline
/// without touching a transaction record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum ResolvedValue {
    /// The leaf names a writer behind the effective one, so only the effective
    /// writer's transaction record can supply its value.
    #[default]
    Unresolved,
    /// The effective writer's value lives in its transaction record.
    External,
    /// The effective writer's authoritative value bytes.
    Inline(Arc<[u8]>),
    /// The effective writer deleted the key.
    Tombstone,
}

impl ResolvedValue {
    /// Returns what `current` proves about its named writer's value.
    pub(crate) fn from_current(current: &CurrentState) -> Self {
        match current {
            CurrentState::Absent => ResolvedValue::Unresolved,
            CurrentState::External { .. } => ResolvedValue::External,
            CurrentState::Inline { value, .. } => ResolvedValue::Inline(value.clone()),
            CurrentState::Tombstone { .. } => ResolvedValue::Tombstone,
        }
    }
}

/// The effective writer resolved from one loaded leaf entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WriterResolution {
    pub(crate) writer: Option<TxId>,
    pub(crate) value: ResolvedValue,
}

/// One coherent interpretation of an entry's foreign lock holders.
///
/// The effective writer and remaining live holders use one status observation
/// per holder so a concurrent commit cannot produce an inconsistent pair.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct HolderResolution {
    pub(crate) writer: Option<TxId>,
    pub(crate) deleted: bool,
    pub(crate) pending: Vec<TxId>,
}

impl HolderResolution {
    /// Returns the current state that should remain after applying this
    /// resolution to `entry`.
    pub(crate) fn resolved_current(&self, entry: Option<&LeafEntry>) -> CurrentState {
        let Some(writer) = self.writer else {
            return CurrentState::Absent;
        };
        if let Some(entry) = entry
            && entry.current.writer() == Some(&writer)
        {
            return entry.current.clone();
        }
        if self.deleted {
            CurrentState::Tombstone { writer }
        } else {
            CurrentState::External { writer }
        }
    }
}

/// The effective committed state resolved from one loaded leaf entry.
#[derive(Debug, Clone, Default)]
pub(crate) struct EffectiveResolution {
    writer: Option<TxId>,
    value: ResolvedValue,
    deleted: bool,
    pending: Vec<TxId>,
}

impl EffectiveResolution {
    /// Returns the effective writer projection.
    pub(crate) fn into_writer(self) -> WriterResolution {
        WriterResolution {
            writer: self.writer,
            value: self.value,
        }
    }

    /// Reports whether the resolved state represents a live key.
    pub(crate) fn exists(&self) -> bool {
        self.writer.is_some() && !self.deleted
    }

    fn from_current(current: &CurrentState) -> Self {
        Self {
            writer: current.writer().cloned(),
            value: ResolvedValue::from_current(current),
            deleted: current.is_tombstone(),
            ..Self::default()
        }
    }

    fn into_holders(self) -> HolderResolution {
        HolderResolution {
            writer: self.writer,
            deleted: self.deleted,
            pending: self.pending,
        }
    }
}

/// Resolves transaction-dependent state already present in loaded B-link
/// nodes and leaf entries.
#[derive(Clone)]
pub(crate) struct KeyStateResolver {
    monitor: Monitor,
}

/// How a caller uses a decision that it takes from a leaf or node observation
/// that names a holder (ADR-104).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObservationUse {
    /// A CAS on the object applies each change that the decision makes, so a
    /// change cannot apply to a stale object. A decision that changes nothing
    /// only waits, replays, or routes again, and a later round corrects it. A
    /// blind wound or a reclaimed committed record then shows no value of the
    /// holder.
    Cas,
    /// The caller uses the observation as it is, and it can be stale.
    Read,
}

/// Applies the no-value rule (ADR-104) to an observation at `requirement` that
/// names an identity with the no-value requirement `after`. Returns `Ok` when
/// the observation shows no value of the identity, and otherwise asks to
/// resolve it again at `after`.
fn require_no_value(
    after: Requirement,
    requirement: Requirement,
    usage: ObservationUse,
) -> Result<(), TransError> {
    if usage == ObservationUse::Cas || requirement.stricter(after) == requirement {
        Ok(())
    } else {
        Err(TransError::ValidateRetry(after))
    }
}

/// The maximum concurrent transaction-record operations to resolve the
/// holders of one node lock. A membership lock can collect many holders, and
/// they are resolved while a leaf CAS or a scan waits.
pub(crate) const HOLDER_RESOLUTION_PARALLELISM: NonZeroUsize = NonZeroUsize::new(16).unwrap();

impl KeyStateResolver {
    /// Creates key-state resolution over the transaction monitor.
    pub(crate) fn new(monitor: Monitor) -> Self {
        Self { monitor }
    }

    /// Returns the committed value recorded by `writer` for `key`, from a
    /// status read that reaches `requirement`. GC does not delete the record
    /// of a writer that a current leaf names, so a reclaimed record means that
    /// the observation of the writer is old.
    pub(crate) async fn committed_value(
        &self,
        key: &LogicalKey,
        writer: &TxId,
        requirement: Requirement,
    ) -> Result<KeyCommitStatus, TransError> {
        match self
            .monitor
            .committed_value(key, writer, requirement)
            .await?
        {
            CommittedValue::Known(value) => Ok(value),
            CommittedValue::NoValueAfter { after, .. } => Err(TransError::ValidateRetry(after)),
        }
    }

    /// Rejects a node whose drop intent committed, and ignores an aborted
    /// intent. `pending` tells what to do with a pending intent.
    /// `requirement` is the requirement of the node observation.
    ///
    /// A wait can close a wait cycle when the identity of the load holds key
    /// locks, because the drop can wait for one of them (ADR-118). With
    /// [`PendingHolders::Skip`], the load sees the collection from before the
    /// pending drop.
    pub(crate) async fn ensure_collection_live(
        &self,
        node: &Node,
        pending: PendingHolders,
        requirement: Requirement,
    ) -> Result<(), TransError> {
        let Some(holder) = node.locks().drop_intent() else {
            return Ok(());
        };
        let status = match pending {
            PendingHolders::Skip => self.monitor.tx_status(holder).await?,
            // Unlike the other waits for a holder (ADR-024), this wait has no
            // bounded step that reads the node again: the callers have no step
            // that reads it again. A body replay of the drop can clear the
            // intent before a final status, so the read can wait for the end
            // of the drop. The holder poll of the monitor bounds the rest of
            // the wait.
            PendingHolders::ProveOrWait => {
                if self.monitor.is_pending_at(holder, requirement).await? {
                    return Ok(());
                }
                if self.monitor.await_tx_final(holder).await? == TxFinalStatus::Committed {
                    return Err(TransError::StaleCollection);
                }
                self.monitor.tx_status(holder).await?
            }
        };
        match status {
            TxCommitStatus::Committed => Err(TransError::StaleCollection),
            // GC deletes the nodes of a dropped collection before the record
            // of the drop. So only a node observation after a blind wound
            // shows that the drop did not commit (ADR-104).
            TxCommitStatus::BlindWounded => {
                let after = self.monitor.no_value_requirement(holder);
                require_no_value(after, requirement, ObservationUse::Read)
            }
            TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::Pending => Ok(()),
        }
    }

    /// Returns foreign pending membership writers represented by `node`.
    pub(crate) async fn pending_membership(
        &self,
        node: &Node,
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
    ) -> Result<Vec<TxId>, StorageError> {
        if node.locks().membership().lock_type() != LockType::Write {
            return Ok(Vec::new());
        }
        let holders: Vec<TxId> = node
            .locks()
            .membership()
            .holders()
            .iter()
            .filter(|holder| own_lock_holder != Some(*holder))
            .copied()
            .collect();
        let statuses = map_all_bounded(
            holders,
            HOLDER_RESOLUTION_PARALLELISM,
            |holder| async move {
                let status = self.monitor.tx_status_at(&holder, requirement).await;
                (holder, status)
            },
        )
        .await;
        let mut pending = Vec::new();
        for (holder, status) in statuses {
            if status.map_err(trans_to_storage)? == TxCommitStatus::Pending {
                pending.push(holder);
            }
        }
        pending.sort();
        Ok(pending)
    }

    /// Resolves an entry's effective writer and live foreign holders from one
    /// status observation per holder, for a decision that the caller uses as
    /// [`ObservationUse::Cas`] says.
    pub(crate) async fn resolve_holders(
        &self,
        key: &LogicalKey,
        entry: Option<&LeafEntry>,
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
    ) -> Result<HolderResolution, TransError> {
        let mut resolved = self
            .resolve_effective(
                key,
                entry,
                own_lock_holder,
                requirement,
                ObservationUse::Cas,
            )
            .await?;
        if let Some(entry) = entry
            && entry.lock_type() == LockType::Read
        {
            for holder in entry.lock_holders() {
                if Some(holder) == own_lock_holder {
                    continue;
                }
                let status = self.monitor.tx_status_at(holder, requirement).await?;
                if status == TxCommitStatus::Pending {
                    resolved.pending.push(*holder);
                }
            }
        }
        Ok(resolved.into_holders())
    }

    /// Reports whether the key of `entry` is in the key membership of `node`.
    ///
    /// Only a holder of the membership lock can create or delete a key, and
    /// the removal of a committed holder from that lock help-forwards it
    /// (ADR-077). So the transaction record of any other holder cannot change
    /// the answer, and scans do not wait for its read.
    pub(crate) async fn key_exists(
        &self,
        key: &LogicalKey,
        node: &Node,
        entry: &LeafEntry,
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let membership = node.locks().membership();
        let holds_membership = membership.lock_type() == LockType::Write
            && entry
                .lock_holders()
                .iter()
                .any(|holder| membership.contains(holder));
        if !holds_membership {
            return Ok(entry.current.exists());
        }
        Ok(self
            .resolve_effective(
                key,
                Some(entry),
                own_lock_holder,
                requirement,
                ObservationUse::Read,
            )
            .await?
            .exists())
    }

    /// Resolves the effective committed state represented by one loaded entry,
    /// for a decision that the caller uses as `usage` says.
    pub(crate) async fn resolve_effective(
        &self,
        key: &LogicalKey,
        entry: Option<&LeafEntry>,
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
        usage: ObservationUse,
    ) -> Result<EffectiveResolution, TransError> {
        let Some(entry) = entry else {
            return Ok(EffectiveResolution::default());
        };
        let mut resolved = EffectiveResolution::from_current(&entry.current);
        if !matches!(entry.lock_type(), LockType::Write | LockType::Create) {
            return Ok(resolved);
        }
        if entry.lock_holders().len() > 1 {
            return Err(TransError::other(
                "exclusive leaf entry has more than one holder",
            ));
        }
        let Some(holder) = entry.lock_holders().first() else {
            return Ok(resolved);
        };
        if Some(holder) == own_lock_holder {
            return Ok(resolved);
        }

        let committed = match self
            .monitor
            .committed_value(key, holder, requirement)
            .await?
        {
            CommittedValue::Known(committed) => committed,
            CommittedValue::NoValueAfter { after, .. } => {
                require_no_value(after, requirement, usage)?;
                return Ok(resolved);
            }
        };
        match committed.status {
            TxCommitStatus::Committed => {
                if !committed.value.not_written {
                    resolved.writer = Some(*holder);
                    resolved.value = ResolvedValue::Unresolved;
                    resolved.deleted = committed.value.deleted;
                }
            }
            TxCommitStatus::Pending => {
                resolved.pending.push(*holder);
            }
            // A blind wound comes as a value after a requirement.
            TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded => {}
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests;
