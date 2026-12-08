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
    /// Waits for the final status.
    Wait,
    /// Returns the loaded node with the pending holder still in it.
    Skip,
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
            // Unlike the other waits for a holder (ADR-024), this wait has no
            // bounded step that reads the node again: the callers have no step
            // that reads it again. A body replay of the drop can clear the
            // intent before a final status, so the read can wait for the end
            // of the drop. The holder poll of the monitor bounds the rest of
            // the wait.
            PendingHolders::Wait => {
                if self.monitor.await_tx_final(holder).await? == TxFinalStatus::Committed {
                    return Err(TransError::StaleCollection);
                }
                self.monitor.tx_status(holder).await?
            }
            PendingHolders::Skip => self.monitor.tx_status(holder).await?,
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
            TxCommitStatus::Aborted
            | TxCommitStatus::Wounded
            | TxCommitStatus::Pending
            | TxCommitStatus::Unknown => Ok(()),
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
                if matches!(status, TxCommitStatus::Pending | TxCommitStatus::Unknown) {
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
            TxCommitStatus::Pending | TxCommitStatus::Unknown => {
                resolved.pending.push(*holder);
            }
            // A blind wound comes as a value after a requirement.
            TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded => {}
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use glassdb_backend::Backend;
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_backend::middleware::{OpLog, RecordingBackend};
    use glassdb_concurr::{Background, RetrySchedule};
    use glassdb_data::{CollectionAddress, DbPrefix};
    use glassdb_storage::transaction::{TxLock, TxRecord, TxRecordStore, TxWrite};
    use glassdb_storage::{CachedStore, KeyLockState, Timeline};

    use super::*;
    use crate::RetryTiming;
    use crate::monitor::ProtocolTiming;

    const INLINE_VALUE: &[u8] = b"inline-value";

    fn monitor_over(backend: Arc<dyn Backend>) -> (Monitor, Arc<Background>) {
        let timeline = Timeline::new();
        let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
        let transactions = TxRecordStore::new(objects, DbPrefix::try_from("db").unwrap());
        let background = Arc::new(Background::new());
        let monitor = Monitor::with_config(
            transactions,
            timeline,
            Arc::downgrade(&background),
            RetryTiming::uniform(RetrySchedule::default()),
            ProtocolTiming::default(),
            crate::gc::GcHints::default(),
        );
        (monitor, background)
    }

    fn new_monitor() -> (Monitor, Arc<Background>) {
        monitor_over(Arc::new(MemoryBackend::new()))
    }

    struct ResolutionHarness {
        backend: Arc<dyn Backend>,
        operations: OpLog,
        transactions: TxRecordStore,
    }

    impl ResolutionHarness {
        fn new() -> Self {
            let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
            let operations = recorder.log();
            let backend: Arc<dyn Backend> = Arc::new(recorder);
            let timeline = Timeline::new();
            let objects = CachedStore::new(backend.clone(), 1 << 20, timeline, None);
            let transactions = TxRecordStore::new(objects, DbPrefix::try_from("db").unwrap());
            Self {
                backend,
                operations,
                transactions,
            }
        }

        fn resolver(&self) -> (KeyStateResolver, Arc<Background>) {
            let (monitor, background) = monitor_over(self.backend.clone());
            (KeyStateResolver::new(monitor), background)
        }

        async fn seed_transaction(
            &self,
            key: &LogicalKey,
            holder: &TxId,
            typ: LockType,
            status: TxCommitStatus,
            deleted: Option<bool>,
        ) {
            let mut record = TxRecord::new(*holder, status);
            record.locks.push(TxLock::Key {
                key: key.clone(),
                typ,
            });
            if let Some(deleted) = deleted {
                record.writes.push(TxWrite {
                    key: key.clone(),
                    value: Arc::from(b"holder-value".as_slice()),
                    deleted,
                });
            }
            if status == TxCommitStatus::Wounded {
                // A wound over a pending record proves that the holder never
                // committed. A wound at an empty path is blind (ADR-104).
                let pending = self
                    .transactions
                    .set(&TxRecord::new(*holder, TxCommitStatus::Pending))
                    .await
                    .unwrap();
                self.transactions.set_if(&record, &pending).await.unwrap();
                return;
            }
            self.transactions.set(&record).await.unwrap();
        }

        fn clear_operations(&self) {
            self.operations.lock().unwrap().clear();
        }

        fn assert_operations(&self, expected: usize, context: &str) {
            let operations = self.operations.lock().unwrap();
            assert_eq!(
                operations.len(),
                expected,
                "{context}: unexpected operations: {operations:?}"
            );
            assert!(
                operations.iter().all(|operation| {
                    matches!(operation.op, "read" | "read_if_modified")
                        && operation.path.contains("/_t/")
                }),
                "{context}: resolution must only read transaction records: {operations:?}"
            );
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum CurrentCase {
        Absent,
        External,
        Inline,
        Tombstone,
    }

    impl CurrentCase {
        const ALL: [Self; 4] = [Self::Absent, Self::External, Self::Inline, Self::Tombstone];

        fn name(self) -> &'static str {
            match self {
                Self::Absent => "absent",
                Self::External => "external",
                Self::Inline => "inline",
                Self::Tombstone => "tombstone",
            }
        }

        fn current(self, predecessor: &TxId) -> CurrentState {
            match self {
                Self::Absent => CurrentState::Absent,
                Self::External => CurrentState::External {
                    writer: *predecessor,
                },
                Self::Inline => CurrentState::Inline {
                    writer: *predecessor,
                    value: Arc::from(INLINE_VALUE),
                },
                Self::Tombstone => CurrentState::Tombstone {
                    writer: *predecessor,
                },
            }
        }

        fn writer(self, predecessor: &TxId) -> Option<TxId> {
            match self {
                Self::Absent => None,
                Self::External | Self::Inline | Self::Tombstone => Some(*predecessor),
            }
        }

        fn value(self) -> ResolvedValue {
            match self {
                Self::Absent => ResolvedValue::Unresolved,
                Self::External => ResolvedValue::External,
                Self::Inline => ResolvedValue::Inline(Arc::from(INLINE_VALUE)),
                Self::Tombstone => ResolvedValue::Tombstone,
            }
        }

        fn deleted(self) -> bool {
            matches!(self, Self::Tombstone)
        }

        fn exists(self) -> bool {
            matches!(self, Self::External | Self::Inline)
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum ExclusiveCase {
        Pending,
        CommittedLive,
        CommittedDeleted,
        Aborted,
        Wounded,
    }

    impl ExclusiveCase {
        const ALL: [Self; 5] = [
            Self::Pending,
            Self::CommittedLive,
            Self::CommittedDeleted,
            Self::Aborted,
            Self::Wounded,
        ];

        fn name(self) -> &'static str {
            match self {
                Self::Pending => "pending",
                Self::CommittedLive => "committed-live",
                Self::CommittedDeleted => "committed-deleted",
                Self::Aborted => "aborted",
                Self::Wounded => "wounded",
            }
        }

        fn status(self) -> TxCommitStatus {
            match self {
                Self::Pending => TxCommitStatus::Pending,
                Self::CommittedLive | Self::CommittedDeleted => TxCommitStatus::Committed,
                Self::Aborted => TxCommitStatus::Aborted,
                Self::Wounded => TxCommitStatus::Wounded,
            }
        }

        fn committed_deletion(self) -> Option<bool> {
            match self {
                Self::CommittedLive => Some(false),
                Self::CommittedDeleted => Some(true),
                Self::Pending | Self::Aborted | Self::Wounded => None,
            }
        }

        fn is_committed(self) -> bool {
            matches!(self, Self::CommittedLive | Self::CommittedDeleted)
        }
    }

    struct ProjectionOperations {
        writer: usize,
        holders: usize,
        existence: usize,
    }

    struct ProjectionExpectation {
        writer: WriterResolution,
        holders: HolderResolution,
        current: CurrentState,
        exists: bool,
        operations: ProjectionOperations,
    }

    fn locked_entry(
        key: &[u8],
        current: CurrentState,
        typ: LockType,
        holders: Vec<TxId>,
    ) -> LeafEntry {
        let mut holders = holders.into_iter();
        let first = holders.next().expect("a held lock needs a holder");
        let mut lock = match typ {
            LockType::Read => KeyLockState::read(first),
            LockType::Write => KeyLockState::write(first),
            LockType::Create => KeyLockState::create(first),
            LockType::Unknown | LockType::None => panic!("a held lock needs a held type"),
        };
        for holder in holders {
            assert_eq!(typ, LockType::Read, "only read locks may be shared");
            lock.acquire_read(holder);
        }
        let mut entry = LeafEntry::new(key).with_current(current);
        entry.replace_lock(lock);
        entry
    }

    async fn assert_projections(
        harness: &ResolutionHarness,
        key: &LogicalKey,
        entry: &LeafEntry,
        expected: &ProjectionExpectation,
        context: &str,
    ) {
        let (state, _background) = harness.resolver();
        harness.clear_operations();
        let writer = state
            .resolve_effective(
                key,
                Some(entry),
                None,
                Requirement::ANY,
                ObservationUse::Read,
            )
            .await
            .unwrap()
            .into_writer();
        assert_eq!(writer, expected.writer, "{context}: cold writer");
        harness.assert_operations(
            expected.operations.writer,
            &format!("{context}: cold writer"),
        );

        harness.clear_operations();
        let writer = state
            .resolve_effective(
                key,
                Some(entry),
                None,
                Requirement::ANY,
                ObservationUse::Read,
            )
            .await
            .unwrap()
            .into_writer();
        assert_eq!(writer, expected.writer, "{context}: warm writer");
        harness.assert_operations(0, &format!("{context}: warm writer"));

        let (state, _background) = harness.resolver();
        harness.clear_operations();
        let holders = state
            .resolve_holders(key, Some(entry), None, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(holders, expected.holders, "{context}: holders");
        assert_eq!(
            holders.resolved_current(Some(entry)),
            expected.current,
            "{context}: current projection"
        );
        harness.assert_operations(expected.operations.holders, &format!("{context}: holders"));

        let (state, _background) = harness.resolver();
        harness.clear_operations();
        assert_eq!(
            state
                .resolve_effective(
                    key,
                    Some(entry),
                    None,
                    Requirement::ANY,
                    ObservationUse::Read
                )
                .await
                .unwrap()
                .exists(),
            expected.exists,
            "{context}: existence"
        );
        harness.assert_operations(
            expected.operations.existence,
            &format!("{context}: existence"),
        );
    }

    async fn assert_exclusive_case(
        current_case: CurrentCase,
        exclusive_case: ExclusiveCase,
        typ: LockType,
    ) {
        let harness = ResolutionHarness::new();
        let key = LogicalKey::new(CollectionAddress::root("db"), b"key");
        let predecessor = TxId::with_priority(1, b"previous");
        let holder = TxId::with_priority(2, b"holder");
        let current = current_case.current(&predecessor);
        let entry = locked_entry(key.key(), current.clone(), typ, vec![holder]);
        harness
            .seed_transaction(
                &key,
                &holder,
                typ,
                exclusive_case.status(),
                exclusive_case.committed_deletion(),
            )
            .await;

        let context = format!(
            "{} current / {} {typ} holder",
            current_case.name(),
            exclusive_case.name()
        );
        let deleted = match exclusive_case.committed_deletion() {
            Some(deleted) => deleted,
            None => current_case.deleted(),
        };
        let writer = if exclusive_case.is_committed() {
            Some(holder)
        } else {
            current_case.writer(&predecessor)
        };
        let expected = ProjectionExpectation {
            writer: WriterResolution {
                writer,
                value: if exclusive_case.is_committed() {
                    ResolvedValue::Unresolved
                } else {
                    current_case.value()
                },
            },
            holders: HolderResolution {
                writer,
                deleted,
                pending: if matches!(exclusive_case, ExclusiveCase::Pending) {
                    vec![holder]
                } else {
                    Vec::new()
                },
            },
            current: if !exclusive_case.is_committed() {
                current
            } else if deleted {
                CurrentState::Tombstone { writer: holder }
            } else {
                CurrentState::External { writer: holder }
            },
            exists: match exclusive_case.committed_deletion() {
                Some(deleted) => !deleted,
                None => current_case.exists(),
            },
            operations: ProjectionOperations {
                writer: 1,
                holders: 1,
                existence: 1,
            },
        };
        assert_projections(&harness, &key, &entry, &expected, &context).await;
    }

    #[tokio::test]
    async fn exclusive_holder_resolution_matrix() {
        for current_case in CurrentCase::ALL {
            for exclusive_case in ExclusiveCase::ALL {
                assert_exclusive_case(current_case, exclusive_case, LockType::Write).await;
            }
        }

        assert_exclusive_case(
            CurrentCase::Absent,
            ExclusiveCase::CommittedLive,
            LockType::Create,
        )
        .await;
    }

    // A blind wound of the holder of a drop intent does not prove that the
    // drop did not commit. GC deletes the nodes of a dropped collection before
    // the record of the drop, so only a node observation after the wound can
    // show that the drop did not happen (ADR-104). This is also true for a
    // body load, which does not wait for a pending drop.
    #[tokio::test]
    async fn a_blind_wounded_drop_intent_needs_a_later_node_observation() {
        for pending in [PendingHolders::Wait, PendingHolders::Skip] {
            let harness = ResolutionHarness::new();
            let dropper = TxId::with_priority(2, b"dropper");
            harness
                .transactions
                .set(&TxRecord::new(dropper, TxCommitStatus::BlindWounded))
                .await
                .unwrap();
            let mut node = Node::leaf(glassdb_storage::LeafBody::new());
            assert!(node.locks_mut().install_drop_intent(dropper));
            let (state, _background) = harness.resolver();

            let after = match state
                .ensure_collection_live(&node, pending, Requirement::ANY)
                .await
            {
                Err(TransError::ValidateRetry(after)) => after,
                other => panic!("an old observation must be checked again: {other:?}"),
            };
            state
                .ensure_collection_live(&node, pending, after)
                .await
                .unwrap();

            // A committed drop stays a committed drop, from any observation.
            let committed = TxId::with_priority(3, b"committed-dropper");
            harness
                .transactions
                .set(&TxRecord::new(committed, TxCommitStatus::Committed))
                .await
                .unwrap();
            assert!(node.locks_mut().release_drop_intent(&dropper));
            assert!(node.locks_mut().install_drop_intent(committed));
            assert!(matches!(
                state.ensure_collection_live(&node, pending, after).await,
                Err(TransError::StaleCollection)
            ));
        }
    }

    // A blind wound proves only that the holder cannot commit after it. An
    // older leaf observation must be resolved again, and one that reaches the
    // requirement after the wound drops the holder. A decision that a CAS on
    // the leaf applies drops the holder at once (ADR-104).
    #[tokio::test]
    async fn a_blind_wounded_holder_is_dropped_only_from_a_later_or_fenced_observation() {
        let harness = ResolutionHarness::new();
        let key = LogicalKey::new(CollectionAddress::root("db"), b"key");
        let predecessor = TxId::with_priority(1, b"previous");
        let holder = TxId::with_priority(2, b"holder");
        harness
            .transactions
            .set(&TxRecord::new(holder, TxCommitStatus::BlindWounded))
            .await
            .unwrap();
        let current = CurrentCase::External.current(&predecessor);
        let entry = locked_entry(key.key(), current, LockType::Write, vec![holder]);
        let (state, _background) = harness.resolver();
        let unfenced = |requirement| {
            state.resolve_effective(&key, Some(&entry), None, requirement, ObservationUse::Read)
        };

        let after = match unfenced(Requirement::ANY).await {
            Err(TransError::ValidateRetry(after)) => after,
            other => panic!("an old observation must be resolved again: {other:?}"),
        };
        let resolved = unfenced(after).await.unwrap();
        assert_eq!(resolved.into_writer().writer, Some(predecessor));
        let again = unfenced(Requirement::ANY).await;
        assert!(
            matches!(again, Err(TransError::ValidateRetry(retry)) if retry == after),
            "the first requirement stays: {again:?}"
        );

        let holders = state
            .resolve_holders(&key, Some(&entry), None, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(holders.writer, Some(predecessor));
        assert!(holders.pending.is_empty());
    }

    // A committed holder whose record GC reclaimed holds no value in a current
    // leaf. A decision that a CAS applies drops it at once, and a read of an
    // older observation resolves it again (ADR-104).
    #[tokio::test]
    async fn a_reclaimed_committed_holder_is_dropped_at_once_only_under_a_cas() {
        let timeline = Timeline::new();
        let objects = CachedStore::new(
            Arc::new(MemoryBackend::new()),
            1 << 20,
            timeline.clone(),
            None,
        );
        let transactions = TxRecordStore::new(objects, DbPrefix::try_from("db").unwrap());
        let background = Arc::new(Background::new());
        let state = KeyStateResolver::new(Monitor::with_config(
            transactions.clone(),
            timeline.clone(),
            Arc::downgrade(&background),
            RetryTiming::uniform(RetrySchedule::default()),
            ProtocolTiming::default(),
            crate::gc::GcHints::default(),
        ));
        let key = LogicalKey::new(CollectionAddress::root("db"), b"key");
        let predecessor = TxId::with_priority(1, b"previous");
        let holder = TxId::with_priority(2, b"holder");
        let mut record = TxRecord::new(holder, TxCommitStatus::Committed);
        record.writes.push(TxWrite {
            key: key.clone(),
            value: Arc::from(&b"v"[..]),
            deleted: false,
        });
        let stored = transactions.set(&record).await.unwrap();
        let current = CurrentCase::External.current(&predecessor);
        let entry = locked_entry(key.key(), current, LockType::Write, vec![holder]);
        let holders = state
            .resolve_holders(&key, Some(&entry), None, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(holders.writer, Some(holder));

        transactions.delete(&stored).await.unwrap();
        let after_delete = Requirement::after(timeline.currentness_barrier());
        let holders = state
            .resolve_holders(&key, Some(&entry), None, after_delete)
            .await
            .unwrap();
        assert_eq!(holders.writer, Some(predecessor));
        let read = state
            .resolve_effective(&key, Some(&entry), None, after_delete, ObservationUse::Read)
            .await;
        assert!(
            matches!(read, Err(TransError::ValidateRetry(_))),
            "an observation from before the reclaim must be resolved again: {read:?}"
        );
    }

    #[tokio::test]
    async fn shared_reader_resolution_matrix() {
        for current_case in CurrentCase::ALL {
            let harness = ResolutionHarness::new();
            let key = LogicalKey::new(CollectionAddress::root("db"), b"key");
            let predecessor = TxId::with_priority(1, b"previous");
            let pending = TxId::with_priority(2, b"pending");
            let committed = TxId::with_priority(3, b"committed");
            let aborted = TxId::with_priority(4, b"aborted");
            let wounded = TxId::with_priority(5, b"wounded");
            for (holder, status) in [
                (&pending, TxCommitStatus::Pending),
                (&committed, TxCommitStatus::Committed),
                (&aborted, TxCommitStatus::Aborted),
                (&wounded, TxCommitStatus::Wounded),
            ] {
                harness
                    .seed_transaction(&key, holder, LockType::Read, status, None)
                    .await;
            }

            let current = current_case.current(&predecessor);
            let entry = locked_entry(
                key.key(),
                current.clone(),
                LockType::Read,
                vec![pending, committed, aborted, wounded],
            );
            let context = format!("{} current / shared readers", current_case.name());
            // Writer-only resolution must not pay to reconcile compatible
            // readers; holder resolution is the projection that needs them.
            let writer = current_case.writer(&predecessor);
            let expected = ProjectionExpectation {
                writer: WriterResolution {
                    writer,
                    value: current_case.value(),
                },
                holders: HolderResolution {
                    writer,
                    deleted: current_case.deleted(),
                    pending: vec![pending],
                },
                current: current.clone(),
                exists: current_case.exists(),
                operations: ProjectionOperations {
                    writer: 0,
                    holders: 4,
                    existence: 0,
                },
            };
            assert_projections(&harness, &key, &entry, &expected, &context).await;
        }
    }

    #[tokio::test]
    async fn own_holder_is_excluded_from_resolution() {
        for lock_type in [LockType::Write, LockType::Read] {
            let harness = ResolutionHarness::new();
            let key = LogicalKey::new(CollectionAddress::root("db"), b"key");
            let predecessor = TxId::with_priority(1, b"previous");
            let holder = TxId::with_priority(2, b"holder");
            harness
                .seed_transaction(
                    &key,
                    &holder,
                    lock_type,
                    if lock_type == LockType::Write {
                        TxCommitStatus::Committed
                    } else {
                        TxCommitStatus::Pending
                    },
                    (lock_type == LockType::Write).then_some(true),
                )
                .await;
            let current = CurrentState::Inline {
                writer: predecessor,
                value: Arc::from(INLINE_VALUE),
            };
            let entry = locked_entry(key.key(), current.clone(), lock_type, vec![holder]);

            let (state, _background) = harness.resolver();
            harness.clear_operations();
            let holders = state
                .resolve_holders(&key, Some(&entry), Some(&holder), Requirement::ANY)
                .await
                .unwrap();
            assert_eq!(
                holders,
                HolderResolution {
                    writer: Some(predecessor),
                    deleted: false,
                    pending: Vec::new(),
                },
                "own {lock_type} holder"
            );
            assert_eq!(
                holders.resolved_current(Some(&entry)),
                current,
                "own {lock_type} holder: current projection"
            );
            harness.assert_operations(0, &format!("own {lock_type} holder: holders"));

            harness.clear_operations();
            assert!(
                state
                    .resolve_effective(
                        &key,
                        Some(&entry),
                        Some(&holder),
                        Requirement::ANY,
                        ObservationUse::Read
                    )
                    .await
                    .unwrap()
                    .exists(),
                "the predecessor's inline value remains effective"
            );
            harness.assert_operations(0, &format!("own {lock_type} holder: existence"));
        }
    }

    // Writer and liveness must describe the same holder state. Resolving them
    // in separate passes could instead pair the pending predecessor with the
    // committed holder's removable lock.
    #[tokio::test]
    async fn holder_resolution_is_coherent_across_commit() {
        let (monitor, _background) = new_monitor();
        let key = LogicalKey::new(CollectionAddress::root("db"), b"key");
        let predecessor = TxId::with_priority(1, b"predecessor");
        let holder = TxId::with_priority(2, b"holder");

        monitor.begin_tx(&holder);
        let mut committed = TxRecord::new(holder, TxCommitStatus::Pending);
        committed.writes = vec![TxWrite {
            key: key.clone(),
            value: Arc::from(b"v".as_slice()),
            deleted: false,
        }];
        let entry = locked_entry(
            key.key(),
            CurrentState::External {
                writer: predecessor,
            },
            LockType::Write,
            vec![holder],
        );

        let state = KeyStateResolver::new(monitor.clone());
        let pending = state
            .resolve_holders(&key, Some(&entry), None, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(pending.writer, Some(predecessor));
        assert_eq!(pending.pending, vec![holder]);

        monitor.commit_tx(committed).await.unwrap();
        assert_eq!(
            monitor.tx_status(&holder).await.unwrap(),
            TxCommitStatus::Committed,
            "the holder committed before the second resolution"
        );

        let committed = state
            .resolve_holders(&key, Some(&entry), None, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(committed.writer, Some(holder));
        assert!(committed.pending.is_empty());
    }
}
