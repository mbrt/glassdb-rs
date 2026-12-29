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
        crate::gc_hints::GcHints::default(),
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

fn locked_entry(key: &[u8], current: CurrentState, typ: LockType, holders: Vec<TxId>) -> LeafEntry {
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
    for pending in [PendingHolders::ProveOrWait, PendingHolders::Skip] {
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

// ADR-127: validation serializes before a drop only when the
// transaction record of the drop is stored as pending. GC can have deleted the
// record of a committed drop, so a missing record shows nothing.
#[tokio::test(start_paused = true)]
async fn validation_accepts_a_pending_drop_only_with_a_stored_record() {
    let harness = ResolutionHarness::new();
    let (state, _background) = harness.resolver();
    let mut node = Node::leaf(glassdb_storage::LeafBody::new());
    let missing = TxId::with_priority(2, b"missing");
    assert!(node.locks_mut().install_drop_intent(missing));

    let resolved = state
        .ensure_collection_live(&node, PendingHolders::ProveOrWait, Requirement::ANY)
        .await;
    assert!(
        matches!(resolved, Err(TransError::ValidateRetry(_))),
        "{resolved:?}"
    );

    let pending = TxId::with_priority(3, b"pending");
    harness
        .transactions
        .set(&TxRecord::new(pending, TxCommitStatus::Pending))
        .await
        .unwrap();
    assert!(node.locks_mut().release_drop_intent(&missing));
    assert!(node.locks_mut().install_drop_intent(pending));
    let started = tokio::time::Instant::now();
    state
        .ensure_collection_live(&node, PendingHolders::ProveOrWait, Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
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
        crate::gc_hints::GcHints::default(),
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
