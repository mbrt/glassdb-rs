use super::*;
use crate::collection_coordination::CollectionStateResolver;
use crate::engine::{AssemblyFixture, EngineConfig};
use crate::key_state_resolver::KeyStateResolver;
use crate::leaf_coord::{CoordinatorConfig, NoStructuralHints};
use crate::monitor::{ProtocolTiming, TxFinalStatus};
use crate::parallelism::Parallelism;
use futures::future::poll_fn;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend};
use glassdb_backend::{Backend, memory::MemoryBackend};
use glassdb_concurr::RetrySchedule;
use glassdb_data::{CollectionAddress, CollectionId, CollectionName, DbPrefix, ObjectPath};
use glassdb_storage::{
    CollectionRecord, LeafBody, LeafEntry, Node, NodeSizePolicy, NodeStore, Timeline, TreeRouter,
};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Notify;

mod coordinator_round_tests;
mod lock_tests;
mod membership_tests;
mod parallelism_tests;
mod wound_wait_tests;
mod write_back_tests;

struct TlCtx {
    nodes: NodeStore,
    timeline: Timeline,
    monitor: Monitor,
    coord: LeafCoordinator,
    _foundation: AssemblyFixture,
}

async fn new_test_locker(b: Arc<dyn Backend>) -> (Locker, TlCtx) {
    new_test_locker_with_policy(b, NodeSizePolicy::default()).await
}

async fn new_test_locker_with_policy(
    b: Arc<dyn Backend>,
    policy: NodeSizePolicy,
) -> (Locker, TlCtx) {
    new_test_locker_with_parallelism(b, policy, NonZeroUsize::MIN).await
}

async fn new_test_locker_with_parallelism(
    b: Arc<dyn Backend>,
    policy: NodeSizePolicy,
    parallelism: NonZeroUsize,
) -> (Locker, TlCtx) {
    new_test_locker_with_window(
        b,
        policy,
        parallelism,
        crate::leaf_coord::DEFAULT_BATCHING_WINDOW,
    )
    .await
}

async fn new_test_locker_with_window(
    b: Arc<dyn Backend>,
    policy: NodeSizePolicy,
    parallelism: NonZeroUsize,
    batching_window: Duration,
) -> (Locker, TlCtx) {
    let mut config = EngineConfig::default();
    config.set_cache_size(1 << 20);
    config.set_protocol_timing(ProtocolTiming::simulation());
    config.set_parallelism(Parallelism {
        transaction_leaf: parallelism,
        ..Parallelism::default()
    });
    let foundation = AssemblyFixture::new(b, DbPrefix::try_from("test").unwrap(), &config);
    let timeline = foundation.timeline.clone();
    let tx_records = foundation.tx_records.clone();
    let mon = foundation.monitor.clone();
    let records = foundation.records.clone();
    let nodes = foundation.nodes.clone();
    assert!(
        records
            .create_record(&collection(), &CollectionRecord::new())
            .await
            .unwrap()
    );
    assert!(
        nodes
            .create_root(&collection(), &Node::leaf(LeafBody::new()))
            .await
            .unwrap()
    );
    let key_state = KeyStateResolver::new(mon.clone());
    let router = TreeRouter::new(nodes.clone(), parallelism);
    let coord = LeafCoordinator::with_hinter(
        nodes.clone(),
        foundation.yield_requests.clone(),
        key_state,
        mon.clone(),
        foundation.marks.clone(),
        CoordinatorConfig {
            batching_window,
            node_size_policy: policy,
            ..CoordinatorConfig::default()
        },
        Arc::new(NoStructuralHints),
    );
    let gates = GateLocker::new(
        nodes.clone(),
        coord.clone(),
        KeyStateResolver::new(mon.clone()),
        mon.clone(),
    );
    let locker = Locker::new(
        coord.clone(),
        router,
        gates,
        CollectionStateResolver::new(
            records,
            tx_records,
            timeline.clone(),
            mon.clone(),
            foundation.marks.clone(),
            RetrySchedule::default(),
        ),
        mon.clone(),
        RetryTiming::default(),
        parallelism,
    );
    (
        locker,
        TlCtx {
            nodes,
            timeline,
            monitor: mon,
            coord,
            _foundation: foundation,
        },
    )
}

async fn init_tl_test() -> (Locker, TlCtx) {
    new_test_locker(Arc::new(MemoryBackend::new())).await
}

// Builds a deterministic, valid transaction identity. A smaller `order` yields an
// older (higher-priority) transaction under the wound-wait rule.
fn mk_tid(order: u64, name: &str) -> TxId {
    TxId::with_priority(order * 1_000_000_000, name.as_bytes())
}

fn collection() -> CollectionAddress {
    CollectionAddress::root("test")
}

fn root_path() -> ObjectPath {
    ObjectPath::TreeRoot {
        collection: collection(),
    }
}

fn logical_key(key: &[u8]) -> LogicalKey {
    LogicalKey::new(collection(), key)
}

fn read_intent(key: &[u8]) -> KeyIntent {
    KeyIntent {
        raw_key: key.to_vec(),
        key: logical_key(key),
        desired: Desired::Read,
    }
}

fn put_intent(key: &[u8]) -> KeyIntent {
    KeyIntent {
        raw_key: key.to_vec(),
        key: logical_key(key),
        desired: Desired::Put,
    }
}

// Routes an intent to the collection's single leaf `_r` (ADR-031: with split
// deferred, every key coordinates on the root leaf). The `key` is carried by
// the intent itself, so it is only used for readability at call sites.
fn group_of(_key: &[u8], intent: KeyIntent) -> BTreeMap<ObjectPath, RoutedLockGroup> {
    group_of_intents(vec![intent])
}

// Several intents held by one transaction on that same leaf.
fn group_of_intents(intents: Vec<KeyIntent>) -> BTreeMap<ObjectPath, RoutedLockGroup> {
    let path = root_path();
    let mut g = BTreeMap::new();
    g.insert(
        path.clone(),
        RoutedLockGroup {
            path,
            leaf: LeafRef::root(collection()),
            intents,
            membership: LockType::None,
        },
    );
    g
}

async fn entry_of(ctx: &TlCtx, key: &[u8]) -> Option<LeafEntry> {
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    loaded.entries().lookup(key).cloned()
}

async fn replace_root(ctx: &TlCtx, root: &Node) {
    let (_, observed) = ctx
        .nodes
        .load_root(
            &collection(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(
        ctx.nodes
            .store_root(&collection(), root, &observed)
            .await
            .unwrap()
    );
}

// Acquires leaf locks with parallel acquisition, asserting success.
async fn lock_ok(
    locker: &Locker,
    id: &TxId,
    groups: &BTreeMap<ObjectPath, RoutedLockGroup>,
) -> BTreeMap<ObjectPath, LeafHoldProof> {
    lock_ok_at(locker, id, groups, Requirement::ANY).await
}

// Acquires leaf locks against an explicit pre-lock requirement.
async fn lock_ok_at(
    locker: &Locker,
    id: &TxId,
    groups: &BTreeMap<ObjectPath, RoutedLockGroup>,
    requirement: Requirement,
) -> BTreeMap<ObjectPath, LeafHoldProof> {
    match locker
        .keys()
        .lock_leaves_at(id, groups, false, requirement)
        .await
        .unwrap()
    {
        LeafSetOutcome::Locked(proofs) => proofs,
        LeafSetOutcome::Conflict => panic!("expected lock acquisition to succeed"),
        LeafSetOutcome::LeafFull { .. } => panic!("expected leaf to have capacity"),
        LeafSetOutcome::InDoubt => panic!("expected no lock CAS in doubt"),
    }
}

// Helper: commit a value for `key` so the leaf records a `current_writer`,
// making the key exist (so subsequent writes take a Write, not Create, lock).
async fn seed_committed(ctx: &TlCtx, key: &[u8], value: &[u8]) {
    use glassdb_storage::transaction::{TxRecord, TxWrite};
    let writer = mk_tid(0, "seed");
    ctx.monitor.begin_tx(&writer);
    let mut record = TxRecord::new(writer, TxCommitStatus::Committed);
    record.writes = vec![TxWrite {
        key: logical_key(key),
        value: Arc::from(value),
        deleted: false,
    }];
    ctx.monitor.commit_tx(record).await.unwrap();

    // Install the committed current state directly in the collection's leaf `_r`.
    install_entries(
        ctx,
        [LeafEntry::new(key).with_current(CurrentState::External { writer })],
    )
    .await;
}

// Replaces the root leaf entries with the same keys as `installed`.
async fn install_entries(ctx: &TlCtx, installed: impl IntoIterator<Item = LeafEntry>) {
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut entries: BTreeMap<Vec<u8>, LeafEntry> = loaded
        .entries()
        .entries()
        .cloned()
        .map(|e| (e.key.clone(), e))
        .collect();
    for entry in installed {
        entries.insert(entry.key.clone(), entry);
    }
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries(entries.into_values()));
    assert!(ctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
}

/// Test hook that, while **armed**, blocks the next configured backend
/// operation until released. Every other call passes through. Arming is
/// deferred so setup can finish before the phase under test is gated.
#[derive(Clone, Copy)]
enum GateKind {
    Read,
    Write,
}

struct Gate {
    gate: Arc<Notify>,
    armed: AtomicBool,
    kind: GateKind,
}

impl Gate {
    fn wrap(inner: Arc<dyn Backend>, armed: bool) -> (Arc<HookBackend>, Arc<Self>) {
        Self::wrap_kind(inner, armed, GateKind::Read)
    }

    fn wrap_writes(inner: Arc<dyn Backend>, armed: bool) -> (Arc<HookBackend>, Arc<Self>) {
        Self::wrap_kind(inner, armed, GateKind::Write)
    }

    fn wrap_kind(
        inner: Arc<dyn Backend>,
        armed: bool,
        kind: GateKind,
    ) -> (Arc<HookBackend>, Arc<Self>) {
        let gate = Arc::new(Gate {
            gate: Arc::new(Notify::new()),
            armed: AtomicBool::new(armed),
            kind,
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let gate = gate.clone();
            move |op| {
                let matches = match gate.kind {
                    GateKind::Read => matches!(
                        op,
                        BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                    ),
                    GateKind::Write => matches!(op, BackendOp::WriteIf { .. }),
                };
                let wait = matches && gate.armed.swap(false, Ordering::SeqCst);
                let notify = gate.gate.clone();
                let future: HookFuture = Box::pin(async move {
                    if wait {
                        notify.notified().await;
                    }
                    Ok(())
                });
                future
            }
        });
        (backend, gate)
    }
    /// Gates the next configured operation until [`Self::release`].
    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
    /// Wakes the operation parked by the gate.
    fn release(&self) {
        self.gate.notify_one();
    }
}

/// Holds matching backend operations while it is armed.
struct BatchGate {
    armed: AtomicBool,
    parked: AtomicUsize,
    released: AtomicUsize,
}

impl BatchGate {
    fn install(backend: &Arc<HookBackend>, kind: GateKind) -> Arc<Self> {
        let gate = Arc::new(Self {
            armed: AtomicBool::new(false),
            parked: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
        });
        backend.set_before({
            let gate = gate.clone();
            move |operation| {
                let gate = gate.clone();
                let matches = match kind {
                    GateKind::Read => matches!(
                        operation,
                        BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                    ),
                    GateKind::Write => matches!(operation, BackendOp::WriteIf { .. }),
                };
                let wait = gate.armed.load(Ordering::SeqCst) && matches;
                let future: HookFuture = Box::pin(async move {
                    if wait {
                        gate.park().await;
                    }
                    Ok(())
                });
                future
            }
        });
        gate
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    async fn park(&self) {
        let ticket = self.parked.fetch_add(1, Ordering::SeqCst);
        while self.released.load(Ordering::SeqCst) <= ticket {
            rt::yield_now().await;
        }
    }

    fn release_parked(&self) -> usize {
        let parked = self.parked.load(Ordering::SeqCst);
        parked - self.released.swap(parked, Ordering::SeqCst)
    }
}

async fn operation_widths<F: Future>(operation: F, gate: &BatchGate) -> (F::Output, Vec<usize>) {
    let mut operation = std::pin::pin!(operation);
    let mut widths = Vec::new();
    loop {
        let mut stable = 0;
        let mut seen = gate.parked.load(Ordering::SeqCst);
        let settled = loop {
            if let Poll::Ready(output) =
                poll_fn(|cx| Poll::Ready(operation.as_mut().poll(cx))).await
            {
                break Some(output);
            }
            let parked = gate.parked.load(Ordering::SeqCst);
            if parked == seen {
                stable += 1;
                if stable == 8 {
                    break None;
                }
            } else {
                seen = parked;
                stable = 0;
            }
            rt::yield_now().await;
        };
        match settled {
            Some(output) => return (output, widths),
            None => {
                let width = gate.release_parked();
                assert!(width > 0, "work stopped without a gated backend operation");
                widths.push(width);
            }
        }
    }
}

async fn groups_on_distinct_leaves(
    ctx: &TlCtx,
    count: usize,
) -> BTreeMap<ObjectPath, RoutedLockGroup> {
    let mut groups = BTreeMap::new();
    for index in 0..count {
        let id = CollectionId::from_bytes([index as u8 + 1; 16]);
        let collection = CollectionAddress::new("test", id);
        ctx.nodes
            .create_root(&collection, &Node::leaf(LeafBody::new()))
            .await
            .unwrap();
        let path = ObjectPath::TreeRoot {
            collection: collection.clone(),
        };
        groups.insert(
            path.clone(),
            RoutedLockGroup {
                path,
                leaf: LeafRef::root(collection.clone()),
                intents: vec![KeyIntent {
                    raw_key: b"key".to_vec(),
                    key: LogicalKey::new(collection, b"key"),
                    desired: Desired::Put,
                }],
                membership: LockType::None,
            },
        );
    }
    groups
}

/// As [`gated_locker`], but `armed` chooses whether the gate is active from
/// the start (gate acquisition) or deferred until `arm` (gate a later phase,
/// e.g. write-back, after un-gated setup).
async fn gated_locker_with(armed: bool) -> (Locker, TlCtx, OpLog, Arc<Gate>) {
    gated_locker_for(armed, GateKind::Read).await
}

async fn gated_locker_for(armed: bool, kind: GateKind) -> (Locker, TlCtx, OpLog, Arc<Gate>) {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = match kind {
        GateKind::Read => Gate::wrap(mem, armed),
        GateKind::Write => Gate::wrap_writes(mem, armed),
    };
    let recorder = Arc::new(RecordingBackend::new(backend));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    log.lock().unwrap().clear();
    (locker, ctx, log, gate)
}

/// Counts the CASes issued against `path`.
fn count_stores(log: &OpLog, path: &str) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|r| r.path == path && (r.op == "write_if" || r.op == "write_if_not_exists"))
        .count()
}

/// A distinct key that shares the same leaf as `base`, for exercising
/// disjoint-key contention within a single leaf object. With split deferred,
/// every key lives in the collection's single leaf `_r` (ADR-031), so any
/// distinct key qualifies.
fn same_leaf_sibling(base: &[u8]) -> Vec<u8> {
    let sib = b"sibling".to_vec();
    assert_ne!(sib, base, "sibling must differ from the base key");
    sib
}

// Locks + commits `key` for `tx`, leaving the leaf entry holding the write
// lock, so a later `write_back` publishes it. Returns the acquired handle.
async fn lock_commit(locker: &Locker, ctx: &TlCtx, tx: &TxId, key: &[u8]) -> LockedTx {
    use glassdb_storage::transaction::{TxRecord, TxWrite};
    ctx.monitor.begin_tx(tx);
    let groups = group_of(key, put_intent(key));
    let proofs = lock_ok(locker, tx, &groups).await;
    let locked = LockedTx::from_proofs(groups, proofs).unwrap();
    let mut record = TxRecord::new(*tx, TxCommitStatus::Committed);
    record.writes = vec![TxWrite {
        key: logical_key(key),
        value: Arc::from(&b"v"[..]),
        deleted: false,
    }];
    ctx.monitor.commit_tx(record).await.unwrap();
    locked
}
