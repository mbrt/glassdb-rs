use std::time::Duration;

use super::*;

use crate::engine::{AssemblyFixture, EngineConfig};

use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend};
use glassdb_concurr::Background;
use glassdb_data::{CollectionAddress, DbPrefix, NodeId, ObjectPath};
use glassdb_storage::{CachedStore, CurrentState, LeafBody, LockType, Node, Timeline};

mod batching_tests;
mod capacity_tests;
mod direct_commit_tests;
mod in_doubt_fence_tests;
mod in_doubt_outcome_tests;
mod late_joiner_tests;
mod lost_leaf_cas_tests;
mod round_tests;

const COLL: &str = "coordp";

fn collection() -> CollectionAddress {
    CollectionAddress::root(COLL)
}

fn node_id(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

fn leaf_id() -> NodeId {
    node_id(0)
}

// Every coordination round in these tests targets one leaf object. A
// standalone node `_n/<node-id>` is the cleanest stand-in: it carries only key
// entries (no collection metadata), exactly what leaf mutation planning operates on.
fn leaf_path() -> ObjectPath {
    ObjectPath::Node {
        collection: collection(),
        id: leaf_id(),
    }
}

fn leaf() -> ObjectPath {
    leaf_path()
}

// A coordinator over `backend` with its own (large, non-evicting) cache, plus
// the leaf store backing it (a clone sharing the cache, so a test can warm or
// seed the cache the coordinator reads). The returned `Background` must be
// kept alive for the monitor's lifetime.
async fn coord_over(
    backend: Arc<dyn Backend>,
) -> (LeafCoordinator, NodeStore, Timeline, Arc<Background>) {
    coord_over_with(
        backend,
        NodeSizePolicy::default(),
        Arc::new(NoStructuralHints),
    )
    .await
}

async fn coord_over_with(
    backend: Arc<dyn Backend>,
    policy: NodeSizePolicy,
    hinter: Arc<dyn StructuralHinter>,
) -> (LeafCoordinator, NodeStore, Timeline, Arc<Background>) {
    let config = CoordinatorConfig {
        node_size_policy: policy,
        ..CoordinatorConfig::default()
    };
    coord_over_config(backend, config, hinter).await
}

// A coordinator with a near-zero CAS backoff, so an exhaustion regression
// does not pay the production retry delay.
async fn coord_over_fast(
    backend: Arc<dyn Backend>,
) -> (LeafCoordinator, NodeStore, Timeline, Arc<Background>) {
    coord_over_config(backend, fast_retry(), Arc::new(NoStructuralHints)).await
}

fn fast_retry() -> CoordinatorConfig {
    CoordinatorConfig {
        retry: RetryTiming::uniform(glassdb_concurr::RetrySchedule {
            initial_interval: Duration::from_nanos(1),
            max_interval: Duration::from_nanos(1),
        }),
        ..CoordinatorConfig::default()
    }
}

async fn coord_over_config(
    backend: Arc<dyn Backend>,
    config: CoordinatorConfig,
    hinter: Arc<dyn StructuralHinter>,
) -> (LeafCoordinator, NodeStore, Timeline, Arc<Background>) {
    let (coord, nodes, timeline, bg, _mon) =
        coord_and_monitor_over_config(backend, config, hinter).await;
    (coord, nodes, timeline, bg)
}

async fn coord_and_monitor_over_config(
    backend: Arc<dyn Backend>,
    config: CoordinatorConfig,
    hinter: Arc<dyn StructuralHinter>,
) -> (
    LeafCoordinator,
    NodeStore,
    Timeline,
    Arc<Background>,
    Monitor,
) {
    let seed_timeline = Timeline::new();
    let seed_store = NodeStore::new(
        CachedStore::new(backend.clone(), 1 << 20, seed_timeline, None),
        std::num::NonZeroUsize::MIN,
    );
    let _ = seed_store
        .store_node(
            &collection(),
            &leaf_id(),
            &Node::leaf(LeafBody::new()),
            None,
        )
        .await
        .unwrap();

    let mut engine_config = EngineConfig::default();
    engine_config.set_cache_size(1 << 20);
    let foundation =
        AssemblyFixture::new(backend, DbPrefix::try_from(COLL).unwrap(), &engine_config);
    let timeline = foundation.timeline.clone();
    let bg = foundation.background.clone();
    let mon = foundation.monitor.clone();
    let nodes = foundation.nodes.clone();
    let key_state = KeyStateResolver::new(mon.clone());
    let coord = LeafCoordinator::with_hinter(
        nodes.clone(),
        foundation.yield_requests.clone(),
        key_state,
        mon.clone(),
        foundation.marks.clone(),
        config,
        hinter,
    );
    (coord, nodes, timeline, bg, mon)
}

// A cold leaf store over `backend` (its own empty cache), for asserting what
// actually landed in storage without touching the coordinator's cache.
fn cold_store(backend: Arc<dyn Backend>) -> NodeStore {
    let timeline = Timeline::new();
    NodeStore::new(
        CachedStore::new(backend, 1 << 20, timeline, None),
        std::num::NonZeroUsize::MIN,
    )
}

fn entry(key: &[u8], typ: LockType, holder: Option<&TxId>, writer: Option<&TxId>) -> LeafEntry {
    let mut entry =
        LeafEntry::new(key).with_current(writer.map_or(CurrentState::Absent, |writer| {
            CurrentState::External { writer: *writer }
        }));
    match (typ, holder) {
        (LockType::None | LockType::Unknown, None) => {}
        (LockType::Read, Some(holder)) => entry.acquire_read_lock(*holder),
        (LockType::Write, Some(holder)) => entry.replace_write_lock(*holder),
        (LockType::Create, Some(holder)) => entry.replace_create_lock(*holder),
        _ => panic!("test entry requires a valid lock shape"),
    }
    entry
}

// Replaces the leaf's entries with exactly `entries` (a plain CAS, no
// coordinator).
async fn store_leaf_entries(store: &NodeStore, path: &ObjectPath, entries: Vec<LeafEntry>) {
    let _ = store
        .store_node(
            &collection(),
            &leaf_id(),
            &Node::leaf(LeafBody::new()),
            None,
        )
        .await
        .unwrap();
    let loaded = store.load_leaf(path, Requirement::ANY).await.unwrap();
    let leaf = LeafBody::from_entries(entries);
    let mut edit = loaded.into_edit();
    edit.set_entries(leaf);
    assert!(store.commit_leaf(edit).await.unwrap().is_applied());
}

async fn replace_leaf_node(store: &NodeStore, node: &Node) {
    let observed = store
        .reads()
        .load_node_state(&collection(), &leaf_id(), Requirement::ANY)
        .await
        .unwrap();
    assert!(
        store
            .store_node(&collection(), &leaf_id(), node, Some(&observed))
            .await
            .unwrap()
    );
}

fn leaf_reads(log: &OpLog) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|r| (r.op == "read" || r.op == "read_if_modified") && r.path.contains("/_n/"))
        .count()
}

fn leaf_stores(log: &OpLog) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|r| {
            (r.op == "write_if" || r.op == "write_if_not_exists") && r.path.contains("/_n/")
        })
        .count()
}

// Loads the leaf's entries from a cold store, for asserting what landed.
async fn cold_entries(store: &NodeStore, path: &ObjectPath) -> LeafBody {
    store
        .load_leaf(path, Requirement::ANY)
        .await
        .unwrap()
        .entries()
        .clone()
}

// Stages a write lock for `tx` on `key`, preserving any fields already staged.
struct StageLock {
    key: Vec<u8>,
    tx: TxId,
    admission: StageAdmission,
}

#[async_trait::async_trait]
impl MemberPolicy for StageLock {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        let mut e = staged
            .entry(&self.key)
            .cloned()
            .unwrap_or_else(|| entry(&self.key, LockType::None, None, None));
        if self.admission == StageAdmission::AddsEntries {
            e.replace_create_lock(self.tx);
        } else {
            e.replace_write_lock(self.tx);
        }
        let mut draft = staged.draft();
        let prior_generation = draft.locks().membership_generation();
        draft.put(self.key.clone(), e);
        Ok(draft.stage(
            self.admission,
            MemberOutcome::Locked {
                typ: LockType::Write,
                membership: LockType::None,
                prior_generation,
            },
        ))
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn adds_holders(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        MemberOutcome::Conflict
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        vec![self.key.as_slice()]
    }
}

impl LeafOperation for StageLock {
    type Output = bool;

    fn path(&self) -> &ObjectPath {
        static PATH: std::sync::OnceLock<ObjectPath> = std::sync::OnceLock::new();
        PATH.get_or_init(leaf)
    }

    fn id(&self) -> &TxId {
        &self.tx
    }

    fn requirement(&self) -> Requirement {
        Requirement::ANY
    }

    fn complete(&self, outcome: Option<CoordinatedOutcome>) -> Result<Self::Output, TransError> {
        Ok(matches!(
            outcome,
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Locked { .. },
                evidence: Some(CoordinationEvidence::Installed(_)),
                ..
            })
        ))
    }
}

// Stages nothing; always delivers a best-effort `Released`.
struct SkipRelease;

#[async_trait::async_trait]
impl MemberPolicy for SkipRelease {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        _staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        Ok(Step::Skip {
            outcome: MemberOutcome::Released {
                superseded: Vec::new(),
            },
        })
    }

    fn reorderable(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        MemberOutcome::Released {
            superseded: Vec::new(),
        }
    }
}

// A hook that parks the next leaf read while armed, letting a second submitter merge.
struct Gate {
    notify: Arc<tokio::sync::Notify>,
    armed: std::sync::atomic::AtomicBool,
}

impl Gate {
    fn wrap(inner: Arc<dyn Backend>) -> (Arc<HookBackend>, Arc<Self>) {
        let gate = Arc::new(Gate {
            notify: Arc::new(tokio::sync::Notify::new()),
            armed: std::sync::atomic::AtomicBool::new(false),
        });
        let backend = HookBackend::new(inner);
        backend.set_before({
            let gate = gate.clone();
            move |op| {
                let wait = matches!(
                    op,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                ) && gate.armed.swap(false, std::sync::atomic::Ordering::SeqCst);
                let notify = gate.notify.clone();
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

    fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release(&self) {
        self.notify.notify_one();
    }
}

// Faults the first leaf CAS as in-doubt and lets every later one through.
fn in_doubt_then_ok(inner: Arc<dyn Backend>) -> Arc<HookBackend> {
    let backend = HookBackend::new(inner);
    let leaf_cas = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    backend.set_before(move |op| {
        let result = match op {
            BackendOp::WriteIf { path, .. } if path.contains("/_n/") || path.ends_with("/_r") => {
                match leaf_cas.fetch_add(1, Ordering::SeqCst) {
                    0 => Err(glassdb_backend::BackendError::Unavailable(
                        "simulated in-doubt leaf CAS".into(),
                    )),
                    _ => Ok(()),
                }
            }
            _ => Ok(()),
        };
        let future: HookFuture = Box::pin(async move { result });
        future
    });
    backend
}

// Publishes `key`'s current value as a direct commit marker (ADR-051).
struct StageInline {
    key: Vec<u8>,
    tx: TxId,
    value: Arc<[u8]>,
}

impl StageInline {
    fn direct(key: &[u8], tx: &TxId, value: &[u8]) -> Self {
        Self {
            key: key.to_vec(),
            tx: *tx,
            value: Arc::from(value),
        }
    }
}

#[async_trait]
impl MemberPolicy for StageInline {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        let e = LeafEntry::new(self.key.clone()).with_current(CurrentState::Inline {
            writer: self.tx,
            value: self.value.clone(),
        });
        let mut draft = staged.draft();
        draft.put(self.key.clone(), e);
        Ok(draft.stage(
            StageAdmission::InlinePublication {
                adds_key: false,
                pressure_hint: true,
            },
            MemberOutcome::Landed,
        ))
    }

    fn reorderable(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        MemberOutcome::Conflict
    }

    fn direct_publication_keys(&self) -> Vec<&[u8]> {
        vec![self.key.as_slice()]
    }
}

struct CapacityAfterInDoubt {
    key: Vec<u8>,
    tx: TxId,
    evaluations: std::sync::atomic::AtomicUsize,
    recovers_non_landing: bool,
}

#[async_trait]
impl MemberPolicy for CapacityAfterInDoubt {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        let evaluation = self.evaluations.fetch_add(1, Ordering::SeqCst);
        let in_doubt = matches!(ctx.cause, ReloadCause::Reloaded { in_doubt: true, .. });
        if in_doubt && !self.recovers_non_landing {
            return Ok(Step::Skip {
                outcome: MemberOutcome::InDoubt(
                    "capacity changed after an unreconciled CAS".into(),
                ),
            });
        }
        let value: Arc<[u8]> = if evaluation == 0 {
            Arc::from(b"x".as_slice())
        } else {
            Arc::from(vec![b'x'; 128])
        };
        let entry = LeafEntry::new(self.key.clone()).with_current(CurrentState::Inline {
            writer: self.tx,
            value,
        });
        let mut draft = staged.draft();
        draft.put(self.key.clone(), entry);
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed))
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("capacity changed after in-doubt CAS".into())
        } else {
            MemberOutcome::Moved
        }
    }
}

/// Room for the node sequence of a stored node: a tag and the widest
/// varint of a random 32-bit start (ADR-109). A node that a test builds
/// has sequence 0, which takes no room.
const SEQUENCE_ROOM: usize = 6;

// A commit-shaped policy that stages once, then refuses to restage until
// its in-doubt CAS can be reconciled. Records the later evaluation's cause so
// tests can pin the coordinator's sticky attribution.
struct StickyCommitProbe {
    key: Vec<u8>,
    tx: TxId,
    evaluations: std::sync::atomic::AtomicUsize,
    seen_in_doubt: Arc<Mutex<Option<bool>>>,
}

#[async_trait::async_trait]
impl MemberPolicy for StickyCommitProbe {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        if self.evaluations.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut draft = staged.draft();
            draft.put(
                self.key.clone(),
                entry(&self.key, LockType::Write, Some(&self.tx), None),
            );
            return Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed));
        }
        let in_doubt = matches!(ctx.cause, ReloadCause::Reloaded { in_doubt: true, .. });
        *self.seen_in_doubt.lock().unwrap() = Some(in_doubt);
        let outcome = if in_doubt {
            MemberOutcome::InDoubt("lost race after in-doubt CAS".into())
        } else {
            MemberOutcome::Moved
        };
        Ok(Step::Skip { outcome })
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("round ended after in-doubt CAS".into())
        } else {
            MemberOutcome::Moved
        }
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        vec![self.key.as_slice()]
    }
}
