use std::time::Duration;

use super::*;

use crate::engine::{AssemblyFixture, EngineConfig};

use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend};
use glassdb_concurr::Background;
use glassdb_data::{CollectionAddress, DbPrefix, NodeId, ObjectPath};
use glassdb_storage::{CachedStore, CurrentState, LeafBody, LockType, Node, Timeline};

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

// As `coord_over`, and also returns the monitor that the coordinator uses.
async fn coord_and_monitor_over(
    backend: Arc<dyn Backend>,
) -> (LeafCoordinator, NodeStore, Monitor, Arc<Background>) {
    let (coord, nodes, _timeline, bg, mon) = coord_and_monitor_over_config(
        backend,
        CoordinatorConfig::default(),
        Arc::new(NoStructuralHints),
    )
    .await;
    (coord, nodes, mon, bg)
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

// Each member records its id and the previously staged keys so tests can
// check evaluation order and which admitted changes later members observe.
type PolicyTrace = Arc<Mutex<Vec<(TxId, Vec<Vec<u8>>)>>>;

// Retains the state seen during evaluation to check ordered staging.
struct Recorder {
    key: Vec<u8>,
    tx: TxId,
    trace: PolicyTrace,
}

#[async_trait::async_trait]
impl MemberPolicy for Recorder {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        self.trace
            .lock()
            .unwrap()
            .push((self.tx, staged.entries().keys().cloned().collect()));
        let mut draft = staged.draft();
        draft.put(
            self.key.clone(),
            entry(&self.key, LockType::None, None, Some(&self.tx)),
        );
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed))
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        MemberOutcome::Conflict
    }
}

// A policy whose outcome exposes the state used for its decision.
struct RequirementProbe {
    tx: TxId,
    stage_until_present: bool,
    dependency: Option<(NodeStore, ObjectPath)>,
    requirements: Arc<Mutex<Vec<Requirement>>>,
}

#[async_trait]
impl MemberPolicy for RequirementProbe {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        self.requirements.lock().unwrap().push(ctx.requirement);
        if self.stage_until_present && !staged.entries().contains_key(b"driver".as_slice()) {
            return StageLock {
                tx: self.tx,
                key: b"driver".to_vec(),
                admission: StageAdmission::ExistingKeys,
            }
            .resolve(ctx, staged)
            .await;
        }
        let has_peer = match &self.dependency {
            Some((nodes, path)) => nodes
                .load_leaf(path, ctx.requirement)
                .await?
                .entries()
                .lookup(b"peer")
                .is_some(),
            None => staged.entries().contains_key(b"peer".as_slice()),
        };
        Ok(Step::Skip {
            outcome: if has_peer {
                MemberOutcome::Wait(TxId::with_priority(3, b"peer"))
            } else {
                MemberOutcome::Released {
                    superseded: Vec::new(),
                }
            },
        })
    }

    fn reorderable(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _in_doubt: bool) -> MemberOutcome {
        MemberOutcome::Conflict
    }
}

fn park_read_reply(
    backend: &HookBackend,
    path: ObjectPath,
    read_number: usize,
) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let reads = std::sync::atomic::AtomicUsize::new(0);
    backend.set_after({
        let entered = entered.clone();
        let release = release.clone();
        move |op, _| {
            let park = matches!(
                op,
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
            ) && op.path() == path.to_string()
                && reads.fetch_add(1, Ordering::SeqCst) + 1 == read_number;
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                if park {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });
    (entered, release)
}

async fn wait_for_joiner(coord: &LeafCoordinator) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if coord.dedup_snapshot().iter().any(|snapshot| {
                snapshot.batch_count + snapshot.pending_count + snapshot.queue_count == 2
            }) {
                return;
            }
            rt::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy)]
enum JoinedLeafChange {
    Unchanged,
    Entry,
    Index,
}

async fn joined_no_change_plan(retry: bool, change: JoinedLeafChange) {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let recorder = RecordingBackend::new(hooks.clone());
    let operations = recorder.log();
    let (coord, _nodes, timeline, _bg) = coord_over_fast(Arc::new(recorder)).await;
    let driver_id = TxId::with_priority(1, b"driver");
    if retry {
        hooks.set_before({
            let memory = memory.clone();
            let first = std::sync::atomic::AtomicBool::new(true);
            move |op| {
                let conflict = matches!(op, BackendOp::WriteIf { .. })
                    && op.path() == leaf().to_string()
                    && first.swap(false, Ordering::SeqCst);
                let peer = cold_store(memory.clone());
                let driver_id = driver_id;
                Box::pin(async move {
                    if conflict {
                        store_leaf_entries(
                            &peer,
                            &leaf(),
                            vec![entry(b"driver", LockType::Write, Some(&driver_id), None)],
                        )
                        .await;
                    }
                    Ok(())
                })
            }
        });
    }
    let (entered, release) = park_read_reply(&hooks, leaf(), if retry { 2 } else { 1 });
    operations.lock().unwrap().clear();
    let driver = tokio::spawn({
        let coord = coord.clone();
        async move {
            coord
                .submit_leaf(
                    &leaf(),
                    &driver_id,
                    Arc::new(RequirementProbe {
                        tx: driver_id,
                        stage_until_present: retry,
                        dependency: None,
                        requirements: Arc::default(),
                    }),
                    Requirement::ANY,
                )
                .await
        }
    });
    entered.notified().await;
    let peer = cold_store(memory);
    if matches!(change, JoinedLeafChange::Entry) {
        let loaded = peer.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
        let mut entries = loaded.entries().entries().cloned().collect::<Vec<_>>();
        entries.push(entry(
            b"peer",
            LockType::Write,
            Some(&TxId::with_priority(3, b"peer")),
            None,
        ));
        let mut edit = loaded.into_edit();
        edit.set_entries(LeafBody::from_entries(entries));
        assert!(peer.commit_leaf(edit).await.unwrap().is_applied());
    }
    if matches!(change, JoinedLeafChange::Index) {
        let child = node_id(2);
        assert!(
            peer.store_node(&collection(), &child, &Node::leaf(LeafBody::new()), None)
                .await
                .unwrap()
        );
        replace_leaf_node(
            &peer,
            &Node::index(glassdb_storage::IndexNode::from_children([(
                Vec::new(),
                child,
            )])),
        )
        .await;
    }
    let barrier = timeline.currentness_barrier();
    let requirement = Requirement::after(barrier);
    let requirements = Arc::new(Mutex::new(Vec::new()));
    let joiner = tokio::spawn({
        let coord = coord.clone();
        let requirements = requirements.clone();
        async move {
            let tx = TxId::with_priority(2, b"joiner");
            coord
                .submit_leaf(
                    &leaf(),
                    &tx,
                    Arc::new(RequirementProbe {
                        tx,
                        stage_until_present: false,
                        dependency: None,
                        requirements,
                    }),
                    requirement,
                )
                .await
        }
    });
    wait_for_joiner(&coord).await;
    release.notify_one();
    driver.await.unwrap().unwrap();
    let outcome = joiner.await.unwrap().unwrap().unwrap();
    if matches!(change, JoinedLeafChange::Index) {
        assert!(matches!(outcome.outcome, MemberOutcome::Conflict));
        assert!(
            outcome.evidence.is_none(),
            "an index reroute must not carry leaf evidence"
        );
        assert_eq!(*requirements.lock().unwrap(), [requirement]);
        assert_eq!(leaf_reads(&operations), 2);
        assert_eq!(leaf_stores(&operations), 0);
        coord.close().await;
        return;
    }
    let observed = outcome.evidence.unwrap().into_observation();
    assert!(
        observed.is_current_after(barrier),
        "the joined member received insufficient leaf evidence"
    );
    if matches!(change, JoinedLeafChange::Entry) {
        assert!(
            matches!(outcome.outcome, MemberOutcome::Wait(ref id) if id == &TxId::with_priority(3, b"peer")),
            "the old no-change plan must be rebuilt after the leaf changes"
        );
    } else {
        assert!(matches!(outcome.outcome, MemberOutcome::Released { .. }));
    }
    assert_eq!(
        *requirements.lock().unwrap(),
        vec![
            requirement;
            if matches!(change, JoinedLeafChange::Entry) {
                2
            } else {
                1
            }
        ]
    );
    assert_eq!(leaf_reads(&operations), if retry { 3 } else { 2 });
    assert_eq!(leaf_stores(&operations), usize::from(retry));
    assert_eq!(coord.stats_and_reset().rounds, 1);
    coord.close().await;
}

#[tokio::test]
async fn late_joiner_rechecks_a_changed_leaf_before_no_change_completion() {
    joined_no_change_plan(false, JoinedLeafChange::Entry).await;
}

#[tokio::test]
async fn late_joiner_checks_an_unchanged_leaf_without_repeating_resolution() {
    joined_no_change_plan(false, JoinedLeafChange::Unchanged).await;
}

#[tokio::test]
async fn late_joiner_keeps_its_requirement_after_a_cas_retry() {
    joined_no_change_plan(true, JoinedLeafChange::Entry).await;
}

#[tokio::test]
async fn late_joiner_reroutes_when_the_no_change_check_finds_an_index() {
    joined_no_change_plan(false, JoinedLeafChange::Index).await;
}

struct ValidateOnce {
    timeline: Timeline,
    requested: Mutex<Option<Requirement>>,
}

#[async_trait]
impl MemberPolicy for ValidateOnce {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        {
            let mut requested = self.requested.lock().unwrap();
            if requested.is_none() {
                let requirement = Requirement::after(self.timeline.currentness_barrier());
                *requested = Some(requirement);
                return Err(TransError::ValidateRetry(requirement));
            }
        }
        SkipRelease.resolve(ctx, staged).await
    }

    fn reorderable(&self) -> bool {
        true
    }

    fn exhausted_outcome(&self, _: bool) -> MemberOutcome {
        MemberOutcome::Conflict
    }
}

#[tokio::test]
async fn an_any_joiner_preserves_a_policy_retry_requirement() {
    let hooks = HookBackend::new(Arc::new(MemoryBackend::new()));
    let recorder = RecordingBackend::new(hooks.clone());
    let operations = recorder.log();
    let (coord, _, timeline, _bg) = coord_over_fast(Arc::new(recorder)).await;
    let policy = Arc::new(ValidateOnce {
        timeline,
        requested: Mutex::new(None),
    });
    let (entered, release) = park_read_reply(&hooks, leaf(), 2);
    operations.lock().unwrap().clear();
    let driver = tokio::spawn({
        let coord = coord.clone();
        let policy = policy.clone();
        async move {
            coord
                .submit_leaf(
                    &leaf(),
                    &TxId::with_priority(1, b"driver"),
                    policy,
                    Requirement::ANY,
                )
                .await
        }
    });
    entered.notified().await;
    let requirement = policy.requested.lock().unwrap().unwrap();
    let requirements = Arc::new(Mutex::new(Vec::new()));
    let joiner = tokio::spawn({
        let coord = coord.clone();
        let requirements = requirements.clone();
        async move {
            let tx = TxId::with_priority(2, b"joiner");
            coord
                .submit_leaf(
                    &leaf(),
                    &tx,
                    Arc::new(RequirementProbe {
                        tx,
                        stage_until_present: false,
                        dependency: None,
                        requirements,
                    }),
                    Requirement::ANY,
                )
                .await
        }
    });
    wait_for_joiner(&coord).await;
    release.notify_one();
    driver.await.unwrap().unwrap();
    let outcome = joiner.await.unwrap().unwrap().unwrap();
    assert!(
        outcome
            .evidence
            .unwrap()
            .into_observation()
            .satisfies(requirement)
    );
    assert_eq!(*requirements.lock().unwrap(), [requirement]);
    assert_eq!(leaf_reads(&operations), 2);
    assert_eq!(leaf_stores(&operations), 0);
    assert_eq!(coord.stats_and_reset().rounds, 1);
    coord.close().await;
}

#[tokio::test]
async fn a_missing_leaf_load_does_not_absorb_a_late_bounded_member() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let (coord, _, timeline, _bg) = coord_over(hooks.clone()).await;
    let id = node_id(7);
    let path = ObjectPath::Node {
        collection: collection(),
        id,
    };
    let (entered, release) = park_read_reply(&hooks, path.clone(), 1);
    let driver = tokio::spawn({
        let coord = coord.clone();
        let path = path.clone();
        async move {
            coord
                .submit_leaf(
                    &path,
                    &TxId::with_priority(1, b"driver"),
                    Arc::new(SkipRelease),
                    Requirement::ANY,
                )
                .await
        }
    });
    entered.notified().await;
    assert!(
        cold_store(memory)
            .store_node(&collection(), &id, &Node::leaf(LeafBody::new()), None)
            .await
            .unwrap()
    );
    let barrier = timeline.currentness_barrier();
    let requirements = Arc::new(Mutex::new(Vec::new()));
    let joiner = tokio::spawn({
        let coord = coord.clone();
        let requirements = requirements.clone();
        async move {
            let tx = TxId::with_priority(2, b"joiner");
            coord
                .submit_leaf(
                    &path,
                    &tx,
                    Arc::new(RequirementProbe {
                        tx,
                        stage_until_present: false,
                        dependency: None,
                        requirements,
                    }),
                    Requirement::after(barrier),
                )
                .await
        }
    });
    wait_for_joiner(&coord).await;
    release.notify_one();
    assert!(matches!(
        driver.await.unwrap(),
        Err(TransError::Storage(StorageError::NotFound))
    ));
    let outcome = joiner.await.unwrap().unwrap().unwrap();
    assert!(
        outcome
            .evidence
            .unwrap()
            .into_observation()
            .is_current_after(barrier)
    );
    assert_eq!(*requirements.lock().unwrap(), [Requirement::after(barrier)]);
    assert_eq!(coord.stats_and_reset().rounds, 2);
    coord.close().await;
}

#[tokio::test]
async fn joined_requirement_bounds_dependencies_while_cas_supplies_leaf_evidence() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooks = HookBackend::new(memory.clone());
    let recorder = RecordingBackend::new(hooks.clone());
    let operations = recorder.log();
    let (coord, nodes, timeline, _bg) = coord_over(Arc::new(recorder)).await;
    let dependency_id = node_id(1);
    let dependency = ObjectPath::Node {
        collection: collection(),
        id: dependency_id,
    };
    assert!(
        nodes
            .store_node(
                &collection(),
                &dependency_id,
                &Node::leaf(LeafBody::new()),
                None
            )
            .await
            .unwrap()
    );
    let (entered, release) = park_read_reply(&hooks, leaf(), 1);
    operations.lock().unwrap().clear();
    let driver = tokio::spawn({
        let coord = coord.clone();
        async move {
            let tx = TxId::with_priority(1, b"driver");
            coord
                .submit_leaf(
                    &leaf(),
                    &tx,
                    Arc::new(StageLock {
                        key: b"driver".to_vec(),
                        tx,
                        admission: StageAdmission::ExistingKeys,
                    }),
                    Requirement::ANY,
                )
                .await
        }
    });
    entered.notified().await;
    let peer = cold_store(memory);
    let mut edit = peer
        .load_leaf(&dependency, Requirement::ANY)
        .await
        .unwrap()
        .into_edit();
    edit.set_entries(LeafBody::from_entries([entry(
        b"peer",
        LockType::Write,
        Some(&TxId::with_priority(3, b"peer")),
        None,
    )]));
    assert!(peer.commit_leaf(edit).await.unwrap().is_applied());
    let barrier = timeline.currentness_barrier();
    let requirements = Arc::new(Mutex::new(Vec::new()));
    let joiner = tokio::spawn({
        let coord = coord.clone();
        let requirements = requirements.clone();
        let dependency = dependency.clone();
        async move {
            let tx = TxId::with_priority(2, b"joiner");
            coord
                .submit_leaf(
                    &leaf(),
                    &tx,
                    Arc::new(RequirementProbe {
                        tx,
                        stage_until_present: false,
                        dependency: Some((nodes, dependency)),
                        requirements,
                    }),
                    Requirement::after(barrier),
                )
                .await
        }
    });
    wait_for_joiner(&coord).await;
    release.notify_one();
    let driver = driver.await.unwrap().unwrap().unwrap();
    let joiner = joiner.await.unwrap().unwrap().unwrap();
    assert!(
        matches!(joiner.outcome, MemberOutcome::Wait(ref id) if id == &TxId::with_priority(3, b"peer")),
        "a leaf CAS cannot repair a dependent read that ignored the joined requirement"
    );
    let expected = joiner.evidence.unwrap().into_observation();
    assert!(expected.is_current_after(barrier));
    assert!(driver.evidence.unwrap().validates(&expected, barrier));
    assert_eq!(*requirements.lock().unwrap(), [Requirement::after(barrier)]);
    let calls = |path: &ObjectPath| {
        operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| op.path == path.to_string())
            .map(|op| op.op)
            .collect::<Vec<_>>()
    };
    assert_eq!(calls(&leaf()), ["read", "write_if"]);
    assert_eq!(calls(&dependency), ["read_if_modified"]);
    assert_eq!(coord.stats_and_reset().rounds, 1);
    coord.close().await;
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

#[derive(Default)]
struct HintCounter {
    calls: std::sync::atomic::AtomicUsize,
}

impl StructuralHinter for HintCounter {
    fn capacity_rejected(&self, _path: &ObjectPath) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn observe_leaf(&self, _path: &ObjectPath, _leaf: &LeafBody) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

// A policy whose create limit is below its content limit.
fn create_limit_policy() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .node_soft_max_bytes(256)
        .node_max_bytes(4096)
        .split_headroom_bytes(512)
        .build()
        .unwrap()
        .with_largest_stage(2048)
}

// `count` committed entries with the keys `k000`, `k001`, and so on.
fn committed_entries(count: usize) -> Vec<LeafEntry> {
    let writer = TxId::with_priority(1, b"writer");
    (0..count)
        .map(|i| {
            entry(
                format!("k{i:03}").as_bytes(),
                LockType::None,
                None,
                Some(&writer),
            )
        })
        .collect()
}

/// Stages one lock on `key` in a leaf that holds `entries`, with a policy
/// whose create limit is below its content limit. Returns whether the leaf
/// admitted the stage.
async fn stage_in_leaf_with(
    entries: Vec<LeafEntry>,
    key: &[u8],
    admission: StageAdmission,
) -> bool {
    let policy = create_limit_policy();
    assert!(policy.create_limit() < policy.content_limit());
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, nodes, _timeline, _bg) =
        coord_over_with(backend, policy, Arc::new(NoStructuralHints)).await;
    let content = Node::leaf(LeafBody::from_entries(entries.clone())).content_encoded_len();
    store_leaf_entries(&nodes, &leaf(), entries).await;
    // The stage of one small key fits under the content limit in every case,
    // so only the content before the stage decides.
    assert!(content + 256 < policy.content_limit());

    let admitted = coord
        .coordinate(StageLock {
            key: key.to_vec(),
            tx: TxId::with_priority(2, b"t"),
            admission,
        })
        .await
        .unwrap();
    coord.close().await;
    admitted
}

// ADR-093: a leaf over the create limit admits no stage that adds entries,
// even when the stage fits under the content limit. Other stages still
// land.
#[tokio::test]
async fn a_leaf_over_the_create_limit_admits_no_new_entries() {
    // The counts come from the encoded content, so that they stay on each
    // side of the create limit when the encoding changes. The admitted
    // leaf keeps one entry of margin, because the stored leaf can encode
    // a little differently from the leaf that the test measures.
    let create_limit = create_limit_policy().create_limit();
    let entry_len = Node::leaf_entry_content_encoded_len(&committed_entries(1)[0]);
    let content =
        |count| Node::leaf(LeafBody::from_entries(committed_entries(count))).content_encoded_len();
    let over = (1..).find(|&count| content(count) > create_limit).unwrap();
    let under = (0..over)
        .rev()
        .find(|&count| content(count) + entry_len <= create_limit)
        .unwrap();
    assert!(
        stage_in_leaf_with(
            committed_entries(under),
            b"new",
            StageAdmission::AddsEntries
        )
        .await
    );
    assert!(
        !stage_in_leaf_with(committed_entries(over), b"new", StageAdmission::AddsEntries).await
    );
    assert!(
        stage_in_leaf_with(
            committed_entries(over),
            b"k000",
            StageAdmission::ExistingKeys
        )
        .await
    );
}

// A split cannot divide a leaf with one entry. So that leaf admits new
// entries over the create limit, while they fit under the content limit.
#[tokio::test]
async fn a_leaf_with_one_entry_over_the_create_limit_admits_new_entries() {
    let create_limit = create_limit_policy().create_limit();
    let writer = TxId::with_priority(1, b"writer");
    let large = (1..)
        .map(|len| entry(&vec![b'k'; len], LockType::None, None, Some(&writer)))
        .find(|entry| Node::leaf_entry_content_encoded_len(entry) > create_limit)
        .unwrap();
    assert!(stage_in_leaf_with(vec![large], b"new", StageAdmission::AddsEntries).await);
}

// A round stages no member that adds holders for a transaction that this
// instance knows as final.
#[tokio::test]
async fn a_round_stages_no_holder_for_a_final_transaction() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, nodes, mon, _bg) = coord_and_monitor_over(backend).await;
    store_leaf_entries(
        &nodes,
        &leaf(),
        vec![entry(b"k", LockType::None, None, None)],
    )
    .await;
    let tx = TxId::with_priority(2, b"wounded");
    mon.begin_tx(&tx);
    assert_eq!(
        mon.preempt_tx(&tx).await.unwrap(),
        crate::monitor::TxFinalStatus::Aborted
    );

    let landed = coord
        .coordinate(StageLock {
            key: b"k".to_vec(),
            tx,
            admission: StageAdmission::ExistingKeys,
        })
        .await
        .unwrap();

    assert!(!landed);
    let leaf = nodes.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
    assert!(
        leaf.entries()
            .lookup(b"k")
            .unwrap()
            .lock_holders()
            .is_empty()
    );
    coord.close().await;
}

// A typed operation drives one CAS and translates its exact precondition
// receipt without exposing the shared outcome vocabulary to its caller.
#[tokio::test]
async fn leaf_stage_is_cas_persisted() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let tx = TxId::with_priority(1, b"t");

    let landed = coord
        .coordinate(StageLock {
            key: b"k".to_vec(),
            tx,
            admission: StageAdmission::ExistingKeys,
        })
        .await
        .unwrap();
    assert!(landed);
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    let e = leaf.lookup(b"k").expect("the staged lock is persisted");
    assert_eq!(e.lock_type(), LockType::Write);
    assert_eq!(e.lock_holders(), std::slice::from_ref(&tx));
}

#[tokio::test]
async fn applied_evidence_keeps_its_installed_state_when_a_peer_writes_before_the_reply() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let backend = HookBackend::new(memory.clone());
    let (coord, nodes, timeline, _bg) = coord_over(backend.clone()).await;
    let barrier = timeline.currentness_barrier();
    let expected = nodes
        .load_leaf(&leaf(), Requirement::ANY)
        .await
        .unwrap()
        .observation()
        .clone();
    backend.set_after(move |operation, outcome| {
        let overwrite = matches!(operation, BackendOp::WriteIf { .. })
            && operation.path() == leaf().to_string()
            && outcome.is_success();
        let peer = cold_store(memory.clone());
        let future: HookFuture = Box::pin(async move {
            if overwrite {
                let loaded = peer.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
                let mut entries = loaded.entries().entries().cloned().collect::<Vec<_>>();
                entries.push(entry(
                    b"peer",
                    LockType::None,
                    None,
                    Some(&TxId::with_priority(2, b"peer")),
                ));
                let mut edit = loaded.into_edit();
                edit.set_entries(LeafBody::from_entries(entries));
                assert!(peer.commit_leaf(edit).await.unwrap().is_applied());
            }
            Ok(())
        });
        future
    });

    let tx = TxId::with_priority(1, b"t");
    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"k".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap()
        .unwrap();
    let evidence = outcome.evidence.unwrap();
    assert!(matches!(&evidence, CoordinationEvidence::Installed(_)));
    assert!(evidence.validates(&expected, barrier));
    let CoordinationEvidence::Installed(receipt) = &evidence else {
        panic!("staged member must retain its CAS receipt");
    };
    let installed = receipt.installed();
    assert_ne!(installed.revision(), expected.revision());
    let entries = installed.value().unwrap().as_leaf().unwrap();
    assert_eq!(entries.lookup(b"k").unwrap().lock_holders(), &[tx]);
    assert!(entries.lookup(b"peer").is_none());

    let current = nodes
        .load_leaf(&leaf(), Requirement::after(timeline.currentness_barrier()))
        .await
        .unwrap();
    assert!(current.entries().lookup(b"peer").is_some());
    assert!(!installed.same_state(current.observation()));
    assert!(!evidence.validates(current.observation(), barrier));
    coord.close().await;
}

// A split can move a key to a right sibling after it was routed to this
// leaf. The coordinator must notice the loaded leaf no longer covers the key
// and re-route (deliver the member's re-route outcome) rather than strand a
// fresh entry in the wrong leaf (ADR-031, M1-S2).
#[tokio::test]
async fn reroutes_when_a_split_moved_the_key_out_of_the_leaf() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, store, _timeline, _bg) = coord_over(backend.clone()).await;

    // Seed the leaf as a shrunk left half: it covers keys < "m" and links to a
    // right sibling. "z" now lives in that sibling, not here.
    let node = Node::leaf(LeafBody::from_entries([entry(
        b"a",
        LockType::None,
        None,
        None,
    )]))
    .with_high_key(Some(b"m".to_vec()))
    .with_right_sibling(Some(node_id(1)));
    replace_leaf_node(&store, &node).await;

    let tx = TxId::with_priority(1, b"t");
    let out = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"z".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    // Re-route: the acquire-shaped policy's exhausted/re-route outcome is a
    // `Conflict`, which its caller turns into release-and-relock.
    assert!(matches!(
        out,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Conflict,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    coord.close().await;

    // The wrong leaf was never mutated: "z" was not stranded here, and the
    // covered key "a" is untouched.
    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(
        leaf.lookup(b"z").is_none(),
        "moved key must not be recreated here"
    );
    assert!(leaf.lookup(b"a").is_some());
}

// A covered key can still be locked: the coverage re-check is transparent
// when the leaf covers the round's keys.
#[tokio::test]
async fn covered_key_is_locked_despite_a_high_key() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, store, _timeline, _bg) = coord_over(backend.clone()).await;

    let node = Node::leaf(LeafBody::new()).with_high_key(Some(b"m".to_vec()));
    replace_leaf_node(&store, &node).await;

    let tx = TxId::with_priority(1, b"t");
    let out = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"a".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(
        out,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Locked { .. },
            evidence: Some(CoordinationEvidence::Installed(_)),
            ..
        })
    ));
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(
        leaf.lookup(b"a").is_some(),
        "a covered key is locked as usual"
    );
}

// A policy that stages nothing (`Skip`) still gets its outcome and the
// loaded observation, but the round issues no CAS.
#[tokio::test]
async fn leaf_skip_delivers_outcome_without_cas() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);
    let (coord, nodes, timeline, _bg) = coord_over(backend).await;
    let barrier = timeline.currentness_barrier();
    let expected = nodes
        .load_leaf(&leaf(), Requirement::after(barrier))
        .await
        .unwrap()
        .observation()
        .clone();
    log.lock().unwrap().clear();
    let tx = TxId::with_priority(1, b"t");

    let out = coord
        .submit_leaf(&leaf(), &tx, Arc::new(SkipRelease), Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(
        &out,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Released { .. },
            evidence: Some(CoordinationEvidence::Observed(_)),
        })
    ));
    let evidence = out.unwrap().evidence.unwrap();
    let CoordinationEvidence::Observed(observation) = &evidence else {
        panic!("skipped member must retain its read observation");
    };
    assert!(observation.same_state(&expected));
    assert!(evidence.validates(&expected, barrier));
    assert!(!evidence.validates(&expected, timeline.currentness_barrier()));
    assert_eq!(leaf_stores(&log), 0, "a skip stages nothing, so no CAS");
    coord.close().await;
}

#[tokio::test]
async fn skipped_member_keeps_read_evidence_when_another_member_applies() {
    let recorder = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = recorder.log();
    let (coord, nodes, timeline, _bg) = coord_over(recorder).await;
    let expected = nodes
        .load_leaf(&leaf(), Requirement::ANY)
        .await
        .unwrap()
        .observation()
        .clone();
    let barrier = timeline.currentness_barrier();
    let requirement = Requirement::after(barrier);
    log.lock().unwrap().clear();

    let tx = TxId::with_priority(1, b"stage");
    let skip = TxId::with_priority(2, b"skip");
    let path = leaf();
    let (staged, skipped) = tokio::join!(
        coord.submit_leaf(
            &path,
            &tx,
            Arc::new(StageLock {
                key: b"k".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            requirement,
        ),
        coord.submit_leaf(&path, &skip, Arc::new(SkipRelease), requirement),
    );

    let applied = staged.unwrap().unwrap().evidence.unwrap();
    let observed = skipped.unwrap().unwrap().evidence.unwrap();
    assert!(matches!(&applied, CoordinationEvidence::Installed(_)));
    assert!(matches!(&observed, CoordinationEvidence::Observed(_)));
    assert!(applied.validates(&expected, barrier));
    let applied = applied.into_observation();
    let observed = observed.into_observation();
    assert!(observed.same_state(&expected));
    assert!(!applied.same_state(&observed));
    assert!(
        applied
            .value()
            .unwrap()
            .as_leaf()
            .unwrap()
            .lookup(b"k")
            .is_some()
    );
    assert_eq!(leaf_reads(&log), 0);
    assert_eq!(leaf_stores(&log), 1);
    assert_eq!(coord.stats_and_reset().rounds, 1);
    coord.close().await;
}

// An entry left with no holder and no committed writer is indistinguishable
// from absent, so the plan's CAS drops it (ADR-029) while
// keeping live current states and newly staged locks.
#[tokio::test]
async fn leaf_prunes_vestigial_entries_on_cas() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let writer = TxId::with_priority(1, b"w");
    store_leaf_entries(
        &nodes,
        &leaf(),
        vec![
            entry(b"vestige", LockType::None, None, None),
            entry(b"live", LockType::None, None, Some(&writer)),
        ],
    )
    .await;

    let tx = TxId::with_priority(2, b"t");
    coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageLock {
                key: b"lock".to_vec(),
                tx,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(
        leaf.lookup(b"vestige").is_none(),
        "the vestigial entry is dropped by the CAS"
    );
    assert!(
        leaf.lookup(b"live").is_some(),
        "the live current state is kept"
    );
    assert!(
        leaf.lookup(b"lock").is_some(),
        "the newly staged lock is kept"
    );
}

// ADR-030 at the coordinator: a lone round's first attempt reuses the cached
// leaf when the submitter asks for `Any` (no backend read), while a current
// lower bound revalidates it with one conditional read.
#[tokio::test]
async fn any_first_attempt_reuses_cache() {
    let recorder = RecordingBackend::new(Arc::new(MemoryBackend::new()));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = Arc::new(recorder);

    // Seed through a separate cache so the coordinator starts cold, then warm
    // its cache with one cold load.
    let writer = TxId::with_priority(1, b"w");
    store_leaf_entries(
        &cold_store(backend.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&writer))],
    )
    .await;
    let (coord, nodes, timeline, _bg) = coord_over(backend.clone()).await;
    nodes
        .load_leaf(&leaf_path(), Requirement::ANY)
        .await
        .unwrap();

    let tx = TxId::with_priority(2, b"t");
    log.lock().unwrap().clear();
    coord
        .submit_leaf(&leaf(), &tx, Arc::new(SkipRelease), Requirement::ANY)
        .await
        .unwrap();
    assert_eq!(
        leaf_reads(&log),
        0,
        "Any serves the cached leaf with no backend read"
    );

    log.lock().unwrap().clear();
    coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(SkipRelease),
            Requirement::after(timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        leaf_reads(&log),
        1,
        "a current bound revalidates the cached leaf once"
    );
    coord.close().await;
}

// The batching window of these tests. It is longer than the paused clock's
// tick, so the offsets below stay exact.
const WINDOW: Duration = Duration::from_millis(10);

// Submits a recorder for `key` at once and returns when its round ends.
fn submit_recorder(
    coord: &LeafCoordinator,
    tx: TxId,
    key: &[u8],
) -> tokio::task::JoinHandle<rt::Instant> {
    let coord = coord.clone();
    let policy = Arc::new(Recorder {
        key: key.to_vec(),
        tx,
        trace: Arc::new(Mutex::new(Vec::new())),
    });
    tokio::spawn(async move {
        let outcome = coord
            .submit_leaf(&leaf(), &tx, policy, Requirement::ANY)
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            })
        ));
        rt::Instant::now()
    })
}

// Submits one member at once and another at `offset`, and returns the
// coordinator rounds and the end of each member's round, from the first
// submission.
async fn rounds_with_window(window: Duration, offset: Duration) -> (u64, [Duration; 2]) {
    let (coord, _nodes, _timeline, _bg) = coord_over_config(
        Arc::new(MemoryBackend::new()),
        CoordinatorConfig {
            batching_window: window,
            ..CoordinatorConfig::default()
        },
        Arc::new(NoStructuralHints),
    )
    .await;
    coord.stats_and_reset();
    let start = rt::Instant::now();
    let first = submit_recorder(&coord, TxId::with_priority(1, b"first"), b"a");
    rt::sleep(offset).await;
    let second = submit_recorder(&coord, TxId::with_priority(2, b"second"), b"b");
    let ends = [
        first.await.unwrap().duration_since(start),
        second.await.unwrap().duration_since(start),
    ];
    let rounds = coord.stats_and_reset().rounds;
    coord.close().await;
    (rounds, ends)
}

// ADR-087: a submission that arrives during the batching window joins the
// round, and the round loads at the end of the window.
#[tokio::test(start_paused = true)]
async fn submission_during_the_window_joins_the_round() {
    let (rounds, ends) = rounds_with_window(WINDOW, Duration::from_millis(4)).await;
    assert_eq!(rounds, 1);
    assert_eq!(ends, [WINDOW, WINDOW]);
}

// ADR-087: a submission that arrives after the window needs its own round,
// which also waits for the window.
#[tokio::test(start_paused = true)]
async fn submission_after_the_window_takes_its_own_round() {
    let late = WINDOW + Duration::from_millis(4);
    let (rounds, ends) = rounds_with_window(WINDOW, late).await;
    assert_eq!(rounds, 2);
    assert_eq!(ends, [WINDOW, late + WINDOW]);
}

// ADR-087: a zero window gives a round only one yield.
#[tokio::test(start_paused = true)]
async fn zero_window_starts_a_round_at_once() {
    let joins = Duration::from_millis(4);
    let (rounds, ends) = rounds_with_window(Duration::ZERO, joins).await;
    assert_eq!(rounds, 2);
    assert_eq!(ends, [Duration::ZERO, joins]);
}

// ADR-028: two transactions contending the same leaf merge into one round —
// a single shared load and a single CAS — planned oldest-first, with the
// younger member observing the older's staged entry (threading).
#[tokio::test(start_paused = true)]
async fn same_leaf_submits_merge_into_one_round() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let recorder = Arc::new(RecordingBackend::new(backend));
    let log = recorder.log();
    let (coord, _nodes, _timeline, _bg) = coord_over(recorder as Arc<dyn Backend>).await;
    log.lock().unwrap().clear();

    let trace: PolicyTrace = Arc::new(Mutex::new(Vec::new()));
    let old = TxId::with_priority(1, b"old");
    let young = TxId::with_priority(2, b"young");

    // The older member submits first, becomes the dedup driver, and parks in
    // the gated load; the younger then queues into that open batch.
    gate.arm();
    let (c1, t1, tr1) = (coord.clone(), old, trace.clone());
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(Recorder {
                key: b"a".to_vec(),
                tx: t1,
                trace: tr1,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;

    let (c2, t2, tr2) = (coord.clone(), young, trace.clone());
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(Recorder {
                key: b"b".to_vec(),
                tx: t2,
                trace: tr2,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        driver.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            ..
        })
    ));
    assert!(matches!(
        joiner.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            ..
        })
    ));

    assert_eq!(leaf_reads(&log), 1, "both members share one leaf load");
    assert_eq!(leaf_stores(&log), 1, "both members land in one CAS");
    coord.close().await;

    let trace = trace.lock().unwrap();
    assert_eq!(trace.len(), 2, "both policies are evaluated once");
    assert_eq!(trace[0].0, old, "the older member is evaluated first");
    assert_eq!(trace[1].0, young);
    assert!(
        trace[1].1.contains(&b"a".to_vec()),
        "the younger member observes the older's staged entry"
    );
}

type PeerChange = fn(&Node) -> Node;

// Before each of the next `wins` leaf CASes, a peer replaces the leaf with
// `change` applied to its current node, so that CAS is rejected.
fn peer_wins_leaf_cas(
    inner: Arc<dyn Backend>,
    change: PeerChange,
) -> (Arc<HookBackend>, Arc<std::sync::atomic::AtomicUsize>) {
    let wins = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peer = cold_store(inner.clone());
    let backend = HookBackend::new(inner);
    backend.set_before({
        let wins = wins.clone();
        move |op| {
            let fire = matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_n/"))
                && wins
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |wins| {
                        wins.checked_sub(1)
                    })
                    .is_ok();
            let peer = peer.clone();
            let future: HookFuture = Box::pin(async move {
                if fire {
                    let observed = peer
                        .reads()
                        .load_node_state(&collection(), &leaf_id(), Requirement::ANY)
                        .await
                        .unwrap();
                    let node = change(observed.value().unwrap());
                    assert!(
                        peer.store_node(&collection(), &leaf_id(), &node, Some(&observed))
                            .await
                            .unwrap()
                    );
                }
                Ok(())
            });
            future
        }
    });
    (backend, wins)
}

// Returns `node` with a peer's committed write of `key`.
// Each call commits a new writer, so every peer write changes the leaf. A
// repeated writer would restore the same bytes, and on a backend whose
// revisions depend on content, also the same revision.
fn with_peer_writer(node: &Node, key: &[u8]) -> Node {
    static PEER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let writer = TxId::with_priority(9, &PEER.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    let mut entries: BTreeMap<_, _> = node
        .as_leaf()
        .unwrap()
        .entries()
        .map(|entry| (entry.key.clone(), entry.clone()))
        .collect();
    entries.insert(
        key.to_vec(),
        entry(key, LockType::None, None, Some(&writer)),
    );
    let mut node = node.clone();
    node.set_leaf(LeafBody::from_entries(entries.into_values()))
        .unwrap();
    node
}

const LEAF_LOAD: Duration = Duration::from_millis(10);
const LEAF_CAS: Duration = Duration::from_millis(30);

// Delays each leaf load and leaf CAS, so that a submission can arrive
// during either step of a round.
fn slow_leaf_backend() -> Arc<dyn Backend> {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    backend.set_before(|op| {
        let delay = match op {
            BackendOp::Read { path } | BackendOp::ReadIfModified { path, .. }
                if path.contains("/_n/") =>
            {
                LEAF_LOAD
            }
            BackendOp::WriteIf { path, .. } if path.contains("/_n/") => LEAF_CAS,
            _ => Duration::ZERO,
        };
        Box::pin(async move {
            rt::sleep(delay).await;
            Ok(())
        })
    });
    backend
}

fn spawn_lock(
    coord: &LeafCoordinator,
    key: &[u8],
    priority: u64,
) -> tokio::task::JoinHandle<Result<bool, TransError>> {
    let coord = coord.clone();
    let operation = StageLock {
        key: key.to_vec(),
        tx: TxId::with_priority(priority, key),
        admission: StageAdmission::ExistingKeys,
    };
    tokio::spawn(async move { coord.coordinate(operation).await })
}

#[derive(Default)]
struct LostCasRecorder {
    lost_rounds: Mutex<Vec<BTreeSet<Vec<u8>>>>,
}

impl LostCasRecorder {
    fn lost_rounds(&self) -> Vec<BTreeSet<Vec<u8>>> {
        self.lost_rounds.lock().unwrap().clone()
    }
}

impl StructuralHinter for LostCasRecorder {
    fn observe_leaf(&self, _path: &ObjectPath, _leaf: &LeafBody) {}

    fn capacity_rejected(&self, _path: &ObjectPath) {}

    fn lost_leaf_cas(&self, path: &ObjectPath, round_keys: &BTreeSet<Vec<u8>>) {
        assert_eq!(path, &leaf_path());
        self.lost_rounds.lock().unwrap().push(round_keys.clone());
    }
}

// A coordinator over a leaf with `entries`, whose next `wins` leaf CASes
// lose to `change` of a peer.
async fn coord_losing_cas(
    entries: Vec<LeafEntry>,
    change: PeerChange,
    wins: usize,
) -> (LeafCoordinator, Arc<LostCasRecorder>, Arc<Background>) {
    let hints = Arc::new(LostCasRecorder::default());
    let inner = slow_leaf_backend();
    store_leaf_entries(&cold_store(inner.clone()), &leaf(), entries).await;
    let (backend, peer_wins) = peer_wins_leaf_cas(inner, change);
    let (coord, _nodes, _timeline, bg) =
        coord_over_config(backend, fast_retry(), hints.clone()).await;
    peer_wins.store(wins, Ordering::SeqCst);
    (coord, hints, bg)
}

// ADR-085: a leaf CAS lost to other keys reaches the hinter with the keys
// of the round. A loss to the same keys does not, because a split cannot
// remove it.
#[tokio::test(start_paused = true)]
async fn lost_leaf_cas_on_other_keys_is_reported() {
    let cases: [(&str, PeerChange, bool); 2] = [
        ("other key", |node| with_peer_writer(node, b"b"), true),
        ("same key", |node| with_peer_writer(node, b"a"), false),
    ];
    for (name, change, reported) in cases {
        let seed = TxId::with_priority(1, b"seed");
        let entries = vec![
            entry(b"a", LockType::None, None, Some(&seed)),
            entry(b"b", LockType::None, None, Some(&seed)),
        ];
        let (coord, hints, _bg) = coord_losing_cas(entries, change, 1).await;

        assert!(
            spawn_lock(&coord, b"a", 2).await.unwrap().unwrap(),
            "{name}"
        );
        coord.close().await;

        let expected = if reported {
            vec![BTreeSet::from([b"a".to_vec()])]
        } else {
            Vec::new()
        };
        assert_eq!(hints.lost_rounds(), expected, "{name}");
    }
}

// ADR-110: only the round that starves knows that it starves, so a round
// whose `REJECTIONS_TO_REQUEST` leaf CASes in a row another writer
// rejects must write the yield request of its instance. Fewer rejections
// happen without starvation. A change of the node alone, such as a split,
// shows no other writer. An instance whose earlier leaf CASes landed
// races fairly and does not starve. None of these must write a request.
#[tokio::test(start_paused = true)]
async fn a_round_whose_leaf_cas_keeps_failing_asks_the_other_instances_to_yield() {
    // (name, the change of the peer, rejections, the keys of earlier
    // rounds that land, whether the instance requests)
    type Case = (
        &'static str,
        PeerChange,
        u32,
        &'static [&'static [u8]],
        bool,
    );
    let cases: [Case; 4] = [
        (
            "fewer rejections",
            |node| with_peer_writer(node, b"b"),
            REJECTIONS_TO_REQUEST - 1,
            &[],
            false,
        ),
        (
            "rejections by a writer",
            |node| with_peer_writer(node, b"b"),
            REJECTIONS_TO_REQUEST,
            &[],
            true,
        ),
        (
            "node changes",
            |node| node.clone(),
            REJECTIONS_TO_REQUEST,
            &[],
            false,
        ),
        (
            "earlier rounds landed",
            |node| with_peer_writer(node, b"b"),
            REJECTIONS_TO_REQUEST,
            // Far more than one in `LANDED_SHARE` of the outcomes.
            &[b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j"],
            false,
        ),
    ];
    for (name, change, rejections, landed, requested) in cases {
        let inner = slow_leaf_backend();
        let seed = TxId::with_priority(1, b"seed");
        store_leaf_entries(
            &cold_store(inner.clone()),
            &leaf(),
            vec![
                entry(b"a", LockType::None, None, Some(&seed)),
                entry(b"b", LockType::None, None, Some(&seed)),
                entry(b"c", LockType::None, None, Some(&seed)),
                entry(b"d", LockType::None, None, Some(&seed)),
                entry(b"e", LockType::None, None, Some(&seed)),
                entry(b"f", LockType::None, None, Some(&seed)),
                entry(b"g", LockType::None, None, Some(&seed)),
                entry(b"h", LockType::None, None, Some(&seed)),
                entry(b"i", LockType::None, None, Some(&seed)),
                entry(b"j", LockType::None, None, Some(&seed)),
            ],
        )
        .await;
        let (backend, peer_wins) = peer_wins_leaf_cas(inner.clone(), change);
        let (coord, _nodes, _timeline, _bg) =
            coord_over_config(backend, fast_retry(), Arc::new(NoStructuralHints)).await;
        for key in landed {
            assert!(spawn_lock(&coord, key, 3).await.unwrap().unwrap(), "{name}");
        }
        coord.stats_and_reset();
        peer_wins.store(rejections as usize, Ordering::SeqCst);

        assert!(spawn_lock(&coord, b"a", 2).await.unwrap().unwrap());
        let retries = coord.stats_and_reset().cas_retries;
        coord.close().await;
        assert_eq!(retries, u64::from(rejections), "{name}");

        let objects = CachedStore::new(inner, 1 << 20, Timeline::new(), None);
        let requests = YieldRequestStore::new(objects)
            .read(&collection())
            .await
            .unwrap();
        assert_eq!(!requests.is_absent(), requested, "{name}");
    }
}

// Regression: the delay before each leaf CAS of a round grew after each
// loss, up to 5 s. When the leaf of a database instance was busy with the
// rounds of another instance, the instance committed nothing for tens of
// seconds. With that schedule, 10 losses took more than 9 s.
#[tokio::test(start_paused = true)]
async fn a_round_that_keeps_losing_sends_its_cas_again_soon() {
    const LOSSES: u32 = 10;
    let inner = slow_leaf_backend();
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(inner.clone()),
        &leaf(),
        vec![
            entry(b"a", LockType::None, None, Some(&seed)),
            entry(b"b", LockType::None, None, Some(&seed)),
        ],
    )
    .await;
    let (backend, peer_wins) = peer_wins_leaf_cas(inner, |node| with_peer_writer(node, b"b"));
    let (coord, _nodes, _timeline, _bg) = coord_over_with(
        backend,
        NodeSizePolicy::default(),
        Arc::new(LostCasRecorder::default()),
    )
    .await;
    peer_wins.store(LOSSES as usize, Ordering::SeqCst);

    let started = rt::Instant::now();
    assert!(spawn_lock(&coord, b"a", 2).await.unwrap().unwrap());
    let took = started.elapsed();
    coord.close().await;

    // Each attempt loads the leaf and sends a CAS, and the peer does the
    // same before it wins. Each loss then waits at most the longest delay
    // of the default contention schedule.
    let attempt = 2 * (LEAF_LOAD + LEAF_CAS);
    let longest_wait = CoordinatorConfig::default().retry.contention.max_interval;
    let bound = (LOSSES + 1) * attempt + LOSSES * longest_wait;
    assert!(took <= bound, "{took:?} > {bound:?}");
}

// Regression: the keys of a round included each key that its CAS changed,
// also a vestigial entry that the CAS only dropped. A loss to a peer write
// of that key then was a loss on the same keys, and was not reported.
#[tokio::test(start_paused = true)]
async fn lost_leaf_cas_on_a_key_that_the_round_only_dropped_is_reported() {
    let seed = TxId::with_priority(1, b"seed");
    let (coord, hints, _bg) = coord_losing_cas(
        vec![
            entry(b"a", LockType::None, None, Some(&seed)),
            entry(b"b", LockType::None, None, None),
        ],
        |node| with_peer_writer(node, b"b"),
        1,
    )
    .await;

    assert!(spawn_lock(&coord, b"a", 2).await.unwrap().unwrap());
    coord.close().await;

    assert_eq!(hints.lost_rounds(), vec![BTreeSet::from([b"a".to_vec()])]);
}

// ADR-051: a direct commit's staged entry is the only record that it ran, so
// a second one on the same key must not stage in the same CAS — it would
// erase the first's evidence inside one in-doubt write. The loser is told it
// did not land and takes a locked commit instead.
#[tokio::test(start_paused = true)]
async fn one_direct_commit_per_key_stages_per_round() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let backend = backend as Arc<dyn Backend>;
    let (coord, _nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");

    // The older member drives the round and parks in the gated load; the
    // younger one queues into that still-open batch.
    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(StageInline::direct(b"k", &t1, b"first")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(StageInline::direct(b"k", &t2, b"second")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        driver.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            ..
        })
    ));
    assert!(
        matches!(
            joiner.await.unwrap().unwrap(),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Conflict,
                evidence: Some(CoordinationEvidence::Observed(_)),
                ..
            })
        ),
        "the second member to reserve the key stages nothing and does not land"
    );
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert_eq!(
        leaf.lookup(b"k").unwrap().current.inline().map(|v| &**v),
        Some(b"first".as_slice()),
        "the first commit survives the round intact"
    );
}

// A direct-commit-shaped policy (ADR-051): the entry it stages is
// the only record of its commit, so it reserves its key for the round and
// classifies an unfinished round the way `DirectCommitOperation` does — the
// outcome stays in doubt only if its own stage rode a CAS that may have
// landed. `replayable` models a read-modify-write, whose certified losses are
// `Replay` rather than `Moved` (ADR-053), and makes exclusion observably
// distinct from exhaustion.
struct DirectCommitProbe {
    key: Vec<u8>,
    tx: TxId,
    value: Arc<[u8]>,
    replayable: bool,
}

impl DirectCommitProbe {
    fn new(key: &[u8], tx: &TxId, value: &[u8]) -> Self {
        Self {
            key: key.to_vec(),
            tx: *tx,
            value: Arc::from(value),
            replayable: false,
        }
    }

    fn replayable(key: &[u8], tx: &TxId, value: &[u8]) -> Self {
        Self {
            replayable: true,
            ..Self::new(key, tx, value)
        }
    }
}

#[async_trait::async_trait]
impl MemberPolicy for DirectCommitProbe {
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
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed))
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            return MemberOutcome::InDoubt("direct commit after an in-doubt CAS".into());
        }
        MemberOutcome::Moved
    }

    fn excluded_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            return MemberOutcome::InDoubt("direct commit after an in-doubt CAS".into());
        }
        if self.replayable {
            return MemberOutcome::Replay;
        }
        MemberOutcome::Moved
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        vec![self.key.as_slice()]
    }

    fn direct_publication_keys(&self) -> Vec<&[u8]> {
        vec![self.key.as_slice()]
    }
}

struct MultiPublisherProbe {
    keys: Vec<Vec<u8>>,
    tx: TxId,
    direct: bool,
    already_landed: bool,
}

impl MultiPublisherProbe {
    fn direct(keys: &[&[u8]], tx: &TxId) -> Self {
        Self {
            keys: keys.iter().map(|key| key.to_vec()).collect(),
            tx: *tx,
            direct: true,
            already_landed: false,
        }
    }

    fn publisher(keys: &[&[u8]], tx: &TxId) -> Self {
        Self {
            keys: keys.iter().map(|key| key.to_vec()).collect(),
            tx: *tx,
            direct: false,
            already_landed: false,
        }
    }

    fn landed(keys: &[&[u8]], tx: &TxId) -> Self {
        Self {
            already_landed: true,
            ..Self::direct(keys, tx)
        }
    }
}

#[async_trait::async_trait]
impl MemberPolicy for MultiPublisherProbe {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        if self.already_landed {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Landed,
            });
        }
        let mut draft = staged.draft();
        for key in &self.keys {
            let entry = LeafEntry::new(key.clone()).with_current(CurrentState::Inline {
                writer: self.tx,
                value: Arc::from(self.tx.as_bytes().as_slice()),
            });
            draft.put(key.clone(), entry);
        }
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed))
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt && self.direct {
            MemberOutcome::InDoubt("multi-key direct probe is in doubt".into())
        } else if self.direct {
            MemberOutcome::Moved
        } else {
            MemberOutcome::Reroute
        }
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        self.keys.iter().map(Vec::as_slice).collect()
    }

    fn direct_publication_keys(&self) -> Vec<&[u8]> {
        if self.direct {
            self.keys.iter().map(Vec::as_slice).collect()
        } else {
            Vec::new()
        }
    }

    fn publication_keys(&self) -> Vec<&[u8]> {
        self.keys.iter().map(Vec::as_slice).collect()
    }
}

#[tokio::test(start_paused = true)]
async fn overlapping_multi_key_publisher_is_excluded_as_a_whole() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let backend = backend as Arc<dyn Backend>;
    let recording = Arc::new(RecordingBackend::new(backend.clone()));
    let log = recording.log();
    let (coord, _nodes, _timeline, _bg) = coord_over(recording.clone()).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");
    log.lock().unwrap().clear();

    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(MultiPublisherProbe::direct(&[b"a", b"b"], &t1)),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(MultiPublisherProbe::publisher(&[b"b", b"c"], &t2)),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        driver.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            ..
        })
    ));
    let joined = joiner.await.unwrap().unwrap();
    let expected = matches!(
        &joined,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Reroute,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    );
    if !expected {
        match joined {
            Some(outcome) => panic!("unexpected publisher outcome: {:?}", outcome.outcome),
            None => panic!("publisher received no outcome"),
        }
    }
    assert_eq!(leaf_stores(&log), 1);
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert_eq!(leaf.lookup(b"a").unwrap().current.writer(), Some(&first));
    assert_eq!(leaf.lookup(b"b").unwrap().current.writer(), Some(&first));
    assert!(leaf.lookup(b"c").is_none(), "the loser staged no subset");
}

#[tokio::test(start_paused = true)]
async fn disjoint_multi_key_direct_members_share_one_cas() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let backend = backend as Arc<dyn Backend>;
    let recording = Arc::new(RecordingBackend::new(backend));
    let log = recording.log();
    let (coord, _nodes, _timeline, _bg) = coord_over(recording).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");
    log.lock().unwrap().clear();

    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(MultiPublisherProbe::direct(&[b"a", b"b"], &t1)),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(MultiPublisherProbe::direct(&[b"c", b"d"], &t2)),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    for outcome in [
        driver.await.unwrap().unwrap(),
        joiner.await.unwrap().unwrap(),
    ] {
        assert!(matches!(
            outcome,
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            })
        ));
    }
    assert_eq!(leaf_stores(&log), 1);
    coord.close().await;
}

#[tokio::test(start_paused = true)]
async fn observed_direct_marker_protects_later_publishers() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let backend = backend as Arc<dyn Backend>;
    let (coord, _nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");
    let seed_store = cold_store(backend.clone());
    store_leaf_entries(
        &seed_store,
        &leaf(),
        [b"a".as_slice(), b"b".as_slice()]
            .into_iter()
            .map(|key| {
                LeafEntry::new(key).with_current(CurrentState::Inline {
                    writer: first,
                    value: Arc::from(b"landed".as_slice()),
                })
            })
            .collect(),
    )
    .await;

    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(MultiPublisherProbe::landed(&[b"a", b"b"], &t1)),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(MultiPublisherProbe::publisher(&[b"b", b"c"], &t2)),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        driver.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    let joined = joiner.await.unwrap().unwrap();
    let expected = matches!(
        &joined,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Reroute,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    );
    if !expected {
        match joined {
            Some(outcome) => panic!("unexpected publisher outcome: {:?}", outcome.outcome),
            None => panic!("publisher received no outcome"),
        }
    }
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert_eq!(leaf.lookup(b"b").unwrap().current.writer(), Some(&first));
    assert!(leaf.lookup(b"c").is_none());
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

// A CAS that comes back in-doubt can be a backend that throttles or fails.
// Its retry keeps the retry schedule of the database instance, and not the
// short delay after a CAS that lost to another change.
#[tokio::test(start_paused = true)]
async fn a_round_retries_an_in_doubt_cas_with_the_retry_schedule() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(inner.clone()),
        &leaf(),
        vec![entry(b"a", LockType::None, None, Some(&seed))],
    )
    .await;
    let (coord, _nodes, _timeline, _bg) = coord_over_with(
        in_doubt_then_ok(inner),
        NodeSizePolicy::default(),
        Arc::new(LostCasRecorder::default()),
    )
    .await;

    let started = rt::Instant::now();
    spawn_lock(&coord, b"a", 2).await.unwrap().unwrap();
    let took = started.elapsed();
    coord.close().await;

    // The jitter lowers a delay by at most one half. The jitter factor is
    // private to `glassdb_concurr`, so the half stays a literal.
    let first_wait = CoordinatorConfig::default().retry.wait.initial_interval;
    assert!(took >= first_wait / 2, "{took:?}");
}

// A member that never stages, but exposes whether the coordinator attributed
// an earlier in-doubt CAS to it through its final outcome.
struct SkipCauseProbe;

#[async_trait::async_trait]
impl MemberPolicy for SkipCauseProbe {
    async fn resolve(
        &self,
        ctx: &ResolveCtx<'_>,
        _staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        let in_doubt = matches!(ctx.cause, ReloadCause::Reloaded { in_doubt: true, .. });
        let outcome = if in_doubt {
            MemberOutcome::InDoubt("in-doubt CAS attributed to skipped member".into())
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
            MemberOutcome::InDoubt("in-doubt CAS attributed to skipped member".into())
        } else {
            MemberOutcome::Moved
        }
    }
}

// Regression: an in-doubt CAS clouds the members it carried, not the whole
// batch. Two direct commits on one key share a round, where the second is
// deliberately skipped; when the first's CAS comes back in-doubt and the
// round retries, that skipped member must still learn it definitively did
// not land. Inheriting the batch's in-doubt outcome would surface an
// unresolvable in-doubt error for a write it never issued.
#[tokio::test(start_paused = true)]
async fn a_skipped_member_does_not_inherit_the_rounds_in_doubt() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (gated, gate) = Gate::wrap(mem);
    let backend = in_doubt_then_ok(gated as Arc<dyn Backend>) as Arc<dyn Backend>;
    let (coord, _nodes, _timeline, _bg) = coord_over(backend.clone()).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");

    // The older member drives the round and parks in the gated load; the
    // younger one queues into that still-open batch, where its key is
    // already reserved.
    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(DirectCommitProbe::new(b"k", &t1, b"first")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(DirectCommitProbe::new(b"k", &t2, b"second")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(
        matches!(
            driver.await.unwrap().unwrap(),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            })
        ),
        "the member whose CAS was retried lands on the second attempt"
    );
    assert!(
        matches!(
            joiner.await.unwrap().unwrap(),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Moved,
                evidence: Some(CoordinationEvidence::Observed(_)),
                ..
            })
        ),
        "the skipped member never staged, so its loss stays definitive"
    );
    coord.close().await;
}

// ADR-053: a same-key reservation is reported through `excluded_outcome`, not
// `exhausted_outcome`. The distinction is load-bearing — the reservation proves the
// excluded member staged nothing at all, while a spent CAS budget proves
// nothing about an earlier attempt — so a read-modify-write shaped member
// learns a *replayable* loss where an exhausted round would only tell it the
// entry moved.
#[tokio::test(start_paused = true)]
async fn an_excluded_direct_member_learns_a_replayable_loss() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let (coord, _nodes, _timeline, _bg) = coord_over(backend as Arc<dyn Backend>).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");

    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(DirectCommitProbe::replayable(b"k", &t1, b"first")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(DirectCommitProbe::replayable(b"k", &t2, b"second")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        driver.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            ..
        })
    ));
    assert!(
        matches!(
            joiner.await.unwrap().unwrap(),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Replay,
                evidence: Some(CoordinationEvidence::Observed(_)),
                ..
            })
        ),
        "the excluded member staged nothing, so its loss is replayable"
    );
    coord.close().await;
}

// ADR-053: an excluded member does not inherit the uncertainty of a *different*
// member's write. Even when the round's first CAS comes back in-doubt, the
// member that was skipped for a same-key reservation issued no write of its own, so
// its own lack of durable effects still certifies a replay rather than
// stranding it in-doubt.
#[tokio::test(start_paused = true)]
async fn an_excluded_replayable_member_does_not_inherit_the_rounds_in_doubt() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (gated, gate) = Gate::wrap(mem);
    let backend = in_doubt_then_ok(gated as Arc<dyn Backend>) as Arc<dyn Backend>;
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;
    let first = TxId::with_priority(1, b"first");
    let second = TxId::with_priority(2, b"second");

    gate.arm();
    let (c1, t1) = (coord.clone(), first);
    let driver = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(DirectCommitProbe::replayable(b"k", &t1, b"first")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (c2, t2) = (coord.clone(), second);
    let joiner = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(DirectCommitProbe::replayable(b"k", &t2, b"second")),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(
        matches!(
            driver.await.unwrap().unwrap(),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            })
        ),
        "the member whose CAS was retried lands on the second attempt"
    );
    assert!(
        matches!(
            joiner.await.unwrap().unwrap(),
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::Replay,
                evidence: Some(CoordinationEvidence::Observed(_)),
                ..
            })
        ),
        "the skipped member issued no write, so it replays rather than doubting"
    );
    coord.close().await;
}

// Regression (found by fuzzing the `concurrent-tx` workload): one transaction can have
// two operations in flight on the same leaf at once — GC releasing a
// presumed-dead transaction's holds (ADR-029) while that transaction's own
// acquire is still resolving on the same object (ADR-025). Both submissions
// carry their own outcome slot, but a coordinator round runs one policy per id and
// the dedup delivers to every merged submission; merging them would collapse
// the two slots into one and leave the loser a delivered-but-empty slot. The
// coordinator must instead serialize same-identity submissions into separate rounds
// so each gets its own outcome rather than panicking.
#[tokio::test(start_paused = true)]
async fn same_tx_concurrent_submits_each_get_an_outcome() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let (coord, _nodes, _timeline, _bg) = coord_over(backend as Arc<dyn Backend>).await;
    let tx = TxId::with_priority(1, b"t");

    // The acquire submits first, becomes the dedup driver, and parks in the
    // gated load; the release for the same id then arrives for the same leaf.
    gate.arm();
    let (c1, t1) = (coord.clone(), tx);
    let acquire = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(StageLock {
                key: b"k".to_vec(),
                tx: t1,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;

    let (c2, t2) = (coord.clone(), tx);
    let release = tokio::spawn(async move {
        c2.submit_leaf(&leaf(), &t2, Arc::new(SkipRelease), Requirement::ANY)
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    // Neither submission may be left with an empty slot: both resolve to
    // their own outcome (the merge was declined, so they ran in separate
    // rounds instead of collapsing).
    assert!(matches!(
        acquire.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Locked { .. },
            ..
        })
    ));
    assert!(matches!(
        release.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Released { .. },
            ..
        })
    ));
    coord.close().await;
}

// Capacity is a member-local result: a create that crosses the content
// limit is rejected and re-hinted, while an overwrite already staged in the
// same merged round still lands. Existing-key mutations may use the split
// headroom, but the hard cap still holds.
#[tokio::test(start_paused = true)]
async fn leaf_full_create_does_not_poison_merged_overwrite() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let recorder = Arc::new(RecordingBackend::new(backend));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = recorder;

    let writer = TxId::with_priority(0, b"writer");
    let old = TxId::with_priority(1, b"old");
    let young = TxId::with_priority(2, b"young");
    let seed = entry(b"a", LockType::None, None, Some(&writer));
    let mut overwritten = seed.clone();
    overwritten.replace_write_lock(old);
    let created = entry(b"z", LockType::Create, Some(&young), None);

    let base_len = Node::leaf(LeafBody::from_entries([seed.clone()])).content_encoded_len();
    let overwrite_len =
        Node::leaf(LeafBody::from_entries([overwritten.clone()])).content_encoded_len();
    let full_node = Node::leaf(LeafBody::from_entries([overwritten, created]));
    let content_limit = overwrite_len - 1;
    assert!(base_len <= content_limit);
    assert!(overwrite_len > content_limit);
    assert!(full_node.content_encoded_len() > content_limit);

    let node_max_bytes = full_node.encoded_len() + 64;
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(node_max_bytes)
        .split_headroom_bytes(node_max_bytes - content_limit)
        .build()
        .unwrap();
    let hints = Arc::new(HintCounter::default());
    let (coord, nodes, _timeline, _bg) =
        coord_over_with(backend.clone(), policy, hints.clone()).await;
    store_leaf_entries(&nodes, &leaf(), vec![seed]).await;
    log.lock().unwrap().clear();

    gate.arm();
    let (c1, t1) = (coord.clone(), old);
    let overwrite = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(StageLock {
                key: b"a".to_vec(),
                tx: t1,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;

    let (c2, t2) = (coord.clone(), young);
    let create = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(StageLock {
                key: b"z".to_vec(),
                tx: t2,
                admission: StageAdmission::AddsEntries,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        overwrite.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Locked { .. },
            evidence: Some(CoordinationEvidence::Installed(_)),
            ..
        })
    ));
    assert!(matches!(
        create.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::LeafFull,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    assert_eq!(leaf_stores(&log), 1, "the admitted member still lands");
    assert_eq!(
        hints.calls.load(Ordering::SeqCst),
        2,
        "one hint follows the admitted store and one re-hints the rejected create"
    );
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert_eq!(
        leaf.lookup(b"a").unwrap().lock_holders(),
        std::slice::from_ref(&old)
    );
    assert!(
        leaf.lookup(b"z").is_none(),
        "the full create was not staged"
    );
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

// A policy whose hard cap admits an external value for `key` but not the
// same entry carrying `value` inline.
fn policy_rejecting_inline(key: &[u8], tx: &TxId, value: &[u8]) -> NodeSizePolicy {
    let external = LeafEntry::new(key).with_current(CurrentState::External { writer: *tx });
    let inline = LeafEntry::new(key).with_current(CurrentState::Inline {
        writer: *tx,
        value: Arc::from(value),
    });
    let external_len = Node::leaf(LeafBody::from_entries([external])).encoded_len();
    let inline_len = Node::leaf(LeafBody::from_entries([inline])).encoded_len();
    assert!(
        inline_len > external_len,
        "the inline payload must add bytes"
    );
    NodeSizePolicy::builder()
        .node_max_bytes(external_len)
        .split_headroom_bytes(0)
        .build()
        .unwrap()
}

// A direct commit's leaf entry is the value's only copy, so an over-cap
// stage must be rejected rather than silently losing the value.
#[tokio::test]
async fn an_oversized_direct_inline_payload_is_rejected() {
    let tx = TxId::with_priority(1, b"t");
    let value = b"a-value-that-does-not-fit";
    let policy = policy_rejecting_inline(b"k", &tx, value);
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) =
        coord_over_with(backend.clone(), policy, Arc::new(NoStructuralHints)).await;

    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageInline::direct(b"k", &tx, value)),
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Conflict,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(leaf.lookup(b"k").is_none(), "nothing was written");
}

// An inline entry may fit the physical object while still consuming more
// than its half of the content budget. Publishing it would let a later
// accepted key strand this leaf as an unsplittable singleton, so the direct
// commit must fall back without issuing a futile split hint.
#[tokio::test]
async fn a_direct_inline_entry_must_preserve_the_split_budget() {
    let tx = TxId::with_priority(1, b"t");
    let value = b"inline";
    let inline = LeafEntry::new(b"k").with_current(CurrentState::Inline {
        writer: tx,
        value: Arc::from(value.as_slice()),
    });
    let entry_len = Node::leaf(LeafBody::from_entries([inline.clone()])).content_encoded_len();
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(entry_len * 2 + 64)
        .split_headroom_bytes(65)
        .build()
        .unwrap();
    assert!(Node::leaf(LeafBody::from_entries([inline])).encoded_len() <= policy.node_max_bytes());
    assert!(
        !policy.entry_fits_split_budget(&LeafEntry::new(b"k").with_current(CurrentState::Inline {
            writer: tx,
            value: Arc::from(value.as_slice()),
        },))
    );

    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hints = Arc::new(HintCounter::default());
    let (coord, _nodes, _timeline, _bg) =
        coord_over_with(backend.clone(), policy, hints.clone()).await;
    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageInline::direct(b"k", &tx, value)),
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Conflict,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    assert_eq!(hints.calls.load(Ordering::SeqCst), 0);
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(leaf.lookup(b"k").is_none(), "nothing was written");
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

// An unresolved member must decline to propose a replacement stage. Its
// in-doubt outcome belongs only to the member carried by the failed CAS;
// clouding a co-batched member that never staged would put a write it
// never issued in doubt.
#[tokio::test(start_paused = true)]
async fn unreconciled_member_does_not_restage_after_in_doubt() {
    let tx = TxId::with_priority(1, b"t");
    let skipped = TxId::with_priority(2, b"skipped");
    let small = LeafEntry::new(b"k").with_current(CurrentState::Inline {
        writer: tx,
        value: Arc::from(b"x".as_slice()),
    });
    let large = LeafEntry::new(b"k").with_current(CurrentState::Inline {
        writer: tx,
        value: Arc::from(vec![b'x'; 128]),
    });
    let small_len = Node::leaf(LeafBody::from_entries([small])).encoded_len();
    let large_len = Node::leaf(LeafBody::from_entries([large])).encoded_len();
    assert!(large_len > small_len);
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(small_len + SEQUENCE_ROOM)
        .split_headroom_bytes(0)
        .build()
        .unwrap();

    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (gated, gate) = Gate::wrap(mem);
    let hooked = Arc::new(HookBackend::new(gated as Arc<dyn Backend>));
    let backend: Arc<dyn Backend> = hooked.clone();
    let (coord, _nodes, _timeline, _bg) =
        coord_over_with(backend, policy, Arc::new(NoStructuralHints)).await;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    hooked.set_before({
        let calls = calls.clone();
        move |op| {
            let result = match op {
                BackendOp::WriteIf { path, .. }
                    if (path.contains("/_n/") || path.ends_with("/_r"))
                        && calls.fetch_add(1, Ordering::SeqCst) == 0 =>
                {
                    Err(glassdb_backend::BackendError::Unavailable(
                        "simulated in-doubt leaf CAS".into(),
                    ))
                }
                _ => Ok(()),
            };
            let future: HookFuture = Box::pin(async move { result });
            future
        }
    });

    gate.arm();
    let (driver_coord, driver_tx) = (coord.clone(), tx);
    let driver = tokio::spawn(async move {
        driver_coord
            .submit_leaf(
                &leaf(),
                &driver_tx,
                Arc::new(CapacityAfterInDoubt {
                    key: b"k".to_vec(),
                    tx: driver_tx,
                    evaluations: std::sync::atomic::AtomicUsize::new(0),
                    recovers_non_landing: false,
                }),
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (joiner_coord, joiner_tx) = (coord.clone(), skipped);
    let joiner = tokio::spawn(async move {
        joiner_coord
            .submit_leaf(
                &leaf(),
                &joiner_tx,
                Arc::new(SkipCauseProbe),
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    let outcome = driver.await.unwrap().unwrap();
    let skipped_outcome = joiner.await.unwrap().unwrap();
    assert!(matches!(
        outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::InDoubt(_),
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    assert!(matches!(
        skipped_outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Moved,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the round fenced the in-doubt CAS, and the unreconciled member \
         issued no replacement CAS"
    );
    coord.close().await;
}

// Regression: an unchanged leaf after an in-doubt CAS proves only that the
// CAS has not landed yet. The round fences it first, so a capacity
// rejection of the new stage is then a definitive conflict (ADR-105).
#[tokio::test]
async fn a_capacity_rejection_after_a_fenced_in_doubt_cas_is_a_conflict() {
    let tx = TxId::with_priority(1, b"t");
    let small = LeafEntry::new(b"k").with_current(CurrentState::Inline {
        writer: tx,
        value: Arc::from(b"x".as_slice()),
    });
    let large = LeafEntry::new(b"k").with_current(CurrentState::Inline {
        writer: tx,
        value: Arc::from(vec![b'x'; 128]),
    });
    let small_len = Node::leaf(LeafBody::from_entries([small])).encoded_len();
    assert!(Node::leaf(LeafBody::from_entries([large])).encoded_len() > small_len);
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(small_len + SEQUENCE_ROOM)
        .split_headroom_bytes(0)
        .build()
        .unwrap();

    let hooked = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    hooked.set_before({
        let calls = calls.clone();
        move |op| {
            let result = match op {
                BackendOp::WriteIf { path, .. }
                    if (path.contains("/_n/") || path.ends_with("/_r"))
                        && calls.fetch_add(1, Ordering::SeqCst) == 0 =>
                {
                    Err(glassdb_backend::BackendError::Unavailable(
                        "simulated non-landing unavailable CAS".into(),
                    ))
                }
                _ => Ok(()),
            };
            let future: HookFuture = Box::pin(async move { result });
            future
        }
    });
    let backend: Arc<dyn Backend> = hooked;
    let (coord, _nodes, _timeline, _bg) =
        coord_over_with(backend, policy, Arc::new(NoStructuralHints)).await;

    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(CapacityAfterInDoubt {
                key: b"k".to_vec(),
                tx,
                evaluations: std::sync::atomic::AtomicUsize::new(0),
                recovers_non_landing: true,
            }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Conflict,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the fence and the first CAS"
    );
    coord.close().await;
}

// Stages once, and after an in-doubt CAS waits for a holder instead of
// staging again.
struct WaitsAfterInDoubt {
    tx: TxId,
    holder: TxId,
}

#[async_trait]
impl MemberPolicy for WaitsAfterInDoubt {
    async fn resolve(&self, ctx: &ResolveCtx<'_>, staged: &StagedLeaf) -> Result<Step, TransError> {
        if matches!(ctx.cause, ReloadCause::Reloaded { in_doubt: true }) {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Wait(self.holder),
            });
        }
        let mut draft = staged.draft();
        draft.put(
            b"k".to_vec(),
            entry(b"k", LockType::Write, Some(&self.tx), None),
        );
        Ok(draft.stage(StageAdmission::AddsEntries, MemberOutcome::Landed))
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if in_doubt {
            MemberOutcome::InDoubt("lock CAS in doubt".into())
        } else {
            MemberOutcome::Conflict
        }
    }
}

// An in-doubt CAS that has not landed can still land while the leaf stays
// in the state that it expected. Before the round delivers a decision
// that writes nothing, it fences that CAS, so a late copy of it cannot
// leave a lock behind (ADR-105).
#[tokio::test]
async fn the_round_fences_an_in_doubt_cas_before_a_decision_that_writes_nothing() {
    let tx = TxId::with_priority(2, b"t");
    let holder = TxId::with_priority(1, b"holder");
    let hooked = Arc::new(HookBackend::new(Arc::new(MemoryBackend::new())));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    hooked.set_before({
        let calls = calls.clone();
        move |op| {
            let result = match op {
                BackendOp::WriteIf { path, .. }
                    if (path.contains("/_n/") || path.ends_with("/_r"))
                        && calls.fetch_add(1, Ordering::SeqCst) == 0 =>
                {
                    Err(glassdb_backend::BackendError::Unavailable(
                        "simulated in-doubt leaf CAS".into(),
                    ))
                }
                _ => Ok(()),
            };
            let future: HookFuture = Box::pin(async move { result });
            future
        }
    });
    let backend: Arc<dyn Backend> = hooked;
    let (coord, nodes, _timeline, _bg) = coord_over_with(
        backend,
        NodeSizePolicy::default(),
        Arc::new(NoStructuralHints),
    )
    .await;
    let expected = nodes.load_leaf(&leaf(), Requirement::ANY).await.unwrap();

    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(WaitsAfterInDoubt { tx, holder }),
            Requirement::ANY,
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Wait(waited),
            ..
        }) if waited == holder
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the CAS and its fence");
    coord.close().await;

    let current = nodes.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
    assert_eq!(current.entries(), expected.entries(), "nothing landed");
    let mut late = expected.into_edit();
    late.set_entries(LeafBody::from_entries([entry(
        b"k",
        LockType::Write,
        Some(&tx),
        None,
    )]));
    assert!(
        !nodes.commit_leaf(late).await.unwrap().is_applied(),
        "a late copy of the in-doubt CAS cannot land"
    );
}

// A submit after shutdown is a cancelled no-op (`Ok(None)`), so best-effort
// callers treat it as done and acquirers can distinguish it.
#[tokio::test]
async fn submit_after_close_is_cancelled() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;
    coord.close().await;

    let tx = TxId::with_priority(1, b"t");
    let out = coord
        .submit_leaf(&leaf(), &tx, Arc::new(SkipRelease), Requirement::ANY)
        .await
        .unwrap();
    assert!(
        out.is_none(),
        "a submit after shutdown is a cancelled no-op"
    );
}

// Fails two leaf CASes before forwarding to isolate sticky in-doubt classification.
fn in_doubt_then_miss(inner: Arc<dyn Backend>) -> Arc<HookBackend> {
    let backend = HookBackend::new(inner);
    let leaf_cas = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    backend.set_before(move |op| {
        let result = match op {
            BackendOp::WriteIf { path, .. } if path.contains("/_n/") || path.ends_with("/_r") => {
                match leaf_cas.fetch_add(1, Ordering::SeqCst) {
                    0 => Err(glassdb_backend::BackendError::Unavailable(
                        "simulated in-doubt leaf CAS".into(),
                    )),
                    1 => Err(glassdb_backend::BackendError::Precondition),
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

// Regression (direct commit double-apply): once any CAS in a round comes
// back in-doubt, its write may have landed durably and been help-forwarded to
// a peer, so the in-doubt classification must stay *sticky* across a later
// rejected CAS. Otherwise a commit that landed-but-unacked and was then
// superseded is misclassified `Moved`, and its caller executes a
// non-idempotent transaction body again after a peer observed its write.
// This breaks the `final <= started` serializability bound.
//
// This pins the coordinator half of the fix in isolation: the in-doubt
// member declines to restage while an idempotent peer drives the later CAS.
// The *end-to-end* manifestation (a real commit being interrupted and
// double-applying under the true 3-way co-batched interleaving) has its
// own test:
// `an_in_doubt_member_stays_in_doubt_after_a_rejected_cas_of_its_round` in
// `crates/glassdb/tests/in_doubt.rs`.
#[tokio::test(start_paused = true)]
async fn in_doubt_cas_stays_in_doubt_across_a_later_rejected_cas() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    // The leaf must exist so the round's CAS is a `write_if` (the faulted op),
    // not a create.
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(mem.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&seed))],
    )
    .await;
    let (gated, gate) = Gate::wrap(mem);
    let backend: Arc<dyn Backend> = in_doubt_then_miss(gated as Arc<dyn Backend>);
    let (coord, _nodes, _timeline, _bg) = coord_over(backend).await;

    let tx = TxId::with_priority(2, b"install");
    let retrying = TxId::with_priority(3, b"retrying");
    let seen_in_doubt = Arc::new(Mutex::new(None));
    gate.arm();
    let (driver_coord, driver_tx, driver_seen) = (coord.clone(), tx, seen_in_doubt.clone());
    let driver = tokio::spawn(async move {
        driver_coord
            .submit_leaf(
                &leaf(),
                &driver_tx,
                Arc::new(StickyCommitProbe {
                    key: b"k".to_vec(),
                    tx: driver_tx,
                    evaluations: std::sync::atomic::AtomicUsize::new(0),
                    seen_in_doubt: driver_seen,
                }),
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (joiner_coord, joiner_tx) = (coord.clone(), retrying);
    let joiner = tokio::spawn(async move {
        joiner_coord
            .submit_leaf(
                &leaf(),
                &joiner_tx,
                Arc::new(AlwaysStageProbe {
                    key: b"peer".to_vec(),
                    tx: joiner_tx,
                }),
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    let out = driver.await.unwrap().unwrap();
    let retrying_outcome = joiner.await.unwrap().unwrap();

    assert_eq!(
        *seen_in_doubt.lock().unwrap(),
        Some(true),
        "the rejected CAS after an in-doubt CAS must keep the cause in-doubt"
    );
    assert!(
        matches!(
            out,
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(_),
                ..
            })
        ),
        "a landed-but-unacked CAS that is then superseded must classify InDoubt, \
         not Moved (else the caller executes again and double-applies)"
    );
    assert!(matches!(
        retrying_outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Landed,
            ..
        })
    ));
    coord.close().await;
}

/// Wraps `inner` so that the first leaf CAS lands and loses its ack, and
/// the second one is rejected with a definite error.
fn lost_ack_then_reject(inner: Arc<dyn Backend>) -> Arc<HookBackend> {
    let hooks = HookBackend::new(inner);
    let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    hooks.set_before({
        let writes = writes.clone();
        move |op| {
            let reject =
                matches!(op, BackendOp::WriteIf { .. }) && writes.load(Ordering::SeqCst) == 1;
            let future: HookFuture = Box::pin(async move {
                if reject {
                    Err(glassdb_backend::BackendError::other("rejected"))
                } else {
                    Ok(())
                }
            });
            future
        }
    });
    hooks.set_after({
        let writes = writes.clone();
        move |op, outcome| {
            let lose = matches!(op, BackendOp::WriteIf { .. })
                && outcome.is_success()
                && writes.fetch_add(1, Ordering::SeqCst) == 0;
            let future: HookFuture = Box::pin(async move {
                if lose {
                    Err(glassdb_backend::BackendError::Unavailable(
                        "lost ack".into(),
                    ))
                } else {
                    Ok(())
                }
            });
            future
        }
    });
    hooks
}

// A commit-shaped policy that stages once, and after a reload that keeps
// it in doubt finds that its stage landed. Like a direct commit, it
// remembers that proof.
struct ProvesLandedProbe {
    key: Vec<u8>,
    tx: TxId,
    evaluations: std::sync::atomic::AtomicUsize,
    landed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl MemberPolicy for ProvesLandedProbe {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        if self.evaluations.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut draft = staged.draft();
            draft.put(
                self.key.clone(),
                entry(&self.key, LockType::Write, Some(&self.tx), None),
            );
            return Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed));
        }
        self.landed.store(true, Ordering::SeqCst);
        Ok(Step::Skip {
            outcome: MemberOutcome::Landed,
        })
    }

    fn reorderable(&self) -> bool {
        false
    }

    fn exhausted_outcome(&self, in_doubt: bool) -> MemberOutcome {
        if self.landed.load(Ordering::SeqCst) {
            MemberOutcome::Landed
        } else if in_doubt {
            MemberOutcome::InDoubt("round ended after in-doubt CAS".into())
        } else {
            MemberOutcome::Moved
        }
    }

    fn leaf_scope_keys(&self) -> Vec<&[u8]> {
        vec![self.key.as_slice()]
    }
}

// ADR-105: a member that proved after an in-doubt CAS that its stage
// landed keeps that outcome when a later attempt of the round fails with
// a definite error. Otherwise its owner takes the error as proof that
// nothing landed.
#[tokio::test(start_paused = true)]
async fn a_landed_member_keeps_its_outcome_when_the_round_fails_later() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(mem.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&seed))],
    )
    .await;
    let (coord, _nodes, _timeline, _bg) =
        coord_over(lost_ack_then_reject(mem) as Arc<dyn Backend>).await;

    let path = leaf();
    let committer = TxId::with_priority(2, b"committer");
    let peer = TxId::with_priority(3, b"peer");
    let (committed, staged) = tokio::join!(
        coord.submit_leaf(
            &path,
            &committer,
            Arc::new(ProvesLandedProbe {
                key: b"k".to_vec(),
                tx: committer,
                evaluations: std::sync::atomic::AtomicUsize::new(0),
                landed: std::sync::atomic::AtomicBool::new(false),
            }),
            Requirement::ANY,
        ),
        coord.submit_leaf(
            &path,
            &peer,
            Arc::new(AlwaysStageProbe {
                key: b"peer".to_vec(),
                tx: peer,
            }),
            Requirement::ANY,
        ),
    );

    assert!(
        matches!(
            committed,
            Ok(Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            }))
        ),
        "the landed member must not get the error of the round: {:?}",
        committed.map(|outcome| outcome.map(|outcome| outcome.outcome))
    );
    // The peer rode the first in-doubt CAS too, so it gets an outcome.
    assert!(staged.is_ok(), "the peer had an in-doubt CAS too");
    coord.close().await;
}

// A write-back-shaped policy that stages once and, after its in-doubt
// reload, skips with a release that the plan of the round must confirm.
struct ReleasesAfterReloadProbe {
    key: Vec<u8>,
    tx: TxId,
    evaluations: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl MemberPolicy for ReleasesAfterReloadProbe {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        if self.evaluations.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut draft = staged.draft();
            draft.put(
                self.key.clone(),
                entry(&self.key, LockType::Write, Some(&self.tx), None),
            );
            return Ok(draft.stage(
                StageAdmission::ExistingKeys,
                MemberOutcome::Released {
                    superseded: Vec::new(),
                },
            ));
        }
        Ok(Step::Skip {
            outcome: MemberOutcome::Released {
                superseded: Vec::new(),
            },
        })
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

// ADR-105: a member that reconciled its in-doubt CAS with a skip whose
// outcome can depend on the stages of others, as a write-back's release
// can, gets its in-doubt outcome when the plan never lands, not that
// skip outcome.
#[tokio::test(start_paused = true)]
async fn a_reconciled_member_gets_no_outcome_from_a_plan_that_never_lands() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(mem.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&seed))],
    )
    .await;
    let (coord, _nodes, _timeline, _bg) =
        coord_over(lost_ack_then_reject(mem) as Arc<dyn Backend>).await;

    let path = leaf();
    let committer = TxId::with_priority(2, b"committer");
    let peer = TxId::with_priority(3, b"peer");
    let (committed, staged) = tokio::join!(
        coord.submit_leaf(
            &path,
            &committer,
            Arc::new(ReleasesAfterReloadProbe {
                key: b"k".to_vec(),
                tx: committer,
                evaluations: std::sync::atomic::AtomicUsize::new(0),
            }),
            Requirement::ANY,
        ),
        coord.submit_leaf(
            &path,
            &peer,
            Arc::new(AlwaysStageProbe {
                key: b"peer".to_vec(),
                tx: peer,
            }),
            Requirement::ANY,
        ),
    );

    assert!(
        matches!(
            committed,
            Ok(Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(_),
                ..
            }))
        ),
        "the reconciled member must get its in-doubt outcome: {:?}",
        committed.map(|outcome| outcome.map(|outcome| outcome.outcome))
    );
    // The peer rode the first in-doubt CAS too, so it gets an outcome.
    assert!(staged.is_ok(), "the peer had an in-doubt CAS too");
    coord.close().await;
}

// A commit-shaped policy that stages, skips once after its in-doubt
// reload, and then stages again.
struct RestagesAfterSkipProbe {
    key: Vec<u8>,
    tx: TxId,
    evaluations: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl MemberPolicy for RestagesAfterSkipProbe {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        if self.evaluations.fetch_add(1, Ordering::SeqCst) == 1 {
            return Ok(Step::Skip {
                outcome: MemberOutcome::Moved,
            });
        }
        let mut draft = staged.draft();
        draft.put(
            self.key.clone(),
            entry(&self.key, LockType::Write, Some(&self.tx), None),
        );
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed))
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

// ADR-105: a member that reconciles its in-doubt CAS with a skip, stages
// again, and whose new CAS is in doubt gets an in-doubt outcome when the
// round fails. It guards against delivering the member's earlier skip
// outcome instead.
#[tokio::test(start_paused = true)]
async fn a_member_whose_last_cas_is_in_doubt_gets_an_in_doubt_outcome() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(mem.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&seed))],
    )
    .await;
    // CAS 0 lands and loses its ack, CAS 1 is rejected, CAS 2 lands and loses
    // its ack, and every read after it fails.
    let hooks = HookBackend::new(mem);
    let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
    hooks.set_before({
        let (writes, broken) = (writes.clone(), broken.clone());
        move |op| {
            let result = match op {
                BackendOp::WriteIf { .. } if writes.load(Ordering::SeqCst) == 1 => {
                    writes.fetch_add(1, Ordering::SeqCst);
                    Err(glassdb_backend::BackendError::Precondition)
                }
                BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                    if broken.load(Ordering::SeqCst) =>
                {
                    Err(glassdb_backend::BackendError::other("rejected"))
                }
                _ => Ok(()),
            };
            let future: HookFuture = Box::pin(async move { result });
            future
        }
    });
    hooks.set_after({
        let (writes, broken) = (writes.clone(), broken.clone());
        move |op, outcome| {
            let lose = matches!(op, BackendOp::WriteIf { .. })
                && outcome.is_success()
                && match writes.fetch_add(1, Ordering::SeqCst) {
                    0 => true,
                    2 => {
                        broken.store(true, Ordering::SeqCst);
                        true
                    }
                    _ => false,
                };
            let future: HookFuture = Box::pin(async move {
                if lose {
                    Err(glassdb_backend::BackendError::Unavailable(
                        "lost ack".into(),
                    ))
                } else {
                    Ok(())
                }
            });
            future
        }
    });
    let (coord, _nodes, _timeline, _bg) = coord_over(hooks.clone() as Arc<dyn Backend>).await;

    let path = leaf();
    let committer = TxId::with_priority(2, b"committer");
    let peer = TxId::with_priority(3, b"peer");
    let (committed, _staged) = tokio::join!(
        coord.submit_leaf(
            &path,
            &committer,
            Arc::new(RestagesAfterSkipProbe {
                key: b"k".to_vec(),
                tx: committer,
                evaluations: std::sync::atomic::AtomicUsize::new(0),
            }),
            Requirement::ANY,
        ),
        coord.submit_leaf(
            &path,
            &peer,
            Arc::new(AlwaysStageProbe {
                key: b"peer".to_vec(),
                tx: peer,
            }),
            Requirement::ANY,
        ),
    );

    assert!(
        matches!(
            committed,
            Ok(Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(_),
                ..
            }))
        ),
        "the member whose last CAS is in doubt must get an in-doubt outcome: {:?}",
        committed.map(|outcome| outcome.map(|outcome| outcome.outcome))
    );
    assert_eq!(
        writes.load(Ordering::SeqCst),
        3,
        "the round sent three CASes"
    );
    coord.close().await;
}

// An idempotent policy that can safely acknowledge uncertainty by
// proposing the same state again.
struct AlwaysStageProbe {
    key: Vec<u8>,
    tx: TxId,
}

#[async_trait::async_trait]
impl MemberPolicy for AlwaysStageProbe {
    async fn resolve(
        &self,
        _ctx: &ResolveCtx<'_>,
        staged: &StagedLeaf,
    ) -> Result<Step, TransError> {
        let mut draft = staged.draft();
        draft.put(
            self.key.clone(),
            entry(&self.key, LockType::Write, Some(&self.tx), None),
        );
        Ok(draft.stage(StageAdmission::ExistingKeys, MemberOutcome::Landed))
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

// Any change after the expected state fences an in-doubt CAS, also a lock
// that is taken and released again. On the memory backend, as on S3, a
// revision depends on the content, so before ADR-105 the release restored
// the expected revision and a late CAS could land.
#[tokio::test]
async fn any_change_fences_an_in_doubt_cas() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let store = cold_store(mem);
    let writer = TxId::with_priority(1, b"writer");
    let holder = TxId::with_priority(2, b"holder");
    let unlocked = || vec![entry(b"k", LockType::None, None, Some(&writer))];
    store_leaf_entries(&store, &leaf(), unlocked()).await;
    let observe = || async { store.load_leaf(&leaf(), Requirement::ANY).await.unwrap() };
    let expected = observe().await;
    assert!(!fences(expected.observation(), expected.observation()));

    store_leaf_entries(
        &store,
        &leaf(),
        vec![entry(b"k", LockType::Read, Some(&holder), Some(&writer))],
    )
    .await;
    store_leaf_entries(&store, &leaf(), unlocked()).await;
    let released = observe().await;
    assert_eq!(released.entries(), expected.entries());
    assert!(fences(expected.observation(), released.observation()));

    let mut late = expected.into_edit();
    late.set_entries(LeafBody::from_entries([entry(
        b"k",
        LockType::Write,
        Some(&holder),
        Some(&writer),
    )]));
    assert!(
        !store.commit_leaf(late).await.unwrap().is_applied(),
        "a late CAS cannot land after the lock was taken and released"
    );
}

#[tokio::test]
async fn a_missing_leaf_after_an_in_doubt_cas_stays_in_doubt() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(mem.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&seed))],
    )
    .await;
    // The reply of the CAS is lost, and a drop removes the leaf before the
    // round loads it again.
    let backend = HookBackend::new(mem.clone());
    backend.set_before(move |op| {
        let removed = match op {
            BackendOp::WriteIf { path, .. } if path.contains("/_n/") => Some(path.to_string()),
            _ => None,
        };
        let mem = mem.clone();
        let future: HookFuture = Box::pin(async move {
            if let Some(path) = removed {
                let current = mem.read(&path).await.unwrap();
                mem.delete_if(&path, &current.revision).await.unwrap();
                return Err(glassdb_backend::BackendError::Unavailable(
                    "simulated in-doubt leaf CAS".into(),
                ));
            }
            Ok(())
        });
        future
    });
    let (coord, _nodes, _timeline, _bg) = coord_over_fast(backend).await;
    let tx = TxId::with_priority(2, b"in-doubt");
    let seen_in_doubt = Arc::new(Mutex::new(None));

    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StickyCommitProbe {
                key: b"in-doubt".to_vec(),
                tx,
                evaluations: std::sync::atomic::AtomicUsize::new(0),
                seen_in_doubt,
            }),
            Requirement::ANY,
        )
        .await;
    coord.close().await;

    assert!(
        matches!(
            outcome,
            Ok(Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(_),
                ..
            }))
        ),
        "a missing leaf must not resolve an in-doubt CAS"
    );
}

// The first CAS becomes in-doubt without landing. Before each later CAS, a
// peer commits a new writer to the `peer` entry, so every later CAS is
// rejected against a leaf that really moved. This drives the coordinator
// through its exhaustion exit rather than a policy exit.
fn in_doubt_then_peer_wins_forever(inner: Arc<dyn Backend>) -> Arc<HookBackend> {
    let backend = HookBackend::new(inner.clone());
    let leaf_cas = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peer = cold_store(inner);
    backend.set_before(move |op| {
        let attempt = match op {
            BackendOp::WriteIf { path, .. } if path.contains("/_n/") || path.ends_with("/_r") => {
                Some(leaf_cas.fetch_add(1, Ordering::SeqCst))
            }
            _ => None,
        };
        let peer = peer.clone();
        let future: HookFuture = Box::pin(async move {
            match attempt {
                Some(0) => Err(glassdb_backend::BackendError::Unavailable(
                    "simulated in-doubt leaf CAS".into(),
                )),
                Some(n) => {
                    let writer = TxId::with_priority(100 + n as u64, b"peer");
                    commit_peer_writer(&peer, &writer).await;
                    Ok(())
                }
                None => Ok(()),
            }
        });
        future
    });
    backend
}

// Replaces the writer of the `peer` entry with a plain CAS, as a commit
// of another database instance would.
async fn commit_peer_writer(store: &NodeStore, writer: &TxId) {
    let loaded = store.load_leaf(&leaf(), Requirement::ANY).await.unwrap();
    let mut entries: Vec<LeafEntry> = loaded.entries().entries().cloned().collect();
    entries.retain(|entry| entry.key != b"peer");
    entries.push(entry(b"peer", LockType::None, None, Some(writer)));
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries(entries));
    assert!(matches!(
        store.commit_leaf(edit).await.unwrap(),
        CasResult::Applied(_)
    ));
}

// Regression: exhausting the retry budget must not turn a possibly-landed
// commit CAS into `Moved`, which would permit a non-idempotent retry. A
// member that reconciled on a leaf that fences the in-doubt CAS gets its
// ordinary exhaustion outcome.
#[tokio::test(start_paused = true)]
async fn exhausted_budget_after_in_doubt_cas_stays_in_doubt() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(mem.clone()),
        &leaf(),
        vec![entry(b"seed", LockType::None, None, Some(&seed))],
    )
    .await;
    let (gated, gate) = Gate::wrap(mem);
    let backend: Arc<dyn Backend> = in_doubt_then_peer_wins_forever(gated as Arc<dyn Backend>);
    let (coord, _nodes, _timeline, _bg) = coord_over_fast(backend).await;

    let in_doubt = TxId::with_priority(2, b"in-doubt");
    let retrying = TxId::with_priority(3, b"retrying");
    let seen_in_doubt = Arc::new(Mutex::new(None));
    gate.arm();
    let (driver_coord, driver_tx, driver_seen) = (coord.clone(), in_doubt, seen_in_doubt.clone());
    let driver = tokio::spawn(async move {
        driver_coord
            .submit_leaf(
                &leaf(),
                &driver_tx,
                Arc::new(StickyCommitProbe {
                    key: b"in-doubt".to_vec(),
                    tx: driver_tx,
                    evaluations: std::sync::atomic::AtomicUsize::new(0),
                    seen_in_doubt: driver_seen,
                }),
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    let (joiner_coord, joiner_tx) = (coord.clone(), retrying);
    let joiner = tokio::spawn(async move {
        joiner_coord
            .submit_leaf(
                &leaf(),
                &joiner_tx,
                Arc::new(AlwaysStageProbe {
                    key: b"retrying".to_vec(),
                    tx: joiner_tx,
                }),
                Requirement::ANY,
            )
            .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    let out = driver.await.unwrap().unwrap();
    let retrying_outcome = joiner.await.unwrap().unwrap();
    coord.close().await;

    assert_eq!(*seen_in_doubt.lock().unwrap(), Some(true));
    assert!(
        matches!(
            out,
            Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(_),
                ..
            })
        ),
        "exhaustion after an in-doubt CAS must stay in doubt"
    );
    // The joiner rode the in-doubt CAS too. A peer writer then fenced that
    // CAS, so the joiner's later stages lost only ordinary races.
    assert!(matches!(
        retrying_outcome,
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Moved,
            evidence: None,
            ..
        })
    ));
}
