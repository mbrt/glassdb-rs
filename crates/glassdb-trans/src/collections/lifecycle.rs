//! Physical preparation, fencing, and reclamation of collections.

use std::collections::BTreeSet;
use std::future::ready;
use std::sync::Arc;

use async_trait::async_trait;
use glassdb_concurr::RetrySchedule;
use glassdb_data::{CollectionAddress, NodeId, ObjectPath, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{
    CasRetries, CollectionRecord, CollectionStore, Converged, Decision, Fenced, LeafBody,
    LeafObservation, Node, NodeStore, Requirement, StorageError, Timeline, YieldRequestStore,
};

use super::{CollectionChange, CollectionOp};
use crate::error::TransError;
use crate::monitor::HolderWait;
use crate::monitor::{Monitor, TxFinalStatus};
use crate::wound_wait::{Reclaim, resolve_tx_conflict, try_reclaim};

/// Completes the structural recovery a topology participant with a final status left
/// behind, so a drop can freeze the topology without waiting for the background
/// sweep. The [`Restructurer`](crate::structural::Restructurer) supplies the implementation.
#[async_trait]
pub trait TopologySettler: Send + Sync {
    /// Finishes and releases `id`'s structural work on `collection`. Returns
    /// [`TransError::Retry`] while `id` is not yet final.
    ///
    /// The caller must share the cache that admitted `id` or installed a
    /// topology freeze with `id` still present. This permits completion from
    /// local record evidence after another operation removes the participant.
    async fn settle_topology_participant(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError>;
}

/// Drives collections through preparation, dropping, and cleanup.
#[derive(Clone)]
pub struct CollectionLifecycle {
    records: CollectionStore,
    nodes: NodeStore,
    yield_requests: YieldRequestStore,
    monitor: Monitor,
    timeline: Timeline,
    retry: RetrySchedule,
    // A drop must outlive every pre-existing topology participant before its
    // commit point, so fencing settles them rather than racing them.
    topology: Arc<dyn TopologySettler>,
}

impl CollectionLifecycle {
    /// Creates collection lifecycle access over the shared stores.
    pub fn new(
        records: CollectionStore,
        nodes: NodeStore,
        yield_requests: YieldRequestStore,
        monitor: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
        topology: Arc<dyn TopologySettler>,
    ) -> Self {
        Self {
            records,
            nodes,
            yield_requests,
            monitor,
            timeline,
            retry,
            topology,
        }
    }

    /// Returns the requirement of a read after a bounded wait for a holder
    /// that can have left the object (ADR-024).
    fn fresh(&self) -> Requirement {
        // Barrier: fresh state (a holder that can have left the object).
        Requirement::after(self.timeline.currentness_barrier())
    }

    /// Creates both objects of every fresh, still-undiscoverable collection.
    pub(crate) async fn prepare_collections(
        &self,
        changes: &[CollectionChange],
    ) -> Result<(), TransError> {
        for change in changes
            .iter()
            .filter(|change| change.op == CollectionOp::Create)
        {
            // Proof: shared local knowledge (rejected create) for both
            // existence checks. These fresh identities belong to this active
            // transaction identity, and a successful create updates this
            // cache.
            if !self
                .records
                .create_record(&change.collection, &CollectionRecord::new())
                .await?
            {
                self.records
                    .load_record(&change.collection, Requirement::ANY)
                    .await
                    .map_err(TransError::from)?;
            }
            if !self
                .nodes
                .create_root(&change.collection, &Node::leaf(LeafBody::new()))
                .await?
            {
                self.nodes
                    .load_root(&change.collection, Requirement::ANY)
                    .await
                    .map_err(TransError::from)?;
            }
        }
        Ok(())
    }

    /// Installs drop intents on all nodes of every staged drop.
    pub(crate) async fn install_drop_intents(
        &self,
        id: &TxId,
        changes: &[CollectionChange],
    ) -> Result<(), TransError> {
        for collection in changes
            .iter()
            .filter(|change| change.op == CollectionOp::Drop)
            .map(|change| &change.collection)
        {
            self.freeze_topology(collection, id).await?;
            // Proof: publication and lifecycle (created before seen, nodes
            // outlive links). Completed topology settlement fences abandoned
            // publication, so a late create can only leave an unreachable
            // orphan.
            let nodes = self.nodes.list_nodes(collection, Requirement::ANY).await?;
            for (node_id, _) in nodes {
                self.fence_node(collection, &node_id, id).await?;
            }
            self.fence_root(collection, id).await?;
        }
        Ok(())
    }

    /// Clears drop preparation that a transaction no longer needs.
    ///
    /// The transaction must have stopped fencing these collections. A present
    /// state without its intent or freeze must satisfy `requirement`. Owner
    /// cleanup can use `ANY` because it shares the fencing cache; recovery
    /// needs a bound captured after the owner's acknowledgement.
    pub(crate) async fn clear_aborted_drops(
        &self,
        id: &TxId,
        collections: &[CollectionAddress],
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let mut changed = false;
        for collection in collections {
            // A structural change names its new nodes before it creates them,
            // so this instance can have cached the absence of a fenced node
            // before its create landed. A listed absence, and the no-change
            // result of each present body below, must meet `requirement`.
            let mut cursor = None;
            loop {
                let page = self
                    .nodes
                    .scan_nodes(collection, cursor.as_ref(), requirement)
                    .await?;
                for (node_id, _) in page.nodes {
                    changed |= self
                        .clear_node_fence(collection, &node_id, id, requirement)
                        .await?;
                }
                match page.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            changed |= self.clear_root_fence(collection, id, requirement).await?;
        }
        Ok(changed)
    }

    /// Reclaims physical objects for collections no longer discoverable, and
    /// returns how many objects it deleted.
    ///
    /// An absent node, tree root, or collection record must satisfy
    /// `requirement`.
    pub(crate) async fn reclaim(
        &self,
        collections: &[CollectionAddress],
        requirement: Requirement,
    ) -> Result<u64, TransError> {
        // Proof: conditional mutation for each delete of a present body.
        // GC starts after a commit or an acknowledged abort, so the owner and
        // GC can reclaim the same collection at the same time. Each delete
        // therefore retries on the current state of its object until the
        // object is gone (Cleaners only).
        //
        // An in-doubt create of a prepared root or record, or of a node of a
        // structural change, can land after an instance cached its absence. So
        // an absence must meet `requirement`, and GC passes its barrier to find
        // a create that landed before it. A create that lands later leaves an
        // orphan that nothing reads.
        let mut deleted = 0;
        for collection in collections {
            let mut cursor = None;
            loop {
                let page = self
                    .nodes
                    .scan_nodes(collection, cursor.as_ref(), requirement)
                    .await?;
                for (_, observed) in page.nodes {
                    deleted += u64::from(self.delete_current_node(observed).await?);
                }
                match page.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            deleted += u64::from(self.yield_requests.delete(collection).await?);
            let root = self
                .nodes
                .reads()
                .load_root_state(collection, requirement)
                .await?;
            deleted += u64::from(self.delete_current_node(root).await?);
            deleted += u64::from(self.delete_current_record(collection, requirement).await?);
        }
        Ok(deleted)
    }

    /// Deletes the node of `observed`, or its current state if another
    /// cleaner changed it, and returns whether the node existed.
    async fn delete_current_node(&self, mut observed: LeafObservation) -> Result<bool, TransError> {
        while observed.exists() {
            match self.nodes.delete_node(&observed).await {
                Ok(()) => return Ok(true),
                // Another cleaner changed the node after this instance cached
                // it. The rejected delete removed the old state from the cache,
                // so the load at `ANY` reads the current state.
                Err(StorageError::Precondition) => {}
                Err(error) => return Err(error.into()),
            }
            observed = self
                .nodes
                .reads()
                .load_node_at_state(observed.path(), Requirement::ANY)
                .await?;
        }
        Ok(false)
    }

    /// Deletes the current record of `collection`, and returns whether it
    /// existed. An absent record must satisfy `requirement`.
    async fn delete_current_record(
        &self,
        collection: &CollectionAddress,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        loop {
            let observed = self
                .records
                .load_record_state(collection, requirement)
                .await?;
            if !observed.exists() {
                return Ok(false);
            }
            match self.records.delete_record(&observed).await {
                Ok(()) => return Ok(true),
                // As for a node, the next load reads the current record.
                Err(StorageError::Precondition) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    async fn freeze_topology(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError> {
        // A freeze adds a holder, so its owner must know whether it can still
        // land (ADR-106).
        let wait = self.monitor.holder_wait();
        let wait = &wait;
        let frozen = self
            .records
            .converge(
                collection,
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut record, _| async move {
                    if record.topology_freeze() != Some(id)
                        && let Some(holder) = record.topology_freeze().cloned()
                    {
                        match resolve_tx_conflict(wait, id, &holder).await? {
                            // The holder can have left the record (ADR-024).
                            None => return Ok(Decision::Reload(self.fresh())),
                            Some(TxFinalStatus::Committed) => {
                                return Err(TransError::StaleCollection);
                            }
                            Some(TxFinalStatus::Aborted) => {
                                record.remove_topology_freeze(&holder);
                            }
                        }
                    }
                    if record.topology_freeze().is_none() {
                        assert!(record.set_topology_freeze(*id));
                        return Ok(Decision::Advance(record));
                    }
                    if record.topology_freeze() != Some(id) {
                        return Ok(Decision::Reload(Requirement::ANY));
                    }
                    let Some(participant) = record.topology_participants().next().cloned() else {
                        // Proof: shared local knowledge (same cache). This
                        // cache includes our freeze CAS. While this identity
                        // can still commit, the freeze prevents admission, so
                        // participants can only leave.
                        return Ok(Decision::Done(()));
                    };
                    if resolve_tx_conflict(wait, id, &participant).await?.is_none() {
                        return Ok(Decision::Reload(self.fresh()));
                    }
                    self.topology
                        .settle_topology_participant(collection, &participant)
                        .await?;
                    Ok::<_, TransError>(Decision::Wait(Requirement::ANY))
                },
            )
            .await?;
        let frozen = match frozen {
            Fenced::Converged(frozen) => frozen,
            Fenced::InDoubt => {
                return Err(TransError::MutationInDoubt(format!(
                    "topology freeze of {id} on {collection:?}"
                )));
            }
        };
        match frozen {
            Converged::Done(()) => Ok(()),
            Converged::Missing => Err(StorageError::NotFound.into()),
            Converged::Written { .. } | Converged::Stop(()) | Converged::Exhausted => {
                Err(TransError::Retry)
            }
        }
    }

    async fn fence_node(
        &self,
        collection: &CollectionAddress,
        node_id: &NodeId,
        id: &TxId,
    ) -> Result<(), TransError> {
        // Proof for a missing node, which needs no intent: publication and
        // lifecycle (created before seen, nodes outlive links). A cached
        // absence of a listed node comes after the reclamation of its
        // collection.
        self.fence(&ObjectPath::tree_node(collection, Some(node_id)), id)
            .await
            .map(|_| ())
    }

    async fn fence_root(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
    ) -> Result<(), TransError> {
        if self
            .fence(&ObjectPath::tree_node(collection, None), id)
            .await?
        {
            Ok(())
        } else {
            Err(StorageError::NotFound.into())
        }
    }

    /// Installs the drop intent of `id` on the node at `path`. Returns `false`
    /// when the node is missing.
    async fn fence(&self, path: &ObjectPath, id: &TxId) -> Result<bool, TransError> {
        let wait = self.monitor.holder_wait();
        let wait = &wait;
        let fenced = self
            .nodes
            .converge(
                path,
                // Proof: shared local knowledge (same cache, final before
                // foreign removal) for an installed intent of `id`.
                Requirement::ANY,
                CasRetries::Unbounded(self.retry),
                |mut node, _| async move {
                    if node.locks().drop_intent() == Some(id) {
                        return Ok(Decision::Done(()));
                    }
                    // A holder can leave the node before its final status is
                    // known here, so a wait reads the node again (ADR-024).
                    if let Some(holder) = node.locks().drop_intent().cloned() {
                        if !self.resolve_drop_intent_holder(&holder, id, wait).await? {
                            return Ok(Decision::Reload(self.fresh()));
                        }
                        // The holder is final, so this CAS removes it.
                        node.locks_mut().release_drop_intent(&holder);
                    }
                    if let Some(holder) = self.pending_node_holder(&node, id).await? {
                        return Ok(Decision::Reload(
                            if self.resolve_pending_holder(&holder, id, wait).await? {
                                Requirement::ANY
                            } else {
                                self.fresh()
                            },
                        ));
                    }
                    // The topology freeze has drained structural participants.
                    // This exact-revision rewrite fuses the remaining one-shot
                    // structural exclusion with intent installation: a late node
                    // CAS either lands first and makes us retry, or loses and then
                    // observes the intent. No separate gate is left to recover on
                    // abort.
                    assert!(node.locks_mut().install_drop_intent(*id));
                    Ok::<_, TransError>(Decision::Write(node, ()))
                },
            )
            .await?;
        // A drop intent adds a holder, so its owner must know whether it can
        // still land (ADR-117).
        let fenced = match fenced {
            Fenced::Converged(fenced) => fenced,
            Fenced::InDoubt => {
                return Err(TransError::MutationInDoubt(format!(
                    "drop intent of {id} on {path}"
                )));
            }
        };
        match fenced {
            Converged::Written { .. } | Converged::Done(()) => Ok(true),
            Converged::Missing => Ok(false),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    async fn pending_node_holder(
        &self,
        node: &Node,
        own: &TxId,
    ) -> Result<Option<TxId>, TransError> {
        let mut holders = BTreeSet::new();
        holders.extend(node.locks().structural_gate().holders().iter().cloned());
        holders.extend(node.locks().membership().holders().iter().cloned());
        if let Some(leaf) = node.as_leaf() {
            for entry in leaf.entries() {
                holders.extend(entry.lock_holders().iter().cloned());
            }
        }
        holders.remove(own);
        for holder in holders {
            if matches!(
                self.monitor.tx_status(&holder).await?,
                TxCommitStatus::Pending | TxCommitStatus::Unknown
            ) {
                return Ok(Some(holder));
            }
        }
        Ok(None)
    }

    /// Wounds or waits for a pending holder of a node. Returns whether the
    /// holder has a final status, after at most one step of `wait`.
    async fn resolve_pending_holder(
        &self,
        holder: &TxId,
        id: &TxId,
        wait: &HolderWait<'_>,
    ) -> Result<bool, TransError> {
        Ok(match try_reclaim(&self.monitor, id, holder).await? {
            Reclaim::Wounded => true,
            Reclaim::Wait => wait.final_status(holder).await?.is_some(),
        })
    }

    /// Establishes that a foreign drop intent can be replaced. Returns `false`
    /// when its holder has no final status after one step of `wait`.
    async fn resolve_drop_intent_holder(
        &self,
        holder: &TxId,
        id: &TxId,
        wait: &HolderWait<'_>,
    ) -> Result<bool, TransError> {
        match resolve_tx_conflict(wait, id, holder).await? {
            None => Ok(false),
            Some(TxFinalStatus::Committed) => Err(TransError::StaleCollection),
            Some(TxFinalStatus::Aborted) => Ok(true),
        }
    }

    async fn clear_node_fence(
        &self,
        collection: &CollectionAddress,
        node_id: &NodeId,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        self.clear_fence(
            &ObjectPath::tree_node(collection, Some(node_id)),
            id,
            requirement,
        )
        .await?
        .ok_or_else(|| StorageError::NotFound.into())
    }

    /// Removes the drop intent of `id` from the node at `path`. Returns whether
    /// it removed one, or `None` when the node is missing.
    ///
    /// Enumeration can reuse a body from before the fence. So a state without
    /// the intent ends the call only if it satisfies `requirement`. A removal
    /// CAS proves completion itself.
    async fn clear_fence(
        &self,
        path: &ObjectPath,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<Option<bool>, TransError> {
        let cleared = self
            .nodes
            .converge(
                path,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut node, _| {
                    ready(Ok::<_, TransError>(
                        if node.locks_mut().release_drop_intent(id) {
                            Decision::Write(node, ())
                        } else {
                            Decision::Done(())
                        },
                    ))
                },
            )
            .await?
            .or_unavailable()?;
        match cleared {
            Converged::Written { .. } => Ok(Some(true)),
            Converged::Done(()) => Ok(Some(false)),
            Converged::Missing => Ok(None),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }

    async fn clear_root_fence(
        &self,
        collection: &CollectionAddress,
        id: &TxId,
        requirement: Requirement,
    ) -> Result<bool, TransError> {
        let Some(changed) = self
            .clear_fence(&ObjectPath::tree_node(collection, None), id, requirement)
            .await?
        else {
            return Ok(false);
        };
        // The record needs its own completion evidence, but a cached freeze
        // still permits a removal CAS without a preceding currentness check.
        let unfrozen = self
            .records
            .converge(
                collection,
                requirement,
                CasRetries::Unbounded(self.retry),
                |mut record, _| {
                    ready(Ok::<_, TransError>(if record.remove_topology_freeze(id) {
                        Decision::Write(record, ())
                    } else {
                        Decision::Done(())
                    }))
                },
            )
            .await?
            .or_unavailable()?;
        match unfrozen {
            Converged::Written { .. } => Ok(true),
            Converged::Done(()) | Converged::Missing => Ok(changed),
            Converged::Stop(()) | Converged::Exhausted => Err(TransError::Retry),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use glassdb_backend::middleware::{BackendOp, HookBackend, HookFuture, RecordingBackend};
    use glassdb_backend::{Backend, BackendError, memory::MemoryBackend};
    use glassdb_concurr::Background;
    use glassdb_data::{CollectionId, CollectionName, DbPrefix, NodeId, ObjectPath};
    use glassdb_storage::transaction::{
        TxCollectionChange, TxCollectionOp, TxRecord, TxRecordStore,
    };
    use glassdb_storage::{CachedStore, CurrentState, IndexNode, LeafBody, LeafEntry, Observation};
    use tokio::sync::Notify;

    use super::*;
    use crate::engine::{AssemblyFixture, EngineConfig};
    use crate::monitor::TxRecoveryManifest;
    use crate::retry_timing::RetryTiming;

    fn tx_id(prefix: &[u8]) -> TxId {
        TxId::with_priority(0, prefix)
    }

    const COLLECTION: &str = "db/_c/0000000000000000000000";
    const SOURCE: NodeId = NodeId::from_bytes([0; 16]);
    const RIGHT: NodeId = NodeId::from_bytes([1; 16]);

    fn collection() -> CollectionAddress {
        CollectionAddress::from_physical_prefix(COLLECTION).unwrap()
    }

    struct UnexpectedTopologySettler;

    #[async_trait]
    impl TopologySettler for UnexpectedTopologySettler {
        async fn settle_topology_participant(
            &self,
            _collection: &CollectionAddress,
            _id: &TxId,
        ) -> Result<(), TransError> {
            panic!("the subject under test must not settle topology participants")
        }
    }

    struct FirstSourceWriteGate {
        armed: AtomicBool,
        entered: Notify,
        release: Notify,
    }

    impl FirstSourceWriteGate {
        fn wrap(inner: Arc<dyn Backend>) -> (Arc<HookBackend>, Arc<Self>) {
            let source_path = ObjectPath::Node {
                collection: collection(),
                id: SOURCE,
            }
            .to_string();
            let gate = Arc::new(Self {
                armed: AtomicBool::new(false),
                entered: Notify::new(),
                release: Notify::new(),
            });
            let backend = HookBackend::new(inner);
            backend.set_before({
                let gate = gate.clone();
                move |op| {
                    let wait = matches!(
                        op,
                        BackendOp::WriteIf { path, .. }
                            if path == &source_path
                                && gate.armed.swap(false, Ordering::SeqCst)
                    );
                    let gate = gate.clone();
                    let future: HookFuture = Box::pin(async move {
                        if wait {
                            gate.entered.notify_one();
                            gate.release.notified().await;
                        }
                        Ok(())
                    });
                    future
                }
            });
            (backend, gate)
        }

        fn arm(&self) {
            self.armed.store(true, Ordering::SeqCst);
        }

        async fn wait_until_entered(&self) {
            self.entered.notified().await;
        }

        fn release(&self) {
            self.release.notify_one();
        }
    }

    struct TestStore {
        records: CollectionStore,
        nodes: NodeStore,
        objects: CachedStore,
        timeline: Timeline,
    }

    fn store(backend: Arc<dyn Backend>) -> TestStore {
        let timeline = Timeline::new();
        let objects = CachedStore::new(backend, 1 << 20, timeline.clone(), None);
        TestStore {
            records: CollectionStore::new(objects.clone(), std::num::NonZeroUsize::MIN),
            nodes: NodeStore::new(objects.clone(), std::num::NonZeroUsize::MIN),
            objects,
            timeline,
        }
    }

    fn monitor_over(store: &TestStore) -> (Monitor, Arc<Background>) {
        let background = Arc::new(Background::new());
        let monitor = Monitor::with_config(
            TxRecordStore::new(store.objects.clone(), DbPrefix::try_from("db").unwrap()),
            store.timeline.clone(),
            Arc::downgrade(&background),
            RetryTiming::default(),
            crate::monitor::ProtocolTiming::default(),
            crate::gc::GcHints::default(),
        );
        (monitor, background)
    }

    fn lifecycle_over(
        store: &TestStore,
        monitor: &Monitor,
        retry: RetrySchedule,
    ) -> CollectionLifecycle {
        CollectionLifecycle::new(
            store.records.clone(),
            store.nodes.clone(),
            YieldRequestStore::new(store.objects.clone()),
            monitor.clone(),
            store.timeline.clone(),
            retry,
            Arc::new(UnexpectedTopologySettler),
        )
    }

    fn live_entry(key: &[u8]) -> LeafEntry {
        LeafEntry::new(key).with_current(CurrentState::External {
            writer: tx_id(&[9]),
        })
    }

    fn lifecycle(fixture: &AssemblyFixture) -> CollectionLifecycle {
        CollectionLifecycle::new(
            fixture.records.clone(),
            fixture.nodes.clone(),
            fixture.yield_requests.clone(),
            fixture.monitor.clone(),
            fixture.timeline.clone(),
            RetrySchedule::default(),
            Arc::new(UnexpectedTopologySettler),
        )
    }

    async fn refence_final_drop(status: TxCommitStatus, with_child: bool, reclamation_races: bool) {
        let hooks = HookBackend::new(Arc::new(MemoryBackend::new()));
        let recorder = RecordingBackend::new(hooks.clone());
        let operations = recorder.log();
        let backend: Arc<dyn Backend> = Arc::new(recorder);
        let owner = AssemblyFixture::new(
            hooks.clone(),
            DbPrefix::try_from("db").unwrap(),
            &EngineConfig::default(),
        );
        let peer = AssemblyFixture::new(
            backend.clone(),
            DbPrefix::try_from("db").unwrap(),
            &EngineConfig::default(),
        );
        let owner_lifecycle = lifecycle(&owner);
        let peer_lifecycle = lifecycle(&peer);
        let collection = CollectionAddress::new("db", CollectionId::from_bytes([17; 16]));
        let mut change = CollectionChange {
            parent: CollectionAddress::root("db"),
            name: CollectionName::new("child").unwrap(),
            collection: collection.clone(),
            expected: None,
            op: CollectionOp::Create,
        };
        owner_lifecycle
            .prepare_collections(std::slice::from_ref(&change))
            .await
            .unwrap();
        let mut parent = CollectionRecord::new();
        parent
            .add_child(change.name.clone(), collection.id())
            .unwrap();
        assert!(
            owner
                .records
                .create_record(&change.parent, &parent)
                .await
                .unwrap()
        );
        assert!(
            owner
                .nodes
                .create_root(&change.parent, &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        let mut paths = vec![ObjectPath::TreeRoot {
            collection: collection.clone(),
        }];
        if with_child {
            assert!(
                owner
                    .nodes
                    .store_node(&collection, &SOURCE, &Node::leaf(LeafBody::new()), None)
                    .await
                    .unwrap()
            );
            let (_, observed) = owner
                .nodes
                .load_root(&collection, Requirement::ANY)
                .await
                .unwrap();
            let root = Node::index(IndexNode::from_children([(Vec::new(), SOURCE)]));
            assert!(
                owner
                    .nodes
                    .store_root(&collection, &root, &observed)
                    .await
                    .unwrap()
            );
            paths.push(ObjectPath::Node {
                collection: collection.clone(),
                id: SOURCE,
            });
        }
        change.expected = Some(collection.id());
        change.op = CollectionOp::Drop;
        let first = tx_id(&[1]);
        let second = tx_id(&[2]);
        let manifest = TxRecoveryManifest {
            collection_changes: vec![TxCollectionChange {
                parent: change.parent.clone(),
                name: change.name.clone(),
                collection: collection.clone(),
                op: TxCollectionOp::Drop,
            }],
            ..Default::default()
        };
        owner
            .monitor
            .begin_persisted_tx(&first, manifest.clone())
            .await
            .unwrap();
        owner_lifecycle
            .install_drop_intents(&first, std::slice::from_ref(&change))
            .await
            .unwrap();
        match status {
            TxCommitStatus::Wounded => {
                assert_eq!(
                    peer.monitor.preempt_tx(&first).await.unwrap(),
                    TxFinalStatus::Aborted
                );
            }
            TxCommitStatus::Committed => {
                let mut record = TxRecord::new(first, TxCommitStatus::Committed);
                record.collection_changes = manifest.collection_changes.clone();
                owner.monitor.commit_tx(record).await.unwrap();
            }
            _ => panic!("the first drop must have a final status"),
        }
        peer.monitor
            .begin_persisted_tx(&second, manifest)
            .await
            .unwrap();

        // Wounded and acknowledged-aborted holders take the same abort-side
        // branch. A cached final status makes later status reads local, so
        // repeated node reads bound a broken loop instead.
        let node_paths: Vec<String> = paths.iter().map(ToString::to_string).collect();
        let node_reads = AtomicUsize::new(0);
        let reclamation_armed = AtomicBool::new(reclamation_races);
        let contested_path = paths.last().unwrap().to_string();
        hooks.set_before({
            let owner_lifecycle = owner_lifecycle.clone();
            let owner_monitor = owner.monitor.clone();
            let collection = collection.clone();
            let contested_path = contested_path.clone();
            move |op| {
                let node_read = matches!(
                    op,
                    BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
                ) && node_paths.iter().any(|path| op.path() == path);
                let repeated = node_read && node_reads.fetch_add(1, Ordering::SeqCst) >= 16;
                let reclamation = matches!(op, BackendOp::WriteIf { .. })
                    && op.path() == contested_path
                    && reclamation_armed.swap(false, Ordering::SeqCst);
                let owner_lifecycle = owner_lifecycle.clone();
                let owner_monitor = owner_monitor.clone();
                let collection = collection.clone();
                let first = first;
                Box::pin(async move {
                    if repeated {
                        return Err(BackendError::other(
                            "drop-intent resolution made no progress",
                        ));
                    }
                    if reclamation {
                        // Acknowledged owner release wins after the new drop
                        // selected its revision, so replacement must retry.
                        owner_monitor
                            .abort_owned_tx(&first)
                            .await
                            .map_err(|error| {
                                BackendError::with_source("acknowledging the prior drop", error)
                            })?;
                        owner_lifecycle
                            .clear_aborted_drops(&first, &[collection], Requirement::ANY)
                            .await
                            .map_err(|error| {
                                BackendError::with_source("clearing the prior drop", error)
                            })?;
                    }
                    Ok(())
                })
            }
        });
        operations.lock().unwrap().clear();
        let result = peer_lifecycle
            .install_drop_intents(&second, std::slice::from_ref(&change))
            .await;
        hooks.clear_before();
        let recorded = std::mem::take(&mut *operations.lock().unwrap());
        let expected = if status == TxCommitStatus::Committed {
            assert!(matches!(result, Err(TransError::StaleCollection)));
            &first
        } else {
            result.unwrap();
            &second
        };
        for path in &paths {
            let path = path.to_string();
            let calls: Vec<_> = recorded
                .iter()
                .filter(|op| op.path == path)
                .map(|op| op.op)
                .collect();
            let expected_calls: &[&str] = if status == TxCommitStatus::Committed {
                &[]
            } else if reclamation_races && path == contested_path {
                &["read", "write_if", "read", "write_if"]
            } else {
                &["read", "write_if"]
            };
            assert_eq!(calls, expected_calls, "unexpected node I/O for {path}");
        }
        if status != TxCommitStatus::Committed {
            peer_lifecycle
                .install_drop_intents(&second, std::slice::from_ref(&change))
                .await
                .unwrap();
            let replay = std::mem::take(&mut *operations.lock().unwrap());
            assert!(
                replay
                    .iter()
                    .all(|op| paths.iter().all(|path| op.path != path.to_string()))
            );
        }
        let verifier = store(backend);
        for path in paths {
            let observed = verifier
                .nodes
                .reads()
                .load_node_at_state(&path, Requirement::ANY)
                .await
                .unwrap();
            assert_eq!(
                observed.value().unwrap().locks().drop_intent(),
                Some(expected)
            );
        }
    }

    #[tokio::test]
    async fn drop_replaces_a_wounded_root_intent() {
        refence_final_drop(TxCommitStatus::Wounded, false, false).await;
    }

    #[tokio::test]
    async fn drop_replaces_wounded_node_intents() {
        refence_final_drop(TxCommitStatus::Wounded, true, false).await;
    }

    #[tokio::test]
    async fn drop_retries_if_aborted_owner_clears_the_intent() {
        for with_child in [false, true] {
            refence_final_drop(TxCommitStatus::Wounded, with_child, true).await;
        }
    }

    #[tokio::test]
    async fn drop_preserves_committed_intents() {
        for with_child in [false, true] {
            refence_final_drop(TxCommitStatus::Committed, with_child, false).await;
        }
    }

    async fn run_fence_shrink_race(fence_waits: bool) {
        let (backend, gate) = FirstSourceWriteGate::wrap(Arc::new(MemoryBackend::new()));
        let backend: Arc<dyn Backend> = backend;
        let primary = store(backend.clone());
        let peer = store(backend.clone());
        let (monitor, _background) = monitor_over(&primary);
        let retry = RetrySchedule {
            initial_interval: Duration::ZERO,
            max_interval: Duration::ZERO,
        };
        let primary_lifecycle = lifecycle_over(&primary, &monitor, retry);
        let peer_lifecycle = lifecycle_over(&peer, &monitor, retry);
        let split_id = tx_id(&[2]);
        let drop_id = tx_id(&[1]);

        let mut source = Node::leaf(LeafBody::from_entries([live_entry(b"a"), live_entry(b"z")]));
        source.locks_mut().set_structural_gate(split_id);
        assert!(
            primary
                .nodes
                .store_node(&collection(), &SOURCE, &source, None,)
                .await
                .unwrap()
        );
        let (mut shrunk, source_observation) = primary
            .nodes
            .load_node(&collection(), &SOURCE, Requirement::ANY)
            .await
            .unwrap();
        let (right, _) = shrunk.split(RIGHT).unwrap();
        shrunk.locks_mut().remove_structural_gate(&split_id);
        assert!(
            primary
                .nodes
                .store_node(&collection(), &RIGHT, &right, None)
                .await
                .unwrap()
        );
        monitor.begin_tx(&split_id);
        monitor.abort_owned_tx(&split_id).await.unwrap();

        gate.arm();
        let shrink_landed = if fence_waits {
            let fencing = tokio::spawn({
                let lifecycle = primary_lifecycle.clone();
                async move { lifecycle.fence_node(&collection(), &SOURCE, &drop_id).await }
            });
            gate.wait_until_entered().await;
            let shrink_landed = peer
                .nodes
                .store_node(&collection(), &SOURCE, &shrunk, Some(&source_observation))
                .await
                .unwrap();
            gate.release();
            fencing.await.unwrap().unwrap();
            shrink_landed
        } else {
            let shrinking = tokio::spawn({
                let nodes = primary.nodes.clone();
                let shrunk = shrunk.clone();
                let source_observation = source_observation.clone();
                async move {
                    nodes
                        .store_node(&collection(), &SOURCE, &shrunk, Some(&source_observation))
                        .await
                }
            });
            gate.wait_until_entered().await;
            let fence_result = peer_lifecycle
                .fence_node(&collection(), &SOURCE, &drop_id)
                .await;
            gate.release();
            let shrink_landed = shrinking.await.unwrap().unwrap();
            fence_result.unwrap();
            shrink_landed
        };
        assert_eq!(shrink_landed, fence_waits);

        let verifier = store(backend);
        let (final_source, _) = verifier
            .nodes
            .load_node(&collection(), &SOURCE, Requirement::ANY)
            .await
            .unwrap();
        assert_eq!(final_source.locks().drop_intent(), Some(&drop_id));
        assert_eq!(final_source.right_sibling(), shrink_landed.then_some(RIGHT));
    }

    /// The older holder and the younger requester of the waits below.
    fn older_holder_and_younger_requester() -> (TxId, TxId) {
        (
            TxId::with_priority(1_000_000_000, b"older"),
            TxId::with_priority(2_000_000_000, b"younger"),
        )
    }

    /// Writes a pending record of `holder` through its own cache, so that the
    /// test can later end it as GC would.
    async fn pending_record(
        backend: Arc<dyn Backend>,
        holder: TxId,
    ) -> (TxRecordStore, Observation<TxRecord>) {
        let transactions = TxRecordStore::new(
            CachedStore::new(backend, 1 << 20, Timeline::new(), None),
            DbPrefix::try_from("db").unwrap(),
        );
        let pending = transactions
            .set(&TxRecord::new(holder, TxCommitStatus::Pending))
            .await
            .unwrap();
        (transactions, pending)
    }

    /// Commits the holder of `pending` and deletes its record at once, before
    /// the next poll of a waiter.
    async fn commit_and_collect(transactions: &TxRecordStore, pending: &Observation<TxRecord>) {
        let holder = pending.value().unwrap().id;
        let committed = transactions
            .set_if(&TxRecord::new(holder, TxCommitStatus::Committed), pending)
            .await
            .unwrap();
        transactions.delete(&committed).await.unwrap();
    }

    /// Waits until `task` ends, at most one step of the holder poll after the
    /// holder left.
    async fn within_one_step<T>(task: tokio::task::JoinHandle<T>) -> T {
        let cap = RetryTiming::default().holder_poll.max_interval;
        tokio::time::timeout(cap + Duration::from_millis(10), task)
            .await
            .expect("the requester did not read the object again")
            .unwrap()
    }

    // ADR-024: a node fence that meets a pending holder reads the node again
    // after each step of its wait. The holder here leaves the node, and GC
    // deletes its transaction record.
    #[tokio::test(start_paused = true)]
    async fn a_fence_sees_a_holder_leave_the_node_before_its_final_status() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let owner = store(backend.clone());
        let waiter = store(backend.clone());
        let (monitor, _background) = monitor_over(&waiter);
        let lifecycle = lifecycle_over(&waiter, &monitor, RetrySchedule::default());
        let (holder, drop_id) = older_holder_and_younger_requester();
        let (transactions, pending) = pending_record(backend, holder).await;
        let mut node = Node::leaf(LeafBody::from_entries([live_entry(b"a")]));
        node.locks_mut().set_structural_gate(holder);
        assert!(
            owner
                .nodes
                .store_node(&collection(), &SOURCE, &node, None)
                .await
                .unwrap()
        );

        let fencing =
            tokio::spawn(
                async move { lifecycle.fence_node(&collection(), &SOURCE, &drop_id).await },
            );
        // The steps of the wait grow to the cap before the holder leaves.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!fencing.is_finished(), "the younger fence did not wait");
        let (mut node, observed) = owner
            .nodes
            .load_node(&collection(), &SOURCE, Requirement::ANY)
            .await
            .unwrap();
        assert!(node.locks_mut().remove_structural_gate(&holder));
        assert!(
            owner
                .nodes
                .store_node(&collection(), &SOURCE, &node, Some(&observed))
                .await
                .unwrap()
        );
        commit_and_collect(&transactions, &pending).await;

        within_one_step(fencing).await.unwrap();
        let (fenced, _) = owner
            .nodes
            .load_node(
                &collection(),
                &SOURCE,
                Requirement::after(owner.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(fenced.locks().drop_intent(), Some(&drop_id));
    }

    // ADR-024: a drop that meets a foreign topology freeze reads the record
    // again after each step of its wait. The holder here leaves the record,
    // and GC deletes its transaction record.
    #[tokio::test(start_paused = true)]
    async fn a_freeze_sees_a_holder_leave_the_record_before_its_final_status() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let owner = store(backend.clone());
        let waiter = store(backend.clone());
        let (monitor, _background) = monitor_over(&waiter);
        let lifecycle = lifecycle_over(&waiter, &monitor, RetrySchedule::default());
        let (holder, drop_id) = older_holder_and_younger_requester();
        let (transactions, pending) = pending_record(backend, holder).await;
        let mut record = CollectionRecord::new();
        assert!(record.set_topology_freeze(holder));
        assert!(
            owner
                .records
                .create_record(&collection(), &record)
                .await
                .unwrap()
        );
        assert!(
            owner
                .nodes
                .create_root(&collection(), &Node::leaf(LeafBody::new()))
                .await
                .unwrap()
        );
        let drop = CollectionChange {
            parent: CollectionAddress::root("db"),
            name: CollectionName::new("dropped").unwrap(),
            collection: collection(),
            expected: None,
            op: CollectionOp::Drop,
        };

        let dropping = tokio::spawn(async move {
            lifecycle
                .install_drop_intents(&drop_id, std::slice::from_ref(&drop))
                .await
        });
        // The steps of the wait grow to the cap before the holder leaves.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!dropping.is_finished(), "the younger drop did not wait");
        let (mut record, observed) = owner
            .records
            .load_record(&collection(), Requirement::ANY)
            .await
            .unwrap();
        assert!(record.remove_topology_freeze(&holder));
        assert!(
            owner
                .records
                .store_record(&record, &observed)
                .await
                .unwrap()
        );
        commit_and_collect(&transactions, &pending).await;

        within_one_step(dropping).await.unwrap();
        let (frozen, _) = owner
            .records
            .load_record(
                &collection(),
                Requirement::after(owner.timeline.currentness_barrier()),
            )
            .await
            .unwrap();
        assert_eq!(frozen.topology_freeze(), Some(&drop_id));
    }

    // ADR-117: a drop intent adds a holder. When its CAS and the fence of the
    // CAS stay in doubt, the owner learns that the intent can still land, so
    // that its commit pass keeps the identity pinned.
    #[tokio::test]
    async fn an_in_doubt_drop_intent_can_still_land() {
        let hooks = HookBackend::new(Arc::new(MemoryBackend::new()));
        let owner = AssemblyFixture::new(
            hooks.clone(),
            DbPrefix::try_from("db").unwrap(),
            &EngineConfig::default(),
        );
        let lifecycle = lifecycle(&owner);
        let collection = CollectionAddress::new("db", CollectionId::from_bytes([17; 16]));
        let mut change = CollectionChange {
            parent: CollectionAddress::root("db"),
            name: CollectionName::new("child").unwrap(),
            collection: collection.clone(),
            expected: None,
            op: CollectionOp::Create,
        };
        lifecycle
            .prepare_collections(std::slice::from_ref(&change))
            .await
            .unwrap();
        change.expected = Some(collection.id());
        change.op = CollectionOp::Drop;
        let dropper = tx_id(&[1]);
        owner.monitor.begin_tx(&dropper);
        let root = ObjectPath::TreeRoot {
            collection: collection.clone(),
        }
        .to_string();
        hooks.set_before(move |op| {
            let refused = matches!(op, BackendOp::WriteIf { path, .. } if *path == root);
            Box::pin(std::future::ready(if refused {
                Err(BackendError::Unavailable("no reply".into()))
            } else {
                Ok(())
            })) as HookFuture
        });

        let installed = lifecycle
            .install_drop_intents(&dropper, std::slice::from_ref(&change))
            .await;

        assert!(
            installed.as_ref().is_err_and(TransError::write_may_land),
            "{installed:?}"
        );
    }

    #[tokio::test]
    async fn collection_fence_retries_after_an_in_flight_shrink_lands() {
        run_fence_shrink_race(true).await;
    }

    #[tokio::test]
    async fn collection_fence_prevents_a_late_in_flight_shrink() {
        run_fence_shrink_race(false).await;
    }

    #[tokio::test]
    async fn reclamation_deletes_each_page_before_listing_more_nodes() {
        let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
        let primary = store(backend.clone());
        let (monitor, _background) = monitor_over(&primary);
        let lifecycle = lifecycle_over(&primary, &monitor, RetrySchedule::default());
        let collection = collection();
        primary
            .records
            .create_record(&collection, &CollectionRecord::new())
            .await
            .unwrap();
        primary
            .nodes
            .create_root(&collection, &Node::leaf(LeafBody::new()))
            .await
            .unwrap();
        for i in 0u16..257 {
            let mut bytes = [0; 16];
            bytes[..2].copy_from_slice(&i.to_be_bytes());
            primary
                .nodes
                .store_node(
                    &collection,
                    &NodeId::from_bytes(bytes),
                    &Node::leaf(LeafBody::new()),
                    None,
                )
                .await
                .unwrap();
        }
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        backend.set_before({
            let events = events.clone();
            move |op| {
                match op {
                    BackendOp::List { path, .. } => {
                        events.lock().unwrap().push(("list", path.to_string()))
                    }
                    BackendOp::DeleteIf { path, .. } => {
                        events.lock().unwrap().push(("delete", path.to_string()))
                    }
                    _ => {}
                }
                Box::pin(async { Ok(()) })
            }
        });
        assert!(
            lifecycle
                .reclaim(std::slice::from_ref(&collection), Requirement::ANY)
                .await
                .unwrap()
                > 0
        );
        let events = events.lock().unwrap();
        let first_delete = events.iter().position(|(op, _)| *op == "delete").unwrap();
        let second_list = events
            .iter()
            .enumerate()
            .filter(|(_, (op, _))| *op == "list")
            .nth(1)
            .unwrap()
            .0;
        assert!(
            first_delete < second_list,
            "cleanup must not retain the whole collection"
        );
        let deleted: Vec<_> = events
            .iter()
            .filter(|(op, _)| *op == "delete")
            .map(|(_, path)| path)
            .collect();
        assert_eq!(deleted.len(), 259);
        assert!(deleted[257].ends_with("/_r"));
        assert!(deleted[258].ends_with("/_i"));
    }

    #[tokio::test]
    async fn reclamation_deletes_objects_that_another_cleaner_changed() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let owner = store(backend.clone());
        let (monitor, _background) = monitor_over(&owner);
        let lifecycle = lifecycle_over(&owner, &monitor, RetrySchedule::default());
        let collection = collection();
        let mut record = CollectionRecord::new();
        record.add_directory_reader(tx_id(&[1]));
        owner
            .records
            .create_record(&collection, &record)
            .await
            .unwrap();
        owner
            .nodes
            .create_root(&collection, &Node::leaf(LeafBody::new()))
            .await
            .unwrap();
        owner
            .nodes
            .store_node(&collection, &SOURCE, &Node::leaf(LeafBody::new()), None)
            .await
            .unwrap();

        // Another cleaner, for example GC on another instance, changes each
        // object after the owner cached it.
        let cleaner = store(backend.clone());
        let (mut changed, observed) = cleaner
            .records
            .load_record(&collection, Requirement::ANY)
            .await
            .unwrap();
        assert!(changed.remove_directory_holder(&tx_id(&[1])));
        assert!(
            cleaner
                .records
                .store_record(&changed, &observed)
                .await
                .unwrap()
        );
        for path in [
            ObjectPath::TreeRoot {
                collection: collection.clone(),
            },
            ObjectPath::Node {
                collection: collection.clone(),
                id: SOURCE,
            },
        ] {
            let (node, observed) = cleaner
                .nodes
                .load_node_at(&path, Requirement::ANY)
                .await
                .unwrap();
            cleaner
                .nodes
                .store_node_at(&path, &node, &observed)
                .await
                .unwrap()
                .unwrap();
        }

        assert_eq!(
            lifecycle
                .reclaim(std::slice::from_ref(&collection), Requirement::ANY)
                .await
                .unwrap(),
            3
        );
        let left = backend
            .list(
                &format!("{COLLECTION}/"),
                None,
                glassdb_backend::ListLimit::new(10).unwrap(),
            )
            .await
            .unwrap();
        assert!(left.objects.is_empty(), "left {:?}", left.objects);
    }
}
