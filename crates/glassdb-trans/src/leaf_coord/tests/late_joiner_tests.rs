use super::*;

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
