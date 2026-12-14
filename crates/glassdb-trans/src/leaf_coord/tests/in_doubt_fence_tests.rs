use super::*;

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
