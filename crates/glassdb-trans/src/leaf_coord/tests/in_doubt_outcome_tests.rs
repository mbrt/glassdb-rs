use super::*;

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

// The caller that runs a round is dropped after the CAS of the round came back
// in doubt, and then the leaf cannot be loaded again for the other member. The
// CAS can still land, so the member must get its in-doubt outcome and not the
// error of the load, which lets its owner retire (ADR-105, ADR-117).
#[tokio::test(start_paused = true)]
async fn a_member_stays_in_doubt_when_the_reload_fails_after_a_dropped_caller() {
    let hooked = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (coord, _nodes, _timeline, _bg) = coord_over(hooked.clone()).await;
    // The first CAS and every later operation on the leaf get no reply.
    let sent = Arc::new(tokio::sync::Notify::new());
    hooked.set_before({
        let sent = sent.clone();
        let failing = std::sync::atomic::AtomicBool::new(false);
        move |op| {
            if matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_n/")) {
                failing.store(true, Ordering::SeqCst);
                sent.notify_one();
            }
            let fail = op.path().contains("/_n/") && failing.load(Ordering::SeqCst);
            Box::pin(std::future::ready(if fail {
                Err(glassdb_backend::BackendError::Unavailable(
                    "no reply".into(),
                ))
            } else {
                Ok(())
            })) as HookFuture
        }
    });
    let submit = |key: &'static [u8], priority| {
        let coord = coord.clone();
        let tx = TxId::with_priority(priority, key);
        tokio::spawn(async move {
            let probe = Arc::new(AlwaysStageProbe {
                key: key.to_vec(),
                tx,
            });
            coord
                .submit_leaf(&leaf(), &tx, probe, Requirement::ANY)
                .await
        })
    };

    let caller = submit(b"caller", 1);
    tokio::task::yield_now().await;
    let member = submit(b"member", 2);
    sent.notified().await;
    tokio::task::yield_now().await;
    assert!(!member.is_finished(), "the member waits for the round");
    caller.abort();
    assert!(caller.await.is_err_and(|error| error.is_cancelled()));

    let outcome = member.await.unwrap();
    coord.close().await;
    assert!(
        matches!(
            outcome,
            Ok(Some(CoordinatedOutcome {
                outcome: MemberOutcome::InDoubt(_),
                ..
            }))
        ),
        "the member must not get the error of the round: {:?}",
        outcome.map(|outcome| outcome.map(|outcome| outcome.outcome))
    );
}

// A round of a busy leaf also polls the yield requests (ADR-110), and the poll
// can end after the CAS of the round landed. The caller that runs the round is
// dropped in that time. The member already has its outcome, so it must not be
// evaluated again: a direct commit that a peer overwrote would not find
// its marker, and its body would run a second time.
#[tokio::test(start_paused = true)]
async fn a_member_keeps_its_outcome_when_the_caller_is_dropped_during_the_poll() {
    let hooked = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (coord, _nodes, _timeline, _bg) = coord_over(hooked.clone()).await;
    let polled = Arc::new(tokio::sync::Notify::new());
    let poll_reply = Arc::new(tokio::sync::Notify::new());
    hooked.set_before({
        let (polled, poll_reply) = (polled.clone(), poll_reply.clone());
        move |op| {
            let poll = op.path().ends_with("/_y");
            let (polled, poll_reply) = (polled.clone(), poll_reply.clone());
            Box::pin(async move {
                if poll {
                    polled.notify_one();
                    poll_reply.notified().await;
                }
                Ok(())
            }) as HookFuture
        }
    });
    let submit = |key: &'static [u8], round: u64| {
        let coord = coord.clone();
        let tx = TxId::with_priority(round, key);
        tokio::spawn(async move {
            let probe = Arc::new(StickyCommitProbe {
                key: key.to_vec(),
                tx,
                evaluations: std::sync::atomic::AtomicUsize::new(0),
                seen_in_doubt: Arc::new(Mutex::new(None)),
            });
            coord
                .submit_leaf(&leaf(), &tx, probe, Requirement::ANY)
                .await
        })
    };

    // Rounds run back to back until one of them polls.
    let mut round = 1;
    let (caller, member) = loop {
        let mut caller = submit(b"caller", round);
        tokio::task::yield_now().await;
        let mut member = submit(b"member", round);
        let ended = async {
            let _ = tokio::join!(&mut caller, &mut member);
        };
        tokio::select! {
            () = ended => round += 1,
            () = polled.notified() => break (caller, member),
        }
    };
    // Let the CAS of the round land.
    rt::sleep(Duration::from_millis(100)).await;
    assert!(!member.is_finished(), "the round waits for its poll");
    let snapshot = coord.dedup_snapshot();
    assert_eq!(snapshot[0].batch_count, 2, "{snapshot:?}");
    caller.abort();
    assert!(caller.await.is_err_and(|error| error.is_cancelled()));
    poll_reply.notify_one();

    let outcome = member.await.unwrap();
    coord.close().await;
    assert!(
        matches!(
            outcome,
            Ok(Some(CoordinatedOutcome {
                outcome: MemberOutcome::Landed,
                ..
            }))
        ),
        "the member landed in the round of the dropped caller: {:?}",
        outcome.map(|outcome| outcome.map(|outcome| outcome.outcome))
    );
}
