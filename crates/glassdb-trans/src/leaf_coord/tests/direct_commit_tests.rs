use super::*;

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
