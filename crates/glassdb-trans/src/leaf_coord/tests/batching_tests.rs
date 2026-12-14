use super::*;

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
