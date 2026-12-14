use super::*;

#[tokio::test]
async fn overwrite_does_not_take_membership_lock() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    seed_committed(&ctx, key, b"old").await;
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);

    lock_ok(&locker, &tx, &group_of(key, put_intent(key))).await;
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(loaded.node().locks().structural_gate().holders().is_empty());
    assert!(loaded.node().locks().membership().holders().is_empty());
    assert_eq!(loaded.node().locks().membership_generation(), 0);
}

#[tokio::test]
async fn scan_membership_reader_does_not_bump_membership_generation() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    seed_committed(&ctx, key, b"old").await;
    let tx = mk_tid(1, "scan");
    ctx.monitor.begin_tx(&tx);

    let mut groups = group_of(key, put_intent(key));
    groups.get_mut(&root_path()).unwrap().membership = LockType::Read;
    lock_ok(&locker, &tx, &groups).await;

    let path = root_path();
    let loaded = ctx
        .nodes
        .load_leaf(
            &path,
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        loaded.node().locks().membership().lock_type(),
        LockType::Read
    );
    assert!(loaded.node().locks().membership().contains(&tx));
    assert_eq!(loaded.node().locks().membership_generation(), 0);

    locker
        .keys()
        .release_leaf(&tx, &path, Requirement::ANY)
        .await
        .unwrap();
    let loaded = ctx
        .nodes
        .load_leaf(
            &path,
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert!(loaded.node().locks().membership().holders().is_empty());
    assert_eq!(loaded.node().locks().membership_generation(), 0);
}

// A group that scans the leaf and creates a key in it holds the
// membership lock exclusively (ADR-119). A creator of another key waits
// for it, and then shares the lock as a plain writer.
#[tokio::test(start_paused = true)]
async fn a_creator_waits_for_a_scanning_creator() {
    let (locker, ctx) = init_tl_test().await;
    let ka = b"key-a".to_vec();
    let kb = same_leaf_sibling(&ka);
    let old = mk_tid(1, "old");
    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&old);
    ctx.monitor.begin_tx(&young);

    let mut scanning = group_of(&ka, put_intent(&ka));
    scanning.get_mut(&root_path()).unwrap().membership = LockType::Read;
    lock_ok(&locker, &old, &scanning).await;
    let membership =
        |lock: &glassdb_storage::GroupLock| (lock.holders().to_vec(), lock.is_exclusive());
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        membership(loaded.node().locks().membership()),
        (vec![old], true)
    );

    let (waiting_locker, waiting_id) = (locker.clone(), young);
    let waiting_group = group_of(&kb, put_intent(&kb));
    let waiting = tokio::spawn(async move {
        waiting_locker
            .keys()
            .lock_leaves_at(&waiting_id, &waiting_group, false, Requirement::ANY)
            .await
    });
    rt::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());

    ctx.monitor.abort_owned_tx(&old).await.unwrap();
    assert!(matches!(
        waiting.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(
        membership(loaded.node().locks().membership()),
        (vec![young], false)
    );
}

#[tokio::test(start_paused = true)]
async fn disjoint_creates_share_the_membership_write_lock() {
    let (locker, ctx) = init_tl_test().await;
    let ka = b"key-a".to_vec();
    let kb = same_leaf_sibling(&ka);
    let old = mk_tid(1, "old");
    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&old);
    ctx.monitor.begin_tx(&young);

    lock_ok(&locker, &old, &group_of(&ka, put_intent(&ka))).await;
    // The live creator of another key does not block this create (ADR-119).
    lock_ok(&locker, &young, &group_of(&kb, put_intent(&kb))).await;

    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let membership = loaded.node().locks().membership();
    assert_eq!(membership.lock_type(), LockType::Write);
    let mut expected = vec![old, young];
    expected.sort();
    assert_eq!(membership.holders(), expected.as_slice());
    assert_eq!(entry_of(&ctx, &ka).await.unwrap().lock_holders(), &[old]);
    assert_eq!(entry_of(&ctx, &kb).await.unwrap().lock_holders(), &[young]);
}

// One coordinated round publishes every member's staged change in a single
// CAS (ADR-028), so the receipt of the lock CAS proves only the state that
// round started from. A peer's create carried by that same CAS changes the
// leaf's membership, which ADR-032 condition (a) must still catch.
#[tokio::test(start_paused = true)]
async fn a_peer_create_in_one_round_cannot_certify_a_scan() {
    let (locker, ctx, log, gate) = gated_locker_with(false).await;
    let leaf_path = root_path().to_string();
    let scanner = mk_tid(1, "scanner");
    let peer = mk_tid(2, "peer");
    ctx.monitor.begin_tx(&scanner);
    ctx.monitor.begin_tx(&peer);

    // The membership a scan of this leaf would have recorded.
    let loaded = ctx
        .nodes
        .load_leaf(&root_path(), Requirement::ANY)
        .await
        .unwrap();
    let observed = loaded.observation().clone();
    let observed_membership = loaded.node().locks().membership_generation();
    let barrier = ctx.timeline.currentness_barrier();

    // The gated leaf load keeps the round open, so the peer's create and
    // the scanner's own lock land in one CAS.
    let before = count_stores(&log, &leaf_path);
    gate.arm();
    let peer_lock = tokio::spawn({
        let (locker, peer) = (locker.clone(), peer);
        async move {
            let mut groups = group_of(b"phantom", put_intent(b"phantom"));
            for group in groups.values_mut() {
                group.membership = LockType::Write;
            }
            locker
                .keys()
                .lock_leaves_at(&peer, &groups, false, Requirement::ANY)
                .await
        }
    });
    let scanner_lock = tokio::spawn({
        let (locker, scanner) = (locker.clone(), scanner);
        async move {
            let groups = group_of(b"read", read_intent(b"read"));
            locker
                .keys()
                .lock_leaves_at(&scanner, &groups, false, Requirement::ANY)
                .await
        }
    });
    rt::sleep(Duration::from_millis(50)).await;
    gate.release();
    assert!(matches!(
        peer_lock.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    let LeafSetOutcome::Locked(proofs) = scanner_lock.await.unwrap().unwrap() else {
        panic!("the scanner's read lock must be acquired");
    };
    assert_eq!(
        count_stores(&log, &leaf_path) - before,
        1,
        "both transactions must share one leaf CAS"
    );

    let locked = LockedTx::from_proofs(group_of(b"read", read_intent(b"read")), proofs).unwrap();
    assert!(
        locked
            .groups
            .values()
            .any(|group| group.proof.evidence.validates(&observed, barrier)),
        "the shared CAS started from exactly the observed leaf state"
    );
    assert!(
        !locked.certifies_membership(&observed, observed_membership, barrier),
        "a create published by the same CAS leaves a membership the scan never saw"
    );
}

/// Stores the root leaf with `holders` as membership readers, and their
/// records with `status` through a store that the locker's monitor does
/// not share, so that the monitor knows none of these statuses.
async fn seed_membership_readers(
    ctx: &TlCtx,
    backend: Arc<dyn Backend>,
    holders: &[TxId],
    status: TxCommitStatus,
) {
    use glassdb_storage::transaction::TxRecord;
    let peer = AssemblyFixture::new(
        backend,
        DbPrefix::try_from("test").unwrap(),
        &EngineConfig::default(),
    );
    let mut root = Node::leaf(LeafBody::new());
    for holder in holders {
        root.locks_mut().add_membership_reader(*holder);
        peer.tx_records
            .set(&TxRecord::new(*holder, status))
            .await
            .unwrap();
    }
    replace_root(ctx, &root).await;
}

fn reader_ids(count: u64) -> Vec<TxId> {
    (0..count)
        .map(|index| mk_tid(10 + index, &format!("r{index}")))
        .collect()
}

fn tx_record_reads(log: &OpLog) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|op| op.op == "read" && op.path.contains("/_t/"))
        .count()
}

// Scans that are wounded and replay leave their old identities as
// membership readers. A membership writer must give each one a final
// status before its CAS, so it reads their records in parallel, with a
// bound. Read sequentially, hundreds of them made the CAS lose to new
// readers every time.
#[tokio::test]
async fn a_membership_writer_resolves_stale_readers_in_bounded_waves() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hooked = HookBackend::new(memory.clone());
    let gate = BatchGate::install(&hooked, GateKind::Read);
    // See `batch_gated_locker` for the zero window.
    let (locker, ctx) = new_test_locker_with_window(
        hooked,
        NodeSizePolicy::default(),
        NonZeroUsize::MIN,
        Duration::ZERO,
    )
    .await;
    let readers = reader_ids(40);
    seed_membership_readers(&ctx, memory, &readers, TxCommitStatus::BlindWounded).await;
    let writer = mk_tid(1, "writer");
    ctx.monitor.begin_tx(&writer);

    gate.arm();
    let groups = group_of(b"new", put_intent(b"new"));
    let (outcome, widths) = operation_widths(
        locker
            .keys()
            .lock_leaves_at(&writer, &groups, false, Requirement::ANY),
        &gate,
    )
    .await;

    gate.armed.store(false, Ordering::SeqCst);

    assert!(matches!(outcome.unwrap(), LeafSetOutcome::Locked(_)));
    assert_eq!(widths, vec![16, 16, 8]);
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(loaded.node().locks().membership().holders(), &[writer]);
}

// The holders of a membership read lock leave it only when a membership
// writer removes them. A new reader removes the ones that it already
// knows to be final in its own CAS, without a record read, so that the
// lock does not grow while no writer gets in.
#[tokio::test]
async fn a_new_membership_reader_removes_holders_known_to_be_final() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(memory.clone()));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    let stale = reader_ids(3);
    let live = mk_tid(20, "live");
    let mut holders = stale.clone();
    holders.push(live);
    seed_membership_readers(&ctx, memory, &stale, TxCommitStatus::BlindWounded).await;
    let mut root = Node::leaf(LeafBody::new());
    for holder in &holders {
        root.locks_mut().add_membership_reader(*holder);
    }
    replace_root(&ctx, &root).await;
    for holder in &stale {
        assert!(ctx.monitor.tx_status(holder).await.unwrap().is_final());
    }
    let reader = mk_tid(1, "reader");
    ctx.monitor.begin_tx(&reader);
    log.lock().unwrap().clear();

    let mut groups = group_of_intents(Vec::new());
    groups.get_mut(&root_path()).unwrap().membership = LockType::Read;
    lock_ok(&locker, &reader, &groups).await;

    assert_eq!(tx_record_reads(&log), 0);
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut expected = vec![live, reader];
    expected.sort();
    assert_eq!(loaded.node().locks().membership().holders(), expected);
}

// While a membership writer must wait for an older reader, wounding a
// younger reader gains nothing: the wait makes the writer resolve all
// readers again, and the younger one can finish in the meantime.
#[tokio::test(start_paused = true)]
async fn a_membership_writer_that_must_wait_wounds_no_reader() {
    let (locker, ctx) = init_tl_test().await;
    let older = mk_tid(1, "older");
    let writer = mk_tid(2, "writer");
    let younger = mk_tid(3, "younger");
    for id in [older, writer, younger] {
        ctx.monitor.begin_tx(&id);
    }
    let mut scan = group_of_intents(Vec::new());
    scan.get_mut(&root_path()).unwrap().membership = LockType::Read;
    lock_ok(&locker, &older, &scan).await;
    lock_ok(&locker, &younger, &scan).await;

    let waiting = tokio::spawn({
        let locker = locker.clone();
        let groups = group_of(b"new", put_intent(b"new"));
        async move {
            locker
                .keys()
                .lock_leaves_at(&writer, &groups, false, Requirement::ANY)
                .await
        }
    });
    // Wait less than the first lease refresh (half the pending timeout),
    // so that the readers still have no pending record and the wound of
    // the younger one is blind.
    rt::sleep(ProtocolTiming::simulation().pending_timeout() / 4).await;

    assert!(!waiting.is_finished());
    assert_eq!(
        ctx.monitor.tx_status(&younger).await.unwrap(),
        TxCommitStatus::Pending
    );
    ctx.monitor.abort_owned_tx(&older).await.unwrap();
    assert!(matches!(
        waiting.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    assert_eq!(
        ctx.monitor.tx_status(&younger).await.unwrap(),
        TxCommitStatus::BlindWounded
    );
}
