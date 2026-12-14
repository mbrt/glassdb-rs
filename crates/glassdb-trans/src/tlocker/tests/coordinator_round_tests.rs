use super::*;

// --- ADR-025: cross-transaction lock-acquisition deduplication ----------

/// A locker whose backend records ops and gates the first read.
async fn gated_locker() -> (Locker, TlCtx, OpLog, Arc<Gate>) {
    gated_locker_with(true).await
}

async fn write_gated_locker() -> (Locker, TlCtx, OpLog, Arc<Gate>) {
    gated_locker_for(false, GateKind::Write).await
}

// ADR-087: the next lock of a client on the leaf of its previous commit
// shares the round of that commit's write-back, when the lock arrives
// during the batching window.
#[tokio::test(start_paused = true)]
async fn lock_during_a_write_back_window_shares_its_round() {
    use glassdb_storage::transaction::{TxRecord, TxWrite};

    let window = Duration::from_millis(10);
    let (locker, ctx) = new_test_locker_with_window(
        Arc::new(MemoryBackend::new()),
        NodeSizePolicy::default(),
        NonZeroUsize::MIN,
        window,
    )
    .await;
    let first = mk_tid(1, "first");
    ctx.monitor.begin_tx(&first);
    let groups = group_of(b"a", put_intent(b"a"));
    let proofs = lock_ok(&locker, &first, &groups).await;
    let locked = LockedTx::from_proofs(groups, proofs).unwrap();
    let mut record = TxRecord::new(first, TxCommitStatus::Committed);
    record.writes = vec![TxWrite {
        key: logical_key(b"a"),
        value: Arc::from(b"value".as_slice()),
        deleted: false,
    }];
    ctx.monitor.commit_tx(record).await.unwrap();
    ctx.coord.stats_and_reset();

    // The write-back runs after the commit returns, and the next
    // transaction locks the same leaf during its window.
    let write_back = {
        let locker = locker.clone();
        tokio::spawn(async move { locker.keys().write_back(&first, &locked).await })
    };
    rt::sleep(window / 2).await;
    let next = mk_tid(2, "next");
    ctx.monitor.begin_tx(&next);
    lock_ok(&locker, &next, &group_of(b"b", put_intent(b"b"))).await;

    assert!(write_back.await.unwrap().is_empty());
    assert_eq!(ctx.coord.stats_and_reset().rounds, 1);
}

// Two concurrent read-lockers on one key merge into a single CAS round: one
// load + one store serves both, and both end up holding the shared read lock.
#[tokio::test(start_paused = true)]
async fn concurrent_readers_share_one_cas() {
    let (locker, ctx, log, gate) = gated_locker().await;
    let key = b"key";
    let tx1 = mk_tid(1, "r1");
    let tx2 = mk_tid(2, "r2");
    ctx.monitor.begin_tx(&tx1);
    ctx.monitor.begin_tx(&tx2);

    let (l1, l2) = (locker.clone(), locker.clone());
    let (t1, t2) = (tx1, tx2);
    let g1 = group_of(key, read_intent(key));
    let g2 = group_of(key, read_intent(key));
    let h1 = tokio::spawn(async move {
        l1.keys()
            .lock_leaves_at(&t1, &g1, false, Requirement::ANY)
            .await
    });
    let h2 = tokio::spawn(async move {
        l2.keys()
            .lock_leaves_at(&t2, &g2, false, Requirement::ANY)
            .await
    });

    // Under paused time this sleep only fires once both tasks are parked (the
    // driver in the gated load, the second queued); then release the load.
    rt::sleep(Duration::from_millis(50)).await;
    gate.release();

    assert!(matches!(
        h1.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    assert!(matches!(
        h2.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));

    let leaf_path = root_path().to_string();
    assert_eq!(
        count_stores(&log, &leaf_path),
        1,
        "two readers must share a single CAS"
    );
    let e = entry_of(&ctx, key).await.unwrap();
    assert_eq!(e.lock_type(), LockType::Read);
    assert_eq!(
        e.lock_holders().len(),
        2,
        "both readers hold the shared lock"
    );
}

// Two concurrent writers on *disjoint* keys of the same leaf do not conflict,
// so they batch into one CAS round rather than each doing its own load+store.
#[tokio::test(start_paused = true)]
async fn concurrent_disjoint_writers_share_one_cas() {
    let (locker, ctx, log, gate) = gated_locker_with(false).await;
    let ka = b"key-a".to_vec();
    let kb = same_leaf_sibling(&ka);
    seed_committed(&ctx, &ka, b"a").await;
    seed_committed(&ctx, &kb, b"b").await;
    log.lock().unwrap().clear();
    gate.arm();
    let tx1 = mk_tid(1, "w1");
    let tx2 = mk_tid(2, "w2");
    ctx.monitor.begin_tx(&tx1);
    ctx.monitor.begin_tx(&tx2);

    let (l1, l2) = (locker.clone(), locker.clone());
    let (t1, t2) = (tx1, tx2);
    let g1 = group_of(&ka, put_intent(&ka));
    let g2 = group_of(&kb, put_intent(&kb));
    let h1 = tokio::spawn(async move {
        l1.keys()
            .lock_leaves_at(&t1, &g1, false, Requirement::ANY)
            .await
    });
    let h2 = tokio::spawn(async move {
        l2.keys()
            .lock_leaves_at(&t2, &g2, false, Requirement::ANY)
            .await
    });

    rt::sleep(Duration::from_millis(50)).await;
    gate.release();

    assert!(matches!(
        h1.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    assert!(matches!(
        h2.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));

    let leaf_path = root_path().to_string();
    assert_eq!(
        count_stores(&log, &leaf_path),
        1,
        "disjoint writers batch into one CAS"
    );
    assert_eq!(
        entry_of(&ctx, &ka).await.unwrap().lock_holders(),
        std::slice::from_ref(&tx1)
    );
    assert_eq!(
        entry_of(&ctx, &kb).await.unwrap().lock_holders(),
        std::slice::from_ref(&tx2)
    );
}

// Two committed transactions writing *disjoint* keys of one leaf write back
// concurrently. Write-backs never lock-conflict, so they merge into a single
// CAS round (ADR-026) that publishes both current states and drops both holds.
#[tokio::test(start_paused = true)]
async fn concurrent_write_backs_share_one_cas() {
    // Gate is deferred so the un-gated lock+commit setup runs first.
    let (locker, ctx, log, gate) = gated_locker_with(false).await;
    let ka = b"key-a".to_vec();
    let kb = same_leaf_sibling(&ka);
    let leaf_path = root_path().to_string();

    let tx1 = mk_tid(1, "w1");
    let tx2 = mk_tid(2, "w2");
    seed_committed(&ctx, &ka, b"a").await;
    seed_committed(&ctx, &kb, b"b").await;
    let lt1 = lock_commit(&locker, &ctx, &tx1, &ka).await;
    let lt2 = lock_commit(&locker, &ctx, &tx2, &kb).await;

    // Gate only the write-back phase and count the stores it adds.
    let before = count_stores(&log, &leaf_path);
    gate.arm();
    let (l1, l2) = (locker.clone(), locker.clone());
    let (t1, t2) = (tx1, tx2);
    let h1 = tokio::spawn(async move { l1.keys().write_back(&t1, &lt1).await });
    let h2 = tokio::spawn(async move { l2.keys().write_back(&t2, &lt2).await });
    rt::sleep(Duration::from_millis(50)).await;
    gate.release();
    h1.await.unwrap();
    h2.await.unwrap();

    assert_eq!(
        count_stores(&log, &leaf_path) - before,
        1,
        "two write-backs on one leaf share a single CAS"
    );
    let ea = entry_of(&ctx, &ka).await.unwrap();
    assert_eq!(ea.current.writer(), Some(&tx1));
    assert!(ea.lock_holders().is_empty());
    let eb = entry_of(&ctx, &kb).await.unwrap();
    assert_eq!(eb.current.writer(), Some(&tx2));
    assert!(eb.lock_holders().is_empty());
}

// A write-back reorders into a concurrent acquire round for the same leaf on
// a disjoint key (ADR-026): one CAS both publishes the committer's current state and
// installs the new acquirer's lock.
#[tokio::test(start_paused = true)]
async fn write_back_joins_acquire_round() {
    let (locker, ctx, log, gate) = gated_locker_with(false).await;
    let ka = b"key-a".to_vec();
    let kb = same_leaf_sibling(&ka);
    let leaf_path = root_path().to_string();

    let tx1 = mk_tid(1, "w1");
    let lt1 = lock_commit(&locker, &ctx, &tx1, &ka).await;
    let tx2 = mk_tid(2, "w2");
    ctx.monitor.begin_tx(&tx2);
    let g2 = group_of(&kb, put_intent(&kb));

    let before = count_stores(&log, &leaf_path);
    gate.arm();
    let (l1, l2) = (locker.clone(), locker.clone());
    let (t1, t2) = (tx1, tx2);
    // The write-back is the driver (parks in the gated load); the acquire
    // queues and is absorbed once the load returns.
    let hw = tokio::spawn(async move { l1.keys().write_back(&t1, &lt1).await });
    let ha = tokio::spawn(async move {
        l2.keys()
            .lock_leaves_at(&t2, &g2, false, Requirement::ANY)
            .await
    });
    rt::sleep(Duration::from_millis(50)).await;
    gate.release();
    hw.await.unwrap();
    assert!(matches!(
        ha.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));

    assert_eq!(
        count_stores(&log, &leaf_path) - before,
        1,
        "the write-back joins the acquire's CAS round"
    );
    assert_eq!(
        entry_of(&ctx, &ka).await.unwrap().current.writer(),
        Some(&tx1)
    );
    assert_eq!(
        entry_of(&ctx, &kb).await.unwrap().lock_holders(),
        std::slice::from_ref(&tx2)
    );
}

// Cancelling the inline write-back driver must hand a merged live acquire
// to a new dedup owner. The committed write remains recoverable and a later
// idempotent write-back can finish it.
#[tokio::test(start_paused = true)]
async fn cancelled_write_back_hands_off_a_merged_acquire() {
    let (locker, ctx, _log, gate) = write_gated_locker().await;
    let written_key = b"key-a".to_vec();
    let acquired_key = same_leaf_sibling(&written_key);
    seed_committed(&ctx, &written_key, b"old-a").await;
    seed_committed(&ctx, &acquired_key, b"old-b").await;

    let writer = mk_tid(1, "writer");
    let locked = Arc::new(lock_commit(&locker, &ctx, &writer, &written_key).await);
    let acquirer = mk_tid(2, "acquirer");
    ctx.monitor.begin_tx(&acquirer);
    let acquire_group = group_of(&acquired_key, put_intent(&acquired_key));

    gate.arm();
    let write_locker = locker.clone();
    let write_id = writer;
    let write_locked = locked.clone();
    let write_back = tokio::spawn(async move {
        write_locker
            .keys()
            .write_back(&write_id, &write_locked)
            .await
    });
    rt::sleep(Duration::from_millis(50)).await;
    assert!(
        !write_back.is_finished(),
        "write-back must be the gated driver"
    );

    let acquire_locker = locker.clone();
    let acquire_id = acquirer;
    let acquire = tokio::spawn(async move {
        acquire_locker
            .keys()
            .lock_leaves_at(&acquire_id, &acquire_group, false, Requirement::ANY)
            .await
    });
    rt::sleep(Duration::from_millis(50)).await;
    assert!(
        !acquire.is_finished(),
        "the acquire must be queued behind write-back"
    );

    write_back.abort();
    assert!(write_back.await.unwrap_err().is_cancelled());
    gate.release();

    let acquired = tokio::time::timeout(Duration::from_secs(1), acquire)
        .await
        .expect("cancelling write-back orphaned the merged acquire")
        .unwrap()
        .unwrap();
    assert!(matches!(acquired, LeafSetOutcome::Locked(_)));

    let written = entry_of(&ctx, &written_key).await.unwrap();
    assert_eq!(written.lock_holders(), std::slice::from_ref(&writer));
    assert_ne!(written.current.writer(), Some(&writer));
    assert_eq!(
        entry_of(&ctx, &acquired_key).await.unwrap().lock_holders(),
        std::slice::from_ref(&acquirer)
    );

    locker.keys().write_back(&writer, &locked).await;
    let written = entry_of(&ctx, &written_key).await.unwrap();
    assert!(written.lock_holders().is_empty());
    assert_eq!(written.current.writer(), Some(&writer));
}

// A write-back CAS can land immediately before its future is cancelled.
// CachedStore must discard uncertain local knowledge, and replaying the
// idempotent write-back must converge on the landed committed state.
#[tokio::test]
async fn cancelled_landed_write_back_is_recoverable() {
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hook = HookBackend::new(memory);
    let (locker, ctx) = new_test_locker(hook.clone()).await;
    let key = b"key";
    seed_committed(&ctx, key, b"old").await;

    let writer = mk_tid(1, "writer");
    let locked = Arc::new(lock_commit(&locker, &ctx, &writer, key).await);
    let landed = Arc::new(Notify::new());
    let leaf_path = root_path().to_string();
    hook.set_after({
        let landed = landed.clone();
        move |operation, outcome| {
            let park = matches!(operation, BackendOp::WriteIf { path, .. }
                if *path == leaf_path)
                && outcome.is_success();
            let landed = landed.clone();
            Box::pin(async move {
                if park {
                    landed.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    });

    let task_locker = locker.clone();
    let task_writer = writer;
    let task_locked = locked.clone();
    let write_back = tokio::spawn(async move {
        task_locker
            .keys()
            .write_back(&task_writer, &task_locked)
            .await
    });
    landed.notified().await;
    write_back.abort();
    assert!(write_back.await.unwrap_err().is_cancelled());
    hook.clear_after();

    let entry = entry_of(&ctx, key).await.unwrap();
    assert!(entry.lock_holders().is_empty());
    assert_eq!(entry.current.writer(), Some(&writer));

    locker.keys().write_back(&writer, &locked).await;
    let entry = entry_of(&ctx, key).await.unwrap();
    assert!(entry.lock_holders().is_empty());
    assert_eq!(entry.current.writer(), Some(&writer));
}

// Two recovery releases for disjoint keys of one leaf batch into one CAS
// round (ADR-026); neither publishes a value.
#[tokio::test(start_paused = true)]
async fn concurrent_releases_share_one_cas() {
    let (locker, ctx, log, gate) = gated_locker_with(false).await;
    let ka = b"key-a".to_vec();
    let kb = same_leaf_sibling(&ka);
    let leaf_path = root_path().to_string();

    let tx1 = mk_tid(1, "r1");
    let tx2 = mk_tid(2, "r2");
    ctx.monitor.begin_tx(&tx1);
    ctx.monitor.begin_tx(&tx2);
    seed_committed(&ctx, &ka, b"a").await;
    seed_committed(&ctx, &kb, b"b").await;
    lock_ok(&locker, &tx1, &group_of(&ka, put_intent(&ka))).await;
    lock_ok(&locker, &tx2, &group_of(&kb, put_intent(&kb))).await;

    let before = count_stores(&log, &leaf_path);
    gate.arm();
    let (l1, l2) = (locker.clone(), locker.clone());
    let (t1, t2) = (tx1, tx2);
    let path1 = root_path();
    let path2 = root_path();
    let h1 =
        tokio::spawn(async move { l1.keys().release_leaf(&t1, &path1, Requirement::ANY).await });
    let h2 =
        tokio::spawn(async move { l2.keys().release_leaf(&t2, &path2, Requirement::ANY).await });
    rt::sleep(Duration::from_millis(50)).await;
    gate.release();
    h1.await.unwrap().unwrap();
    h2.await.unwrap().unwrap();

    assert_eq!(
        count_stores(&log, &leaf_path) - before,
        1,
        "two releases on one leaf share a single CAS"
    );
    // Both locks are gone; the seeded committed current states remain unchanged.
    assert!(
        entry_of(&ctx, &ka).await.unwrap().lock_holders().is_empty(),
        "first lock released"
    );
    assert!(
        entry_of(&ctx, &kb).await.unwrap().lock_holders().is_empty(),
        "second lock released"
    );
}

// ADR-028: two writers on the *same* key now share one CAS round. The
// member evaluation visits the older first — it stages its lock — and the
// younger, observing that live staged holder it cannot wound, emits `Wait`
// and blocks (hold-and-wait). One store serves the round; the younger is not
// wounded, it simply waits its turn.
#[tokio::test(start_paused = true)]
async fn same_key_writers_share_one_cas() {
    let (locker, ctx, log, gate) = gated_locker().await;
    let key = b"key";
    let old = mk_tid(1, "old");
    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&old);
    ctx.monitor.begin_tx(&young);

    let (lo, ly) = (locker.clone(), locker.clone());
    let (to, ty) = (old, young);
    let go = group_of(key, put_intent(key));
    let gy = group_of(key, put_intent(key));
    let ho = tokio::spawn(async move {
        lo.keys()
            .lock_leaves_at(&to, &go, false, Requirement::ANY)
            .await
    });
    let hy = tokio::spawn(async move {
        ly.keys()
            .lock_leaves_at(&ty, &gy, false, Requirement::ANY)
            .await
    });

    // Once both tasks are parked (driver in the gated load, the other queued),
    // release the load so the round evaluates both members.
    rt::sleep(Duration::from_millis(50)).await;
    gate.release();

    // The older locks; the younger is left waiting on it, not wounded.
    assert!(matches!(
        ho.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    rt::sleep(Duration::from_millis(50)).await;
    assert!(!hy.is_finished(), "the younger waits for the older holder");

    let leaf_path = root_path().to_string();
    assert_eq!(
        count_stores(&log, &leaf_path),
        1,
        "same-key writers share a single CAS round"
    );
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().lock_holders(),
        std::slice::from_ref(&old)
    );
    assert_eq!(
        ctx.monitor.tx_status(&young).await.unwrap(),
        TxCommitStatus::Pending,
        "the younger is not wounded, only waiting"
    );

    // Drain the still-waiting younger so the test's spawned task does not leak.
    hy.abort();
    let _ = hy.await;
}

// ADR-028 regression (oldest-first planning): after the older releases its same-key
// lock, the waiting younger makes progress and acquires — the member order
// guarantees liveness without either transaction being wounded.
#[tokio::test(start_paused = true)]
async fn same_key_younger_proceeds_after_older_releases() {
    let (locker, ctx, log, gate) = gated_locker().await;
    let key = b"key";
    let old = mk_tid(1, "old");
    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&old);
    ctx.monitor.begin_tx(&young);

    let (lo, ly) = (locker.clone(), locker.clone());
    let (to, ty) = (old, young);
    let go = group_of(key, put_intent(key));
    let gy = group_of(key, put_intent(key));
    let ho = tokio::spawn(async move {
        lo.keys()
            .lock_leaves_at(&to, &go, false, Requirement::ANY)
            .await
    });
    let hy = tokio::spawn(async move {
        ly.keys()
            .lock_leaves_at(&ty, &gy, false, Requirement::ANY)
            .await
    });

    rt::sleep(Duration::from_millis(50)).await;
    gate.release();
    assert!(matches!(
        ho.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));

    // The older releases; the younger's hold-and-wait loop then re-acquires.
    locker
        .keys()
        .release_leaf(&old, &root_path(), Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(
        hy.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().lock_holders(),
        std::slice::from_ref(&young)
    );

    // A load per poll, but only three CAS stores: the older's acquire, the
    // older's release, then the younger's acquire. The younger's waiting
    // rounds stage nothing, so they add no stores.
    let leaf_path = root_path().to_string();
    assert_eq!(count_stores(&log, &leaf_path), 3);
}

// ADR-028 regression (equal priority): two same-priority writers on one key
// never wound each other (that would livelock across renews). The
// coordinator's round-local byte tiebreak picks one deterministic winner.
// The loser waits until the winner releases, then proceeds. Both make progress.
#[tokio::test(start_paused = true)]
async fn equal_priority_same_key_one_winner_no_livelock() {
    let (locker, ctx, log, gate) = gated_locker().await;
    let key = b"key";
    // Same priority (order 1), distinct prefixes: `aaaa` < `bbbb` by the
    // coordinator's byte tiebreak, so `a` is the deterministic round winner.
    let a = mk_tid(1, "aaaa");
    let b = mk_tid(1, "bbbb");
    assert!(
        !a.older(&b) && !b.older(&a),
        "the two must be equal priority"
    );
    ctx.monitor.begin_tx(&a);
    ctx.monitor.begin_tx(&b);

    let (la, lb) = (locker.clone(), locker.clone());
    let (ta, tb) = (a, b);
    let ga = group_of(key, put_intent(key));
    let gb = group_of(key, put_intent(key));
    let ha = tokio::spawn(async move {
        la.keys()
            .lock_leaves_at(&ta, &ga, false, Requirement::ANY)
            .await
    });
    let hb = tokio::spawn(async move {
        lb.keys()
            .lock_leaves_at(&tb, &gb, false, Requirement::ANY)
            .await
    });

    rt::sleep(Duration::from_millis(50)).await;
    gate.release();

    // The tiebreak winner locks; the loser waits (not wounded).
    assert!(matches!(
        ha.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    rt::sleep(Duration::from_millis(50)).await;
    assert!(!hb.is_finished(), "the loser waits without being wounded");
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().lock_holders(),
        std::slice::from_ref(&a)
    );
    assert_eq!(
        ctx.monitor.tx_status(&b).await.unwrap(),
        TxCommitStatus::Pending
    );

    // After the winner releases, the loser proceeds: progress, no livelock.
    locker
        .keys()
        .release_leaf(&a, &root_path(), Requirement::ANY)
        .await
        .unwrap();
    assert!(matches!(
        hb.await.unwrap().unwrap(),
        LeafSetOutcome::Locked(_)
    ));
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().lock_holders(),
        std::slice::from_ref(&b)
    );

    // Three CAS stores: the winner's acquire, its release, then the loser's
    // acquire. The loser's waiting rounds stage nothing.
    let leaf_path = root_path().to_string();
    assert_eq!(count_stores(&log, &leaf_path), 3);
}

// ADR-028 regression (commute): a committed holder's write-back and another
// transaction's acquire of the *same* key join one coordinator round with the
// same result regardless of wound-wait member order — the write-back publishes
// the committed current state and drops its hold, the acquirer ends holding the
// lock over the help-forwarded value. Run both orderings to show it commutes.
#[tokio::test(start_paused = true)]
async fn release_and_acquire_same_key_commute() {
    for (wb_order, acq_order) in [(1u64, 2u64), (2u64, 1u64)] {
        let (locker, ctx, log, gate) = gated_locker_with(false).await;
        let key = b"key";
        let leaf_path = root_path().to_string();

        // A committed holder leaves its write lock held pending write-back.
        let committer = mk_tid(wb_order, "wb");
        let lt = lock_commit(&locker, &ctx, &committer, key).await;
        let acquirer = mk_tid(acq_order, "acq");
        ctx.monitor.begin_tx(&acquirer);
        let g = group_of(key, put_intent(key));

        let before = count_stores(&log, &leaf_path);
        gate.arm();
        let (lw, la) = (locker.clone(), locker.clone());
        let (cw, ca) = (committer, acquirer);
        let hw = tokio::spawn(async move { lw.keys().write_back(&cw, &lt).await });
        let ha = tokio::spawn(async move {
            la.keys()
                .lock_leaves_at(&ca, &g, false, Requirement::ANY)
                .await
        });
        rt::sleep(Duration::from_millis(50)).await;
        gate.release();
        hw.await.unwrap();
        assert!(matches!(
            ha.await.unwrap().unwrap(),
            LeafSetOutcome::Locked(_)
        ));

        assert_eq!(
            count_stores(&log, &leaf_path) - before,
            1,
            "write-back and acquire share one CAS (order {wb_order}/{acq_order})"
        );
        let e = entry_of(&ctx, key).await.unwrap();
        assert_eq!(
            e.lock_holders(),
            std::slice::from_ref(&acquirer),
            "the acquirer holds the lock (order {wb_order}/{acq_order})"
        );
        assert_eq!(
            e.current.writer(),
            Some(&committer),
            "the committed value is published (order {wb_order}/{acq_order})"
        );
    }
}

// `close` cancels new submissions; the dedup snapshot tracks only live
// coordination, so it is empty while idle and after an uncontended lock.
#[tokio::test]
async fn close_cancels_new_locks_and_snapshot_tracks_idle() {
    let (locker, ctx) = init_tl_test().await;
    assert!(
        ctx.coord.dedup_snapshot().is_empty(),
        "no coordination while idle"
    );

    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);
    lock_ok(&locker, &tx, &group_of(b"key", put_intent(b"key"))).await;
    assert!(
        ctx.coord.dedup_snapshot().is_empty(),
        "an uncontended lock leaves no dedup key behind"
    );

    ctx.coord.close().await;
    let err = locker
        .keys()
        .lock_leaves_at(
            &tx,
            &group_of(b"key2", put_intent(b"key2")),
            false,
            Requirement::ANY,
        )
        .await;
    assert!(err.is_err(), "locking after close is cancelled");
}
