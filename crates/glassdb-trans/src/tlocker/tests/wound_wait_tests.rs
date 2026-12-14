use super::*;

// Under contention, most wounds are blind, because a short transaction
// writes no pending record. A lock CAS fences the decision to drop such a
// holder, so a writer whose cached leaf is current takes the lock with one
// CAS and no reload (ADR-104).
#[tokio::test]
async fn a_writer_drops_a_blind_wounded_holder_without_a_reload() {
    use glassdb_storage::transaction::{TxRecord, TxRecordStore};
    let memory: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let recorder = Arc::new(RecordingBackend::new(memory.clone()));
    let log = recorder.log();
    let (locker, ctx) = new_test_locker(recorder).await;
    let holder = mk_tid(1, "holder");
    let mut held = LeafEntry::new(b"apple");
    held.replace_write_lock(holder);
    install_entries(&ctx, [held]).await;
    TxRecordStore::new(
        glassdb_storage::CachedStore::new(memory, 1 << 20, Timeline::new(), None),
        DbPrefix::try_from("test").unwrap(),
    )
    .set(&TxRecord::new(holder, TxCommitStatus::BlindWounded))
    .await
    .unwrap();

    let tx = mk_tid(2, "tx");
    ctx.monitor.begin_tx(&tx);
    log.lock().unwrap().clear();
    lock_ok_at(
        &locker,
        &tx,
        &group_of_intents(vec![put_intent(b"apple")]),
        Requirement::ANY,
    )
    .await;

    let calls = log
        .lock()
        .unwrap()
        .iter()
        .filter(|op| op.path == root_path().to_string())
        .map(|op| op.op)
        .collect::<Vec<_>>();
    assert_eq!(calls, ["write_if"]);
}

#[tokio::test]
async fn shared_read_locks() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    let tx1 = mk_tid(1, "tx1");
    let tx2 = mk_tid(2, "tx2");
    ctx.monitor.begin_tx(&tx1);
    ctx.monitor.begin_tx(&tx2);

    lock_ok(&locker, &tx1, &group_of(key, read_intent(key))).await;
    lock_ok(&locker, &tx2, &group_of(key, read_intent(key))).await;

    let e = entry_of(&ctx, key).await.unwrap();
    assert_eq!(e.lock_type(), LockType::Read);
    let mut holders = e.lock_holders().to_vec();
    holders.sort_by_key(|t| t.to_string());
    let mut expected = vec![tx1, tx2];
    expected.sort_by_key(|t| t.to_string());
    assert_eq!(holders, expected);
}

#[tokio::test(start_paused = true)]
async fn older_wounds_younger_write_holder() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";

    // Seed a committed value so the key exists (write lock, not create).
    seed_committed(&ctx, key, b"v0").await;

    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&young);
    lock_ok(&locker, &young, &group_of(key, put_intent(key))).await;

    let old = mk_tid(1, "old");
    ctx.monitor.begin_tx(&old);
    // The older tx wounds the younger holder and takes the lock immediately.
    lock_ok(&locker, &old, &group_of(key, put_intent(key))).await;

    let e = entry_of(&ctx, key).await.unwrap();
    assert_eq!(e.lock_holders(), std::slice::from_ref(&old));
    assert_eq!(
        ctx.monitor.tx_status(&young).await.unwrap(),
        TxCommitStatus::BlindWounded
    );
}

// In one round, an older member drops the key and membership locks of a
// holder that this instance knows as wounded, and then the member of that
// holder resolves against the stage. The member must stage no key lock,
// because its membership lock is gone (ADR-077).
#[tokio::test(start_paused = true)]
async fn a_wounded_member_stages_nothing_after_an_older_member_drops_its_locks() {
    let window = Duration::from_millis(10);
    let (locker, ctx) = new_test_locker_with_window(
        Arc::new(MemoryBackend::new()),
        NodeSizePolicy::default(),
        NonZeroUsize::MIN,
        window,
    )
    .await;
    seed_committed(&ctx, b"k0", b"v0").await;
    seed_committed(&ctx, b"k1", b"v0").await;
    let wounded = mk_tid(2, "wounded");
    ctx.monitor.begin_tx(&wounded);
    let delete = || KeyIntent {
        desired: Desired::Delete,
        ..put_intent(b"k0")
    };
    lock_ok(&locker, &wounded, &group_of(b"k0", delete())).await;
    assert_eq!(
        ctx.monitor.preempt_tx(&wounded).await.unwrap(),
        TxFinalStatus::Aborted
    );
    let older = mk_tid(1, "older");
    ctx.monitor.begin_tx(&older);
    ctx.coord.stats_and_reset();

    let keys = locker.keys();
    let (deletes, writes) = (
        group_of(b"k0", delete()),
        group_of(b"k1", put_intent(b"k1")),
    );
    let (deleted, write) = tokio::join!(
        keys.lock_leaves_at(&older, &deletes, false, Requirement::ANY),
        keys.lock_leaves_at(&wounded, &writes, false, Requirement::ANY),
    );

    assert_eq!(ctx.coord.stats_and_reset().rounds, 1);
    assert!(matches!(deleted.unwrap(), LeafSetOutcome::Locked(_)));
    assert!(matches!(write.unwrap(), LeafSetOutcome::Conflict));
    let k1 = entry_of(&ctx, b"k1").await.unwrap();
    assert!(k1.lock_holders().is_empty());
    let k0 = entry_of(&ctx, b"k0").await.unwrap();
    assert_eq!(k0.lock_holders(), std::slice::from_ref(&older));
    let root = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let membership = root.node().locks().membership();
    assert!(membership.contains(&older) && !membership.contains(&wounded));
}

// A writer that drops an aborted or wounded holder also removes the other
// locks of that holder in the same leaf, in the CAS that it writes anyway.
// A committed holder keeps its other locks.
#[tokio::test(start_paused = true)]
async fn writer_sweeps_the_other_locks_of_dead_holders() {
    use glassdb_storage::transaction::{TxRecord, TxWrite};
    let (locker, ctx) = init_tl_test().await;
    // Existing keys take write locks, so no stage needs the membership
    // lock, whose removal of a dead writer already clears its key locks.
    seed_inline(&ctx, &[b"j", b"k", b"m", b"n", b"p", b"q"]).await;

    let young = mk_tid(3, "young");
    ctx.monitor.begin_tx(&young);
    lock_ok(
        &locker,
        &young,
        &group_of_intents(vec![put_intent(b"k"), put_intent(b"n")]),
    )
    .await;
    let done = mk_tid(2, "done");
    ctx.monitor.begin_tx(&done);
    lock_ok(
        &locker,
        &done,
        &group_of_intents(vec![put_intent(b"j"), read_intent(b"m")]),
    )
    .await;
    let mut record = TxRecord::new(done, TxCommitStatus::Committed);
    record.writes = vec![TxWrite {
        key: logical_key(b"j"),
        value: Arc::from(&b"v"[..]),
        deleted: false,
    }];
    record.locks = vec![
        TxLock::Key {
            key: logical_key(b"j"),
            typ: LockType::Write,
        },
        TxLock::Key {
            key: logical_key(b"m"),
            typ: LockType::Read,
        },
    ];
    ctx.monitor.commit_tx(record).await.unwrap();
    let aborted = mk_tid(4, "aborted");
    ctx.monitor.begin_tx(&aborted);
    lock_ok(
        &locker,
        &aborted,
        &group_of_intents(vec![put_intent(b"p"), put_intent(b"q")]),
    )
    .await;
    assert_eq!(
        ctx.monitor.abort_owned_tx(&aborted).await.unwrap(),
        crate::monitor::OwnerAbortOutcome::Acknowledged
    );

    // `old` wounds `young` on `k`, help-forwards `done` on `j`, and drops
    // `aborted` on `p`.
    let old = mk_tid(1, "old");
    ctx.monitor.begin_tx(&old);
    lock_ok(
        &locker,
        &old,
        &group_of_intents(vec![put_intent(b"j"), put_intent(b"k"), put_intent(b"p")]),
    )
    .await;

    for key in [b"j", b"k", b"p"] {
        let entry = entry_of(&ctx, key).await.unwrap();
        assert_eq!(entry.lock_holders(), std::slice::from_ref(&old));
    }
    for key in [b"n", b"q"] {
        assert!(
            entry_of(&ctx, key)
                .await
                .is_none_or(|entry| entry.lock_holders().is_empty()),
            "a dead holder keeps no lock in the leaf"
        );
    }
    assert_eq!(
        entry_of(&ctx, b"m").await.unwrap().lock_holders(),
        std::slice::from_ref(&done),
        "a committed holder keeps its other locks"
    );
}

// Hold-and-wait (ADR-024): a younger transaction cannot wound an older
// holder, so it *waits* for it (keeping any other locks) and proceeds once
// the holder finalizes — it never aborts on the conflict.
#[tokio::test(start_paused = true)]
async fn younger_waits_for_older_holder() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    seed_committed(&ctx, key, b"v0").await;

    let old = mk_tid(1, "old");
    ctx.monitor.begin_tx(&old);
    lock_ok(&locker, &old, &group_of(key, put_intent(key))).await;

    // Drive the younger lock concurrently; it must block while `old` holds.
    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&young);
    let locker2 = locker.clone();
    let young2 = young;
    let groups = group_of(key, put_intent(key));
    let waiting = tokio::spawn(async move {
        locker2
            .keys()
            .lock_leaves_at(&young2, &groups, false, Requirement::ANY)
            .await
    });

    // Under paused time the sleep only auto-advances once every task is
    // idle, so it lands with `young` parked waiting on `old`.
    rt::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiting.is_finished(),
        "younger must wait for the older holder, not conflict"
    );

    // Finalizing `old` releases `young`, which reloads and takes the lock.
    ctx.monitor.abort_owned_tx(&old).await.unwrap();
    let outcome = waiting.await.unwrap().unwrap();
    assert!(
        matches!(outcome, LeafSetOutcome::Locked(_)),
        "younger proceeds once the holder finalizes"
    );

    let e = entry_of(&ctx, key).await.unwrap();
    assert_eq!(e.lock_holders(), std::slice::from_ref(&young));
}

// ADR-024: after waiting, a younger transaction help-forwards a holder that
// *commits* (rather than aborts) — taking the lock over the holder's now
// committed value.
#[tokio::test(start_paused = true)]
async fn younger_proceeds_after_older_holder_commits() {
    use glassdb_storage::transaction::{TxRecord, TxWrite};
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    seed_committed(&ctx, key, b"v0").await;

    let old = mk_tid(1, "old");
    ctx.monitor.begin_tx(&old);
    let old_groups = group_of(key, put_intent(key));
    let old_proofs = lock_ok(&locker, &old, &old_groups).await;
    let old_locked = LockedTx::from_proofs(old_groups, old_proofs).unwrap();

    // Younger contender blocks waiting for `old`.
    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&young);
    let locker2 = locker.clone();
    let young2 = young;
    let groups = group_of(key, put_intent(key));
    let waiting = tokio::spawn(async move {
        locker2
            .keys()
            .lock_leaves_at(&young2, &groups, false, Requirement::ANY)
            .await
    });

    rt::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiting.is_finished(),
        "younger must wait for the older holder"
    );

    // `old` commits its write, then publishes the current state and releases.
    let mut record = TxRecord::new(old, TxCommitStatus::Committed);
    record.writes = vec![TxWrite {
        key: logical_key(key),
        value: Arc::from(&b"v1"[..]),
        deleted: false,
    }];
    ctx.monitor.commit_tx(record).await.unwrap();
    locker.keys().write_back(&old, &old_locked).await;

    let outcome = waiting.await.unwrap().unwrap();
    assert!(
        matches!(outcome, LeafSetOutcome::Locked(_)),
        "younger proceeds once the holder commits"
    );

    let e = entry_of(&ctx, key).await.unwrap();
    assert_eq!(e.lock_holders(), std::slice::from_ref(&young));
    // The committed writer was help-forwarded as the effective value.
    assert_eq!(e.current.writer(), Some(&old));
}

// Installs an inline committed value for each key in the root leaf.
async fn seed_inline(ctx: &TlCtx, keys: &[&[u8]]) {
    let writer = mk_tid(0, "seed");
    install_entries(
        ctx,
        keys.iter().map(|key| {
            LeafEntry::new(*key).with_current(CurrentState::Inline {
                writer,
                value: Arc::from(&b"v0"[..]),
            })
        }),
    )
    .await;
}

// Dropping a waiting lock future mid-wait (the deadlock-timeout analog) must
// not wedge the locker: the holder can still release and a fresh transaction
// acquires the key without hanging.
#[tokio::test(start_paused = true)]
async fn dropped_waiter_leaves_locker_usable() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    seed_committed(&ctx, key, b"v0").await;

    let old = mk_tid(1, "old");
    ctx.monitor.begin_tx(&old);
    lock_ok(&locker, &old, &group_of(key, put_intent(key))).await;

    let young = mk_tid(2, "young");
    ctx.monitor.begin_tx(&young);
    let l = locker.clone();
    let y = young;
    let g = group_of(key, put_intent(key));
    let waiting = tokio::spawn(async move {
        l.keys()
            .lock_leaves_at(&y, &g, false, Requirement::ANY)
            .await
    });
    rt::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "younger blocks on the older holder");
    waiting.abort();
    let _ = waiting.await;

    locker
        .keys()
        .release_leaf(&old, &root_path(), Requirement::ANY)
        .await
        .unwrap();
    let other = mk_tid(3, "other");
    ctx.monitor.begin_tx(&other);
    lock_ok(&locker, &other, &group_of(key, put_intent(key))).await;
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().lock_holders(),
        std::slice::from_ref(&other)
    );
}
