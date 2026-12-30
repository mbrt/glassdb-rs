use super::*;

// The writes of one group, as `LockedTx::writes` builds them for its
// collection.
fn writes_of(intents: &[KeyIntent]) -> CollectionWrites {
    Arc::new(
        intents
            .iter()
            .filter(|intent| intent.desired != Desired::Read)
            .map(|intent| (intent.raw_key.clone(), intent.desired))
            .collect(),
    )
}

#[test]
fn exhausted_write_back_requires_rerouting() {
    let policy = WriteBackOperation {
        id: mk_tid(1, "writer"),
        path: root_path(),
        intents: Arc::new(vec![put_intent(b"key")]),
        writes: Arc::default(),
        side: KnownSide::Unknown,
    };

    assert!(matches!(
        policy.exhausted_outcome(false),
        MemberOutcome::Reroute
    ));
    assert!(matches!(
        policy.exhausted_outcome(true),
        MemberOutcome::Reroute
    ));
}

#[tokio::test]
async fn write_back_publishes_and_releases() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);

    let groups = group_of(key, put_intent(key));
    let proofs = lock_ok(&locker, &tx, &groups).await;
    let locked = LockedTx::from_proofs(groups, proofs).unwrap();
    // First writer of a fresh key overwrites no current state: no GC hint.
    let superseded = locker.keys().write_back(&tx, &locked).await;
    assert!(superseded.is_empty());

    let e = entry_of(&ctx, key).await.unwrap();
    assert_eq!(e.lock_type(), LockType::None);
    assert!(e.lock_holders().is_empty());
    assert_eq!(e.current, CurrentState::External { writer: tx });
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
    assert_eq!(loaded.node().locks().membership_generation(), 2);
}

#[tokio::test]
async fn warm_write_back_needs_only_its_cas_and_replay_needs_no_io() {
    let backend = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
    let log = backend.log();
    let (locker, ctx) = new_test_locker(backend).await;
    let key = b"key";
    let writer = mk_tid(1, "writer");
    let locked = lock_commit(&locker, &ctx, &writer, key).await;

    // Warm the leaf before measuring the cached write-back path.
    let held = ctx
        .nodes
        .load_leaf(&root_path(), Requirement::ANY)
        .await
        .unwrap();
    assert!(held.entries().lookup(key).unwrap().is_locked_by(&writer));
    log.lock().unwrap().clear();

    assert!(locker.keys().write_back(&writer, &locked).await.is_empty());
    let leaf_path = root_path().to_string();
    let operations: Vec<_> = log
        .lock()
        .unwrap()
        .iter()
        .filter(|operation| operation.path == leaf_path)
        .map(|operation| operation.op)
        .collect();
    assert_eq!(
        operations,
        ["write_if"],
        "write-back must reuse the cached hold"
    );

    log.lock().unwrap().clear();
    assert!(locker.keys().write_back(&writer, &locked).await.is_empty());
    assert!(
        log.lock().unwrap().is_empty(),
        "a completed write-back needs no I/O"
    );

    let published = entry_of(&ctx, key).await.unwrap();
    assert_eq!(published.current, CurrentState::External { writer });
    assert!(published.lock_holders().is_empty());
}

#[tokio::test(start_paused = true)]
async fn write_back_defers_at_a_live_structural_gate() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    seed_committed(&ctx, key, b"old").await;

    let writer = mk_tid(2, "writer");
    let locked = lock_commit(&locker, &ctx, &writer, key).await;
    let gate = mk_tid(1, "gate");
    ctx.monitor.begin_tx(&gate);
    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut node = loaded.node().clone();
    node.locks_mut().set_structural_gate(gate);
    replace_root(&ctx, &node).await;

    let superseded = tokio::time::timeout(
        Duration::from_secs(1),
        locker.keys().write_back(&writer, &locked),
    )
    .await
    .expect("post-commit write-back waited on a structural gate");
    assert!(superseded.is_empty());

    let loaded = ctx
        .nodes
        .load_leaf(
            &root_path(),
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    assert_eq!(loaded.node().locks().structural_gate().holders(), &[gate]);
    let entry = loaded.entries().lookup(key).unwrap();
    assert_eq!(entry.lock_holders(), std::slice::from_ref(&writer));
    assert_eq!(entry.current.writer(), Some(&mk_tid(0, "seed")));
}

// Write-back over an existing key returns the `current_writer` it overwrote:
// that transaction identity lost its reference and is the GC candidate hint (ADR-022).
#[tokio::test]
async fn write_back_returns_superseded_writer() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";

    // First committer publishes the current state for `key`; it supersedes nothing.
    let old = mk_tid(1, "old");
    let lt_old = lock_commit(&locker, &ctx, &old, key).await;
    assert!(locker.keys().write_back(&old, &lt_old).await.is_empty());
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().current.writer(),
        Some(&old)
    );

    // A second committer overwrites the same key; its write-back reports the
    // current state it replaced.
    let new = mk_tid(2, "new");
    let lt_new = lock_commit(&locker, &ctx, &new, key).await;
    assert_eq!(locker.keys().write_back(&new, &lt_new).await, vec![old]);
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().current.writer(),
        Some(&new)
    );
}

// A later acquisition help-forwards committed holders as external values.
// Values in the transaction record are not copied into leaf entries
// (ADR-054).
#[tokio::test]
async fn committed_record_values_are_help_forwarded_as_external() {
    use glassdb_storage::transaction::{TxRecord, TxWrite};
    let (locker, ctx) = init_tl_test().await;
    let first = b"key-a".to_vec();
    let second = same_leaf_sibling(&first);

    // A committed writer whose write-back never ran, so the next acquisition
    // must help-forward both of its keys.
    let writer = mk_tid(1, "writer");
    ctx.monitor.begin_tx(&writer);
    lock_ok(
        &locker,
        &writer,
        &group_of_intents(vec![put_intent(&first), put_intent(&second)]),
    )
    .await;
    let mut record = TxRecord::new(writer, TxCommitStatus::Committed);
    record.writes = [(&first, b"aaaaa"), (&second, b"bbbbb")]
        .into_iter()
        .map(|(key, value)| TxWrite {
            key: logical_key(key),
            value: Arc::from(&value[..]),
            deleted: false,
        })
        .collect();
    ctx.monitor.commit_tx(record).await.unwrap();

    let reader = mk_tid(2, "reader");
    ctx.monitor.begin_tx(&reader);
    lock_ok(
        &locker,
        &reader,
        &group_of_intents(vec![read_intent(&first), read_intent(&second)]),
    )
    .await;

    assert_eq!(
        entry_of(&ctx, &first).await.unwrap().current,
        CurrentState::External { writer }
    );
    assert_eq!(
        entry_of(&ctx, &second).await.unwrap().current,
        CurrentState::External { writer }
    );
}

// Existing inline values are grandfathered: a later lock acquisition
// republishes the entry's own state rather than demoting it. An inline value
// may be its key's only copy.
#[tokio::test]
async fn an_acquisition_preserves_an_existing_inline_value() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    let inlined = CurrentState::Inline {
        writer: mk_tid(1, "writer"),
        value: Arc::from(b"kept".as_slice()),
    };
    replace_root(
        &ctx,
        &Node::leaf(LeafBody::from_entries([
            LeafEntry::new(key).with_current(inlined.clone())
        ])),
    )
    .await;

    let reader = mk_tid(2, "reader");
    ctx.monitor.begin_tx(&reader);
    lock_ok(&locker, &reader, &group_of(key, read_intent(key))).await;

    assert_eq!(
        entry_of(&ctx, key).await.unwrap().current,
        inlined,
        "the existing inline value survives lock reconciliation"
    );
}

#[tokio::test]
async fn write_back_does_not_report_inline_or_tombstone_writers() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    let previous = mk_tid(1, "previous");
    let writer = mk_tid(2, "writer");
    for current in [
        CurrentState::Inline {
            writer: previous,
            value: Arc::from(b"value".as_slice()),
        },
        CurrentState::Tombstone { writer: previous },
    ] {
        let mut entry = LeafEntry::new(key).with_current(current);
        entry.replace_write_lock(writer);
        replace_root(&ctx, &Node::leaf(LeafBody::from_entries([entry]))).await;
        let group = group_of(key, put_intent(key)).remove(&root_path()).unwrap();
        let hints = locker
            .keys()
            .write_back_routed(
                &writer,
                &group.path,
                Arc::new(group.intents.clone()),
                writes_of(&group.intents),
                KnownSide::Unknown,
            )
            .await;
        assert!(hints.is_empty());
        assert_eq!(
            entry_of(&ctx, key).await.unwrap().current,
            CurrentState::External { writer }
        );
    }
}

// The write-back of each group must know the writes of every group in its
// collection, and only those.
#[tokio::test]
async fn locked_writes_collect_the_writes_of_every_group_by_collection() {
    let (locker, ctx) = init_tl_test().await;
    let tx = mk_tid(1, "writer");
    ctx.monitor.begin_tx(&tx);
    let mut groups = groups_on_distinct_leaves(&ctx, 2).await;
    let mut collections = Vec::new();
    for (index, group) in groups.values_mut().enumerate() {
        let collection = group.leaf.collection().clone();
        let intent = |raw: &[u8], desired| KeyIntent {
            raw_key: raw.to_vec(),
            key: LogicalKey::new(collection.clone(), raw),
            desired,
        };
        group.intents = if index == 0 {
            vec![intent(b"key", Desired::Put), intent(b"read", Desired::Read)]
        } else {
            vec![intent(b"key", Desired::Delete)]
        };
        collections.push(collection);
    }
    let proofs = lock_ok(&locker, &tx, &groups).await;
    let locked = LockedTx::from_proofs(groups, proofs).unwrap();

    let writes = locked.writes();
    assert_eq!(writes.len(), 2);
    let first: Vec<_> = writes[&collections[0]].iter().collect();
    assert!(matches!(first.as_slice(), [(key, Desired::Put)] if key.as_slice() == b"key"));
    let second: Vec<_> = writes[&collections[1]].iter().collect();
    assert!(matches!(second.as_slice(), [(key, Desired::Delete)] if key.as_slice() == b"key"));
}

// A merge can move a key of one lock group into the leaf of another group
// of the same transaction. If the write-back of the group that wrote the
// key failed, the write-back of the other group finds the hold. It must
// publish the write, not only release the hold: otherwise the leaf loses
// the committed write. A deep PCT sweep of
// `pct_seed_breadth_holds_exact_history_of_increments_while_leaves_merge`
// found it.
#[tokio::test]
async fn write_back_publishes_a_write_of_another_group_in_its_leaf() {
    let (locker, ctx) = init_tl_test().await;
    let tx = mk_tid(1, "writer");
    let old = mk_tid(2, "old");
    let mut read = LeafEntry::new(b"read");
    read.acquire_read_lock(tx);
    let mut written =
        LeafEntry::new(b"written").with_current(CurrentState::External { writer: old });
    written.replace_write_lock(tx);
    replace_root(&ctx, &Node::leaf(LeafBody::from_entries([read, written]))).await;

    let group = group_of(b"read", read_intent(b"read"))
        .remove(&root_path())
        .unwrap();
    let writes = Arc::new(BTreeMap::from([(b"written".to_vec(), Desired::Put)]));
    let superseded = locker
        .keys()
        .write_back_routed(
            &tx,
            &group.path,
            Arc::new(group.intents),
            writes,
            KnownSide::Unknown,
        )
        .await;

    let entry = entry_of(&ctx, b"written").await.unwrap();
    assert_eq!(entry.current, CurrentState::External { writer: tx });
    assert!(entry.lock_holders().is_empty());
    assert_eq!(superseded, vec![old]);
    // The read hold goes too, and the entry without a value goes with it.
    assert!(entry_of(&ctx, b"read").await.is_none());
}

// A replayed write-back for the same writer must likewise preserve an inline
// value: it may be the only durable copy.
#[tokio::test]
async fn replayed_write_back_preserves_its_existing_inline_value() {
    let (locker, ctx) = init_tl_test().await;
    let key = b"key";
    let tx = mk_tid(1, "writer");
    let inlined = CurrentState::Inline {
        writer: tx,
        value: Arc::from(b"kept".as_slice()),
    };
    let mut entry = LeafEntry::new(key).with_current(inlined.clone());
    entry.replace_write_lock(tx);
    replace_root(&ctx, &Node::leaf(LeafBody::from_entries([entry]))).await;

    let group = group_of(key, put_intent(key)).remove(&root_path()).unwrap();
    locker
        .keys()
        .write_back_routed(
            &tx,
            &group.path,
            Arc::new(group.intents.clone()),
            writes_of(&group.intents),
            KnownSide::Unknown,
        )
        .await;

    let entry = entry_of(&ctx, key).await.unwrap();
    assert_eq!(entry.current, inlined);
    assert!(entry.lock_holders().is_empty());
}

// The node's hard cap is no licence to demote either: an acquisition whose
// staged entry no longer fits is refused rather than republishing the value
// it carries forward as an external value. That value may be the key's only copy —
// a direct-commit writer (ADR-051) has no transaction record to restore it from.
#[tokio::test]
async fn a_full_leaf_refuses_a_lock_rather_than_dropping_an_inline_value() {
    let key = b"key";
    let writer = mk_tid(1, "writer");
    let reader = mk_tid(2, "reader");
    let inlined = CurrentState::Inline {
        writer,
        value: Arc::from(b"kept".as_slice()),
    };
    let seeded = LeafEntry::new(key).with_current(inlined.clone());
    // A cap with room for the read lock over an external value, but not over the
    // inline bytes the entry actually carries: demoting the payload is the
    // only way this acquisition could fit.
    let mut demoted = LeafEntry::new(key).with_current(CurrentState::External { writer });
    demoted.acquire_read_lock(reader);
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(Node::leaf(LeafBody::from_entries([demoted])).encoded_len())
        .split_headroom_bytes(0)
        .build()
        .unwrap();
    assert!(
        Node::leaf(LeafBody::from_entries([seeded.clone()])).encoded_len()
            <= policy.node_max_bytes(),
        "the seeded leaf must fit, so only the acquisition can overflow it"
    );
    let (locker, ctx) = new_test_locker_with_policy(Arc::new(MemoryBackend::new()), policy).await;
    replace_root(&ctx, &Node::leaf(LeafBody::from_entries([seeded]))).await;

    ctx.monitor.begin_tx(&reader);
    let outcome = locker
        .keys()
        .lock_leaves_at(
            &reader,
            &group_of(key, read_intent(key)),
            false,
            Requirement::ANY,
        )
        .await
        .unwrap();

    assert!(
        matches!(outcome, LeafSetOutcome::LeafFull { .. }),
        "a leaf with no room for the lock is full"
    );
    assert_eq!(
        entry_of(&ctx, key).await.unwrap().current,
        inlined,
        "the inline value the acquisition carried forward is intact"
    );
}
