use super::*;

async fn batch_gated_locker(parallelism: NonZeroUsize) -> (Locker, TlCtx, Arc<BatchGate>) {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let gate = BatchGate::install(&backend, GateKind::Write);
    // `operation_widths` counts the gated backend operations that run at
    // once, and it takes a pause with none of them as the end of a wave.
    // The rounds of one wave can end their batching windows on different
    // ticks, so a window would split a wave.
    let (locker, ctx) = new_test_locker_with_window(
        backend,
        NodeSizePolicy::default(),
        parallelism,
        Duration::ZERO,
    )
    .await;
    (locker, ctx, gate)
}

async fn seed_directory_locks(
    ctx: &TlCtx,
    id: &TxId,
) -> (Vec<TxLock>, Vec<crate::collections::CollectionChange>) {
    use crate::collections::{CollectionChange, CollectionOp};
    let mut locks = Vec::new();
    let mut changes = Vec::new();
    for index in 1..=5 {
        let parent = CollectionAddress::new("test", CollectionId::from_bytes([index; 16]));
        let child = CollectionAddress::new("test", CollectionId::from_bytes([index + 10; 16]));
        let mut record = CollectionRecord::new();
        record.set_directory_writer(*id);
        assert!(
            ctx._foundation
                .records
                .create_record(&parent, &record)
                .await
                .unwrap()
        );
        locks.push(TxLock::Directory {
            collection: parent.clone(),
            typ: LockType::Write,
        });
        changes.push(CollectionChange {
            parent,
            name: CollectionName::new("child").unwrap(),
            collection: child,
            expected: None,
            op: CollectionOp::Create,
        });
    }
    // Repeated metadata must not create competing operations on one record.
    locks.extend(locks.clone());
    (locks, changes)
}

#[tokio::test]
async fn directory_release_and_write_back_obey_the_bound() {
    use glassdb_storage::transaction::TxRecord;
    for write_back in [false, true] {
        let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
        let id = mk_tid(1, "directory");
        let (locks, changes) = seed_directory_locks(&ctx, &id).await;
        let mut record = TxRecord::new(
            id,
            if write_back {
                TxCommitStatus::Committed
            } else {
                TxCommitStatus::Aborted
            },
        );
        record.locks = locks.clone();
        ctx._foundation.tx_records.set(&record).await.unwrap();
        gate.arm();
        let (changed, widths) = operation_widths(
            async {
                if write_back {
                    locker
                        .collections()
                        .write_back(&id, &changes, &locks, Requirement::ANY)
                        .await
                        .map(|removed| !removed.is_empty())
                } else {
                    locker
                        .collections()
                        .release(&id, &locks, Requirement::ANY)
                        .await
                }
            },
            &gate,
        )
        .await;
        assert!(changed.unwrap());
        assert_eq!(widths, vec![2, 2, 1]);
        for change in &changes {
            let (record, _) = ctx
                ._foundation
                .records
                .load_record(
                    &change.parent,
                    Requirement::after(ctx.timeline.currentness_barrier()),
                )
                .await
                .unwrap();
            assert!(!record.directory_lock().contains(&id));
            assert_eq!(
                record.child(&change.name),
                write_back.then_some(change.collection.id())
            );
        }
    }
}

#[tokio::test]
async fn directory_write_back_completion_reads_obey_the_bound() {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let gate = BatchGate::install(&backend, GateKind::Read);
    let (locker, ctx) = new_test_locker_with_parallelism(
        backend,
        NodeSizePolicy::default(),
        NonZeroUsize::new(2).unwrap(),
    )
    .await;
    let id = mk_tid(1, "directory");
    let (locks, changes) = seed_directory_locks(&ctx, &id).await;
    locker
        .collections()
        .write_back(&id, &changes, &locks, Requirement::ANY)
        .await
        .unwrap();
    gate.arm();
    let (removed, widths) = operation_widths(
        locker.collections().write_back(
            &id,
            &changes,
            &locks,
            Requirement::after(ctx.timeline.currentness_barrier()),
        ),
        &gate,
    )
    .await;
    assert!(removed.unwrap().is_empty());
    assert_eq!(widths, vec![2, 2, 1]);
}

#[tokio::test]
async fn directory_write_back_read_failure_is_not_completion() {
    use glassdb_backend::BackendError;
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    let (locker, ctx) = new_test_locker_with_parallelism(
        backend.clone(),
        NodeSizePolicy::default(),
        NonZeroUsize::new(2).unwrap(),
    )
    .await;
    let id = mk_tid(1, "directory");
    let (locks, changes) = seed_directory_locks(&ctx, &id).await;
    locker
        .collections()
        .write_back(&id, &changes, &locks, Requirement::ANY)
        .await
        .unwrap();
    backend.set_before(|operation| {
        let fail = matches!(
            operation,
            BackendOp::Read { .. } | BackendOp::ReadIfModified { .. }
        );
        Box::pin(async move {
            if fail {
                Err(BackendError::Unavailable("record unavailable".into()))
            } else {
                Ok(())
            }
        })
    });
    let result = locker
        .collections()
        .write_back(
            &id,
            &changes,
            &locks,
            Requirement::after(ctx.timeline.currentness_barrier()),
        )
        .await;
    assert!(matches!(
        result,
        Err(TransError::Storage(StorageError::Unavailable(_)))
    ));
}

#[tokio::test]
async fn parallel_lock_acquisition_obeys_the_leaf_bound() {
    let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
    let groups = groups_on_distinct_leaves(&ctx, 5).await;
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);

    gate.arm();
    let (outcome, widths) = operation_widths(
        locker
            .keys()
            .lock_leaves_at(&tx, &groups, false, Requirement::ANY),
        &gate,
    )
    .await;

    assert!(matches!(outcome.unwrap(), LeafSetOutcome::Locked(_)));
    assert_eq!(widths, vec![2, 2, 1]);
}

#[tokio::test]
async fn recorded_lock_release_obeys_the_leaf_bound() {
    let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
    let groups = groups_on_distinct_leaves(&ctx, 5).await;
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);
    let proofs = lock_ok(&locker, &tx, &groups).await;
    let paths: Vec<_> = groups.keys().cloned().collect();
    let locked = LockedTx::from_proofs(groups, proofs).unwrap();
    ctx.monitor.preempt_tx(&tx).await.unwrap();
    let locks = locked.locked_paths();

    gate.arm();
    let (changed, widths) = operation_widths(
        locker.release(
            &tx,
            &locks,
            Requirement::after(ctx.timeline.currentness_barrier()),
        ),
        &gate,
    )
    .await;

    assert!(changed.unwrap());
    assert_eq!(widths, vec![2, 2, 1]);
    for path in &paths {
        let leaf = ctx
            .nodes
            .load_leaf(path, Requirement::after(ctx.timeline.currentness_barrier()))
            .await
            .unwrap();
        assert!(leaf.entries().lookup(b"key").is_none());
    }
}

#[tokio::test]
async fn committed_write_back_obeys_the_leaf_bound() {
    use glassdb_storage::transaction::{TxRecord, TxWrite};

    let (locker, ctx, gate) = batch_gated_locker(NonZeroUsize::new(2).unwrap()).await;
    let groups = groups_on_distinct_leaves(&ctx, 5).await;
    let tx = mk_tid(1, "tx");
    ctx.monitor.begin_tx(&tx);
    let writes = groups
        .values()
        .flat_map(|group| &group.intents)
        .map(|intent| TxWrite {
            key: intent.key.clone(),
            value: Arc::from(b"value".as_slice()),
            deleted: false,
        })
        .collect();
    let proofs = lock_ok(&locker, &tx, &groups).await;
    let locked = LockedTx::from_proofs(groups, proofs).unwrap();
    let mut record = TxRecord::new(tx, TxCommitStatus::Committed);
    record.writes = writes;
    ctx.monitor.commit_tx(record).await.unwrap();

    gate.arm();
    let (superseded, widths) =
        operation_widths(locker.keys().write_back(&tx, &locked), &gate).await;

    assert!(superseded.is_empty());
    assert_eq!(widths, vec![2, 2, 1]);
}
