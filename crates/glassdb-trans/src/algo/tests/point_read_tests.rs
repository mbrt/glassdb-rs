use super::*;

#[tokio::test]
async fn readonly_validates() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
    let r = do_read(&tctx, &keyp).await;

    let mut h = begin_accesses(&tm, AccessSet::new(vec![r], Vec::new(), Vec::new()));
    tm.commit(&mut h).await.unwrap();
    tm.end(&mut h).await.unwrap();
}

#[tokio::test]
async fn opaque_point_read_evidence_tracks_validation() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");
    commit_writes(&tm, vec![wa(&keyp, b"v1")]).await;

    let outcome = read_outcome(&tctx, &keyp).await;
    let (_, evidence) = outcome.into_parts();
    let accesses = AccessSet::new(
        vec![ReadAccess::new(keyp.clone(), evidence)],
        Vec::new(),
        Vec::new(),
    );

    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "opaque evidence accepts its current value"
    );

    let (peer, _peer_ctx) = new_algo_from_backend(tctx.backend.clone()).await;
    commit_writes(&peer, vec![wa(&keyp, b"v2")]).await;
    let barrier = tctx.timeline.currentness_barrier();
    assert!(
        !tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "opaque evidence rejects a superseded value"
    );
}

#[tokio::test]
async fn unmarked_absence_validates_representation_churn_but_not_membership_aba() {
    let (tm, tctx) = new_algo().await;
    let key = logical_key(b"missing");
    let read = do_read(&tctx, &key).await;
    assert!(read.validates(None, 0));
    assert!(!read.validates(None, 1));
    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());

    let barrier = tctx.timeline.currentness_barrier();
    let loaded = tctx
        .nodes
        .load_leaf(&test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([LeafEntry::new(b"other")
        .with_current(CurrentState::Tombstone {
            writer: TxId::with_priority(1, b"representation"),
        })]));
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
    assert!(
        tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "representing an unrelated absence does not change membership"
    );

    let barrier = tctx.timeline.currentness_barrier();
    let loaded = tctx
        .nodes
        .load_leaf(&test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::new());
    let mut locks = edit.locks().clone();
    locks.advance_membership_generation();
    locks.advance_membership_generation();
    edit.set_locks(locks);
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());
    assert!(
        !tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap(),
        "create-delete-reclaim returning to unmarked absence changes its generation"
    );
}

#[tokio::test]
async fn tombstone_read_is_invalidated_when_its_exact_marker_is_reclaimed() {
    let (tm, tctx) = new_algo().await;
    let key = logical_key(b"deleted");
    let writer = TxId::with_priority(1, b"deleter");
    let loaded = tctx
        .nodes
        .load_leaf(&test_root_path(), Requirement::ANY)
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::from_entries([
        LeafEntry::new(b"deleted").with_current(CurrentState::Tombstone { writer })
    ]));
    assert!(tctx.nodes.commit_leaf(edit).await.unwrap().is_applied());

    let read = do_read(&tctx, &key).await;
    assert!(read.validates(Some(&writer), 0));
    assert!(read.validates(Some(&writer), 1));
    let accesses = AccessSet::new(vec![read], Vec::new(), Vec::new());
    let barrier = tctx.timeline.currentness_barrier();

    let external_timeline = Timeline::new();
    let external = NodeStore::new(
        CachedStore::new(
            tctx.backend.clone(),
            1 << 20,
            external_timeline.clone(),
            None,
        ),
        std::num::NonZeroUsize::MIN,
    );
    let loaded = external
        .load_leaf(
            &test_root_path(),
            Requirement::after(external_timeline.currentness_barrier()),
        )
        .await
        .unwrap();
    let mut edit = loaded.into_edit();
    edit.set_entries(LeafBody::new());
    assert!(external.commit_leaf(edit).await.unwrap().is_applied());

    assert!(
        !tm.validator
            .validate(
                &accesses,
                &CatalogAccesses::default(),
                ValidationContext::Optimistic,
                barrier
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn readonly_replay_locks_its_complete_point_read_set() {
    let (tm, tctx) = new_algo().await;
    let (tm2, _t2) = new_algo_from_backend(tctx.backend.clone()).await;
    let ka = logical_key(b"a");
    let kb = logical_key(b"b");

    commit_writes(&tm2, vec![wa(&ka, b"a1"), wa(&kb, b"b1")]).await;
    let ra = do_read(&tctx, &ka).await;
    let rb = do_read(&tctx, &kb).await;
    commit_writes(&tm2, vec![wa(&ka, b"a2")]).await;

    // Each failed optimistic validation leaves no lock. Only the last one
    // of the bound escalates the replays to locked validation.
    let mut h = begin_accesses(&tm, AccessSet::default());
    for failures in 1..=LOCKED_READS_AFTER {
        tm.reset(
            &mut h,
            AccessSet::new(vec![ra.clone(), rb.clone()], Vec::new(), Vec::new()),
        );
        assert_eq!(tm.commit(&mut h).await.unwrap(), BodyDecision::ReplayBody);
        assert_eq!(h.state.should_lock_reads(), failures == LOCKED_READS_AFTER);
        for key in [b"a".as_slice(), b"b"] {
            assert_eq!(
                entry(&tctx, key).await.unwrap().lock_type(),
                LockType::None,
                "failed optimistic validation must not lock"
            );
        }
    }

    // The replay re-reads, then its locked validation acquires locks for the
    // complete fresh read set before deciding whether it can commit.
    let ra = do_read(&tctx, &ka).await;
    let rb = do_read(&tctx, &kb).await;
    tm.reset(&mut h, AccessSet::new(vec![ra, rb], Vec::new(), Vec::new()));
    tm.commit(&mut h).await.unwrap();
    let record = tctx
        .tx_records
        .get_at(h.id(), Requirement::ANY)
        .await
        .unwrap();
    let record = record.value().unwrap();
    for key in [ka, kb] {
        assert!(record.locks.contains(&TxLock::Key {
            key,
            typ: LockType::Read,
        }));
    }
}

#[tokio::test]
async fn readonly_after_delete_not_found() {
    let (tm, tctx) = new_algo().await;
    let keyp = logical_key(b"k");

    commit_writes(&tm, vec![wa(&keyp, b"v")]).await;
    let deleted_by = *commit_writes(&tm, vec![wdel(&keyp)]).await.id();

    // A read now resolves to not-found.
    let r = do_read(&tctx, &keyp).await;
    assert!(r.validates(Some(&deleted_by), 0));
    let mut h = begin_accesses(&tm, AccessSet::new(vec![r], Vec::new(), Vec::new()));
    tm.commit(&mut h).await.unwrap();
}
