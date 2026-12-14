use super::*;

#[derive(Default)]
struct HintCounter {
    calls: std::sync::atomic::AtomicUsize,
}

impl StructuralHinter for HintCounter {
    fn capacity_rejected(&self, _path: &ObjectPath) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn observe_leaf(&self, _path: &ObjectPath, _leaf: &LeafBody) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

// A policy whose create limit is below its content limit.
fn create_limit_policy() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .node_soft_max_bytes(256)
        .node_max_bytes(4096)
        .split_headroom_bytes(512)
        .build()
        .unwrap()
        .with_largest_stage(2048)
}

// `count` committed entries with the keys `k000`, `k001`, and so on.
fn committed_entries(count: usize) -> Vec<LeafEntry> {
    let writer = TxId::with_priority(1, b"writer");
    (0..count)
        .map(|i| {
            entry(
                format!("k{i:03}").as_bytes(),
                LockType::None,
                None,
                Some(&writer),
            )
        })
        .collect()
}

/// Stages one lock on `key` in a leaf that holds `entries`, with a policy
/// whose create limit is below its content limit. Returns whether the leaf
/// admitted the stage.
async fn stage_in_leaf_with(
    entries: Vec<LeafEntry>,
    key: &[u8],
    admission: StageAdmission,
) -> bool {
    let policy = create_limit_policy();
    assert!(policy.create_limit() < policy.content_limit());
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, nodes, _timeline, _bg) =
        coord_over_with(backend, policy, Arc::new(NoStructuralHints)).await;
    let content = Node::leaf(LeafBody::from_entries(entries.clone())).content_encoded_len();
    store_leaf_entries(&nodes, &leaf(), entries).await;
    // The stage of one small key fits under the content limit in every case,
    // so only the content before the stage decides.
    assert!(content + 256 < policy.content_limit());

    let admitted = coord
        .coordinate(StageLock {
            key: key.to_vec(),
            tx: TxId::with_priority(2, b"t"),
            admission,
        })
        .await
        .unwrap();
    coord.close().await;
    admitted
}

// ADR-093: a leaf over the create limit admits no stage that adds entries,
// even when the stage fits under the content limit. Other stages still
// land.
#[tokio::test]
async fn a_leaf_over_the_create_limit_admits_no_new_entries() {
    // The counts come from the encoded content, so that they stay on each
    // side of the create limit when the encoding changes. The admitted
    // leaf keeps one entry of margin, because the stored leaf can encode
    // a little differently from the leaf that the test measures.
    let create_limit = create_limit_policy().create_limit();
    let entry_len = Node::leaf_entry_content_encoded_len(&committed_entries(1)[0]);
    let content =
        |count| Node::leaf(LeafBody::from_entries(committed_entries(count))).content_encoded_len();
    let over = (1..).find(|&count| content(count) > create_limit).unwrap();
    let under = (0..over)
        .rev()
        .find(|&count| content(count) + entry_len <= create_limit)
        .unwrap();
    assert!(
        stage_in_leaf_with(
            committed_entries(under),
            b"new",
            StageAdmission::AddsEntries
        )
        .await
    );
    assert!(
        !stage_in_leaf_with(committed_entries(over), b"new", StageAdmission::AddsEntries).await
    );
    assert!(
        stage_in_leaf_with(
            committed_entries(over),
            b"k000",
            StageAdmission::ExistingKeys
        )
        .await
    );
}

// A split cannot divide a leaf with one entry. So that leaf admits new
// entries over the create limit, while they fit under the content limit.
#[tokio::test]
async fn a_leaf_with_one_entry_over_the_create_limit_admits_new_entries() {
    let create_limit = create_limit_policy().create_limit();
    let writer = TxId::with_priority(1, b"writer");
    let large = (1..)
        .map(|len| entry(&vec![b'k'; len], LockType::None, None, Some(&writer)))
        .find(|entry| Node::leaf_entry_content_encoded_len(entry) > create_limit)
        .unwrap();
    assert!(stage_in_leaf_with(vec![large], b"new", StageAdmission::AddsEntries).await);
}

// Capacity is a member-local result: a create that crosses the content
// limit is rejected and re-hinted, while an overwrite already staged in the
// same merged round still lands. Existing-key mutations may use the split
// headroom, but the hard cap still holds.
#[tokio::test(start_paused = true)]
async fn leaf_full_create_does_not_poison_merged_overwrite() {
    let mem: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (backend, gate) = Gate::wrap(mem);
    let recorder = Arc::new(RecordingBackend::new(backend));
    let log = recorder.log();
    let backend: Arc<dyn Backend> = recorder;

    let writer = TxId::with_priority(0, b"writer");
    let old = TxId::with_priority(1, b"old");
    let young = TxId::with_priority(2, b"young");
    let seed = entry(b"a", LockType::None, None, Some(&writer));
    let mut overwritten = seed.clone();
    overwritten.replace_write_lock(old);
    let created = entry(b"z", LockType::Create, Some(&young), None);

    let base_len = Node::leaf(LeafBody::from_entries([seed.clone()])).content_encoded_len();
    let overwrite_len =
        Node::leaf(LeafBody::from_entries([overwritten.clone()])).content_encoded_len();
    let full_node = Node::leaf(LeafBody::from_entries([overwritten, created]));
    let content_limit = overwrite_len - 1;
    assert!(base_len <= content_limit);
    assert!(overwrite_len > content_limit);
    assert!(full_node.content_encoded_len() > content_limit);

    let node_max_bytes = full_node.encoded_len() + 64;
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(node_max_bytes)
        .split_headroom_bytes(node_max_bytes - content_limit)
        .build()
        .unwrap();
    let hints = Arc::new(HintCounter::default());
    let (coord, nodes, _timeline, _bg) =
        coord_over_with(backend.clone(), policy, hints.clone()).await;
    store_leaf_entries(&nodes, &leaf(), vec![seed]).await;
    log.lock().unwrap().clear();

    gate.arm();
    let (c1, t1) = (coord.clone(), old);
    let overwrite = tokio::spawn(async move {
        c1.submit_leaf(
            &leaf(),
            &t1,
            Arc::new(StageLock {
                key: b"a".to_vec(),
                tx: t1,
                admission: StageAdmission::ExistingKeys,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;

    let (c2, t2) = (coord.clone(), young);
    let create = tokio::spawn(async move {
        c2.submit_leaf(
            &leaf(),
            &t2,
            Arc::new(StageLock {
                key: b"z".to_vec(),
                tx: t2,
                admission: StageAdmission::AddsEntries,
            }),
            Requirement::ANY,
        )
        .await
    });
    rt::sleep(Duration::from_secs(1)).await;
    gate.release();

    assert!(matches!(
        overwrite.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::Locked { .. },
            evidence: Some(CoordinationEvidence::Installed(_)),
            ..
        })
    ));
    assert!(matches!(
        create.await.unwrap().unwrap(),
        Some(CoordinatedOutcome {
            outcome: MemberOutcome::LeafFull,
            evidence: Some(CoordinationEvidence::Observed(_)),
            ..
        })
    ));
    assert_eq!(leaf_stores(&log), 1, "the admitted member still lands");
    assert_eq!(
        hints.calls.load(Ordering::SeqCst),
        2,
        "one hint follows the admitted store and one re-hints the rejected create"
    );
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert_eq!(
        leaf.lookup(b"a").unwrap().lock_holders(),
        std::slice::from_ref(&old)
    );
    assert!(
        leaf.lookup(b"z").is_none(),
        "the full create was not staged"
    );
}

// A policy whose hard cap admits an external value for `key` but not the
// same entry carrying `value` inline.
fn policy_rejecting_inline(key: &[u8], tx: &TxId, value: &[u8]) -> NodeSizePolicy {
    let external = LeafEntry::new(key).with_current(CurrentState::External { writer: *tx });
    let inline = LeafEntry::new(key).with_current(CurrentState::Inline {
        writer: *tx,
        value: Arc::from(value),
    });
    let external_len = Node::leaf(LeafBody::from_entries([external])).encoded_len();
    let inline_len = Node::leaf(LeafBody::from_entries([inline])).encoded_len();
    assert!(
        inline_len > external_len,
        "the inline payload must add bytes"
    );
    NodeSizePolicy::builder()
        .node_max_bytes(external_len)
        .split_headroom_bytes(0)
        .build()
        .unwrap()
}

// A direct commit's leaf entry is the value's only copy, so an over-cap
// stage must be rejected rather than silently losing the value.
#[tokio::test]
async fn an_oversized_direct_inline_payload_is_rejected() {
    let tx = TxId::with_priority(1, b"t");
    let value = b"a-value-that-does-not-fit";
    let policy = policy_rejecting_inline(b"k", &tx, value);
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (coord, _nodes, _timeline, _bg) =
        coord_over_with(backend.clone(), policy, Arc::new(NoStructuralHints)).await;

    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageInline::direct(b"k", &tx, value)),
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
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(leaf.lookup(b"k").is_none(), "nothing was written");
}

// An inline entry may fit the physical object while still consuming more
// than its half of the content budget. Publishing it would let a later
// accepted key strand this leaf as an unsplittable singleton, so the direct
// commit must fall back without issuing a futile split hint.
#[tokio::test]
async fn a_direct_inline_entry_must_preserve_the_split_budget() {
    let tx = TxId::with_priority(1, b"t");
    let value = b"inline";
    let inline = LeafEntry::new(b"k").with_current(CurrentState::Inline {
        writer: tx,
        value: Arc::from(value.as_slice()),
    });
    let entry_len = Node::leaf(LeafBody::from_entries([inline.clone()])).content_encoded_len();
    let policy = NodeSizePolicy::builder()
        .node_max_bytes(entry_len * 2 + 64)
        .split_headroom_bytes(65)
        .build()
        .unwrap();
    assert!(Node::leaf(LeafBody::from_entries([inline])).encoded_len() <= policy.node_max_bytes());
    assert!(
        !policy.entry_fits_split_budget(&LeafEntry::new(b"k").with_current(CurrentState::Inline {
            writer: tx,
            value: Arc::from(value.as_slice()),
        },))
    );

    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let hints = Arc::new(HintCounter::default());
    let (coord, _nodes, _timeline, _bg) =
        coord_over_with(backend.clone(), policy, hints.clone()).await;
    let outcome = coord
        .submit_leaf(
            &leaf(),
            &tx,
            Arc::new(StageInline::direct(b"k", &tx, value)),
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
    assert_eq!(hints.calls.load(Ordering::SeqCst), 0);
    coord.close().await;

    let leaf = cold_entries(&cold_store(backend), &leaf()).await;
    assert!(leaf.lookup(b"k").is_none(), "nothing was written");
}
