use super::*;

type PeerChange = fn(&Node) -> Node;

// Before each of the next `wins` leaf CASes, a peer replaces the leaf with
// `change` applied to its current node, so that CAS is rejected.
fn peer_wins_leaf_cas(
    inner: Arc<dyn Backend>,
    change: PeerChange,
) -> (Arc<HookBackend>, Arc<std::sync::atomic::AtomicUsize>) {
    let wins = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peer = cold_store(inner.clone());
    let backend = HookBackend::new(inner);
    backend.set_before({
        let wins = wins.clone();
        move |op| {
            let fire = matches!(op, BackendOp::WriteIf { path, .. } if path.contains("/_n/"))
                && wins
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |wins| {
                        wins.checked_sub(1)
                    })
                    .is_ok();
            let peer = peer.clone();
            let future: HookFuture = Box::pin(async move {
                if fire {
                    let observed = peer
                        .reads()
                        .load_node_state(&collection(), &leaf_id(), Requirement::ANY)
                        .await
                        .unwrap();
                    let node = change(observed.value().unwrap());
                    assert!(
                        peer.store_node(&collection(), &leaf_id(), &node, Some(&observed))
                            .await
                            .unwrap()
                    );
                }
                Ok(())
            });
            future
        }
    });
    (backend, wins)
}

// Returns `node` with a peer's committed write of `key`.
// Each call commits a new writer, so every peer write changes the leaf. A
// repeated writer would restore the same bytes, and on a backend whose
// revisions depend on content, also the same revision.
fn with_peer_writer(node: &Node, key: &[u8]) -> Node {
    static PEER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let writer = TxId::with_priority(9, &PEER.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    let mut entries: BTreeMap<_, _> = node
        .as_leaf()
        .unwrap()
        .entries()
        .map(|entry| (entry.key.clone(), entry.clone()))
        .collect();
    entries.insert(
        key.to_vec(),
        entry(key, LockType::None, None, Some(&writer)),
    );
    let mut node = node.clone();
    node.set_leaf(LeafBody::from_entries(entries.into_values()))
        .unwrap();
    node
}

const LEAF_LOAD: Duration = Duration::from_millis(10);
const LEAF_CAS: Duration = Duration::from_millis(30);

// Delays each leaf load and leaf CAS, so that a submission can arrive
// during either step of a round.
fn slow_leaf_backend() -> Arc<dyn Backend> {
    let backend = HookBackend::new(Arc::new(MemoryBackend::new()));
    backend.set_before(|op| {
        let delay = match op {
            BackendOp::Read { path } | BackendOp::ReadIfModified { path, .. }
                if path.contains("/_n/") =>
            {
                LEAF_LOAD
            }
            BackendOp::WriteIf { path, .. } if path.contains("/_n/") => LEAF_CAS,
            _ => Duration::ZERO,
        };
        Box::pin(async move {
            rt::sleep(delay).await;
            Ok(())
        })
    });
    backend
}

fn spawn_lock(
    coord: &LeafCoordinator,
    key: &[u8],
    priority: u64,
) -> tokio::task::JoinHandle<Result<bool, TransError>> {
    let coord = coord.clone();
    let operation = StageLock {
        key: key.to_vec(),
        tx: TxId::with_priority(priority, key),
        admission: StageAdmission::ExistingKeys,
    };
    tokio::spawn(async move { coord.coordinate(operation).await })
}

#[derive(Default)]
struct LostCasRecorder {
    lost_rounds: Mutex<Vec<BTreeSet<Vec<u8>>>>,
}

impl LostCasRecorder {
    fn lost_rounds(&self) -> Vec<BTreeSet<Vec<u8>>> {
        self.lost_rounds.lock().unwrap().clone()
    }
}

impl StructuralHinter for LostCasRecorder {
    fn observe_leaf(&self, _path: &ObjectPath, _leaf: &LeafBody) {}

    fn capacity_rejected(&self, _path: &ObjectPath) {}

    fn lost_leaf_cas(&self, path: &ObjectPath, round_keys: &BTreeSet<Vec<u8>>) {
        assert_eq!(path, &leaf_path());
        self.lost_rounds.lock().unwrap().push(round_keys.clone());
    }
}

// A coordinator over a leaf with `entries`, whose next `wins` leaf CASes
// lose to `change` of a peer.
async fn coord_losing_cas(
    entries: Vec<LeafEntry>,
    change: PeerChange,
    wins: usize,
) -> (LeafCoordinator, Arc<LostCasRecorder>, Arc<Background>) {
    let hints = Arc::new(LostCasRecorder::default());
    let inner = slow_leaf_backend();
    store_leaf_entries(&cold_store(inner.clone()), &leaf(), entries).await;
    let (backend, peer_wins) = peer_wins_leaf_cas(inner, change);
    let (coord, _nodes, _timeline, bg) =
        coord_over_config(backend, fast_retry(), hints.clone()).await;
    peer_wins.store(wins, Ordering::SeqCst);
    (coord, hints, bg)
}

// ADR-085: a leaf CAS lost to other keys reaches the hinter with the keys
// of the round. A loss to the same keys does not, because a split cannot
// remove it.
#[tokio::test(start_paused = true)]
async fn lost_leaf_cas_on_other_keys_is_reported() {
    let cases: [(&str, PeerChange, bool); 2] = [
        ("other key", |node| with_peer_writer(node, b"b"), true),
        ("same key", |node| with_peer_writer(node, b"a"), false),
    ];
    for (name, change, reported) in cases {
        let seed = TxId::with_priority(1, b"seed");
        let entries = vec![
            entry(b"a", LockType::None, None, Some(&seed)),
            entry(b"b", LockType::None, None, Some(&seed)),
        ];
        let (coord, hints, _bg) = coord_losing_cas(entries, change, 1).await;

        assert!(
            spawn_lock(&coord, b"a", 2).await.unwrap().unwrap(),
            "{name}"
        );
        coord.close().await;

        let expected = if reported {
            vec![BTreeSet::from([b"a".to_vec()])]
        } else {
            Vec::new()
        };
        assert_eq!(hints.lost_rounds(), expected, "{name}");
    }
}

// ADR-110: only the round that starves knows that it starves, so a round
// whose `REJECTIONS_TO_REQUEST` leaf CASes in a row another writer
// rejects must write the yield request of its instance. Fewer rejections
// happen without starvation. A change of the node alone, such as a split,
// shows no other writer. An instance whose earlier leaf CASes landed
// races fairly and does not starve. None of these must write a request.
#[tokio::test(start_paused = true)]
async fn a_round_whose_leaf_cas_keeps_failing_asks_the_other_instances_to_yield() {
    // (name, the change of the peer, rejections, the keys of earlier
    // rounds that land, whether the instance requests)
    type Case = (
        &'static str,
        PeerChange,
        u32,
        &'static [&'static [u8]],
        bool,
    );
    let cases: [Case; 4] = [
        (
            "fewer rejections",
            |node| with_peer_writer(node, b"b"),
            REJECTIONS_TO_REQUEST - 1,
            &[],
            false,
        ),
        (
            "rejections by a writer",
            |node| with_peer_writer(node, b"b"),
            REJECTIONS_TO_REQUEST,
            &[],
            true,
        ),
        (
            "node changes",
            |node| node.clone(),
            REJECTIONS_TO_REQUEST,
            &[],
            false,
        ),
        (
            "earlier rounds landed",
            |node| with_peer_writer(node, b"b"),
            REJECTIONS_TO_REQUEST,
            // Far more than one in `LANDED_SHARE` of the outcomes.
            &[b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j"],
            false,
        ),
    ];
    for (name, change, rejections, landed, requested) in cases {
        let inner = slow_leaf_backend();
        let seed = TxId::with_priority(1, b"seed");
        store_leaf_entries(
            &cold_store(inner.clone()),
            &leaf(),
            vec![
                entry(b"a", LockType::None, None, Some(&seed)),
                entry(b"b", LockType::None, None, Some(&seed)),
                entry(b"c", LockType::None, None, Some(&seed)),
                entry(b"d", LockType::None, None, Some(&seed)),
                entry(b"e", LockType::None, None, Some(&seed)),
                entry(b"f", LockType::None, None, Some(&seed)),
                entry(b"g", LockType::None, None, Some(&seed)),
                entry(b"h", LockType::None, None, Some(&seed)),
                entry(b"i", LockType::None, None, Some(&seed)),
                entry(b"j", LockType::None, None, Some(&seed)),
            ],
        )
        .await;
        let (backend, peer_wins) = peer_wins_leaf_cas(inner.clone(), change);
        let (coord, _nodes, _timeline, _bg) =
            coord_over_config(backend, fast_retry(), Arc::new(NoStructuralHints)).await;
        for key in landed {
            assert!(spawn_lock(&coord, key, 3).await.unwrap().unwrap(), "{name}");
        }
        coord.stats_and_reset();
        peer_wins.store(rejections as usize, Ordering::SeqCst);

        assert!(spawn_lock(&coord, b"a", 2).await.unwrap().unwrap());
        let retries = coord.stats_and_reset().cas_retries;
        coord.close().await;
        assert_eq!(retries, u64::from(rejections), "{name}");

        let objects = CachedStore::new(inner, 1 << 20, Timeline::new(), None);
        let requests = YieldRequestStore::new(objects)
            .read(&collection())
            .await
            .unwrap();
        assert_eq!(!requests.is_absent(), requested, "{name}");
    }
}

// Regression: the delay before each leaf CAS of a round grew after each
// loss, up to 5 s. When the leaf of a database instance was busy with the
// rounds of another instance, the instance committed nothing for tens of
// seconds. With that schedule, 10 losses took more than 9 s.
#[tokio::test(start_paused = true)]
async fn a_round_that_keeps_losing_sends_its_cas_again_soon() {
    const LOSSES: u32 = 10;
    let inner = slow_leaf_backend();
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(inner.clone()),
        &leaf(),
        vec![
            entry(b"a", LockType::None, None, Some(&seed)),
            entry(b"b", LockType::None, None, Some(&seed)),
        ],
    )
    .await;
    let (backend, peer_wins) = peer_wins_leaf_cas(inner, |node| with_peer_writer(node, b"b"));
    let (coord, _nodes, _timeline, _bg) = coord_over_with(
        backend,
        NodeSizePolicy::default(),
        Arc::new(LostCasRecorder::default()),
    )
    .await;
    peer_wins.store(LOSSES as usize, Ordering::SeqCst);

    let started = rt::Instant::now();
    assert!(spawn_lock(&coord, b"a", 2).await.unwrap().unwrap());
    let took = started.elapsed();
    coord.close().await;

    // Each attempt loads the leaf and sends a CAS, and the peer does the
    // same before it wins. Each loss then waits at most the longest delay
    // of the default contention schedule.
    let attempt = 2 * (LEAF_LOAD + LEAF_CAS);
    let longest_wait = CoordinatorConfig::default().retry.contention.max_interval;
    let bound = (LOSSES + 1) * attempt + LOSSES * longest_wait;
    assert!(took <= bound, "{took:?} > {bound:?}");
}

// Regression: the keys of a round included each key that its CAS changed,
// also a vestigial entry that the CAS only dropped. A loss to a peer write
// of that key then was a loss on the same keys, and was not reported.
#[tokio::test(start_paused = true)]
async fn lost_leaf_cas_on_a_key_that_the_round_only_dropped_is_reported() {
    let seed = TxId::with_priority(1, b"seed");
    let (coord, hints, _bg) = coord_losing_cas(
        vec![
            entry(b"a", LockType::None, None, Some(&seed)),
            entry(b"b", LockType::None, None, None),
        ],
        |node| with_peer_writer(node, b"b"),
        1,
    )
    .await;

    assert!(spawn_lock(&coord, b"a", 2).await.unwrap().unwrap());
    coord.close().await;

    assert_eq!(hints.lost_rounds(), vec![BTreeSet::from([b"a".to_vec()])]);
}

// A CAS that comes back in-doubt can be a backend that throttles or fails.
// Its retry keeps the retry schedule of the database instance, and not the
// short delay after a CAS that lost to another change.
#[tokio::test(start_paused = true)]
async fn a_round_retries_an_in_doubt_cas_with_the_retry_schedule() {
    let inner: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let seed = TxId::with_priority(1, b"seed");
    store_leaf_entries(
        &cold_store(inner.clone()),
        &leaf(),
        vec![entry(b"a", LockType::None, None, Some(&seed))],
    )
    .await;
    let (coord, _nodes, _timeline, _bg) = coord_over_with(
        in_doubt_then_ok(inner),
        NodeSizePolicy::default(),
        Arc::new(LostCasRecorder::default()),
    )
    .await;

    let started = rt::Instant::now();
    spawn_lock(&coord, b"a", 2).await.unwrap().unwrap();
    let took = started.elapsed();
    coord.close().await;

    // The jitter lowers a delay by at most one half. The jitter factor is
    // private to `glassdb_concurr`, so the half stays a literal.
    let first_wait = CoordinatorConfig::default().retry.wait.initial_interval;
    assert!(took >= first_wait / 2, "{took:?}");
}
