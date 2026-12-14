use super::*;
use crate::timeline::TimeSource;

// Model invariant: an `Any` hit is served from cache with no backend op,
// while `after(barrier)` on an older entry checks and advances (never
// regresses) its watermark.
#[tokio::test]
async fn any_hit_is_local_and_barrier_checks_current_and_advances() {
    let (s, log) = store_rec();
    create_value(&s, "p", v(b"a")).await;

    let o1 = s.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(o1.value().unwrap().as_slice(), b"a");
    assert_eq!(count(&log, "read"), 0);
    assert_eq!(count(&log, "read_if_modified"), 0);

    let t = s.currentness_barrier();
    let o2 = s.read("p", Requirement::after(t)).await.unwrap();
    assert_eq!(count(&log, "read_if_modified"), 1, "stale entry is checked");
    assert!(o2.is_current_after(t), "watermark advanced to the bound");
    assert!(o2.current_after() >= o1.current_after(), "never regresses");
    let stats = s.store.clone().cache_stats_and_reset();
    assert_eq!((stats.l1_hits, stats.l1_misses), (1, 1));
    assert!(s.peek("p").unwrap().is_some());
    assert_eq!(s.store.cache_stats_and_reset(), CacheStats::default());
}

// Model invariant: `after(barrier)` accepts an entry whose watermark already
// reaches the barrier with no backend op.
#[tokio::test]
async fn barrier_served_locally_when_evidence_sufficient() {
    let (s, log) = store_rec();
    create_value(&s, "p", v(b"a")).await;
    let barrier = s.currentness_barrier();
    let o = s.read("p", Requirement::after(barrier)).await.unwrap();
    assert!(o.is_current_after(barrier));
    clear(&log);

    let o2 = s.read("p", Requirement::after(barrier)).await.unwrap();
    assert_eq!(count(&log, "read"), 0);
    assert_eq!(count(&log, "read_if_modified"), 0);
    assert!(o2.is_current_after(barrier));
}

// Model invariant: `Any` never returns an entry a rejection invalidated. A
// stale CAS makes the exact starting entry in doubt, so the next `Any`
// re-reads the backend and observes the winner.
#[tokio::test]
async fn any_rereads_after_rejection_invalidates_starting_entry() {
    let mem = Arc::new(MemoryBackend::new());
    let rec = Arc::new(RecordingBackend::new(mem));
    let log = rec.log();
    let backend: Arc<dyn Backend> = rec;
    let s1 = bytes_store(backend.clone());
    let s2 = bytes_store(backend);

    let obs = s1
        .create("p", None, v(b"a"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();
    // A peer overwrites the object; s1's cache is unaware.
    replace_value(&s2, &obs, v(b"b")).await;

    let r = s1.replace(&obs, v(b"c")).await.unwrap();
    assert!(!r.is_applied(), "the stale CAS was rejected");
    clear(&log);

    let got = s1.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(
        got.value().unwrap().as_slice(),
        b"b",
        "Any must not return the obsolete value"
    );
    assert_eq!(
        count(&log, "read"),
        1,
        "the invalidated entry forces a read"
    );
    let stats = s1.store.cache_stats_and_reset();
    assert_eq!((stats.l1_hits, stats.l1_misses), (0, 1));
}

// Regression: two observations of one committed revision are the same state
// even when they hold distinct evidence cells. A cache eviction and reload
// (modeled here by two independent caches over one backend) mints a fresh
// cell for the unchanged revision; `same_state` must still hold, otherwise a
// lock CAS fails to certify a read taken before the reload.
#[tokio::test]
async fn same_state_holds_across_independent_evidence_for_one_revision() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let a = bytes_store(backend.clone());
    let b = bytes_store(backend);

    create_value(&a, "p", v(b"x")).await;
    let obs_a = a.read("p", Requirement::ANY).await.unwrap();
    let obs_b = b.read("p", Requirement::ANY).await.unwrap();

    assert_eq!(
        obs_a.revision(),
        obs_b.revision(),
        "both observed the same committed revision"
    );
    assert!(
        obs_a.same_state(&obs_b),
        "same revision is the same state despite distinct evidence cells"
    );
}

// Model invariant: an observation stays usable after its current entry is
// invalidated. Its established watermark satisfies an older bound locally,
// while a new read cannot rediscover the obsolete value and a stricter bound
// checks through the backend.
#[tokio::test]
async fn observation_outlives_invalidation() {
    let mem = Arc::new(MemoryBackend::new());
    let rec = Arc::new(RecordingBackend::new(mem));
    let log = rec.log();
    let backend: Arc<dyn Backend> = rec;
    let s1 = bytes_store(backend.clone());
    let s2 = bytes_store(backend);

    let barrier = s1.currentness_barrier();
    let obs = s1
        .create("p", None, v(b"a"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();

    replace_value(&s2, &obs, v(b"b")).await;
    s1.replace(&obs, v(b"c")).await.unwrap(); // rejection -> in doubt

    assert_eq!(obs.value().unwrap().as_slice(), b"a", "still inspectable");

    clear(&log);
    assert!(matches!(
        s1.check_current(&obs, Requirement::after(barrier))
            .await
            .unwrap(),
        ObservationCheck::Current
    ));
    assert_eq!(count(&log, "read"), 0, "older bound needs no backend op");
    assert_eq!(count(&log, "read_if_modified"), 0);

    // A stricter bound checks again and observes the winner.
    let t = s1.currentness_barrier();
    match s1.check_current(&obs, Requirement::after(t)).await.unwrap() {
        ObservationCheck::Changed(cur) => assert_eq!(cur.value().unwrap().as_slice(), b"b"),
        ObservationCheck::Current => panic!("a stricter bound must observe the changed state"),
    }
    assert_eq!(s1.store.cache_stats_and_reset(), CacheStats::default());

    // A brand-new read cannot rediscover the obsolete value.
    let got = s1.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(got.value().unwrap().as_slice(), b"b");
}

#[tokio::test]
async fn newer_current_evidence_confirms_an_observation_without_io() {
    let memory = Arc::new(MemoryBackend::new());
    let recording = Arc::new(RecordingBackend::new(memory));
    let log = recording.log();
    let backend: Arc<dyn Backend> = recording;
    let local = bytes_store(backend.clone());
    let peer = bytes_store(backend);

    let observed = create_value(&local, "p", v(b"a")).await;
    replace_value(&peer, &observed, v(b"b")).await;
    let bound = local.currentness_barrier();
    let current = local.read("p", Requirement::after(bound)).await.unwrap();
    assert_eq!(current.value().unwrap().as_slice(), b"b");

    clear(&log);
    match local
        .check_current(&observed, Requirement::after(bound))
        .await
        .unwrap()
    {
        ObservationCheck::Changed(changed) => {
            assert_eq!(changed.value().unwrap().as_slice(), b"b");
        }
        ObservationCheck::Current => panic!("the retained revision changed"),
    }
    assert!(log.lock().unwrap().is_empty());
}

// Model invariant: a successful CAS advances both the expected observation's
// shared evidence and installs the new value from its start time.
#[tokio::test]
async fn successful_cas_advances_expected_and_installs() {
    let (s, _log) = store_rec();
    let obs = s
        .create("p", None, v(b"a"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap()
        .into_installed();

    let before = s.currentness_barrier();
    let barrier = s.currentness_barrier();
    let receipt = s
        .replace(&obs, v(b"b"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap();
    assert!(receipt.confirms_expected(&obs, barrier));
    assert!(!receipt.confirms_expected(receipt.installed(), barrier));
    let nb = receipt.into_installed();
    assert!(
        obs.is_current_after(before),
        "expected observation advanced past the CAS start"
    );
    assert!(nb.is_current_after(before));
    assert_eq!(nb.value().unwrap().as_slice(), b"b");

    let got = s.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(got.value().unwrap().as_slice(), b"b");
}

#[tokio::test]
async fn checking_installed_state_does_not_renew_a_cas_receipt() {
    let (store, log) = store_rec();
    let expected = create_value(&store, "p", v(b"old")).await;
    let first_barrier = store.currentness_barrier();
    let receipt = store
        .replace(&expected, v(b"installed"))
        .await
        .unwrap()
        .into_receipt()
        .unwrap();
    assert!(receipt.confirms_expected(&expected, first_barrier));

    let next_barrier = store.currentness_barrier();
    assert!(!receipt.installed().is_current_after(next_barrier));
    clear(&log);
    let check = store
        .check_current(receipt.installed(), Requirement::after(next_barrier))
        .await
        .unwrap();
    assert!(matches!(check, ObservationCheck::Current));
    assert_eq!(count(&log, "read_if_modified"), 1);
    assert!(receipt.installed().is_current_after(next_barrier));
    assert!(!receipt.confirms_expected(&expected, next_barrier));
    assert!(receipt.confirms_expected(&expected, first_barrier));
}

#[tokio::test]
async fn read_started_before_barrier_cannot_satisfy_it_by_completing_later() {
    let memory = Arc::new(MemoryBackend::new());
    let initial = memory
        .write_if_not_exists("p", b"old".to_vec())
        .await
        .unwrap();
    let hook = HookBackend::new(memory.clone());
    let store = bytes_store(hook.clone());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    hook.set_after({
        let entered = entered.clone();
        let release = release.clone();
        move |operation, outcome| {
            if !matches!(operation, BackendOp::Read { path } if *path == "p")
                || !outcome.is_success()
            {
                return ready(Ok(()));
            }
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
                Ok(())
            })
        }
    });

    let earlier = store.currentness_barrier();
    let pending = tokio::spawn({
        let store = store.clone();
        async move { store.read("p", Requirement::ANY).await }
    });
    entered.notified().await;
    let barrier = store.currentness_barrier();
    memory
        .write_if("p", b"new".to_vec(), &initial)
        .await
        .unwrap();
    release.notify_one();

    let old = pending.await.unwrap().unwrap();
    assert_eq!(old.value().unwrap().as_slice(), b"old");
    assert!(!old.is_current_after(barrier));
    let requirement = Requirement::after(barrier).stricter(Requirement::after(earlier));
    let check = store.check_current(&old, requirement).await.unwrap();
    let ObservationCheck::Changed(current) = check else {
        panic!("validation must reject the delayed old state");
    };
    assert_eq!(current.value().unwrap().as_slice(), b"new");
    assert!(current.is_current_after(barrier));
}

// A reload can create independent evidence for the same revision. A
// successful CAS proves both retained observations current at invocation.
#[tokio::test]
async fn successful_cas_advances_observation_and_reloaded_evidence() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let neighbor = path_in_shard_of("p");
    backend
        .write_if_not_exists(&neighbor, large(b'q').to_vec())
        .await
        .unwrap();
    let store = CachedStore::new(backend, one_state_cache_size(), Timeline::new(), None).typed();
    let expected = create_value(&store, "p", large(b'a')).await;

    // A read of another path of its shard evicts the state, so the next
    // read of `p` reloads it.
    store.read(&neighbor, Requirement::ANY).await.unwrap();
    assert!(store.peek("p").unwrap().is_none());
    let reloaded = store.read("p", Requirement::ANY).await.unwrap();
    assert!(expected.same_state(&reloaded));

    let before = store.currentness_barrier();
    replace_value(&store, &expected, v(b"b")).await;

    assert!(expected.is_current_after(before));
    assert!(reloaded.is_current_after(before));
}

#[derive(Default)]
struct TestClock {
    elapsed: Mutex<Duration>,
}

impl TestClock {
    fn set(&self, duration: Duration) {
        *self.elapsed.lock().unwrap() = duration;
    }
}

impl TimeSource for TestClock {
    fn elapsed(&self) -> Duration {
        *self.elapsed.lock().unwrap()
    }
}

#[tokio::test]
async fn response_time_does_not_overstate_freshness() {
    let inner = Arc::new(MemoryBackend::new());
    inner
        .write_if_not_exists("p", b"one".to_vec())
        .await
        .unwrap();
    let hooked = HookBackend::new(inner);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    hooked.set_after({
        let entered = entered.clone();
        let release = release.clone();
        move |operation, _| {
            let gate = matches!(operation, BackendOp::Read { path } if *path == "p");
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                if gate {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });
    let clock = Arc::new(TestClock::default());
    clock.set(Duration::from_secs(1));
    let timeline = Timeline::with_source(clock.clone());
    let store: TypedCachedStore<Bytes> =
        CachedStore::new(hooked, 1 << 20, timeline.clone(), None).typed();
    let read_store = store.clone();
    let read = tokio::spawn(async move { read_store.read("p", Requirement::ANY).await.unwrap() });
    entered.notified().await;

    clock.set(Duration::from_secs(100));
    let later = timeline.now();
    release.notify_one();
    let observed = read.await.unwrap();

    assert!(observed.current_after() < later);
}
