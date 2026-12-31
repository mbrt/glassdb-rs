use super::*;
use crate::stale_view::{FloorPoint, MonotonicFloor};

/// A codec of plain byte values, for the tests of earlier states (ADR-103).
/// Each byte is a part, in the slot of its position (ADR-115).
struct Kept;

impl Codec for Kept {
    type Value = Vec<u8>;
    type Parts = BytesAtPositions;
    fn decode(_path: &ObjectPath, bytes: &[u8]) -> Result<Vec<u8>, StorageError> {
        Ok(bytes.to_vec())
    }
    fn encode(_path: &ObjectPath, value: &Vec<u8>) -> Result<Vec<u8>, StorageError> {
        Ok(value.clone())
    }
    fn size(value: &Vec<u8>) -> usize {
        value.len()
    }
    fn accepts(_: &ObjectPath) -> bool {
        true
    }
    fn name() -> &'static str {
        "kept"
    }
}

/// The parts of a [`Kept`] value: each byte, in the slot of its position.
struct BytesAtPositions;

impl ValueParts<Vec<u8>> for BytesAtPositions {
    fn same_parts(old: &Vec<u8>, new: &Vec<u8>) -> Vec<Option<usize>> {
        (0..new.len())
            .map(|slot| (old.get(slot) == new.get(slot)).then_some(slot))
            .collect()
    }
}

/// The part of a [`Kept`] value at `slot`.
fn byte_at(slot: usize) -> impl Fn(&Vec<u8>) -> Option<(u8, usize)> {
    move |value| value.get(slot).map(|byte| (*byte, slot))
}

/// A store of [`Kept`] values over a backend that another client also
/// writes.
struct KeptStore {
    store: CachedStore,
    typed: TypedCachedStore<Kept>,
    hook: Arc<HookBackend>,
}

fn kept_store() -> KeptStore {
    let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
    let backend: Arc<dyn Backend> = hook.clone();
    let store = CachedStore::new(backend, 1 << 20, Timeline::new(), None);
    KeptStore {
        typed: store.typed(),
        store,
        hook,
    }
}

/// Writes `value` at `path` as another client does.
async fn write_externally(backend: &dyn Backend, path: &str, value: &[u8]) {
    match backend.read(path).await {
        Ok(reply) => {
            backend
                .write_if(path, value.to_vec(), &reply.revision)
                .await
                .unwrap();
        }
        Err(BackendError::NotFound) => {
            backend
                .write_if_not_exists(path, value.to_vec())
                .await
                .unwrap();
        }
        Err(error) => panic!("reading {path}: {error:?}"),
    }
}

/// Writes `value` at `path` as another client does, and reads the new
/// state.
async fn fetch_kept(kept: &KeptStore, path: &str, value: &[u8]) -> Observation<Vec<u8>> {
    write_externally(kept.hook.as_ref(), path, value).await;
    let fetched = confirm_kept(kept, path).await;
    assert_eq!(fetched.value().unwrap().as_slice(), value);
    fetched
}

/// Checks the state of `path` with a read invoked at a new point.
async fn confirm_kept(kept: &KeptStore, path: &str) -> Observation<Vec<u8>> {
    let bound = kept.typed.currentness_barrier();
    kept.typed
        .read(path, Requirement::after(bound))
        .await
        .unwrap()
}

fn start_of(kept: &KeptStore, observed: &Observation<Vec<u8>>) -> SequencePoint {
    state_start(&kept.store, &kept.typed, observed)
}

/// Returns the start of the interval of the part of `observed` that
/// `part` selects, and whether the cached state shows the part changed.
fn part_start_of(
    store: &CachedStore,
    typed: &TypedCachedStore<Kept>,
    observed: &Observation<Vec<u8>>,
    part: impl Fn(&Vec<u8>) -> Option<(u8, usize)>,
) -> (SequencePoint, bool) {
    let mut search = typed.cut_search();
    let part = typed.add_part_to_cut(&mut search, observed, part).unwrap();
    (latest_start(store, &search), part.cached_changed())
}

/// Returns a live floor at the start of `observed`, as a cut of one stale
/// view raises it.
fn floor_at(kept: &KeptStore, observed: &Observation<Vec<u8>>) -> MonotonicFloor {
    let floor = kept
        .store
        .view_floors()
        .new_floor(std::num::NonZeroUsize::MIN);
    floor.raise(start_of(kept, observed));
    floor
}

/// Reads `path` at `point`. When no earlier state covers the point, it
/// reads the latest state.
async fn value_at_point(kept: &KeptStore, path: &str, point: FloorPoint) -> Vec<u8> {
    kept.typed
        .read_at(path, Requirement::ANY, point)
        .await
        .unwrap()
        .value()
        .unwrap()
        .to_vec()
}

async fn value_at(kept: &KeptStore, path: &str, floor: &MonotonicFloor) -> Vec<u8> {
    let point = floor.view_read(StalenessCutoff::ANY).point().unwrap();
    value_at_point(kept, path, point).await
}

#[tokio::test]
async fn a_replaced_state_stays_while_a_live_view_can_use_it() {
    let kept = kept_store();
    kept.typed.keep_earlier_states("p");
    let first = fetch_kept(&kept, "p", b"a").await;
    confirm_kept(&kept, "p").await;
    let floor = floor_at(&kept, &first);

    fetch_kept(&kept, "p", b"b").await;
    assert_eq!(value_at(&kept, "p", &floor).await, b"a");
    // A newer replacement keeps the state that covers the floor.
    fetch_kept(&kept, "p", b"c").await;
    assert_eq!(value_at(&kept, "p", &floor).await, b"a");

    // With no live view, the next replacement keeps no earlier state.
    let point = floor.view_read(StalenessCutoff::ANY).point().unwrap();
    drop(floor);
    fetch_kept(&kept, "p", b"d").await;
    assert_eq!(value_at_point(&kept, "p", point).await, b"d");
}

#[tokio::test]
async fn the_end_of_a_snapshot_leaves_the_states_and_the_mark_of_a_view() {
    let kept = kept_store();
    kept.typed.keep_earlier_states("p");
    let first = fetch_kept(&kept, "p", b"a").await;
    let floor = floor_at(&kept, &first);
    drop(kept.typed.keep(&first).unwrap());
    // The CAS gives both states the same watermark.
    let second = kept.typed.replace(&first, Arc::new(b"b".to_vec())).await;
    let second = second.unwrap().into_receipt().unwrap().into_installed();
    assert_eq!(value_at(&kept, "p", &floor).await, b"a");

    floor.raise(start_of(&kept, &second));
    fetch_kept(&kept, "p", b"c").await;
    drop(kept.typed.keep(&first).unwrap());
    let earlier = &kept.store.inner.earlier;
    let second = earlier.state_with::<Kept>(&ObjectKey::from("p"), second.revision().unwrap());
    assert!(second.unwrap().is_some());
}

#[tokio::test]
async fn each_live_floor_keeps_the_newest_state_at_or_before_it_and_the_next_one() {
    let kept = kept_store();
    kept.typed.keep_earlier_states("p");
    let first = fetch_kept(&kept, "p", b"a").await;
    confirm_kept(&kept, "p").await;
    let low = floor_at(&kept, &first);
    let second = fetch_kept(&kept, "p", b"b").await;
    confirm_kept(&kept, "p").await;
    let high = floor_at(&kept, &second);
    let third = fetch_kept(&kept, "p", b"c").await;
    confirm_kept(&kept, "p").await;
    let fourth = fetch_kept(&kept, "p", b"d").await;
    confirm_kept(&kept, "p").await;
    let fifth = fetch_kept(&kept, "p", b"e").await;
    confirm_kept(&kept, "p").await;

    fetch_kept(&kept, "p", b"f").await;
    assert_eq!(value_at(&kept, "p", &low).await, b"a");
    assert_eq!(value_at(&kept, "p", &high).await, b"b");
    // The third state is the next one after the higher floor.
    assert_eq!(value_at(&kept, "p", &floor_at(&kept, &third)).await, b"c");
    // No live floor used the fourth state when the path changed, so a
    // later floor at it reads the latest state.
    assert_eq!(value_at(&kept, "p", &floor_at(&kept, &fourth)).await, b"f");
    // The newest earlier state stays while a floor is raised, for a call
    // that read it and has not raised its floor yet.
    assert_eq!(value_at(&kept, "p", &floor_at(&kept, &fifth)).await, b"e");
}

#[tokio::test]
async fn an_earlier_state_stays_when_the_latest_state_of_its_path_goes() {
    let kept = kept_store();
    kept.typed.keep_earlier_states("p");
    let first = fetch_kept(&kept, "p", b"a").await;
    confirm_kept(&kept, "p").await;
    let floor = floor_at(&kept, &first);
    let second = fetch_kept(&kept, "p", b"b").await;

    // The write lands but its acknowledgement is lost, so the cache drops
    // the latest state of the path.
    kept.hook.set_after(|op, outcome| {
        ready(
            if matches!(op, BackendOp::WriteIf { .. }) && outcome.is_success() {
                Err(BackendError::Unavailable("lost ack".into()))
            } else {
                Ok(())
            },
        )
    });
    assert!(kept.typed.replace(&second, v(b"c")).await.is_err());
    kept.hook.clear_after();
    assert!(kept.typed.peek("p").unwrap().is_none());

    assert_eq!(value_at(&kept, "p", &floor).await, b"a");
}

#[tokio::test]
async fn a_state_with_no_confirmation_after_the_floor_does_not_cover_it() {
    let kept = kept_store();
    kept.typed.keep_earlier_states("p");
    // One fetch gives an empty interval, so the state never covers its
    // own start.
    let first = fetch_kept(&kept, "p", b"a").await;
    let floor = floor_at(&kept, &first);
    fetch_kept(&kept, "p", b"b").await;
    assert_eq!(value_at(&kept, "p", &floor).await, b"b");
}

#[tokio::test]
async fn a_part_interval_spans_the_states_with_the_same_part() {
    let kept = kept_store();
    kept.typed.keep_earlier_states("p");
    let first = fetch_kept(&kept, "p", b"a1").await;
    let _floor = floor_at(&kept, &first);
    let second = fetch_kept(&kept, "p", b"a2").await;
    let part_start = |observed, part| part_start_of(&kept.store, &kept.typed, observed, part);

    let (start, cached_changed) = part_start(&second, byte_at(0));
    assert_eq!(start, start_of(&kept, &first));
    assert!(!cached_changed);

    // The part that changed starts with the newer state, and the cached
    // state shows the change to the older one.
    assert_eq!(part_start(&second, byte_at(1)).0, start_of(&kept, &second));
    assert!(part_start(&first, byte_at(1)).1);
}

#[tokio::test]
async fn a_replacement_carries_the_start_of_each_unchanged_part() {
    let kept = kept_store();
    // No stale view read the path, so the cache keeps no earlier state.
    let first = fetch_kept(&kept, "p", b"a1").await;
    let second = fetch_kept(&kept, "p", b"a2").await;
    let third = fetch_kept(&kept, "p", b"a3").await;
    let part_start = |part| part_start_of(&kept.store, &kept.typed, &third, part).0;

    assert_eq!(part_start(byte_at(0)), start_of(&kept, &first));
    // The part that changed starts with the state that changed it.
    assert_eq!(part_start(byte_at(1)), start_of(&kept, &third));
    assert!(start_of(&kept, &second) < start_of(&kept, &third));
}

#[tokio::test]
async fn the_persistent_cache_restores_the_carried_starts() {
    let directory = TempDir::new().unwrap();
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let (first_store, _) = persistent_store(&directory, backend.clone()).await;
    let kept = KeptStore {
        typed: first_store.typed(),
        store: first_store,
        hook: HookBackend::new(backend.clone()),
    };
    let first = fetch_kept(&kept, "p", b"a1").await;
    let first_start = start_of(&kept, &first);
    fetch_kept(&kept, "p", b"a2").await;
    kept.store.shutdown().await;
    drop(kept);

    // A new open loads the second state from the persistent cache.
    let (store, _) = persistent_store(&directory, backend).await;
    let typed: TypedCachedStore<Kept> = store.typed();
    let loaded = typed.read("p", Requirement::ANY).await.unwrap();
    assert_eq!(loaded.value().unwrap().as_slice(), b"a2");
    assert_eq!(store.cache_stats_and_reset().l2_hits, 1);
    let (start, _) = part_start_of(&store, &typed, &loaded, byte_at(0));
    assert_eq!(start, first_start);
    drop(typed);
    store.shutdown().await;
}

#[tokio::test]
async fn an_absence_never_joins_a_cut() {
    let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    backend
        .write_if_not_exists("present", b"v".to_vec())
        .await
        .unwrap();
    let typed = bytes_store(backend);
    let present = typed.read("present", Requirement::ANY).await.unwrap();
    let absent = typed.read("absent", Requirement::ANY).await.unwrap();
    assert!(absent.is_absent());
    let mut search = typed.cut_search();
    typed
        .add_to_cut(&mut search, std::slice::from_ref(&present))
        .unwrap();
    assert!(
        search
            .plan(crate::timeline::StalenessCutoff::ANY, None)
            .is_some()
    );
    typed.add_to_cut(&mut search, &[absent]).unwrap();
    assert!(
        search
            .plan(crate::timeline::StalenessCutoff::ANY, None)
            .is_none()
    );
}
