//! Checks that each click counts exactly once, while transport faults and
//! cancellations interrupt producers, consumers, and the archiver at random
//! points, a producer instance crashes, and queries run at the same time.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::memory::MemoryBackend;
use glassdb::middleware::{FaultBackend, FaultOptions};
use glassdb::{Database, ProtocolTiming};
use glassdb_example_clickstream::{
    Archiver, Click, ClickId, Compactor, Consumer, Lake, Pipeline, Producer, Snapshot, Stream,
    Timing, Unsent, minute,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const STREAMS: u32 = 48;
const PRODUCERS: u32 = 2;
const CONSUMERS: u32 = 3;
const BATCHES_PER_STREAM: u32 = 12;
const PAGES: [&str; 4] = ["/", "/cart", "/docs", "/pricing"];

/// The producer instance that crashes, and when.
const CRASHING_PRODUCER: u32 = 0;
const CRASH_AFTER: Duration = Duration::from_millis(400);

/// The staleness bound of the queries that run beside the pipeline.
const QUERY_STALENESS: Duration = Duration::from_millis(200);

/// Short segments and epochs, so that a run of a few seconds crosses many
/// epochs: producers move to new epoch collections, and the archiver drops
/// epochs while producers write the next ones.
const TIMING: Timing = Timing {
    segment: Duration::from_millis(50),
    epoch_segments: 4,
};

/// A deadline that cancels some operations at a random point.
fn deadline(rng: &mut StdRng) -> Duration {
    Duration::from_millis(rng.random_range(1..=300))
}

/// Waits a little before a loop tries again.
///
/// The in-memory backend completes requests without waiting, so a loop that
/// does not sleep can keep its worker thread, and the tasks queued on that
/// worker do not run.
async fn pause() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

/// Opens one database instance with its own faulty transport to `memory`.
///
/// The transport can land a write late, after it reported a fault, also after
/// the instance that sent it stopped.
async fn open(memory: &Arc<MemoryBackend>, seed: u64) -> (Pipeline, Arc<FaultBackend>) {
    let opts = FaultOptions {
        max_delay: Duration::from_millis(20),
        ..FaultOptions::from_intensity(64)
    };
    let transport = FaultBackend::new(memory.clone(), seed, opts);
    // A fault can leave a transaction pending. Another instance takes over its
    // keys after the pending timeout and the clock-skew allowance. The
    // instances of this test share one clock, so short values are safe, and
    // the test does not wait 45 s for each such transaction.
    let db = Database::builder("clickstream", transport.clone())
        .protocol_timing(ProtocolTiming::new(
            Duration::from_millis(500),
            Duration::from_millis(50),
        ))
        .open()
        .await
        .unwrap();
    let pipeline = Pipeline::open_with_timing(db, TIMING).await.unwrap();
    transport.set_active(true);
    (pipeline, transport)
}

/// Opens the producer `id` on a new database instance.
async fn open_producer(
    memory: &Arc<MemoryBackend>,
    id: u32,
    seed: u64,
) -> (Producer, Arc<FaultBackend>) {
    let (pipeline, transport) = open(memory, seed).await;
    loop {
        if let Ok(producer) = Producer::open(pipeline.clone(), id).await {
            return (producer, transport);
        }
        pause().await;
    }
}

/// Every click whose micro-batch a producer saw acknowledged.
type Ledger = Arc<Mutex<HashMap<ClickId, Click>>>;

/// What a stream task returns when its producer instance crashes: the
/// unacknowledged clicks, the next micro-batch to make, and its generator.
type Crashed = Option<(Unsent, u32, StdRng)>;

/// Sends the micro-batches of a stream from `next` on. A random deadline
/// cancels some sends, and the stream sends again until every click is
/// acknowledged. When `crash` turns true, it stops where it is, as a process
/// that crashes would, and returns what its source must send again.
async fn run_stream(
    mut stream: Stream,
    mut rng: StdRng,
    mut next: u32,
    ledger: Ledger,
    mut crash: watch::Receiver<bool>,
) -> Crashed {
    loop {
        while stream.has_unsent() {
            let sent = tokio::select! {
                biased;
                _ = crash.wait_for(|c| *c) => None,
                sent = timeout(deadline(&mut rng), stream.flush()) => Some(sent),
            };
            match sent {
                None => return Some((stream.unsent(), next, rng)),
                Some(Ok(Ok(Some(batch)))) => {
                    ledger
                        .lock()
                        .unwrap()
                        .extend(batch.ids().zip(batch.clicks.iter().cloned()));
                }
                Some(_) => pause().await,
            }
        }
        if next == BATCHES_PER_STREAM {
            return None;
        }
        for i in 0..rng.random_range(1..=4) {
            stream.push(Click {
                ts_ms: u64::from(next) * 30_000 + i,
                page: PAGES[rng.random_range(0..PAGES.len())].to_owned(),
            });
        }
        next += 1;
    }
}

/// Closes the segments of a producer, and a random deadline cancels some
/// closes. After the last stream, it closes the rest of the epoch.
fn spawn_closer(producer: Producer, streams_done: Arc<AtomicBool>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rng = StdRng::seed_from_u64(u64::from(producer.id()) + 400);
        while !streams_done.load(Ordering::Relaxed) {
            let _ = timeout(deadline(&mut rng), producer.close_segments()).await;
            tokio::time::sleep(TIMING.segment / 10).await;
        }
        while !matches!(
            timeout(Duration::from_secs(30), producer.finish()).await,
            Ok(Ok(()))
        ) {
            pause().await;
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_click_counts_once_under_faults() {
    let memory = Arc::new(MemoryBackend::new());
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let ledger = Ledger::default();
    let stop = Arc::new(AtomicBool::new(false));
    let calm = Arc::new(AtomicBool::new(false));
    let streams_done = Arc::new(AtomicBool::new(false));
    let (crash, crash_rx) = watch::channel(false);
    let (_never, never_rx) = watch::channel(false);

    let mut transports = Vec::new();
    let mut producers = Vec::new();
    for id in 0..PRODUCERS {
        let (producer, transport) = open_producer(&memory, id, 10 + u64::from(id)).await;
        producers.push(producer);
        transports.push(transport);
    }
    let (consumers, consumer_transport) = open(&memory, 2).await;
    let (archiver_pipeline, archiver_transport) = open(&memory, 3).await;
    let (queries, query_transport) = open(&memory, 4).await;
    transports.extend([consumer_transport, archiver_transport, query_transport]);

    // Producers: each producer instance owns a contiguous range of streams.
    let producer_of = |stream: u32| stream / STREAMS.div_ceil(PRODUCERS);
    let mut stream_tasks = Vec::new();
    for id in 0..STREAMS {
        let producer = producers[producer_of(id) as usize].clone();
        let crash = if producer_of(id) == CRASHING_PRODUCER {
            crash_rx.clone()
        } else {
            never_rx.clone()
        };
        let rng = StdRng::seed_from_u64(u64::from(id) + 100);
        let task = run_stream(Stream::new(producer, id), rng, 0, ledger.clone(), crash);
        stream_tasks.push((id, tokio::spawn(task)));
    }
    let mut closers: Vec<_> = producers
        .iter()
        .map(|p| spawn_closer(p.clone(), streams_done.clone()))
        .collect();

    // Consumers: there are fewer consumers than producers plus one, so some
    // consumers take the segments of a producer that is not theirs.
    let mut worker_tasks = Vec::new();
    for id in 0..CONSUMERS {
        let consumer = Consumer::new(consumers.clone(), id, CONSUMERS);
        let (stop, calm) = (stop.clone(), calm.clone());
        worker_tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(u64::from(id) + 200);
            while !stop.load(Ordering::Relaxed) {
                let deadline = if calm.load(Ordering::Relaxed) {
                    Duration::from_secs(30)
                } else {
                    deadline(&mut rng)
                };
                match timeout(deadline, consumer.poll()).await {
                    Ok(Ok(batches)) if !batches.is_empty() => {}
                    _ => pause().await,
                }
            }
        }));
    }

    // Archiver: a crash before the commit, or a cancelled commit, leaves an
    // orphan file.
    let interrupted_commits = Arc::new(AtomicU64::new(0));
    let archive_steps = Arc::new(AtomicU64::new(0));
    {
        let archiver = Archiver::new(archiver_pipeline, lake.clone());
        let (stop, calm, interrupted, steps) = (
            stop.clone(),
            calm.clone(),
            interrupted_commits.clone(),
            archive_steps.clone(),
        );
        worker_tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(300);
            while !stop.load(Ordering::Relaxed) {
                let calm = calm.load(Ordering::Relaxed);
                let plan = match archiver.plan().await {
                    Ok(Some(plan)) => plan,
                    _ => {
                        pause().await;
                        continue;
                    }
                };
                steps.fetch_add(1, Ordering::Relaxed);
                let file = archiver.upload(&plan).unwrap();
                if !calm && rng.random_range(0..4) == 0 {
                    interrupted.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let deadline = if calm {
                    Duration::from_secs(30)
                } else {
                    deadline(&mut rng)
                };
                if !matches!(
                    timeout(deadline, archiver.commit(&plan, file.as_deref())).await,
                    Ok(Ok(true))
                ) {
                    interrupted.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    // Compactor: an interrupted step leaves an orphan file, and the small
    // files stay in the manifest. After a commit, it deletes the small files,
    // so a query that read the manifest before can miss them.
    let compactions = Arc::new(AtomicU64::new(0));
    {
        let (pipeline, _) = open(&memory, 5).await;
        let compactor = Compactor::new(pipeline, lake.clone(), Duration::ZERO);
        let (stop, calm, done) = (stop.clone(), calm.clone(), compactions.clone());
        let lake = lake.clone();
        worker_tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(500);
            while !stop.load(Ordering::Relaxed) {
                let Ok(Some(files)) = compactor.plan().await else {
                    pause().await;
                    continue;
                };
                let (merged, rows) = lake.merge(&files).unwrap();
                let calm = calm.load(Ordering::Relaxed);
                if !calm && rng.random_range(0..4) == 0 {
                    continue;
                }
                let deadline = if calm {
                    Duration::from_secs(30)
                } else {
                    deadline(&mut rng)
                };
                if let Ok(Ok(true)) =
                    timeout(deadline, compactor.commit(&files, &merged, rows)).await
                {
                    for file in &files {
                        lake.remove(file).unwrap();
                    }
                    done.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    // Queries: each snapshot must count each acknowledged click once.
    let query_task = {
        let (ledger, lake, stop) = (ledger.clone(), lake.clone(), stop.clone());
        tokio::spawn(async move {
            let mut checked = 0;
            let view = queries.db().stale(QUERY_STALENESS);
            while !stop.load(Ordering::Relaxed) {
                let acked_before = ledger.lock().unwrap().clone();
                // After the bound, the view must see these clicks. A query reads
                // every key and every file, so this also spaces the queries out.
                tokio::time::sleep(QUERY_STALENESS).await;
                if let Ok(snapshot) = queries.snapshot(&view, &lake).await {
                    check_snapshot(&snapshot, &acked_before);
                    checked += 1;
                }
            }
            checked
        })
    };

    // The crash: the streams of one producer instance stop where they are,
    // and so does its closer. A write in flight can still land later. A new
    // instance with the same id takes over, and the sources of the streams
    // send their unacknowledged clicks again through it.
    tokio::time::sleep(CRASH_AFTER).await;
    crash.send(true).unwrap();
    closers[CRASHING_PRODUCER as usize].abort();
    let (producer, transport) = open_producer(&memory, CRASHING_PRODUCER, 20).await;
    transports.push(transport);
    closers[CRASHING_PRODUCER as usize] = spawn_closer(producer.clone(), streams_done.clone());
    let mut resent = 0;
    let mut tasks = Vec::new();
    for (id, task) in stream_tasks {
        let Some((unsent, next, rng)) = task.await.unwrap() else {
            tasks.push(None);
            continue;
        };
        resent += usize::from(unsent.batch.is_some());
        let stream = Stream::resume(producer.clone(), id, unsent);
        let task = run_stream(stream, rng, next, ledger.clone(), never_rx.clone());
        tasks.push(Some(tokio::spawn(task)));
    }
    for task in tasks.into_iter().flatten() {
        assert!(task.await.unwrap().is_none());
    }
    // Some epochs without a micro-batch, so without a collection, that the
    // consumers must skip.
    tokio::time::sleep(TIMING.segment * 3 * TIMING.epoch_segments as u32).await;

    // Close the last epochs while the faults go on. Then the consumers take
    // the last segments, and the archiver archives epochs, under faults too.
    streams_done.store(true, Ordering::Relaxed);
    for closer in closers {
        closer.await.unwrap();
    }
    let latest = consumers.db().stale(Duration::ZERO);
    let faulty_until = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < faulty_until {
        let consumed =
            matches!(consumers.snapshot(&latest, &lake).await, Ok(s) if s.pending.is_empty());
        if consumed && archive_steps.load(Ordering::Relaxed) >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Stop the faults, and let the consumers and the archiver drain.
    calm.store(true, Ordering::Relaxed);
    for transport in &transports {
        transport.set_active(false);
        transport.settle().await;
    }
    let final_snapshot = loop {
        let snapshot = consumers.snapshot(&latest, &lake).await.unwrap();
        if snapshot.pending.is_empty() && snapshot.consumed.is_empty() {
            break snapshot;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    stop.store(true, Ordering::Relaxed);
    for task in worker_tasks {
        task.await.unwrap();
    }
    let checked = query_task.await.unwrap();

    let ledger = ledger.lock().unwrap().clone();
    let all = check_snapshot(&final_snapshot, &ledger);
    assert_eq!(
        all.len(),
        ledger.len(),
        "the archive must hold only acknowledged clicks"
    );
    let orphans = lake.files().unwrap().len() - final_snapshot.files.len();
    println!(
        "clicks: {}, resent micro-batches: {resent}, snapshots checked: {checked}, files: {}, \
         orphans: {orphans}, interrupted commits: {}, compactions: {}",
        all.len(),
        final_snapshot.files.len(),
        interrupted_commits.load(Ordering::Relaxed),
        compactions.load(Ordering::Relaxed),
    );
    assert!(checked > 0, "no query ran");
}

/// Checks one snapshot, and returns the IDs of its clicks.
///
/// - The archive holds each ID at most once.
/// - Two copies of one ID have the same content.
/// - Every click acknowledged before the snapshot is in it, with the same
///   content. A snapshot can also hold clicks whose ack is still on the way.
/// - The rollups count each ID at or below the consumer marks once, and no
///   other ID.
fn check_snapshot(snapshot: &Snapshot, acked_before: &HashMap<ClickId, Click>) -> HashSet<ClickId> {
    let mut archived = HashSet::new();
    for (id, _) in &snapshot.archive {
        assert!(archived.insert(*id), "click {id:?} is archived twice");
    }
    let mut by_id: HashMap<ClickId, Click> = HashMap::new();
    for (id, click) in snapshot.clicks() {
        if let Some(other) = by_id.insert(id, click.clone()) {
            assert_eq!(other, click, "two copies of click {id:?} differ");
        }
    }
    for (id, click) in acked_before {
        assert_eq!(
            by_id.get(id),
            Some(click),
            "acknowledged click {id:?} is missing or changed"
        );
    }

    let mut expected: HashMap<(u64, String), u64> = HashMap::new();
    for (id, click) in &by_id {
        if id.seq <= snapshot.counted.get(id.stream) {
            *expected
                .entry((minute(click.ts_ms), click.page.clone()))
                .or_default() += 1;
        }
    }
    let mut actual: HashMap<(u64, String), u64> = HashMap::new();
    for (minute, rollup) in &snapshot.rollups {
        for (page, n) in rollup {
            actual.insert((*minute, page.clone()), *n);
        }
    }
    assert_eq!(
        actual, expected,
        "the rollups must count each consumed click once"
    );
    by_id.into_keys().collect()
}
