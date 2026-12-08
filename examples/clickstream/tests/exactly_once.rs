//! Checks that each click counts exactly once, while transport faults and
//! cancellations interrupt producers, consumers, and the archiver at random
//! points, and queries run at the same time.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::memory::MemoryBackend;
use glassdb::middleware::{FaultBackend, FaultOptions};
use glassdb::{Database, ProtocolTiming};
use glassdb_example_clickstream::{
    Archiver, Click, ClickId, Consumer, Lake, Pipeline, Producer, Snapshot, Stream, Timing, minute,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::time::timeout;

const STREAMS: u32 = 48;
const PRODUCERS: u32 = 2;
const CONSUMERS: u32 = 3;
const BATCHES_PER_STREAM: u32 = 12;
const PAGES: [&str; 4] = ["/", "/cart", "/docs", "/pricing"];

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

/// Every click whose micro-batch a producer saw acknowledged.
type Ledger = HashMap<ClickId, Click>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_click_counts_once_under_faults() {
    let memory = Arc::new(MemoryBackend::new());
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let ledger = Arc::new(Mutex::new(Ledger::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let calm = Arc::new(AtomicBool::new(false));

    let mut transports = Vec::new();
    let mut producers = Vec::new();
    for id in 0..PRODUCERS {
        let (pipeline, transport) = open(&memory, 10 + u64::from(id)).await;
        let producer = loop {
            if let Ok(producer) = Producer::open(pipeline.clone(), id).await {
                break producer;
            }
            pause().await;
        };
        producers.push(producer);
        transports.push(transport);
    }
    let (consumers, consumer_transport) = open(&memory, 2).await;
    let (archiver_pipeline, archiver_transport) = open(&memory, 3).await;
    let (queries, query_transport) = open(&memory, 4).await;
    transports.extend([consumer_transport, archiver_transport, query_transport]);

    // Producers: each stream sends its micro-batches, and a random deadline
    // cancels some sends. A stream retries until every click is acknowledged.
    // Each producer instance owns a contiguous range of streams.
    let mut producer_tasks = Vec::new();
    for id in 0..STREAMS {
        let producer = producers[(id / STREAMS.div_ceil(PRODUCERS)) as usize].clone();
        let ledger = ledger.clone();
        producer_tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(u64::from(id) + 100);
            let mut stream = Stream::new(producer, id);
            for b in 0..BATCHES_PER_STREAM {
                for i in 0..rng.random_range(1..=4) {
                    stream.push(Click {
                        ts_ms: u64::from(b) * 30_000 + i,
                        page: PAGES[rng.random_range(0..PAGES.len())].to_owned(),
                    });
                }
                while stream.has_unsent() {
                    match timeout(deadline(&mut rng), stream.flush()).await {
                        Ok(Ok(Some(batch))) => {
                            ledger
                                .lock()
                                .unwrap()
                                .extend(batch.ids().zip(batch.clicks.iter().cloned()));
                        }
                        _ => pause().await,
                    }
                }
            }
        }));
    }

    // Closers: a random deadline cancels some closes. After the last stream,
    // each producer closes the rest of its epoch.
    let streams_done = Arc::new(AtomicBool::new(false));
    let mut closer_tasks = Vec::new();
    for producer in &producers {
        let (producer, done) = (producer.clone(), streams_done.clone());
        closer_tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(u64::from(producer.id()) + 400);
            while !done.load(Ordering::Relaxed) {
                let _ = timeout(deadline(&mut rng), producer.close_segments()).await;
                tokio::time::sleep(TIMING.segment / 10).await;
            }
            while !matches!(
                timeout(Duration::from_secs(30), producer.finish()).await,
                Ok(Ok(()))
            ) {
                pause().await;
            }
        }));
    }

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

    // Queries: each snapshot must count each acknowledged click once.
    let query_task = {
        let (ledger, lake, stop) = (ledger.clone(), lake.clone(), stop.clone());
        tokio::spawn(async move {
            let mut checked = 0;
            while !stop.load(Ordering::Relaxed) {
                let acked_before = ledger.lock().unwrap().clone();
                if let Ok(snapshot) = queries.snapshot().await {
                    check_snapshot(&snapshot, &lake, &acked_before);
                    checked += 1;
                }
                // A snapshot reads every key and every file, so space them out.
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            checked
        })
    };

    for task in producer_tasks {
        task.await.unwrap();
    }
    // Some epochs without a micro-batch, so without a collection, that the
    // consumers must skip.
    tokio::time::sleep(TIMING.segment * 3 * TIMING.epoch_segments as u32).await;

    // Close the last epochs while the faults go on. Then the consumers take
    // the last segments, and the archiver archives epochs, under faults too.
    streams_done.store(true, Ordering::Relaxed);
    for task in closer_tasks {
        task.await.unwrap();
    }
    let faulty_until = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < faulty_until {
        let consumed = matches!(consumers.snapshot().await, Ok(s) if s.pending.is_empty());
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
        let snapshot = consumers.snapshot().await.unwrap();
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

    let ledger = ledger.lock().unwrap();
    let all = check_snapshot(&final_snapshot, &lake, &ledger);
    assert_eq!(
        all.len(),
        ledger.len(),
        "the archive must hold only acknowledged clicks"
    );
    let orphans = lake.files().unwrap().len() - final_snapshot.files.len();
    println!(
        "clicks: {}, snapshots checked: {checked}, files: {}, orphans: {orphans}, interrupted commits: {}",
        all.len(),
        final_snapshot.files.len(),
        interrupted_commits.load(Ordering::Relaxed),
    );
    assert!(checked > 0, "no query ran");
}

/// Checks one snapshot, and returns its clicks.
///
/// - No click appears twice.
/// - Every click acknowledged before the snapshot is in it, with the same
///   content. A snapshot can also hold clicks whose ack is still on the way.
/// - The rollups count exactly the consumed clicks: the files and the consumed
///   segments.
fn check_snapshot(snapshot: &Snapshot, lake: &Lake, acked_before: &Ledger) -> HashSet<ClickId> {
    let clicks = snapshot.clicks(lake).unwrap();
    let mut ids = HashSet::new();
    for (id, _) in &clicks {
        assert!(ids.insert(*id), "click {id:?} appears twice");
    }
    let by_id: HashMap<&ClickId, &Click> = clicks.iter().map(|(id, c)| (id, c)).collect();
    for (id, click) in acked_before {
        assert_eq!(
            by_id.get(id),
            Some(&click),
            "acknowledged click {id:?} is missing or changed"
        );
    }

    let pending: HashSet<ClickId> = snapshot.pending.iter().flat_map(|b| b.ids()).collect();
    let mut expected: HashMap<(u64, String), u64> = HashMap::new();
    for (_, click) in clicks.iter().filter(|(id, _)| !pending.contains(id)) {
        *expected
            .entry((minute(click.ts_ms), click.page.clone()))
            .or_default() += 1;
    }
    let mut actual: HashMap<(u64, String), u64> = HashMap::new();
    for (minute, rollup) in &snapshot.rollups {
        for (page, n) in rollup {
            actual.insert((*minute, page.clone()), *n);
        }
    }
    assert_eq!(
        actual, expected,
        "the rollups must count exactly the consumed clicks"
    );
    ids
}
