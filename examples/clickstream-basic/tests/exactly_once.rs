//! Checks that each click counts exactly once, while transport faults and
//! cancellations interrupt the producer, the consumer, and the archiver, and
//! a write that failed can still land later.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::memory::MemoryBackend;
use glassdb::middleware::{FaultBackend, FaultOptions};
use glassdb::{Database, ProtocolTiming};
use glassdb_example_clickstream_basic::{
    Archiver, Click, ClickId, Lake, Pipeline, Stream, consume,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::time::timeout;

const STREAMS: u32 = 24;
const BATCHES: u32 = 10;

/// Opens one database instance with its own faulty transport to `memory`.
async fn open(memory: &Arc<MemoryBackend>, seed: u64) -> (Pipeline, Arc<FaultBackend>) {
    let opts = FaultOptions {
        max_delay: Duration::from_millis(20),
        ..FaultOptions::from_intensity(64)
    };
    let transport = FaultBackend::new(memory.clone(), seed, opts);
    // The instances share one clock, so short protocol timeouts are safe.
    let timing = ProtocolTiming::new(Duration::from_millis(500), Duration::from_millis(50));
    let db = Database::builder("basic", transport.clone())
        .protocol_timing(timing)
        .open()
        .await
        .unwrap();
    let pipeline = Pipeline::open(db).await.unwrap();
    transport.set_active(true);
    (pipeline, transport)
}

/// A deadline that cancels some operations at a random point.
fn deadline(rng: &mut StdRng) -> Duration {
    Duration::from_millis(rng.random_range(1..=300))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_click_counts_once_under_faults() {
    let memory = Arc::new(MemoryBackend::new());
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let acked = Arc::new(Mutex::new(HashMap::<ClickId, Click>::new()));
    let (producer, t1) = open(&memory, 1).await;
    let (consumer, t2) = open(&memory, 2).await;
    let (archiver, t3) = open(&memory, 3).await;

    // Each stream sends its micro-batches, and sends one again after a fault
    // or a cancel, until it is acknowledged.
    let streams: Vec<_> = (0..STREAMS)
        .map(|id| {
            let (producer, acked) = (producer.clone(), acked.clone());
            tokio::spawn(async move {
                let mut rng = StdRng::seed_from_u64(u64::from(id));
                let mut stream = Stream::new(producer, id);
                for b in 0..BATCHES {
                    for i in 0..rng.random_range(1..=4) {
                        stream.push(Click {
                            ts_ms: u64::from(b) * 30_000 + i,
                            page: format!("/{}", i % 2),
                        });
                    }
                    while stream.has_unsent() {
                        if let Ok(Ok(Some(batch))) =
                            timeout(deadline(&mut rng), stream.flush()).await
                        {
                            acked
                                .lock()
                                .unwrap()
                                .extend(batch.ids().zip(batch.clicks.iter().cloned()));
                        }
                    }
                }
            })
        })
        .collect();

    // The consumer and the archiver run until the pipeline drains, and a
    // random deadline cancels some of their steps.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let workers = {
        let (consumer, stop) = (consumer.clone(), stop.clone());
        let archiver = Archiver::new(archiver.clone(), lake.clone());
        tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(100);
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = timeout(deadline(&mut rng), consume(&consumer)).await;
                let _ = timeout(deadline(&mut rng), archiver.run_once()).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    };
    for task in streams {
        task.await.unwrap();
    }
    for transport in [&t1, &t2, &t3] {
        transport.set_active(false);
        transport.settle().await;
    }
    while !consumer.is_drained().await.unwrap() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    workers.await.unwrap();

    let snapshot = consumer.snapshot().await.unwrap();
    let mut archived = HashMap::new();
    for file in &snapshot.files {
        for (id, click) in lake.read(file).unwrap() {
            assert!(
                archived.insert(id, click).is_none(),
                "click {id:?} is archived twice"
            );
        }
    }
    let acked = acked.lock().unwrap();
    assert_eq!(
        &archived, &*acked,
        "the archive must hold exactly the acknowledged clicks"
    );
    let rolled_up: u64 = snapshot.rollups.values().flat_map(|r| r.values()).sum();
    assert_eq!(
        rolled_up,
        acked.len() as u64,
        "the rollups must count each click once"
    );
    let orphans = lake_dir.path().read_dir().unwrap().count() - snapshot.files.len();
    let ids: HashSet<_> = acked.keys().map(|id| (id.stream, id.seq)).collect();
    println!(
        "clicks: {}, micro-batches: {}, files: {}, orphans: {orphans}",
        acked.len(),
        ids.len(),
        snapshot.files.len()
    );
}
