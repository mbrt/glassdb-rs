//! Runs the small click-stream pipeline on simulated object storage, and
//! reports the lag, the request cost, and the counts.
//!
//! ```text
//! cargo run --release -p glassdb-example-clickstream-basic -- --streams 100
//! ```

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use glassdb::memory::MemoryBackend;
use glassdb::middleware::{DelayBackend, s3_delays};
use glassdb::{Backend, Database};
use glassdb_example_clickstream_basic::{
    Archiver, BoxError, Click, Lake, Pipeline, Snapshot, Stream, consume,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rand_distr::{Distribution, Exp};

#[derive(Parser)]
#[command(about = "A small click-stream pipeline with exactly-once rollups, in three transactions")]
struct Args {
    /// Number of streams.
    #[arg(long, default_value_t = 100)]
    streams: u32,
    /// How long the streams send clicks, in seconds.
    #[arg(long, default_value_t = 30)]
    seconds: u64,
    /// Mean time between two micro-batches of one stream, in seconds.
    #[arg(long, default_value_t = 10.0)]
    interval: f64,
    /// Maximum number of clicks in a micro-batch.
    #[arg(long, default_value_t = 20)]
    max_clicks: u64,
    /// How long to wait for the consumer and the archiver to drain, in
    /// seconds, after the streams stop.
    #[arg(long, default_value_t = 300)]
    drain_seconds: u64,
    /// Directory of the archive files. Defaults to a new temporary directory.
    #[arg(long)]
    lake: Option<PathBuf>,
}

const PAGES: [&str; 4] = ["/", "/cart", "/docs", "/pricing"];

/// What the stages measure while they run.
#[derive(Default)]
struct Counters {
    /// Acknowledged clicks.
    clicks: AtomicU64,
    /// Acknowledged micro-batches.
    batches: AtomicU64,
    /// Micro-batches that the consumer took.
    consumed: AtomicU64,
    /// The lag from a click to the rollups, in milliseconds, of each click.
    lags: Mutex<Vec<u64>>,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = Args::parse();
    let backend: Arc<dyn Backend> = Arc::new(DelayBackend::new(
        Arc::new(MemoryBackend::new()),
        s3_delays(),
    )?);
    let lake_dir = (args.lake.clone()).unwrap_or_else(|| {
        std::env::temp_dir().join(format!("glassdb-clickstream-basic-{}", std::process::id()))
    });
    let lake = Lake::new(&lake_dir)?;
    // One database instance for each stage, as separate processes would have.
    let producer = open(&backend).await?;
    let consumer = open(&backend).await?;
    let archiver = open(&backend).await?;

    let counters = Arc::new(Counters::default());
    let stop = Arc::new(AtomicBool::new(false));
    let streams_done = Arc::new(AtomicBool::new(false));
    let start = Instant::now();
    let deadline = start + Duration::from_secs(args.seconds);

    let interval = Exp::new(1.0 / args.interval)?;
    let streams: Vec<_> = (0..args.streams)
        .map(|id| {
            let stream = Stream::new(producer.clone(), id);
            let send = run_stream(
                stream,
                id,
                interval,
                args.max_clicks,
                deadline,
                counters.clone(),
            );
            tokio::spawn(send)
        })
        .collect();
    let workers = [
        tokio::spawn(run_consumer(
            consumer.clone(),
            stop.clone(),
            counters.clone(),
        )),
        tokio::spawn(run_archiver(
            Archiver::new(archiver.clone(), lake.clone()),
            streams_done.clone(),
            stop.clone(),
        )),
        tokio::spawn(run_status(start, stop.clone(), counters.clone())),
    ];

    for task in streams {
        task.await?;
    }
    let produce_time = start.elapsed();
    streams_done.store(true, Ordering::Relaxed);
    let producer_writes = producer.db().stats().backend.writes;
    // Let the consumer and the archiver drain.
    let drain_deadline = Instant::now() + Duration::from_secs(args.drain_seconds);
    while !archiver.is_drained().await? {
        if Instant::now() > drain_deadline {
            return Err(format!("the pipeline did not drain in {} s", args.drain_seconds).into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let snapshot = archiver.snapshot().await?;
    stop.store(true, Ordering::Relaxed);
    for task in workers {
        task.await?;
    }

    println!("streams:                {}", args.streams);
    println!("lake:                   {}", lake_dir.display());
    println!(
        "replays:                consumer {}, archiver {}",
        consumer.db().stats().transactions.replays,
        archiver.db().stats().transactions.replays
    );
    let ok = report(&snapshot, &lake, &counters, produce_time, producer_writes)?;
    for p in [&producer, &consumer, &archiver] {
        p.db().shutdown().await;
    }
    if ok {
        Ok(())
    } else {
        Err("the counts do not match".into())
    }
}

/// The producer of one stream: sends a micro-batch at random times until the
/// deadline, and sends it again until it is acknowledged.
async fn run_stream(
    mut stream: Stream,
    id: u32,
    interval: Exp<f64>,
    max_clicks: u64,
    deadline: Instant,
    counters: Arc<Counters>,
) {
    let mut rng = StdRng::seed_from_u64(u64::from(id));
    loop {
        let wait = Duration::from_secs_f64(interval.sample(&mut rng));
        if Instant::now() + wait > deadline {
            return;
        }
        tokio::time::sleep(wait).await;
        for _ in 0..rng.random_range(1..=max_clicks) {
            let page = PAGES[rng.random_range(0..PAGES.len())].to_owned();
            stream.push(Click {
                ts_ms: now_ms(),
                page,
            });
        }
        while stream.has_unsent() {
            match stream.flush().await {
                Ok(Some(batch)) => {
                    let n = batch.clicks.len() as u64;
                    counters.clicks.fetch_add(n, Ordering::Relaxed);
                    counters.batches.fetch_add(1, Ordering::Relaxed);
                }
                Ok(None) => {}
                Err(e) => eprintln!("stream {id}: {e}, sending again"),
            }
        }
    }
}

/// The consumer: moves micro-batches to `staged`, and records the lag of each
/// click.
async fn run_consumer(pipeline: Pipeline, stop: Arc<AtomicBool>, counters: Arc<Counters>) {
    while !stop.load(Ordering::Relaxed) {
        match consume(&pipeline).await {
            Ok(taken) if !taken.is_empty() => {
                counters
                    .consumed
                    .fetch_add(taken.len() as u64, Ordering::Relaxed);
                let now = now_ms();
                let clicks = taken.iter().flat_map(|b| &b.clicks);
                let lags = clicks.map(|c| now.saturating_sub(c.ts_ms));
                counters.lags.lock().unwrap().extend(lags);
            }
            Ok(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            Err(e) => eprintln!("consumer: {e}"),
        }
    }
}

/// The archiver: moves micro-batches from `staged` to files. It writes full
/// files until the streams are done, and then the rest.
async fn run_archiver(archiver: Archiver, streams_done: Arc<AtomicBool>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        let step = if streams_done.load(Ordering::Relaxed) {
            archiver.flush().await
        } else {
            archiver.run_once().await
        };
        match step {
            Ok(0) => tokio::time::sleep(Duration::from_secs(1)).await,
            Ok(_) => {}
            Err(e) => eprintln!("archiver: {e}"),
        }
    }
}

/// Prints the progress every 5 s, with the lag of the clicks that the
/// consumer took in the last 5 s.
async fn run_status(start: Instant, stop: Arc<AtomicBool>, counters: Arc<Counters>) {
    let mut seen = 0;
    while !stop.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let mut recent: Vec<u64> = counters.lags.lock().unwrap()[seen..].to_vec();
        seen += recent.len();
        recent.sort_unstable();
        let p50 = recent.get(recent.len() / 2).copied().unwrap_or(0);
        println!(
            "[{:>3}s] micro-batches acknowledged {:>6}, consumed {:>6}, lag p50 {p50} ms",
            start.elapsed().as_secs(),
            counters.batches.load(Ordering::Relaxed),
            counters.consumed.load(Ordering::Relaxed),
        );
    }
}

/// Prints the counts, the lag, and the cost of a run. Returns `true` when each
/// acknowledged click is in the rollups and in the archive exactly once.
fn report(
    snapshot: &Snapshot,
    lake: &Lake,
    counters: &Counters,
    produce_time: Duration,
    producer_writes: u64,
) -> Result<bool, BoxError> {
    let clicks = counters.clicks.load(Ordering::Relaxed);
    let batches = counters.batches.load(Ordering::Relaxed);
    let mut archive = Vec::new();
    for file in &snapshot.files {
        archive.extend(lake.read(file)?);
    }
    let unique = archive
        .iter()
        .map(|(id, _)| id)
        .collect::<HashSet<_>>()
        .len() as u64;
    let rolled_up: u64 = snapshot.rollups.values().flat_map(|r| r.values()).sum();
    let mut lags = counters.lags.lock().unwrap().clone();
    lags.sort_unstable();
    let pct = |p: f64| {
        lags.get(((lags.len() as f64 - 1.0) * p) as usize)
            .copied()
            .unwrap_or(0)
    };

    println!(
        "clicks acknowledged:    {clicks} in {batches} micro-batches ({:.0} clicks/s)",
        clicks as f64 / produce_time.as_secs_f64()
    );
    println!("clicks in rollups:      {rolled_up}");
    println!(
        "clicks in the archive:  {} in {} files ({unique} unique)",
        archive.len(),
        snapshot.files.len()
    );
    println!(
        "click-to-rollup lag:    p50 {} ms, p99 {} ms",
        pct(0.5),
        pct(0.99)
    );
    println!(
        "producer writes:        {producer_writes} ({:.2} per micro-batch)",
        producer_writes as f64 / batches.max(1) as f64
    );
    let ok = clicks == rolled_up && clicks == archive.len() as u64 && clicks == unique;
    println!("exactly once:           {}", if ok { "yes" } else { "NO" });
    Ok(ok)
}

async fn open(backend: &Arc<dyn Backend>) -> Result<Pipeline, BoxError> {
    Ok(Pipeline::open(Database::open("clickstream", backend.clone()).await?).await?)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after the epoch")
        .as_millis() as u64
}
