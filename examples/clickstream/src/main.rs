//! Runs the click-stream pipeline on simulated object storage, and reports the
//! lag, the request cost, and the counts.
//!
//! ```text
//! cargo run --release -p glassdb-example-clickstream -- --streams 10000
//! ```

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use glassdb::memory::MemoryBackend;
use glassdb::middleware::{DelayBackend, s3_delays};
use glassdb::{Backend, BackendStats, Database, TransactionLimits};
use glassdb_example_clickstream::{
    Archiver, BoxError, Click, Compactor, Consumer, Lake, Pipeline, Producer, Rollups, Snapshot,
    Stream, minute,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rand_distr::{Distribution, Exp};
use tokio::task::JoinHandle;

#[derive(Parser)]
#[command(about = "Many click streams with exactly-once real-time rollups and a Parquet archive")]
struct Args {
    /// Number of streams.
    #[arg(long, default_value_t = 10_000)]
    streams: u32,
    /// Number of producer database instances. Each owns a contiguous range of
    /// streams and its own collections.
    #[arg(long, default_value_t = 4)]
    producers: u32,
    /// Number of consumers. Each has home producers, and takes the segments of
    /// other producers that fall behind.
    #[arg(long, default_value_t = 4)]
    consumers: u32,
    /// How long the producers send clicks, in seconds.
    #[arg(long, default_value_t = 30)]
    seconds: u64,
    /// Mean time between two micro-batches of one stream, in seconds.
    #[arg(long, default_value_t = 10.0)]
    interval: f64,
    /// Maximum number of clicks in a micro-batch.
    #[arg(long, default_value_t = 20)]
    max_clicks: u64,
    /// Use storage without latency instead of the S3 latency model.
    #[arg(long)]
    no_latency: bool,
    /// Print the full statistics of one producer instance and of the consumer
    /// instance.
    #[arg(long)]
    stats: bool,
    /// Directory of the Parquet files. Defaults to a new temporary directory.
    #[arg(long)]
    lake: Option<PathBuf>,
}

const PAGES: [&str; 8] = [
    "/",
    "/blog",
    "/cart",
    "/checkout",
    "/docs",
    "/login",
    "/pricing",
    "/search",
];

/// The staleness bound of the queries over the whole pipeline.
const QUERY_STALENESS: Duration = Duration::from_secs(5);

/// How long the compactor keeps a file that a merged file replaced, so that
/// the queries still find it.
const KEEP_REPLACED: Duration = Duration::from_secs(30);

/// What the producers and the consumers measure while they run.
#[derive(Default)]
struct Counters {
    /// Acknowledged clicks.
    clicks: AtomicU64,
    /// Acknowledged micro-batches.
    batches: AtomicU64,
    /// The lag from a click to the rollups, in milliseconds, of each click.
    lags: Mutex<Vec<u64>>,
}

/// The database instances of the demo. Each component has its own, as
/// separate processes would.
struct Instances {
    producers: Vec<Pipeline>,
    consumer: Pipeline,
    archiver: Pipeline,
    compactor: Pipeline,
    dashboard: Pipeline,
    queries: Pipeline,
}

impl Instances {
    async fn open(backend: &Arc<dyn Backend>, producers: u32) -> Result<Self, BoxError> {
        let mut pipelines = Vec::new();
        for _ in 0..producers {
            pipelines.push(open(backend).await?);
        }
        Ok(Self {
            producers: pipelines,
            consumer: open(backend).await?,
            archiver: open(backend).await?,
            compactor: open(backend).await?,
            dashboard: open(backend).await?,
            queries: open_for_queries(backend).await?,
        })
    }

    async fn shutdown(&self) {
        for p in self.producers.iter().chain([
            &self.consumer,
            &self.archiver,
            &self.compactor,
            &self.dashboard,
            &self.queries,
        ]) {
            p.db().shutdown().await;
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = Args::parse();
    let memory = Arc::new(MemoryBackend::new());
    let backend: Arc<dyn Backend> = if args.no_latency {
        memory
    } else {
        Arc::new(DelayBackend::new(memory, s3_delays())?)
    };
    let lake_dir = args.lake.clone().unwrap_or_else(|| {
        std::env::temp_dir().join(format!("glassdb-clickstream-{}", std::process::id()))
    });
    let lake = Lake::new(&lake_dir)?;
    let dbs = Instances::open(&backend, args.producers).await?;
    let mut producers = Vec::new();
    for (id, pipeline) in (0..).zip(&dbs.producers) {
        producers.push(Producer::open(pipeline.clone(), id).await?);
    }

    let counters = Arc::new(Counters::default());
    let stop = Arc::new(AtomicBool::new(false));
    let streams_done = Arc::new(AtomicBool::new(false));
    let start = Instant::now();
    let deadline = start + Duration::from_secs(args.seconds);

    let streams = spawn_streams(&args, &producers, deadline, &counters);
    let closers: Vec<_> = producers
        .iter()
        .map(|p| tokio::spawn(run_closer(p.clone(), streams_done.clone())))
        .collect();
    let mut workers: Vec<_> = (0..args.consumers)
        .map(|id| {
            let consumer = Consumer::new(dbs.consumer.clone(), id, args.consumers);
            let tick = dbs.consumer.timing().segment / 10;
            tokio::spawn(run_consumer(consumer, tick, stop.clone(), counters.clone()))
        })
        .collect();
    let archiver = Archiver::new(dbs.archiver.clone(), lake.clone());
    workers.push(tokio::spawn(run_archiver(archiver, stop.clone())));
    let compactor = Compactor::new(dbs.compactor.clone(), lake.clone(), KEEP_REPLACED);
    workers.push(tokio::spawn(run_compactor(compactor, stop.clone())));
    let dashboard = tokio::spawn(run_dashboard(dbs.dashboard.clone(), stop.clone()));

    let queries = tokio::spawn(run_queries(
        dbs.queries.clone(),
        lake.clone(),
        streams_done.clone(),
    ));

    for task in streams {
        task.await?;
    }
    let produce_time = start.elapsed();
    streams_done.store(true, Ordering::Relaxed);
    for task in closers {
        task.await?;
    }
    let producer_stats = backend_stats(&dbs.producers);
    let consumer_stats_live = dbs.consumer.db().stats().backend;

    // Let the consumers and the archiver drain, then check the counts.
    while !dbs.archiver.is_drained().await? {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let latest = dbs.archiver.db().stale(Duration::ZERO);
    let snapshot = dbs.archiver.snapshot(&latest, &lake).await?;
    stop.store(true, Ordering::Relaxed);
    for task in workers {
        task.await?;
    }
    let (refreshes, dashboard_requests) = dashboard.await?;
    let queries = queries.await?;

    let report = Report {
        args: &args,
        dbs: &dbs,
        counters: &counters,
        produce_time,
        producer_stats,
        consumer_stats_live,
        refreshes,
        dashboard_requests,
        queries,
        lake_dir: &lake_dir,
    };
    let ok = report.print(&snapshot);
    dbs.shutdown().await;
    if ok {
        Ok(())
    } else {
        Err("the counts do not match".into())
    }
}

/// Starts one task for each stream. Each producer instance owns a contiguous
/// range of streams.
fn spawn_streams(
    args: &Args,
    producers: &[Producer],
    deadline: Instant,
    counters: &Arc<Counters>,
) -> Vec<JoinHandle<()>> {
    let per_producer = args.streams.div_ceil(args.producers);
    let traffic = Traffic {
        interval: Exp::new(1.0 / args.interval).expect("the interval is positive"),
        max_clicks: args.max_clicks,
        deadline,
    };
    (0..args.streams)
        .map(|id| {
            let stream = Stream::new(producers[(id / per_producer) as usize].clone(), id);
            tokio::spawn(run_stream(stream, traffic, counters.clone()))
        })
        .collect()
}

/// How a stream sends its clicks.
#[derive(Clone, Copy)]
struct Traffic {
    /// The time between two micro-batches, in seconds.
    interval: Exp<f64>,
    max_clicks: u64,
    deadline: Instant,
}

/// Sends a micro-batch at random times until the deadline, and sends it again
/// until it is acknowledged.
async fn run_stream(mut stream: Stream, traffic: Traffic, counters: Arc<Counters>) {
    let mut rng = StdRng::seed_from_u64(u64::from(stream.id()));
    loop {
        let wait = Duration::from_secs_f64(traffic.interval.sample(&mut rng));
        if Instant::now() + wait > traffic.deadline {
            return;
        }
        tokio::time::sleep(wait).await;
        for _ in 0..rng.random_range(1..=traffic.max_clicks) {
            stream.push(Click {
                ts_ms: now_ms(),
                page: PAGES[rng.random_range(0..PAGES.len())].to_owned(),
            });
        }
        while stream.has_unsent() {
            match stream.flush().await {
                Ok(Some(batch)) => {
                    counters
                        .clicks
                        .fetch_add(batch.clicks.len() as u64, Ordering::Relaxed);
                    counters.batches.fetch_add(1, Ordering::Relaxed);
                }
                Ok(None) => {}
                Err(e) => {
                    eprintln!("stream {}: {e}, sending again", stream.id());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

/// Closes the segments of a producer ten times a segment, and closes the rest
/// of its epoch when all its streams are done.
async fn run_closer(producer: Producer, streams_done: Arc<AtomicBool>) {
    while !streams_done.load(Ordering::Relaxed) {
        if let Err(e) = producer.close_segments().await {
            eprintln!("producer {}: {e}", producer.id());
        }
        tokio::time::sleep(producer.timing().segment / 10).await;
    }
    while let Err(e) = producer.finish().await {
        eprintln!("producer {}: {e}", producer.id());
        tokio::time::sleep(producer.timing().segment / 10).await;
    }
}

/// Takes closed segments, keeps the rollups up to date, and records the lag
/// of each click.
async fn run_consumer(
    consumer: Consumer,
    tick: Duration,
    stop: Arc<AtomicBool>,
    counters: Arc<Counters>,
) {
    while !stop.load(Ordering::Relaxed) {
        match consumer.poll().await {
            Ok(batches) if !batches.is_empty() => {
                let now = now_ms();
                let mut lags = counters.lags.lock().unwrap();
                lags.extend(
                    batches
                        .iter()
                        .flat_map(|b| &b.clicks)
                        .map(|c| now.saturating_sub(c.ts_ms)),
                );
            }
            Ok(_) => tokio::time::sleep(tick).await,
            Err(e) => {
                eprintln!("consumer: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Merges small archive files into larger ones, every few seconds.
async fn run_compactor(mut compactor: Compactor, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        match compactor.run_once().await {
            Ok(true) => {}
            Ok(false) => tokio::time::sleep(Duration::from_secs(5)).await,
            Err(e) => {
                eprintln!("compactor: {e}");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

/// Moves the consumed epochs to Parquet files.
async fn run_archiver(archiver: Archiver, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        match archiver.run_once().await {
            Ok(false) => tokio::time::sleep(Duration::from_secs(1)).await,
            Ok(true) => {}
            Err(e) => {
                eprintln!("archiver: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// Shows the clicks of the current and the previous minute every second, and
/// returns the refreshes and the requests to object storage that they made.
async fn run_dashboard(pipeline: Pipeline, stop: Arc<AtomicBool>) -> (u64, u64) {
    let (mut refreshes, mut requests) = (0u64, 0u64);
    let start = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let before = pipeline.db().stats().backend;
        let view = pipeline.db().stale(Duration::from_secs(1));
        let rollups = match pipeline
            .rollups(&view, minute(now_ms()).saturating_sub(1))
            .await
        {
            Ok(rollups) => rollups,
            Err(e) => {
                eprintln!("dashboard: {e}");
                continue;
            }
        };
        let used = pipeline.db().stats().backend - before;
        refreshes += 1;
        requests += used.reads + used.writes + used.lists;
        println!(
            "[{:>3}s] {}",
            start.elapsed().as_secs(),
            top_pages(&rollups)
        );
    }
    (refreshes, requests)
}

/// The queries over the whole pipeline that ran while the producers sent.
#[derive(Default)]
struct Queries {
    /// The latency of each query, in the order of the queries.
    latencies: Vec<Duration>,
    /// The queries whose rollups did not count each click of the query once.
    mismatches: u64,
    failures: u64,
}

/// Reads the whole pipeline every second, and checks each answer, until the
/// streams are done. All the queries use one stale view.
async fn run_queries(pipeline: Pipeline, lake: Lake, streams_done: Arc<AtomicBool>) -> Queries {
    let mut queries = Queries::default();
    let view = pipeline.db().stale(QUERY_STALENESS);
    let begun = Instant::now();
    while !streams_done.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let start = Instant::now();
        match pipeline.snapshot(&view, &lake).await {
            Ok(snapshot) => {
                let latency = start.elapsed();
                println!(
                    "[{:>3}s] whole pipeline: {} waiting micro-batches and {} files in {latency:.2?}",
                    begun.elapsed().as_secs(),
                    snapshot.consumed.len() + snapshot.pending.len(),
                    snapshot.files.len(),
                );
                queries.latencies.push(latency);
                let matches = tokio::task::spawn_blocking(move || counts_match(&snapshot));
                let matches = matches.await.expect("the check does not panic");
                queries.mismatches += u64::from(!matches);
            }
            Err(e) => {
                eprintln!("query: {e}");
                queries.failures += 1;
            }
        }
    }
    queries
}

/// Returns `true` when the rollups of `snapshot` count each click that the
/// consumers took exactly once.
fn counts_match(snapshot: &Snapshot) -> bool {
    let taken: HashSet<_> = snapshot
        .clicks()
        .into_iter()
        .map(|(id, _)| id)
        .filter(|id| id.seq <= snapshot.counted.get(id.stream))
        .collect();
    taken.len() as u64 == rolled_up(snapshot)
}

/// Returns the clicks that the rollups count.
fn rolled_up(snapshot: &Snapshot) -> u64 {
    snapshot.rollups.values().flat_map(|r| r.values()).sum()
}

/// The results of a run.
struct Report<'a> {
    args: &'a Args,
    dbs: &'a Instances,
    counters: &'a Counters,
    produce_time: Duration,
    producer_stats: BackendStats,
    consumer_stats_live: BackendStats,
    refreshes: u64,
    dashboard_requests: u64,
    queries: Queries,
    lake_dir: &'a std::path::Path,
}

impl Report<'_> {
    /// Prints the report, and returns `true` when each acknowledged click is
    /// in the rollups and in the archive exactly once.
    fn print(&self, snapshot: &Snapshot) -> bool {
        let clicks = self.counters.clicks.load(Ordering::Relaxed);
        let batches = self.counters.batches.load(Ordering::Relaxed);
        let archive = snapshot.clicks();
        let archived = archive.len() as u64;
        let unique = archive
            .iter()
            .map(|(id, _)| id)
            .collect::<HashSet<_>>()
            .len() as u64;
        let rolled_up = rolled_up(snapshot);
        let mut lags = self.counters.lags.lock().unwrap().clone();
        lags.sort_unstable();
        let pct = |p: f64| {
            lags.get(((lags.len() as f64 - 1.0) * p) as usize)
                .copied()
                .unwrap_or(0)
        };
        let producer_writes = self.producer_stats.writes;
        let live = &self.consumer_stats_live;

        println!();
        println!("streams:                {}", self.args.streams);
        println!(
            "clicks acknowledged:    {clicks} in {batches} micro-batches ({:.0} clicks/s)",
            clicks as f64 / self.produce_time.as_secs_f64()
        );
        println!("clicks in rollups:      {rolled_up}");
        println!(
            "clicks in the archive:  {archived} in {} files ({unique} unique, {} clicks per file)",
            snapshot.files.len(),
            archived / snapshot.files.len().max(1) as u64
        );
        println!(
            "click-to-rollup lag:    p50 {} ms, p99 {} ms",
            pct(0.5),
            pct(0.99)
        );
        println!(
            "producer writes:        {producer_writes} ({:.3} per click, {:.2} per micro-batch)",
            producer_writes as f64 / clicks.max(1) as f64,
            producer_writes as f64 / batches.max(1) as f64,
        );
        println!(
            "consumer requests:      {} reads, {} writes, {} lists (while producing)",
            live.reads, live.writes, live.lists
        );
        println!(
            "dashboard requests:     {:.2} per refresh ({} refreshes)",
            self.dashboard_requests as f64 / self.refreshes.max(1) as f64,
            self.refreshes
        );
        self.print_queries();
        println!(
            "replays:                producers {}, consumers {}, archiver {}",
            replays(&self.dbs.producers),
            self.dbs.consumer.db().stats().transactions.replays,
            self.dbs.archiver.db().stats().transactions.replays,
        );
        println!("lake:                   {}", self.lake_dir.display());
        if self.args.stats {
            println!(
                "producer 0 stats: {:#?}",
                self.dbs.producers[0].db().stats()
            );
            println!("consumer stats: {:#?}", self.dbs.consumer.db().stats());
            println!("dashboard stats: {:#?}", self.dbs.dashboard.db().stats());
        }
        // A click that is archived twice has two copies of one ID, so a loss
        // and a duplicate cannot cancel out in the counts.
        let ok = clicks == rolled_up
            && clicks == archived
            && archived == unique
            && self.queries.failures == 0
            && self.queries.mismatches == 0;
        println!("exactly once:           {}", if ok { "yes" } else { "NO" });
        ok
    }

    fn print_queries(&self) {
        let Some((first, later)) = self.queries.latencies.split_first() else {
            println!(
                "whole-pipeline queries: none finished while producing, {} failed",
                self.queries.failures
            );
            return;
        };
        let mut later = later.to_vec();
        later.sort_unstable();
        println!(
            "whole-pipeline queries: {} (first {first:.2?}, later median {:.2?} and worst {:.2?}), \
             {} failed, {} with wrong counts",
            self.queries.latencies.len(),
            later.get(later.len() / 2).copied().unwrap_or_default(),
            later.last().copied().unwrap_or_default(),
            self.queries.failures,
            self.queries.mismatches,
        );
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after the epoch")
        .as_millis() as u64
}

async fn open(backend: &Arc<dyn Backend>) -> Result<Pipeline, BoxError> {
    let db = Database::open("clickstream", backend.clone()).await?;
    Ok(Pipeline::open(db).await?)
}

/// Opens the instance of the queries, with an operation limit that covers the
/// micro-batches that wait for the archiver.
async fn open_for_queries(backend: &Arc<dyn Backend>) -> Result<Pipeline, BoxError> {
    let db = Database::builder("clickstream", backend.clone())
        .transaction_limits(TransactionLimits {
            max_operations: 100_000,
            ..TransactionLimits::default()
        })
        .open()
        .await?;
    Ok(Pipeline::open(db).await?)
}

fn backend_stats(pipelines: &[Pipeline]) -> BackendStats {
    let mut stats = BackendStats::default();
    for p in pipelines {
        stats += p.db().stats().backend;
    }
    stats
}

fn replays(pipelines: &[Pipeline]) -> u64 {
    pipelines
        .iter()
        .map(|p| p.db().stats().transactions.replays)
        .sum()
}

/// Formats the three pages with the most clicks.
fn top_pages(rollups: &Rollups) -> String {
    let mut totals = std::collections::BTreeMap::<&str, u64>::new();
    for rollup in rollups.values() {
        for (page, n) in rollup {
            *totals.entry(page).or_default() += n;
        }
    }
    let mut top: Vec<_> = totals.into_iter().collect();
    top.sort_by_key(|&(_, n)| std::cmp::Reverse(n));
    let total: u64 = top.iter().map(|(_, n)| n).sum();
    let top: Vec<String> = top
        .iter()
        .take(3)
        .map(|(p, n)| format!("{p} {n}"))
        .collect();
    format!(
        "clicks in the last 2 minutes: {total:>7}  top: {}",
        top.join(", ")
    )
}
