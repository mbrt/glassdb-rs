//! Loads an order-entry database, runs the mix of the five transactions on
//! simulated object storage, and checks the consistency conditions.
//!
//! ```text
//! cargo run --release -p glassdb-example-tpcc -- --seconds 60
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use glassdb::memory::MemoryBackend;
use glassdb::middleware::{DelayBackend, s3_delays};
use glassdb::{Backend, Database, Stats};
use glassdb_example_tpcc::driver::{self, Tally};
use glassdb_example_tpcc::input::{Kind, NuRand, Terminal};
use glassdb_example_tpcc::schema::Tables;
use glassdb_example_tpcc::{Config, check, load};
use rand::SeedableRng;
use rand::rngs::StdRng;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(about = "An order-entry workload with the TPC-C schema and transactions")]
struct Args {
    /// Number of warehouses. Each has its own database instance, as an
    /// application server would.
    #[arg(long, default_value_t = 1)]
    warehouses: u16,
    /// Terminals of each warehouse. Each runs one transaction at a time,
    /// without think time.
    #[arg(long, default_value_t = 10)]
    terminals: u64,
    /// How long the terminals run, in seconds.
    #[arg(long, default_value_t = 60)]
    seconds: u64,
    /// Keys of the year-to-date amount of each warehouse.
    #[arg(long, default_value_t = 1)]
    ytd_shards: u16,
    /// Use the table sizes of the specification (100,000 items and 3,000
    /// customers for each district) instead of small tables (1,000 items and
    /// 60 customers for each district). The load of these sizes fails today.
    #[arg(long)]
    spec: bool,
    /// Use storage without latency instead of the S3 latency model.
    #[arg(long)]
    no_latency: bool,
    /// The seed of the random values.
    #[arg(long, default_value_t = 1)]
    seed: u64,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = Args::parse();
    let config = Config {
        ytd_shards: args.ytd_shards.max(1),
        ..if args.spec {
            Config::spec(args.warehouses)
        } else {
            Config::small(args.warehouses)
        }
    };
    let memory = Arc::new(MemoryBackend::new());
    let backend: Arc<dyn Backend> = if args.no_latency {
        memory
    } else {
        Arc::new(DelayBackend::new(memory, s3_delays())?)
    };
    let nurand = NuRand::new(&mut StdRng::seed_from_u64(args.seed));

    let loader = Database::open("tpcc", backend.clone()).await?;
    let tables = Tables::open(&loader).await?;
    let start = Instant::now();
    load::load(&loader, &tables, &config, nurand, args.seed).await?;
    println!("load: {:.1} s", start.elapsed().as_secs_f64());

    let mut instances = Vec::new();
    for _ in 0..config.warehouses {
        let db = Database::open("tpcc", backend.clone()).await?;
        let tables = Tables::open(&db).await?;
        instances.push((db, tables));
    }
    let before: Vec<Stats> = instances.iter().map(|(db, _)| db.stats()).collect();
    let run = Instant::now();
    let deadline = run + Duration::from_secs(args.seconds);
    let mut tasks = Vec::new();
    for (w, (db, tables)) in (1..).zip(&instances) {
        for t in 0..args.terminals {
            let rng = StdRng::seed_from_u64(args.seed ^ (u64::from(w) << 32 | t));
            let terminal = Terminal::new(rng, nurand, config, w);
            let (db, tables) = (db.clone(), tables.clone());
            tasks.push(tokio::spawn(async move {
                driver::run(&db, &tables, terminal, || Instant::now() < deadline).await
            }));
        }
    }
    let mut tally = Tally::default();
    for task in tasks {
        tally.merge(task.await?);
    }
    // The terminals finish the transactions that they started before the
    // deadline, so the run takes longer than `--seconds`.
    let minutes = run.elapsed().as_secs_f64() / 60.0;
    let mut stats = Stats::default();
    for ((db, _), before) in instances.iter().zip(&before) {
        stats += db.stats() - *before;
    }
    report(minutes, &tally, &stats);

    let violations = check::check(&loader, &tables, &config).await?;
    for (db, _) in &instances {
        db.shutdown().await;
    }
    loader.shutdown().await;
    if violations.is_empty() {
        println!("consistency conditions 1-4: ok");
        Ok(())
    } else {
        for violation in &violations {
            println!("violation: {violation:?}");
        }
        Err("the consistency conditions do not hold".into())
    }
}

fn report(minutes: f64, tally: &Tally, stats: &Stats) {
    let completed: u64 = tally.kinds.values().map(|kind| kind.completed).sum();
    println!(
        "{:<13} {:>8} {:>6} {:>9} {:>9} {:>9} {:>7}",
        "transaction", "done", "share", "p50 ms", "p90 ms", "p99 ms", "errors"
    );
    for kind in Kind::ALL {
        let Some(entry) = tally.kinds.get(&kind) else {
            continue;
        };
        let mut latencies = entry.latencies.clone();
        latencies.sort_unstable();
        let errors: u64 = entry.errors.values().sum();
        println!(
            "{:<13} {:>8} {:>5.1}% {:>9.0} {:>9.0} {:>9.0} {:>7}",
            kind.name(),
            entry.completed,
            100.0 * entry.completed as f64 / completed.max(1) as f64,
            percentile(&latencies, 0.50),
            percentile(&latencies, 0.90),
            percentile(&latencies, 0.99),
            errors,
        );
        for (error, count) in &entry.errors {
            println!("  {error}: {count}");
        }
    }
    let new_orders = tally
        .kinds
        .get(&Kind::NewOrder)
        .map_or(0, |entry| entry.completed - entry.rolled_back);
    println!("new orders per minute: {:.0}", new_orders as f64 / minutes);
    let tx = stats.transactions.completed.max(1) as f64;
    println!(
        "per transaction: {:.2} body replays, {:.1} backend reads, {:.1} backend writes",
        stats.transactions.replays as f64 / tx,
        stats.backend.reads as f64 / tx,
        stats.backend.writes as f64 / tx,
    );
}

/// Returns the latency at `quantile` of `sorted`, in milliseconds.
fn percentile(sorted: &[Duration], quantile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() - 1) as f64 * quantile).round() as usize;
    sorted[index].as_secs_f64() * 1000.0
}
