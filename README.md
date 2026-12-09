# GlassDB (Rust)

[<img alt="crates.io" src="https://img.shields.io/crates/v/glassdb.svg?style=for-the-badge&color=fc8d62&logo=rust" height="20">](https://crates.io/crates/glassdb)
[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-glassdb-66c2a5?style=for-the-badge&labelColor=555555&logo=docs.rs" height="20">](https://docs.rs/glassdb)
[<img alt="build status" src="https://img.shields.io/github/actions/workflow/status/mbrt/glassdb-rs/build.yml?style=for-the-badge" height="20">](https://github.com/mbrt/glassdb-rs/actions?query=branch%3Amain)

GlassDB is a pure Rust key/value store on top of object storage (Amazon S3 or
Google Cloud Storage) that is _stateless_ and supports _ACID transactions_.
Clients import GlassDB as a library and don't need to deploy, nor depend on any
additional services. Everything is built on top of object storage.

This project started as the Rust implementation of the original [Go
project](https://github.com/mbrt/glassdb). The commit protocol and on-disk
format evolved past the original and is no longer compatible.

The interface is inspired by [BoltDB](https://github.com/boltdb/bolt) and
Apple's [FoundationDB](https://github.com/apple/foundationdb).

## Status

> [!WARNING]
> This is still alpha software.

- Runtime: async, built on `tokio`.
- Backends: in-memory (`glassdb::backend::memory`), Amazon S3
  (`glassdb-backend-s3`, behind the `s3` feature), and Google Cloud Storage
  (`glassdb-backend-gcs`, behind the `gcs` feature).

Transactions _should_ be working correctly and performance could definitely
improve. Interfaces and file formats are _not_ stable and can still change at
any point.

For a deep dive into the internals, see the [architecture
doc](docs/architecture.md) and an earlier (now outdated)
[overview](https://blog.mbrt.dev/posts/transactional-object-storage).

We support both [Google GCS](https://cloud.google.com/storage/) and [Amazon
S3](https://aws.amazon.com/s3/). Adding [Azure Blob
Storage](https://azure.microsoft.com/en-us/products/storage/blobs/) should be
very easy.

## Quick start

```rust
use std::time::Duration;

use glassdb::Database;
use glassdb::backend::memory::MemoryBackend;

#[tokio::main]
async fn main() -> Result<(), glassdb::Error> {
    let db = Database::open("example", MemoryBackend::new()).await?;

    let users = db.create_collection_if_absent("users").await?;

    // Single-key helpers run in their own transaction.
    users.write(b"alice", b"hello").await?;
    let v = users.read(b"alice").await?.expect("alice exists");
    assert_eq!(v, b"hello");

    // Multi-key serializable transaction with automatic body replays after an
    // invalidated read.
    // `tx` is an owned handle.
    let users = &users;
    db.tx(|tx| async move {
        let cur = tx
            .read(users, b"counter")
            .await?
            .unwrap_or_else(|| b"0".to_vec());
        let next = String::from_utf8_lossy(&cur).parse::<i64>().unwrap_or(0) + 1;
        tx.write(users, b"counter", next.to_string().as_bytes())
    })
    .await?;

    // A read-only transaction through a stale view accepts data with bounded
    // staleness. It reads at one consistent point in time, and often needs no
    // request to object storage.
    let view = db.stale(Duration::from_secs(5));
    let v = view
        .read_tx(|tx| async move { tx.read(users, b"alice").await })
        .await?;
    assert_eq!(v.as_deref(), Some(&b"hello"[..]));

    // Collection lifecycle changes compose with key changes in the same transaction.
    let active = db
        .tx(|tx| async move {
            let root = tx.root_collection();
            let active = tx.create_collection(&root, b"active").await?;
            tx.write(&active, b"alice", b"enabled")?;
            Ok(active)
        })
        .await?;
    active.drop_collection().await?;

    db.shutdown().await;
    Ok(())
}
```

To bound how long a transaction may run, wrap it in `tokio::time::timeout`:
dropping the future is the cancellation mechanism (the commit protocol
recovers any in-flight state).

## Cloud backends

The S3 and GCS backends are gated behind cargo features so their heavy
dependencies are only pulled in when needed:

```toml
glassdb = { version = "0.1", features = ["s3", "gcs"] }
```

Both implement the same `Backend` trait and can be dropped into `Database::open`:

```rust,ignore
// Amazon S3 (feature = "s3"): construct an aws-sdk-s3 client, then:
let backend = glassdb::s3::S3Backend::new(s3_client, "my-bucket");

// Google Cloud Storage (feature = "gcs"): uses Application Default Credentials.
let backend = glassdb::gcs::GcsBackend::new("my-bucket");
```

Each cloud crate is tested against a pure-Rust in-process fake of its API (no
Docker or live credentials required), mirroring the original `gofakes3` /
fake-GCS test setup.

## Why

This project makes the following specific tradeoffs:

- Optimizes for rare conflicts between transactions (optimistic locking).
- Readers are rarely blocked.
- Database instances are completely stateless and ephemeral. For example, they
  can be scaled down to zero. We avoid explicit coordination between database
  instances (e.g. there's no need for consensus messages).
- Requires access to object storage (the lowest latency the better) with
  requests preconditions (both Google GCS and AWS S3 meet the requirements).
- Assumes that, when transactions race each other, it's better to be slow than
  to be incorrect.
- High throughput is better than low latency.
- Allows stale reads if explicitly requested, but defaults to strong consistency
  in all cases.
- Small key-value records are the target workload (<=1 KiB), but larger values
  work as well, depending on transaction size.

GlassDB makes sense in contexts where there are many writers that rarely write
to the same keys or reads are more frequent than writes.

Why rewrite in Rust? Because having proper [DST
tests](#deterministic-simulated-time-in-tests) was proven impossible, and I
found that to be a deal-breaker for a stable database project. With LLM-powered
translation (and lots of review time), I found the porting appealing.

### Example 1: User settings

One example could be storing user settings. Every key is
dedicated to one user and the value contains all the settings. This way we can
update each user independently (and scale horizontally). In the rare case where
two updates for the same user arrive concurrently, we _don't_ produce an
inconsistent result but replay the transaction body.

### Example 2: Low frequency updates

The application serves low traffic (e.g. one query per minute). What are the
choices today?

- Single machine / VM mostly idle.
- "Serverless" function with a managed database (for example Google Cloud Run +
  Cloud SQL, or fly.io).

Neither seem cost effective in the scenario. We are talking about $10 a month,
which is not huge, but can we do better?

Yes. With GlassDB you only pay for each query and long term storage. In the case
of S3 Standard in `us-east-1` (as of November 2026) we are talking about:

- $0.023 per GB per month
- $0.05 per 10k write / list ops
- $0.004 per 10k read ops

A read-modify-write transaction of one key with a warm cache makes one write
request. At a rate of one write per minute this would be around $0.22 a month,
plus storage. Less usage? Even less money.

### Example 3: Analytics

Data ingestion can usually be done in parallel and designed in such a way that
different processes write independently.

A compaction process can run in parallel to the ingestion, bringing the data in
a shape better suited for the query layer.

Compaction and ingestion are mostly independent, but we must make sure to be
robust to crashes and restarts (avoiding e.g. double-counting or event
duplicates). This can be ensured with transactions provided by GlassDB. If most
transactions don't conflict with each other, the throughput will scale mostly
linearly (See [Performance](#performance)).

Two examples build this for click streams, with real-time rollups and an
archive. Both count each click exactly once.

[`examples/clickstream-basic`](examples/clickstream-basic) is the short one,
with three write transactions:

- A producer writes each micro-batch of clicks into the collection `hot`.
- The consumer moves micro-batches from `hot` to `staged`, and adds their
  clicks to the rollups, in one transaction.
- The archiver waits until 2,000 micro-batches are in `staged`, and writes
  them to one file, outside any transaction. Then one transaction deletes them
  from `staged`, and adds the file to the manifest. When the streams stop, the
  archiver writes the micro-batches that remain to one smaller file.

```bash
cargo run --release -p glassdb-example-clickstream-basic -- --streams 100 --seconds 90
```

[`examples/clickstream`](examples/clickstream) does the same at a high load,
with a Parquet archive. Its design gives each piece of data one writer, and
keeps the data that changes small:

- Each producer instance writes micro-batches only into its own collections,
  one for each minute, in segments of 1 s. When a segment's second ends and
  all its micro-batches are acknowledged, the producer closes the segment, and
  the segment does not change again.
- A consumer reads closed segments in read-only transactions, so it never
  writes the data of a producer. Then one transaction adds the clicks to the
  rollups and moves the progress of the producer, so each click counts once.
  Consumers that race for the same segments conflict only on that progress key.
- The archiver writes 3,000 consumed micro-batches at a time to a Parquet
  file, outside any transaction. Then one transaction adds the file to the
  manifest. At the end of a minute, the archiver writes the micro-batches that
  remain to a smaller file, and drops the collection of that minute.
- The compactor merges small files of the manifest into one larger file. Then
  one transaction replaces the small files with the larger one in the
  manifest.
- A click that a producer sends again after a crash keeps its ID. The consumer
  and the archiver skip copies of an ID that they took already.

```bash
cargo run --release -p glassdb-example-clickstream -- --seconds 90
```

Both demos run on an in-memory backend with the S3 latency model, and send
clicks for 90 s. Each stream sends a micro-batch every 10 s on average. The
basic demo has one producer instance and one consumer. The `clickstream` demo
has 4 producer instances and 4 consumers.

| | Basic, 100 streams | Basic, 10,000 streams | `clickstream`, 10,000 streams |
|---|---|---|---|
| Micro-batches acknowledged | 863 | 86,629 | 86,050 to 86,091 |
| Click-to-rollup lag, p50 and p99 | 0.37 s and 1.7 s | Grows without bound | 1.7 to 1.8 s, and 2.7 to 3.1 s |
| Producer writes to object storage for each micro-batch | 1.74 | Not measured: the run did not finish | 1.22 to 1.37 |
| Archive files | 1, of 8,781 clicks | Not measured: the run did not finish | 8 to 10, of 90,000 to 113,000 clicks on average |

The `clickstream` numbers are from five runs.

At 10,000 streams, the basic consumer took about 70 micro-batches per second,
against about 960 that the producer sent. When the streams stopped, it had
taken 5,200 of 86,629, and 120 s later it had taken 14,400. The `clickstream`
example changes these things:

- The basic consumer scans `hot` while the producer adds keys to it, so the
  validation of the scan fails often, and the transaction runs again. At 100
  streams, it ran again 318 times. A `clickstream` consumer reads only closed
  segments, which do not change.
- In the basic example, the producer and the consumer write the same leaves
  of `hot`. A `clickstream` producer instance is the only writer of its
  collections.
- The basic example has one consumer. `clickstream` consumers share the
  producers, and take over the segments of a consumer that falls behind.
- A large read in `clickstream` is a read-only transaction that reads only
  data that does not change. A key that other transactions write is read in a
  small transaction.

## Performance

We are bound by the latency of object storage. These are the latencies of single
requests to S3 Standard from an EC2 instance in the same region
(`eu-central-1`), measured with `backendbench` for 60 s each ([raw
output](hack/aws-bench/out/backendbench.md), [how to
run](hack/aws-bench/README.md)):

| Operation                  | Size     | Mean (ms) | p50 (ms) | p90 (ms) | p99 (ms) |
| -------------------------- | -------- | --------- | -------- | -------- | -------- |
| Read                       | 1 KiB    | 23.6      | 23.2     | 29.8     | 35.4     |
| Read                       | 16 KiB   | 24.0      | 24.0     | 30.0     | 36.4     |
| Read                       | 256 KiB  | 28.6      | 29.4     | 34.4     | 40.7     |
| Read                       | 1 MiB    | 32.6      | 31.5     | 39.7     | 48.9     |
| Read unchanged             | 1 KiB    | 10.1      | 9.5      | 11.8     | 27.5     |
| Write                      | 1 KiB    | 41.2      | 40.4     | 45.3     | 67.8     |
| Write                      | 16 KiB   | 41.9      | 41.1     | 46.5     | 66.4     |
| Write                      | 256 KiB  | 46.6      | 44.9     | 51.1     | 107.3    |
| Write                      | 1 MiB    | 50.0      | 49.0     | 55.7     | 74.9     |
| Write precondition failure | 1 KiB    | 21.9      | 21.3     | 25.3     | 41.5     |
| List                       | 10 paths | 15.6      | 15.2     | 18.0     | 30.7     |

All writes are conditional. A read of an unchanged object is a conditional read
that returns no body. The sizes match the objects that GlassDB writes with the
default settings: a leaf with one value at the inline limit or a small
transaction record (1 KiB), a leaf that is full at its inline limit (16 KiB), a
leaf at its split size (256 KiB), and a transaction record with the largest
value (1 MiB).

This is a lot slower than most databases, but still has a few advantages:

1. Throughput: we can leverage object storage scalability by reading and writing
   many objects in parallel. In this way we can perform many transactions per
   second (scale linearly). We would only be limited by bandwidth and by the
   request rate of each prefix (see [S3 performance
   guidelines](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)).

1. Size scalability: object storage scales to petabytes and probably more, as
   cloud providers keep working on making them faster and more scalable.

The benchmarks below run in `perfbench`, against an in-memory backend that
simulates the latency and the request-rate limits of S3. Each `Database`
instance has the CPU of a host of its own, so the numbers show what the protocol
and the storage latency allow, not the limits of one machine.
[hack/perf/README.md](hack/perf/README.md) has the commands.

The first benchmark uses 20,000 keys per collection. It runs single-key and
10-key read-only and read-modify-write transaction shapes together. It varies
each shape from 1 through 200 workers and opens up to five `Database` instances,
each with an independent collection.

### Throughput

GlassDB throughput scales mostly linearly with the number of concurrent
workers:

![](docs/img/tx-throughput.png)

Median throughput increases almost linearly for all shapes, although more slowly
for multi-key read-write transactions. With 200 workers per shape (800 workers
in total), the four shapes together reach about 29,000 transactions per second.

### Latency

Latency rises slowly as concurrency increases:
![](docs/img/tx-latency.png)

At the same time, the commits of an instance share backend writes. The p50-p90
bands show the growth of the tail latency.

### Conflicts

Following from the optimistic concurrency design, GlassDB transaction throughput
and latency are affected by conflicts. While undesirable, this is the expected
trade-off we're making, for scalability of the low conflict case.

The benchmark below shows the effects of increasing the probability of conflicts
between transactions, while varying the number of keys updated in each
transaction and the number of database instances.

![](docs/img/conflict-throughput.png)

![](docs/img/conflict-latency.png)

A transaction that loses a conflict replays its body, so throughput falls and
tail latency grows as the probability goes up. Transactions of more keys are hit
sooner, because they have more keys to conflict on.

A single instance batches the commits of its workers into shared rounds, so it
conflicts less than five instances with the same workers. This shows how
conflicts within the same database instance are handled better than across
instances, especially at moderate level of conflicts.

There's no solution to high conflict rates, as [Two-Phase
Commit](https://en.wikipedia.org/wiki/Two-phase_commit_protocol) is notorious
for thrashing under high contention.

### Stale read-only transactions

A read-only transaction through a stale view (see the [quick
start](#quick-start)) reads at one consistent point in time, which is not older
than the bound of the view. When the local cache has that available, the
transaction needs no request to object storage.

A view orders the transactions that run through it: a transaction never misses
a write that an earlier one saw. This order has a cost, so there are two ways to
use views:

- An independent view is new for each transaction:
  `db.stale(bound).read_tx(...)`. Its transactions are not ordered with each
  other.
- An ordered view is one view that the caller keeps for many transactions.

The benchmark below reads 1 or 10 keys in each transaction, with `Database::tx`,
an independent view, or an ordered view, all with a bound of 5 s.
Read-modify-write transactions from 1 to 200 workers provide background changes
on the same keys. Each transaction picks one of 5 collections:

![](docs/img/stale-latency.png)

- Both kinds of view read from the cache almost always, at any load. A read with
  `Database::tx` checks its keys with object storage.
- Under writes, a few view transactions wait for a check of a changed state.
- An ordered view waits more often than an independent one, because each of its
  transactions must see state not older than the preceding ones.

## Development

```bash
cargo build --workspace
make test       # format checks, linting, ordinary tests, and simulation tests
make test-bench # benchmark tests and Python CI comparison-tool tests
```

Performance CI runs `make test-bench` before building and measuring the
comparison. Run it locally for changes to benchmarks or CI comparison tools.

Updating `glassdb-proto` protos require the Protocol Buffers compiler
(`protoc`).

### Deterministic simulated time in tests

GlassDB tests the implementation under deterministic time and scheduling,
inspired by FoundationDB. PCT sweeps run written and generated workloads under
many schedules, and each failure reproduces from its seed. To run a deeper
sweep, set `GLASSDB_PCT_SEEDS`, for example `GLASSDB_PCT_SEEDS=49152 make
test-sim`. See [testing-dst](docs/guides/testing-dst.md) for more details.

## Design notes

See [architecture.md](docs/architecture.md) for the design decisions behind the
implementation, including the concurrency model, time and determinism, error
handling, and persistent encodings.
