# How to see what the engine does

Use the permanent events and probes of the engine before you add temporary
prints or counters. The events show the order of the protocol steps, which
helps you find correctness bugs. The probes show where the time goes, which
helps you investigate performance.

## Log the events of a test, a simulation run, or perfbench

Set `RUST_LOG` with the
[`EnvFilter` syntax](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html).
The integration tests, the simulation harness, and perfbench install a
subscriber when it is set.

```console
RUST_LOG=glassdb::backend=debug,glassdb::coord=debug \
  RUSTFLAGS="--cfg sim --cfg tokio_unstable" \
  cargo test --profile sim-test -p glassdb --test sim \
  --features glassdb-storage/sim,glassdb/sim \
  serializability_holds_under_faults -- --nocapture
```

Each line starts with the model time in seconds. In a simulation build, this
is the virtual time since the start of the run. In other builds, it is the
model time since the first test or cell of the process started the log. The
thread name follows the level. In a simulation test or a single-thread
`cargo test`, it is the name of the test. A multi-thread test logs from the
`tokio-runtime-worker` threads. The test harness captures the lines, so a test
shows them only when it fails, or with `--nocapture`.

With `--time=virtual`, perfbench runs the cells in child processes and shows
their log only when a chain of cells ends. To see the log as the cells run,
add `--jobs=1`.

To replay one seed of a sweep, set `GLASSDB_PCT_SEED_START` and
`GLASSDB_PCT_SEEDS` as [the DST guide](testing-dst.md) tells. The
`glassdb::sim` target logs the seed at the start of each run.

The targets:

| Target | Events |
| --- | --- |
| `glassdb::backend` | Each backend operation of a database instance, with its path, revisions, result, and duration. The simulation harness names the instances of a run `i0`, `i1`, and so on. Perfbench numbers the instances in the order that the process opens them, across all of its cells. |
| `glassdb::tx` | The end of each commit or validation pass, with the transaction ID, the renewals, and the outcome. |
| `glassdb::lock` | Each wound and each wait for a lock holder, with both transaction IDs and the final status of the holder. |
| `glassdb::monitor` | The end of a commit record write, a commit without a record, and the end of an owner abort. |
| `glassdb::coord` | Each CAS of a leaf coordinator round and its result, each lost CAS and its cause, and each round that used all of its CAS attempts. |
| `glassdb::snapshot` | A failed renewal, or a failed end, of a snapshot of a stale view. |
| `glassdb::restructurer`, `glassdb::write_back`, `glassdb::dedup` | Splits and merges, deferred write-backs, and deduplication breadcrumbs. |

Without `RUST_LOG`, the process has no subscriber, and an event site costs one
check of an atomic. `glassdb::backend` events are written only through a
`BackendLogger`, which the harnesses add only when the target is enabled.

## Measure the phases of a perfbench cell

Build perfbench with the `probe` feature:

```console
cargo run --release -p glassdb-bench-scale --bin perfbench --features probe -- \
  --backend=memory --delays=s3 --time=virtual --latency-jitter=false --runs=1 \
  --experiment=hack/perf/experiments/rmw-shared-leaf-counters.toml \
  --output=/tmp/probes.json
```

Each cell of the result then has a `probes` section. It gives, for each probe
name, the count of events or phases and their total model time in
milliseconds (`totalMs`). The values cover the measurement and the drain of
its transactions. Probes that counted nothing are not in the section.

The prefix of a probe name tells its area: `coord.` for the leaf coordinator,
`lock.` for the locker, `tx.` for the commit passes, `mark.` for the instant
marks on leaves, `cut.` for the cut point of read-only transactions,
`snapshot.` for the snapshots of stale views, and `gc.` for garbage collection.
Phases overlap across workers, so their totals do not add up to the latency of
a transaction. The names are not a stable interface.

Do not use a run with probes as a throughput baseline. Their atomics change
the scheduling of the multi-threaded runtime.

## Add a probe or an event

To add a probe, use the macros of `glassdb_concurr::probe`:

```rust
use glassdb_concurr::probe;

probe::count!("coord.exhausted");
let _phase = probe::time!("coord.load");
```

Without the `probe` feature, the macros expand to nothing. A phase timer uses
`rt::Instant`, so it measures model time.

To add an event, use `tracing::debug!` with one of the targets above, or with
a new `glassdb::` target. Add events at the granularity of a transaction pass,
a round, or a backend operation, not of a key or a cache lookup. Then add the
new target to the table in this guide.

Keep a probe or an event when it answers a question that an investigation
asked. Remove a temporary one before you commit.
