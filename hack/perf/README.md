# Performance tools (hack/perf)

Tools that plot, compare, and profile `perfbench` runs. `perfbench` and its
experiments are explained in
[crates/glassdb-bench-scale/README.md](../../crates/glassdb-bench-scale/README.md),
and the real-S3 runner in [hack/aws-bench/README.md](../aws-bench/README.md).
Manual experiments that use these tools are recorded in
[`investigations.md`](investigations.md).

| File | Purpose |
| --- | --- |
| `plot_results.py` | Plots result files: the canonical sweeps, single files, and overlays. |
| `compare.py` | Compares two directories of result files. |
| `compare_refs.sh` | Compares two revisions with the steps of the CI comparison. |
| `perfbench_results.py` | Reads the result files; the other tools use it. |
| `profile.sh` | Records a CPU flamegraph of one experiment. |
| `experiments/` | The experiment files, each for `--experiment`. [Experiments](#experiments) lists them and their tags. |
| `configs/` | Files that experiment files include. |

## Experiments

Each file in `hack/perf/experiments` is one experiment. Its `tags` classify
it, and `--tag` and `--exclude-tag` select experiments by them. A tag is a
label, or a `<topic>/<value>` pair. perfbench does not check them. The
repository uses these tags:

| Tag | Meaning |
| --- | --- |
| `ci/counters` | An experiment whose counters the CI comparison and `make bench` compare. It runs five times in virtual time without latency jitter, so its counters usually repeat. The comparison reports a counter only if the ranges of the runs of the two sides do not overlap. |
| `ci/timing` | An experiment whose latency the CI comparison and `make bench` compare. It runs 32 times in virtual time with latency jitter. |
| `ci/extended` | An experiment of `ci/timing` that the CI comparison and `make bench` run only on request, because it is expensive. [Comparing revisions](#comparing-revisions) tells how to request it. |
| `extra` | An experiment that is too slow for CI, but that runs on one host. |
| `cloud` | An experiment of real S3, in [`hack/aws-bench/experiments`](../aws-bench/README.md). It changes a local experiment of the same name for real S3. |
| `canonical` | An input of the [canonical plots](#plotting-results). |
| `area/<topic>` | The topic of the experiment: `read`, `inline`, `commit`, `contention`, `topology`, or `mixed` (the [mixed workloads](#mixed-workloads)). |

Each experiment has one of the tags `ci/counters`, `ci/timing`, `extra`, and
`cloud`. The experiments of this directory run in both time modes. `make
bench-all` runs all of them in real time, and `make bench-all TIME=virtual` runs
all of them in virtual time. In virtual time, a model of the CPU time of each
kind replaces the CPU time, so the absolute values differ from real time. The
CPU of each database instance saturates at 32 model cores, so `workers` shows
no CPU saturation below 32 workers of each instance (see `--time=virtual` in
the crate README). The virtual clock does not move while tasks run, but each read
of the wall time gives a later time. So two transactions never start with
equal priority, which is very rare in real time.

| Experiment | What it measures |
| --- | --- |
| The cases of [CI experiments](#ci-experiments) | Single transactions of one worker with warm caches, and their backend costs, three workers on one leaf, four shapes at the same time on one leaf, and stale read-only transactions beside a writer on shared leaves. Each case has a fixed length of 10 s for its counters and of 300 s for its latency, except `stale-reads-single`. |
| `inline-pressure` | How leaves adapt when their aggregate inline budget is full (ADR-056): passes over the next keys until one pass commits without locks. |
| `contention` | Five writers whose transactions share some of their 1 to 6 keys. |
| `foreign-writers` | Writers on two database instances that share the leaves of one collection: `rw-single` and `rw-many` with 50 and 200 workers each give the load, and one worker of each shape measures the latency. The probes run on the instance of the load, on another instance, or on two instances that both carry the load. It shows whether an instance starves a foreign writer of its leaves. |
| `round-starvation` | 64, 256, or 1024 blind writers of one database instance on a leaf that does not split, alone or with 2 writers of another instance. Each worker writes its own keys. It shows whether rounds of many members still win their CAS against a foreign writer. |
| `foreign-hot-keys` | A load of 50 or 200 workers on one database instance writes random keys of 2,000 hot keys, about 30 leaves. One probe worker of each shape writes 1 or 10 keys on another instance: its own keys between hot keys of the load (`false-sharing`), or hot keys of the load (`true-contention`). `local-ref` runs the probes on the instance of the load. It shows whether a hot subset starves a foreign writer. |
| `split-merge-fight` | A stable load under which both a split and a merge of one leaf make sense. The default topology policy must settle at one leaf or at two leaves, from a start of either one. |
| `structural-rounds` | How the splits and merges of one database instance affect its coordinator rounds on the same leaves: a grower creates keys until the leaves split, then a shrinker deletes them until the leaves merge, while four writers update one key each. A round that loses its leaf CAS to a structural change shows in the coordinator CAS retries. Its splits and merges vary between runs, so it is not a `ci/counters` experiment. |
| `membership-churn` | Creates and deletes of keys in one leaf, with direct and locked commits, while another instance scans the leaf. |
| `mixed` | Four shapes (`rw-single`, `rw-many`, `ro-single`, `ro-multi`) at the same time, with low and high conflict, at five collection affinities. |
| `crossed-hot-keys` | Transactions that write two contended keys: one hot key, and one key of a pool of 1 or 100 shared keys. 18 workers write the hot key, or 9 write it and 9 only read it. With 1 shared key, the mixed cell must commit about as often as the writers alone, because all transactions write the shared key. It commits less often when the first passes on hot leaves form chains of waiters (ADR-130). With 100 shared keys, it commits more often. |
| `hot-cold-keys` | 200 writers each of 1 and of 10 random hot keys, about 30 leaves, and 10 writers of 10 random cold keys on the same database instance. It shows the throughput and the latency of the hot writers, and whether they hold back the cold writers. |
| `writes-without-growth` | Writes that add no keys to two seeded pools of 10,000 keys, with direct and locked commits, and 1 or 3 workers. The writes need no split, so the splits of the warm-up and of the measurement show the work that the quiet seed left for the load. At most a few remain. |
| `bulk-load` | How far the splits fall behind a bulk load: 8 workers write 82,000 rows in batches of 256 adjacent rows, then one reader runs until the splits stop. The result shows the largest leaf at the end of the load, and the time from the end of the load until the splits stop. |
| `queue` | A taker that takes the first row of 10 queues in one transaction, alone or while 9 appenders add rows at the ends of the queues, with a short and a long queue. The appends conflict with the scans of the taker, for both lengths. |
| `workers` | The worker grid of the canonical plots: 1 to 200 workers per shape. Each count starts from the seed. |
| `stale-reads` | The stale-read grid of the canonical plots, on one database instance: each transaction picks one of 5 collections of 4,100 keys at random, so that no collection goes past the S3 write limit of one prefix. `rw-single` and `rw-many` with 1, 50, 100, and 200 workers each give the load, and one worker for each read-only shape of one and of ten keys reads with `Database::tx`, with a stale view for each transaction, or with one stale view for the worker (`StaleDatabaseView::read_tx`, 5 s bound). Three more workers scan 640 keys in the same three ways; the canonical plots do not show them. |
| `stale-reads-scaling` | Stale read-only transactions of one key with a new view for each transaction (`stale-single`), 1, 4, 16, and 64 workers on one database instance, beside the writer of `stale-reads-single`. The readers use cached leaf states only, so in real time it shows how the read path scales across the cores of the host, and in virtual time the model cores of the instance cap it. |
| `stale-reads-hot-keys` | A stale view that reads 10 keys in each transaction, while 4, 16, or 64 workers of another database instance write the same keys, each in its own leaf. With a bound of 5 s, the view falls back to a snapshot (ADR-133). With a bound of zero, it falls back to read locks. Compare the maximum latency of the reader, because most of its reads use cached states, and the throughput of the writers. |
| `stale-reads-random-keys` | 4 stale views that stay open and read 10 random keys of 100 in each transaction, with a bound of 1 s or 5 s, while 16 workers of another database instance write the same keys, each in its own leaf. A shared snapshot seldom has all the keys of a call, so the views take many snapshots (ADR-137). Compare the throughput of the readers and of the writers. |
| `affinity` | The affinity grid: 5 affinities × 1, 3, 5, and 7 database instances. It is not part of the canonical plots. |
| `conflict-sweep` | The conflict grid of the canonical plots: 20 workers on 1 and on 5 database instances run read-modify-write transactions of 1 or 4 keys on one pool, from 5,000 keys down to 5 keys (1 key) or 100 keys (4 keys). A smaller pool gives more conflicts. |
| `load-shift` | A change of the load on one tree: independent keys, then keys that cross leaf boundaries, then independent keys again. Each warm-up shows whether the topology becomes quiet again. |
| `false-sharing` | Four instances that each write one of four adjacent keys of one leaf, while one more instance reads and writes the keys around them (ADR-084). The default topology policy must split the keys of the four instances apart. |
| `false-sharing-spans` | As `false-sharing`, but one more instance writes the two keys on both sides of the four contended keys in each transaction, so its write span crosses them (ADR-088). The default topology policy must still split the contended keys apart. |
| `fixed-ranges` | Transactions on fixed ranges of 16 and 64 keys, with transactions on single keys (ADR-084). |
| `random-ranges` | Transactions on ranges of 16 and 64 adjacent keys from random starts, on fixed sets of 3 keys, and on single keys (ADR-084). |
| `conflict-sweep-short`, `random-ranges-short`, `fixed-ranges-short`, `mixed-short` | Shorter versions of these experiments for the CI comparison: 6 of the 16 pools of `conflict-sweep`; the ranges on one instance for 20 s (`random-ranges-short`) and 30 s (`fixed-ranges-short`); `mixed` with low conflict at an affinity of 50 and with high conflict at an affinity of 100. |

The files in `hack/perf/configs` are not experiments:

- `common-workloads.toml`: the pools, shapes, and workloads of the mixed
  workloads (`low-conflict`, `high-conflict`, and `crossing`).
- `default.toml`: the settings and the parts of the CI experiments.
- `conflict-sweep.toml`, `random-ranges.toml`, and `fixed-ranges.toml`: these
  experiments without their axes. The experiment of each name and its shorter
  version include it.
- `workers.toml`: the `workers` grid without its axis. The `workers`
  experiments of `hack/perf/experiments` and of `hack/aws-bench/experiments`
  include it, so a change to it changes both.

### Mixed workloads

In the `low-conflict` workload, each worker selects its keys from its own
stripe of 5,000 keys, so transactions seldom conflict, but they share leaves.
In `high-conflict`, all workers share 8 keys. The stripes of a pool must give
each worker at least the keys of a transaction; the loader rejects a smaller
pool.

### CI experiments

The experiments with the tags `ci/counters` and `ci/timing` replace the
Criterion suite of `glassdb`. Each case of the CI comparison has two files:
`<case>.toml` with the tag `ci/timing`, and `<case>-counters.toml` with the tag
`ci/counters`. `stale-reads-view-foreign` has only the timing file, and
`stale-reads-view-scan` only the counter file. Up to
`read-long-keys`, each case runs one worker on one instance with warm caches. A case warms up for 1250 ms. The counter file
measures for 10 s of model time, which ends before the first pass of the garbage
collector. The timing file measures for 300 s. The counter files include
`hack/perf/configs/default.toml`, which has their settings and their parts, and
the timing files include `hack/perf/configs/ci-timing.toml`, which changes the
window. Most cases use built-in parts:

| Case | Shape |
| --- | --- |
| `read-warm` | A read of one key with a 256-byte value. |
| `read-warm-external` | A read of a 1,025-byte value, which a transaction record stores. |
| `read-fresh-client` | A read on a new database instance, which has no cache (the scenario kind `fresh-client-read`). The open is not in the time. |
| `rmw-inline` | A read-modify-write of one key with a 1,024-byte value, at the default inline limit. |
| `rmw-external` | The same with a 1,025-byte value, above the limit. |
| `rmw-five-leaves` | One key in each of five collections (`collections = 5`). |
| `read-long-keys` | A read in a collection of 1,024 keys of 256 bytes (`key-bytes = 256`), after its splits. |
| `rmw-shared-leaf` | Three workers that update their own key of one leaf. |
| `shapes-shared-leaf` | Four shapes (`rw-single`, `rw-many`, `ro-single`, `ro-multi`) at the same time on one leaf, with `low-conflict` keys. |
| `stale-reads-shared-leaves` | Stale read-only transactions (`StaleDatabaseView::read_tx`, 5 s bound) of ten keys with a new view for each transaction (`stale-multi`), and a writer of one key, all on the keys of one collection with leaves of at most 16 entries. Each write gives the readers a new leaf state, so the case shows what a new state costs the stale reads of the other leaves. |
| `stale-reads-single` | The same leaves, with the writer and a stale read-only transaction of one key with a new view for each transaction (`stale-single`). The reader uses cached leaf states only, so it commits one transaction for each 4 µs of model time, and in virtual time it costs about as much wall time as model time. Its windows are 500 ms for the counters and 2 s for the latency. The writer only gives the load (`loads`): it has too few transactions in 2 s for its metrics. |
| `stale-reads-view` | The same leaves, with the writer and stale read-only transactions of one key and of ten keys with one view for each worker (`stale-view-single`, `stale-view-multi`), with a 250 ms bound. Most calls use cached leaf states only, so they have the short windows of `stale-reads-single`. The bound is shorter than the window, so that the floors of the views move in it. The writer only gives the load. |
| `stale-reads-view-foreign` | `stale-reads-view` with the writer on a second instance, in the same collection. A write of another instance does not advance the watermarks of the reader instance, so after each move of a floor the readers check each leaf that they read. It has only a timing file: in the 500 ms window of a counters file, the single writer changes too few leaves to show this cost. |
| `stale-reads-view-scan` | The same leaves, with the writer and a stale scan of 64 keys with one view for the worker (`stale-view-scan`), with a 250 ms bound. The writer only overwrites keys, so the key membership of the leaves does not change (ADR-114). The floor of the view gets older than the bound in the window, so the case shows whether the floor comes back within the bound. It has only a counter file, which measures for 10 s. Its counters move by under 1% between processes, as those of the cases with timestamped records. |

The CI comparison builds perfbench for both revisions, runs `make bench` with
each binary, and then compares the results:

```text
hack/ci/perf_compare.py --base <merge base> --candidate <head> --output R
make bench PERFBENCH=R/bin/main-perfbench EXPERIMENTS_DIR=R/harness/hack/perf/experiments OUT=R/main
make bench PERFBENCH=R/bin/pr-perfbench EXPERIMENTS_DIR=R/harness/hack/perf/experiments OUT=R/pr
hack/ci/perf_report.py --manifest R/manifest.json --base R/main --candidate R/pr --output R/report.md
```

The build step copies the harness of the candidate into a snapshot of the base,
so both binaries and both runs use the same benchmark code and experiments, and
only the engine differs.

In CI, each side has its own job, which builds and measures it
(`perf_compare.py --side`). The runs use virtual time, so the sides can run on
different hosts. If the harness of the candidate does not build against the
base, the job of `main` builds and measures both sides. `make test-bench` has its
own job, and the comparison does not wait for it.

A push to `main` builds one side to save the cache of the dependencies, which
the pull requests only read.

`make bench` runs two perfbench processes: `--tag=ci/counters
--latency-jitter=false --runs=5` and `--tag=ci/timing --latency-jitter=true
--runs=32`. The Makefile is the only place that has their options. By default it
builds perfbench and runs the experiments of the current tree; `PERFBENCH` and
`EXPERIMENTS_DIR` change both, as in CI. The timing process excludes the
experiments with the tag `ci/extended`, unless `EXTENDED=1`. They take about
80% of its time. It then prints the main metrics: the
median p50, p90, and throughput of each shape over the runs, with the spread of
one run, and the backend operations and coordinator rounds per transaction of
each case. While it runs, it prints the notes of perfbench about its cells, and
on a terminal its progress bar. The results go to `OUT`, by default a new
directory in `/tmp`. CI writes the output of each side to `<side>.log` beside
its results. To print the summary of a result directory again, run
`hack/ci/perf_report.py --summary DIR`.

The counter runs compare the `costs` of each cell over the five runs. A counter
changes when the ranges of the runs of the two sides do not overlap. A count
needs a gap of more than 0.1%: a few more transactions in the window change the
operations of each transaction a little. A byte count needs a gap of more than
1%: the size of a record with a timestamp changes by a byte with the start time
of the process.
The seed of some experiments takes another path in some runs (see
[investigations.md](investigations.md), 2026-12-01). If the ranges overlap but
the medians differ, a change smaller than the gap between the paths can hide in
the overlap. If each run of one side has the value of a run of the other side,
within the same margin, the two sides take the same paths in other
proportions: the report lists the counter in a collapsed list, not in the
warnings. Only one side must meet this condition, because five runs of a side
can miss a path. Thus a path that is new in three or four runs of the
candidate is not a warning. Otherwise, a path moved and the counter is a
warning.

The timing runs compare the p50 latency, the p90 latency, and
the throughput of each shape. Each run is an independent sample of the latency
jitter, so the report compares the 32 runs of each side with a simultaneous 95%
interval of the change. It shows a change whose interval excludes zero and
that is at least the floor of the metric: 2%, or the spread of one run if that
is larger. A metric whose runs spread by 5% can change by 4% with no change of
the engine, so the floor scales with the spread. With 32 runs of 300 s, a
comparison of a revision with itself gave intervals of at most about ±1% for
the 36 timing metrics of the first nine cases, so an unchanged metric of these
cases does not stay inconclusive. The metrics of `stale-reads-shared-leaves`
spread more: up to about 10% in one run for the throughput of `stale-multi`,
which can stay inconclusive.

The report also compares the spread of one run of each timing metric, with the
Brown-Forsythe test: a metric that becomes less stable is a change, even if
its median does not move. The test and its table measure the spread as the
mean distance of a run from the median, scaled to a standard deviation, so one
outlier run moves it less than the standard deviation of the floor. A change of
the spread shows when it is 1.5 times or more and the interval of the test
excludes zero. With 32 runs, the spread
changes less precisely than the median: a spread that grows by 3 times shows
for most metrics, and one that grows by 2 times for some. The report lists an
inconclusive metric with no detected change of spread in a collapsed list, not
in the warnings, so that the noisy experiments do not hide the other warnings.
A metric whose spread grows by less than 3 times can be in that list.

The experiments `contention`, `split-merge-fight`, `false-sharing`,
`false-sharing-spans`, and the four shorter versions also have the tag
`ci/timing`, with their own windows. The four shorter versions also have the
tag `ci/extended`.
Their metrics spread more, so their floors are larger. For most of them the
spread of one run is at most about 6%. Some metrics spread much more: up to
about 18% in `conflict-sweep-short`, 19% for the `span` shape of
`false-sharing-spans`, and 70% for some shapes of one worker in
`fixed-ranges-short`. A comparison of a
revision with itself gave no reports and no spread changes for them, and about
140 of their metrics stay inconclusive, with no detected change of their
spread. They have no counter file: their counters change between runs without
latency jitter too.

The name of a metric is the experiment, then the labels of the cell if the
experiment has more than one cell, then the shape if the cell has more than one
shape, for example `shapes-shared-leaf/rw-single: p50Ms`. To add an experiment
to the comparison, give it the tag `ci/counters` if its counters repeat without
latency jitter in almost every run, the tag `ci/timing` if its latency matters,
or one file for each tag.

## Plotting results

### Canonical sweep plots

The canonical plots come from the `workers`, `conflict-sweep`, and
`stale-reads` experiments, in `hack/perf/out-sweeps/`. They use the local S3
model in virtual time, so each database instance has all the CPU that it needs,
as on a host of its own. `--prefix-depth=3` gives each collection its own
simulated S3 request-rate limit:

```bash
cargo build --release -p glassdb-bench-scale --bin perfbench
common=(--backend=memory --delays=s3 --prefix-depth=3 --runs=3
  --drain-timeout=90s --time=virtual)
e=hack/perf/experiments
target/release/perfbench "${common[@]}" --experiment=$e/workers.toml \
  --output=hack/perf/out-sweeps/workers.json
target/release/perfbench "${common[@]}" --experiment=$e/conflict-sweep.toml \
  --output=hack/perf/out-sweeps/conflict-sweep.json
target/release/perfbench "${common[@]}" --experiment=$e/stale-reads.toml \
  --output=hack/perf/out-sweeps/stale-reads.json
uv run hack/perf/plot_results.py --canonical
```

The canonical mode needs three clean, converged runs. Throughput shows the p50
of the throughput windows as a line and their p10 to p90 range as a band.
Latency shows the p50 as a line and the p50 to p90 range as a band. Both use the
median over the runs. The two conflict figures have one panel for each database
instance count (1 and 5), and one line for each number of keys of a transaction.
Both figures have a log y axis and a linear x axis. The second line of each
title says "log scale". The x axis is the probability that a transaction shares
a key with a concurrent one, from the size of the pool, the keys of the
transaction, and the workers (`perfbench_results.conflict_probability`). It is
an upper bound, because a worker is not always inside a transaction. The
stale-read figure has one panel for each number of keys of a read, and one line
for each read: solid for `Database::tx`, dashed for an independent stale view
(a new view for each transaction), and dotted for an ordered stale view (one
view for all the transactions of the worker). It shows the latency
against the writers of each shape, with a log y axis. Its line is the mean,
because the latency of a read through a view that a worker keeps has two
modes, and its p50 jumps between them. The band is the p50 to p90 range. With one worker for each
reader, its throughput is the inverse of its latency. The five figures go to
`hack/perf/out-sweeps/`.

### Plotting any result file

`plot_results.py` also plots single result files, such as the ones in
`hack/aws-bench/out/` from a real S3 run. It picks the figures from the
experiment in each file and writes them beside the file unless `--out` says
otherwise:

```bash
uv run hack/perf/plot_results.py hack/aws-bench/out/mixed.json \
  hack/aws-bench/out/contention.json
```

A mixed experiment (`mixed`, `ci`, `workers`, or `affinity`) must sweep exactly
one of affinity or workers; it gets one panel for each conflict level (`lo` and
`hi`). A `conflict-sweep` experiment gets the two conflict figures, with no
check of the grid. A `stale-reads` experiment gets the stale-read figure, also
with no check of the grid. A `contention` experiment shows the 100% overlap
cells by contended keys. A file with several experiments, such as the result of
`make bench-all`, gets the figures of each experiment that has them, named
`<file>-<experiment>-*.png`. `--canonical` reads the
`workers`, `conflict-sweep`, and `stale-reads` experiments, so `--workers`,
`--conflicts`, and `--stale` can be the same file. Shapes that did not converge
are plotted with a warning. Both `plot_results.py` and `compare.py` read result
files through
`perfbench_results.py`, which owns the JSON schema. `make test-bench` runs their
tests.

## Comparing revisions

`compare_refs.sh` runs the same steps as CI. `perf_compare.py` copies the
candidate's `glassdb-bench-scale` crate into disposable snapshots of both
revisions, then builds each against its own engine. `make bench` runs each
binary, and `perf_report.py` writes the report. Both sides run the
experiments of the candidate that have the tags `ci/counters` and `ci/timing`.
The current source tree is not changed.

CI excludes the experiments with the tag `ci/extended`, unless the PR has the
label `perf` or `perf:extended`. A PR that changes performance has the label
`perf`. To compare the extended experiments for another PR, add the label
`perf:extended`. A new label starts no comparison: to compare with it, run all
jobs of the last comparison again, or push a commit. The title of a report that
compares them is `Performance comparison [extended]`. For `compare_refs.sh`,
set `EXTENDED=1` in the environment.

If the candidate's harness does not build against the base engine, for example
because it uses an API that the base does not have, both sides use the harness
of the base, and the report says so.

```bash
# main against the current worktree
hack/perf/compare_refs.sh

# compatibility spelling for the same bounded comparison
hack/perf/compare_refs.sh --summary

# explicit references
BASE=main TARGET=my-branch OUT=/tmp/glassdb-comparison \
  hack/perf/compare_refs.sh

# also the experiments with the tag ci/extended
EXTENDED=1 hack/perf/compare_refs.sh
```

### Comparing result directories

To compare result files that already exist, such as a real S3 run against a
local model run, call `compare.py` directly. It reads the `mixed`,
`contention`, `inline-pressure`, `workers`, `conflict-sweep`, and `stale-reads`
experiments of each directory, from
`<experiment>.json` or from any other result file of the directory that has the
experiment, such as the result of `make bench-all`. It compares the experiments
that both directories have.

```bash
hack/perf/compare.py --a hack/aws-bench/out --label-a s3 --b out-model --label-b model \
  --out /tmp/cmp-plots --summary-out /tmp/cmp-plots/summary.md
```

Both directories must have the same runs, because the tables pair the cells by
run. A run that fails keeps the cells before the failure, so the tables of
`workers`, `conflict-sweep`, and `stale-reads` pair the cells that both
directories have, and the summary counts the rows of only one side. For a reader
of `stale-reads`, which has one worker, the throughput is the inverse of its
mean latency.

A cell where S3 throttled more than 1% of the attempts of either side (from
`s3Attempts`) measured the capacity of an S3 partition, not the engine or the
model. The tables mark it `throttled`, and the summary lines leave it out and
count it, for `mixed` and the canonical experiments.

It prints tables of the ratio b/a and a verdict for each metric, and draws one
set of overlay figures for `mixed` and for `contention`: `cmp-mixed-*.png`
and `cmp-contention-latency.png`. The other experiments get tables only, with
one summary line for each experiment and one for each shape, count of keys, or
read. Draw the overlays alone with
`plot_results.py --out DIR --series s3=hack/aws-bench/out/mixed.json --series model=out-model/mixed.json`.

## Phase probes

To see where the model time of a cell goes, build perfbench with
`--features probe`. Each cell then has a `probes` section.
[`docs/guides/debugging.md`](../../docs/guides/debugging.md) describes the
probes and the event logs.

## CPU profiling

A CPU-profiling recipe. Use it to identify where CPU time goes. The profiler
attaches to the compiled `perfbench` executable.

### Usage

```bash
hack/perf/profile.sh
CASE=rmw-inline hack/perf/profile.sh
make flamegraph
```

Artifacts are written under `hack/perf/` (and are gitignored): `flamegraph.svg`
(open in a browser) and, when the collapse tool is available,
`flamegraph.folded` (folded stacks: one semicolon-separated call stack and its
sample count per line).

#### Tunables (env)

| Var | Default | Meaning |
|-----|---------|---------|
| `EXPERIMENT` | the cases of the CI comparison | The perfbench experiment file or directory. |
| `CASE` | all cases | One case of the CI comparison, by name, in place of `EXPERIMENT`. |
| `SECONDS_PER_CASE` | `10` | Measured wall time of each case. |
| `OUT` | `hack/perf` | Output directory for artifacts. |

### Target

The script profiles perfbench experiments, by default the cases of the CI
comparison, from their files with the tag `ci/counters`: the single
transactions of one worker with warm caches, and four shapes at the same time
on one leaf. The seed and the warm-up appear in the
profile; use the transaction stacks to inspect measured work. `CASE` selects one
of these experiments.

### The in-memory caveat

The experiments use the memory backend with the S3 delay profile in real time.
A CPU profile explains local execution costs; it does not predict
object-storage latency or waiting time. Use real-provider measurements for
workload behavior.

### Profiler

[`cargo-flamegraph`](https://github.com/flamegraph-rs/flamegraph) (`cargo
install flamegraph`) renders the SVG via Linux `perf`. Optionally install
[`inferno`](https://github.com/jonhoo/inferno) (`cargo install inferno`) to also
get the greppable `flamegraph.folded`.

Builds use the dedicated `profiling` Cargo profile (release optimizations with
debug symbols retained) so stacks are both fast and readable.

#### Linux perf permissions

`perf`-based profiling needs kernel access. If a run fails, relax the limits:

```bash
sudo sysctl kernel.perf_event_paranoid=1
sudo sysctl kernel.kptr_restrict=0   # if stacks show only raw addresses
```
