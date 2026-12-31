# perfbench

`perfbench` is one runner for all database-level benchmarks. A new benchmark is
a configuration of built-in parts. A scenario that the built-in parts cannot
express adds one part in Rust, and the configuration uses it by name.

An experiment is a TOML file. The experiments of the repository are in
[hack/perf/experiments](../../hack/perf/experiments), and the files that they
share are in [hack/perf/configs](../../hack/perf/configs). The built-in
defaults are in
[src/bin/perfbench/runner/builtin.toml](src/bin/perfbench/runner/builtin.toml).
Raw backend latency is measured by `backendbench`, in the same crate.

## Layers

1. **Runner** (`runner/`). It reads the configurations, runs the loop of cells,
   the seeds, the warm-ups, and the measurements, and writes the result. It
   knows no scenario.
2. **Parts.** Each part has a name and its own parameters, and the
   configuration selects it by name:

   | Part | What it does | Built-in parts |
   | --- | --- | --- |
   | Kind (`runner/kinds.rs`) | Runs one transaction with the selected keys. | `ops`, and the kinds `read-modify-write`, `read`, `write`, `scan`, `create-delete`, and `delete`, which are each one operation |
   | Key source (`runner/sources.rs`) | Selects the keys of one transaction. | `stripe`, `pool`, `adjacent`, `index`, `sequence`, `overlap`, `zipf` |
   | End condition (`runner/until.rs`) | Decides when a measurement ends. | `converged`, `duration`, `passes` |
   | Axis generator | Gives the values of a coupled axis. | none |

3. **Scenario parts** (`scenarios/`). A part for one scenario is one Rust type
   in the file of its scenario, registered by name in `scenarios.rs`. Its
   parameters are a serde type, so the loader checks them like the parameters
   of a built-in part. The runner, the loop, and the result do not change. The
   scenario parts are the kind `fresh-client-read`, the end condition
   `no-locked-pass`, and the axis generator `contention-overlaps`.

A scenario never needs its own subcommand.

## Terms

| Term | Meaning |
| --- | --- |
| Configuration | The merged layers of one experiment: the built-in defaults, the `--config` files, the files that the experiment file includes, the experiment file, and `--set`. |
| Parameter | One value in the configuration, named by its path, for example `cell.workers` or `shapes.rw-many.keys`. |
| Seed parameter | A parameter that changes what the seed writes or how the seed database opens. |
| Cell parameter | A parameter that changes only the load, the databases, or the timing of a cell. |
| Part | A named piece of code that the configuration selects: a kind, a key source, an end condition, or an axis generator. |
| Kind | A part that runs one transaction. |
| Operation | One read, write, scan, or operation on rows of a transaction, on one pool. |
| Key source | A part that selects the keys of a transaction from a pool. |
| Shape | A named type of transaction: a list of operations, or a kind with its parameters, its pool, and its key source. |
| Group | Database instances that run the same shapes. The result reports each group and each shape apart. |
| Workload | A named set of groups that run at the same time. |
| Experiment | A TOML file with parameter values and axes. Its name is the file name without `.toml`. One invocation runs one or more experiments, one after the other. |
| Tag | A label of an experiment, which selects it in `--tag` and `--exclude-tag`. |
| Axis | An ordered list of values for one or more parameters, with a start rule. |
| Cell | One warm-up and one measurement, with one value of each parameter. |
| Run | One repetition of a whole experiment (`--runs`). |

"Experiment" and "run" are the design-of-experiments terms for a design and its
replicates. An axis whose values set more than one parameter is a factor with
composite levels.

## Command line

```bash
cargo build --release -p glassdb-bench-scale --bin perfbench
e=hack/perf/experiments
target/release/perfbench --experiment $e/mixed.toml
target/release/perfbench --experiment $e/split-merge-fight.toml --runs 3
target/release/perfbench --experiment $e --tag ci               # a directory
target/release/perfbench --experiment $e/*-ranges.toml
target/release/perfbench --config my.toml --experiment probe.toml \
  --set cell.workers=50 --set shapes.rw-many.keys=4
```

- `--experiment PATH` selects an experiment file, or a directory: all its
  `*.toml` files, in name order. It can be given more than once, and the
  experiments run one after the other, into one result. Two experiments with
  the same name are an error. There is no default.
- `--tag TAG` keeps only the experiments that have the tag. It can be given
  more than once, and an experiment must then have all the tags.
  `--exclude-tag TAG` removes the experiments that have the tag, and it can
  also be given more than once. It is an error if no experiment remains.
- `--config PATH` loads a file, or the `*.toml` files of a directory, for every
  experiment. It can be given more than once.
- `--set PATH=VALUE` gives one parameter of each experiment a fixed value. It
  can be given more than once, and the last one wins. If an axis sets `PATH`,
  `--set` removes that axis. For a coupled axis, this removes all its paths,
  and they keep the value of the files. `VALUE` is a TOML value, for example
  `--set 'cell.affinity=50'`.
- `--only AXIS=LABEL` keeps only one value of an axis, in each experiment that
  has the axis. It is an error if no experiment has the axis. It can be given
  once for each axis. For example, `--only=phase=pressure` runs one phase of
  `inline-pressure`.

If a cell fails, perfbench exits with the error, and the result has what
completed before it. With one job (the default in real time), that is the
cells that completed, because a run on real storage can take hours. With more
jobs, it is the experiments that completed. If nothing completed, there is no
result.

The options that are the same for all experiments are command-line options:
`--backend`, `--delays`, `--time`, `--prefix-depth`, `--latency-jitter`,
`--enable-throttling`, `--runs`, `--run-cooldown`, `--drain-timeout`,
`--progress`, `--verbose`, and `--output`. The result records them, except
`--progress` and `--verbose`. `--progress[=auto|always|never]` controls a
progress bar on stderr with the number of the cell and the estimated time
left. The log on stderr has only the notes about a cell, such as a
measurement that reached its maximum duration, each after the line that names
its cell. `--verbose` adds the details of each cell: its seed, its warm-up,
and its garbage collection, which the result also has.

`--jobs N` runs up to `N` chains of cells at the same time, each in its own
process of perfbench. A chain is a cell that starts from a seed, and the cells
that continue from it with `previous`. A chain seeds its own storage. The
result has the same cells in the same order as a run with one job, and the log
of a cell prints when the cell ends. The process of a chain writes its log, its
progress, and at the end its cells or its error to stdout, as JSON lines, and
the progress bar adds the progress of the running cells. The default is the
number of CPUs in virtual time, where a cell does not depend on the host. In
real time, the default is 1, because a cell that runs at the same time takes
CPU from a measurement. `--run-cooldown` needs one job. After a chain fails, no
new chain starts, and the result has the experiments before the one that
failed.

All experiments support `--backend=memory|fakes3|s3|gcs`. Real S3 and GCS use
the bucket in `$BUCKET` and always run in real time. In real time, model time
is wall time, so the ratio of CPU time to backend latency is the same as on a
cloud provider. Backend latency, rate limits, SDK and engine retries, leases,
and background cadence all use model time. The parts of an experiment that set
what it measures also use model time: the seed and warm-up waits and timeouts,
the measurement duration and its end conditions, and the timeline. Only the
watchdogs (`--drain-timeout` and the limit of the full GCs) and
`--run-cooldown` use wall time, because they protect the host. The `wallMs`
fields of the result are wall time.

`--time=virtual` replaces wall time with virtual time. The process runs on one
thread with a paused Tokio clock, and model time jumps over each wait of an
idle process, so a run takes the time of its CPU work, not of its model
duration. The engine is the same as in a real-time run. With
`--latency-jitter=false`, two runs of the same revision give nearly the same
result.

CPU work takes no model time, so after each transaction a worker waits in its
place, and the wait is in the measured latency. The wait is a first-order model
of the CPU time (`Kind::cpu_units`): 4 µs for each key that the transaction
only reads or scans, and 80 µs for each key that it writes, its read included.
A transaction costs at least 4 µs. Each database instance has 32 model cores:
a worker holds one core while it waits, so the workers of one instance spend at
most 32 CPU charges at the same time. With `--latency-jitter`, each wait varies
within 15% of its mean. If model time does not advance for 60 s of wall time
while a cell runs, for example in a livelock, the run fails.

Virtual time needs `--backend=memory`. Its results repeat and do not depend on
the host, so the CI comparison of two revisions uses it, and so do the
canonical plots. It does not give the absolute value of a metric on one host:
latencies are lower than in real time, and a run shows no saturation of the
host CPU. Compare results of one mode only. The result records the mode as
`timeMode`.

## Configuration layers

Each experiment has its own configuration. perfbench merges these layers in
this order:

1. the built-in defaults (`[seed]` and `[cell]`);
2. each `--config` file, in the order of the command line;
3. the files that the experiment file includes, in their order;
4. the experiment file;
5. each `--set`.

So an experiment file can change any value, and the change does not apply to
other experiments. The values of an experiment win over the `--config` files.

A file can include other files before its own values:

```toml
include = ["../configs/default.toml"]
```

The paths are relative to the file. An included file can include other files.
A file that includes itself, directly or through other files, is an error.
`include` works the same in an experiment file and in a `--config` file.

Two files merge in order, and a later value wins, with these rules:

- Tables merge key by key. A later file can change one field of a shape and
  keep its other fields.
- A scalar or a list replaces the earlier value.
- The value of a part selector (`source` of a shape or of a workload,
  `cell.measure.until`) replaces the earlier value as a whole. A later file can
  then change the part, and the parameters of the earlier part do not stay.
- `axes` is a list, so the axes of a later file replace all earlier axes. A
  `--config` file with `axes` gives them to each experiment that has none.
- A key that the schema does not know is an error.

The result records each experiment after `--set`, and the configuration that
it uses, so that a result file is enough to repeat its run.

## Shapes

A shape is one type of transaction. Its `ops` are a list of operations, which
it runs in order, in one transaction:

```toml
[shapes.order]
ops = [
  { op = "read-modify-write", pool = "district" },
  { op = "read", pool = "item", keys = 10, source = { zipf = { theta = 0.8 } } },
  { op = "read-modify-write", pool = "stock", keys = 10, remote-pct = 10 },
]
```

Each operation uses its own pool and key source, so a shape of `ops` has no
`pool` and no `source`, and a workload cannot replace them. These parameters
of the shape apply to the whole transaction:

| Shape parameter | Default | Meaning |
| --- | --- | --- |
| `staleness` | none | Run a stale read-only transaction (`StaleDatabaseView::read_tx`) with this bound, in place of `Database::tx`. Its operations can only be `read` and `scan`. |
| `view` | `"call"` | The stale view of each stale transaction. With `"call"`, each transaction uses a new view of `Database::stale`. With `"worker"`, a worker uses one view for all its transactions. `view` needs `staleness`. |

The parameters of an operation:

| Operation parameter | Default | Meaning |
| --- | --- | --- |
| `op` | none | What the operation does (see below). |
| `pool` | none | The pool of the operation. |
| `keys` | 1 | The keys that the operation selects. A scan selects one key, its start. |
| `source` | `pool` | The key source of the operation. |
| `remote-pct` | none | The percent of transactions in which the operation uses another collection of its pool than the transaction, at random. Without it, the operation uses the collection of the transaction. |
| `collections` | 1 | For `read`, `read-modify-write`, `write`, `delete`, and `toggle`: use the same keys in that many collections of the pool, from the selected collection on. |
| `value-bytes` | the pool's | For `read-modify-write`, `write`, and `toggle`: the size of each written value. |
| `span` | the whole collection | For `scan`: the keys that it gives from its start. Without `span`, the scan reads the whole collection, and its selected key has no effect. |
| `values` | `false` | For `scan`: also read the value of each key that it gives. |
| `into` | none | For `append`: its pools of rows. |
| `queue`, `update` | none | For `take-first`: its pool of rows to take from, and the pools of rows to change. |
| `from`, `seqs` | none, 1 | For `read-latest`: its pools of rows, and the latest sequence numbers to read. |

| `op` | For each selected key |
| --- | --- |
| `read` | Reads the key. |
| `read-modify-write` | Reads the key and writes it with a changed first byte. |
| `write` | Writes the key without a read. |
| `delete` | Deletes the key. |
| `toggle` | Creates the key in the even transactions of the worker, and deletes it in the odd ones. A worker uses the same keys in two transactions in a row. |
| `scan` | Scans from the key (see `span`). |

The operations on rows select keys of a counter pool (see "Pools of rows"),
and their pools of rows must grow from that pool. Their rows are in the
collection of the selected counter key:

| `op` | For each selected counter key |
| --- | --- |
| `append` | Takes the next sequence number of the key, and writes its rows in each pool of `into`. Two appends on one key conflict, as two orders of one district do. |
| `take-first` | Scans for the first sequence number of the key in `queue`, deletes its rows, and changes the rows of that sequence number in each pool of `update`. With no rows in `queue`, it changes nothing. |
| `read-latest` | Reads the counter of the key, then scans the rows of the latest `seqs` sequence numbers in each pool of `from`, and reads their values. |

All operations of a transaction use the same collection index of their pools,
which the cell affinity selects, unless they have `remote-pct`. With one
collection of each pool for each instance, a collection index is a partition
of the data, for example one warehouse with all its tables.

### Kinds

A shape with `kind` in place of `ops` has one operation on its `pool`, with
its `source`, and the parameters of its kind next to them. A workload can
replace the `pool` and the `source`. The built-in kinds:

| Kind | Parameters | The same as |
| --- | --- | --- |
| `read` | `keys`, `staleness`, `view` | `op = "read"`, with the shape parameters `staleness` and `view`. |
| `read-modify-write` | `keys`, `value-bytes`, `collections` | `op = "read-modify-write"`. |
| `write` | `value-bytes` | `op = "write"` on one key. A single-key write commits direct. |
| `delete` | none | `op = "delete"` on one key. |
| `scan` | `span`, `staleness`, `view` | `op = "scan"`, with the shape parameters `staleness` and `view`. |
| `create-delete` | `value-bytes`, `locked` | `op = "toggle"` on one key. With `locked = true`, the transaction first scans the whole collection, so it cannot commit direct and takes the membership lock. |

A scenario kind, such as `fresh-client-read`, runs its own code with the keys
of its pool.

### How the parts nest

```text
cell sequence   [[axes]] with start = "previous"    in time: a cell runs until its end condition,
                                                    the next one continues on the same instances
  workload      groups = { shape = workers, … }     at the same time: its shapes run in parallel
    shape       one type of transaction             each worker runs it again and again
      ops       [ { op = … }, { op = … } ]          in order, in one transaction
```

An axis orders cells in time, and `ops` orders the operations of one
transaction. A transaction with more operations is a different shape, not a
sequence of cells.

## Key sources and pools

```toml
[pools.<name>]
keys = 5000          # integer, or omitted (see below)
seeded = true        # false: the seed creates the collection, but no keys
value-bytes = 128    # size of each value that the seed writes
key-bytes = 8        # minimum size of each key name
```

The keys of a pool have names whose byte order is their index order. A name is
padded to `key-bytes`. Inline or external storage of a value depends on its
size, so the seed writes the values that a scenario needs.

| Key source | Parameters | Keys of one transaction |
| --- | --- | --- |
| `stripe` | `shared-pct` (default 1) | From the worker's own keys: every Nth key of the pool, where N is the workers of all `stripe` and `adjacent` shapes on this pool, over all groups. Each worker has its own offset, so two workers never share own keys. `shared-pct` percent of the transactions select from the whole pool. |
| `pool` | | From all keys of the pool. |
| `adjacent` | | Consecutive keys of the worker's own block of the pool, from a random start. The blocks are distinct for all `stripe` and `adjacent` workers on the pool. |
| `index` | `keys` (list of indices) | Always these keys. |
| `sequence` | `start`, `count`, `order` | One key at a time, in a fixed order over keys `start` to `start + count - 1`. One pass is all of them. `order = "ascending"` or `"alternate-halves"`, which alternates between the lower half and the upper half. |
| `overlap` | `shared` | The first `shared` keys of the pool, which all workers share, then the worker's own block of `keys - shared` keys. |
| `zipf` | `theta` | From all keys of the pool. The popularity of the keys follows a Zipf distribution with exponent `theta`, so a few keys get most transactions. `theta = 0` is uniform. A fixed permutation spreads the popular keys over the pool, so that they do not share leaves. |

A shape has `kind`, `pool`, `source`, and the parameters of its kind, or it
has `ops` (see "Shapes"). A parameter that the kind or the source does not
have is an error. The default source of a kind is `stripe`.

### Pools of rows

```toml
[pools.district]
keys = 10
value-bytes = 96       # over 8: the counter is in the last 8 bytes

[pools.order-line]
grows-from = "district"
seed-seqs = 3000       # the seed writes the latest 3,000 of each district
rows = 10              # the rows of each sequence number
```

A pool with `grows-from` is a pool of rows. Each row belongs to one key of
its counter pool, and has a sequence number and a row number. Its key is the
counter key, `/`, the sequence number in 8 big-endian bytes, and the row number
in 2, so the rows of one counter key sort by sequence number. A pool of rows
has no `keys`, and an operation cannot select its keys. Only the operations
on rows use it.

The value of a counter key ends with the next sequence number of its rows. A
`read-modify-write` changes only the first byte of the value, so it keeps the
counter, but a `write` replaces it. The counter starts at the largest `seed-seqs` of the seeded pools of
rows that grow from the pool. The seed writes the latest `seed-seqs` sequence
numbers before that start, so a queue with fewer `seed-seqs` holds the latest
rows. A counter pool that no shape uses is in the cell when one of its pools
of rows is.

When a pool has no `keys`, its size is what its sources need. Only `index`,
`sequence`, and `overlap` can give a size. A pool that no source can give a size
to must have `keys`.

## Groups and workloads

```toml
[workloads.<name>.groups.<group>]
instances = 1                     # optional, the default is cell.databases
shapes = { rw-single = 8 }        # shape name = its workers, or "cell"
loads = { rw-many = 8 }           # optional, as `shapes`, but not measured
```

- `shapes` maps each shape to the workers of the group. The value `"cell"`
  takes `cell.workers`.
- `loads` has the same form as `shapes`. Its shapes run as the ones of
  `shapes`, and the counters of the cell include their transactions. The
  result has no entry for them, and the end condition does not wait for them.
  A shape cannot be in both, and a workload must measure at least one shape.
- A group opens `instances` database instances, but at most the largest worker
  count of its shapes, and at least one. The workers of each shape are spread
  as evenly as possible over the instances. Each instance runs all shapes of its
  group.
- Each instance has a home collection. Instance `i` of all groups, counted over
  the groups in the order of the file, has collection `i % cell.collections` of
  each pool.
- A shape with 0 workers runs nothing. A group whose shapes all open their own
  instance for each transaction (the kind `fresh-client-read`) opens none.
- A workload can give a `pool` and a `source` that replace those of all its
  shapes, so that one set of shapes runs on another pool.

## Database parameters

The database options of the seed and of the cells are apart, so that a seed can
make a topology that the cells then keep:

| Path | Default | Meaning |
| --- | --- | --- |
| `<db>.topology` | `"writers"` | `"writers"` (ADR-084, ADR-085), or `"size-causes"` (ADR-031, ADR-056, ADR-073). |
| `<db>.leaf-max-entries` | engine default | Soft cap on leaf entries. |
| `<db>.leaf-min-entries` | engine default | Underfull threshold of leaves. |
| `<db>.index-min-children` | engine default | Underfull threshold of index nodes. |
| `<db>.inline-max-value-bytes` | engine default | Largest value that a leaf can carry inline. |
| `<db>.inline-max-leaf-bytes` | engine default | Aggregate inline budget of a leaf. |

`<db>` is `seed.database` or `cell.database`. `seed.database.*` are seed
parameters, and `cell.database.*` are cell parameters. The seed waits until its
splits and merges stop, so a seed with `leaf-max-entries = 1` leaves one key in
each leaf.

## End conditions

A warm-up ends when the changes in the last `quiet` window of model time are at
most `quiet-rate` in each second of model time, or at its timeout. The changes
are the splits and merges of all database instances and, with `--backend=s3`
and `--backend=fakes3`, the throttled S3 attempts. S3 throttles a prefix until
it has partitioned the prefix for the load, so the measurement starts on a
partitioned bucket. Under a constant load, the topology can keep changing
slowly near its stable boundaries, so a warm-up does not wait for no change at
all. A measurement ends on its end condition, or at `max-duration`:

| Path | Default | Meaning |
| --- | --- | --- |
| `cell.warm-up.minimum` | `"5s"` | Minimum model time. |
| `cell.warm-up.quiet` | `"10s"` | The model time window of the quiet check. `"never"` runs until `timeout`. |
| `cell.warm-up.quiet-rate` | 0.2 | The changes (splits, merges, and S3 throttles) in each second of model time of a `quiet` window, at or below which the warm-up ends. 0 waits for a window without changes. |
| `cell.warm-up.timeout` | `"60s"` | Maximum model time. `"0s"` is no warm-up. |
| `cell.measure.until` | `"converged"` | The end condition. `"converged"`: every shape has `window-commits` commits in each throughput window on average. `"duration"`: exactly `duration`. `"passes"`: each worker makes one pass of its `sequence` source. `"no-locked-pass"`: each such worker makes passes until one pass takes no lock; that pass is not in the measurement. |
| `cell.measure.duration` | `"2s"` | Minimum measurement for `converged`, the measurement for `duration`. |
| `cell.measure.max-duration` | `"60s"` | Maximum model time for all conditions. |
| `cell.measure.window-commits` | 50 | For `converged`. |

`timeout` wins over `minimum`. A warm-up that ends at its timeout without a
quiet window, and a measurement that ends at `max-duration` before its
condition, are marked in the result.

## Parameters

All other parameters, with their scope and the built-in default:

| Path | Scope | Default | Meaning |
| --- | --- | --- | --- |
| `cell.collections` | seed | `"databases"` | Collections of each pool. `"databases"` gives one for each instance of the cell. |
| `seed.quiet-period` | seed | `"10s"` | Model time without splits and merges that ends the seed. `"0s"` ends the seed after its writes, without a wait and without full GCs. |
| `seed.timeout` | seed | `"180s"` | The run fails after this model time. |
| `cell.workload` | cell | none | The workload. Each cell must have one. |
| `cell.databases` | cell | 4 | Instances of a group that does not give `instances`. |
| `cell.workers` | cell | 8 | Workers of a shape whose value is `"cell"`. |
| `cell.affinity` | cell | 100 | Percent of transactions on the home collection. The others select a collection at random. |
| `cell.gc` | cell | `true` | Pause the workers after the warm-up, and run full GCs until the GC backlog is gone. Without it, the measurement follows the warm-up with no pause. |
| `cell.backup.after` | cell | none | The model time from the start of the measurement to the start of one backup of the first instance (ADR-126). The result then has `backup`, with `markMs`: the time from the first mark of the backup to the backup instant, and `durationMs`: the time of the whole backup. Writers do not wait for the backup, so its cost to a write shows as its latency in `maxMs` and as lower window counts. Without it, the cell takes no backup. |

The scope of a parameter is what it changes, not its path:

- `pools.*`, `seed.*`, and `cell.collections` are seed parameters.
- A cell parameter that decides the size of a pool is also a seed parameter.
  This is a `keys` or a source parameter of a shape on a pool without `keys`.
- With `cell.collections = "databases"`, the parameters that decide the
  instances of the cell are also seed parameters.

The seed writes only the pools of the shapes that the cells of the experiment
use. The loader checks only these shapes, workloads, and pools.

## Experiments

An experiment file has its `tags`, the values of the experiment, and `axes`:
the axes, from the outer loop to the inner loop. With no axes, the experiment
has one cell.

```toml
# An experiment of the mixed workloads at five affinities.
tags = ["area/mixed"]
include = ["../configs/common-workloads.toml"]

[cell]
workload = "low-conflict"

[[axes]]
path = "cell.affinity"
values = [0, 25, 50, 75, 100]
```

The tags are labels that `--tag` and `--exclude-tag` select experiments by.
perfbench does not interpret them. Only the experiment file can have tags, so
that it shows all the tags of the experiment: `tags` in a `--config` file or in
an included file is an error.

An axis has one of two forms:

```toml
# One parameter.
[[axes]]
path = "cell.affinity"
values = [0, 50, 100]
start = "seed"

# Coupled parameters. Each value has a label and sets one or more paths.
[[axes]]
name = "policy"
start = "seed"
values = [
  { label = "writers" },
  { label = "size-causes", set = { "cell.database.topology" = "size-causes" } },
]
```

An axis can also take its values from an axis generator, a scenario part that
gives the values of a coupled axis:

```toml
[[axes]]
name = "overlap"
generate = { contention-overlaps = { shape = "contention-rmw", max-keys = 6 } }
```

The loader replaces `generate` with the values before `--set` and `--only`, so
the result and `--only` see the generated labels. Use a generator when the
values follow a rule that a plain list repeats many times.

- A path must not be in two axes.
- An axis value wins over the value of the files. A value of the coupled form
  that does not set a path keeps the value of the files.
- A value can repeat, for example `["low-conflict", "crossing", "low-conflict"]`.

The values of `start`:

| `start` | Where the cell starts |
| --- | --- |
| `seed` (default) | A copy of the seed, with new database instances. |
| `previous` | The storage and the database instances at the end of the cell before it. |

`previous` keeps the instances, so their caches and the state of their topology
policy carry over. This is necessary for `load-shift` and `inline-pressure`. A
`previous` axis must then not change the groups, remove instances of a group,
or change `cell.database.*`, because the open instances cannot change. A group
can get more instances: the cell opens them on the storage of the cell before
it, like new clients. A change of the shapes and their workers is allowed. The
`workers` experiment of `hack/aws-bench/experiments` uses this: 1 worker opens
1 instance, and 10 workers open 5.

## Loop

The cells of a run are the nested loops of the axes, in their order:

```text
for run in 1..=runs:
    for each cell in product(axes):          # the first axis is the outer loop
        axis = outermost axis that changed since the cell before it
        if this is the first cell, or axis.start is "seed":
            state = seed(seed parameters of the cell)
        else:
            state = state at the end of the cell before it
        warm up, then measure
```

One rule decides the start of each cell: the outermost axis that changed. When
an outer axis changes, the inner axes start again from their first values.

Seeds are cached. Cells with the same values of all seed parameters use the
same seed: on storage that can fork, each cell gets a copy, and the seed runs
once for each run. On other storage, the seed runs again for each cell that
starts from the seed. So in `mixed`, the 5 affinities of each workload share
one seed, as today.

The checks before the first seed:

- An axis that sets a seed parameter, or that changes the instances or
  `cell.database`, must have `start = "seed"`.
- An axis with `start = "previous"` must be inside all axes with
  `start = "seed"`.
- Each name that a parameter uses must exist.
- Each shape must have the parameters of its kind and of its source, and no
  others.
- Each source must have enough keys for each worker, at the largest worker
  count of the experiment.

## Result

The result has `schemaVersion` 3. It has `backend`, `timeMode`,
`modelTimeSpeedup`, `latencyJitter`, the command-line `options`, and
`experiments`: one entry for each experiment, in the order that they ran.
`modelTimeSpeedup` is always 1. Results of older revisions can have another
value, for example 5 from the default compressed real time, and the readers of
the canonical plots and of the CI comparison reject them. Each entry has the `name` of the experiment, its `tags`, its resolved
`configuration`, its `axes`, and its `runs`. Each run has its cells. Each cell has:

- `labels` (the label of each axis value), `parameters` (the paths that the
  axes set, and a summary of the sources: `keys` and `shared` of an `overlap`
  source, `sharedPct` of a `stripe` source), and `start`;
- `workload`, `affinityPct`, `databases`, `collections`, and `failures`, and
  `databaseLimit` and `workersPerShape` when the workload uses
  `cell.databases` and `cell.workers`;
- `seed`: its splits, wall time, and its full GCs;
- `warmup`: wall time, splits, merges, whether it became quiet, the changes
  (splits, merges, and S3 throttles) in each second of model time of its last
  `quiet` window (`changeRate`, null
  with no full window), its GC activity, and, with `--backend=s3` and
  `--backend=fakes3`, the attempts of the S3 client in the warm-up
  (`s3Attempts`, as below); `fullGc`: the full GCs after the warm-up;
- `measure`: wall time, whether its end condition was met, its splits and
  merges, and the worker drain time after it;
- `leaves`, with `--backend=memory` only: the leaves of all collections after
  the measurement, and the entries of the largest one (`maxEntries`);
- `shapes`: for each shape of each group, its commits, whether it converged,
  the throughput windows with their `relCi`, the retries of its transactions
  in the measurement and the drain after the storage was unavailable
  (`unavailableRetries`; a transaction is retried up to 10 times, and then the
  run fails), the mean latency with its
  standard error, and the p50 and p90;
- `groups`: the counters of each instance in the measurement, with its
  shutdown, unless the next cell continues on the same instances.
- `aggregateOps` and `aggregateProtocol`: the backend operations, bytes, and
  protocol counters of the cell, for each transaction;
- `costs`: the backend requests, the body bytes, and the coordinator counters
  of each transaction, in three windows: `workload`, the shutdown of the
  instances, and both (`combined`). Body bytes are the bodies of successful
  reads and of attempted writes, without paths, headers, LIST responses, and
  transport;
- `timeline`: the splits and merges of each instance in each second of model
  time of the warm-up and the measurement;
- `s3Attempts`, with `--backend=s3` and `--backend=fakes3` only: the HTTP
  attempts of the S3 client in the measurement and the drain of its
  transactions, the opens of the instances that workers open for single
  transactions included. A cell whose end condition leaves its last pass out
  has no `s3Attempts`. The attempts are for reads (`GetObject`, `HeadObject`, and `ListObjectsV2`) and
  for writes. Each has all its attempts, and the attempts that got `503` or
  `429` (`throttled`), `409` (`conflicts`), another `5xx` (`serverErrors`),
  or no response (`noResponse`). The SDK retries reads, and the backend
  retries conditional writes, so these attempts show the retries that the
  backend operations do not.

All database instances use the production pending timeout and no clock skew
allowance, because they read one clock. Full GCs after a seed or a warm-up
stop after 600 s of wall time. In real time, every cell runs on one
multi-thread runtime.

`hack/perf/perfbench_results.py` reads the result files for the
comparison and plot tools.

## Seeds, warm-ups, and measurements

Before the cells run, the seed writes all keys and waits until splits, merges,
and garbage collection stop for `seed.quiet-period`. If that takes longer than
`seed.timeout`, the run fails. With `--backend=memory`, the cells with the same
seed share one seed, and each cell gets its own copy. With other backends, each
cell writes its keys again.

A seed transaction writes 48 keys, the default soft cap of leaf entries. A larger
transaction can leave leaves over the soft cap that split only when the load
writes them (ADR-084). A seed that sets `seed.database.leaf-max-entries` writes 64
keys in each transaction, because small transactions race the splits of small
leaves, and the tree then differs between runs.

Each cell then runs its load without measuring it. The warm-up lasts at least
`cell.warm-up.minimum`, and then until the rate of splits, merges, and S3
throttles in a `cell.warm-up.quiet` window of model time is at most `cell.warm-up.quiet-rate`,
or until `cell.warm-up.timeout`. Under load, the tree often keeps splitting, so
a loaded cell usually measures after the timeout.
`hack/perf/investigations.md` explains why the splits continue.

The measurement runs for at least `cell.measure.duration`. perfbench splits it
into 20 equal throughput windows. With `until = "converged"`, the measurement
ends when every shape has committed `window-commits` per window on average, or
at `max-duration`. A shape that reaches `max-duration` first is marked
unconverged. Its windows have fewer commits, so its throughput distribution is
noisier. The commits of the transactions that finish after the measurement are
not in a window.

A cell that continues the cell before it keeps its seed and its open
instances, so it cannot change `cell.collections`.

## Experiments of the repository

[hack/perf/README.md](../../hack/perf/README.md) lists the experiments of the
repository, their tags, and the commands of the
canonical plots. [hack/aws-bench/README.md](../../hack/aws-bench/README.md)
explains the real-S3 runner.
