# DST approach: pros, cons, and comparison

A focused assessment of GlassDB-rs's current deterministic simulation testing
(DST) approach, compared against `madsim`, `turmoil`, and `mad-turmoil`, and
graded against the five stated intents:

1. Easy to maintain (robust to changes in `tokio`, and minimal)
2. Easy to use
3. Fully deterministic and reproducible
4. Controlled exploration of schedules and faults
5. Efficient

Sources: ADR-008/010/011/012/013/048, the `rt`/`exec`/`fault` modules, and the
upstream documentation for
[`madsim`](https://github.com/madsim-rs/madsim),
[`turmoil`](https://github.com/tokio-rs/turmoil), and
[`mad-turmoil`](https://github.com/s2-streamstore/mad-turmoil). The Turmoil
assessment includes the filesystem simulation added in 0.7.1.

## TL;DR

The current approach is a **minimal in-repo deterministic executor** (~600 LOC)
that redirects runtime-dependent operations and reuses the runtime-independent
parts of `tokio`. Object-store faults are injected at the `Backend` trait rather
than through a simulated network. ADR-048 applies the same principle to the
optional disk cache through a narrow byte-level media model rather than a
general simulated filesystem. For _this_ system — a **library over object
storage** where database instances coordinate only through the store and there
is no peer-to-peer network — it scores best on determinism, schedule control,
and efficiency. The full media-fault space is explored against
`PersistentCache`; `CachedStore` uses selected faults, and every generated
database workload runs both without L2 and with L2 under basic media faults. This costs ownership of a small executor, media model, and `--cfg
sim` seam.

| Criterion                             | Current (in-repo `DetExecutor`)                                                        | madsim                                                                 | turmoil                                                                    | mad-turmoil                                                                 |
| ------------------------------------- | -------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | -------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| Maintainable / minimal / tokio-robust | **Good** — small and owned; but bespoke executor/media + `tokio_unstable` coupling     | **Partial** — large dependency that re-implements Tokio's runtime      | **Good** — tokio-org maintained; filesystem surface is new and unstable   | **Partial** — small crate but global `libc` interposition + young 3rd-party |
| Easy to use                           | **Good** — distinct `exec`, `rt`, entropy, and media seams + `--cfg sim`; users unaffected | **Partial** — `--cfg madsim` + tokio alias; cloud backends excluded    | **Partial (here)** — useful filesystem shim, mismatched host/runtime model | **Partial** — turmoil structuring + `main()` init incantation               |
| Fully deterministic & reproducible    | **Strong** — verified by byte-identical op streams of repeated runs; owned input streams | **Good** — but leaks tokio's `select!`/`watch` RNG until tamed         | **Partial** — seeded model does not close application entropy/time leaks   | **Strong** — closes turmoil's `libc` leaks; trace-diff meta-test            |
| Schedule and fault exploration        | **Strong** — PCT depth bound + schedule/backend/media tapes                            | **Weak** — own seeded scheduler, not byte-guidable                     | **Weak** — own seeded scheduler and event sampling                         | **Weak** — same as turmoil                                                  |
| Efficient                             | **Strong** — single thread, narrow in-memory models, virtual time                      | **Partial** — full runtime + simulated net + RPC                       | **Partial** — per-host runtimes and general network/filesystem models      | **Partial** — turmoil overhead + cheap overrides                            |

## Tests structure

Driven by `make test-sim`. The target selects the `sim` integration test target
in each participating crate and applies the `sim_test` substring filter to test
names. This filter prevents ordinary unit tests from running under `--cfg sim`
while the simulation lint still compiles their simulation branches.

It's therefore required to place deterministic tests in a module named
`sim_tests` (or using `tests/sim/main.rs`), and start the source root with
`#![cfg(sim)]`.

Simulation tests outside such a module compile but do not run through
`make test-sim`. The ordinary test suite enforces these rules with
[`simulation_test_policy.rs`](../../crates/glassdb/tests/simulation_test_policy.rs).

### Database workloads

Each database workload drives several logical clients as separate tasks, each
with its own operation order and model identity. Clients are paired onto shared
database instances, so one input exercises both concurrent coordinator rounds
inside an instance and independent instances over one backend. Each instance
owns its caches, backend transport, and crash/restart lifetime: a crash
interrupts the streams of that instance, and a restart continues each stream
after its last attempted operation. In a quarter of the runs, the seed gives
the instances and the observer a small decoded cache, so that they evict
states. The default size holds every decoded state of a workload. The optional
cycle observer uses a separate
instance and a faultless transport. Generated streams can be empty, and
per-client operation counts are bounded, so small cases stay easy to generate
and minimize and the exact-history checker stays affordable. This fixed pairing
does not cover three clients sharing one instance, or three independent
instances.

Virtual time advances only while every task waits. Each instance transport
therefore adds a short latency to every request and reply, also in runs without
faults, so that the timers of background work (restructurer sweeps, structural
recovery, GC) elapse while the clients run. The fault tape and the seed select
each latency. A workload that exists to exercise splits, merges, or stages
without room in their leaf (ADR-093) uses `Covered`, which fails a run without
faults that makes no such change. A schedule can delay a change past the end of
its run, so a PCT sweep of a `Covered` workload fails only when too few of its
runs without faults that finish in time make the change. This catches a change
that stops in most schedules.

Each PCT sweep runs consecutive seeds from a random start seed, so that
different test runs explore different schedules. A failed run names its seed,
and `pct_assert` with that seed reproduces it. A failed `Covered` sweep names
the values of `GLASSDB_PCT_SEED_START` and `GLASSDB_PCT_SEEDS` that reproduce
it.
To find the protocol branches that no sweep reaches, see
[How to find the protocol decisions that the simulation tests do not reach](decision-coverage.md).

Each instance also bounds its foreground client work in virtual time. On expiry
it interrupts the client tasks and leaves unfinished operations in doubt. The
bound never applies to verification: a fresh instance still checks completed and
in-doubt operations, so a foreground progress failure cannot hide a consistency
failure.

These workloads check consistency through public state and transaction
histories. Maintenance scenarios are in scope when they can change those
results — deleting a transaction body still required by a current key writer
must be detected — while leaked records and incomplete physical cleanup alone are
not. Inline values and tombstones can have valid direct writers, so a writer
identity without a record is not by itself a consistency failure.

The history target additionally generates collection lifecycle operations
(creation, drop, recreation, nested children, collection values) on shared
names, and can couple them with a key write in another collection or an explicit
abort. Its model checks public results and full shared directory membership as
well as values. It classifies errors and possible outcomes only from public
results, never from transaction records, locks, caches, or monitor state. After
an unavailable or in-doubt result, the client keeps using the same instance
unless a crash interrupts it, and the failed operation stays consumed: an
in-doubt operation may commit once or not at all, and later public observations
constrain that choice.

A history program with no writes can also run as a stale read-only transaction
with a zero or an unbounded staleness. With a zero bound, the checker places it
as a transaction. With an unbounded staleness, the program runs through the
shared view of its database instance (`HistoryView::Shared`) or through a new
view (`HistoryView::New`), and it can take a past position. It follows only the
earlier programs of the same shared view and the earlier commits of the
instance that wrote what it observes. A restart opens a new instance with a new
shared view, so these orders do not cross a crash. The checker does not check
that a program never reads an older state of a key than an earlier program of
the instance saw. Integration tests check that. Finite bounds above zero depend
on time and are not generated.

### What makes the sweeps find bugs

In December 2026, a mutation experiment measured which methods find new
bugs. It made 100 one-line mutants at the protocol decisions of
`glassdb-trans`. After it removed the mutants that change nothing, that change
only cost or counters, or that change test code, 69 real faults remained:

- PCT sweeps of every workload detected 48 of them with 256 seeds, and 50 with
  4,096 seeds.
- The bounded explorer of small scenarios detected 17 with 3,000 runs per
  scenario, and no more with 30,000. PCT with 256 seeds detected all 17.
- Of the 19 faults that no sweep detected, 9 leave a wrong state that no check
  reads, 6 need a rare race, and 4 need a state that no workload makes.

A review of 16 earlier bug fixes gave the same result. Twelve of those bugs
escaped because no check read the wrong state or the slow progress, and four
needed more seeds. So the checks and the workloads decide what the sweeps
find, more than the schedule search does. To find a gap, change one protocol
decision at a time and run the sweeps. A change that no sweep detects, and that
changes more than cost or counters, shows a missing check or workload.

### Bounded exploration of small scenarios

PCT samples schedules of large workloads. The tests in
[`schedules.rs`](../../crates/glassdb/tests/sim/sim_tests/schedules.rs) run
small scenarios of two or three transactions under the combinations of choices
with the fewest deviations from the default (`glassdb::exec::explore`). The
choices are the task schedule and, for each backend operation, when it lands,
if it fails before it lands, when its reply comes, and if the reply is lost.

The explorer runs the plans level by level: the default, then every plan with 1
deviation, then every plan with 2 deviations, and so on. Each scenario has a
budget of `DEFAULT_RUNS` runs. `GLASSDB_EXPLORE_RUNS` sets a different budget,
for example in the daily job of [`pct.yml`](../../.github/workflows/pct.yml).
If the next level does not fit in the rest of the budget, the explorer runs a
random sample of it. Each scenario sets the number of deviations that must fit
completely, and fails if the budget is too small for it.

A scenario can start a transaction at a backend event, for example when a leaf
CAS or a split starts. A scenario that exists to reach a split, a merge, a stage
without room in its leaf, or a wound fails if no explored run reaches it. A
wound shows as a write with a wounded status that lands in the record of a
transaction of another database instance, while the transactions run and within
one pending timeout of their start. The owner of a record is an instance that
tries to write the record with a status that is not wounded. It can try after a
blind wound created the record. Recovery of an expired transaction writes the
same status, but only after a pending timeout without a refresh, and a
transaction can run longer than that when it waits.

The scheduler can switch tasks only where a task waits. In one instance, the
coordinator and the local locks order the transactions, and a transaction body
that reads from the cache stages its writes without a wait. So the waits for
backend operations decide most of the points where transactions interleave,
and the explorer chooses their order too.

A failed test prints the variables that repeat the exploration, and the plan of
the run that failed:

```text
exploring with GLASSDB_EXPLORE_RUNS=500 GLASSDB_EXPLORE_SEED=3002378422548930898
the run of the plan "9:2,11:2" failed
```

Each plan is a list of `decision:choice` pairs. To run only that plan, set
`GLASSDB_EXPLORE_PLAN` and select the test that failed:

```sh
RUSTFLAGS="--cfg sim --cfg tokio_unstable" \
GLASSDB_EXPLORE_PLAN=9:2,11:2 \
cargo test --profile sim-test -p glassdb --test sim \
    --features glassdb-storage/sim,glassdb/sim \
    sim_tests::schedules::an_older_transaction_wounds_a_younger_holder
```

A failure in a level that the explorer samples shows only in some test runs.
To repeat the same sample, set the two variables of the first line.

## The four approaches in one paragraph each

- **Current — in-repo `DetExecutor` (ADR-011).** A single-threaded executor with
  a pluggable `Scheduler` controls task **poll order when tasks suspend**.
  `exec::{block_on_with, TapeScheduler, PctScheduler}` configures each run;
  `rt::{spawn, sleep, Instant, timeout}` provides services inside it, and the
  entropy facade selects the run's seeded stream. `tokio::sync`,
  `tokio::select!`, and `tokio_util::CancellationToken` are reused as-is. Time
  is virtual, entropy is a seeded RNG, and tokio's own `select!` branch RNG is
  seeded via `RngSeed`. Two schedulers provide a **schedule-tape** (fixed
  bytes choose the next task) and **PCT** (randomized priorities + change
  points). `FaultBackend` consumes an independent backend-fault tape for request
  delays, failures, and reply delays. A delayed reply retains the result
  selected by the backend, including unchanged and absent read results, while
  other operations proceed. ADR-048 adds a third media-fault stream and a
  byte-level `SimMedia` for the optional disk cache. Active only under `--cfg
  sim`; production is plain `tokio` plus `FileMedia`.

- **madsim.** A "magical deterministic simulator" that **re-implements** the
  tokio runtime, timer, `tokio::sync`, _and_ a full simulated network stack with
  RPC and node lifecycle (`kill`/`restart`/`pause`). Activated by `--cfg madsim`
  with a `tokio = madsim-tokio` alias across every crate. This was GlassDB-rs's
  original substrate (ADR-008).

- **turmoil.** A tokio-team framework for **distributed-systems** testing: each
  host runs on its own current-thread, time-paused tokio runtime, stepped a
  fixed tick at a time. A seeded RNG drives a simulated network, and its
  unstable filesystem shims model pending and synchronized bytes,
  crash/bounce, and torn-write faults. It controls host events and I/O rather
  than intra-host task poll order, and does not close application entropy and
  host-time leaks by itself.

- **mad-turmoil.** A small crate that adds **madsim-style determinism to
  turmoil** by overriding `libc` symbols (`clock_gettime`, `getrandom`,
  `getentropy`) plus seeding `fastrand`, closing the leaks turmoil has alone.
  Sim-binary-only. It keeps turmoil's host/network/filesystem model; it makes
  that model reproducible rather than adding interleaving control.

## Why the architecture matters here

GlassDB coordinates through **object storage**. Database instances never talk
to each other; the shared, contended correctness boundary is the store. The
optional disk cache adds disposable local persistence but no new coordination
authority. Those facts drive the comparison:

- The meaningful fault boundary is **one database instance's transport to the
  store**, which is exactly the `Backend` trait. The current `FaultBackend`
  injects request and reply delays, dropped-request, lost-ack, and sustained
  per-instance outages. This middleware also runs under ordinary `#[tokio::test]`.
- A **simulated network is largely wasted** here. turmoil/mad-turmoil's core
  value (a network between hosts) has nothing to bite on; you'd be simulating the
  HTTP/socket layer to object storage purely as overhead. madsim had the same
  problem in reverse: ADR-008 had to **manufacture** a network (one DB per node,
  an RPC `NetBackend`) just to make faults meaningful.
- The disk cache is the important exception: a simulated durable byte store is
  directly useful. Turmoil's filesystem is relevant prior art, but its general
  host/filesystem model and durability policy are broader and different from
  the one exclusively owned cache container. ADR-048 keeps the existing guided
  scheduler and adds only that narrow media seam.
- Media durability and corruption are explored primarily at the
  `PersistentCache` boundary. Selected `CachedStore` simulations cover
  currentness and invalidation. Rather than maintain a separate full-database
  cache workload, each generated transaction workload runs once cache-free and
  once with `SimMedia`; that paired run uses only delay and pre-effect error
  injection from its independent media stream. This
  preserves broad identity, timeline, lifecycle, and crash/reopen integration
  without multiplying those workloads by the complete media-fault space.
- The bugs the DST hunts live in the **order of shared-state accesses** (a write
  landing between another tx's read and validate). Catching those needs control
  of _task interleaving_, which only the current executor provides directly.

## Criterion-by-criterion

### 1. Easy to maintain (robust to tokio changes, minimal)

- **Current — Good.** ~600 lines of in-repo executor/scheduler/timer, zero
  external runtime dependencies, trivially forkable and auditable. It
  deliberately redirects only the two seams that need it (`spawn`, `time`) and
  reuses the _stable, runtime-agnostic_ part of tokio (`tokio::sync`) — the very
  surface the others spend most of their code re-implementing. ADR-013 adds a
  source-level guard (`runtime_seam.rs`) plus scheduler/executor unit tests so
  drift fails near its source.
  - _Cons:_ it is still a **bespoke async executor** that must stay faithful to
    tokio's semantics (spawn-from-task, `JoinHandle::abort` as drop-cancel,
    waker routing), and it leans on **`tokio_unstable`** (`RngSeed`) and the
    `coop::unconstrained` + current-thread `block_on` trick to seed the
    `select!` RNG. "Minimal in LOC" is true; "no fidelity burden" is not.

- **madsim — Partial.** A large, deep dependency that re-implements the runtime,
  timer, and network. Its broad compatibility surface must track Tokio and is
  materially harder to audit or fork than the in-repo executor. It also forces a
  Tokio alias across the whole workspace and excludes crates it cannot build,
  such as the cloud SDKs.

- **turmoil — Good.** Maintained by the tokio org and far smaller than madsim, so
  it tracks tokio well. Its filesystem support materially broadens its useful
  scope, but remains explicitly unstable and still leaves application
  determinism and poll-order exploration to the user.

- **mad-turmoil — Partial.** ~10 KB crate, but its mechanism is **global `libc`
  symbol interposition**, which is inherently platform-specific (Linux vs macOS
  differ) and sensitive to _how_ dependencies happen to fetch entropy/time (the
  `getrandom`/`rand` version churn is a live concern). It is young (2025) and
  third-party (S2), and pins `turmoil ^0.7`.

### 2. Easy to use

- **Current — Good.** Simulation harnesses call
  `exec::{block_on_with, TapeScheduler, PctScheduler}` to configure runs;
  engine code calls `rt::{spawn, sleep, Instant, system_now}` for in-run
  services, while entropy callers use the separate entropy facade. The runtime
  seam is enforced by a test. Tests run the _real_ engine suite under
  `--cfg sim`; library users see nothing. Faults are ordinary `Backend`
  middleware. Focused simulation tests run the real engine inside the
  deterministic executor, while a separate lint pass compiles all simulation
  branches. _Cons:_ these seams are a standing discipline, and the sim build
  needs `--cfg sim --cfg tokio_unstable`.

- **madsim — Partial.** Requires `--cfg madsim`, the workspace-wide tokio alias,
  and excluding anything that can't compile against fake-tokio (the s3/gcs
  backends). Invasive at the build level.

- **turmoil — Partial (for this system).** The full framework asks applications
  to run as host/client futures and swap in its I/O shims. Its network remains
  unnecessary for GlassDB, but its positioned-I/O filesystem shim is close
  enough to the disk cache to be useful prior art or a future independent
  adapter. Adopting the full runtime would still replace the guided scheduler,
  while using only the filesystem would require adapting its unstable
  durability and crash controls to GlassDB's media-fault tape.

- **mad-turmoil — Partial.** Inherits turmoil's structuring requirement and adds a
  `main()` init incantation (`set_rng`, `fastrand::seed`, `SimClocksGuard`) that
  must be sim-binary-only. Reasonable for a network service; awkward for a
  library.

### 3. Fully deterministic and reproducible

- **Current — Strong.** Scheduling, time, entropy, _and_ tokio's `select!` branch
  RNG are all pure functions of the input; the HashMap-iteration leak is
  neutralized by path-sorting at the four commit-path sites. Crucially this is
  **verified**, not asserted: `RecordingBackend` checks two same-tape/seed runs
  emit a **byte-identical backend-op stream** (with and without faults, tape and
  PCT), and the generated cache programs run twice and compare their traces.
  A failing run reproduces exactly from its seed at the same code.
  - _Honest caveat:_ determinism is **scoped** to this model. By design it does
    not expose real multi-threaded data races, OS scheduling, real cloud-SDK
    behavior, or network partitions outside the `Backend` fault model (ADR-013
    "residual limits").

- **madsim — Good, with a catch GlassDB hit firsthand.** It deterministically
  controls spawn/time/sync/net, but does **not** seed tokio's thread-local
  `select!`/`watch` RNG — ADR-008 §5 found this was the _dominant_ non-determinism
  source once clients talked over the simulated network, and had to fix it with
  `biased` selects and `Notify`-based cancellation. So madsim alone is not "fully
  deterministic" for code that uses non-biased `select!` or `watch`.

- **turmoil — Partial.** A fixed builder seed controls Turmoil's own choices, but
  application `HashMap` randomness, `getrandom`, and host time still require
  discipline or interposition. This is precisely the gap mad-turmoil targets.

- **mad-turmoil — Strong (for its model).** Closes turmoil's `libc`-level leaks;
  S2 reports a CI meta-test that reruns a seed and diffs TRACE logs "down to the
  last bytes on the wire." But note the _granularity_: it makes whatever tokio's
  single-thread scheduler and the network sim produce **reproducible** — it does
  not **control** task interleaving, so the _space explored_ is whatever that
  stack happens to generate.

### 4. Controlled exploration of schedules and faults

This is the current approach's clearest win, and the reason it exists.

- **Current — Strong.** **PCT** sweeps run each workload under one schedule
  per seed, with a provable lower bound on catching depth-`d` bugs. Half of
  the seeds target depth 3, and the rest depth 4 or 5. They run
  written workloads, and workloads that the `Arbitrary` decoders generate from
  each seed. The seed also selects the faults: which ops delay, drop, or lose
  their ack, and the client operation at which an instance crashes or an
  outage opens. A crash or an outage can thus land in any part of a run,
  whatever its length. A **schedule tape**
  (`tape[pos] % ready.len()` chooses the next task) and a **fault tape** let a
  test fix one interleaving and one fault schedule. All replay byte-for-byte.
  Coverage-guided fuzzing over the same tapes was removed: on reintroduced bugs
  it found far less than PCT
  ([ADR-112](../adr/112-pct-sweeps-replace-coverage-guided-fuzzing.md)).

- **madsim / turmoil / mad-turmoil — Weak.** All three **seed their own
  schedulers** and expose no "consume _these_ bytes to pick the next task" hook
  (ADR-011 calls this out as a primary reason to build in-repo). They give
  seed-breadth _random sampling_ of schedules and I/O events, not a fixed
  interleaving, and none offer a PCT-style depth guarantee out of the box.
  Bending them to a tape or to PCT would mean re-plumbing their scheduler,
  defeating the point of adopting a blessed substrate.

### 5. Efficient

- **Current — Strong.** Single-threaded, in-process, in-memory backend, virtual
  time (sleeps are free; the clock jumps to the next timer only when nothing is
  runnable), and **no network stack, sockets, or serialization** on the hot path.
  A deterministic step-budget catches livelock instead of hanging. This is the
  cheapest of the four _for this engine_, and per-run cheapness is what lets the
  FoundationDB-style "many seeds, long runs" model pay off.

- **madsim — Partial.** A full runtime plus a simulated network and RPC layer; the
  ADR-008 topology added per-op RPC and (de)serialization across simulated links.

- **turmoil / mad-turmoil — Partial.** Each host is its own Tokio runtime stepped
  per tick. The full framework's network and general filesystem are more work
  than GlassDB's `Backend` middleware and single-container `SimMedia`.
  `mad-turmoil`'s `libc` overrides themselves are cheap, but the Turmoil
  substrate cost remains.

## Net assessment of the current approach

**Pros**

- Directly **controls task interleaving**, which is where the target bugs live,
  and is the only one of the four that makes that control **fixable** (schedule,
  backend-fault, and media-fault tapes) and **smartly sampled** (PCT).
- **Fully and verifiably deterministic** for its model (byte-identical op streams
  of repeated runs), including the tokio `select!`-RNG and HashMap leaks the others
  trip on.
- **Minimal and owned**: no heavy external simulation runtime, trivially forkable,
  production stays on stock tokio behind `--cfg sim`.
- **Efficient and well-matched** to the actual boundaries: object-store faults
  live at `Backend`, while persistent-cache faults live at the narrow
  `CacheMedia` seam. Full media faults run against the isolated cache; broader
  layers retain only the profiles needed for their integration invariants.

**Cons / risks**

- A **bespoke executor** is a standing correctness dependency: it must stay
  faithful to the tokio semantics the engine relies on. This is mitigated, not
  removed, by the suite gate + seam guard.
- Couples to **`tokio_unstable`** (`RngSeed`) and a couple of `block_on`/`coop`
  implementation details — an unstable surface that could shift.
- A standing **`rt` seam discipline** (no direct `tokio::spawn`/`time`/wall-clock
  in engine paths), enforced by a source-level test.
- The byte-level media model is another owned correctness dependency and cannot
  reproduce platform-specific filesystem allocation, locking, or kernel
  writeback behavior. Real-filesystem tests remain necessary.
- **Scoped determinism**: no real multi-thread data races, OS scheduling, real
  cloud-SDK behavior, or true network partitions; the schedule space is sampled,
  not exhausted.

**Where the alternatives would still win.** If GlassDB needed a real SDK client
over a simulated network, or a broad POSIX-like filesystem shared by many files
and hosts, Turmoil — optionally hardened with mad-turmoil — would be the
better-matched tool. ADR-011 parks it as a future network option, and ADR-048
keeps its filesystem usable as prior art or a future independent adapter. For
the current objectives (guided transaction interleavings and deep
single-container cache recovery), the in-repo executor remains the stronger
fit, with ownership of the narrow media model as the conscious trade.
