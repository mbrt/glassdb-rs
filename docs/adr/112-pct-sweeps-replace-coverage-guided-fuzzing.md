# ADR-112: PCT sweeps replace coverage-guided fuzzing

## Status

Accepted — implemented.

Supersedes the libFuzzer parts of
[ADR-008](008-deterministic-simulation-fuzzer.md),
[ADR-011](011-guided-interleaving-executor.md),
[ADR-013](013-deterministic-scheduling-test-coverage.md), and
[ADR-048](048-simulation-aware-disk-cache-media.md): the fuzz targets, the
committed corpus, its replay, and the nightly fuzz job. The deterministic
executor, the schedule and fault tapes, PCT, and the workload decoders stay.

## Context

The simulation had two ways to search for bugs:

- **libFuzzer** ran fuzz targets on generated workloads, and mutated the
  schedule, the faults, and the cache media from the input bytes. It kept the
  inputs that reached new code in a committed corpus, and each test run
  replayed that corpus.
- **PCT sweeps** run written workloads under one PCT schedule for each seed.

From July to September 2026, libFuzzer found most of the concurrency bugs. In
November it found none, and the nightly PCT sweep found most of them.

### The experiment

We put 12 fixed bugs back into the code. libFuzzer first found 4 of them, the
PCT sweep 5, and review 3. Each method ran 3 times on each bug and 3 times on
the code without a bug, on 6 cores:

- **A, libFuzzer:** all fuzz targets for 200 seconds, from the corpus.
- **B, PCT on written workloads:** the simulation tests, 7168 seeds each.
- **C, PCT on generated workloads:** the workloads of the fuzz targets,
  generated from each seed, 40960 seeds each.

The machine was loaded, so B and C had about twice the search time of A. Each
cell gives the runs, out of 3, that found the bug:

| Bug | First found by | A: search | A: corpus replay | B | C |
| --- | --- | --- | --- | --- | --- |
| blind write after an in-doubt CAS | libFuzzer | 1 | 0 | 3 | 3 |
| scan certified without the installed membership version | libFuzzer | 0 | 0 | 0 | 2 |
| in-doubt CAS not in doubt before it is fenced | libFuzzer | 0 | 0 | 2 | 3 |
| writer that races a collection drop gets `StaleCollection` | libFuzzer | 0 | 3 | 3 | 2 |
| body replay loses its directory holds | PCT | 0 | 3 | 3 | 3 |
| recovery deletes a split sibling that a merge drained | PCT | 0 | 0 | 1 | 0 |
| leaked wound of a reclaimed commit gives an error | review | 0 | 3 | 0 | 0 |
| collection or node created again repeats state 0 | review | 0 | 3 | 1 | 0 |

No method found the other 4 bugs, and no method failed on the code without a
bug. The results show:

- The libFuzzer search found a bug in 1 run of 36. A libFuzzer input takes
  about 20 ms, and a PCT run takes 1 to 3 ms.
- B and C find different bugs. Only C found the scan bug. B found the bugs
  that need a merge or a collection created again, which generated workloads
  seldom make.
- A replay of the corpus found 4 bugs, but the regression test of each fix
  also finds each of them.
- Three runs for each cell show only large differences, and 12 bugs are a
  small sample.

### The cost of the corpus

The corpus has about 12,800 files, and its replay adds 30 seconds to each test
run. A nightly job commits to it with a token that can push to `main`. The
fuzz targets also need a nightly toolchain.

## Decision

1. Delete the fuzz targets, the corpus, its replay, and the nightly fuzz job.
2. Generate database workloads from a seed, with the workload decoders. Run
   each one under the PCT schedule of the seed, without and with the
   persistent cache, without faults and with faults.
3. Generate persistent-cache programs from a seed, and run each one under the
   PCT schedule of the seed.
4. Delete the code that only the fuzz search used.
5. The nightly job runs all sweeps with many more seeds. Each sweep starts at
   a random seed, so a run on unchanged code still explores new schedules.

### Generators must aim at rare states

Uniform random input does not make useful cache programs. A program must write
a record, damage it, and read it back while the cache is enabled. With uniform
media faults, the first failure turns the cache off. So the cache program
generator weights its commands, uses few databases and paths, mixes media
fault modes from none to uniform, and damages only written data.

A bug that removes both integrity checks of a record shows the effect. Before
these changes, 20,000 seeds did not find it, but a corpus input did. After
them, about 1 seed in 300 finds it.

## Consequences

- Test runs are faster, and the repository no longer carries the corpus.
- A failure names its seed, and the seed reproduces it. A seed reproduces a run
  only at the same code, as a corpus input did.
- The search no longer learns from coverage. Each generator must reach rare
  states by its distribution, and a new workload needs the same care.
- Each bug that a sweep finds needs its own deterministic regression test,
  because no corpus keeps the input.
- The nightly job runs more sweeps, so it takes about twice as long. It must
  stay below its timeout.
- The CI credentials of the fuzz job are no longer in use.

## Alternatives considered

- **Keep the fuzz target of the persistent cache only.** Its corpus found a
  bug that the first cache program generator did not. The tuned generator
  finds it, so the target does not pay for its toolchain and corpus.
- **Keep the corpus as a fixed regression suite, without the search.** The
  regression tests of the fixes find the same bugs, without the 30 seconds.
- **A property-based testing library.** It would replace the generators, but
  not the scheduler or the oracles. The workload decoders already generate
  the workloads. It can be a follow-up.
- **A model of the protocol, for example in TLA+.** No method found 4 of the
  12 bugs. A model checks the design, not the code, so it is a separate
  follow-up.
