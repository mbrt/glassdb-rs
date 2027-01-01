# Performance investigations

This is the log for manual performance investigations. Entries may describe
temporary instrumentation, inconclusive variants, and design candidates.

This file is evidence, not a record of accepted behavior:

- [`docs/guides/perf.md`](../../docs/guides/perf.md) records metrics for landed
  performance-affecting changes.
- ADRs record significant decisions once accepted.

## 2027-01-01: a new snapshot directly after a miss

Status: complete. The base is `ee8f5807f`. The target takes a new snapshot directly after a
miss, if the last call of the view used a snapshot
([ADR-137](../../docs/adr/137-a-view-that-uses-snapshots-takes-a-new-one-after-a-miss.md)).
The milder variant takes one after the first failed validation that follows a miss.

**The click-stream query after a new collection**, `glassdb-example-clickstream --seconds 90`,
with one or two such queries in each run:

| Version | Runs | Query after a new collection |
| --- | --: | --: |
| Base | 4 | 4.8 to 7.2 s |
| One failed validation | 3 | 2.3 to 4.3 s |
| Target | 7 | 1.6 to 2.6 s, and 4.3 s one time |

One more run of the milder variant shared the processor with a benchmark. Its slow query
took 5.5 s, and the table does not include it.

A trace of three runs of the target shows one miss and one new snapshot for each such
query. The snapshot took 0.6 to 0.7 s. These runs did not repeat the query of 4.3 s, so its
cause is not known.

**Views that read random keys**, `stale-reads-random-keys --runs=8 --time=virtual
--latency-jitter=true`, as the median and the range:

| Bound | Version | Reads/s | Worst read | Writes/s |
| --: | --- | --: | --: | --: |
| 1 s | Base | 6.3 (5.1 to 9.1) | 2.9 s | 225 |
| 1 s | Target | 3.0 (2.9 to 4.0) | 3.0 s | 225 |
| 5 s | Base | 7.2 (5.4 to 9.3) | 3.5 s | 224 |
| 5 s | Target | 3.5 (2.5 to 4.3) | 3.7 s | 222 |

- The milder variant lost the same share of the reads in four runs of an earlier version
  of this experiment.
- `stale-reads-view`, `stale-reads-view-foreign`, and `stale-reads-shared-leaves` show no
  clear change in six runs.
- A query larger than the cache still takes 5.0 s, with read locks at the end.

## 2027-01-01: large queries on the merged snapshots

Status: complete. The engine is `b1cd81cbd`, with ADR-133 and ADR-136. All runs use the S3
latency model on the memory backend. `stale-reads-hot-keys` has the results for a small
query ([perf.md](../../docs/guides/perf.md)).

### The click-stream example

`glassdb-example-clickstream --seconds 90` reads the whole pipeline every second, in one
transaction on a view with a bound of 5 s. 10,000 streams write at the same time. Up to
30,000 micro-batches wait for the archiver. Three runs, with 62 to 65 queries each. The latency
includes the read of the archive files from the local disk:

| Query | Latency |
| --- | --: |
| First of the instance | 2.9 to 3.1 s |
| First after a producer starts a new collection, once in each run | 5.3 to 7.2 s |
| Others, median | 0.14 to 0.16 s |

The 99th percentile of the click-to-rollup lag was 2.9 to 3.4 s. Five earlier runs without
queries had 2.7 to 3.1 s. Each query counted each click once.

- **A new collection is slow.** The shared snapshot does not have the new collection, so
  the query runs again without a snapshot. Three validations fail, and each body
  execution reads thousands of new transaction records. This takes 4 to 6 s. Then the
  new snapshot takes about 0.7 s. An earlier version took a snapshot directly after the
  miss, and needed 1.5 to 2 s. That version took snapshots that other loads did not
  need, so ADR-133 rejects it.
- **Files outside GlassDB need their own rule.** The compactor deleted the small files
  directly after a compaction. A query on a stale view then missed a file, and read
  again with a shorter bound, which the shared snapshot did not satisfy. In the worst
  case, this took 24 s. Now the compactor keeps replaced files for 30 s.

### Queries larger than the cache

A temporary harness read all keys of a collection in one transaction every 0.5 s for
22 s, on a view with a bound of 5 s. Another instance wrote random keys. One run each:

| Data | Writes/s | Cache | First query | Later, median | Read locks |
| --- | --: | --- | --: | --: | --- |
| 1,000 values of 4 kB | 200 | 64 MiB | 1.7 s | 6 ms | no |
| 1,000 values of 4 kB | 200 | 2 MiB | 7.5 s | 5.0 s | yes |
| 1,000 values of 4 kB | 200 | 2 MiB and disk | 1.7 s | 0.13 s | no |
| 200 values of 100 kB | 50 | 512 MiB | 2.1 s | 4 ms | no |
| 200 values of 100 kB | 50 | 8 MiB | 5.0 s | 2.9 s | yes |
| 200 values of 100 kB | 50 | 8 MiB and disk | 3.0 s | 0.04 s | no |

- If the cache cannot hold the query, each call takes three snapshots that lose objects,
  and then uses read locks. A disk cache avoids this.
- Large values need no special care: each transaction record is its own cache entry.

### Listings

Each snapshot lists its instant bodies once, to delete them. In `stale-reads-hot-keys`,
the instance of the reader made 11 to 19 list requests in 20 s. Without snapshots, it made
5 to 11.

## 2026-12-29: a stale view falls back to a snapshot

Status: accepted
([ADR-133](../../docs/adr/133-stale-views-fall-back-to-a-snapshot.md)). A stale view
that takes read locks on busy leaves waits up to 32 s. With a snapshot, only its first
read waits, for 0.5 to 2.7 s.

### Setup

A temporary harness read 10 keys in 10 leaves in one read-only transaction, with
the S3 latency model on the memory backend, in real time. All writes came from
another database instance. A stale view had a bound of 5 s. Each run took 20 s. The
cases with 200 writes/s ran 11 times, and the others 1 to 4 times.

The prototype covered point reads only. It did not wait for the writers that held a
lock when a mark landed, and writers did not wait for the instant. ADR-133 needs both, so
see the second prototype below. It ran on a commit before the split of the backup code into modules.
Later runs of the read locks on `6b1e4ab` gave the same picture. The prototype did
not run there.

### Results

Worst read, with all writes on the same 10 keys:

| Read | Read locks | Snapshot | Snapshot, renewed |
| --- | --: | --: | --: |
| Stale view, 200 writes/s | 10 to 32 s | 1.0 to 3.4 s | 1.0 to 3.6 s |
| Stale view, 50 writes/s | 0.4 to 0.5 s | 0.6 to 0.7 s | 0.5 s |
| Strong read, 200 writes/s | 18 to 26 s | 1.8 to 2.4 s | not measured |
| Strong read, 50 writes/s | 0.5 s | 0.7 s | not measured |

With the renewal, the worst read is always the first one of the view.

Median commits of the writers for each second:

| Load | No reader | Read locks | Snapshot |
| --- | --: | --: | --: |
| 200 writes/s on 10 keys | 191 | 119 | 148 |
| 200 writes/s over 300 keys | 200 | 200 | 200 |

- The marks of 10 leaves took 0.3 s at the median and 1.8 s at worst, at 200
  writes/s.
- A renewal of ten leaves took about 14 to 24 writes.
- The target of 1 s for the first read is not met.

### Second prototype: who waits, and who is wounded

The second prototype ran on 2026-12-30 on `35b05b9`, with the same setup. It had both
waits of ADR-133. One stale view was kept for the whole run, without a renewal. The
transfers read and write two of the 10 keys, and no snapshot had a wrong total. Each case
ran 2 to 8 times.

If all writers wait for a pending snapshot and the snapshot waits for all writers, each
run with transfers stopped in a deadlock. The other rules did not:

- **Always wound:** the snapshot wounds each writer that its marks find.
- **Priority:** wound-wait in both directions, with the start of the reading transaction.
- **Head start:** the same, but the snapshot counts as 5 s or 15 s older.
- **Participants:** the rule of backups (ADR-132, ADR-134).

Worst read of a run, in seconds. 50 transfers/s and 200 writes/s are more than the keys
can take, so the writers wait in a queue:

| Rule | 20 transfers/s | 50 transfers/s | 100 writes/s | 200 writes/s |
| --- | --: | --: | --: | --: |
| Read locks | 8.0 to 9.1 | 31, and one run without an end in 60 s | 0.7 to 1.5 | 22 to 25 |
| Always wound | 1.7 to 1.9 | 1.3 to 1.9 | 0.8 to 1.0 | 1.2 to 1.3 |
| Priority | 2.2 to 2.9 | 21 to 33 | 0.9 to 1.1 | 4.2 to 12 |
| Head start of 5 s | 1.0 to 1.7 | 13 to 16 | 0.9 to 1.2 | 4.0 to 5.2 |
| Head start of 15 s | 1.1 to 1.9 | 1.3 to 3.2 | 1.2 to 1.3 | 1.0 to 2.0 |
| Participants | 2.1 to 3.2 | 2.4 to 3.5 | 1.1 to 1.7 | 1.4 to 2.4 |

99th percentile of the writers, in seconds:

| Rule | 20 transfers/s | 50 transfers/s | 100 writes/s | 200 writes/s |
| --- | --: | --: | --: | --: |
| No reader | 1.6 to 2.1 | 12 to 14 | 0.05 | 0.05 to 9.0 |
| Read locks | 4.9 to 5.0 | 26 | 0.8 to 1.5 | 15 to 22 |
| Always wound | 2.5 to 2.9 | 13 to 14 | 0.6 to 0.8 | 9.2 to 10 |
| Priority | 2.3 to 3.0 | 20 to 33 | 0.5 to 1.0 | 9.1 to 12 |
| Head start of 5 s | 2.2 to 3.3 | 17 to 21 | 0.6 to 1.0 | 9.7 to 12 |
| Head start of 15 s | 2.0 to 3.1 | 13 to 15 | 1.0 to 1.2 | 9.2 to 10 |
| Participants | 1.6 to 5.9 | 13 to 15 | 0.3 to 0.5 | 8.8 to 9.5 |

- With the head start of 15 s, the time from the first mark to the instant was 0.2 to
  0.4 s at the median, and 1.2 s at worst.
- With the priority alone, writers in a queue are older than almost each snapshot. One read
  needed 30 attempts.
- No writer wounded a snapshot with the head start of 15 s. The longest queue without a
  reader was 14.5 s, so a longer queue would make the reads slow again. With 50
  transfers/s, the queue grows with the length of the run, so this result holds only for
  runs of about 20 s.
- The prototype adds each snapshot to the backup registry and takes one at a time, which
  ADR-133 does not do. So its first mark comes about 0.1 s after the start of a snapshot,
  and a part of that time is not in the design.
- With 200 writes/s over 300 keys, no read needed a snapshot.

### The implementation

The harness and the loads of the second prototype, on 2026-12-31, with renewals. Each
later read took 0.1 to 0.3 ms at the 99th percentile. No snapshot had a wrong total.

| Load | Runs | First read | Writers, 99th percentile |
| --- | --: | --: | --: |
| 20 transfers/s | 5 | 0.5 to 0.9 s | 2.3 to 4.3 s |
| 50 transfers/s | 8 | 0.7 to 1.0 s | 13 to 16 s |
| 100 writes/s | 6 | 0.5 to 1.0 s | 0.8 to 2.2 s |
| 200 writes/s | 26 | 0.6 to 2.7 s, median 1.0 s | 9.6 to 13 s |

- Three of the 26 runs with 200 writes/s took more than 2 s. The mark of one busy leaf then
  lost the CAS race against the writers again and again. The leaf coordinator already
  handles this with a yield request (ADR-110). To settle the writers took one round
  trip or less.
- 200 writes/s committed at 107 to 139/s, and at 195 to 200/s without a reader.
- With 200 writes/s over 300 keys, the worst read took 0.1 s, and the writers kept 200/s.

**A large query.** The click-stream example read its whole state in one stale transaction
with a bound of 5 s: about 11,000 micro-batches in 180 to 500 leaves and 13 to 17
collections, while 10,000 streams wrote. Before, this query did not finish in 12 s, and
the 99th percentile of the click-to-rollup lag went from 2.4 s to 6 to 8 s.

- The first query of a new instance took 6 to 11 s in five runs. It reads about 10,000
  transaction records into an empty cache, and fails three validations. The snapshot
  itself took about 1 s.
- Each later query took 0.05 to 0.15 s. When a producer had started a new collection, one
  query took 1.5 to 2 s, because it needed a snapshot with the new collection.
- The 99th percentile of the lag stayed at 2.6 to 3.1 s.

The drop of a collection by the archiver first made such a query use read locks. A read
that no longer finds a collection renews the identity of the transaction, and each
renewal chose locked validation. Now a transaction without locks keeps the
optimistic validation, and the drop counts as one failed validation.

### Not measured

Two instances with snapshots of the same leaves, more than one writer instance in the
harness, splits after the instant, crashes, and GC.

## 2026-12-24: the first passes on hot leaves need a limit

Status: accepted
([ADR-130](../../docs/adr/130-writers-of-a-hot-leaf-wait-in-their-first-pass.md)).
Under ADR-125, `mixed` of `crossed-hot-keys` with 1 shared key commits half as
often as `writers`. There were two causes. In virtual time, transactions had
equal priorities, so two of them that waited for each other stayed blocked until
the deadlock timeout. In both time modes, the first passes had no admission
limit. With different start times and an admission limit for each hot leaf,
`mixed` commits as often as `writers`.

Equal start times are an effect of virtual time, whose clock does not move while
tasks run. So the change does not include the order of these variants: the
virtual clock now gives each wall time once instead. The **Order** variant below is
thus the base that the leaf limit must beat, and `docs/guides/perf.md` compares
against it.

### Setup

The base is `4247147`. All runs used the memory backend with
`--delays=s3 --prefix-depth=3`, in virtual time unless a table says otherwise.
An environment variable selected the variant in a prototype:

- **Order:** the base, with a different start time for each transaction of an
  instance.
- **Every pass:** the order, and the instance limit on every pass.
- **Leaf only:** the order, and a limit for each hot leaf that a transaction
  writes, in place of the instance limit.
- **Leaf, readers too:** the same, but a transaction also counts on the leaves
  that it only reads.

**Both limits** is the order, the instance limit, and a limit for each hot leaf.
In these variants, a leaf becomes hot when more than a third of its admitted
identities wait. ADR-130 uses a half, for the reason under "The share that makes a
leaf hot". The hot and cold load is `hot-cold-keys` with 200 workers.

### Equal priorities

A log of `mixed` with 1 shared key showed 18 workers that started at the same
virtual instant. One held the hot key and waited for the shared key, and another
held the shared key and waited for the hot key. Neither had priority, so all 18
waited until the deadlock timeout of 5 s. Workers that wait for the same commit
also start their next transactions at the same instant.

In real time, starts at the same nanosecond are rare. One run of `mixed` with 1
shared key gave 137 commits for the base and 121 for the order, but 205 and 206
with the limit of each leaf, with and without the order. So measurements of
lock waits in virtual time before this change show longer tails than real time.

### Results

`crossed-hot-keys`, commits divided by the 20 s of the window, over 6 to 8 runs.
The commits include those of the workers that end after the window, so the values
are about 0.9 higher than the throughput in `docs/guides/perf.md`:

| Variant | `writers`, 1 | `mixed`, 1 | `writers`, 100 | `mixed`, 100 |
| --- | --: | --: | --: | --: |
| Base | 11.1–11.2 | 5.1–6.0 | 9.8–10.7 | 18.1–20.6 |
| Order | 11.1–11.2 | 6.8–7.5 | 9.5–10.5 | 18.9–20.7 |
| Leaf only | 11.1–11.2 | 10.9–11.2 | 11.1–11.3 | 19.0–20.6 |
| Both limits | 11.1–11.2 | 10.8–11.2 | 11.0–11.3 | 18.2–20.4 |

The limit on readers too, without the order, gave 14 to 16 for `mixed` with 100
keys. The limit on every pass, with the order, gave 13.6 to 16.6.

`hot-cold-keys`, commits in 30 s:

| Variant | Runs | `hot-single` | `hot-many` | `hot-many` p99 | `cold-many` |
| --- | --: | --: | --: | --: | --: |
| Base | 3 | 27,103–29,806 | 1,272–1,464 | 18.5–21.8 s | 2,781–2,788 |
| Order | 3 | 33,422–35,423 | 1,996–2,114 | 7.0–7.9 s | 2,776 (1 run) |
| Every pass | 1 | 16,207 | 1,781 | 5.3 s | 93 |
| Leaf only | 2 | 16,610–16,726 | 1,883–1,886 | 6.0–6.2 s | 2,770–2,787 |
| Both limits | 3 | 28,273–29,701 | 2,085–2,151 | 6.2–7.3 s | 2,771–2,783 |

- Most of the shorter tail of `hot-many` comes from the order. The limit of each
  leaf brings the throughput of the crossed keys.
- Against the order alone, the limit of each leaf costs `hot-single` about 16% of
  its commits. Against the base, `hot-single` does not lose.
- Without the instance limit, more identities hold locks in total. The direct
  commits of `hot-single` then meet more holders and commit about 40% less often.

### Foreign probes

The probes of `true-contention` in `foreign-hot-keys` run one worker of each
shape on another instance, so they vary much between runs. Medians of the commits
in 30 s, with 200 workers, and the ranges in parentheses:

| Shape | Base, 13 runs | Order, 7 runs | Both limits, 12 runs |
| --- | --: | --: | --: |
| 1-key probe | 406 (213–541) | 369 (337–527) | 353 (154–562) |
| 10-key probe | 246 (15–389) | 184 (109–334) | 223 (117–383) |
| Load of the other instance | 16,664 | 23,226 | 20,097 |

The ranges overlap, so the lower medians are not conclusive. The load commits
more often, so the probes meet more writers. In `foreign-writers`, where the
keys are not hot, the ranges of the probes overlap in each cell over 3 runs. With
200 workers in `foreign`, the 1-key probe commits 110–143 times for the base and
121–137 times with both limits, and the 10-key probe 31–37 and 30–33 times.

### The share that makes a leaf hot

A new limit holds back all the writers of a leaf. At a share of one third, which
also shrinks a limit, leaves with moderate conflicts become hot. A prototype
changed only the share that makes a leaf hot. Medians over 12 runs of
`conflict-sweep` with 4 keys, and over 2 runs of `hot-cold-keys`:

| Share | pool of 100, tx/s | pool of 300, p50 | `hot-single`, tx/s | `hot-single` p99 |
| --- | --: | --: | --: | --: |
| No leaf limit | 24.1 | 227 ms | 1,153 | 1.2 s |
| 1/3 | 27.7 | 246 ms | 965 | 2.1 s |
| 0.4 | 27.7 | 252 ms | 1,003 | 2.0 s |
| 1/2 | 27.5 | 237 ms | 1,108 | 1.3 s |
| 0.6 | 26.1 | 229 ms | 1,142 | 1.2 s |
| 0.67 | 24.3 | 228 ms | 1,116 | 1.3 s |

- All these shares keep the gain of `mixed` with 1 shared key. A half is the
  highest of them that also keeps the gain with a pool of 100 keys.
- Over 6 more runs, `hot-single` still loses about 9% with a half, and its p99
  rises from 1.2 s to 1.7 s. In a separate
  comparison over 4 runs, it lost 13% with a third and 6% with a half.
- With 5 instances and a pool of 300 keys, a third gains 9% throughput over 8 runs.
  A half has no conclusive gain there.
- These other rules do not remove the cost for `hot-single`: a leaf becomes hot
  only with 3 or 5 waiting identities, or the limit stays at 2 or 4 at least. To
  shrink the limit only above a half loses the gain with a pool of 100 keys.
- Over 12 runs of `foreign-hot-keys`, neither share changes the probes conclusively.

## 2026-12-24: large leaf rounds lose to a foreign writer

Status: partly accepted. When a second database instance writes other keys of the
same leaf, the rounds of a busy instance with many writers lost their CAS for
seconds, and the foreign writers starved in turns. Three causes make a round slower
when it or its leaf is larger, and all three are fixed. A fourth, the backoff after
a lost CAS, is open.

### Setup

[`round-starvation`](experiments/round-starvation.toml) on the memory backend with
`--delays=s3 --prefix-depth=3`, for 10 s in real time and 15 s in virtual time. The
base is `42471475c`. The runs with 1,900 workers change only the worker count.

The first runs used values of 16 bytes. All 2,048 values together did not fit inline
in the leaf, so the leaf split in the first second. The two halves hid most of the
effect. The experiment now uses 8 bytes, and its leaf does not split.

### Causes that are fixed

- **Admission encoded the leaf for each member.** The coordinator built and
  measured the whole leaf to admit one member. In a trace in real time, rounds of
  more than 1,000 members planned for up to 785 ms, and a foreign CAS landed
  meanwhile. With a size that follows the changes, they take up to 65 ms.
- **A batch copied all its members for each new member.** The merge of requests
  also ran under the lock of the queue shard.
- **A structural gate resolved one entry after another.** The gate needs the
  final status of the lock holder of each entry. A foreign instance does not know
  them, so it read one transaction record after another. The other operations of
  that instance on the leaf waited. It now resolves 16 entries at a time.

The model of the CPU time in virtual time does not include the first two costs, so
only real time shows them. Ranges of 3 runs, with all instances in one process on 4
cores:

| Cell | Measurement | Base | Final |
| --- | --- | --: | --: |
| `alone`, 1,024 | busy commits | 6,953–7,918 | 99,643–104,313 |
| `alone`, 1,900 | busy commits | 6,884–9,055 | 136,527–143,098 |
| `foreign`, 1,024 | busy commits | 1,024–3,072 | 39,952–47,890 |
| | busy p99 | 6.6–11.8 s | 0.8–4.5 s |
| | foreign commits | 148–192 | 202–244 |
| `foreign`, 1,900 | busy commits | 1,900–3,800 | 36,639–67,307 |
| | busy p99 | 8.7–14.6 s | 1.7–2.7 s |
| | foreign commits | 64–150 | 166–264 |

The third cause needs a leaf that splits. With values of 16 bytes, 1,900 workers,
and 10 s of virtual time, a split attempt of the foreign instance could hold its
operations on the leaf for 5 to 16 s, and for 20 s in a trace. In 2 of 3 runs without the fix, the 2 foreign
writers committed 4 times, and in the third run 182 times. In 3 runs with the fix,
they committed 221 to 332 times. The busy instance then committed 181,749 to 218,388
times instead of 228,545 to 289,972, because it had a competitor.

### The open cause

An instance that wins a CAS sends its next one from its cache. The loser reads the
leaf first, and after some losses waits for up to 300 ms. So it tries only about
4 times in a second, and one instance can win for more than a second. The losses
are too few to start a yield request (ADR-110). With 2 foreign writers in real time,
4 to 8 of the 20 windows of 500 ms still have no busy commit.

A lower longest backoff ends most of these windows. Means of 6 runs in virtual time,
with the three fixes, and 20 windows of 750 ms in each run:

| Longest backoff | Workers | Busy commits | Busy p99 | Foreign commits | Empty windows, busy and foreign |
| --- | --: | --: | --: | --: | --: |
| 300 ms (default) | 64 | 11,616 | 0.3–1.7 s | 368 | 16 and 18 |
| 60 ms | 64 | 12,021 | 0.4–0.9 s | 363 | 5 and 2 |
| 20 ms | 64 | 12,405 | 0.5–0.6 s | 359 | 0 and 1 |
| 300 ms (default) | 256 | 47,957 | 0.3–1.2 s | 355 | 17 and 17 |
| 60 ms | 256 | 48,048 | 0.5–1.3 s | 359 | 2 and 7 |
| 20 ms | 256 | 48,939 | 0.4–0.7 s | 361 | 0 and 0 |

But the foreign writers of hot keys lose. In 3 runs of `foreign-hot-keys` with 200
workers, the 10-key probe of `true-contention` commits 224–290 times with 300 ms and
30–58 times with 20 ms. The 1-key probe goes from 350–460 to 175–367. The reason was
not measured. `contention`, `split-merge-fight`, and `false-sharing` do not lose. A
round also makes only 50 attempts, so with 20 ms it gives up after about 1 s of
delays, and nobody measured the cap with the limits of GCS. So the default stays at
300 ms.

Regular gaps between the rounds of the winner, and yield requests that start or are
read earlier, were tried only on the leaf that splits. Together with a longest
backoff of 20 ms, they cost the busy instance 12% to 29% of its commits against that
backoff alone.

## 2026-12-24: a shared floor between stale views saves little memory

Status: rejected. When the floor of a stale view must move, it can move to the
floor of another live view, so that the two views share earlier states
(ADR-103). With 128 views, this removes a third of the distinct floors, but only
3% to 8% of the earlier states.

### Setup

The base is `f0fc685`. A temporary experiment ran `ro-multi-view` (10 keys, a
bound of 5 s) on one instance with 1, 8, 32, and 128 workers, each with its own
view. Its load was 50 `rw-single` and 50 `rw-many` writers. The pools and the
collections were those of `stale-reads`, with about 430 leaves. A temporary pause
of 10 ms on average before each view call kept the views from saturating the
model cores. Each cell ran once, with
`--backend=memory --delays=s3 --prefix-depth=3 --time=virtual` and a window of
20 s. Temporary counters measured the floors and the earlier states at each
replacement of a leaf state that a view had read.

An environment variable selected the rule for a floor that must move:

- **Base:** the rules of ADR-103 and ADR-113.
- **Newest:** the newest floor of another view from the cut target up to the
  earliest watermark of the cut, or the base rule when there is none. After a
  check of the recent leaves (ADR-113), the range has no upper end.
- **Oldest:** the oldest floor in the same range.

### Results

Mean earlier states for each leaf, and mean distinct floors in parentheses:

| Views | Base | Newest | Oldest |
| ---: | ---: | ---: | ---: |
| 1 | 2.9 (1) | 2.9 (1) | 2.9 (1) |
| 8 | 10.6 (8) | 10.0 (7) | 10.8 (7) |
| 32 | 27.9 (32) | 27.0 (24) | 26.7 (24) |
| 128 | 63.8 (127) | 58.9 (84) | 61.7 (85) |

- An earlier run of the base with 8 views gave 10.1 states for each leaf, so most
  of the differences are within the variation between runs.
- With 128 views, about 70% of the moves found a floor to share. The other floors
  still use most of the states.
- With the base rule, the earlier states of all leaves took 3, 16, 36, and 51 MB
  on average with 1, 8, 32, and 128 views. The peak with 128 views was 60 MB. The
  default size of the decoded cache is 512 MB.
- Memory grows more slowly than the number of views. The likely reason is that a
  path cannot keep more states than the writes to it since the oldest floor.
- The checks for each call and the latency did not change beyond the variation
  between runs.

### Not measured

A longer bound, or a larger working set, uses more memory. To save memory there,
the views need only a few distinct floors in total, for example fixed floor
points that all views share.

## 2026-12-23: a seed left splits for the load of its cells

Status: fixed in perfbench. The seed wrote 64 keys in each transaction, over
the soft cap of 48 leaf entries. A soft cap split of such a leaf waits while the
writer is recent, and comes back only at the next write of the leaf (ADR-084).
So the seed became quiet with leaves over the soft cap, and the load of the cell
split them. A seed with the default soft cap now writes 48 keys in each
transaction. A seed that sets its own soft cap still writes 64 keys: with
batches of 8 keys, the shapes of `stale-reads-shared-leaves-counters` had 9
different pairs of commit counts in 25 runs, and with batches of 64 keys one
pair. Batches of 64 keys do not remove the seed race: `writeBytes` still has two
groups of values, about 685 KB and 827 KB, with the second one in 5 of 50 runs.

All runs used `--backend=memory --delays=s3 --prefix-depth=3 --time=virtual`.
The table gives the splits of the warm-up and the measurement of
`writes-without-growth` with 3 workers. Its writes need no split.

| Keys in each seed transaction | `one` | `two` |
| --: | --: | --: |
| 64 | 157 | 314 |
| 48 | 1 | 2 |

An order-entry load had the same cause. It grows pools of orders, order lines,
and history rows, and changes 130,000 seeded customer and stock keys. A temporary
experiment had one worker for each of three transaction types. In a measurement
of 60 s, it had 490 splits with 64 keys and 206 splits with 48 keys. Its new rows
need about 110 to 210 splits. These splits do not stop, because the pools
grow, so the warm-up of such a load does not become quiet.

The change moves the seeded tree of the experiments with the default soft cap, so do not compare their
results with older ones.

## 2026-12-14: multi-key writers of hot keys collapse under hold-and-wait

Status: accepted
([ADR-125](../../docs/adr/125-locked-commits-take-a-lock-admission.md)).
Above about 50 workers of each load shape, the 10-key writers of
`foreign-hot-keys` commit 2.5 times less often than at the peak, because
hold-and-wait builds chains of waiters. The 10-key probe on the
same keys gets about the share of one writer of the load. An admission limit in
each database instance that adapts to the share of admitted transactions that
wait brings back most of the throughput. A limit on every locked commit held
back the writers of cold keys of the same instance about 30 times, so only a
transaction that waited for a lock holder before waits for a lock admission
within the limit. That version has no conclusive cost in the CI comparison or
in `foreign-writers`.

### Setup

All runs used `da6ad358d` with temporary changes, and `--backend=memory
--delays=s3 --prefix-depth=3 --time=virtual`. A temporary copy of
`foreign-hot-keys` measured the load shapes `load-single` and `load-many` as
shapes, so that their commits and latency show. Its workloads were `local-ref`
(one instance with 200 workers of each load shape and the probes),
`true-contention` (the load on one instance, the probes on another),
`two-loads` (two instances, 100 workers of each load shape on each), and
`asym` (150 and 50). The probes write the keys of the load. The tables give the
commits in the measure window of 30 s, over 3 runs, unless they say otherwise.

### The cause

The 10-key probe of `local-ref` committed 2 to 65 times in 4 runs, with a mean
of 0.46 to 17.7 s. `load-many` behaves the same way:

| Workers of each load shape | `load-many` commits | `load-many` mean | 10-key probe commits |
| --: | --: | --: | --: |
| 20 | 1,898 | 0.32 s | 176 |
| 50 | 1,908 | 0.80 s | 108 |
| 100 | 769 | 4.2 s | 22 |
| 200 | 746–785 | 9.0–9.4 s | 4–11 |

At the peak, 200 writers of 10 keys share about 63 commits per second, so a
fair share is about 3 s for each commit. The probe is not starved. All writers
of 10 hot keys slow down together.

Temporary counters on the hold-and-wait arm of `KeyLocker::lock_leaf` showed
the chains. At 200 workers, on average 277 of about 400 transactions waited for
a lock, and 57% of the waits were on a holder that itself waited. At 20
workers, 13 of 44 transactions waited, and 33% of the waits were on a waiter.

Logs of the commit passes of the probe put about 58% of its pass time in locked
passes that waited 0.3 to 5 s for locks and then failed validation, and about
35% in deadlock timeouts before serial acquisition. Direct-commit replays of
the probe took about 40 ms each.

### Variants

`local-ref`, `load-many` commits:

| Variant | `load-many` | `load-single` |
| --- | --: | --: |
| Base | 724–785 | 8,890–9,986 |
| Release the locks, wait for the holder, renew (1 run) | 761 | 13,371 |
| A fixed limit of 16 for the instance | 1,300–1,505 | 19,999–23,224 |
| A fixed limit of 32 (1 run) | 1,633 | 14,133 |
| A fixed limit of 64 (1 run) | 968 | 5,843 |
| Admit while at most 1/2 of the admitted transactions wait | 789–867 | |
| Admit while at most 1/3 wait | 856–919 | |
| The adaptive limit | 1,525–1,743 | |

- A waiter that releases its locks does not help a writer of 10 hot keys. It
  meets a new holder on almost every attempt.
- A first version of the fixed limit gated the whole locked commit and hung: a
  transaction in a locked replay waited for a permit while it held locks, and
  the holders of the permits waited for those locks. Only a transaction that
  holds no locks can wait for a lock admission.
- The rule on the share of waiters does not converge. A new lock admission
  counts as not waiting, so each one makes the next one easier, and the gate
  admitted 190 to 240 transactions on average, with about 60% waiting. A count
  that dropped a waiter between two polls of its holder made no difference.

### The adaptive limit

The limit starts at 8. At the end of each lock admission, it drops by 0.5 when
more than 1/3 of the admitted transactions wait, and grows while it binds: by 1
when at most 1/6 wait, and by 1/L between the two. A first version that grew
only by 1/L made the 10-key probes of `foreign-writers` about 2 times slower:
with about 7% of the admitted transactions waiting, the limit stayed at the
lock admissions in use and bound.

| Workload | Base | Fixed 16 for each instance | Adaptive |
| --- | --: | --: | --: |
| `local-ref`, `load-many` | 724–751 | 1,300–1,505 | 1,525–1,743 |
| `true-contention`, `load-many` | 612–688 | 681–945 | 1,011–1,089 |
| `true-contention`, 10-key probe | 225–342 | 412–465 | 354–419 |
| `two-loads`, `load-many` of both | 479–507 | 639–706 | 594–897 |
| `asym`, `load-many` of both | 439–506 | 640–670 | 649–795 |

The limit settled at about 8 to 21 on the hot keys. In `asym`, the smaller
instance got about 4.2 commits of `load-many` for each worker, and the larger
one about 3.1. One limit of 16 shared by both instances of `two-loads` gave
630–817, not much more than a limit for each instance. With two loaded
instances, the base commits about 490 times against 735 for one instance at the
same total load, so the polled waits on holders of other instances are a large
part of the remaining loss.

In the CI comparison (5 runs of the counters, 32 of the timing), no metric
regressed beyond its floor. The hot writers of `false-sharing` and
`false-sharing-spans` were 17% to 23% faster at p90. `contention` was 4% faster
at p90. In 8 runs of `foreign-writers` at 200 workers, the ratios of the median
probe means to the base were 0.94 to 1.06, and 1.18 for the 1-key probe of one
instance of `symmetric`, whose ranges overlap the base.

### Transactions that do not conflict

A temporary experiment on `ac90bf322` added 10 workers of `cold-many` to one
instance with the hot load: read-modify-writes of 10 random keys of 20,000, about 300 leaves,
so each commit is a locked commit with almost no conflict. The tables give the
commits in 30 s, over 3 runs. "Every pass" is the limit above, "after a wait"
limits only the transactions that waited for a lock holder before and counts
the others in the limit, and "after a wait, uncounted" does not count them.

| Workers of each hot shape | Shape | Base | Every pass | After a wait | After a wait, uncounted |
| --: | --- | --: | --: | --: | --: |
| 50 | `cold-many` | 2,875–2,877 | 397–419 | 2,640–2,875 | 2,846–2,885 |
| 50 | `load-many` | 1,827–2,103 | 1,553–1,633 | 1,788–1,922 | 2,043–2,109 |
| 50 | `load-single` | 9,124–10,258 | 13,827–14,117 | 15,207–16,006 | 10,817–11,333 |
| 200 | `cold-many` | 2,867–2,877 | 90–99 | 2,859–2,875 | 2,865–2,886 |
| 200 | `load-many` | 884–910 | 1,633–1,816 | 1,210–1,341 | 1,446–1,584 |
| 200 | `load-single` | 10,203–10,543 | 17,823–20,670 | 45,088–52,537 | 28,776–29,563 |
| 200, no `load-single` | `load-many` | 888–922 | 1,868–1,995 | 1,898–1,977 | 1,630–1,731 |

- With a limit on every pass, `cold-many` waits in the queue behind the hot
  writers: its mean latency was 3.0 to 3.6 s at 200 workers, against 105 ms.
- When the free first passes count, the waits of the first passes on hot keys
  keep the waiting share near 0.5. Temporary counters showed a mean limit of 3
  to 8 at 200 workers, and the transactions that waited before waited 10 to
  25 s for a lock admission. Uncounted, the mean limit was 11 to 16, the
  waiting share 0.32, and the mean wait 0.3 to 7 s.
- At 50 workers, `load-many` loses 5 to 10% with the other variants. Without
  `load-single`, it gains with all of them (2,124–2,241 after a wait, against
  1,900–2,160), so the loss comes from `load-single`, whose direct commits meet
  fewer lock holders and take a larger share of the hot keys.

The uncounted variant splits the latency of `load-many`. At 200 workers of
each hot shape, its p50 was 1.0–2.4 s, against 7.5–7.9 s for the base and
3.6–4.0 s with a limit on every pass. Its p99 was 15.8–17.7 s, against
16.5–17.2 s for the base and 4.5–5.1 s with a limit on every pass. A
transaction that waited once waits for a lock admission within the limit in
each later pass, so the slow transactions stay as slow as without the limit.
At 50 workers, the p99 was 1.7–2.1 s, against 1.6–1.9 s for the base.

With the uncounted variant, the CI comparison (5 runs of the counters, 32 of
the timing) had no conclusive change. In 8 runs of `foreign-writers` at 200
workers, the ratios of the median probe means to the base were 0.93 to 1.05,
and 1.18 for the 10-key probe of one instance of `symmetric`, whose range
(818–1,614 ms) matches the base (818–1,599 ms). A first comparison of the
counted variant gave 1.20 for the 10-key probe of `local`, but 8 more runs of
each gave medians of 746 and 702 ms, so it was noise.

## 2026-12-03: an evicted state that reads use goes to the persistent cache

Status: accepted
([ADR-116](../../docs/adr/116-an-evicted-state-that-reads-use-goes-to-the-persistent-cache.md)).
When the decoded cache evicts a state that the persistent cache has no copy of,
and reads hit its path, the persistent cache stores the state. With a decoded
cache of 128 KiB, `stale-reads-view-counters` then commits 167,653–169,871
calls of `stale-view-multi`, not 154,439–157,801, and the backend reads drop to
about the count of the default decoded cache.

### Setup

The runs used the setup of the next entry: the same temporary perfbench option
for a decoded cache of 128 KiB and a persistent cache of 160 MiB, one CPU for
each run, and a window of 10 s. One binary ran all variants, and environment
variables turned the eviction write and the carry of ADR-115 off. Each variant
ran three times.

### Results

| Variant | `stale-view-multi` calls | Backend reads |
| --- | ---: | ---: |
| Default decoded cache | 181,589 | 1,136 |
| 128 KiB | 154,439–157,801 | 1,327–1,477 |
| 128 KiB, eviction write | 167,653–169,871 | 1,093–1,209 |
| 128 KiB, eviction write and carry | 163,979–168,761 | 1,189–1,191 |

A state that a CAS of this instance installed has no persistent copy
(ADR-045). Before the eviction write, a read after its eviction fetched it from
the backend. With the eviction write, 10 to 38 evicted states went to the
persistent cache in each run, and no write was skipped for a change of the
path. The carry adds no gain on top of it in this workload, for the reason that
the next entry gives.

The decoded cache still evicted about 200 earlier-state entries in each run.
These runs do not measure their share of the rest of the gap to the default
decoded cache.

## 2026-12-03: a leaf state carries the starts of its unchanged parts

Status: accepted
([ADR-115](../../docs/adr/115-a-leaf-state-carries-the-starts-of-its-unchanged-parts.md)).
When a leaf state replaces another one, each key with the same writer, the
generation of the absent keys, and an unchanged key membership keep the
earliest start that they had. With a new view for each call,
`stale-reads-shared-leaves-counters` then commits 8,530 calls of `stale-multi`,
not 843. A view that lives across calls does not change.

### Setup

The counter runs used the options of `make bench` with one run, no latency
jitter, and a window of 10 s
(`--set cell.measure.duration="10s" --set cell.measure.max-duration="10s"`).
One binary ran both variants, and an environment variable turned the carry off.
Temporary counters gave the share of key intervals that start before their own
state, and the number of lagging keys in the cuts. Each variant ran twice, and
the runs repeated exactly.

### A new view for each call

`stale-multi` reads ten keys with a new view for each call, beside a writer on
the same leaves.

| Variant | `stale-multi` calls | Backend reads | Lagging keys |
| --- | ---: | ---: | ---: |
| No carry | 843 | 2,257 | 3,131 |
| Carry | 8,530 | 2,126 | 2,962 |

A new view has no earlier state of the leaves that it reads. Without the carry,
each key interval starts at the latest state of its leaf, and a write to
another key of the leaf makes that start recent. The target of the cut then
follows the latest write, and the other keys of the call lag behind it. With
the carry, 89% of the key intervals start before their own state.

### A view that lives across calls

In `stale-reads-view-counters`, the carry makes 87% of the key intervals start
before their own state, but the calls and the lagging keys do not change. A
read through the view uses the earlier state that covers the floor, and that
state already starts before the floor.

A gain was expected with a small decoded cache and the persistent cache.
A temporary perfbench option set the decoded cache to 128 KiB, which holds the
working set with little room for earlier states, and a persistent cache of
160 MiB. Each run used one CPU, so that the decoded cache had one shard: with
more shards, each shard has a part of the limit, and one large transaction
record can evict the leaves of its shard on each access.

| Variant | `stale-view-multi` calls | Backend reads |
| --- | ---: | ---: |
| Default decoded cache | 181,589 | 1,136 |
| 128 KiB, no carry | 154,439–157,801 | 1,327–1,477 |
| 128 KiB, carry | 161,224 | 1,267 |

Most of the loss comes from evictions of the latest leaf states. A state that
a CAS of this instance installed has no persistent copy (ADR-045), so after its
eviction a read fetches it from the backend, with a new start and no carried
start. The carry cannot fix that.

### Cost

With the default decoded cache, `rmw-shared-leaf-counters`,
`read-warm-counters`, `stale-reads-single-counters`,
`stale-reads-view-counters`, and `stale-reads-view-scan-counters` give the same
counts with and without the carry.

## 2026-12-02: a stale view checks its recent leaves when its floor expires

Status: accepted
([ADR-113](../../docs/adr/113-a-stale-view-checks-its-recent-leaves-when-its-floor-expires.md)).
When the floor of a view would stay older than the bound and a call must check
a leaf, the call also checks every leaf of its cut and the recent leaves of the
view in the same batch, and the floor rises to the barrier of the call. The
floor stays older than the bound when every interval of the cut started before
the staleness cutoff. `stale-reads-view-scan-counters` then commits 34,020
calls, not 16,128. In the timing case `stale-reads-view`, the point-read views
do not change beyond the variation between runs. In the `stale-reads` grid,
`scan-view` is about 1% slower from 50 writers up.

The first rule had no condition on the start of the cut. The sections up to
"The cost on `scan-view`" measure it. It made `stale-view-multi` slower, and
the last section explains the cause and the condition.

### Setup

The counter runs used the options of `make bench` with one run, no latency
jitter, and a window of 10 s
(`--set cell.measure.duration="10s" --set cell.measure.max-duration="10s"`).
The grid runs used the options of the 2026-11-30 entry: two runs and windows of
30 s. Temporary counters in `Algo::certify_at_cut` gave the floor and check
counts. The counts include the warm-up. One binary ran all variants, and an
environment variable selected the variant.

### Where the time goes

In `stale-reads-view-scan-counters` and `stale-reads-view-counters`, the
committed calls of each variant fit about 11 ms for each call with a check.
Calls with no check cost about 4 µs (`stale-view-single`) and 0.27 ms (the scan).
So one call with a check costs as much as about 2,700 calls of
`stale-view-single`.

With ADR-114, the scan checks about as many leaves as with the earliest
watermark (566 and 655), but one leaf in most calls with a check (468 of 504).
`stale-view-single` has a floor older than the bound in 5,040 plans, and only 8
of these calls check a leaf. With the earliest watermark on an expiry, the
floor goes to the watermark of the one leaf of the cut, which is often the
present. The other leaves of the view then lag behind the floor:
`stale-view-single` has 510 calls with a check, not 363, and this explains its
loss.

### Variants

| Variant | Scan calls | Scan calls with a check | `stale-view-single` calls | `stale-view-multi` calls |
| --- | ---: | ---: | ---: | ---: |
| ADR-114 | 16,128 | 504 | 1,537,133 | 170,946 |
| Earliest watermark on an expiry | 20,645 | 393 | 1,141,109 | 163,237 |
| Check every leaf of the call on an expiry | 25,563 | 237 | 1,531,149 | 152,967 |
| Also check the recent leaves of the view | 34,020 | 55 | 1,941,446 | 178,160 |
| Same, at most `parallelism` leaves in the batch | 34,020 | - | 1,693,544 | 163,398 |

- An expiry here is a call with a check whose floor is older than the bound.
- The recent leaves are the leaves of the cuts of the view since its floor last
  moved. Caps of 16 and 64 recent leaves give the same counters, so the cap does
  not bind in these cases. A cap of 4 gives 27,229 scan calls.
- With the recent leaves, the batches read more leaves: 627 for the scan, not
  566, and 1,658 in the cell of `stale-reads-view-counters`, not 1,303.
- Five processes of the scan case with the recent leaves all committed 34,020
  calls.
- The first prototype also used the rule for a floor that was never raised.
  Each call through a new view then checked every leaf of its cut, and
  `ro-multi-stale` in the grid went from 0.52 to 0.99 ms at 50 writers. The
  rule now needs a raised floor.

### The grid

Mean latency in ms over the two runs, ADR-114 → the change:

| Shape | 1 | 50 | 100 | 200 |
| --- | --- | --- | --- | --- |
| `ro-single-view` | 0.0083 → 0.0086 | 0.16 → 0.12 | 0.22 → 0.13 | 0.28 → 0.27 |
| `ro-multi-view` | 0.079 → 0.071 | 1.37 → 0.94 | 1.63 → 0.29 | 1.98 → 1.97 |
| `scan-view` | 2.59 → 2.56 | 2.56 → 2.60 | 2.57 → 2.59 | 2.57 → 2.58 |
| `ro-multi-stale` | 0.049 → 0.049 | 0.52 → 0.53 | 0.62 → 0.64 | 1.05 → 1.01 |

- The two runs of a view cell can differ much. At 100 writers, the change gave
  0.232 and 0.029 ms for `ro-single-view`.
- The prototype gave the same counters as the change. In its grid,
  `ro-multi-stale` took 0.70 ms at 100 writers in both runs, and the change is
  within the variation between runs. In the prototype, a change of a state of
  the cut that reached the target made the call fall back to validation. In the
  change, only the states that do not reach the target decide. The cause of the
  difference in this cell was not traced.
- No cell had failures. The shapes of `Database::tx` and `scan-stale` did not
  change.
- The `-stale` shapes use the earlier states and the key intervals that the
  views keep in the shared decoded cache. Without the view shapes, both rules
  gave the same `-stale` cells, but `ro-multi-stale` took 6.6 to 42 ms and
  `scan-stale` 14.5 to 52 ms. So the moves of the `-stale` cells come from the
  states that the views keep, and the grid does not measure them alone.

### The cost on `scan-view`

At 50 writers, with the rule for scans only, `scan-view` took 2.596 and
2.593 ms (ADR-114: 2.560 and 2.562). With the rule for point reads only, it
took 2.563 and 2.562 ms. So the cost comes from the rule of the scan, not from
the shared model cores. The p50 did not change (2.557 ms).

The batches are rare: 1 to 3 in each window, with 9 to 48 recent leaves. With
ADR-114, about 11,700 calls of `scan-view` have a floor older than the bound,
and 2 to 5 of them check a leaf, because 50 writers in the instance keep the
scanned leaves fresher than the bound of 5 s. After a batch, about 2,000 more
calls cut at a floor within the bound, and about 9% of these calls check a leaf
that was not confirmed after the floor. That gives about 30 more calls with a
check in each window. The scan reads about 10 of about 320 leaves in 5
collections, so the recent leaves of the view are seldom the leaves of its next
calls.

### A floor that comes back: the cost on `stale-view-multi`

The CI comparison runs `stale-reads-view-counters` with a window of 500 ms, not
10 s. With the first rule, `stale-view-multi` committed 7,579 calls there, not
9,243 (−18%), and the five runs gave the same counts. With other windows, it
committed 5% fewer calls at 1 s, 11% fewer at 2 s, 4% fewer at 5 s, and 4% more
at 10 s. The timing case `stale-reads-view` (latency jitter, 32 runs, 2 s) gave
a median of −4.5% for `stale-view-multi`, with a 95% bootstrap interval of
[−8.9%, −2.3%], and +23.2% for `stale-view-single`.

Temporary timing in `NodeCut::refresh`, with the warm-up included:

| | ADR-114, 500 ms | First rule, 500 ms | ADR-114, 2 s | First rule, 2 s |
| --- | ---: | ---: | ---: | ---: |
| Calls of `stale-view-multi` with a check | 37 | 35 | 71 | 62 |
| Lagging leaves for each check | 4.2 | 4.9 | 4.2 | 4.5 |
| Mean time of a check | 13.1 ms | 16.3 ms | 13.1 ms | 17.5 ms |
| Batches with the recent leaves | - | 6, 24 ms each | - | 12, 22 ms each |

- A call of `stale-view-multi` reads 10 keys, so it already checks its lagging
  leaves together. The batches with the recent leaves saved only 2 and 9 calls
  with a check.
- A batch with the recent leaves has the 10 leaves of the cut and up to 16
  recent leaves. It has more leaves than the parallelism of 16, so it takes two
  round trips. At 500 ms, the extra 85 ms in checks is about 1,570 calls of
  `stale-view-multi`, and the loss was 1,664 calls.
- With ADR-114, the floor of `stale-view-multi` seldom stays older than the
  bound. One of its 10 keys usually changed within the bound, so the raise to
  the latest start brings the floor back.

Variants, calls of `stale-view-multi` in `stale-reads-view-counters`:

| Variant | 500 ms | 1 s | 2 s | 5 s | 10 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| ADR-114 | 9,243 | 17,749 | 35,874 | 89,974 | 170,946 |
| First rule | 7,579 | 16,853 | 31,940 | 86,492 | 178,160 |
| Batch of one round trip, the call waits | 8,734 | 14,362 | 29,782 | 81,214 | 163,398 |
| The call waits only for its lagging leaves | 8,754 | 17,191 | 32,367 | 79,611 | 158,192 |
| Only when the floor stays older than the bound | 10,194 | 19,290 | 37,499 | 87,910 | 181,589 |

- The batch of one round trip had the lagging leaves first, then the other
  leaves of the cut and the recent leaves, at most the parallelism in all. A
  check of a state that is already current at the barrier did not count.
- In the variant where the call waits only for its lagging leaves, a detached
  task checked the other leaves, at most the free slots of the parallelism.
  `stale-view-multi` still lost calls, so the wait is not the main cause. The
  floor at the barrier makes the leaves outside the batch lag.
- The last variant is the change. It adds one condition: every interval of the
  cut started before the staleness cutoff.

The change against ADR-114:

| Case | Result |
| --- | --- |
| `stale-reads-view-scan-counters` | 34,020 calls (16,128) |
| `stale-reads-view-counters`, 500 ms | `stale-view-single` +43%, `stale-view-multi` +10% |
| `stale-reads-view-counters`, 1 s, 2 s, 5 s, 10 s | `stale-view-single` +8%, +4%, −10%, −1%; `stale-view-multi` +9%, +5%, −2%, +6% |
| `stale-reads-view`, 32 runs | `stale-view-single` +7.2% [−2.1%, +12.2%], `stale-view-multi` +0.6% [−1.7%, +3.4%] |

- The counters of one window are one sample of the cell. Their changes between
  windows are as large as the effects that the variants measure, so the timing
  case decides.
- In the `stale-reads` grid, the view shapes were faster or equal at 50 to 200
  writers, `scan-view` was about 1% slower from 50 writers up, and
  `ro-multi-stale` took 0.71 ms at 100 writers (ADR-114: 0.62 ms). That shape
  uses a new view for each call, so this change does not run for it. It uses
  the states that the views keep, as "The grid" shows. No cell had failures.

## 2026-11-30: a stale view cuts a range scan with the membership interval

Status: the change of
[ADR-114](../../docs/adr/114-a-stale-view-cuts-a-range-scan-with-the-membership-interval.md)
makes a scan of 640 keys through a stale view cost 2.6 ms at every writer
count of the `stale-reads` grid. Before, it cost about 50 ms under writers,
as much as `Database::tx`. With a bound of 250 ms, a scan of 64 keys commits
19% fewer calls, because the floor of the view stays older than the bound.
The counters of point reads do not change. The floor rule is open.

### The question

A stale view cut each leaf that a range scan covered with the interval of the
leaf state (ADR-103). Under writes, a scan of about 10 leaves almost always
covers a leaf that changed after the floor. The question was how much a
scan gains from the membership interval of each covered leaf.

### Setup

The `scan` kind got the `staleness` and `view` parameters of `read`.
`stale-reads` got three scan shapes of 640 keys: `scan` (`Database::tx`),
`scan-stale` (a new view for each call), and `scan-view` (one view for the
worker), all with a 5 s bound. Each run used
`--backend=memory --delays=s3 --prefix-depth=3 --time=virtual --runs 2`, the
`stale-reads` experiment, and 30 s measure windows
(`--set cell.measure.until="duration" --set cell.measure.duration="30s"`). The
baseline is `887c8ffdf` with the new scan shapes.

### Results

Mean latency in ms, baseline → change, for each of the two runs:

| Writers of each shape | 1 | 50 | 100 | 200 |
| --- | --- | --- | --- | --- |
| `scan` | 24.6, 24.5 → 24.2, 24.5 | 50.5, 50.5 → 50.6, 50.4 | 52.3, 52.4 → 52.3, 52.5 | 52.7, 52.3 → 51.8, 51.8 |
| `scan-stale` | 17.5, 18.0 → 2.6, 2.6 | 51.4, 51.9 → 2.6, 2.6 | 53.0, 52.3 → 2.6, 2.6 | 49.5, 50.1 → 2.6, 2.6 |
| `scan-view` | 3.6, 4.0 → 2.6, 2.6 | 50.9, 50.7 → 2.6, 2.6 | 52.8, 52.3 → 2.6, 2.6 | 50.4, 50.1 → 2.6, 2.6 |

- 2.6 ms is about the model CPU time of a scan of 640 keys.
- The other shapes did not change beyond the variation between runs. At 50
  and 100 writers, `ro-single-view` went from 0.13 to 0.16 ms and from 0.20 to
  0.23 ms in both runs. Point reads use the same code path before and after the
  change, so a control ran the same cells without the scan shapes, one run each:
  `ro-single-view` went from 0.168 to 0.198 ms at 50 writers and from 0.229 to
  0.200 ms at 100 writers. These moves in both directions are the variation
  between runs. The p90 of `ro-multi-view` was 0.05 ms in every cell. No cell
  had failures.
- The scan shapes add three workers to each cell, which share the model cores
  of the instance with the readers of the canonical plots. The canonical
  readers did not change between the baseline and the change, which both have
  these workers. A comparison with canonical plots from before the scan shapes
  must take the extra workers into account.
- The writers of the grid overwrite keys, so they do not change the key
  membership. A create or a delete in a covered leaf still moves the floor.
- The measured binary did not yet exclude drained leaf states from the
  membership interval. No merge completed in these cells, so the exclusion does
  not change the result.

### A short bound: the floor stays behind the cutoff

`stale-reads-view-scan-counters` scans 64 keys, about 5 leaves, with one view
for the worker and a bound of 250 ms, beside the writer of
`stale-reads-view`. These runs used the options of `make bench` with one run
and a window of 10 s
(`--set cell.measure.duration="10s" --set cell.measure.max-duration="10s"`).
Temporary counters in `CutSearch::plan` and in `Algo::certify_at_cut` gave
the floor and check counts. The counts include the warm-up.

| | Before ADR-114 | ADR-114 |
| --- | --- | --- |
| Calls | 19,946 | 16,128 |
| Mean latency | 0.50 ms | 0.62 ms |
| Backend reads of the cell | 983 | 546 |
| Plans with the floor older than the bound | 46 of 21,000 | 16,374 of 17,000 |
| Calls with a cut that needed a check | 361 | 547 |

The CI case uses this window of 10 s. Its counters do not repeat exactly
between processes. Persisted records carry a timestamp from the wall clock,
so their size and the delays of their writes vary, and the full GC of the seed
deleted 17 objects in some processes and 18 in others. The stuck floor makes
the checks follow these delays: in five processes, the scan committed 16,128
calls four times and 16,256 once. In a window of 500 ms, the same variation
gave 678 or 890 calls. `virtual_runs_repeat_exactly` lists the case with the
experiments that have timestamped records.

The cause is the floor raise after a cut: `floor.raise(latest_start)`. The
writer only overwrites keys, so the membership interval of each leaf starts at
the seed. When the floor gets older than the bound, the target is the cutoff,
and `latest_start` is before the cutoff in each of these plans (16,374 of
16,374). The raise then does nothing, and the floor stays behind the cutoff.
The cutoff moves with each call, so a leaf needs a check each time the cutoff
passes its last confirmation. The leaves pass at different times, so a call
seldom checks more than one: 612 lagging leaves in 547 calls. A call with a
check costs one backend round trip, whatever the number of leaves that it
checks. Before ADR-114, a leaf state that the writer had just replaced gave a
recent `latest_start`, which brought the floor back within the bound for most
of a bound.

Variants of the floor raise, same window:

| Variant | Scan calls | `stale-view-single` calls | `stale-view-multi` calls |
| --- | --- | --- | --- |
| ADR-114 (raise to `latest_start`) | 16,128 | 1,537,133 | 170,946 |
| Raise to the target | 16,128 | - | - |
| Raise to the earliest watermark of the cut on each call | 1,423 | - | - |
| Raise to the earliest watermark only when the floor is older than the bound | 21,835 | 1,086,645 | 161,210 |
| Covered leaves give the raise the start of their leaf state | 23,292 | - | - |

- Raising to the target keeps the floor at the cutoff, which the next call
  already passed.
- Raising on each call makes the floor follow the present.
- Raising to the earliest watermark on an expiry fixes the scan, but costs 29%
  of the calls of `stale-view-single` in `stale-reads-view-counters`. In the
  `stale-reads` grid, the same variant made `ro-multi-view` faster: 1.37 to
  0.67 ms at 50 writers, and 1.89 to 0.23 ms at 200 writers, in one run each.
  The cause of the loss is not known. In the scan case, this variant checked
  694 lagging leaves in 434 calls, and ADR-114 checked 612 in 547.
- The start of the leaf state fixes the short bound, but in the `stale-reads`
  grid `scan-view` goes back to 44 ms, because the floor follows the present.
- `stale-single`, `stale-multi`, `stale-view-single`, and `stale-view-multi`
  have the same counters with and without ADR-114.

## 2026-12-01: the seed race of the stale-reads leaves is frequent

Status: the seed stays as it is. `ci/counters` now runs five times on each
side. `hack/ci/perf_report.py` reports a counter only if the ranges of the runs
of the two sides do not overlap, beyond the byte threshold. If they overlap but
the medians differ, the counter is a warning.

The CI comparison of PR 186 reported `writeBodyBytes` of
`stale-reads-single-counters` 12.2% higher. The PR changed only a test, and
the two perfbench binaries had the same SHA-256. Both sides had the same two
values of the workload write bytes, with 12 writes in each run:

| Side | Run 1 | Run 2 | Run 3 | Median |
| --- | ---: | ---: | ---: | ---: |
| main | 29722 | 33351 | 29725 | 29725 |
| pr | 29725 | 33351 | 33351 | 33351 |

The 2026-11-21 entry measured the other path in about 2% of runs. It is now
much more frequent. Results with `--time=virtual --latency-jitter=false
--runs=40`, at `6e90004ed`:

| Experiment | Runs on the other path | Runs whose seed GC deleted 18 objects, not 17 |
| --- | --- | --- |
| `stale-reads-single-counters` | 7 of 40 (33347 to 33351 bytes, not 29721 to 29725) | 7 on the other path, 2 on the usual path |
| `stale-reads-shared-leaves-counters` | 10 of 40 (about 832 KB, not 687 KB) | 10 on the other path, 1 on the usual path |

Each run on the other path deleted one more object after the seed, so the
other path starts in the seed. This agrees with the race of the 2026-11-21
entry. The extra object was not traced.

The medians of three runs of the same binary differ in about 15% of
comparisons for `stale-reads-single-counters` (17.5% for each run), in about
26% for `stale-reads-shared-leaves-counters` (25% for each run), and in about
37% for the two together. With the new rule, a false change needs all runs of
one side on one path and all runs of the other side on the other path. At 25%
for each run, this is about 1.3% for each experiment with three runs, and
about 0.05% with five runs.

The rule has a limit. The two paths are about 12% apart in
`stale-reads-single-counters` and about 21% apart in
`stale-reads-shared-leaves-counters`. A change of `writeBodyBytes` smaller than
that gap hides in the overlap if any of the ten runs takes the other path: in
about 85% to 94% of comparisons with five runs. So the report gives a warning
when the ranges overlap and the medians differ.

Rejected fixes:

- More runs with the median. With five runs, the medians of the same binary
  still differ in about 8% (`stale-reads-single-counters`) to 19%
  (`stale-reads-shared-leaves-counters`) of comparisons.
- A wait for the quiet period after each seed transaction. It removes the
  cause, but it changes the tree of the stale-reads experiments and makes the
  seed of large pools slower in real time (2026-11-21). It is a possible
  follow-up.

## 2026-11-26: a database instance starves a foreign writer of its leaves

Status: accepted (ADR-110). A round whose CASes another writer keeps
rejecting, on a leaf where few CASes of its instance land, writes a yield
request of its instance for the collection, and an instance that keeps a leaf
of that collection busy leaves a gap between its rounds while the request
lasts. The starvation mostly ends, and the loads with low contention, with
contention that a split resolves, and with no contention do not change. Two
instances that write the same hot keys pay for it, and the hot writers of
`false-sharing` are 3–5% slower, because a writer beside them starves. A gap
after each lost leaf CAS, the first candidate, was rejected because it costs
the normal case. The new experiments `foreign-writers` and `foreign-hot-keys`
measure the starvation. The lock waits on a holder of another instance are a
separate problem.

### The question

The entry of 2026-11-25 found a stale read-only call that hangs for up to
28 s under 200 writers on another instance. The cause is not in the stale
view. Each instance that writes a busy leaf of another instance loses almost
every leaf CAS. A read-only transaction meets it after 3 failed validations,
when it takes read locks (ADR-091). A writer on the other instance meets it
on each commit.

### Setup

All runs used `0935676ab` with temporary changes, and `--backend=memory
--delays=s3 --prefix-depth=3 --time=virtual`. The cells of `foreign-writers`
have a measure window of 30 s (20 throughput windows of 1.5 s) and the wide
pool of 20,000 keys in one collection, about 314 leaves. `rw-single` and
`rw-many` give the load, with 50 or 200 workers of each shape. One probe worker
of each shape, a read-modify-write of 1 key and of 10 keys, measures the
latency. The workloads are `local` (the load and the probes on one instance),
`foreign` (the probes on another instance), and `symmetric` (two instances,
each with the load and the probes). The probe means below are 1 key / 10 keys,
and the empty windows are of 20. Each variant ran 2 times on `foreign-writers`
and 3 times on the CI cases.

The normal case is the shapes that do not starve:

- `pair`: a temporary experiment with two instances, each with 1, 5, or 20
  workers of `rw-single` and `rw-many` on the wide pool of one collection.
- The CI cases `false-sharing`, `false-sharing-spans`, `split-merge-fight`, and
  `contention`.
- The `local` cells of `foreign-writers`.

### The cause

Temporary timers on the coordinator rounds, the lock passes, and the
transaction calls showed this sequence:

1. The coordinator merges all writers of its instance on a leaf into one
   round. The first load of a round accepts the cached leaf, so the next round
   sends its CAS about 1 ms after the last one lands.
2. A foreign writer must read the leaf before its CAS. Its CAS then races a
   CAS of the other instance that started first, and loses almost every time.
   In one traced round, all 50 attempts lost, in 21.3 s, of which 9.5 s was
   backoff. The round ended exhausted, and the lock request got a conflict.
3. After the conflict, the parallel lock pass hits the 5 s deadlock timeout,
   and the serial pass after it took 6 to 31 s.

With the ADR-091 escalation turned off, the stale call did not hang. With
`--prefix-depth=5`, which gives each leaf its own prefix limit, the hang
stayed, so the limit of the prefix is not the cause.

On the base, `foreign` at 200 workers took 1,696–2,001 / 15,381–31,340 ms,
with 9 to 20 empty windows. `local` took 188–194 / 320–322 ms. Two instances
that both carry the load (`symmetric`) starve each other's probes too:
1,329–2,818 / 4,367–16,013 ms at 200 workers, with 11 to 19 empty windows.

### Variants against the starvation

`foreign` at 200 workers. These runs used the temporary experiment that
`foreign-writers` replaced, so their base differs a little from the base
above. The same probe in `local` took 186–192 / 322–327 ms.

| Variant | Probe means (ms) | Empty windows | Commits of the load |
| --- | --- | --- | --- |
| Base | 2,352–4,367 / 10,342–10,453 | 11–15 / 18–19 | 54,100–54,300 |
| Contention backoff 1 / 1 ms | 1,911–2,065 / 3,935–6,076 | 12 / 13–17 | 53,600–54,000 |
| Gap of 60 ms, always on | 466–485 / 1,217–1,253 | 0–1 / 3 | 65,500–65,900 |
| Gap of 100 ms, always on | 194–214 / 488–527 | 0 / 0 | 74,000–74,100 |
| Gap of 100 ms after a lost CAS on that leaf | 1,282–2,167 / 10,414–31,097 | 9–11 / 19–20 | 54,100–54,200 |
| Gap of 100 ms after any lost CAS | 196–203 / 501–529 | 0 / 0 | 74,000–74,200 |
| The same, and a fresh load | 123–140 / 306–315 | 0 / 0 | 67,300 |

- A shorter backoff alone does not help: the foreign writer still starts each
  race last.
- A gap that is always on cost 14% to 31% on the 10-key probe of `local` at
  50 workers (gaps of 100 and 150 ms), with nothing to gain.
- A mark on the leaf that lost does not work: the losses are rare and spread
  over many leaves, so a mark almost never covers the next leaf of the probe.
- A gap that grows with the losses and shrinks without them cannot work. A
  gap that is too short gives fewer losses, because the foreign writer then
  lands less often: at 200 workers, 50–69 losses in 30 s with no gap and
  1,127–1,190 with a gap of 100 ms. Such a rule shrinks the gap when the
  foreign writer starves.
- Without the fresh load, about 14% of the rounds of `symmetric` lost a CAS:
  after the gap, the round sent its CAS from a cached state that the other
  instance had changed. The fresh load cut this to 5% to 6%.
- A mark of 1 s, 2 s, or 5 s gave the same results.

The extra commits of the load with a gap come from larger rounds: all leaves
share one prefix partition, whose write limit binds, and with a gap each write
carries more transactions.

### The full candidate

The candidate had the gap of 100 ms after any lost CAS, for 2 s, with a fresh
load in each round while the gap is on (`RetryTiming::foreign_gap`). A fresh
load that finds a change of another writer counted as a lost CAS. Without that,
the fresh loads hid the losses from the contention split (ADR-085), and in the
simulation tests of `contended_keys`, the leaf that four instances share no
longer split.

`foreign-writers`, base and candidate:

| Cell | Base | Candidate |
| --- | --- | --- |
| `local`, 50 | 108 / 226–233 (0) | 111–112 / 230–237 (0) |
| `local`, 200 | 188–194 / 320–322 (0) | 190–192 / 316–324 (0) |
| `foreign`, 50 | 418–476 / 1,185–1,487 (1–6) | 100–106 / 262–265 (0) |
| `foreign`, 200 | 1,696–2,001 / 15,381–31,340 (9–20) | 129–133 / 303–320 (0) |
| `symmetric`, 50 | 511–820 / 3,018–5,028 (2–16) | 117–127 / 301–313 (0) |
| `symmetric`, 200 | 1,329–2,818 / 4,367–16,013 (11–19) | 160–175 / 400–417 (0) |

The empty windows are in parentheses. In `symmetric`, the leaves split 1 to 69
times in each cell on the base, and 0 to 10 times on the candidate.

### The cost to the normal case

With no lost CAS, the gap never turns on. The `local` cells, `contention`
(latency and throughput 0.97 to 1.03 of the base), and `split-merge-fight`
(0.99 to 1.01) did not change.

When several instances write the same leaves, every instance loses some
CASes, so the gap is on most of the time. Ratios to the base: mean latency,
and commits in parentheses:

| Case | Candidate | Fresh load only after a wait |
| --- | --- | --- |
| `pair`, 1 worker | 0.81–1.03 (0.97–1.23) | 1.01–1.02 (0.98–0.99) |
| `pair`, 5 workers, `rw-single` | 0.97 (1.03) | 1.09 (0.92) |
| `pair`, 20 workers, `rw-many` | 1.18 (0.85) | 1.20 (0.83) |
| `pair`, backend reads | 2.2–2.8 | 1.08–1.94 |
| `false-sharing`, hot writers | 1.00–1.03 (0.97–1.00) | 1.00–1.03 (0.97–1.00) |
| `false-sharing`, `bg-rmw-seq` | 1.44 (0.69) | 1.45 (0.69) |
| `false-sharing`, `bg-rmw-pool` | 1.16 (0.87) | 1.08 (0.93) |
| `false-sharing-spans`, hot writers | 1.11–1.21 (0.83–0.91) | 1.00–1.05 (0.95–1.00) |
| `false-sharing-spans`, `bg-rmw-seq` | 2.43 (0.41) | 1.96 (0.52) |
| `false-sharing-spans`, `bg-rmw-pool` | 1.48 (0.68) | 1.17 (0.86) |

The read-only background shapes got faster (0.76 to 0.99). With the fresh
load only after a wait, `foreign` still took 172–187 / 347–387 ms at both
loads, and `symmetric` 155–222 / 364–523 ms, with no empty windows.

In `false-sharing`, the background instance writes the leaves around the hot
keys with several workers, and it loses CASes to the hot writers, so its gap is
on. The hot writers gain nothing from the gap: they are not starved. The
background instance lost about 47 CASes in each run, and the instance of the
load in the starvation case 50 to 69. Three narrower variants failed:

- The wait only on a leaf with a recent lost CAS or foreign change: `foreign`
  at 200 workers took 555–958 / 2,048–7,857 ms, with 4 to 17 empty windows.
- The gap only for a round that starts within 5 ms of the last round of its
  leaf: `false-sharing-spans` `bg-rmw-seq` was still 2.06 times slower,
  because its leaf is busy too.
- The fresh load alone, with no wait: `foreign` at 200 workers took
  815–1,154 / 4,367–7,510 ms, with 6 to 17 empty windows.

### Lock waits on a holder of another instance

At 200 workers in `symmetric`, the probes of one instance still stopped for
several windows in some runs, with or without the gap. The two probes of that
instance stop in the same windows, so the cause is on the whole instance. A
trace showed lock waits, not CAS rounds: 41 rounds took 500 ms or more, but
751 lock acquisitions took 1 s or more. A waiter on a holder of another
instance gets no notice when the holder ends. It polls the transaction record
of the holder with the `RetryTiming.wait` schedule (200 ms, up to 5 s), and it
keeps its own locks while it waits. A poll of at most 500 ms seemed to help,
but 2 runs are too few to show it.

### Yield requests

Only the writer that starves knows that it starves, so the next design lets
it tell the other instances. Each step below ran on `foreign-writers` at 200
workers. The probe means are 1 key / 10 keys.

| Variant | `foreign` (ms) | `symmetric` (ms) |
| --- | --- | --- |
| A request for each leaf, after 5 rejected CASes in a row, read after a lost CAS | 1,785–2,329 / 10,559–15,775 | 3,088–9,591 / 21,067–22,471 |
| The same, also read while the rounds of a leaf run back to back | 1,919 / 7,713 | |
| A request for the whole collection | 385 / 1,139 | |
| The same, after 10 rejected CASes, withdrawn when the round lands | 484–987 / 1,807–2,034 | 390–708 / 1,487–3,422 |
| One request for each instance and collection, kept for 5 s | 274 / 675 | 249–284 / 687–786 |
| The same, kept for 10 s | 192 / 456 | 226–308 / 602–765 |
| The same, 5 s, without the fresh load | 224 / 542 | 328–346 / 774–867 |

- After a lost CAS alone, the instance of the load almost never reads the
  requests. It loses a CAS only when the starving writer lands one. In one
  run, it read them 98 times and yielded on 223 rounds of about 54,000
  commits.
- A request for one leaf leaves each leaf and each later round of the probe
  transaction to its own detection.
- A request that the round withdraws when it lands ends the yield too early,
  so the next round of the same transaction starves again.
- The fresh load is not needed. Without it, no change of another writer
  hides from the contention split, so the change of the first candidate that
  reports one is not needed either.

The longest streak of rejected CASes of each round, in one run of 30 s, on the
base:

| Case | 5–9 | 10–19 | 20–49 |
| --- | --- | --- | --- |
| The starving probe instance (`foreign`, 200 workers) | 33 | 20 | 11 |
| `pair`, 20 workers, each instance | 128–131 | 1–2 | 0 |
| `false-sharing`, worst instance | 7 | 1 | 0 |
| `false-sharing-spans`, worst instance | 4 | 2 | 1 |

So the threshold is 10. A reader that polled at the first round of a busy
leaf added 37% to the backend reads of `contention`, which has one instance.
A poll only after a leaf stays busy for 1 s adds 28%, about 3.5% of all its
backend operations, with no change in latency or commits.

### The hot-key shapes

`foreign-hot-keys` checks whether a hot subset of keys starves a foreign
writer. On the base, the probes with their own keys in a leaf of hot load keys
took 55–58 ms, the same as on the instance of the load: the contention split
separates them. The probes that write hot keys of the load took 63–109 /
108–2,203 ms at 200 workers. On the instance of the load, the same probes took
85 / 15,744 ms: a conflict on the same keys, not a race of leaf CASes.

### The final change

The change counts only the rejections that a key change of another writer
causes, and a change of the node starts the count again. With every rejection
counted, splits gave long streaks too, and `false-sharing-spans` `bg-rmw-seq`
took 1.15–1.16 times the base, against 1.04 between two runs of the base. The
round writes the request during its retry backoff, not between its leaf load
and its CAS.

Ratios to the base, from two runs of the change against two runs of the
base, 3 runs each, 2 for `pair`. The noise is the ratio between the two runs
of the base:

| Case | Change | Noise |
| --- | --- | --- |
| `pair`, 1, 5, and 20 workers | 0.96–1.04 | |
| `false-sharing`, `bg-rmw-seq` | 1.11 | 1.09 |
| `false-sharing-spans`, `bg-rmw-seq` | 1.06–1.14 | 1.04 |
| `false-sharing-spans`, `span` | 0.94–1.20 | 1.06 |
| `false-sharing-spans`, other shapes | 0.98–1.05 | 0.99–1.01 |
| `contention`, backend reads | 1.28 | 1.00 |

The background shape `bg-rmw-seq` of `false-sharing-spans` writes a busy leaf
beside the hot writers of other instances, and it is about 10% slower. Some
rounds of this experiment reach the threshold: a prototype with the same
threshold wrote 38 requests in 3 runs. The runs did not record which instance
wrote them.

`foreign` at 200 workers took 227–283 / 524–714 ms, and `symmetric`
311–427 / 767–1,463 ms, with 4 to 9 empty windows of the 10-key probe.

The hot keys of `foreign-hot-keys` pay for it. Both instances get long streaks
of rejections from each other, so both request and both yield, and a yielding
instance holds its locks longer:

| `foreign-hot-keys`, hot keys, 200 workers | Base | Change |
| --- | --- | --- |
| Probe, 1 key / 10 keys (ms) | 63–109 / 108–2,203 | 119–237 / 566–30,053 |
| Commits of the probe | 340–874 | 131–276 |
| Commits of the load | 4,199–5,975 | 5,678–7,534 |

Two variants did not remove this cost:

- A wait only on rounds that start at most 5 ms after the last round of their
  leaf: the 1-key probe took 152–219 ms, and `foreign` 1,027 ms on the
  10-key probe.
- A threshold of 20: the 1-key probe took 96–327 ms, but `foreign` took
  1,395–1,510 ms on the 10-key probe, and `symmetric` 1,400–6,369 ms with up
  to 18 empty windows.

### The CI comparison: a fair race between five instances

The CI comparison of the final change found a regression in
`conflict-sweep-short`, with 5 instances of 20 workers each on 50 keys of one
collection. These runs used `82647a529` with the harness of the change. The
cells ran 8 times, `foreign-writers` 3 times at 200 workers, and
`false-sharing` 32 times. Temporary logs counted the requests and the waits.

| `conflict-sweep-short/5/keys1-pool50` | Base | Change |
| --- | --- | --- |
| p50 / p90 (ms) | 86 / 890 | 180 / 933 |
| Throughput (tx/s) | 62.7 | 53.6 |
| Instances that wrote a request | | 24 of 40 |

No writer starves in this cell: the p90 of the base is the same. In a fair race
between five instances, a round loses ten CASes in a row often enough, so most
instances wrote requests, and all instances yielded to each other. Each wait
was 113 ms on average.

Two variants:

- An instance with its own request does not yield. The sweep took 118 ms
  at p50, but in `symmetric` both instances requested, so neither yielded, and
  the 10-key probe had 17–20 empty windows again.
- The streak, and also at most one landed CAS in 8 among the recent leaf CASes
  of the instance on that leaf (up to 64). A fair race lands about one in
  five. A version that required a full history of 64 outcomes missed the
  probes of `foreign-writers`. They write random keys, so their leaves have
  almost no history, and the instances wrote 6 requests in 3 runs.

| Case | Base | Streak only | Streak and share, prototype |
| --- | --- | --- | --- |
| Sweep, p50 / p90 (ms), tx/s | 86 / 890, 62.7 | 180 / 933, 53.6 | 88 / 908, 62.9 |
| Sweep, requests in 8 runs | | 40 | 2 |
| `foreign`, 10-key probe: commits, empty windows | 1–3, 18–20 | 43–55, 4–6 | 17–42, 7–15 |
| `symmetric`, 10-key probe: commits, empty windows | 2–4, 18–19 | 19–40, 2–8 | 29–36, 5–7 |

With the share, `conflict-sweep-short` has no conclusive change against the
base in any cell. In `false-sharing`, the hot writers `hot0` and `hot2` are
3.0–3.2% slower at p50, and the CI comparison of the final change found all
four hot writers 3.6–4.8% slower. Most requests there come from the background
instance, on the leaf that it shares with a hot key, where it lands fewer than
one CAS in 8. The hot instances then yield for the whole collection.

The prototype of the share kept the outcomes of a leaf until a prune removed
the leaf, so how long they lasted depended on the other leaves of the instance.
The final change keeps them for a fixed time after the last outcome. That time
moves the cost between the two cases. In the sweep, the workers of an instance
can wait for the locks of other instances for longer than 500 ms, so the
instance forgets its share. After a yield, a starving writer keeps the
landings of the yield, and requests again later with a longer time. Over 16
runs of the sweep, and 3 runs of `foreign-writers`:

| Lifetime of the outcomes | Sweep against the base | `foreign`, 10-key probe | `symmetric`, 10-key probe |
| --- | --- | --- | --- |
| 500 ms | p50 +22.5%, throughput −5.4% | 32–56, 3–7 | 29–40, 3–6 |
| 5 s | no conclusive change | 24–28, 10–12 | 17–38, 5–11 |

The probe columns are commits and empty windows. The final change uses 5 s,
the lifetime of a request.

In 3 runs of `foreign-hot-keys` at 200 workers, the probes on the hot keys
varied too much between runs to show the cost of the hot keys. The 1-key probe
of `true-contention` committed 76–247 times in the base, 199–249 times with
the streak only, and 126–469 times with the share.

### Conclusions

- The instance that writes a leaf back to back must yield, because the foreign
  writer must read the leaf before each CAS. A gap of about 3/2 of a load and
  a CAS between the rounds of each leaf ends the starvation.
- The instance that yields cannot tell a starving foreign writer from an active
  one. Each rule on its side alone also yields in the normal case, and there
  it costs up to 2.4 times on a busy leaf beside foreign writers.
- Only the writer that starves knows that it starves: another writer rejects
  many of its CASes in a row. A yield request in an object of the collection,
  which an instance reads only while it keeps a leaf of that collection busy,
  keeps the normal case free of the gap.
- A streak of rejections also comes from a fair race between a few instances.
  The share of landed CASes on the leaf separates the two: a starving writer
  lands almost none. The share also delays a new request after a yield ends,
  so `foreign` has more empty windows than with the streak alone. The
  lifetime of the outcomes moves the cost between the fair race and the
  starving writer.
- The same signal comes from two instances that write the same hot keys.
  There the light writer pays, and no threshold separates the two cases.
- The lock waits on a holder of another instance need their own
  investigation.

## 2026-11-25: a round of checks after a stale view moves its floor

Status: rejected. With writers on another instance, most leaves change between
two confirmations, so a round of checks after a move of the floor does not
remove the checks of the later calls, and it adds backend reads. The
measurement also found a stale call that hangs for up to 28 s under 200
writers on another instance. That is a separate bug. The new CI case
`stale-reads-view-foreign` runs `stale-reads-view` with the writer on a second
instance.

### The question

After a move of the floor of a view, each leaf needs a confirmation after the
new floor before a call can cut at it. A write of another instance does not
advance any watermark of the reader instance, so the calls after a move check
the leaves that they read, one call at a time. The proposal was one parallel
round of checks over the working set of the view right after each move.
[ADR-103](../../docs/adr/103-a-stale-view-keeps-its-cut-point.md) rejected
the round for 50 local writers. No measurement had all writers on another
instance.

### Setup

All runs used `c5ad9d644`, `--backend=memory --delays=s3 --prefix-depth=3
--time=virtual`, and a measure window of 30 s. perfbench divides the window
into 20 throughput windows of 1.5 s. The shapes are those of the `stale-reads`
grid (wide pool of 20,000 keys, about 314 leaves, 5 s bound). A temporary
experiment had two workloads:

- `foreign`: one instance with the readers, and a second instance with
  `rw-single` and `rw-many` as loads, both on one collection
  (`cell.collections = 1`).
- `local`: the same shapes on one instance.

Variants with `-mv` ran only `ro-multi-view` on the reader instance. With
`ro-multi-stale` beside it, the checks of `ro-multi-stale` refresh the shared
cache for the view and hide its cost.

Temporary counters split the time of each view call between the body and the
cut, and counted the calls with a check, the moves of the floor and their
cause, and the leaves that a round would check.

### Where the time goes

`ro-multi-view` alone (`-mv`), 50 writers of each shape, 2 runs with the
counters and without the prototype:

| | Local writers | Writers on a second instance |
| --- | --- | --- |
| Mean, p90 (ms) | 6.5, 21; 5.6, 17 | 12.4, 34; 11.5, 36 |
| Share of the call time in the cut | 99.7% | 96% to 97% |
| Calls with a check | 14%, 12% | 35%, 32% |
| Moves of the floor | 50, 55 | 34, 29 |

Almost all the time is in the checks of the cut. With foreign writers, the
reader spends about 29 s of the 30 s window in about 900 calls that each wait
about 32 ms for a check. The mean then shows only how many fast calls fit
between them, so it varies a lot between runs: from 4.7 to 17.4 ms in the 4
base runs of the next section.

No move came from a key that started after the floor. All moves came from a
floor older than the bound (20 to 31 in 30 s) or from a failed check (5 to
52). A move raises the floor to the latest start among the states of the cut.
With foreign writers those states are old, so the new floor expires again
after about 1 s on average, not after the 5 s of the bound. Three other
proposals do not act on these causes: key intervals for range scans, key
starts that survive the eviction of earlier states, and a move of the floor to
the floor of another view.

### The prototype

The view recorded the leaves that its calls read. After a move, a round
checked each recorded leaf whose cached state did not reach the new floor (the
watermark filter), at the parallelism of point-leaf work (16). Switches
selected the variants:

- the round in a background task, or in the call that moved the floor;
- the floor raised to a barrier near the present: alone, or to the barrier of
  the round after the round;
- the working set kept across moves;
- a round also after a failed check.

At today's move rate, a round with the watermark filter checks 1.04 to 1.22
times the leaves that the calls check. Without the filter it checks up to 1.8
times as many.

Results of `ro-multi-view` alone at 50 writers of each shape. Each variant
ran 2 times in each of two sets of runs, and a row gives the range over the
runs of its variants:

| Variant | Writers | Mean (ms) | p90 (ms) | Calls with a check | Reader backend reads |
| --- | --- | --- | --- | --- | --- |
| Base | Foreign | 4.7 to 17.4 | 24 to 40 | 916 to 934 | 11,400 to 13,600 |
| Raise only | Foreign | 16.3, 19.0 | 40, 41 | 919, 923 | 11,600, 12,700 |
| Rounds, all variants | Foreign | 3.2 to 9.0 | 0.1 to 29 | 662 to 888 | 14,900 to 26,000 |
| Base | Local | 4.5 to 5.6 | 11 to 17 | 600 to 668 | 8,400 to 8,800 |
| Raise only | Local | 6.8, 8.0 | 20, 26 | 600, 604 | 8,700, 9,300 |
| Rounds, all variants | Local | 2.9 to 5.1 | 0.1 | 337 to 650 | 10,200 to 16,700 |

With foreign writers, 86% of the leaves that a round checked had changed
since their last confirmation (2,822 of 3,289 in one cell). The round then
pays full reads, and a key that changed still moves the floor. In the first
set of runs, the floor moved 42 to 56 times in 30 s with rounds, against 34
without. The second set changed the counter of the moves, so its counts do
not compare. The calls with a check dropped by at most 29%. No variant reached
the target of a mean of at most 3 ms and a p90 of at most 1 ms without more
backend reads.

With local writers, the rounds removed the p90 tail, but the mean gained only
about 1 ms, for more backend reads.

### A stale call that hangs under 200 foreign writers

At 200 writers of each shape on the second instance, the reader committed all
its calls in the first throughput windows, and then nothing for up to 19 of
the 20 windows. It happened with the binary without counters, for
`ro-multi-stale` and `ro-multi-view`, in every run. It never happened with local writers or at
50 writers. The counters showed that the call that hangs does not reach the
cut, so it waits in the body or before it. The 200-writer cells are therefore
not in the results above.

### Conclusions

- With writers on another instance, the cost of a stale view comes from the
  write rate: most leaves change between two confirmations, and a round of
  checks does not make them cheaper.
- A floor that a move raises to the latest start of the cut expires again
  soon with foreign writers. A raise to the present alone made the calls
  slower, because each leaf then needs a check.
- The hang under 200 foreign writers is a bug to fix before more measurements
  at that load.

## 2026-11-21: seed transactions race the splits of the seed

Status: the seed stays as it is. `ci/counters` now runs three times on each
side, and `hack/ci/perf_report.py` compares the median of each counter, so a
run that takes the other path is not reported as a change.

A CI comparison on 2026-11-20 reported `writeBodyBytes` of
`stale-reads-shared-leaves-counters` 20.9% lower, with the same number of
backend operations. The base binary gave the other value in one run, so the
change was not in the code. The counters of `ci/counters` run in virtual time
without latency jitter, and they should repeat with the same binary.

The seed writes each pool in transactions of 64 keys (`SEED_BATCH` in
`runner/seed.rs`). It waited for the quiet period only after the last one. A
transaction that started while the splits of the one before it ran could get
`Conflict` on its locks and back off. The jitter of that backoff comes from
the process RNG (`glassdb-concurr` `retry.rs` and `entropy.rs`). In about 2% of
runs, a transaction got a third conflict and reached `SERIAL_FALLBACK_AFTER`
in `algo.rs`. It then renewed its identity, and the seed ended with another
tree. The writer of the cell then wrote more of its CASes to larger leaves.
Runs with all entropy from a fixed seed repeated exactly. Runs with only the
backoff jitter from a fixed seed also stopped varying, and runs with only the
identity bytes from a fixed seed did not.

Rejected fixes:

- A process with fixed entropy. Each run of perfbench is its own process, so
  all runs of `ci/timing` would repeat. A change that adds or removes one
  random draw anywhere would also move the seed to another path.
- A wait of 1 s of model time without splits and merges after each seed
  transaction. It removes the race, and the counters repeated in 200 of 200
  runs. But it adds a wait to every seed transaction, which costs about 5
  minutes for a pool of 20,000 keys in real time, and it changes the tree of
  the two experiments.

Results with `--time=virtual --latency-jitter=false --runs=1`, 200 runs of
`stale-reads-shared-leaves-counters` for each seed, the second one with a
temporary patch of the wait:

| Seed | Distinct `writeBytes` | Seed splits | Transactions in the window | Backend reads per transaction |
| --- | --- | --- | --- | --- |
| A wait only after the last transaction | 423166 (196 runs), 534795 (4 runs) | 15 | 28154 | 0.09 |
| A wait after each transaction | 462716 (200 runs) | 21 | 5674 | 0.51 |

With the wait, each transaction starts on a tree whose splits ended, so the
leaves of these two experiments are smaller. The other `ci/counters`
experiments did not change in three runs of the whole set.

With three runs, a side shows the other value only when two of its three runs
take the other path: about 0.1% instead of about 2%. The three runs of all
`ci/counters` experiments take 2 s instead of 1 s.

The `rmw-*-counters` experiments also vary by a few bytes of `writeBytes` in
each run. The likely cause is that model wall time starts at the real time of
the process, so encoded timestamps change their length. (Later, the encoding
of timestamps got a fixed length.) This was not traced. The byte threshold of the report already hides it.

## 2026-11-20: a stale view that keeps its cut point

Status: a prototype made the stale view calls of the `stale-reads` grid cost
almost no backend operation at every writer count, also with the bound on each
call. It is the evidence for
[ADR-103](../../docs/adr/103-a-stale-view-keeps-its-cut-point.md). The
prototype was not committed. The committed change has the same results (see
the last section).

### The question

At `5b681e0b8`, a stale view call of 10 keys costs about as much as
`Database::tx`. After each call, the floor rises to the latest start among the
states of its cut. A local writer installs a new leaf state almost all the
time, so the floor follows the present, and the next call checks most of its
states. The question was what a view needs to cut at a past point with no
check.

### Variants

The prototype added these parts one at a time. Environment variables switched
them, so one binary ran all variants:

- **Fixed point**: the bound applies only to the first call of a view. Later
  calls have no cutoff, and the body reads at the floor of the view.
- **History**: the decoded cache keeps up to eight replaced states for each
  node path. A read at the floor uses the state whose interval covers the
  floor.
- **Early replay**: a call that read an earlier state and then missed the
  floor replays at the newest states before any check.
- **Key intervals**: the cut of a view call uses the interval over which each
  read key kept its writer, from every known state of its leaf. A lagging key
  passes a check when the new leaf state shows the same writer.

All runs used `--backend=memory --delays=s3 --prefix-depth=3 --time=virtual`,
the `stale-reads` experiment, and 30 s measure windows
(`--set=cell.measure.until="duration" --set=cell.measure.duration="30s"`).
Runs with one reader shape set
`workloads.stale-reads.groups.all.shapes`, and runs with more instances set
`cell.databases`. Temporary counters printed `DBG gla65` lines.

### Results by variant

Mean latency of `ro-multi-view` in ms. A range or a list shows repeated runs:

| Case | Baseline | Fixed point only | + history | + early replay | + key intervals |
| --- | --- | --- | --- | --- | --- |
| 1 writer, 1 instance | 36 | 30 | 0.5 | 0.6 | 0.21 |
| 1 writer, 2 instances | 29 to 40 | - | 3.5 | 0.2 | 0.28 |
| 50 writers, 1 instance | 39 to 93 | 78 | 102 to 106 | 4 to 46 | 3.1, 4.6 |
| 50 writers, 2 instances | 48, 65 | - | 34, 65 | 22, 61 | 11, 20 |

The fixed point alone changed little: with no earlier states, a call that
used a new state still moved the floor. History alone made 50 writers worse.
A call that missed the floor checked the earlier states that it had read, and
those checks always found a change, so the call paid a second round. Early
replay removed the second round.

The cells at 50 writers vary up to two times between runs of the same
variant, also in the baseline. Compare them only roughly.

### Why leaf intervals miss at 50 writers

With history and early replay, about half of the leaves of each 10-key call
had no state that covered the floor. The counters sorted these misses on one
instance, at 50 writers:

| | Depth 8 | Depth 64 |
| --- | --- | --- |
| Misses | 3648 | 3822 |
| Gap shorter than 100 ms | 3162 | 3285 |
| Gap of 100 ms or more | 481 | 536 |
| Mean gap | 76 ms | 76 ms |
| No earlier state left | 1 | 0 |

A local CAS proves that the old state was current until the CAS was invoked,
and the new state is known current only after it is installed. The write took
effect at an unknown point between the two, so a floor in this gap has no
state. The gap is about one write round. The backend writes of the cell give an
estimate of 6 writes for each leaf in each second, so about 45% of the leaves
are in a gap at any point. More depth did not help.

### Key intervals

A write changes one or a few of the about 64 keys of a leaf. The committed
writer of a key never comes back after it changes, so a key with the same
writer in two leaf states did not change between them. The key interval spans
the write gaps of the other keys.

With key intervals, at 50 writers on one instance, 96.7% of the calls cut at
the floor (41,297 of 42,700), and 0.16 checks were needed for each call.

### The full grid

Mean latency in ms on one instance, `5b681e0b8` against the prototype with all
parts:

| Writers of each shape | 1 | 50 | 100 | 200 |
| --- | --- | --- | --- | --- |
| `ro-multi-view` | 31 → 0.12 | 100 → 3.3 | 128 → 3.3 | 155 → 4.8 |
| `ro-single-view` | 10 → 0.01 | 32 → 0.32 | 14 → 0.51 | 55 → 0.58 |
| `ro-multi-stale` | 32 → 0.08 | 91 → 1.1 | 127 → 1.7 | 158 → 2.7 |

- The median of these three shapes was 0.05 ms or less in every cell.
- `ro-single`, `ro-multi`, `ro-single-stale`, and the writers did not change.
  At 200 writers, the writers committed 54,801 transactions before and 54,621
  after. No cell had failures.
- `ro-multi-stale` uses a new view for each call, so its gain comes from the
  key intervals alone.
- The earlier states used 75 MB in this run, and 26 to 95 MB in the other runs.

### The remaining cost with several instances

At 50 writers of each shape, the median of `ro-multi-view` was 0.05 ms and the
90th percentile about 31 ms on 2 and on 4 instances:

| | 2 instances | 4 instances |
| --- | --- | --- |
| Calls at the floor | 96.6% | 97.2% |
| Moves of the floor | 202 | 179 |
| Moves where a read key changed after the floor | 184 | 154 |
| Checks for each call | 1.15 | 1.5 |
| Checks that passed only because the key kept its writer | 78% | 82% |

The floor moves when a call reads a key for the first time after the floor,
and a foreign writer changed the key before any confirmation after the floor.
After a move, each leaf needs one confirmation after the new floor, because a
foreign write does not advance the interval of the state that it replaces. So
the cost is about one check for each leaf after each move, with a move about
every 30 calls.

### A bound on each call

The variants above apply the bound only to the first call of a view, which is
the same as a view with `Duration::MAX`. A last variant kept the bound on each
call: a call reads at the floor only while the floor is
within its cutoff, and otherwise moves the floor. With the 5 s bound of the
experiment, mean latency in ms (median 0.05 ms or less in every cell):

| Writers of each shape | 1 | 50 | 100 | 200 |
| --- | --- | --- | --- | --- |
| `ro-multi-view`, first call only | 0.12 | 3.3 | 3.3 | 4.8 |
| `ro-multi-view`, each call | 0.12 | 3.0 | 3.9 | 5.0 |
| `ro-single-view`, first call only | 0.01 | 0.32 | 0.51 | 0.58 |
| `ro-single-view`, each call | 0.02 | 0.43 | 0.47 | 0.70 |

The difference is within the variance between runs. The writers committed the
same number of transactions in both runs. In the whole grid with the bound on
each call, the views moved their floor 1,886 times in 5.5 million calls. With
50 writers of each shape on two instances, two runs of `ro-multi-view` had a
mean of 10.6 ms and a 90th percentile of 35 ms. That is in the range of the
variant with the bound on the first call only.

### The committed change

The committed change keeps earlier states only for the leaves that a view
read, and keeps a fixed number of them for each floor, plus the newest one
while a floor is raised
([ADR-103](../../docs/adr/103-a-stale-view-keeps-its-cut-point.md)). The
earlier states of a path are a cache entry of their own. Mean latency in ms on
the full grid, `5b681e0b8` against the change, one run (median 0.051 ms or
less for these shapes after the change in every cell):

| Writers of each shape | 1 | 50 | 100 | 200 |
| --- | --- | --- | --- | --- |
| `ro-multi-view` | 31 → 0.15 | 100 → 3.0 | 128 → 3.4 | 155 → 4.3 |
| `ro-single-view` | 10 → 0.02 | 32 → 0.37 | 14 → 0.53 | 55 → 0.67 |
| `ro-multi-stale` | 32 → 0.11 | 91 → 1.9 | 127 → 1.8 | 158 → 3.4 |

Three earlier versions gave about the same numbers in one run each. Without
the newest earlier state, `ro-multi-view` had 0.18, 3.9, 3.4, and 4.7 ms. With the
earlier states of every leaf in the cache entry of its latest state,
`ro-multi-view` had 0.11, 3.0, 3.1, and 5.0 ms. With the earlier states of
every leaf in an entry of their own, it had 0.17, 3.8, 3.8, and 5.6 ms.

The `Database::tx` shapes, `ro-single-stale`, and the writers did not change,
and no cell had failures.

A first version kept, for each floor, only the newest state that started at or
before it. Two runs of each rule, mean latency in ms:

| Writers | Shape | Every later state | One state for each floor | Two states for each floor |
| --- | --- | --- | --- | --- |
| 50 | `ro-multi-view` | 2.7 | 5.2, 4.0 | 2.9, 3.1 |
| 50 | `ro-single-view` | 0.26 | 0.52, 0.55 | 0.37, 0.30 |
| 200 | `ro-multi-view` | 5.1 | 4.9, 4.9 | 5.7, 5.2 |
| 200 | `ro-single-view` | 0.70 | 1.08, 0.95 | 0.68, 0.72 |

The "every later state" column is one run of the rule that ADR-103 first had.
With one state for each floor, a key that the write after the floor did not
change loses the end of its interval when a later write changes it, so the view
moves.

### Conclusions

- A view needs a point that it keeps, the earlier states of each leaf, and the
  interval of each key. Each part alone gives little.
- A bound on each call costs almost nothing more than a bound on the first
  call only, so ADR-103 keeps the bound on each call.
- The prototype kept earlier states for index nodes too, and did not limit
  their memory. The committed change keeps them for leaves only, and two for
  each floor of the live views.
- A round of checks over the working set of a view right after a move could
  reduce the remaining cost with several instances. It was not tried.

## 2026-11-20: direct structural lock CASes beside coordinator rounds

Status: no coordinator round lost its leaf CAS to a structural change. The
node lock changes that a split or a merge writes with its own CAS cost a round
at most one extra leaf load, a few times in a run. GLA-22 does not move these
CASes into the round.

A split or a merge writes some node lock changes with a direct CAS, outside
the coordinator round: the release of its structural gate
(`StructuralNodeAccess::release_structural_gate`) and the removal of a merge
reservation or the abandon of a merge (`update_node`). The question was
whether these CASes make the rounds on the same leaf slower. A direct CAS
that lands first makes the round reload, plan again, back off and CAS again.

No experiment showed this. `split-merge-fight` (both starts) and
`membership-churn` have no splits and no merges in the warm-up or in the
measure window at `52d04f0ea`. So the new experiment `structural-rounds`
keeps the leaves changing during the measurement, with small leaves
(`leaf-max-entries = 16`, `leaf-min-entries = 4`) on one database instance:

- `grow`: four workers create keys 1 to 511 in ascending order, except the
  keys of the writers, so the leaves split.
- `shrink`: four workers delete the same keys, so the leaves merge.
- `quiet`: the writers alone, after 60 s with no split and no merge.
- In all three cells, four writers do read-modify-write on keys 0, 128, 256
  and 384.

A temporary patch counted these direct CASes on leaves, and the ones that
another write rejected (`TopologyStats::direct_lock_writes`, reported by
perfbench in the `measure` section). It was removed after the measurement,
because the result changed no decision. All runs used `--time=virtual
--latency-jitter=false --runs=1`.

Results of three runs on `52d04f0ea` with the experiment and the patch:

| Cell | Splits | Merges | Direct lock CASes | Rejected | Coordinator CAS retries | Ops per tx |
| --- | --- | --- | --- | --- | --- | --- |
| `grow` | 42, 42, 40 | 0, 0, 0 | 30, 27, 26 | 0, 0, 0 | 3, 4, 2 | 1.43, 1.44, 1.39 |
| `shrink` | 0, 1, 3 | 23, 23, 20 | 30, 28, 28 | 0, 0, 0 | 0, 0, 0 | 1.57, 1.59, 1.49 |
| `quiet` | 0, 0, 0 | 0, 3, 2 | 7, 12, 8 | 0, 0, 0 | 0, 0, 0 | 1.26, 1.92, 1.33 |

The rejected count shows only one side of the race: a direct CAS that a round
write made fail. A round that loses to a direct CAS shows in the
coordinator CAS retries. A temporary patch of `CasWorker::attempt` logged each
retry of a round and the state of the leaf, in three more runs:

- No round CAS was rejected. This covers every write that can race a round,
  also the absorb of a merge, which is not a lock change.
- All retries (4 in each run, all in `grow`) were precondition misses. The
  round loaded a leaf that a split held with its structural gate, so its one
  member got `Wait`, and the round sent no CAS. The split then wrote the leaf
  before the check of the clean plan, so the round loaded the leaf again.

So a direct CAS costs a round at most one leaf load, and only when the round
plans nothing. A round in the same CAS as the gate release could avoid that
load only if the coordinator planned the release first, which the member
order of ADR-028 does not do.

The direct CASes are about 0.7 for each split (26 to 30 for 40 to 42 splits)
and 1.3 for each merge (28 to 30 for 20 to 23 merges). Changes that stop
before they complete release their gate too: `quiet` has 7 to 12 of them for
0 to 3 merges. That is 1 to 2% of the backend operations of `grow` and
`shrink`, in a load that does little else. Moving them into the round would
save some of these writes, only when a round of the same leaf happens to be in
flight. That gain does not pay for the risks of a structural member in the
round: an error of one member ends the round for all members, capacity
admission must never reject a stage that only removes locks, and the member
must handle a CAS in doubt.

The counters do not repeat exactly: the splits of `grow` vary from 39 to 44
over all runs, and the transactions of each cell vary too. The splits and
merges are background work, and their order varies also in virtual time
without latency jitter. So `structural-rounds` has the tag `extra`, not
`ci/counters`. The `quiet` cell can still merge during its measure window,
after 60 s with no change, because the last merges of the leaves of the
writers come later than that.

## 2026-11-18: backend operations on the collection record

Status: the collection record (`_i`) has at most 1.8% of the backend
operations of a measure window, so a merge of `_i` into the tree root (`_r`)
saves little.
[ADR-100](../../docs/adr/100-reject-merging-the-collection-record-into-the-tree-root.md)
rejects the merge.

perfbench emits only the totals of `BackendBreakdown`
(`crates/glassdb-bench-scale/src/backend_breakdown.rs`). A temporary patch on
`c85bebf5c` emitted the counts of each `ObjectRole` for each phase of a cell:
seed, open, warm-up, measure window, and shutdown. It also counted the failed
conditional writes. The measure window has the same totals as the `costs` of
the cell. All runs used `--time=virtual`. The `ci/counters` experiments used
the options of `make bench`.

Share of the collection record in the operations of the measure window:

| Experiment | Share of `_i` |
| --- | --- |
| All `ci/counters` experiments | 0% |
| `membership-churn` | 0.03% |
| `split-merge-fight` | 0% to 0.11% |
| `load-shift` | 0% to 0.04% |
| `open-in-body` | 0% to 1.8% |

- The highest share, 1.8%, is in the `open-in-body` cell with 5 database
  instances, 4 keys, and a pool of 1,000 keys. Its measure window has 14
  splits, and 212 of its 402 record writes failed.
- Record writes occur in the seeds and in the windows with splits. The one
  exception is the `open-in-body` cell with 5 database instances, 4 keys, and
  a pool of 100 keys: its window has 48 record writes, 18 of them failed, and
  no splits. The cause of these writes is not known. They are part of the 0.1%
  share of the cell.
- Failed record writes occur only with more than one database instance.
- No phase of any cell had a merge.
- In the `ci/counters` experiments, each database instance open reads
  collection records two times: the record of the root collection, and the
  binding of the collection in it.

## 2026-11-08: all experiments run in virtual time

Status: with ADR-091, each experiment that ran in both time modes shows the
same behavior in them, so the experiments have no `time/` tags. `workers` and
`open-in-body` were not compared. The
[2026-10-29 entry](#2026-10-29-experiments-that-need-real-time) found that
`split-merge-fight` and `membership-churn` need real time. A near miss of a
read-only validation caused the difference: CPU time in real time gives a gap
between a read and its validation, and virtual time has no gap. The near miss
then kept a hot leaf in locked commits in real time only. ADR-091 removes that
path. In the diagnostics case with three transactions on one leaf, the three
transactions now share one coordinator round in both modes (0.33 rounds per
transaction). `workers` shows CPU saturation only in real time.

Each mode ran each experiment once, at `c1e4fd732` (ADR-091),
with `--backend=memory --delays=s3`, and `--delay-scale=0.2` in real time.
Ratios are real time to virtual time, from the lowest cell to the highest
cell:

| Experiment | Cells | Throughput | Coordinator rounds per transaction | Backend operations per transaction |
| --- | ---: | --- | --- | --- |
| `affinity` | 20 | 0.80 to 0.86 | 0.97 to 1.05 | 0.95 to 1.06 |
| `conflict-sweep` | 32 | 0.76 to 0.98 | 0.90 to 1.12 | 0.79 to 1.21 |
| `contention` | 21 | 0.80 to 1.03 | 0.92 to 1.03 | 0.86 to 1.12 |
| `false-sharing` | 1 | 0.84 | 1.07 | 1.11 |
| `false-sharing-spans` | 1 | 0.84 | 1.03 | 1.08 |
| `fixed-ranges` | 2 | 0.82 to 0.87 | 1.00 to 1.03 | 1.06 to 1.14 |
| `inline-pressure` | 3 | 0.77 to 0.90 | 0.97 to 1.00 | 1.00 to 1.06 |
| `load-shift` | 3 | 0.97 to 1.01 | 0.97 to 0.99 | 0.94 to 1.01 |
| `membership-churn` | 1 | 0.78 | 1.08 | 1.17 |
| `mixed` | 10 | 0.78 to 0.89 | 0.98 to 1.09 | 0.95 to 1.23 |
| `random-ranges` | 2 | 0.86 | 1.00 to 1.01 | 1.01 to 1.02 |
| `split-merge-fight` | 2 | 0.82 to 1.00 | 0.84 to 1.14 | 0.87 to 1.11 |
| The CI experiments | 9 | 0.81 to 0.93 | 1.00, in the 5 that have rounds | 1.00 |

- The throughput in real time is lower, because CPU time counts five times in
  model time at `--delay-scale=0.2`.
- The widest ranges of `conflict-sweep` are in cells that vary as much
  between two runs in one mode.
- The split and merge counts are the same in both modes, or differ by a few
  splits in the cells where they also vary between runs. In `false-sharing`
  and `false-sharing-spans`, each hot instance splits in the warm-up in both
  modes, and no instance splits in the measurement.
- `fixed-ranges` with one database instance converged in virtual time, but did
  not converge in real time before `max-duration`.
- `open-in-body` with one database instance is very slow in both modes, with
  and without ADR-091: the mean latency of a transaction is about 45 s. In
  real time, the cell `keys1-pool5` missed the cell completion deadline, and
  the run stopped. So the table does not have `open-in-body`. Isolated reruns
  of that cell completed.

## 2026-11-06: contention comes before write spans and leaf sizes

Status: ADR-088 changed `false-sharing`, `load-shift`, and `random-ranges` by
no more than 3%, and `workers` by no more than 2% at 20 to 140 workers. At 200
workers, it changed `workers` by no more than 3% when the order of the runs was
rotated. It cost `fixed-ranges` with 5 database instances
4 to 7% of its throughput, because its merge veto also keeps apart leaves that
only a seed split divided. The cost is accepted: while two leaves are apart,
nothing shows the lost leaf CASes that a merge would cause. In
`false-sharing-spans`, where a write span crosses contended keys, ADR-088 gave
each hot writer about 7.7 tx/s, against 0.3 to 4.3 tx/s when write spans come
first. The [three-way runs](#three-way-runs) compare the two orders.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2
--prefix-depth=3 --drain-timeout=90s` in real time. `base` is `15d82c940`, and
`exp` is `base` with the change of ADR-088. Each pair ran `base` first, except
where the text says otherwise. Ratios are the mean of the `exp` runs to the
mean of the `base` runs.

### Results

| Experiment | Runs | Throughput, `exp` / `base` | Writes/tx, `base` | Writes/tx, `exp` | Changes in the measurement |
| --- | ---: | --- | --- | --- | --- |
| `false-sharing` | 3 | 0.997 | 0.56 | 0.56 | none in either |
| `load-shift`, `crossing` | 3 | 0.979 | 1.36 to 1.40 | 1.40 to 1.44 | none in either |
| `load-shift`, low conflict cells | 3 | 1.003 | 1.05 to 1.33 | 1.02 to 1.27 | splits only, in both |
| `membership-churn` | 3 | 1.097 | 0.90 to 1.25 | 0.86 to 1.03 | none in either |
| `random-ranges`, 1 instance | 1 | 1.002 | 1.45 | 1.45 | 8 splits, 7 merges; 8 splits, 6 merges |
| `random-ranges`, 5 instances | 1 | 1.000 | 3.01 | 2.96 | 15 splits, 6 merges; 2 splits, 2 merges |
| `fixed-ranges`, 1 instance | 1 | 1.003 | 0.98 | 0.98 | 2 splits, 2 merges in both |
| `fixed-ranges`, 5 instances | 3 | 0.933 | 1.44 to 1.57 | 1.90 to 2.02 | `base`: 4 and 4, 5 and 1, 6 and 5; `exp`: 0 and 0, 1 and 0, 1 and 1 (splits and merges) |
| `workers`, 20, 80, 140 | 1 each | 0.999, 0.984, 1.011 | 1.87, 1.11, 0.83 | 1.86, 1.10, 0.83 | `base`: 0, 6, and 0 splits; `exp`: 1, 0, and 1 splits; no merge |
| `workers`, 200 | 4 | 0.959 | 0.63 to 0.68 | 0.62 to 0.65 | at most 2 splits, no merge |

- Each hot writer of `false-sharing` committed 7.60 to 7.88 tx/s in `base`
  and 7.64 to 7.84 tx/s in `exp`.
- `membership-churn` was noisy: 44 to 63 tx/s in `base`, 48 to 67 tx/s in
  `exp`.
- `workers` at 200 was lower in `exp` in the three pairs that ran `base`
  first. A fourth pair ran `exp` first and gave 0.993. Both sides had the same
  splits, no merges, no leaf CAS retries, and the same direct commits for each
  transaction, so the difference is likely the order of the runs. The
  three-way runs, with the order rotated, gave 1.031.

### `fixed-ranges` with 5 database instances

| Measure | `base` | `exp` |
| --- | --- | --- |
| All shapes | 511 to 526 tx/s | 482 to 493 tx/s |
| `fr16-1`, `fr16-4`, `fr16-9`, `fr16-12` | 5 to 15 tx/s each | 7 tx/s each |
| Direct commits for each transaction | 0.59 to 0.61 | 0.49 to 0.51 |
| Lock calls | 8,578 to 10,371 | 14,131 to 15,713 |
| Leaf CAS retries for each transaction | 0.094 to 0.098 | 0.101 to 0.105 |

A probe in `exp` printed each contention split and each merge veto, in one
run. It printed no contention split. The merge for write spans waited about
4,900 times, all but once at six boundaries: `01344`, `04352`, `09344`, and
`12352`, inside the four slow 16-key ranges, and `15616` and `18112`, inside
64-key ranges.
Seed splits made these boundaries. Other database instances write single keys
of the same leaves, so each leaf has a recent foreign writer, and the merge
waits.

These foreign keys are in the same leaf whether or not the leaves merge, so
the veto does not remove their lost leaf CASes. It only removes the direct
commits of the ranges. `base` made 1 to 5 merges and 4 to 6 splits in each
measurement. The probe ran only in `exp`, so their causes are not known.

### Three-way runs

These runs compare three sides: `base`, `exp`, and `rev`. `rev` is `base` with
only the merge condition of ADR-088 for underfull merges, so it puts write
spans before contention: a contention split divides no write span, and a merge
for write spans does not read the writers. Each iteration ran the three sides
in a rotated order. The new experiment `false-sharing-spans` is
`false-sharing` with the hot keys at 1 to 4, and one more instance whose
transactions write the keys 0 and 5, so that its write span crosses the hot
keys.

| Experiment | Runs | `exp` / `base` | `rev` / `base` | Splits and merges in the measurement, `base`; `exp`; `rev` |
| --- | ---: | --- | --- | --- |
| `false-sharing-spans` | 3 | 1.086 | 0.959 | 6 and 0, 3 and 0, 0 and 0; 0 and 0, 0 and 0, 1 and 1; 0 and 0, 6 and 0, 0 and 0 |
| `false-sharing` | 3 | 0.998 | 0.999 | none |
| `fixed-ranges`, 5 instances | 3 | 0.962 | 1.034 | 3 and 3, 5 and 2, 4 and 1; 1 and 1, 1 and 1, 2 and 1; 4 and 2, 6 and 0, 5 and 1 |
| `load-shift`, `crossing` and low conflict | 3 | 0.996, 1.008 | 1.001, 1.003 | splits only, in all |
| `membership-churn` | 3 | 0.864 | 0.856 | none |
| `random-ranges`, 1 and 5 instances | 2 | 0.998, 0.996 | 1.001, 1.010 | 3 to 12 splits and 2 to 11 merges, in all |
| `workers`, 200 | 2 | 1.031 | 1.028 | at most 3 splits, no merge |

`false-sharing-spans` in detail:

| Measure | `base` | `exp` | `rev` |
| --- | --- | --- | --- |
| Each hot writer | 0.45 to 4.32 tx/s | 7.67 to 7.89 tx/s | 0.28 to 4.20 tx/s |
| The writer of the span | 1.3 to 5.9 tx/s | 2.3 to 2.9 tx/s | 4.8 to 10.2 tx/s |
| `bg-rmw-seq` | 16 to 50 tx/s | 83 to 90 tx/s | 13 to 50 tx/s |
| Leaf CAS retries for each transaction | 0.027 to 0.040 | 0.004 to 0.006 | 0.025 to 0.041 |

- In `base` and `rev`, the edges of the run of each hot key divide the write
  span, so the contention split does not occur, and the hot keys stay in one
  leaf with the span. The hot writers changed by a factor of ten from run to
  run.
- In `exp`, the hot keys split apart, and the writer of the span needs a
  locked commit over two leaves.
- `membership-churn` made no splits and no merges on any side, so its ratios
  are noise. Its `base` runs were 63 to 68 tx/s here, against 44 to 63 tx/s in
  the runs before.

### Conclusions

- Where a write span crosses contended keys, contention first gives every
  writer of the leaf except the writer of the span several times the
  throughput, and about one seventh of the leaf CAS retries.
- Where the writers alone keep a write span divided, without contention,
  write spans first gives about 7% more throughput than contention first, and
  3% more than `base`.
- With the merge condition of ADR-088, a leaf that several database instances
  write does not merge. In `fixed-ranges` with 5 database instances, `exp`
  made at most two splits and one merge in each measurement, against up to 6
  and 5 in `base`. With one database instance, all writers are local, and both
  sides made the same changes.
- The merge veto reads the writers of the leaves. They do not tell a boundary
  that a contention split made from one that a size split made, and a
  database instance that writes a key next to the boundary of a range then
  keeps the range divided.
- While two leaves are apart, their write spans show the cost of the boundary,
  but nothing shows the lost leaf CASes that a merge would cause. A measure
  of both costs would be an estimate, as the avoidable time policy was
  (ADR-086).
- A contention split could mark its boundary in the leaf, so that only these
  boundaries wait. This was not tried.

## 2026-11-02: the avoidable time policy against the default

Status: the default topology policy (`writers`) settled in each cell of
`split-merge-fight`, `membership-churn`, and `false-sharing`, and the avoidable
time policy did not. The default had more throughput for the writers in all
three, and less for the scans and the reads that the avoidable time policy
helps with merges. The avoidable time policy is removed (ADR-086).

The experiments of earlier entries left out scans, and ADR-084 did not measure
them. The entry of 2026-10-26 has the comparison on `workers`, `mixed`, and
`load-shift`, where the size causes had the same or more throughput in all
cells.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2
--prefix-depth=3 --drain-timeout=90s` in real time at `b9413e26e`, two runs of
each policy, alternated. The `avoidable` runs passed
`--set cell.database.topology="avoidable"`, and also the seed topology in
`membership-churn` and `false-sharing`. Throughputs are in transactions per
second, and changes are splits/merges.

### `split-merge-fight`

| Start | Policy | Changes in the warm-up | Changes in the measurement | Each writer | Scanner | Backend ops/tx |
| --- | --- | --- | --- | --- | ---: | --- |
| `one-leaf` | default | 0/0, 0/0 | 1/0, 1/0 | 7.4 to 7.7 | 144 to 148 | 1.09 to 1.12 |
| `one-leaf` | avoidable | 1/0, 1/0 | 0/1, 0/1 | 3.8 to 7.1 | 170 to 220 | 0.71 to 0.99 |
| `two-leaves` | default | 0/0, 0/0 | 0/0, 0/0 | 7.7 to 7.8 | 138 to 140 | 1.22 |
| `two-leaves` | avoidable | 0/0, 0/1 | 1/1, 1/0 | 3.5 to 7.3 | 170 to 241 | 0.60 to 0.96 |

- With the default, the `one-leaf` start split once, after the warm-up of
  10 s, and then kept two leaves.
- With the avoidable time policy, the scanner merged the two leaves, and the
  writers split them again. One writer fell to 3.5 to 3.8 tx/s in two runs.

### `membership-churn`

| Policy | Changes in the measurement | Transactions | Backend ops/tx | Direct churner | Locked churner | Scan churner |
| --- | --- | ---: | --- | --- | --- | --- |
| default | 0/0, 0/0 | 3,266 to 3,343 | 2.25 to 2.28 | 3.6 to 6.8 | 1.5 to 1.6 | 47 to 49 |
| avoidable | 6/5, 3/1 | 1,437 to 1,863 | 6.3 to 9.9 | 15 to 18 | 0.3 to 0.6 | 6 to 15 |

### `false-sharing`

| Policy | Changes in the warm-up | Changes in the measurement | Each hot writer | `bg-rmw-seq` | `bg-read-seq` | `bg-rmw-pool` |
| --- | --- | --- | --- | --- | --- | --- |
| default | 67/0, 67/0 | 0/0, 0/0 | 7.9 to 8.1 | 72 to 76 | 156 to 163 | 121 to 122 |
| avoidable | 1/0, 0/0 | 8/0, 13/0 | 1.8 to 4.4 | 19 to 28 | 200 to 228 | 89 to 93 |

### Conclusions

- The default settles on each of these loads. The avoidable time policy keeps
  changing the topology during the measurement.
- The avoidable time policy is the only one that merges two leaves because
  scans cross their boundary. On these loads, its gain for the scans came
  with a loss for the writers of the same leaves.
- The GCS delay model was not measured.

## 2026-10-30: lost leaf CASes separate the keys of database instances

Status: with the size causes, a split for the keys on which a database instance
loses leaf CASes, and an underfull merge only of leaves that the instance
writes, separated the four hot keys of `false-sharing` in all runs. Each hot
writer then committed about 8 transactions per second, against about 2 with
the size causes alone and 4.3 with one key in each leaf. `load-shift` and
`workers` stayed within 1.5% of the size causes alone. ADR-085 records the
mechanism, and its implementation gave the same results. The temporary code
is not in the repository.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2
--prefix-depth=3 --drain-timeout=90s` in real time at `ce7f7b27b`, plus
temporary changes. Each matrix alternated the size causes
alone (`base`) and the variant (`exp`): three runs each of `false-sharing`
(`policy=default`) and `load-shift`, and one run of `workers` at 20, 80, 140,
and 200 workers. Ratios are the mean of the `exp` runs to the mean of the
`base` runs of the same matrix.

### Reproduction

Three runs of each policy of `false-sharing`:

| Policy | Each hot writer | Hot p50 | All shapes | Writes/tx |
| --- | --- | --- | ---: | ---: |
| `default` | 1.53 to 3.01 tx/s | 1.0 to 1.8 s | 559 to 582 tx/s | 0.30 to 0.34 |
| `fixed-1` | 3.83 to 4.58 tx/s | 0.70 to 0.89 s | 672 to 677 tx/s | 0.71 to 0.73 |

`fixed-1` gave about 4.3 tx/s for each hot writer, not the 7.85 tx/s of the
entry of 2026-10-27.

### The heat of a key

A probe recorded each lost leaf CAS under the size causes, when the landed CAS
changed only keys that the round does not access. It kept a decayed sum for each
key, with a half-life of 10 s, in each database instance, and printed the top
key of each instance every 10 s. Three measures:

- `count`: each key of the round gets 1.
- `share`: each key of the round gets 1 divided by the number of keys of the
  round.
- `clean`: as `share`, but only when the keys of the round and the changed keys
  do not interleave.

One run of each load, without splits. The values are of the top key of each
instance in each print:

| Load | `count` p50, max | `share` p50, max | `clean` p50, max |
| --- | --- | --- | --- |
| `false-sharing`, hot writers | 55, 67 | 55, 67 | 47, 67 |
| `load-shift`, first low conflict cell | 15, 21 | 10.5, 21 | 9, 17 |
| `load-shift`, `crossing` | 9.5, 17 | 7, 11 | 6, 9 |
| `load-shift`, last low conflict cell | 14, 23 | 11, 17 | 10, 17 |

- Each hot writer saw only its own key. The background instance of
  `false-sharing` had a `share` of about 2, so only the hot writers asked for
  splits.
- With `count`, the keys of `load-shift` got within a factor of two of the hot
  keys, because a round of 200 workers batches many keys.
- `clean` told the loads apart no better than `share`.

All variants below used `share` with a threshold of 32.

### Variants

All variants used the same split. For a key over the threshold, the instance
that lost the CAS asked for a split of the leaf at the edge of the run of keys
around the key whose recent writers (60 s) are of this instance, or that have
no recent writer. The split key divided no write span, and the side with more
keys outside the run went first. The variants differ in how they tell the
writers of an instance, and in the merge veto:

- **Tag.** Two bytes of the random prefix of each transaction identity named
  the database instance. An underfull merge waited when the recent writers of
  the two leaves had no instance in common.
- **Local, target only.** Each instance kept the transaction identities of its
  commit passes with writes, in an LRU of 131,072 entries. An underfull merge
  waited when the target leaf had recent writers, and none of them was local.
- **Local, both leaves.** As the variant before, but the merge waited when
  either leaf had recent writers, and none of them was local.

### `false-sharing`

| Variant | Each hot writer, `exp` | Each hot writer, `base` | All shapes, `exp` | Writes/tx, `exp` | Changes in the measurement, `exp` |
| --- | --- | --- | ---: | ---: | --- |
| Tag | 7.73 to 8.08 tx/s | 1.78 to 2.58 tx/s | 639 to 648 tx/s | 0.56 | 0, 0, 0 |
| Local, target only | 3.69 to 7.99 tx/s | 1.30 to 2.68 tx/s | 627 to 635 tx/s | 0.52 to 0.58 | 1, 6, 12 |
| Local, both leaves | 7.76 to 8.13 tx/s | 1.57 to 2.51 tx/s | 633 to 640 tx/s | 0.56 to 0.57 | 0, 0, 0 |

- With the local set on the target only, merges passed the veto in two runs,
  and hot writers fell to 3.69 and 5.0 tx/s. A log of these merges showed that
  most of them merged a leaf with a foreign writer only into a leaf with a
  local writer. The merge request came from a write of the leaf while it still
  held a key of the instance, and a split of another instance moved the key
  before the merge ran.
- With both leaves, the merges that passed the veto were of leaves that only
  the background instance wrote.
- With both leaves, the hot p50 was 0.48 to 0.53 s, against 1.2 to 2.0 s in
  `base`.
- The read-modify-writes on the keys 4 to 63 went from 14 to 19 tx/s to 73 to
  76 tx/s, and their reads from 208 to 214 tx/s to 158 to 164 tx/s, with both
  leaves. The entry of 2026-10-27 shows the same trade.
- With both leaves, the veto stopped 1,646 of 1,648 and 2,929 of 2,932
  underfull merge checks in two runs. The probe printed its counts only after a
  lost leaf CAS, so these are the counts until the last lost leaf CAS of the
  run, and the third run printed none. Each write of a leaf of one key asks for
  its merge again.

### `load-shift` and `workers`

Throughput and writes for each transaction, as ratios to `base`:

| Variant | `load-shift` throughput | `load-shift` writes/tx | `workers` throughput | `workers` writes/tx |
| --- | --- | --- | --- | --- |
| Tag | 0.966, 0.958, 1.009 | 1.01, 1.07, 1.01 | 0.995, 1.001, 1.013, 1.010 | 1.01, 1.04, 1.10, 1.00 |
| Local, target only | 1.002, 1.042, 0.987 | 0.97, 0.97, 1.03 | 1.000, 1.002, 0.991, 1.028 | 0.99, 0.95, 0.97, 1.08 |
| Local, both leaves | 1.010, 0.993, 0.997 | 0.97, 1.00, 0.99 | 0.991, 0.994, 0.985, 1.002 | 1.01, 1.03, 1.02, 1.03 |

- No variant asked for a split in `load-shift` or `workers`, and no variant
  merged. All cells were quiet.
- The `crossing` cell of the tag variant was below each `base` run (2,983 to
  3,032 tx/s against 3,049 to 3,224 tx/s). The variant asked for no change
  there, and the variant with both leaves gave 0.993 in the same cell, so this
  is noise.

### Implementation

The implementation of ADR-085, without the temporary changes, against the size
causes alone at `ce7f7b27b`, in the same layout:

| Measure | Implementation | `base` |
| --- | --- | --- |
| `false-sharing`, each hot writer | 7.78 to 8.01 tx/s | 1.58 to 2.43 tx/s |
| `false-sharing`, all shapes | 637 to 643 tx/s | 578 to 596 tx/s |
| `false-sharing`, hot p50 | 0.50 to 0.53 s | 1.1 to 1.8 s |
| `false-sharing`, changes in the measurement | 0, 0, 0 | 0, 0, 12 |
| `load-shift`, throughput as a ratio to `base` | 0.995, 1.000, 0.982 | 1 |
| `load-shift`, writes/tx as a ratio to `base` | 1.04, 0.99, 1.04 | 1 |
| `workers`, throughput as a ratio to `base` | 1.007, 0.999, 0.996, 1.010 | 1 |
| `workers`, writes/tx as a ratio to `base` | 0.99, 1.04, 1.12, 1.00 | 1 |

All cells were quiet. The cell of 140 workers had 1.12 times the writes for
each transaction in its one run. The tag variant had 1.10 there, and the other
cells were within 0.99 to 1.04.

### Conclusions

- A share of each lost leaf CAS for each key of the round tells false sharing
  from the random loads of `load-shift`. The threshold of 32 had a margin of
  about 1.5 over the top key of `load-shift`.
- A split at the edge of the run of keys of one instance separated the hot keys
  in a few splits, and left their neighbors in moderate leaves.
- A veto of underfull merges that reads the writers of both leaves keeps the
  boundaries, after the lost leaf CASes that paid for them stop. A database
  instance that writes only one of the two leaves must not merge them.
- A set of local transaction identities gave the same results as an instance
  tag in the transaction identity.
- `load-shift` never came near the threshold, so these runs do not show how
  close a load must be to cause a wrong split.

## 2026-10-29: experiments that need real time

Status: of the experiments that had no known time mode, `inline-pressure` and
`contention` show the same behavior in virtual time, so they have the tag
`time/virtual`. `split-merge-fight` and `membership-churn`
need real time: in virtual time, the `avoidable` policy does not split, and the
direct churner is 13 times as fast.

Each experiment ran once in each mode, with `--backend=memory --delays=s3
--prefix-depth=3 --drain-timeout=90s`, and `--delay-scale=0.2` in real time.
Latencies in virtual time are 10 to 25% lower, because they have no timer
rounding, so a throughput ratio of 0.8 to 0.9 (real / virtual) is expected. The
other differences:

| Experiment | Throughput, real / virtual | Other differences |
| --- | --- | --- |
| `inline-pressure` | 0.81 to 0.88 | None in locks and splits. 1.16 against 1.09 backend operations per transaction in recovery. |
| `contention` | 0.89 to 0.92 in the cells without locks; 0.67 to 0.71 in the cells with locks | The same cells take locks. 7.1 to 7.3 backend operations per transaction in the cells with locks, against 5.2 to 5.4. |
| `split-merge-fight` | 0.61 (`avoidable`), 0.79 (`fixed-1`), 0.81 (`fixed-2`) | `avoidable`: 1 split and 1 merge, against no split and 1 merge, and 1.02 backend operations per transaction, against 0.66. |
| `membership-churn` | 0.63 | The p50 latency of the direct churner is 748 ms, against 58 ms. |

## 2026-10-28: keys that transactions commit together

Status: with the size causes and a soft cap of 48 entries, a leaf boundary
can divide a range of keys that transactions write together, and nothing
moves it. Temporary code merged two adjacent leaves when the same span of
written keys crossed their boundary again and again, and moved soft cap
splits to a key that divides no recent span. Transactions on fixed ranges of
16 keys then had 1.20 to 1.24 times the throughput of the band alone, with
0.85 to 0.92 of the writes. Random ranges, `load-shift`, `mixed`, and
`workers` did not change, and were quiet. Each condition of the merge was
needed to stop changes that do not pay. The temporary code is not in the
repository.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2 --prefix-depth=3`
at `8c6a1149f`, plus temporary changes. Ratios are to the size causes with the
default soft cap of 48 entries and underfull threshold of 12 (`S48`) of the same
set of runs, which ran alternated.

### Loads

The `perfbench` experiments `hack/perf/experiments/random-ranges.toml`
and `hack/perf/experiments/fixed-ranges.toml` have one collection of
20,000 keys, with 8 workers of `rw-single` and of `ro-single`, and two cells:
one database instance, and five that share the collection.

- **Random ranges:** 8 workers of read-modify-write transactions of 16
  adjacent keys, and 8 of 64, from a random start in the block of keys of the
  worker (about 250 keys with five instances).
- **Fixed ranges:** 16 shapes with one worker that write a fixed range of 16
  keys each, at the keys `1000·i + 337`, and 8 with a fixed range of 64 keys
  each, at `2500·i + 611`.

The loads update keys of the seed, so leaves do not grow after the seed, and
a split of the seed that divides a range stays.

### What a divided range costs

A soft cap of 256 entries (`S256`) against `S48`, two runs of each:

| Load | Cell | Ranges | `rw-single` | `ro-single` | Writes/tx |
| --- | --- | --- | ---: | ---: | ---: |
| Random ranges | one | 1.15 (16 keys), 1.23 (64 keys) | 0.91 | 0.86 | 0.68 |
| Random ranges | five | 0.87 (16 keys), 1.17 (64 keys) | 0.66 | 1.04 | 0.64 |
| Fixed ranges | one | 1.45 (16 keys), 1.15 (64 keys) | 0.89 | 0.81 | 0.69 |
| Fixed ranges | five | 1.47 (16 keys), 1.23 (64 keys) | 0.64 | 0.89 | 0.52 |

Larger leaves divide fewer ranges, and cost the transactions on single keys.

### Variants

Behind an environment variable, on the size causes:

- **Spans:** the first and the last written key of each committed transaction
  whose written keys are in one leaf or in two adjacent leaves, for the last
  32 such transactions of each leaf. A key `k` divides a span when
  `first < k <= last`.
- **Split:** a soft cap split uses the median unless it divides a recent
  span. Then it uses the nearest key in the middle half of the leaf that
  divides no recent span, or waits. Above 2 times the soft cap, or above the
  byte soft cap, it splits at the key of the middle half that divides the
  fewest recent spans. Root, capacity, and inline pressure splits do not
  change.
- **Merge (`R72`, `R96`):** a commit over the boundary of two adjacent leaves
  queues a merge of the two, at most once in 30 s for each pair. The merge
  can make a leaf of up to 72 or 96 live entries, and of up to half the byte
  soft cap. The other merge rules of ADR-073 stay. The merged leaf keeps the
  spans of both.
- **Recurrence (`C96`):** as `R96`, and the same span crossed the boundary at
  least 3 times in 60 s.
- **Share (`X96`):** as `C96`, and the commits over the boundary are at least
  half of the commits with more than one key of the two leaves, in 60 s.
- **Free key (`Y96`):** as `X96`, and a merged leaf above the soft cap has a
  key in its middle half that divides no recent span.

### Results

Ratios to `S48`, one database instance and five:

| Variant | Runs | Fixed ranges of 16 keys | Random ranges: splits and merges in the warm-up | `crossing`: throughput, splits and merges in the warm-up |
| --- | ---: | --- | --- | --- |
| `R72` | 2 | 1.13, 1.15 | | |
| `R96` | 2 | 1.18, 1.26 | 644, 1,548 (1 run) | 0.83, 2,239 (1 run) |
| `C96` | 2 | 1.26, 1.24 | 339, 486 (1 run) | 0.98, 1,999 (1 run) |
| `X96` | 2 | 1.11, 1.24 | 56, 218 | 1.00, 0 (2 runs of 3) |
| `Y96` | 2 | 1.20, 1.24 | 3, 2 | 0.99, 0 |

- With 72 entries, most pairs did not fit: the leaves of the seed had about
  38 entries each.
- Random adjacent pairs and random ranges in small blocks of keys repeat, so
  the recurrence alone did not stop their merges. The share stopped them in
  `crossing`. A merge of ranges wider than a leaf with no key free of them
  was split again at 96 entries. The free key stopped these merges.
- Ranges of 64 keys are wider than the soft cap, and stayed at 0.97 to 1.00
  with `Y96`.
- `Y96` against `S48`: `rw-single` and `ro-single` 0.96 to 1.03 on the fixed
  ranges, with 0.92 and 0.85 of the writes; random ranges 0.98 to 1.02;
  `load-shift` 0.98, 0.99, 1.02, with no splits and merges; `mixed` 1.01;
  `workers` 0.99 to 1.00. All warm-ups were quiet. On the fixed ranges, the
  measurement had 3 to 6 changes, because a merge waits while the writer of
  the range holds its locks.
- One run of `X96` in `load-shift` ended with an internal error at shutdown
  ("coordinator shut down while locking leaf"). Two runs again, and 16 runs
  of `Y96`, ended without it.

### Write spans from the leaves

Each committed entry of a leaf names its writer. A second temporary version
read the write spans from the leaves instead of keeping them in each database
instance: the entries of one writer that started less than 60 s before, of two
or more entries. It had no recurrence. A commit over the boundary of two
adjacent leaves asked for their merge, and the share and the free key decided
it, from the write spans of both leaves. It had no limit of merges for each
pair. Two runs of each, and one of `workers`, alternated with `S48` and with
`Y96` as it was implemented, with the limit of one merge of a pair in 30 s:

| Cell | Leaves | Recorded |
| --- | --- | --- |
| Fixed ranges of 16 keys, one and five instances | 1.26, 1.22 | 1.27, 1.32 |
| Fixed ranges of 64 keys | 1.23, 1.18 | 1.02, 1.00 |
| Writes/tx on the fixed ranges | 0.75, 0.75 | 0.83, 0.75 |
| Random ranges of 16 keys | 0.95, 0.95 | 0.99, 1.01 |
| `load-shift` | 0.98, 1.01, 1.11 | 1.04, 1.00, 1.00 |
| `mixed` | 1.03 | 1.02 |
| `workers` at 20/80/140/200 | 1.01, 0.99, 1.00, 1.03 | 1.00, 1.00, 1.00, 0.96 |

- The seed writes 64 keys in each transaction, and its writers were recent, so
  its soft cap splits waited. The seed made about half of the splits of `S48`,
  and about 310 splits came in the first warm-up (1,564 in `workers`), when
  the writers were 60 s old. In `load-shift`, 67 of them came in the
  measurement of the first cell. The larger leaves of the seed can explain the
  gain on the ranges of 64 keys.
- All warm-ups were quiet.

### Conclusions

- A boundary that divides a range of keys that transactions write together
  costs them, and the band does not repair it.
- A merge for these keys pays only when the same span crosses the boundary
  often, when it is most of the multi-key commits of the two leaves, and when
  the merged leaf can split again outside the spans. Without one of these,
  random multi-key commits merge and split leaves again and again.
- Ranges wider than the soft cap need larger leaves, which this design does
  not give.
- The writers of the leaf entries show the same write spans to all database
  instances, with about the same results, and with no state. After a bulk
  write, the splits of its leaves wait until its writer is old.

## 2026-10-27: a size band with lost CAS splits below it

Status: a size band of 48 to 12 entries, with lost CAS as the only demand
split cause, separated the four hot keys of the false sharing load in all
runs, when the split key came from the contention and not from the median.
The hot writers then had the throughput of a tree with one key in each leaf,
and the leaves next to them stayed in the band. But in the `crossing` cell of
`load-shift`, where five database instances write random keys of one
collection, the same rule made about 1,600 splits below the band and lost 17%
of the throughput of the band alone. No measured rate of lost CAS separated
the two loads well. The temporary code is not in the repository.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2 --prefix-depth=3`
at `01e70a268`, plus temporary changes. The false sharing load is the one of the
entry of 2026-10-26: four database instances write the adjacent keys 0 to 3, and
one database instance runs transactions on the keys 4 to 63 and on random keys.
Ratios are to the size policy with the band of 48 to 12 entries (`S48`) of the
same set of runs.

### Variants

All variants used the avoidable time policy with `leaf-max-entries = 48` and
`leaf-min-entries = 12`, and these changes:

- **Band:** a leaf with fewer than 12 live entries is a merge candidate, as
  with the size policy.
- **Split causes:** lost CAS, slow leaf CAS, and inline pressure. No queue
  wait, and no merge causes of the rule.
- **Merge veto:** no merge of a leaf whose split-side average is above half of
  the split threshold, or whose paid rate (ADR-076) is at or above it.
- **A split below the band** (`H48`): the split threshold is multiplied by
  12 divided by half of the live entries.
- **A fixed factor** (`H48c`): the factor is 2 for each split below the band.
- **A hot key gate** (`H48k`): as `H48c`, and the lost CAS time of the most
  delayed key of the leaf must pass the split threshold alone.
- **A contention split key** (`H48s`): as `H48c`, but a lost CAS is a split
  cause only when the keys of the round and the keys that the landed CAS
  changed do not interleave. The split key is the key between the two sets
  that is nearest to the median. A split is below the band when its smaller
  side has fewer than 12 entries.
- **A side gate** (`H48sg`): as `H48s`, and the keys of the smaller side must
  have at least half of the lost CAS time of the leaf.

### False sharing

One key in each leaf (`F1`) gave 7.85 tx/s for each hot writer.

| Variant | Hot writer in each run | Read-modify-write on keys 4 to 63 | Read of keys 4 to 63 | All shapes | Writes/tx |
| --- | --- | ---: | ---: | ---: | ---: |
| `S48` | 1.85 to 2.13 tx/s | 13 to 30 tx/s | 186 to 210 tx/s | 578 tx/s | 0.31 |
| `H48` | 6.91, 2.22 tx/s | 91, 19 tx/s | 166, 228 tx/s | | 0.32 to 0.53 |
| `H48c` | 2.38, 2.23, 7.90 tx/s | 3, 7, 80 tx/s | 113, 244, 174 tx/s | | 0.32 to 0.55 |
| `H48k` | 3.60, 2.11, 6.42 tx/s | 29, 7, 84 tx/s | 204, 222, 174 tx/s | | 0.29 to 0.51 |
| `H48s` | 7.87 to 7.90 tx/s | 70 to 76 tx/s | 158 to 161 tx/s | 625 tx/s | 0.57 |
| `H48sg` | 7.73 to 7.91 tx/s | 70 to 78 tx/s | 156 to 164 tx/s | 630 tx/s | 0.56 |
| `F1` | 7.85 tx/s | 128 tx/s | 131 tx/s | 690 tx/s | 0.88 |

- With a split at the median, the leaf of the hot keys split 48, 24, 12, 6,
  3, and the measurements of the rule started again after each split. Some
  runs stopped at a leaf of 4 to 16 entries with all hot keys, and some did
  not split.
- With the contention split key, the first split was at the index 2 to 4 of
  the leaf of 48 entries, and the next split separated single keys. The hot
  keys were in leaves of one key, next to leaves of 29 to 46 entries. There
  were 4 to 8 splits, all before the measurement.
- When the read-modify-write transactions on the keys 4 to 63 had more
  throughput, the reads of the same keys had less. `F1` shows the same.

### `load-shift`

Throughput and writes for each transaction of the three cells (low conflict,
`crossing`, low conflict), as ratios to `S48`:

| Variant | Runs | Throughput | Writes/tx | Quiet |
| --- | ---: | --- | --- | --- |
| `H48` | 2 | 0.97, 0.95, 1.01 | 1.19, 1.12, 1.00 | yes |
| `H48c` | 2 | 0.96, 0.85, 1.00 | 1.23, 1.06, 0.88 | yes |
| `H48k` | 2 | 0.97, 0.85, 0.96 | 1.19, 1.09, 1.03 | not in one cell |
| `H48s` | 2 | 0.96, 0.82, 0.97 | 1.18, 1.14, 1.01 | yes |
| `H48sg` | 2 | 1.00, 0.83, 1.03 | 1.13, 1.09, 0.84 | yes |

- With a fixed factor, the variants made 1,860 to 2,850 splits below the band
  in each run, most of them in the warm-up of `crossing`. `H48` made about
  140 in the first cell, and `S48` made none.
- The hot key gate passed about 5,000 and 18,000 times, and blocked about
  2,500 and 3,600 times. The side gate blocked 58% of its checks.

### The lost CAS rate of a split below the band

A probe printed the decayed lost CAS rate of each split request below the
band: of the keys of the smaller side, and of the whole leaf. One run of
`H48s` for each load:

| Rate | False sharing (26 requests): p10, p50, p90 | `load-shift` (11,553 requests): p10, p50, p90, max |
| --- | --- | --- |
| Lost CASes per second, smaller side | 0, 0, 0.34 | 0, 0.13, 0.27, 1.6 |
| Lost time per second, smaller side | 0, 0, 0.16 s | 0, 0.017, 0.043, 0.87 s |
| Lost time per second, whole leaf | 0.068, 0.134 s, (max 0.28) | 0.024, 0.031, 0.055, 1.63 s |

- On the smaller side, the false sharing values are in the range of
  `load-shift`. A split between two hot keys often had the keys that lost
  the CAS on its larger side.
- The lost time of the whole leaf was higher in the false sharing load, but
  the gap was small (p10 0.068 s against p90 0.055 s), and the tail of
  `load-shift` went far above it.

### `workers`

The reduced grid at 20, 80, 140, and 200 workers, one run of each variant:
`H48`, `H48c`, and `H48k` were within 0.03 of `S48` in all cells. `H48s` and
`H48sg` were 0.92 to 0.93 at 200 workers. `H48sg` made no split below the
band there, so this can be noise or the cost of the probe.

### A higher factor

`H48s` with a factor of 4 (`F4`) and 8 (`F8`) for each split below the band,
against a new set of `S48` runs. Three runs of the false sharing load, two of
`load-shift`, and one of the reduced `workers` grid:

| Variant | Hot writer | All shapes | `load-shift` throughput | `load-shift` writes/tx | `crossing` quiet | `workers` |
| --- | --- | ---: | --- | --- | --- | --- |
| `S48` | 1.78 to 2.85 tx/s | 567 tx/s | 1, 1, 1 | 1, 1, 1 | yes | 1 |
| `F4` | 7.70 to 8.04 tx/s | 630 tx/s | 1.02, 0.95, 0.96 | 1.23, 1.15, 1.21 | no | 1.00 to 1.06 |
| `F8` | 7.67 to 7.97 tx/s | 631 tx/s | 0.98, 0.99, 0.93 | 1.24, 1.18, 1.31 | no | 1.00 to 1.05 |

- In each run of `load-shift`, `F4` made about 3,400 splits below the band,
  and `F8` about 2,500.
- In the warm-up of `crossing`, `F8` made 917 splits and 330 merges, and
  `F4` 1,332 splits and 724 merges. A split removed the lost CAS of its
  leaves, the merge veto ended, the leaves merged, and the lost CAS came
  back.

### Conclusions

- A split for false sharing must use a split key between the keys that
  conflict. A split at the median needs many steps, and also divides the keys
  next to the hot keys.
- With that split key, lost CAS separates hot keys in a few splits, and the
  other leaves stay in the band.
- Lost CAS that is spread over the keys of a collection, as in `crossing`,
  also pays for splits below the band, and these splits cost throughput and
  writes. The share of the smaller side, the lost CAS of its keys, and of its
  most delayed key did not tell it from false sharing.
- A factor of 4 or 8 kept most of the throughput of `crossing`, but the leaves
  there split and merged again and again, with 1.15 to 1.31 times the writes
  of `S48`.
- In `crossing`, many transactions write two adjacent keys. A split below the
  band divides some of them, and no variant counted that cost.

## 2026-10-26: a size band, and the lost CAS of false sharing

Status: the size policy (ADR-031, ADR-073) with a band of 48 to 12 entries
had the same or more throughput than the avoidable time rule in all cells of
`workers`, `mixed`, and `load-shift`. It was quiet in all of them, and at 200
workers in `workers` it used 0.42 of the writes. Smaller bands had more
throughput in `workers` and `mixed`, and less in `load-shift`. Under sustained
load, the rule splits leaves for queue wait in one database instance, and
these splits remove real queue wait, but each split removes little of it. An
estimate of the rounds that a split adds did not tell the useful splits from
the others. A load where four database instances write four adjacent keys
showed false sharing: with the keys in four leaves, the writers had 3.6 times
the throughput of a band of 32 entries. The rule separated the keys in one
run of two. The temporary code is not in the repository.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2 --prefix-depth=3`
at `01e70a268`, with the warm-up minimum of 30 s of model time in `workers` and
`mixed`. The reduced `workers` grid had 20, 80, 140, and 200 workers. The
throughput is the geometric mean of the shapes. Ratios are to the avoidable time
rule (A) of the same set of runs, and the variants of a set ran alternated.

### What pays for the splits of the rule

A probe split the net split-side time of each split request of the rule into
its parts:

| Cell | Requests | Keys of the leaf at the split (median) | Queue wait | Lost CAS | Delayed keys (median) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `workers`, 20 workers | 2,946 | 131 | 99% | 0% | 4 |
| `workers`, 80 workers | 2,929 | 9 | 99% | 0% | 3 |
| `workers`, 140 workers | 13,451 | 4 | 99% | 0% | 3 |
| `workers`, 200 workers | 41,906 | 4 | 99% | 0% | 2 |
| `mixed`, low conflict, 100% affinity | 741 | 105 | 99% | 0% | 4 |
| `split-merge-fight` | 94 | 2 | 0% | 100% | 1 |

- The queue wait was about 42% from lock acquisitions, 41% from write-backs,
  and 17% from direct commits, in all cells. So the kind of round does not
  tell the useful splits from the others.
- At 140 and 200 workers, the rule asked for 1.8 and 4.3 times the splits that
  landed.

### Queue wait and a split

A coordinator round takes all members that are queued when its leaf load
returns, also after a lost CAS. Members with different keys, and with the same
keys, share one round. So the queue wait of a member depends on the time when
it arrives, and not on the keys of the other members. The rule counts a queue
wait as a split cause when the round before it had all its keys in the other
half of the leaf.

A probe logged the rounds and the members of one leaf in four. An offline
replay put the members of each half of the leaf in a queue of its own, with the
measured times of the rounds of the leaf. A replay with one queue gave the
measured queue wait within 3 to 8%.

| Cell | Queue wait that the rule counts, of all queue wait | Queue wait that a split removes, of the counted queue wait |
| --- | ---: | ---: |
| `workers`, 20 workers | 24% | 0.95 |
| `workers`, 80 workers | 1% | 0.02 to 1.06 |
| `workers`, 140 workers | 4% | 0.55 to 0.95 |
| `workers`, 200 workers | 14% | 0.75 to 0.78 |
| `mixed` | 41% | 0.96 to 0.98 |

The ranges are from two orders of the round times in the replay. At 140 and
200 workers, 29 to 38% of the rounds were on leaves of one entry, which a
split cannot divide.

### An estimate of the rounds that a split adds

The temporary code replayed the two halves of each leaf in the leaf
coordinator of each database instance, with a third queue for the leaf as it
is. Its rounds were 0.99 to 1.00 of the real rounds, and its queue wait 0.91
to 0.94 of the real queue wait. The queue wait that a split removes replaced
the queue wait split cause of the rule, and each extra round of the halves
cost a price.

| Cell | Extra rounds of a split | Queue wait removed for each extra round |
| --- | ---: | ---: |
| `workers`, 20 workers | +3% | 37 ms |
| `workers`, 80 workers | +1% | 28 ms |
| `workers`, 140 workers | +3% | 24 ms |
| `workers`, 200 workers | +6% | 25 ms |
| `mixed` | +11% | 16 ms |

These are the numbers with no price. So one split adds few rounds at all
loads, and the useful and the other splits remove about the same queue wait
for each round. Two runs of `workers` and of `mixed` for each price:

| Price for each extra round | `mixed` | `workers` at 20/80/140/200 | Writes/tx at 200 | Quiet at 80 to 200 |
| --- | ---: | --- | ---: | --- |
| None (A: 1.48 writes/tx) | 1 | 1 | 1.48 | no |
| 0 ms | 0.93 | 0.98/0.96/0.98/0.96 | 1.41 | no |
| 10 ms | 0.86 | 0.97/0.93/0.89/0.93 | 1.17 | at 80 only |
| 30 ms | 0.81 | 0.85/0.68/0.69/0.81 | 0.51 | yes |
| 60 ms | 0.80 | 0.85/0.62/0.66/0.74 | 0.43 | yes |

With a price of 30 ms or more, the first cell of `workers` did not split, and
all later cells had less throughput.

### A size band

The size policy splits a leaf above `leaf-max-entries` (or 256 KiB) and
merges it below `leaf-min-entries`. The seed and the cells used the same band.
With all bands, the cells made no splits and no merges, and all warm-ups were
quiet. Throughput and writes for each transaction, as ratios to A:

| Cell | 256/64 | 128/32 | 64/16 | 48/12 | 32/8 | 16/4 | 8/2 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `workers`, 20 workers | 0.84, 0.90 | 0.95, 0.94 | 1.09, 0.90 | 1.12, 0.91 | 1.16, 0.90 | 1.18, 0.89 | 1.19, 0.86 |
| `workers`, 80 workers | 0.64, 0.72 | 0.87, 0.83 | 1.04, 0.88 | 1.04, 0.91 | 1.06, 0.99 | 1.09, 1.09 | 1.12, 1.16 |
| `workers`, 140 workers | 0.60, 0.44 | 0.93, 0.45 | 1.13, 0.59 | 1.05, 0.63 | 1.10, 0.71 | 1.13, 0.86 | 1.17, 1.04 |
| `workers`, 200 workers | 0.59, 0.29 | 0.84, 0.31 | 1.16, 0.36 | 1.16, 0.42 | 1.18, 0.48 | 1.31, 0.64 | 1.32, 0.82 |
| `mixed` | 0.81, 0.90 | 0.92, 0.99 | 1.05, 0.99 | 1.06, 0.99 | 1.12, 0.97 | 1.21, 0.89 | 1.24, 0.88 |
| `load-shift`, first cell | 0.86, 0.68 | 1.17, 1.23 | 1.36, 1.82 | 1.37, 2.05 | 1.26, 2.42 | 1.06, 3.06 | 0.84, 3.62 |
| `load-shift`, `crossing` | 0.56, 0.68 | 0.66, 0.50 | 0.98, 0.78 | 1.04, 0.87 | 1.03, 0.92 | 0.99, 0.98 | 0.91, 1.09 |
| `load-shift`, last cell | 0.67, 0.36 | 0.88, 0.54 | 1.04, 0.97 | 1.04, 1.08 | 0.94, 1.27 | 0.76, 1.66 | 0.59, 2.05 |

- The bands of 256 to 64 entries and the band of 32 entries in `workers` and
  `mixed` are from one set of runs, and the others from a second set. The
  ratios of 32 entries were 0.08 apart between the two sets at 200 workers,
  and within 0.07 in the other cells. `load-shift`
  had one run for 256/64 and 128/32, and two runs for the others.
- At 200 workers in `workers`, A had about 12 entries in each leaf, and 1.6
  members in each round. The band of 48 entries had 3.9 members in each
  round, and the band of 8 entries had 1.7.
- In `load-shift`, five database instances share one collection. Small leaves
  there had more writes, and less throughput in the first and the last cells.

### False sharing

The `perfbench` experiment `hack/perf/experiments/false-sharing.toml`
has one collection of 4,096 keys. The runs of this entry used a version of it with
other variants of the topology. Four database instances, each with 4 workers,
wrote one key each: the keys 0 to 3. One more database instance, with 32
workers, ran read-modify-write and read transactions on the keys 4 to 63 one
after another, and on random keys of the collection. A tree with one key in
each leaf (`fixed-1`) separated the four keys. Two runs of each variant:

| Variant | Each hot writer | Hot p50 | Lost CAS for each hot commit | Read-modify-write on keys 4 to 63 | Read of keys 4 to 63 | Writes/tx |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 3.3 to 4.4 tx/s | 0.8 s | 0.2 to 1.9 | 49 tx/s | 190 tx/s | 0.28 to 0.69 |
| Band 32/8 | 2.1 to 2.3 tx/s | 1.2 to 1.6 s | about 2 | 22 tx/s | 195 tx/s | 0.33 |
| Band 16/4 | 2.2 to 2.4 tx/s | 1.3 to 1.5 s | about 2 | 31 tx/s | 206 tx/s | 0.36 |
| `fixed-1` | 7.8 to 8.1 tx/s | 0.5 s | 0.015 | 128 tx/s | 130 tx/s | 0.94 |

- In one run of A, each hot database instance split its key out, and the hot
  writers had 5 to 6.5 tx/s. In the other run, they did not split.
- One key in each leaf lowered the throughput of reads that cross leaves, and
  raised the writes for each transaction.

### What limits the throughput

- The CPU use was 10 to 35% of 22 cores. A used 3 to 6 times the CPU of the
  bands at 200 workers.
- Without the throttle of the S3 model, throughput changed by less than 4%.
- A shape alone had the same latency with all bands: the latency of its
  backend calls. Under load, the added latency at 200 workers was 0.3 to 0.6
  times that latency for the band of 32 entries, and 2 to 3 times for the
  band of 256 entries. That band had the fewest backend calls for each
  transaction. So the added time is in the process, for example the wait for a
  coordinator round of the same leaf, or the encoding of large leaves. No
  counter measures it.
- A cell of 200 workers that continued from the cell of 140 workers had
  different throughput from a cell that started from the seed: 0.73 times for
  the band of 256 entries, and 1.15 times for A.

### Conclusions

- A band of moderate leaves gives the throughput of the splits of the rule
  without the later splits. Under sustained load, most splits of the rule
  remove a small queue wait in one database instance, and a band keeps more
  members in each round.
- The best band depends on the load. 48/12 was the only band that matched or
  beat A in all cells.
- The size policy does not separate keys that several database instances
  write. The lost CAS of false sharing is a cause for leaves smaller than the
  band, and the rule found it in one run of two.
- The queue wait of one database instance is not a good split cause under
  sustained load. A split removes most of the queue wait that the rule counts,
  but this queue wait is a small part of all queue wait, and the splits that
  it pays for cost more than they give.

## 2026-10-24: a write price and symmetric merge terms under sustained load

Status: under a high load, a write price of 75 ms for each divided round stops
most splits, and the warm-ups become quiet. In the reduced `workers` grid, it
cut the writes for each transaction at 200 workers to about a third, with 0.92
to 1.00 of the throughput. But in the `mixed` low-conflict cell at 100%
affinity, it stopped all of the useful splits (19% less throughput). A
correction of the queue wait for transactions over several leaves kept most of
these useful splits. Merge terms that are symmetric to the split terms did not
change the `workers` grid, and made the `crossing` cell of `load-shift` change
more. The temporary code is not in the repository.

All runs used `--backend=memory --delays=s3 --delay-scale=0.2 --prefix-depth=3`
at `0ff05aae1`, plus temporary changes. Virtual time (`--time=virtual`) does not
show the problem: the identical workers share rounds, and the first `load-shift`
warm-up was quiet after 12 splits.

The reduced `workers` grid and the `mixed` cell ran with a warm-up of at least
30 s of model time, as perfbench now sets for these experiments. With the
earlier minimum of 5 s, a warm-up could end as quiet before the moving
averages of the rule (half-life 10 s) paid for a split. In the reduced grid,
the first cell then did not split, and all later cells had about a third less
throughput. The other runs had the minimum of 5 s: the full `workers` grid,
`load-shift`, the full `mixed` runs, weight 1, and the variants of an earlier
session. Their first cells split, and the warm-ups of weight 1 in `mixed` ran
to the timeout of 60 s.

### Variants

The temporary changes measured these terms, and environment variables
selected the variant:

- **Split side:** the landed leaf CASes of divided rounds of each leaf, times
  a write price. Also the direct commits that landed with keys on both sides
  of the median (times the typical locked commit penalty), and the reads and
  checks of a leaf by scans over its median (times the typical scan crossing
  time).
- **Merge side:** each database instance kept the last round of each leaf, with
  its sibling links, for up to 1,024 leaves. When a round ended, it was
  compared with the last round of each adjacent leaf. Two rounds where one
  started before the other read its members were one round in a merged leaf,
  and saved one write at the write price. A round that started while the
  other ran after its read waited in a merged leaf, and added that wait for
  each of its members.
- **Symmetric conflicts:** one factor `w` = 5. A split adds `(w − 1)` times the
  divided conflict time, as before. A merge removes `(1 − 1/w)` times the
  crossing conflict time, instead of all of it.
- **Merge threshold:** without the split-side time of both leaves (symmetric),
  or as in ADR-074 (`OLD_MERGE`).
- **Queue wait over several leaves (weight 1):** a transaction acquires its
  locks in several leaves in parallel, but waits only for the slowest one.
  Weight 1 divided the queue wait of each lock acquisition by the leaves of its
  phase.

### The `workers` experiment

The reduced grid had 20, 80, 140, and 200 workers for each shape, with the
other settings of `workers`. Each cell starts after the warm-up of the cell
before it. The throughput is the geometric mean of the four shapes. Two runs
of each variant, in the order A, B, then again:

| Variant | Run | Splits at 20 | Splits | Quiet at 20/80/140/200 | Throughput 20/80/140/200 | Writes/tx at 140, 200 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| A: `main` | 1 | 997 | 8,035 | no/no/no/no | 276/1016/1565/1803 | 1.35, 1.49 |
| A: `main` | 2 | 916 | 7,850 | yes/no/no/no | 274/1005/1592/1689 | 1.38, 1.52 |
| B: price 75 ms | 1 | 801 | 1,058 | no/yes/yes/yes | 269/958/1444/1773 | 0.65, 0.54 |
| B: price 75 ms | 2 | 781 | 1,278 | no/yes/yes/yes | 269/971/1449/1732 | 0.73, 0.53 |

- All runs split at 20 workers. The price changed these splits little.
- In the later cells, B made 1,058 to 1,278 splits against about 7,900, and
  its warm-ups were quiet. Its throughput was 0.95 of `main` at 80 workers,
  0.92 at 140, and 1.00 at 200. Its writes for each transaction at 200 workers
  were 0.36 of `main`.
- At 200 workers, the rounds of B had about 4 members, and those of `main`
  about 1.5.
- No variant merged. In earlier runs with the minimum of 5 s, the queue wait
  that a merge adds was 76 to 213 s in the measurement of each cell, and the
  saved writes were 1,000 to 3,300.

Other variants ran in an earlier session, and the tree split at 20 workers
in all of their runs. Without a price, the symmetric merge terms had the
splits and the throughput of `main` (7,800 splits, one run). With a price of
100 ms, 2 runs had 686 to 706 splits and 0.90 to 0.95 of the throughput of
`main` at 80 to 140 workers. With a price of 75 ms and the merge threshold of
ADR-074, one run had about the result of B.

The full grid of `workers` (21 cells), one run of each. Both split at 20
workers:

| Variant | Splits | Not quiet | Change rate at the end | Writes/tx at 140, 200 | Throughput at 200 |
| --- | ---: | --- | ---: | --- | ---: |
| `main` | 41,800 | 20 workers, and 70 and more | 1.9 to 8.5/s | 1.64, 1.84 | 1,825 tx/s |
| Price 75 ms | 14,591 | 20 workers, and 70 and more | 1.4 to 3.5/s | 0.96, 0.90 | 1,898 tx/s |

- The cells at 20 to 60 workers split as much with the price as without it.
  Their rounds had 1.03 to 1.25 members, so few rounds were divided, and a
  split added almost no write.
- After these cells, the tree had small leaves, and each cell of 70 workers or
  more still made 700 to 1,100 splits in 180 s of model time.

### The `load-shift` experiment

Five database instances share one collection. In the measurements, lost CAS
on other keys was most of the split-side time: about 3,800 s against about
2,500 divided rounds in the first cell. So a price of 75 to 100 ms changed
few splits there. The first and the third cells were quiet in all variants.
The `crossing` cell:

| Variant | Runs | Quiet | Splits | Merges | Throughput |
| --- | ---: | --- | ---: | ---: | ---: |
| `main` | 3 | 3 | 1,165 to 1,550 | 98 to 237 | 1,356 to 1,400 tx/s |
| Symmetric, no price | 3 | 3 | 1,236 to 1,274 | 91 to 148 | 1,348 to 1,372 tx/s |
| Price 75 ms | 3 | 0 | 1,439 to 1,543 | 477 to 540 | 1,477 to 1,538 tx/s |
| Price 75 ms, `OLD_MERGE` | 2 | 1 | 1,237 to 1,655 | 280 to 423 | 1,518 to 1,567 tx/s |

- With a split-side price, the cell made about 350 more splits and 350 more
  merges, and ended with about the same number of leaves. Its throughput was
  about 10% more, but it did not become quiet.
- A merge-side price with no split-side price was quiet (928 splits, 126
  merges, one run). So the split-side price causes the extra changes.
- Paid rates of the time that a change removes, instead of its net time, did
  not change this (2 runs, 548 and 583 merges).
- A probe counted the requests of the rule. In one run at 75 ms, 11 to 16% of
  the merge requests of each instance were of a leaf that this instance had
  split in the 30 windows before. A run of the probe without a price was also
  not quiet in `crossing` (2,005 splits and 367 merges), so the cell varies
  more than the table shows. The rule asked for about 13,000 splits in each
  instance, and ADR-083 dropped most of them.

### The `mixed` experiment

Four database instances, 8 workers for each shape. In one full run each of
`main`, a price of 75 ms, and a price of 75 ms with `OLD_MERGE`, the
high-conflict cells made no splits, and the low-conflict cells at 0 to 75%
affinity made about the same splits and throughput. The
low-conflict cell at 100% affinity, two runs of each variant:

| Variant | Warm-up splits | Throughput | `ro-single` | Writes/tx |
| --- | ---: | ---: | ---: | ---: |
| A: `main` | 306 to 317 | 109 tx/s | 236 tx/s | 2.13 to 2.14 |
| B: price 75 ms | 0 | 88 to 89 tx/s | 176 to 179 tx/s | 1.99 to 2.02 |
| Weight 1 | 205 to 206 | 105 tx/s | 225 to 228 tx/s | 2.14 to 2.15 |

The warm-ups of B were quiet after the minimum, with no split. The splits that
B stopped gave 23% more throughput, and cost about 6% more writes.

### Conclusions

- A write price is a cost, not a predictor. Without a price, the rule splits
  until the queue wait goes away, also when the splits give no throughput. A
  price that stops these splits at high load also stops useful splits at low
  load.
- The useful splits came first, under the low load. Weight 1 kept most of the
  useful splits in `mixed`. It did not run in `workers` with the warm-up of
  30 s.
- A warm-up must be longer than the time that the rule needs to pay for a
  split. Otherwise the start of the next cell depends on chance.
- The symmetric merge terms did not help the goal. The merge side never paid
  in `workers`, and it caused more changes in `crossing`.
- The split-side direct commit and scan terms were zero in `workers` and
  `mixed`. In `crossing`, about 1,000 to 1,350 direct commits in each
  measurement were divided.

## 2026-10-20: a split saves queue wait, and costs divided rounds

Status: the queue wait that the avoidable time rule (ADR-074) counts is the
wait that a split removes. But the rule does not count the cost of a split: a
round that has members in both halves becomes two leaf CASes. Without the
throttle, the saved wait for each added write is 0.6 to 1.1 leaf CAS times.
With the throttle, it rises to 3.5 to 5.7 leaf CAS times, while the splits
lower the throughput. So a price of one leaf CAS time for each write does not
see the throttle.

These runs had one write limit for all collections. With one limit for each
collection, the same cell does not reach the limit, and behaves like the runs
without the throttle. With 5 database instances on one collection, the limit
comes back. The signals of the engine told the limit apart from a topology
that does not pay only with small margins, and none located the partition at
its limit. So ADR-082 rejects detection of the write limit. Splits from old rule requests continue after the
load stops (see the last section).

The first runs used the cell of the 2026-10-13 entry at `14aa6e295`, with the
throttle on and off. Each variant ran twice. Temporary counters measured
the leaf coordinator, the splits, and the writes of the memory backend, and
were removed after the runs.

### Counters

Every 10 s of wall time, over the 5 database instances:

- the coordinator rounds whose leaf CAS landed, their members, and the time of
  that CAS;
- the landed rounds with members on both sides of the median of the leaf
  (divided rounds). After a split, each of these rounds needs two CASes. A
  round with only members whose own keys are on both sides did not count;
- all queue wait, and the queue wait that the rule counts;
- in the runs without the throttle only, for each counted queue wait, the
  part that a split would remove: the time from the end of the last round with
  keys in the half of the member to the start of the round of the member, at
  most the wait (shadow wait). The end of a round came from one map for all
  database instances;
- the splits and their time, and the backend writes with their throttle wait.

### Results

All 4 warm-ups did 7,318 to 7,702 splits and 0 merges in 300 s, and did not
become quiet. Times are model time. The rates are for 10 s of wall time. One
run of each variant:

| Throttle | Time | Rounds | Members/round | Leaf CAS | Throttle wait/write | Counted wait | Divided rounds | Splits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| on | 100 s | 172,651 | 2.42 | 194 ms | 96 ms | 2,102 s | 10,616 | 432 |
| on | 190 s | 173,801 | 1.48 | 412 ms | 291 ms | 2,404 s | 2,909 | 189 |
| on | 370 s | 174,589 | 1.26 | 671 ms | 517 ms | 472 s | 199 | 48 |
| off | 100 s | 305,544 | 2.18 | 72 ms | 0 | 680 s | 14,429 | 830 |
| off | 190 s | 628,084 | 1.41 | 71 ms | 0 | 148 s | 1,991 | 151 |
| off | 370 s | 730,707 | 1.28 | 72 ms | 0 | 103 s | 1,374 | 49 |

The second runs had the same rounds, members, leaf CAS time, and splits
within about 10%. The counted wait and the divided rounds varied more, for
example by 38% and 58% at 190 s with the throttle.

- Without the throttle, the shadow wait was equal to the counted wait in all
  windows. A member that the rule counts waits for a round of the other half,
  while its own half has no round. So a split removes the time that the rule
  counts. This is near to true by construction of the counter, and it does not
  include the time after a split, for example in the throttle.
- With the throttle, the landed rounds stayed at about 17,400 in each second
  of wall time for the whole warm-up. The backend write rate limits the rounds,
  and each split that lowers the members of a round lowers the throughput. The
  queue wait that the splits removed came back as throttle wait.
- Without the throttle, queue wait for each member fell from about 19 ms to
  about 3 ms, of a mean transaction time of 65 to 273 ms for each shape.
  Backend writes went from about 36,000 to about 78,000 in each second of wall
  time. The 2026-10-13 entry measured that the throughput did not change.
- Of all queue wait, the rule counts 4.6 to 18% with the throttle, and 2 to
  5.3% without it. The other part is wait between
  members in the same half, which no split removes.

The saved wait for each added write is the counted wait over the divided
rounds, in multiples of the leaf CAS time. The leaves are one root leaf plus
the splits of the seed and the warm-up, of run 1 and run 2:

| Throttle | 80 s | 100 s | 190 s | 370 s |
| --- | ---: | ---: | ---: | ---: |
| on | 0.77 to 0.85 | 1.02 to 1.04 | 1.74 to 2.01 | 3.53 to 5.69 |
| on, leaves | 1,215 to 1,370 | 2,270 to 2,320 | 4,880 to 4,980 | 6,980 to 7,050 |
| off | 0.67 to 0.69 | 0.65 to 0.73 | 0.92 to 1.04 | 1.03 |
| off, leaves | 1,120 to 1,410 | 2,810 to 2,990 | 5,600 to 5,980 | 7,290 to 7,520 |

- With the throttle, the ratio rises as the leaves get smaller. A price of one
  leaf CAS time for each write stops no split after about 100 s, and a split
  then pays more than the one before it.
- The counted wait grows with the time of a round, and so with the leaf CAS
  time. A price that is a multiple of the leaf CAS time grows in the same way.
  So the throttle does not change the decision of such a price, but the splits
  lowered the throughput by 36%.
- The ratios are of all leaves. Each leaf can have a different ratio.
- The divided rounds do not include rounds with a member whose own keys are on
  both sides of the median. Late in the throttled runs, these were 2 to 48% of
  the divided rounds, so the ratios are too high by up to this part.

### Results of the cell

| Throttle | Writes/tx | Members/round | `rwSingle` | `rwMany` | `roSingle` | `roMulti` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| on | 1.21 to 1.24 | 1.24 to 1.25 | 271 to 286 | 206 to 207 | 1,939 to 1,964 | 837 to 886 |
| off | 2.03 to 2.04 | 1.28 to 1.29 | 1,454 to 1,500 | 729 to 750 | 2,979 to 3,068 | 1,336 to 1,418 |

The unit is tx/s.

### Cause

The rule counts the time that a split removes, but not the time that it adds,
except for the divided conflict time. The merge side counts the time that a
merge removes, but not the queue wait that it adds, and not the writes that it
saves. Under this load, the warm-ups made no merges. The keys of one
transaction are in different leaves, and no shape scans, so the merge side
likely has no time. The probe did not measure the merge side.

### One write limit for each collection

The s3 delay profile limited the writes of each prefix of 2 path segments, so
all collections of a database shared one limit of 3,500 writes in each second
(`db/_c`). S3 documents no partition boundary, and it partitions a prefix
further under a sustained load. The profile now limits each prefix of 3 path
segments, so each collection has its own limit (`db/_c/<collection>`), and
transaction records have 64 limits (`db/_t/<symbol>`).

With this limit, one run of the same cell had no throttle wait. The mean leaf
CAS time of a window under load stayed at 71 to 82 ms, the backend writes went from about 31,000 to about
80,000 in each second of wall time, and the warm-up did 7,459 splits and 0
merges. The cell had 1,564 tx/s of `rwSingle` and 777 tx/s of `rwMany`. Each
collection had about 3,200 writes in each second of model time, just below its
limit.

### Five database instances on one collection

The new `mixed` option `--collections` sets how many collections the database
instances share. One run with `--collections 1`, and the same other options,
with the limit for each collection:

| Time | Rounds | Members | Members/round | Leaf CAS | Throttle wait/write | Splits |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 s | 65,066 | 120,432 | 1.85 | 67 ms | 0 | 58 |
| 110 s | 128,400 | 190,692 | 1.49 | 65 ms | 0 | 99 |
| 150 s | 151,645 | 194,187 | 1.28 | 76 ms | 11 ms | 180 |
| 230 s | 158,902 | 205,515 | 1.29 | 147 ms | 69 ms | 191 |
| 310 s | 162,536 | 201,298 | 1.24 | 206 ms | 128 ms | 138 |

The rates are for 10 s of wall time, and the leaf CAS time is the mean of a
window. The seed made 113 splits, and the warm-up 5,167 splits and 0 merges.
The collection has all 20,000 keys of the pool, but each of the 5 own
collections of the other runs also had all of them. So this cell has 5 times
the load on each key, not only on each limit.

- Before about 150 s, the splits raised the round members, a measure of the
  throughput, by 61 to 71%.
- After about 150 s, the rounds stayed at about 16,000 in each second of wall
  time, which is about 3,200 in each second of model time. The members stayed
  the same, while the rule made about 2,700 more splits by 320 s. The mean leaf
  CAS time rose from 76 ms to 206 ms, of which 128 ms was throttle wait.

Two signals of the limit, from the same windows:

| Time | Throttle wait / leaf CAS | 1 − 62 ms / leaf CAS |
| ---: | ---: | ---: |
| 110 s | 0 | 0.05 |
| 150 s | 0.14 | 0.19 |
| 190 s | 0.41 | 0.49 |
| 310 s | 0.62 | 0.70 |

62 ms is about the lowest mean leaf CAS time of a window in the runs: 58.6 ms
in a window with 104 rounds, and 63.8 ms in the windows with more than 20,000
rounds. Without a throttle, the mean leaf CAS time under load was 69 to 82 ms,
so the second signal was 0.10 to 0.24. This difference comes from the load,
not only from jitter. The probe measured means, not medians. The engine cannot
see the throttle wait, because the memory backend waits inside the backend, and
a provider adapter waits in its retries.

### Medians and the landed rounds

A second probe recorded each landed leaf CAS time with its collection and leaf,
and printed the quantiles of each collection for each window. It ran two more
times on the cell with 5 database instances on one collection (c1a and c1b),
and one time with own collections (own), on the commit before ADR-082. The
values are for 10 s windows late in the warm-up, from 200 s to 320 s:

| Run | Splits | Rounds in 10 s | Members/round | Leaf CAS p50 | Throttle wait/write |
| --- | ---: | ---: | --- | ---: | ---: |
| c1a | 6,619 | 153,000 to 168,000 | 1.21 to 1.18 | 59 to 64 ms | 0 to 5 ms |
| c1b | 4,615 | 152,000 to 163,000 | 1.36 to 1.22 | 104 to 132 ms | 37 to 63 ms |
| own | 6,763 | 472,000 to 575,000 | 1.48 to 1.37 | 75 to 82 ms | 0 |

The rounds of `own` are of 5 collections, and the others of one. One window of
c1a, at 260 s, had a p50 of 86 ms and 22 ms of throttle wait.

- The same cell had a p50 of 59 to 64 ms in one run, and of 104 to 132 ms in
  the other. In both runs, the collection was at about 3,200 writes in each
  second of model time, and the splits added writes. c1a had little throttle
  wait, and c1b had 37 to 63 ms.
- With own collections, the p50 was 75 to 82 ms with no throttle wait. With a
  baseline of 59 ms, its saturation was about 0.23, against 0.05 for c1a and
  0.53 for c1b. So a threshold on the leaf CAS time has a small margin, and the
  baseline changes with the load.
- From 200 s to 320 s, the landed rounds changed by −0.2% (c1a) and +5.6%
  (c1b) at the limit, and by +0.3% in both runs with one limit for all
  collections. Without a limit, they rose by 10 to 18% (own, both runs without
  the throttle, and the run of depth 3 with own collections). But in windows
  of 30 s, the runs without a limit also had rises of less than 1%. So the
  check on the landed rounds needs some minutes of history, and its margin is
  small.
- After about 70 s, the busiest leaf had at most 1.6% of the leaf CASes of its
  collection. No run had a hot leaf.
- The throttle wait told the runs apart best: 0 without a limit, 0 to 22 ms in
  c1a, and 37 to 63 ms in c1b. The engine cannot see it.

### Splits continue after the load stops

From about 330 s, the cell paused its workers for its full garbage
collections. The restructurer still made 500, 551, 540, 174, 110, and 141
splits in the next 10 s windows, with almost no transactions: about 2,000
splits. The probe counted about 4,000 splits in the warm-up, against the 5,167
of the result, so it may not count all splits. The rule asks for more splits
than the restructurer can make, and the candidate queue keeps the requests.
The cause was not confirmed.

## 2026-10-13: concurrent splits, and a tree that still does not settle

Status: the restructurer now splits up to 16 nodes of one sweep at the same
time (`df17a7576`), and reconciles the parents of one batch together
(`85d7d03d8`). The seed settles in 25 to 29 s instead of 44 to 47 s. The
warm-up at 200 workers per shape still does not become quiet in 300 s. The
split time grows because of the simulated write throttle, but the warm-up does
not become quiet without the throttle either. Smaller leaves share fewer rounds
of the leaf coordinator, so under the throttle each split adds write load that
the rule does not see. Whether the rule should count it is an ADR-074
question.

This settles the open question of the 2026-10-12 entry: one split at a time no
longer limits the convergence of the tree.

All runs used one cell of the `mixed` scenario: the memory backend, the s3
delay profile, 5 instances, 100% affinity, 20,000 keys, lo mode, and 200
workers per shape:

```console
perfbench --backend memory --delays s3 mixed --modes lo --affinities 100 \
  --databases 5 --workers-per-shape 200 --num-keys 20000 \
  --quiet-period 10s --warmup-timeout 300s --duration 10s --max-duration 20s
```

Each variant ran once or twice, and a range gives the runs. Run-to-run
variance is large: the same commit became quiet after 119 s in one run and
after 280 s in another. Temporary counters
measured the restructurer and the backend, and were removed after the runs.

### Splits one at a time

Before `df17a7576`, a sweep of the restructurer made one split at a time. A
split took about 1.3 s of model time from start to end. Model time runs 5
times faster than wall time, so each instance made about 4 splits per second
of wall time. The rule asked for many more (see the 2026-10-12 entry).

### Concurrent splits and the collection record

A first variant ran the full lifecycle of up to 16 splits at the same time.
Each split joined and left the collection record with its own CAS, so the
splits lost most of these CASes to each other:

| Variant | Splits in a 90 s warm-up | Mean time of one split | Lost record CASes in 10 s |
| --- | ---: | ---: | ---: |
| One at a time | 1,336 | about 1.3 s | about 2 |
| 16 at a time, a record CAS for each split | 893 | about 35 s | about 2,700 |
| 16 at a time, a record CAS for each round | 1,353, quiet after 37 s | not measured | about 10 |

The times are model time. The warm-ups in this table used a quiet period of
3 s, which ends a warm-up at a pause in the splits. The later runs used 10 s.

`df17a7576` keeps one topology participant for each split (ADR-049), but the
participants of one collection in a batch join and leave the record with one
CAS.

### Parent reconciliation

After `df17a7576`, the sibling splits of one batch lost the gate of their
parent to each other. In the seed, about 9,100 parent gates were lost, and
about 470 splits ended in recovery. `85d7d03d8` makes the node writes of a
batch first, and then reconciles the routes of one parent with one gate and
one CAS. The reconciliations of the sweep, of the deferred queue, and of
structural recovery also take turns for each collection in one instance. Then
the seed lost no parent gate.

In the warm-up, about 8,400 parent gates were still lost in 300 s, and about
1,200 changes ended in recovery. 67% of the lost gates were in structural
recovery. Each instance lists the structural intents of the whole database, so
the recovery of one instance can reconcile a parent that the sweep of another
instance reconciles. This cause was not measured.

### Seed and warm-up

| Commit | Seed settled after | Warm-up splits in 300 s | Warm-up quiet |
| --- | ---: | ---: | --- |
| `df17a7576` | 44 to 47 s | 2,911 to 5,508 | after 119 to 280 s |
| `85d7d03d8` without the turns | 25 s | 7,524 to 7,732 | no |
| `85d7d03d8` | 28 to 29 s | 7,565 to 7,578 | no |

`85d7d03d8` lands more splits in the same time, so its tree is larger when
the warm-up ends: about 8,100 leaves against about 3,500 to 6,000. Over the
warm-up, the rule asked for fewer splits in each window: in one run from about
6,600 to about 90 in 30 s.

### The split time grows with the write throttle

The typical split time is the time that a split holds the gate of its source.
It grew from about 180 ms in the seed to about 1,400 ms after 300 s. Of that
time, only the create of the new node and the CAS of the source grew, each
from about 60 ms to about 650 ms. The CAS of the structural intent stayed at
about 63 ms. The writes to all node paths grew the same way, from 59 ms to
665 ms. Almost all of the growth was wait in the write throttle of the memory
backend. The backend write rate stayed at about 17,500 to 20,000 writes per
second of wall time, and the garbage collection backlog stayed at 28,000 to 30,000
candidates.

With `--enable-throttling=false`, the write latency stayed at 73 to 83 ms, and
the typical split time at 90 to 175 ms. The warm-up still did 8,198 splits in
300 s and did not become quiet.

A higher split time raises the split threshold of the rule (0.05 of the
typical split time). So the throttle slows the convergence, but it does not
cause the splits.

### Write load of smaller leaves

A temporary sampler summed `Database::stats()` of the 5 instances every 10 s
of wall time in the warm-up of `85d7d03d8`. Leaves are 567 plus the splits of
the warm-up. A transaction is any committed transaction, also a read-only one.
The rates are for each second of wall time, and each row is the mean of one
30 s bucket, with the leaves at its end.

| Throttle | Leaves | Tx/s | Writes/tx | Rounds/tx | Members/round |
| --- | ---: | ---: | ---: | ---: | ---: |
| on | 2,768 | 27,801 | 0.725 | 0.635 | 2.75 |
| on | 5,941 | 21,108 | 0.905 | 0.842 | 1.48 |
| on | 8,270 | 17,852 | 1.048 | 0.986 | 1.24 |
| off | 3,537 | 35,218 | 0.832 | 0.739 | 2.45 |
| off | 6,273 | 36,364 | 1.637 | 1.536 | 1.44 |
| off | 8,848 | 36,720 | 1.883 | 1.780 | 1.28 |

As the leaves get smaller, fewer transactions share one round of the leaf
coordinator, so each transaction needs more backend writes. With the
throttle, the backend did about 18,700 to 20,100 writes per second for the
whole warm-up. From the first to the last row, writes for each transaction
rose by 45%, and transactions per second fell by 36%. Without the throttle, the writes per second rose from
about 29,000 to about 69,000, and transactions per second did not fall.

So under a write budget, the splits that the rule asks for to remove queue
wait in the leaf coordinator add write load to every transaction. The rule
does not see the time that this load adds in the throttle. Without the
throttle, rounds for each transaction rose above 1. Sharing of rounds alone
cannot explain that, and its cause was not measured.

The rule (ADR-074) could count the write load of a split against it, or the
`mixed` scenario could stop waiting for a quiet tree under this load. Neither
was tried.

## 2026-10-12: leaves split for minutes under the mixed lo load

Status: the cause is the measured queue wait, which the avoidable time policy
(ADR-074) removes as designed. The tree converges, but each database instance
does one split at a time, so the convergence takes more than 10 minutes. A
conditioning load before the cells did not help, because of the garbage
collection work that it leaves. The `mixed` scenario now forks one seed for
each cell, and records the splits and merges of each warm-up. Faster
convergence and garbage collection under load are engine questions.

### Symptom

A warm-up under load that waited for splits to stop for 3 seconds did not end.
At 100 workers per shape (5 instances, 100% affinity, 20,000 keys, stripes,
1% shared), the instances did about 20 splits per second for 240 seconds and
no merges. The 5 collections went from about 590 leaves after the seed to about
5,400. At 200 workers, the warm-up did 1,924 splits in 120 seconds.

### Measurement

Temporary counters in the leaf coordinator, the rule, and the splitter counted
each split cause, each split reason, and the leaf entries after each split.
Single runs at 100 workers per shape:

- All splits under load were `Demand` splits at a measured split key. Soft cap,
  capacity, and inline pressure splits did not occur.
- The split cause was queue wait for other keys: 40 to 80 seconds of wait in
  each second, over all instances. Lost CAS time was zero, slow leaf CAS time
  was about 0.2 seconds in each second, and the divided conflict time that
  counts against a split was near zero.
- A leaf that the rule split had about 180 ms of delay in its window. The split
  threshold is 0.05 of the typical split time of about 190 ms, so about 9.5 ms.
- The rule asked for 1,200 to 2,800 splits in each 10 seconds, but about 210
  landed. Each instance does one split at a time, so the split rate is the
  split capacity of about 5 splits per second for each instance.

| Time under load | Splits/s | Entries of a new leaf | Queue wait (s/s) |
| --- | ---: | ---: | ---: |
| 10 s | 23 | about 400 | 77 |
| 2 to 3 min | 20 | about 9 | 30 to 40 |
| 6 to 9 min | 3 to 6 | 8 to 10 | 3 to 4 |

At 50 workers per shape, the rate went from 25 splits per second to 4 to 5
after 6 minutes, with about 3 seconds of queue wait in each second.

### Cause

The queue wait of a leaf grows with the square of its round submissions. A
split halves the submissions of each half. A 10-key transaction in a 20,000-key
pool touches about 10 leaves before and after a split, so a split adds almost
no divided conflict time. So the rule splits until each leaf has about one
round at a time, which under this load is a leaf of 5 to 20 keys. This is the
designed behavior of ADR-074. The splits are worth their cost: after a 120
second warm-up at 100 workers, `rwMany` had 449 tx/s and a p50 of 208 ms. The
sweep before this entry, which measured the tree of the seed, had about
240 tx/s and about 290 ms.

So each cell of the earlier sweeps measured a tree that was still splitting,
at a different point of its convergence.

### Variants

- A lower leaf soft cap during the seed and warm-up did not help. The seed then
  splits at about 11 to 12 splits per second. With a cap of 16 it did 6,743
  splits in 532 seconds and did not finish. The cap moves the convergence time
  from the warm-up into the seed, and gives a tree that depends on the cap.
- A warm-up per worker count costs 6 to 10 minutes per cell, so more than six
  hours for the canonical worker sweep.

### Conditioning the tree before the cells

A variant ran the cell with the most workers unmeasured on the seed, and gave
each cell a fork of the result. Single runs at 5 instances and 20,000 keys:

| Variant | `rwMany` at 200 workers | Busy workers per shape | Writes/tx | Warm-up |
| --- | ---: | ---: | ---: | --- |
| Fork of the seed, no conditioning | 598 tx/s | 197 | 0.94 | not quiet in 120 s |
| 600 s conditioning, garbage collection not waited for | 308 tx/s | 126 | 2.01 | 701 splits, not quiet |
| 120 s conditioning, garbage collection waited for | 632 tx/s | 196 | 1.59 | 2,126 splits, 0 merges, not quiet |

Busy workers come from Little's law. Without the wait, every fork carried the
garbage collection backlog of the load, and each cell did that work while it
measured. With the wait, the result is the same as without conditioning, and
the tree still splits at about the split capacity. At 50 and 100 workers, the
warm-ups on a tree conditioned at 200 workers did 1,680 and 1,918 splits in
120 seconds, and no merges.

### Garbage collection after a load

Temporary instrumentation counted the transaction records in the memory
backend every 10 seconds after a 120 second conditioning load at 200 workers per
shape. Four extra database instances with a GC parallelism of 64 helped the
5 clients.

| Time after the load | Records | Records deleted in each second |
| --- | ---: | ---: |
| 16 s | 327,834 | |
| 16 to 450 s | 328k to 244k | about 190 |
| 450 to 520 s | 244k to 172k | about 1,000 |
| 520 to 600 s | 172k to 31k | about 1,800 |
| 638 s | quiet | |

- The load created about 2,800 records in each second. The GC hint queues
  dropped 1.4 million candidates during the load, so GC found most records by
  LIST scans.
- GC made 2.8 progress events for each deleted record.
- GC LIST requests went from about 0.7 to about 4 in each second when deletions
  became fast. This agrees with the adaptive scan cadence, but the cause is not
  confirmed.
- After a 600 second load, GC did not become quiet within 30 minutes.

The `mixed` scenario therefore waits for garbage collection only after the
seed. There it waits until no candidate is left, because a hinted candidate is
first checked after the lease and the clock skew allowance, which is longer
than a short quiet period.

## 2026-10-12: multi-key writes stop scaling in the mixed lo mode

Status: the cause is key overlap in the benchmark, not a coordinator or backend
limit. The `lo` mode now gives each worker its own stripe of keys, except for
`--shared-pct` of transactions.

### Symptom

In the worker sweep (5 instances, 100% affinity, 5,000 keys, 10 keys per
multi-key transaction), `rwMany` went from 82 tx/s at 30 workers per shape to
about 160 tx/s from 120 workers, and stayed there. Body replays per transaction
went from 0.023 to 0.080. The process used about 1.1 of 22 cores. The backend
did about 3,500 operations per second over separate prefixes. Coordinator CAS
retries were about 0.0003 per transaction, and members per round increased with
load. Each instance did 15 to 19 splits and no merges during measurement.

### Cause

All workers drew keys from the whole pool. At 150 workers per shape, about 150
to 200 keys of each collection were locked at a time, about 3 to 4% of the pool.
A 10-key transaction then touches a locked key with a probability of about
1 - 0.96^10 = 33%. A younger writer waits and keeps its other locks (ADR-024),
so it blocks more transactions. A multi-key read of a write-locked key fails
optimistic validation and takes read locks, which also block writers.

### Variants

Single runs at 150 workers per shape, the S3 model, `delay-scale=0.2`, and
`prefix-depth=3`:

| Variant | `rwMany` | `roMulti` | `roMulti` p90 | Replays/tx |
| --- | ---: | ---: | ---: | ---: |
| Whole pool (before) | 167 tx/s | 718 tx/s | 371 ms | 0.072 |
| Stripes for writers only | 206 tx/s | 696 tx/s | 418 ms | 0.046 |
| Stripes for writers only, no shared draws | 207 tx/s | 705 tx/s | 412 ms | 0.044 |
| Stripes in each database instance, no shared draws, 5,000 keys | 321 tx/s | 1,198 tx/s | 142 ms | 0.002 |
| Stripes for all workers, 1% shared, 20,000 keys | 358 tx/s | 1,142 tx/s | 170 ms | 0.001 |

The row with stripes in each database instance used temporary instrumentation.
Each instance divided the pool among its own 120 workers, so stripes had about
41 keys, and workers of different instances used the same stripes. With 100%
affinity, each instance used only its home collection, so no two workers drew
from the same stripe of one collection.

Stripes for writers only remove writer conflicts, but readers of written keys
still block writers. With stripes for all workers, `rwMany` scales from
123 tx/s at 30 workers to 410 tx/s at 200 workers (20,000 keys). Its throughput
per worker still decreases. The next entry shows that this decrease is queue
wait in leaves that are still splitting, and not a cost of shared rounds.

At 200 workers per shape, a cell has 800 workers. With 5,000 keys, a stripe
then has 6 keys, fewer than one multi-key transaction. The benchmark rejects
such a configuration, and the canonical worker grid uses 20,000 keys.

A pool of 50,000 keys without stripes gave 227 tx/s at 150 workers. That pool
needs about 1,370 splits and 2 minutes of setup for each cell, and the topology
changes with the pool size. Stripes keep the conflict rate independent of the
pool size.

## 2026-10-05: database instances that split and merge the same leaf

Status: reproduced by the perfbench `split-merge-fight` scenario. Paid rates
(ADR-076) slow the fight from about 25 to about 3 splits and merges in 60 s.
The merge side measures the time that a merge removes, but most of the cost
of two leaves was in other parts of the scan. Two of them are fixed: the
validation fallback reads no index node, and scans read no transaction
record of an overwrite (ADR-077).

ADR-074 records that each database instance decides on its own transactions,
so one instance can split a leaf while another merges it. In the `mixed` hi
mode with 8 instances, only some runs showed this. The `split-merge-fight`
scenario shows it in each run.

### Load

One collection has the keys `left` and `right` in one leaf. One splitter
instance writes `left` and one writes `right`, each with 4 workers. A merger
instance scans both keys with 8 workers. The splitters lose leaf CASes to each
other, and their policy splits the leaf between the keys. Each leaf then has
one key, so it cannot split again. After the split, each scan crosses into the
right leaf, and the policy of the merger merges the leaves. All instances use
the avoidable time policy. `fixed-1` and `fixed-2` use the size causes with no
underfull threshold, and keep one leaf or one leaf for each key.

```console
perfbench --delays=s3 --runs=3 split-merge-fight --policies=<policy>
```

The defaults are a warmup of 10 s and a measurement of 60 s, in wall time.
Model time runs 5 times faster. The 4 processes ran at the same time, two of
them with `avoidable`.

### Results

Splits and merges are of all instances in the measurement. The throughputs
are in transactions per model second, for each run:

| Policy | Splits / merges | Left splitter | Right splitter | Merger |
| --- | --- | ---: | ---: | ---: |
| `avoidable` | 3/3, 6/7, 11/11, 3/4, 5/5, 4/5 | `5.7`–`7.1` | `2.9`–`7.1` | `84`–`112` |
| `fixed-1` | 0/0, 0/0, 0/0 | `3.3`–`5.4` | `2.5`–`4.7` | `186`–`189` |
| `fixed-2` | 0/0, 0/0, 0/0 | `8.0` | `7.9`–`8.0` | `67`–`68` |

All splits came from the splitters, and all merges from the merger. The load
does not change, but a split and a merge occur about every 5 to 20 s of wall
time. A merge comes 5 to 15 s after a split, and a split comes 1 to 2 s after
a merge. Thus the merge side sets the rate. With 1 merger worker, the scans crossed too
seldom: the leaf split once in the warmup and stayed split. With 30 s
measurements, a run had 1 to 6 splits, so the default is 60 s.

The splitter workers of one instance write the same key, so most of their
commits are locked commits (about 0.9 lock calls for each commit), with a
median latency of about 510 ms in all policies.

### Loads that did not show the fight in each run

A first version of the scenario had more keys in each half, and merger loads
other than the scan. The runs used 1 to 8 splitter workers, 1 to 32 merger
workers, 1 to 32 keys in each half, and the S3 and GCS delays. No load had 3
or more splits and merges in each run of a 30 s measurement:

- With more than one key and more than one writer in each half, the
  splitters also split their own half. A lost CAS or a queue wait counts when
  the keys of the two rounds are on different sides of the median. This is
  also true for two keys of one half. Up to 27 splits made leaves that were
  too small for the merge side. Scans then crossed many pairs. The cross-leaf
  transactions were over more than two leaves, and the crossing conflict
  time does not count them.
- With one writer in each half, the splitter that won the CASes had no time,
  and the other one often had almost no commits. A cycle took 10 s or more.
- When one instance wrote both keys, it made no split. Its writes of both
  keys were in one coordinator round, so no member waited for a round of
  the other key.
- A merger that reads one key of each half, that writes one key of each half,
  or that reads and writes all keys, conflicts with the splitters. It
  committed 0 to 2 transactions in each second under the avoidable time
  policy, and it also got split-side time from its own leaf CASes.
- On GCS, the splitters had 0.2 to 2 transactions in each second, and the
  merger merged less often than on S3.

### Other findings

- The size causes ignored the underfull thresholds of the
  `NodeSizePolicy` of a database instance. `DatabaseMetadata::node_size_policy`
  kept only the local soft caps, and used the default underfull thresholds.
  So a `fixed-2` tree with leaf entry minimum 0 merged in the warmup. The
  change that adds this scenario fixes it.
- One load can stop two of its instances. In this load, two instances write
  8 keys of each half, with one worker each. A third instance writes one key
  of each half in one transaction, with two workers. One splitter and the
  merger then have no commit and no lock call for the full measurement, more
  than 130 model seconds. The other splitter commits. This occurred in 1 to 2 of
  3 runs, with the avoidable time policy and with a `fixed-2` tree that the
  bug above merged. With a fixed tree of one or two leaves, only the
  locked commits of the merger starved (0 to 0.9 transactions in each
  second), and no instance stopped. The cause is not known.

### Avoidable time of the two sides

A fix can let the instances compare the time that a split removes with the
time that a merge removes. Temporary instrumentation printed the windows of
the rule, its requests, and the merge checks. Four runs had 19 periods with one
leaf and 22 periods with two leaves. The rates are in seconds of avoidable time
for each model second:

| State | Measured side | Window before the request | Whole state |
| --- | --- | ---: | ---: |
| One leaf | Split side, both splitters | `1.9` | `1.3` |
| Two leaves | Merge side, merger | `0.26` | `0.14` |

The real costs are almost equal. With one leaf, the writers lose about 4
worker seconds in each second (8 against 16 transactions in each second). With
two leaves, the merger loses about 5 (68 against 187 scans in each second, 8
workers). So the measured merge side was about 35 times too small. Also:

- The rule decides a split on a moving average that starts at zero at each
  change. At the request, it was about 10 times below the raw rate.
- The rule decides a merge on one window. At the request, this window was
  about 2.3 times the steady rate.
- While a change waited to land, the split-side rate fell to about 0.2,
  because the writers waited for the change.
- In 9% of the merge checks, a live lock holder deferred the merge. Most of
  the time from a request to the landing was in the change attempts.

### Scan crossings in a validation that reads the leaves again

In 96% of the scans over two leaves, a write changed the first leaf before the
validation. The validation then read the range again in `scan_coverage`, and
this read of the second leaf took about 27 ms. Only the check of the second
leaf in the other 20% of the scans counted as a scan crossing, about 2.7 ms for
each scan. `scan_coverage` now reports the time of each next leaf that it reads.
This counts about 28 ms of the 75 ms that the second leaf adds to each scan.

Most of the other time is in the body of the scan, which resolves the lock
records of the writers. With two leaves, the writers commit about twice as
often, so this time is larger. A merge removes it, but it is not the time of a
crossing.

### Typical times of splits and merges

The typical time of a change scales the thresholds of the rule. It was the
time of the attempt that landed, and most of this time was the wait for the
structural gate: 73% of the merge time and 90% of the split time. The gate
round lost leaf CASes to the writers, with a backoff of up to 5 s, and each
deferred gate ended at a live lock holder. In one run, the first merge took
13.3 s, and its work took about 0.8 s. The merge threshold became 1.33 s for
each second, no merge landed after that, and the typical time did not change
again. The tree stayed split for more than 300 model seconds.

The typical time is now the time that a leaf change holds its gate, until its
node writes land. Only in this time do the transactions of the leaf wait for
the change. The first sample still replaces the default, and the typical time
changes only when a change lands. So one slow change can still raise a
threshold for a long time, but a wait for writers no longer causes this.

`mixed` on S3 with 1 and 8 databases, affinities 0 and 100, 8 workers for each
shape, and 2 runs, against the binary before both fixes. The values are the
geometric means of the shape throughputs:

| Mode | Geometric mean | Cells |
| --- | ---: | --- |
| lo | `0.99` | `0.96` to `1.07` |
| hi | `1.03` | `0.85` to `1.18` |

The lowest hi value is the cell with 8 databases and affinity 0, which is
noisy (see the 2026-09-26 entry). `split-merge-fight` still had 5 to 11
splits and merges in each run.

### Avoidable time after the two fixes

The same instrumentation, 4 runs of about 350 model seconds each. Measured and
real rates are in seconds for each model second. The real rates come from the
throughputs in the two states:

| Run | Split side, one leaf | Real | Merge side, two leaves | Real |
| --- | ---: | ---: | ---: | ---: |
| 1 | `0.86` | `4.17` | `1.09` | `3.90` |
| 2 | `0.54` | `3.97` | `1.14` | `4.02` |
| 3 | `1.85` | `4.07` | `1.07` | `3.86` |
| 4 | `2.26` | `4.18` | `1.09` | `3.74` |

The merge side is now `0.28` of the real cost in each run. The split side is
`0.14` to `0.54` of it. In the one-leaf state, 73% to 94% of the windows of a
splitter had no split-side time. In one run, the right splitter had no commit
for 75 s, and so it measured no time. The typical times stayed at 0.29 s to
0.50 s for splits and 0.5 s to 1.05 s for merges. A queued split request can
also land after a merge: one request landed 16 s after the rule made it, and
the leaf stayed merged for only about 2 s.

### One writer instance takes the leaf from the other

With one fixed leaf, the two writer instances took turns: for 10 to 70 model
seconds, one instance committed about 8 transactions in each second, and the
other none. In 4 of 4 runs of 40 s, each instance had 7 to 24 wall seconds
with no commit.

The instance that has the leaf commits with two leaf CASes for each
transaction, so it changes the leaf about every 55 ms. Its rounds follow one
another, and each new round starts its backoff again at 200 ms. A round of the
other instance needs 70 to 150 ms from its read to its CAS, so it loses
almost each CAS. Its backoff grows by 1.5 times after each loss, up to 5 s,
and all workers of the instance wait in that round. In one round of 68 s, 23
of 24 CASes lost, and 96.6% of the time was backoff. With the backoff of
these rounds capped at 200 ms, no instance had a second with no commit, and
the total commits did not change. A cap of 1 s did not remove the gaps.

A sweep of the first delay and the cap of these rounds, in one binary with
temporary overrides, and the default twice for the noise. Zero seconds are
the wall seconds with no commit, summed over the two writers and 3 runs of
40 s:

| First delay / cap | `fixed-1` zero seconds | `avoidable` zero seconds |
| --- | ---: | ---: |
| 200 ms / 5 s (default) | `72`, `75` | `44`, `49` |
| 20 ms / 300 ms | `0` | `0` |
| 50 ms / 300 ms | `3` | `4` |
| 100 ms / 300 ms | `3` | `4` |
| 200 ms / 300 ms | `7` | `5` |
| 20 ms / 500 ms | `2` | `1` |
| 50 to 200 ms / 500 ms | `12` to `17` | `3` to `5` |

In `mixed` on S3 (1 and 8 databases, affinities 0 and 100, lo and hi, 2
runs), the default against itself had `0.96` overall and `0.84` in the cell
with 8 databases, affinity 0, and hi mode. A first delay of 20 to 100 ms with
a cap of 300 ms had `1.04` to `1.07` overall, and no cell below `0.96`. In the
cell with 8 databases, affinity 0, and lo mode, these variants had `1.12` to
`1.26`, and the p90 of `rwSingle` fell from 458 ms to 260 to 330 ms. The CAS
retries for each transaction in the cells with 8 databases and affinity 0
were about two times more (`0.43` to `0.72` to `0.86` in hi mode), and the
backend operations for each transaction did not change more than the noise.
In `contention`, a cap of 300 ms had `0.99` to `1.00`. The leaf CAS rounds now
use a first delay of 20 ms and a cap of 300 ms after a lost CAS, a precondition
miss, or a validation retry. After an in-doubt CAS, which can come from a
backend that throttles or fails, they keep the retry schedule of the database
instance. So the 50 attempts of a round that keeps losing now take about 10 s
of delays instead of about 3.5 minutes, and the round reports a conflict
sooner. The sweep ran only with the S3 delays. On GCS, a writer that keeps
losing sends about 4 CASes in each second to an object that accepts one write
in each second. Under the avoidable time
policy, the writers then measure their lost CAS time, and the leaf split and
merged 15 to 20 times in each run, against 5 to 8.

The short schedule is now `RetryTiming::contention`, which a database instance
can configure. The CAS loops on collection records and the contended releases
of locks also use it. On S3, `mixed` and `contention` had `1.01` and `1.00` of
the version before this change, in 2 runs. These benchmarks seldom contend on
collection records, and no benchmark measured these loops under contention. On
GCS, a CAS on a collection record that keeps losing now retries about 3 times
in each second.
Waits for backends and for other transactions use `RetryTiming::wait`, with
the earlier 200 ms to 5 s.

The starved instance also measured little split-side time. A round's keys
included each key that its CAS changed. The CAS also removes the finished
holders and the vestigial entries of the other key, so a peer write of that
key was a loss on the same keys, and its time was not split time. In the
round of 68 s, 13 of 23 losses were of this kind. The keys of a round are now
the keys that its members read and publish.

### Avoidable time after the retry fix

The same instrumentation on `c458496e8`, 4 runs of 650 model seconds, and runs
of each fixed tree. A long run where the rules measured but made no change
gave the steady rates. Rates are in seconds for each model second:

| Side | Measured | Real, from the fixed trees | Measured / real |
| --- | ---: | ---: | ---: |
| Split side, one leaf, both splitters | `3.0` to `3.6` | `3.7` | `0.82` to `0.95` |
| Split side, one leaf, one splitter | `1.3` to `1.8` | | |
| Merge side, two leaves | `1.0` to `1.1` | `5.0` | `0.20` to `0.22` |

Both sides were stable across runs. The two topologies cost almost the same,
but one leaf lost 1.25 worker seconds less in each second. The leaf split and
merged about 12 times in 60 model seconds.

An offline replay of the windows tested option A: a change records in its
leaves the rate that paid for it, and the opposite change needs more than a
margin `m` times that rate, which halves every `H` seconds. With the mean rate
of the state before the change landed, the sum over the instances, `H` of 60 s,
and `m` of 1.5, the replay made about 0.9 changes in 60 model seconds. But it
kept two leaves for 0.94 of the time, because the merge side measured about 4
times too little. With the merge side multiplied by 3 or more, it kept one
leaf. With the rate of one instance instead of the sum, it also kept two
leaves.

### Paid rates

ADR-076 implements option A with the mean rate since the last change, the
rate of one instance, a margin of 1.5, and a half-life of 60 s. In
`split-merge-fight` on S3, 3 runs of 60 s against `43a7187f1`:

| Version | Splits / merges | Writers (tx/s) | Merger (scans/s) |
| --- | --- | ---: | ---: |
| `43a7187f1` | 29/29, 24/24, 22/22 | `12.0` to `12.9` | `80` to `88` |
| Paid rates | 2/2, 4/3, 3/2 | `13.0` to `15.1` | `71` to `83` |

The leaves stayed split for most of the time, as the offline replay
predicted. `mixed` on S3 (1 and 8 databases, affinities 0 and 100, 2 runs) had
`1.00` in lo mode and `0.98` in hi mode, against `43a7187f1`.

### The time of a merger scan over two leaves

Temporary instrumentation, with global atomic sums of the time in each part
of the transactions that scan, divided the time of each merger scan with
`fixed-1` and `fixed-2`. There were
no replays and no retries. Times are in model ms for each committed scan:

| Part | `fixed-1` | `fixed-2` | Difference |
| --- | ---: | ---: | ---: |
| Total | `45.0` | `118.7` | `+73.7` |
| Body: lock-holder resolves | `9.4` | `41.1` | `+31.7` |
| Validation: check of the first leaf | `35.5` | `48.8` | `+13.3` |
| Validation fallback: route to the first leaf | `0.0` | `14.0` | `+14.0` |
| Validation: reads of the second leaf (scan crossing time) | `0` | `14.6` | `+14.6` |

- The scan crossing time is all of the time that comes from the read of the
  second leaf.
- A resolve that reads the transaction record of a holder takes about 27 ms.
  With `fixed-1`, 18% of the resolves did this, and with `fixed-2`, 80%. The
  body of the scan uses `Requirement::ANY`. The next section has the cause.
  It is not a crossing, so it is not merge-side time.
- The physical check of the first leaf failed in 38% of the scans with
  `fixed-1`, and in 79% with `fixed-2`. The logical fallback then validated
  the scan.
- The fallback routed to its first leaf at the validation barrier, so it read
  the root index node from the backend in each validation. A merge does not
  remove this read, because the root stays an index node (ADR-073).

The fallback now routes through the cached index nodes and checks only the
leaves, as point routes do (ADR-031). In `split-merge-fight` on S3, 2 runs
against `83dcc16af`, in scans for each model second:

| Policy | `83dcc16af` | Cached index nodes |
| --- | ---: | ---: |
| `fixed-1` | `165`–`178` | `164`–`176` |
| `fixed-2` | `68` (p50 118 ms) | `91` (p50 87 ms) |
| `avoidable` | `75`–`76` | `100`–`103` |

The writers did not change. `mixed` on S3 (1 and 8 databases, affinities 0
and 100, 2 runs) had `1.01` in lo mode and `1.01` in hi mode. Its lowest cell
was 8 databases, affinity 0, and hi mode, with `0.95`.

### Reads of the transaction records of new lock holders

Temporary instrumentation sorted each lock-holder resolve of the scan bodies
by its path, in runs of 30 s:

| | `fixed-1` | `fixed-2` |
| --- | ---: | ---: |
| Writer commits | `2538` | `4677` |
| Backend reads of transaction records, for each writer commit | `0.96` | `0.85` |
| Slow resolves (2 ms or more), for each writer commit | `7.3` | `6.6` |
| Slow resolves that joined a read of another worker | `87%` | `86%` |

Each commit of a writer makes a new holder. No worker of the merger instance
has seen it, so the first resolve must read its record, and the cache cannot
help. All 8 workers come to the new lock at about the same time, and they wait
for one shared read of about 27 ms. The holder was never pending at this read:
its record was missing, because its lock was in the leaf before the record, or
it was committed. There were no reads again at a stricter requirement, no
wounds, and no evictions.

An experiment did not read a record that was not in the cache. The merger then
had 277 instead of 177 scans each second with `fixed-1`, and 108 instead of 68
with `fixed-2`. The time of the bodies fell to about 0.1 ms. The validation
time and the writers did not change, because validation already resolves the
holders again after its barrier. The experiment depends on the cache of an
instance, and it is not correct: a create or a direct commit in the same leaf
could end the membership lock of a committed delete before its write-back.
The deleted key then stayed in the leaf with its earlier value, as after an
overwrite (test `a_scan_omits_a_committed_delete_whose_write_back_is_held`).

ADR-077 removes the read for the holders of key locks that hold no membership
lock, and makes each membership writer leave with its key locks. On S3, 2 runs
against `5c2660468`, in scans for each model second:

| Policy | Merger before | Merger after | Writers before | Writers after |
| --- | ---: | ---: | ---: | ---: |
| `fixed-1` | `177`–`179` | `281`–`283` | `8.4`–`8.5` | `8.4`–`8.6` |
| `fixed-2` | `91` (p50 87 ms) | `139`–`140` (p50 55 ms) | `15.9`–`16.1` | `15.7`–`16.1` |
| `avoidable` | `102`–`105` | `177`–`199` | `14.8`–`15.1` | `12.3`–`13.6` |

With `avoidable`, the writers committed less because the tree kept one leaf
longer, not because of a cost on the writers. A prototype study rebuilt the
topology from the timeline of each run: the tree had two leaves for 82% to 95%
of the time before, and for 23% to 67% after. The writers committed about 8.4
transactions each second with one leaf and 15.9 with two, in both builds. The
faster scans measured a merge-side rate of about 2.0 instead of 1.06 seconds
each second, so the paid rates of ADR-076 held one leaf longer. A base build
with 16 merger workers had the same shift, and a build with ADR-077 and 4
merger workers had none. So the cause is the speed of the scans. Which
topology is cheaper for this load is not measured again.

`mixed` on S3 (1 and 8 databases, affinities 0 and 100, 2 runs) had `1.00` in
lo mode and `1.02` in hi mode. It has no range scans, so the changed paths do
not run in it. Its cell with 8 databases, affinity 0, and hi mode has two
modes in both builds. In about 1 of 4 runs, `rwMany` almost stops and
`roSingle` gets faster. In 20 runs of each build, no shape was significantly
different (Mann-Whitney, |z| below 1.2).

The perfbench `membership-churn` scenario measures the cost on creates and
deletes, 12 runs before and 8 after:

| Role | Before (tx/s) | After (tx/s) | t |
| --- | ---: | ---: | ---: |
| Direct churner | `7.4` | `8.0` | `+0.6` |
| Locked churner | `0.40` | `0.37` | `-1.1` |
| Scanner | `14.3` | `14.8` | `+0.3` |

No difference is above the noise. In a prototype, the release of the key
locks of a membership writer by another transaction occurred in about 2% of
the direct commits, in a leaf CAS that it already made. With 4 locked churn
workers, 1 of 12 runs after ADR-077 failed, because a transaction did not end
in the drain timeout of 30 s of wall time. The 12 runs before had no failure,
and one failure cannot show a difference. The cause is not known. The default
is now 2 locked workers.

## 2026-09-26: ADR-074 splits in the mixed hi mode

Status: in the engine as `TopologyPolicy::AvoidableTime`, the default policy
since ADR-075. The runs below used the branch `topology-policy-experiments`. There,
the rule is the public `AvoidableTimePolicy`, and perfbench has the `topology`
scenario and the `--policies` option. The commits below are on that branch, and
its `hack/perf/topology-policy/README.md` tells how to reproduce the runs.
There, `AvoidableTimePolicy` uses the rule of
`net-conflicts:0.05:0.1:4:10:1`, and the perfbench policy
`avoidable` measures it. Perfbench has no `net` forms any more. The commands below that use them
need the perfbench of commit `597b59eca`, where `avoidable` is the rule of one
window. The windows now have only the divided and crossing conflict times of
the commit passes. The commits, latencies, rounds, and the other pass times
are in the windows up to commit `89552f702`. The loss comes from transactions that conflict on the
same keys and that a split puts in more leaves. The first estimates of the
time that a split adds did not show this cost. After a fix of the lost CAS
time, `net-conflicts:0.05:0.1:4:10:1` subtracts 4 times the divided conflict
time from the split side, and adds the crossing conflict time of two adjacent
leaves to the merge side. Against the size causes, the engine rule had `0.98`
and `1.02` in hi mode on S3 and `0.96` and `1.00` on GCS, where the rule of one
window had `0.62` and `0.74`. In lo mode it had `1.12` to `1.13` on S3 and
`1.24` to `1.25` on GCS, against `1.14` to `1.15` and `1.29`. On GCS the lo difference was less than the noise with a warmup of
60 s. In the `topology` scenario, it had about 3% less than `avoidable` on S3,
and the same on GCS. It needs both terms.

The perfbench `NetTimePolicy` subtracts an estimate of the time that a split
adds from the split-side time of a leaf, and decides on a moving average
with a half-life of 10 s (`net:<split>:<merge>:<weight>:<half-life>`). The
estimate is a weight times one of these:

- `net`: the divided commits, times the mean latency of the commits of the
  leaf.
- `net-passes`: the time of the divided commit passes (`LeafWindow::divided_time`),
  also of the passes that did not commit.

### Live comparison

Mixed scenario on S3, 1 to 8 databases, affinities 0, 50, and 100, one run.
The values are the geometric means of the shape throughputs against `size`,
over 12 cells for each mode.

```console
perfbench mixed --delays=s3 --databases=$D --workers-per-shape=8 \
  --affinities=0,50,100 --modes=lo,hi \
  --policies=size,net:0.05:0.1:0.25:10,net-passes:0.05:0.1:0.25:10,net-passes:0.05:0.1:0.5:10 \
  --warmup=20s --duration=5s --max-duration=30s --split-quiet=5s \
  --split-settle-timeout=300s
```

| Policy | lo | hi |
| --- | ---: | ---: |
| `net:0.05:0.1:0.25:10` | `1.117` | `0.869` |
| `net-passes:0.05:0.1:0.25:10` | `1.128` | `0.922` |
| `net-passes:0.05:0.1:0.5:10` | `1.065` | `0.907` |

In hi mode with 8 databases, `size` had `15.1` and `17.1` tx/s at affinities 0
and 50, and `net-passes` with weight 0.25 had `8.3` and `11.2`. It made 36 to
47 splits and 13 to 20 merges. At affinity 0, `roSingle` went from `36` to
`79` tx/s, `rwMany` from `8.3` to `1.4`, and `roMulti` from `23` to `6.6`.
The mean latency of `rwMany` went from `0.9 s` to `5–12 s`. Body replays and
lost CAS time for each transaction decreased.

### Shapes alone and in pairs on fixed trees

Hi mode has 8 keys in each collection, and `rwMany` and `roMulti` use all of
them. Fixed trees with 1, 2, and 4 leaves for each collection (seed leaf
entries `default`, `7`, `3`, and `2`; `3` and `2` give the same tree), hi mode,
8 databases, affinity 0, one run:

```console
perfbench mixed --delays=s3 --workers-per-shape=8 --affinities=0 --modes=hi \
  --databases=8 --policies=fixed --seed-leaf-entries=default,7,3,2 \
  --warmup=5s --duration=5s --max-duration=30s --split-quiet=5s \
  --split-settle-timeout=300s --shapes=<shapes>
```

| Shapes: measure | 1 leaf | 2 leaves | 4 leaves |
| --- | ---: | ---: | ---: |
| `rwMany`: tx/s | `22.4` | `5.7` | `2.6–3.0` |
| `rwMany`: coordinator rounds per transaction | `2.0` | `7.1` | `15–17` |
| `rwMany`: object reads per transaction | `1.0` | `32` | `84–100` |
| `roMulti`: tx/s | `286` | `243` | `212` |
| `rwMany`, `roMulti`: `rwMany` tx/s | `11.7` | `3.7` | `1.7–1.9` |
| `rwMany`, `rwSingle`: `rwMany` / `rwSingle` tx/s | `19.8` / `18.5` | `4.4` / `11.6` | `1.9` / `11.6–12.6` |
| `rwMany`, `roSingle`: `rwMany` / `roSingle` tx/s | `10.9` / `38.6` | `4.3` / `51.1` | `2.9–3.2` / `64–70` |
| `roMulti`, `rwSingle`: `roMulti` tx/s | `33.5` | `29.3` | `16.5–20.4` |
| `roMulti`, `roSingle`: `roSingle` tx/s | `273` | `274` | `275` |
| All: `rwMany` / `roMulti` / `roSingle` tx/s | `7.2` / `25.7` / `38.6` | `2.5` / `12.1` / `66.8` | `0.8–1.3` / `6.6–6.9` / `88–98` |

All `rwMany` transactions write the same 8 keys. In one leaf, one leaf CAS
locks all of them. Over more leaves, a transaction locks the leaves in
parallel, keeps the locks that it got while it waits for the others, and
renews its identity for serial acquisition after 3 conflicts or 5 s. Alone,
this makes `rwMany` 4 to 8 times slower. `roMulti` alone is only 15 to 25%
slower, but with writers its reads over more leaves meet more conflicts.
`roSingle` is fast without writers, and it becomes faster as `rwMany` commits
less. Thus, a part of its gain after a split is not a gain of the split.

### Why the policy does not see the cost

- Before a split, the estimate is a weight times the divided time. The cost
  after a split was 4 to 8 times the latency of `rwMany`, but less than 0.3
  times the latency of `roMulti` alone. The cost depends on the conflicts of
  the divided transactions on the same keys, and one weight cannot fit both.
- After a split, the only merge-side cause for transactions over more leaves
  is the adjacent miss. It counts direct commit candidates whose keys are in
  exactly two adjacent leaves. Locked commits over 3 or more leaves and read
  validation over more leaves add no merge-side time.

### Conflict time of divided transactions

`LeafWindow::divided_conflict_time` is the part of `divided_time` in commit
passes that a conflict ended without a commit. `net-conflicts` uses it as the
estimate. The offline replay uses the unsplit traces of 8 cells. The label is
the geometric mean of the tree that the setup split once, against the unsplit
tree. A cell is `leaves that split / leaves`, with the split multiple at 57 ms
(`0.05` of the live split time) and a half-life of 10 s:

```console
perfbench mixed --delays=s3 --workers-per-shape=8 --affinities=0 \
  --policies=fixed --shadow-policies=avoidable,size --trace-windows \
  --warmup=5s --duration=5s --max-duration=30s --split-quiet=5s \
  --split-settle-timeout=300s --modes=<mode> --databases=<n> \
  --seed-leaf-entries=default,<7 for hi, 128 for lo> [--key-layouts=ranges] [--shapes=rwSingle]
```

| Cell | Label | `net` 0.25 | `net-passes` 0.25 | `net-passes` 0.5 | `net-conflicts` 1 | 2 | 4 | 8 |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| hi, ranges, `rwSingle`, 2 databases | `2.14` | 4/4 | 4/4 | 4/4 | 4/4 | 4/4 | 4/4 | 4/4 |
| hi, shared, `rwSingle`, 1 database | `1.04` | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| hi, shared, all shapes, 1 database | `0.72` | 0/1 | 0/1 | 0/1 | 0/1 | 0/1 | 0/1 | 0/1 |
| hi, shared, all shapes, 4 databases | `0.81` | 3/16 | 4/16 | 3/16 | 3/16 | 2/16 | 2/16 | 1/16 |
| hi, shared, all shapes, 8 databases | `0.79` | 17/64 | 16/64 | 11/64 | 6/64 | 5/64 | 2/64 | 2/64 |
| hi, ranges, all shapes, 2 databases | `0.89` | 1/4 | 1/4 | 1/4 | 0/4 | 0/4 | 0/4 | 0/4 |
| lo, 1 database | `1.14` | 25/26 | 23/26 | 9/26 | 26/26 | 24/26 | 22/26 | 17/26 |
| lo, 8 databases | `0.99` | 53/1952 | 53/1952 | 51/1952 | 54/1952 | 54/1952 | 54/1952 | 54/1952 |

In lo mode, the divided transactions seldom conflict, so the conflict time
keeps the splits that help.

The live comparison with the same command as above, and the policies
`size,net-passes:0.05:0.1:0.25:10,net-conflicts:0.05:0.1:4:10,net-conflicts:0.05:0.1:8:10`:

| Policy | lo | hi | hi, 8 databases, affinity 0 (tx/s) |
| --- | ---: | ---: | ---: |
| `size` | `1.000` | `1.000` | `14.9` |
| `net-passes:0.05:0.1:0.25:10` | `1.127` | `0.943` | `8.2` |
| `net-conflicts:0.05:0.1:4:10` | `1.100` | `0.969` | `7.7` |
| `net-conflicts:0.05:0.1:8:10` | `1.113` | `0.927` | `8.5` |

The offline replay did not predict the live loss. The live runs split more
than the replay, for the reasons in the next section.

### Split cascade in a live run

A traced live run of `net-passes:0.05:0.1:0.25:10` in hi mode with 8
databases (no warmup, 40 s, the live policy also as a shadow, so that the
trace has its decisions) made 35 splits and 14 merges from 65 split and 19
merge requests. The trace shows:

- One instance can lose the CAS of a hot leaf for many seconds, while the
  other instances commit. In one leaf, an instance had no commits for about
  17 model seconds, and its lost CAS time grew to `11.3 s` in each window of
  `1 s`, with 4 workers for each instance.
- The policy of that instance asked for a split in almost each window. The
  split also needs the leaf CAS, so it landed only after about 15 model
  seconds. A request at the old split key does not divide the left half, so
  the engine drops it. A request at the median divides the left half.
- The halves kept this lost CAS time and split again.

The lost CAS time had two errors. After the first lost CAS on other keys, the
round counted all its time until a CAS landed, also the time of later lost
CASes on its own keys, which no split removes. And it counted all members of
the round, also write-backs, releases, and structural gates, which no
transaction waits for. With one worker for each shape, only `rwSingle` has
rounds whose keys a split separates, so 11 members were mostly pending
write-backs.

The fix stops the time at a lost CAS on the keys of the round, and counts only
the members that a transaction waits for (`MemberPolicy::delays_transaction`).
With the fix, the same traced run of `net-conflicts:0.05:0.1:4:10` made 23
splits from 29 requests, and no leaf had more than about 4 s of lost CAS time
in 10 windows. But the policies still split leaves whose instance saw almost
no divided transaction:

- With 8 databases and 8 workers for each shape, each instance has one worker
  for each shape. The `rwMany` worker of an instance uses a given collection
  about once in 4 s, but its `rwSingle` worker loses CAS all the time. The
  estimate of the time that a split adds has few samples in each instance.
- An instance reports lost CAS time while the round retries, but the time of a
  commit pass only when the pass ends. In the first windows, and after each
  change of a leaf, the split side comes first.
- After some collections split, `rwMany` spends most of its time in them, and
  uses the other collections less. The estimate in those leaves decreases, so
  more of them split.

### Conflict time over two adjacent leaves

An estimate before a split cannot see its cost well. After a split, the cost
is in the commit passes of the transactions over the two new leaves.
`PairWindow::crossing_time` is the time of the commit passes whose point reads
are in exactly two adjacent leaves, and `crossing_conflict_time` is the part
that a conflict ended without a commit.

The existing traces show the size of this cost. On the tree that the setup
split once, the halves had these times, in ms for each collection in each
window. The divided conflict time counts a transaction over both halves in
each half:

| Cell | Split side of the halves | Divided conflict time of the halves | Merge side |
| --- | ---: | ---: | ---: |
| hi, shared, all shapes, 8 databases | `133` | `3428` | `34` |
| hi, shared, all shapes, 4 databases | `175` | `6955` | `60` |
| lo, 1 database | `8160` | `655` | `0` |
| lo, 8 databases | `1449` | `65` | `0` |

With a crossing weight `c` (`net-conflicts:<split>:<merge>:<weight>:<half-life>:<c>`),
the `NetTimePolicy` adds `c` times the crossing conflict time to the merge side
of a pair, and a moving average of the merge side less the split side of both
leaves decides a merge, with the same half-life as the split side.

A traced live run as above, with `net-conflicts:0.05:0.1:4:10:1`:

| Mode, 8 databases, affinity 0 | Splits | Merges | `rwSingle` | `rwMany` | `roSingle` | `roMulti` | Geometric mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| hi, `net-passes:0.05:0.1:0.25:10`, before the lost CAS fix | 35 | 14 | `6.5` | `1.7` | `87.2` | `8.3` | `9.4` |
| hi, `net-conflicts:0.05:0.1:4:10` | 23 | 14 | `6.7` | `2.5` | `85.7` | `11.9` | `11.4` |
| hi, `net-conflicts:0.05:0.1:4:10:1` | 7 | 7 | `7.8` | `6.7` | `52.5` | `21.0` | `15.5` |
| lo, `net-conflicts:0.05:0.1:4:10:1` | 155 | 0 | `36.2` | `11.4` | `254.3` | `107.9` | `58.1` |

In hi mode, the policy merged back each split. In lo mode, it merged none.

A first version averaged the whole merge side, less the split side of both
leaves. ADR-074 records that a moving average of scan crossings stays below
the time of the windows that have them, so that the leaves that scans cross do
not merge. The policy now averages only the crossing conflict time, and keeps
the other merge-side time and the split side of the leaves of one window, as
`AvoidableTimePolicy` does. Without a crossing weight, the merge rule is the
one of `AvoidableTimePolicy`. The policy also drops the average of a pair when
it asks for its merge. Before this, it asked about 70 times in each second for
merges of leaves that a merge had already removed, and 109 times in all after
it. The traced hi run had a geometric mean of `16.0`.

The live comparison with the lost CAS fix, with the same command as above,
and the policies
`size,net-conflicts:0.05:0.1:4:10,net-conflicts:0.05:0.1:4:10:1,net-passes:0.05:0.1:0.25:10:1`.
In hi mode with 8 databases and affinity 100, `net-conflicts:0.05:0.1:4:10:1`
had `62.8` tx/s against `89.7` for `size`, with no split and no merge. This is
noise of the parallel runs, so the hi column is without this cell:

| Policy | lo | hi | hi, 8 databases, affinity 0 (tx/s) |
| --- | ---: | ---: | ---: |
| `size` | `1.000` | `1.000` | `15.4` |
| `net-conflicts:0.05:0.1:4:10` | `1.135` | `1.010` | `13.3` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.114` | `0.993` | `14.6` |
| `net-passes:0.05:0.1:0.25:10:1` | `1.124` | `0.983` | `10.6` |

The lost CAS fix alone took `net-conflicts:0.05:0.1:4:10` from `0.969` to
`1.010` in hi mode. In the hi cell with 8 databases and affinity 0, it made 9
splits and 7 merges in the measurement, and the crossing weight made none.

Two more runs with the same command, the policies
`size,avoidable,net-conflicts:0.05:0.1:4:10,net-conflicts:0.05:0.1:4:10:1`,
and `--runs=2`. The values are for each run, with all 12 cells:

| Policy | lo | hi | hi, 8 databases, affinity 0 (tx/s) |
| --- | ---: | ---: | ---: |
| `size` | `1.000`, `1.000` | `1.000`, `1.000` | `15.5`, `15.1` |
| `avoidable` | `1.126`, `1.139` | `0.650`, `0.616` | `6.5`, `5.7` |
| `net-conflicts:0.05:0.1:4:10` | `1.135`, `1.102` | `0.989`, `0.921` | `14.1`, `9.4` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.122`, `1.110` | `1.010`, `0.966` | `14.9`, `14.8` |

In hi mode, the two `net-conflicts` policies changed the tree only in the
cells with 8 databases and affinities 0 and 50. In the other 20 cells of the
two runs, the tree was the same as with `size`, and the ratios had a geometric
mean of `0.985` and `0.989` with a root mean square deviation of 5%. This is
the noise of the measurement. In the 4 cells that changed the tree, the
geometric mean was `0.818` without the crossing weight and `0.984` with it.
Without the crossing weight, one run made 16 splits and 13 merges in the
measurement of the cell with affinity 0. With it, the policy merged back all
splits in the warmup in the second run.

Is the estimate before a split still necessary when the crossing conflict
time undoes a split? The same command with `--runs=2`, and divided conflict
weights 0, 2, and 4, all with the crossing weight 1:

| Policy | lo | hi | hi cells that changed the tree |
| --- | ---: | ---: | ---: |
| `avoidable` | `1.118`, `1.169` | `0.649`, `0.643` | |
| `net-conflicts:0.05:0.1:0:10:1` | `1.125`, `1.161` | `0.826`, `0.794` | 22 of 24 |
| `net-conflicts:0.05:0.1:2:10:1` | `1.109`, `1.136` | `1.007`, `0.992` | 6 of 24 |
| `net-conflicts:0.05:0.1:4:10:1` | `1.114`, `1.121` | `1.026`, `0.995` | 4 of 24 |

Without the estimate, the leaves of hi mode split and merged again and again,
and the transactions over them starved in each split. So the policy needs
both. No lo cell of any policy had a merge, so in lo the crossing weight
changes no decision. The lo loss against `avoidable` is in the cells with 2
databases and affinities 0 and 50. There, over 4 runs, weight 4 made 46 to 90
splits in the warmup, against 102 to 122 for `avoidable`, and had `0.849` and
`0.967` of its throughput.

Mixed on GCS, the same command with `--delays=gcs`, `--runs=2`, and the
crossing weights 1 and 0.5:

| Policy | lo | hi |
| --- | ---: | ---: |
| `avoidable` | `1.301`, `1.291` | `0.733`, `0.743` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.281`, `1.206` | `1.017`, `1.009` |
| `net-conflicts:0.05:0.1:4:10:0.5` | `1.260`, `1.244` | `0.997`, `1.017` |

In hi mode on GCS, `size` had only 0.9 to 1.6 tx/s in the cells with 4 and 8
databases and affinities 0 and 50, so these cells are noisy. In lo mode, the
net policies made fewer splits than `avoidable` with 4 and 8 databases, for
example 78 against 147 to 174 with 4 databases and affinity 50, and had
`0.873` of its throughput there. With 2 databases and affinity 0, they had
`0.926`.

Mixed lo on GCS with `--runs=2`, and divided conflict weights 0, 2, and 4,
all with the crossing weight 1:

| Policy | lo |
| --- | ---: |
| `avoidable` | `1.307`, `1.271` |
| `net-conflicts:0.05:0.1:0:10:1` | `1.273`, `1.209` |
| `net-conflicts:0.05:0.1:2:10:1` | `1.273`, `1.222` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.269`, `1.229` |

Without the estimate, the net policy also had less than `avoidable`, so the
estimate does not cause the GCS lo loss. The loss is in the cells with 4 and 8
databases, where the net policies made fewer splits. All policies still split
in the measurement: `avoidable` made 50 to 115 splits in the 5 s with 4 and 8
databases, after 41 to 190 in the warmup. So the tree did not settle in the
warmup of 20 s, and a policy that waits for a moving average splits later.

A half-life of 5 s or a split multiple of 0.025 makes the net policy split
sooner. Hi mode on S3 with 4 and 8 databases, `--runs=2`, and the same
command as above:

| Policy | hi, 4 and 8 databases | hi cells that changed the tree |
| --- | ---: | ---: |
| `avoidable` | `0.606`, `0.630` | `0.561` (10 of 12) |
| `net-conflicts:0.05:0.1:4:10:1` | `1.002`, `0.975` | `0.957` (5 of 12) |
| `net-conflicts:0.05:0.1:4:5:1` | `0.880`, `0.985` | `0.875` (6 of 12) |
| `net-conflicts:0.025:0.1:4:10:1` | `0.939`, `0.910` | `0.857` (6 of 12) |

With 8 databases, the two faster variants made 7 to 29 splits and 2 to 14
merges in the measurement, and had `0.57` to `0.79` of `size` in 3 of the 4
cells with affinities 0 and 50. So a faster split rule brings the hi loss
back.

Lo mode on GCS with 4 and 8 databases, `--runs=2`, and a warmup of 60 s
instead of 20 s:

| Policy | Warmup 20 s | Warmup 60 s |
| --- | ---: | ---: |
| `avoidable` | `1.220`, `1.165` | `1.294`, `1.336` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.147`, `1.109` | `1.348`, `1.211` |
| `net-conflicts:0.05:0.1:4:5:1` | | `1.390`, `1.223` |
| `net-conflicts:0.025:0.1:4:10:1` | | `1.327`, `1.333` |

With the longer warmup, the difference between `avoidable` and the net policy
is less than the difference between the two runs. All policies still split in
the measurement, 15 to 107 times in 5 s. So the net policy splits later in lo
mode, but the tree that it gets to is about as fast. The faster variants
reduce the delay, but they bring the hi loss back, so the policy keeps a
half-life of 10 s and a split multiple of 0.05.

A review found that the merge rule also decided for the pairs of earlier
windows. Another instance can change the leaves of such a pair, so the policy
can ask for a merge of leaves that are no longer adjacent. The policy now
decides only for the pairs of the window, and keeps crossing averages only
with a crossing weight. The same commands as above, `--runs=2`, with
`net-conflicts:0.05:0.1:4:10:1` after this change:

| Scenario | `avoidable` | `net-conflicts:0.05:0.1:4:10:1` |
| --- | ---: | ---: |
| Mixed on S3, lo | `1.146`, `1.148` | `1.131`, `1.119` |
| Mixed on S3, hi | `0.627`, `0.603` | `0.981`, `0.944` |
| `topology` on S3 | `1.173`, `1.207` | `1.141`, `1.172` |
| `topology` on GCS | `1.324`, `1.266` | `1.248`, `1.299` |

In hi mode, the 18 cells where the tree stayed the same as with `size` had
`0.974`, and the 6 cells that changed the tree had `0.929`. The cell with 8
databases and affinity 0 had `1.08` and `0.68`. In the second run it made 7
splits and 5 merges in the measurement. Before the change, this cell had
`0.93` to `1.02` in 5 runs.

An A/B of the two merge rules in hi mode on S3 with 8 databases, affinities 0
and 50, and 8 runs of each rule, run at the same time:

| Merge rule | Affinity 0 | Affinity 50 | Both |
| --- | ---: | ---: | ---: |
| Also for the pairs of earlier windows | `0.983` | `1.008` | `0.996` |
| Only for the pairs of the window | `0.933` | `1.001` | `0.966` |

With the second rule, one run at affinity 0 had `0.66`, with 12 splits and 6
merges in the warmup, and 7 splits and 8 merges in the measurement. The first
rule had no run below `0.86`. The crossing conflict time counts only the
transactions over exactly two leaves. When another instance splits a leaf of
a pair, these transactions are over three leaves, and no pair of the window
has their time. With the first rule, the average of the old pair still asks
for the merge of its left leaf, and the engine merges it with its right
sibling of now. If the right leaf split, this is the same merge. If the left
leaf split, this merge takes away one of the three leaves. If the left leaf
is gone, the engine skips the merge. So the policy decides again also for the
pairs of earlier windows, and keeps crossing averages only with a crossing
weight.

A second A/B, of the binary before the review and the binary with this last
rule, which decide the same, also 8 runs of each:

| Binary | Affinity 0 | Affinity 50 | Both |
| --- | ---: | ---: | ---: |
| Before the review | `0.916` | `1.057` | `0.984` |
| After the review | `0.979` | `0.982` | `0.980` |

This time the binary before the review had one run at `0.65`, with 13 splits
and 8 merges in the measurement. So each rule has rare runs in which the
leaves split and merge again and again in the measurement: over all runs with
8 databases and affinity 0, 1 of 21 for the first rule before the review, 2 of
10 for the second rule, and 0 of 8 after the review. The difference between
the two rules is not more than the noise, and the policy keeps the first rule
for the reason above. Each instance decides on its own transactions, so one
instance can split a leaf for its lost CAS time while another merges it for
its crossing conflict time. This is the remaining risk of the policy in hi
mode.

The `topology` scenario with the lost CAS fix, one run, against the fixed
seeded tree:

```console
perfbench --delays=<s3|gcs> --runs=1 topology \
  --workloads=single,hot,adjacent,random,scan --workers=8 --databases=1,4 \
  --leaf-sizes=<16|128> --num-keys=1024 --duration=10s --max-duration=30s \
  --split-settle-timeout=600s --split-quiet=5s \
  --policies=fixed,avoidable,net-conflicts:0.05:0.1:4:10,net-conflicts:0.05:0.1:4:10:1 \
  --adapt=20s
```

| Policy | S3 | S3 worst cell | GCS | GCS worst cell |
| --- | ---: | ---: | ---: | ---: |
| `avoidable` | `1.190` | `0.90` | `1.257` | `0.83` |
| `net-conflicts:0.05:0.1:4:10` | `1.160` | `0.82` | `1.237` | `0.81` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.150` | `0.80` | `1.242` | `0.66` |

An earlier run before the fix had `1.204` and `1.263` for `avoidable`, so the
fix did not change it here. The worst cell of the crossing weight was
`adjacent` on GCS with leaves of 16 entries and 4 databases: it made 14 merges
in the measurement, against 4 without the weight, and had `5.5` tx/s against
`7.0`. In one leaf, the transactions of this workload also conflict, so only a
part of the crossing conflict time is time that a merge removes.

A repeat with `--runs=2` and the crossing weight 0.5 added. The values are for
each run:

| Policy | S3 | GCS |
| --- | ---: | ---: |
| `avoidable` | `1.185`, `1.180` | `1.242`, `1.251` |
| `net-conflicts:0.05:0.1:4:10` | `1.166`, `1.155` | `1.262`, `1.235` |
| `net-conflicts:0.05:0.1:4:10:1` | `1.165`, `1.178` | `1.247`, `1.171` |
| `net-conflicts:0.05:0.1:4:10:0.5` | `1.179`, `1.144` | `1.266`, `1.198` |

In the `adjacent` cell on GCS with leaves of 16 entries and 4 databases, the
crossing weight 1 had `1.07` and `1.09`, so the `0.66` of the first run was
noise. The lowest value of the crossing weight 1, `1.171` on GCS, came from
the `hot` cells with leaves of 128 entries (`0.73` and `0.98`, against `1.04`
and `1.75` without the weight). The `hot` transactions write one key, so no
pair has crossing time, and the policy decides as without the weight. The
crossing weight did not change the `topology` results more than the noise of
the runs. The net policies had about 2% less than `avoidable` on S3, and the
same on GCS.

### Engine rule

`AvoidableTimePolicy` with the rule of `net-conflicts:0.05:0.1:4:10:1`, as the
perfbench policy `avoidable`, against `size` in `mixed` and `fixed` in
`topology`. The same commands as above with `--runs=2` and
`--policies=size,avoidable` or `--policies=fixed,avoidable`, on S3 and GCS,
with all 12 processes at the same time. The values are for each run:

| Scenario | lo or all cells | hi | Worst cell |
| --- | ---: | ---: | ---: |
| Mixed on S3 | `1.126`, `1.117` | `0.983`, `1.018` | |
| Mixed on GCS | `1.240`, `1.245` | `0.958`, `0.995` | |
| `topology` on S3 | `1.173`, `1.162` | | `0.80`, `0.84` |
| `topology` on GCS | `1.233`, `1.278` | | `0.75`, `0.86` |

These agree with the earlier runs of `net-conflicts:0.05:0.1:4:10:1`. In hi
mode on GCS with 8 databases and affinity 50, the first run had `0.73`, with 6
splits and 9 merges in the measurement. This is the remaining risk above. On
S3, no hi cell had more than one split and one merge in the measurement.

In lo mode, the gain with 1, 2, 4, and 8 databases was `1.25`, `1.19`,
`1.05`, and `1.01` on S3, and `1.42`, `1.39`, `1.20`, and `1.00` on GCS. On
GCS, it was `1.20` with affinity 0 and `1.37` with affinity 100. On S3, it was
`1.11` and `1.14`.

The worst `topology` cell on S3 was `single` with leaves of 16 entries and 4
databases: 28 tx/s against 33 to 36 for the fixed tree, with 6 to 10 splits.
The net policies had the same in the earlier runs. The rule of one window had
30 tx/s there, with more than 100 splits.

## 2026-08-21: root-leaf structural-gate coordinator rationale

Status: implemented through the typed coordinator interface. A deterministic
regression proves one root read and one CAS. No retained benchmark
compares contention or latency between the two acquisition paths.

### Finding

A tree root `_r` starts as a leaf and becomes an index after its first
split
([ADR-050](../../docs/adr/050-separate-collection-record-and-tree-root.md)). As a
leaf, it is the CAS unit for its keys and has the same coordination semantics as
a non-root leaf.

[`ShardCoordinator::coordinate`](../../crates/glassdb-trans/src/shard_coord.rs)
accepts a typed
[`ShardOperation`](../../crates/glassdb-trans/src/shard_coord.rs).
[`StructuralGateOperation`](../../crates/glassdb-trans/src/node_locking.rs) uses
this interface for root and non-root leaf paths. Before this change,
[`StructuralNodeAccess::acquire_structural_gate`](../../crates/glassdb-trans/src/structural/nodes.rs)
selected the path from `Option<&NodeToken>`:

- a non-root leaf uses the coordinator;
- a non-root index uses the direct path; and
- the root always uses the direct path, even when it is a leaf.

Thus, the root-leaf exception was based on the address, not the node shape. Its
direct CAS could race data mutations that used the same `Database` coordinator.

The change affects only root-leaf gate acquisition. Index acquisition and
writes after the gate is held stay outside it. This includes a root rewrite and
[ADR-062](../../docs/adr/062-splitter-driven-tombstone-reclamation.md)
compaction, which can finish without a split.

### Rationale and evidence

Commit `c4216276` introduced the exception with the claim that roots and indexes
carry no data-mutation traffic. This claim did not apply to a root leaf, which
was already key-bearing. The commit has no benchmark for the exception.
ADR-050 later made the mismatch explicit by giving `_r` the same node semantics
as other B-link nodes. The structural-gate operation already supported root
paths; commit `c13aab70` only gave its coordinator call a typed result.

The retained performance evidence does not justify the bypass:

- [ADR-044](../../docs/adr/044-cas-fenced-structural-gate.md) reduced structural
  work on ordinary mutations. It did not compare gate-acquisition paths.
- [ADR-056](../../docs/adr/056-demand-driven-inline-pressure-splits.md) ran one
  direct root split and one coordinated non-root split. It did not compare their
  acquisition cost.
- [ADR-061](../../docs/adr/061-atomic-logless-single-leaf-commits.md) sends
  direct commits through the coordinator. Thus, “direct commit” does
  not mean coordinator bypass.
- The 2026-08-12 coordinator measurements show that competing CAS owners can be
  costly. They did not measure gate acquisition on `_r`.

A coordinated root leaf reuses the root load that classifies the node. The
regression records one coordinator submission and round, one physical root
read, and one CAS.

### Remaining performance guardrail

Compare only the two root-leaf acquisition paths under one shared `Database`
and under independent `Database` instances. Race each path with ordinary
root-leaf mutations. Cover a real root split and ADR-062 compaction that avoids
a split.

Measure root reads, writes, bytes, precondition misses, coordinator retries,
and latency. Verify values, deleted-key absence, final topology, holder cleanup,
and bounded shutdown.

Until this comparison exists, coordinated root-leaf acquisition is an
architecture correction, not a performance improvement claim.

## 2026-08-18: ADR-061 acceptance matrix

Status: complete; the direct path meets its uncontended one-CAS cost gate and
retains bounded fallback under same-leaf contention.

The 2/8/32-key blind-put, mixed put/delete, and cross-key RMW matrix landed all
30 low-contention operations directly on memory and the modeled GCS/S3
profiles. Every cell used exactly one object write per transaction and no lock.
Near both inline boundaries, all six memory cells had the same result. The
paired 10-key RMW median fell from `116.77 µs` to `44.19 µs`, while the
single-key guardrail moved from `9.34 µs` to `9.48 µs` with overlapping
intervals.

Disjoint transactions from separate databases still contend on the shared leaf
CAS. Every measured operation entered the direct path; short provider-profile
windows landed `29–30/30` directly and used at most `0.07` lock calls per
transaction after bounded clean-CAS retry exhaustion. This is expected fallback,
not an eligibility failure, so the durable benchmark asserts exact one-CAS
behavior only in uncontended cells and records contention coverage separately.

## 2026-08-15: ADR-060 implementation removed

Status: closed; the delayed write-back scheduler was removed and definitive
write-back losses again use the ordinary convergent coordinator retry.

ADR-060's mechanism worked as designed: it moved a losing committed write-back
out of the contention burst, coalesced later retries, converged before graceful
shutdown completed, and avoided the permanent cold-read debt of abandoning
write-back. The durable implementation nevertheless did not reproduce the
prototype's stable aggregate-throughput improvement. Across three interleaved
pairs, aggregate throughput ratios were `0.982`, `0.867`, and `1.401` (median
`0.982`). Write-shape throughput had a positive `1.073` median but ranged from
`0.712` to `1.345`, while `rwMany` had a `0.765` median. Median backend
operations and coordinator retries fell to `0.901` and `0.669`, respectively,
but their individual pairs were also inconsistent. The implementation therefore
demonstrated mechanical coalescing, not a reliable product-level performance
gain.

Retaining that narrow optimization required a database-local scheduler, a
one-time retry ownership transfer, capacity and shutdown protocols, public
quiet/max-age timing controls, and per-member definitive-loss attribution in
the shard coordinator. Those boundaries were necessary to make delayed work
safe; removing only pieces of them would reintroduce dropped-work, repeated
deferral, in-doubt failure, or shutdown races. The ordinary retry path already
provides correctness, physical convergence, and no unbounded fresh-read debt,
so the measured benefit did not justify maintaining the additional protocol.

The implementation and its architecture documentation were cleanly restored to
their pre-ADR-060 state. The earlier rejection of permanently abandoning a
cleanly losing write-back still stands: it caused repeated transaction-record
reads for fresh database instances and prevented reclamation. Pre-existing
per-member in-doubt attribution and the safety improvements from the
review-blind-spots work remain unchanged.

## 2026-08-12: fixed-topology coordinator retry attribution

Status: investigation complete; no engine change retained. The coordinator's
cross-Database cost is retry sleep after leaf-CAS loss, not its resolver evaluation,
local owner queue, or synthetic backend rate limiter. Permanently deferring a
committed background write-back after its first definitive CAS loss improves
the mixed window but is rejected: the resulting holders create unbounded cold
scan work until later mutation or structural quiescing cleans them. A
one-second, per-leaf quiet retry retains most of the gain while retiring the
holders and is ready for a focused design decision.

Reference: `d7635058`. The benchmark seeded one tree per run and mode, reused
that settled topology for each paired cell, alternated pair order, and opened
fresh `Database` instances so coordinators and caches remained independent.
Temporary probes split coordinator time into owner queueing, node load,
resolver evaluation, mutation, and retry sleep; attributed failed rounds by resolver
kind; and measured actual waits inside the synthetic provider limiters. The
probes, fixed-topology harness, and experimental policies were removed after
the runs.

The decomposition used the two affinity endpoints:

```console
cargo run --release -p glassdb-bench-scale --bin perfbench -- \
  --backend memory --delays s3 --delay-scale 0.2 --runs 3 \
  --drain-timeout 90s --output /tmp/p1-coordinator-fixed.json mixed \
  --modes lo,hi --affinities 0,100 --databases 4 \
  --workers-per-shape 8 --duration 2s --max-duration 60s \
  --target-ci 0.1 --split-quiet 10s --split-settle-timeout 60s
```

All 12 cells converged with zero failures and bounded drain. The following are
aggregate worker times over each cell, not wall-clock transaction latency;
ranges cover the three runs.

| Mode / affinity | Failed CAS rounds | Load | Resolver evaluation | Persist | Retry sleep | Retry share of worker time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spread / 0% | `2,558–2,842` | `161–167 s` | `9.5–9.8 s` | `668–680 s` | `616–676 s` | `42–44%` |
| spread / 100% | `0` | `102–112 s` | `6.1–6.7 s` | `473–524 s` | `0` | `0%` |
| hot / 0% | `701–916` | `48–50 s` | `31–41 s` | `213–235 s` | `384–424 s` | `54–57%` |
| hot / 100% | `0` | `36–38 s` | `35–40 s` | `184–192 s` | `0` | `0%` |

Mean local queueing in spread mode remains roughly `9–15 ms` per member at
both endpoints. Hot acquisition queueing is higher at 0% affinity (`55–67 ms`
versus about `43 ms`), but is still much smaller than the service and retry
gap. Actual limiter waits total only tens of milliseconds per complete cell,
never more than roughly `75 ms` across thousands of calls. They are negligible
next to hundreds of model seconds of configured provider latency and engine
retry sleep. A fixed tree therefore preserves the gap and rules out topology
variance, process-local queueing, and rate limiting as its primary cause.

A separate one-run attribution counted resolver members present in a failed
CAS round. Multiple members can share one failed round, so these counts do not
equal the round totals.

| Mode / affinity | Direct | Foreground acquire | Background write-back | Dominant failed work |
| --- | ---: | ---: | ---: | ---: |
| spread / 0% | `508 / 1,368` | `579 / 4,539` | `2,049 / 5,747` | write-back (`65%` of failed members) |
| hot / 0% | `115 / 385` | `1,301 / 3,622` | `64 / 1,103` | acquire (`88%` of failed members) |

Each cell is `failed members / staged members`. The distinction matters:
foreground acquisition must eventually establish ownership, while committed
write-back is only eager publication of an already-authoritative transaction
log.

### Evaluated policies

A process-local post-miss batching window does not solve distributed
contention. A `200 ms` window shifted capacity toward reads and hurt write
shapes without reliably reducing misses. A `10/25/50 ms` sweep gave an initial
signal at `50 ms`, but an alternating confirmation did not reproduce a
coherent write gain. Such a window delays an independent database instance's
next CAS; it does not remove any required backend operation and can move
capacity between shapes. It is rejected together with broad retry-backoff
changes.

The focused throughput variant stopped only a committed write-back after its
first clean `PreconditionMiss`. It did not abandon an unavailable or in-doubt
mutation, change foreground acquisition, or suppress uncontended write-back.
The committed transaction record remains authoritative, so the state remains
correct even though the physical holder is left behind. Three alternating
fixed-topology pairs used:

```console
cargo run --release -p glassdb-bench-scale --bin perfbench -- \
  --backend memory --delays s3 --delay-scale 0.2 --runs 3 \
  --drain-timeout 90s --output /tmp/p1-drop-writeback.json mixed \
  --modes lo,hi --affinities 0 --databases 4 \
  --workers-per-shape 8 --duration 2s --max-duration 60s \
  --target-ci 0.1 --split-quiet 10s --split-settle-timeout 60s
```

All 12 cells converged with zero failures and bounded drain. Ratios below are
three-run medians for variant over control.

| Mode | Aggregate throughput | `rwSingle` | `rwMany` | `rwSingle` p50 | `rwMany` p50 | Coordinator retries / tx | Backend ops / tx |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spread / 0% | `1.108` | `1.151` | `1.191` | `0.891` | `0.964` | `0.849` | `0.997` |
| hot / 0% | `1.040` | `1.018` | `1.034` | `0.852` | `0.778` | `0.882` | `0.980` |

In spread mode, failed write-back membership fell from `1,775–1,918` to
`1,185–1,362`, total failed CAS rounds from `2,775–2,801` to `2,159–2,363`,
and coordinator worker time from roughly `1,519 s` to `1,223 s` in the first
pair. Backend operations per transaction remain nearly flat because cleanup is
deferred rather than erased. Hot mode has little failed write-back work, so its
smaller and noisier response is expected. Per-Database completion remains
reasonably balanced in spread mode; hot mode is uneven under both policies,
with no clear additional capture by the variant.

### Follow-up correctness and read-debt validation

Validation reference: `1eaff5dd`. A temporary deterministic integration test
used two independent `Database` instances and a hooked S3-delay memory backend.
It parked a locked transaction's first post-commit write-back CAS, let the
other instance land a disjoint direct commit on the same leaf, then released
the stale CAS. The clean miss stopped with exactly the original write-back CAS
and the winning direct CAS; no second cleanup CAS was issued. The committed
put and delete remained readable with the expected values. A later same-key
mutation removed that key's holder without removing a disjoint holder from the
same transaction.

An `Unavailable` injected before the write-back CAS landed still produced two
write-back attempts and a fully published leaf. This confirms that restricting
deferral to a clean precondition does not consume the existing in-doubt
reconciliation path. All read-only validation waves completed without errors
or body replays, and issued no writes.

The read cost depends on shape and cache lifetime:

| Read after cleanup loss | Normal write-back | Permanently deferred | Repeated warm access |
| --- | ---: | ---: | ---: |
| Point read of external put, per fresh Database | `1` transaction-record read; p50 `62–71 ms` | `1`; p50 `62–66 ms` | `0` object reads; p50 `19–23 ms` for both |
| Point read of delete, per fresh Database | `0`; p50 `44–48 ms` | `1`; p50 `63–72 ms` | `0`; p50 `20–23 ms` for both |
| Full scan with 8 deferred writers, per fresh Database | `0`; p50 `43–49 ms` | `8`; p50 `214–237 ms` | `0`; p50 `18–25 ms` for both |

The scan experiment left two put keys from each of eight distinct committed
transactions on one leaf and opened 12 fresh Databases. The normal tree issued
zero transaction-record reads; the deferred tree issued exactly `96` (`8` per
database instance). Reopening another 12-instance wave issued the same `96`
again, with p50 `220–239 ms`. Terminal-status caching removes the cost for
repeated reads in one Database, but a new database instance or later cache
eviction pays once per distinct holder. Deferring only puts or holders without a
membership lock avoids the delete-specific point-read penalty, but not this
linear scan amplification.

Read resolution only help-forwards a committed holder logically. It does not
rewrite the leaf. GC also does not finish key write-back: a committed
`locked_by` reference makes the transaction record live, so the current
reverse-check keeps it. Same-key mutation or structural quiescing can remove a
holder; absent either, it may persist indefinitely. The earlier assumption
that ordinary access or GC would converge it was wrong.

### Delayed retry validation

A second temporary variant ended the original write-back coordinator episode
after its first *definitive* CAS loss, then placed the transaction and leaf in a
process-local, per-leaf debounce queue. A one-second model-time quiet interval
reset whenever another write-back on that leaf lost. At expiry, all queued
transactions for the leaf re-entered concurrently through the ordinary
write-back path, so the coordinator could merge them and the retry retained its
existing convergence and in-doubt behavior. Each write-back could be deferred
only once. Shutdown first closed the queue, made later submissions retry inline,
and woke existing quiet workers before draining background operations; it never
waited through the quiet interval.

Three alternating control/variant pairs used the S3 profile, four independent
Databases, 0% affinity, 2,000 keys per collection, a 12% throughput-CI target,
and a three-second split-quiet interval. Every cell converged, reported zero
failures, and drained within its bound. Ratios are variant/control; the median
is the middle of the three paired ratios.

| Metric | Pair ratios | Median |
| --- | --- | ---: |
| Aggregate throughput | `1.079`, `1.117`, `1.036` | `1.079` |
| Aggregate write-shape throughput | `1.074`, `1.140`, `1.008` | `1.074` |
| `rwSingle` throughput | `1.056`, `1.266`, `1.009` | `1.056` |
| `rwMany` throughput | `1.124`, `0.846`, `1.005` | `1.005` |
| Backend operations / transaction | `1.014`, `0.893`, `1.017` | `1.014` |
| Coordinator CAS retries / transaction | `1.064`, `0.901`, `1.212` | `1.064` |

Unlike permanent deferral, the delayed variant pays all cleanup before the
post-shutdown counters are sampled. The small increase in median backend work
and coordinator retries is therefore honest deferred work, not hidden debt;
the timed throughput gain comes from moving that work out of the contention
burst. The per-shape result is mixed, but the total write rate improves in all
three pairs and the read shapes also benefit from less concurrent leaf-CAS
pressure.

A separate fixed three-second contention cell exercised the queue directly.
The four measured Databases enqueued `47` transactions into `35` leaf batches;
the largest batch held four transactions. After one quiet second, 12 newly
opened Databases issued 48 full-collection scans over 24,000 returned keys.
Both immediate and delayed policies made exactly `240` node reads and zero
transaction-record reads. Delayed p50 was `29.6–32.7 ms`, versus `29.7 ms` for
the immediate control. The read debt found under permanent deferral is absent.

Two deterministic write-back tests covered the state transitions. A clean
precondition loss returned one delayed request; its later normal retry
published the writer and removed its holder. An injected `Unavailable` before
the write reached storage did not enter the delay queue: the same coordinator
episode issued a second CAS, published the writer, and removed the holder.
Finally, a one-second contention cell with a two-second drain bound had two
pending leaf batches when shutdown began. Both skipped their remaining quiet
period and the run drained successfully.

The one-second interval is a viable initial policy, not an optimized constant.
The durable shape should remain internal to the transaction algorithm: a
per-Database, per-leaf debounce queue owns delayed scheduling; the key locker
returns an opaque deferred result and performs the later normal write-back; and
engine shutdown closes and flushes the queue before closing background task
admission. A queue entry groups intents by transaction id, and different ids
are submitted together so the existing coordinator performs the actual CAS
coalescing. This preserves independent Database instances and introduces no
cross-instance coordination.

### Conclusion

Stopping forever after the first clean loss remains rejected. The bounded,
coalesced delayed retry satisfies the missing convergence, fresh-read,
in-doubt, and shutdown constraints while retaining a median `7.9%` aggregate
throughput gain in the focused spread comparison. It should proceed through a
focused ADR before durable implementation because queue ownership and shutdown
admission are architectural correctness boundaries, even though the behavior
is narrow. GC-driven key publication is unnecessary for this bottleneck. There
remains no evidence for weakening foreground acquisition, direct commit,
release, or other resolver kinds.

## 2026-08-12: transaction-shape coordinator and cleanup attribution

Status: closed without an engine change. Ordinary data-transaction cleanup is
already backgrounded, its remaining foreground work is negligible, and neither
cross-Database transaction-record read coalescing nor unbounded cross-leaf
write-back parallelism moves throughput reliably. The remaining affinity gap is
inside independent coordinators competing on the same leaf CAS, outside their
resolver evaluations.

Reference: `11d934ac`. Temporary process-wide counters attributed coordinator
submission, resolver evaluation, transaction-status resolution, write-back, retry
release, collection-directory write-back, and collection finalization to the
four mixed-workload shapes. A corrected overlap counter covered remote status
reads across all `Database` instances. All probes and experimental switches
were removed: their atomics and global maps perturb scheduling and are not a
production metrics interface.

The primary run used the same corrected synthetic S3 profile and endpoints as
the preceding routing investigation:

```console
cargo run --release -p glassdb-bench-scale --bin perfbench -- \
  --backend memory --delays s3 --delay-scale 0.2 --runs 3 \
  --drain-timeout 90s --output /tmp/p1-phase-global.json mixed \
  --modes lo,hi --affinities 0,100 --databases 4 \
  --workers-per-shape 8 --duration 2s --max-duration 60s \
  --target-ci 0.1 --split-quiet 10s --split-settle-timeout 60s
```

All 12 cells completed with zero failures, bounded shutdown, and every shape at
the 10% throughput-CI target. Spread setup completed `104–124` splits and hot
setup completed none. Instrumented throughput is deliberately not a new
baseline.

### Shape and phase attribution

The table contains three-run medians in model milliseconds. Submission and
resolver evaluation times are means within a cell and are not additive
transaction latency: workers, coordinator members, and background cleanup
overlap. `rwMany` write-back is the duration of one background pass; it submits
once per touched leaf. Remote status rates use all four shapes as the
transaction denominator.

| Mode / affinity | `rwSingle` direct submit / resolver evaluation | `rwMany` acquire submit / resolver evaluation | `rwMany` background write-back | Foreground post-commit | Remote status calls / body misses per tx | Same-TID remote overlap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| hot / 0% | `801 / 1.36 ms` | `434 / 7.92 ms` | `270 ms` | `<0.015 ms` | `1.163 / 0.423` | `42.4%` |
| hot / 100% | `124 / 0.018 ms` | `139 / 8.49 ms` | `176 ms` | `<0.015 ms` | `0.0126 / 0.0004` | negligible volume |
| spread / 0% | `313 / 0.075 ms` | `150 / 0.123 ms` | `2,085 ms` | `<0.015 ms` | `0.234 / 0.215` | `7.8%` |
| spread / 100% | `77.6 / 0.026 ms` | `104 / 0.021 ms` | `678 ms` | `<0.015 ms` | `0.068 / 0.050` | `27.0%` |

The ordinary data path has no collection changes, so collection-directory
write-back and `finish_committed` perform only local empty-work bookkeeping.
Their combined measured cost is under `0.015 ms`. Key write-back is already a
shutdown-drained `Background::spawn_waited` task; "move write-back off the
foreground path" is therefore not an available optimization.

Resolver work also does not explain submission time. At the hot endpoints the
`rwMany` resolver evaluation remains roughly `8 ms` while submission changes by
`3.1x`; direct-commit resolver evaluation work is almost zero while submission
changes by `6.5x`. The missing time is after local admission and outside policy
resolution: independent per-Database owners race the same object CAS, reload,
and back off. This agrees with the earlier per-leaf miss probe and zero CAS
retries at 100% affinity.

### Rejected candidates

Three temporary variants bounded the two proposed fixes. Every run converged
without failures or shutdown timeout.

- Suppressing measured key write-back was not a viable simplification. It
  removes cleanup CAS work but leaves committed holders for readers and later
  acquires to resolve. The three-run aggregate median moved only `+3%` at the
  spread 0% endpoint and regressed about `9%` at hot 0%; read shapes lost the
  benefit of prompt publication. This is a trade between writes and subsequent
  reads, not eliminated work.
- Running one transaction's independent write-back leaves concurrently cut the
  spread `rwMany` cleanup pass to `0.26–0.31x`, backend work to `0.91–0.97x`,
  and transaction-status body misses to `0.93–0.98x`. In three interleaved
  spread/0% comparisons, however, aggregate throughput ratios were `1.36`,
  `0.81`, and `0.92`. The winning pair had the same 116-leaf setup; the losing
  pairs also exposed the known settled-tree-count variance. Unbounded cleanup
  parallelism creates a larger CAS burst and has no stable throughput result,
  so the temporary change is rejected.
- A temporary backend-response singleflight coalesced only concurrent `_t`
  reads with the same operation and conditional revision. Each `Database` still
  installed the reply in its own cache and timeline, avoiding a fake shared
  observation. Hot/0% has real opportunity—`38–40%` of remote status reads in
  the interleaved controls overlapped the same transaction—but aggregate
  throughput ratios were `1.06`, `0.90`, and `1.01` (median `+0.8%`), while
  `rwMany` ratios were `0.98`, `0.97`, and `0.92`. Physical reads per
  transaction were mixed as the workload state changed. Besides not producing
  a stable gain, process-local coalescing would optimize colocated benchmark
  database instances rather than the distributed case the affinity sweep
  represents.

No status singleflight, cleanup suppression, unbounded write-back concurrency,
or backoff change is justified. A follow-up should hold the settled tree fixed
between paired variants and split the coordinator's time outside resolver
evaluation among local owner queueing, backend mutation/rate limiting, and retry
sleep. Any proposed protocol fix should reduce required leaf-CAS work for
independent database instances, rather than rely on sharing process-local state.

## 2026-08-11: ADR-050 resolved-handle routing

Status: closed without an engine change. Resolved data access does not repeat
collection lookup, and neither duplicate tree descent nor the pre-commit lock
interval explains the cross-Database affinity gap.

Reference: `3f70a759`. Temporary process-wide counters timed point routing,
lock grouping, validation fallback, coordinator submission/load, and the
locked-validation-to-log-commit interval. The role-aware backend wrapper and
decoded-cache counters were bracketed before shutdown. All probes were removed
after the experiment because their atomics perturb scheduling and their
process-wide shape is not a useful production interface.

The primary run used the calibrated synthetic S3 profile:

```console
cargo run --release -p glassdb-bench-scale --bin perfbench -- \
  --backend memory --delays s3 --delay-scale 0.2 --runs 3 \
  --drain-timeout 90s --output /tmp/adr050-routing-probe.json mixed \
  --modes lo,hi --affinities 0,100 --databases 4 \
  --workers-per-shape 8 --duration 2s --max-duration 60s \
  --target-ci 0.1 --split-quiet 10s --split-settle-timeout 60s
```

All 12 cells completed with zero failures, bounded drain, and every shape at
the 10% throughput-CI target. Spread setup completed `107–124` splits and hot
setup completed none. Measurement performed no structural-log reads or writes;
one `_s/` recovery list per newly opened Database can race the measurement
bracket and is not a split.

### Physical operation traces

Temporary `RecordingBackend` tests exercised cold and warm read-only
single/multi transactions, direct single-RMW, and locked multi-RMW on both a
single-root collection and a split tree.

- A cold small-tree read loads `_r`, its external transaction value, and then
  conditionally validates `_r`. The warm equivalent performs only the expected
  terminal `_r` validation.
- A cold split-tree read enters at `_r`, loads the owning `_n` leaf and external
  value, and validates that leaf. Once `_r` and the leaf are cached, the warm
  read does not physically re-descend from `_r`.
- A multi-read loads only an as-yet-uncached second leaf and validates each
  touched leaf. A direct RMW issues the owning-leaf CAS. A locked multi-RMW
  issues one validation/CAS sequence per touched leaf and creates one
  transaction record.
- No resolved operation reads `_i`. The existing permanent regression test
  continues to enforce that contract.

Two of the three long `lo/0%` cells each recorded one zero-byte `_i` read among
thousands of transactions. A focused path probe reproduced it only after a
long cell: it targets an absent collection ID. Static call-chain
review distinguishes it from data routing (`TreeRouter` has no
`CollectionStore`): this is delayed background lifecycle/GC reclamation of an
unreachable prepared collection, not logical-path revalidation. Its cost is
negligible and belongs to background lifecycle cleanup, not foreground routing.

### Phase attribution

The following are three-run medians. Throughput is included only to show that
the instrumented run reproduced the affinity effect; probe atomics make it
unsuitable as a new baseline. Times are model milliseconds per completed phase,
not additive transaction latency because phases overlap across workers.

| Mode / affinity | Aggregate tx/s (range) | Route cache hit | Lock grouping | Coordinator submission | Coordinator load hit | Locks to validation | Validation to log commit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| hot / 0% | `61.1` (`60.2–63.9`) | `98.0%` | `0.58 ms` | `448 ms` | `86.7%` | `0.11 ms` | `60.3 ms` |
| hot / 100% | `153.4` (`153.0–154.7`) | `99.9%` | `0.06 ms` | `134 ms` | `100%` | `0.14 ms` | `61.1 ms` |
| spread / 0% | `194.5` (`175.8–226.0`) | `97.1%` | `0.75 ms` | `194 ms` | `68.7%` | `6.85 ms` | `61.4 ms` |
| spread / 100% | `342.8` (`336.9–348.7`) | `99.3%` | `0.17 ms` | `89.3 ms` | `100%` | `1.74 ms` | `59.8 ms` |

Lock grouping remains below one millisecond in every cell. Point-route cache
hit rate is at least 97%; moreover, mean point-route time in spread mode moves
slightly in the wrong direction for the hypothesis (`1.96 ms` at 0% versus
`2.39 ms` at 100%). The much larger route-call and L1-read volume at 0% is
downstream re-resolution driven by cross-instance protocol work, not two
physical loads inside one ADR-050 descent.

The post-lock interval also rejects shortening lock lifetime as this fix.
Validation-to-transaction-record commit is essentially invariant at `60–61 ms`;
locks-to-validation is tiny except for a still-secondary `6.85 ms` spread/0%
mean. Coordinator submission remains the differentiator: `3.3x` slower at the
hot endpoint and `2.2x` slower at the spread endpoint, while coordinator load
latency itself moves only from about `12–15 ms` to `12–14 ms`. The missing time
therefore remains CAS ownership, member scheduling, backoff, and any resolution
performed within those rounds.

No redundant physical node read was found, so this investigation produces no
durable routing optimization. The next locked-path investigation should split
coordinator submission and post-commit foreground work by transaction shape;
aggregate role counts alone cannot choose between foreign-status deduplication
and deferred cleanup because adaptive mixed cells complete different shape
mixtures at different affinities.

## 2026-08-03: Simulated-time calibration and cross-Database attribution

Status: benchmark timing correction implemented; corrected affinity curves and
the production-timescale canonical baseline rerun are complete.

Reference: `14de11e8`, after `mixbench` and `rtbench` were consolidated into
`perfbench`. The investigation asks whether the new affinity workload measures
steady-state cross-Database costs faithfully and which foreground phase causes
the remaining locked-path gap.

### Timing calibration

`Bench` converts compressed wall time back into a simulated production-time
domain, but the original `0.02` profile compressed only backend delays and rate
limits. The engine retained its production 200 ms to 5 s coordination retry
schedule. A single 200 ms retry was consequently reported as 10 seconds.

Temporary CLI overrides applied the same compression to `RetryConfig`. In the
spread, 0%-affinity endpoint this changed `rwSingle` from `1.77` to `14.51`
transactions/s and `rwMany` from `0.79` to `6.29`; their p90 fell from
`11.9/23.8 s` to `0.88/1.92 s`. Aggregate throughput moved only from `65.85` to
`74.62` transactions/s because the concurrently running reads dominate the
total and faster writes consume some of the same backend capacity. CAS retries
rose from `0.021` to `0.696` per transaction: the unscaled sleep was suppressing
work, not resolving contention efficiently. The hot 0%-affinity aggregate rose
from about `17.2` to `28.4` transactions/s.

Scaling retry timing alone was insufficient. S3-profile reads average 22 ms;
at `0.02` their requested sleep is about 0.44 ms, below the practical Tokio
timer granularity. Three-run hot-mode calibration sweeps used proportional
retry intervals and no real S3:

| Delay scale | Retry initial / max | 0% affinity tx/s | 100% affinity tx/s |
| ---: | ---: | ---: | ---: |
| `0.02` | `4 / 100 ms` | `28.4` | `69.4` |
| `0.05` | `10 / 250 ms` | `43.5` | `110.3` |
| `0.10` | `20 / 500 ms` | `49.6` | `136.4` |
| `0.20` | `40 / 1000 ms` | `65.1` | `149.6` |
| `0.50` | `100 / 2500 ms` | `51.6` | `169.9` |
| `1.00` | `200 / 5000 ms` | `71.4` | `169.6` |

All cells completed without failures. These are calibration runs with different
fixed windows, not reference-comparison results. The isolated 100%-affinity
case converges monotonically and `0.5` matches uncompressed throughput. The
0%-affinity case has a much noisier long tail; its `0.5` point is not monotonic.
At `0.2`, however, both aggregate rates are within `9–12%` of the uncompressed
medians, total operations/transaction are within `4–7%`, and individual backend
sleeps are several milliseconds. It is the smallest practical scale supported
by this calibration. `0.5` or uncompressed runs remain the confirmation tier
for a contentious decision.

The benchmark now defaults to `0.2` for simulated backends. ADR-058 replaced
the temporary per-builder correction with one immutable process-wide
model-time speedup. Nominal backend latency and rate limits, SDK and engine
retries, protocol-liveness timing, deadlock budgets, and background cadence now
advance together. Reported latency and throughput use that model time;
measurement windows, settlement quiet periods, cooldowns, and drain deadlines
remain real wall time. A historical reference comparison whose older binary
lacks process-wide model time must use `delay-scale=1`; the harness rejects an
accelerated comparison with mismatched timing models.

The first corrected sweep also showed why the settlement window cannot remain
at two seconds. Identical 5,000-key spread cells reported 108 and 56 completed
splits: a long in-flight split left the counter unchanged long enough for a
false success. Three calibration cells with a ten-second quiet interval each
settled at 116 completed splits after `34.4–36.2 s`. The default is now ten
seconds for local and real-provider runs; the signal remains only the completed
counter, with no topology-specific expected count.

### Foreground attribution

Temporary counters, removed after the experiment, bracketed holder waiting and
the shard coordinator's submission, load, resolution, store, and backoff
phases. The existing role-aware backend wrapper separated node and
transaction-record traffic. Four Databases ran every shape with eight workers per
shape; setup completed its split cascade before measurement.

With corrected `0.02` retry timing, the backend attribution was:

| Mode / affinity | Aggregate tx/s | Node ops/tx | Transaction-record reads/tx |
| --- | ---: | ---: | ---: |
| spread / 0% | `74.6` | `5.58` | `0.310` |
| spread / 100% | `128.5` | `3.57` | `0.039` |
| hot / 0% | `28.4` | `1.77` | `0.458` |
| hot / 100% | `69.4` | `0.57` | `0.049` |

The uncompressed hot calibration confirms the phase shape. At 0% affinity,
coordinator submission wait is `302 ms/transaction`, versus `118 ms` at 100%;
load/store add `6.4/34.3 ms`, versus `2.7/15.0 ms`. Resolution itself is only
`5.4` versus `3.5 ms`. Explicit holder waiting moves in the opposite direction:
`20.3 ms/transaction` at 0%, versus `35.6 ms` at 100%.

At 100% affinity, all traffic for one collection passes through one Database's
cache and shard coordinator. It can batch local submissions into fewer CAS
rounds and already knows the status of its own transactions. At 0%, the same
logical collection load is distributed across independent coordinators. They
cannot merge across processes, issue competing node CASes, reload losers, and
read foreign transaction records. The dominant cost is therefore cross-instance
node arbitration and lost local batching; foreign status resolution is a
secondary cost. It is not a holder-polling delay.

The benchmark now retains the already-public coordinator and direct-path
counters in each mixed cell's `aggregateProtocol` object. A three-run hot sweep
shows why complete affinity is qualitatively different:

| Affinity | Aggregate tx/s | Backend ops/tx | Coordinator rounds/tx | Members/round | CAS retries/tx | Direct land rate |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `0%` | `62.0` | `2.08` | `0.497` | `1.74` | `0.111` | `35.3%` |
| `25%` | `59.5` | `2.11` | `0.494` | `1.82` | `0.117` | `33.8%` |
| `50%` | `53.1` | `1.95` | `0.457` | `1.98` | `0.108` | `28.7%` |
| `75%` | `57.0` | `2.07` | `0.532` | `2.09` | `0.124` | `29.8%` |
| `100%` | `161.6` | `0.81` | `0.274` | `3.27` | `0` | `17.4%` |

The 100% endpoint wins despite landing a smaller fraction of direct candidates.
One coordinator batches almost twice as many members per round, needs about half
as many rounds per transaction, and never loses a leaf CAS to another
Database. At every partial-affinity point, foreign writers preserve the CAS
retry rate; extra local traffic increases members per round gradually but cannot
produce the endpoint's single-owner behavior.

The spread endpoint rerun has noisier absolute throughput (`181.6` versus
`339.3` transactions/s, compared with `227.2/340.5` in the full curve), but
isolates the other mechanism. Members/round barely moves from `1.06` to `1.13`,
while CAS retries fall from `0.414` per transaction to zero and backend work
falls from `5.14` to `4.21` operations/transaction. With keys distributed
across many leaves there is little local batching opportunity; independent
Databases instead collide on the same multi-key leaf even when their logical
keys differ. v0.1.0's one-object-per-key representation did not have this
cross-key CAS domain, although it paid much more backend work elsewhere.

### Earlier-split screen

A temporary benchmark-only override lowered the ordinary 256-entry leaf cap,
with every setup and measurement Database configured identically. It was
removed after the screen. One 0%-affinity spread cell at each lower cap gives:

| Leaf cap | Setup splits | Settle wall time | Aggregate tx/s | Backend ops/tx | CAS retries/tx | rwSingle tx/s | rwMany tx/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `256` | `116–128` | `33.4–38.4 s` | `178.6–226.5` | `4.89–5.18` | `0.403–0.438` | `20.1–28.3` | `10.3–13.5` |
| `128` | `236` | `59.6 s` | `198.7` | `6.06` | `0.479` | `27.2` | `14.0` |
| `64` | `508` | `115.4 s` | `271.8` | `3.30` | `0.084` | `25.2` | `4.59` |

The 128-entry cap approximately doubles structural work without moving any
steady-state signal outside the default run-to-run range; it does not lower CAS
retries. At 64 entries, CAS contention and single-read latency improve, but the
multi-key write rate loses more than half and setup performs roughly four times
as many splits. The cell then runs longer for `rwMany` to reach its sample
target, so fast reads make the aggregate throughput and operations/transaction
look better; those aggregate values do not represent an unchanged completed
transaction mix.

A 100%-affinity 64-entry control has zero CAS retries and improves `rwSingle`
from `95–98` to `113` transactions/s and `rwMany` from `34–35` to `37`, but
reduces `roMulti` from `44–45` to `33.6`. This confirms a genuine parallelism
versus routing/fan-out trade-off, not a universally better tree shape. Lowering
the global/default threshold is therefore rejected. A future split response
would need to be demand-driven by sustained cross-instance CAS contention,
bounded above a leaf-size floor, and evaluated separately for single- and
multi-key shapes.

### Per-leaf CAS-miss concentration

A final temporary benchmark probe at `7b87b91a` tested whether that
demand-driven response could target a small set of unusually contentious
leaves. A `HookBackend` counted conditional node-write attempts and
precondition failures by object path only during the measured interval. For
each path it also found the maximum failures in a sliding 30-second model-time
window. The probe was removed after the experiment; these results are not
absolute throughput measurements because the callback itself adds work.

Three S3-profile spread runs used `delay-scale=0.2`, four Databases, eight
workers per shape, and the normal 256-entry leaf cap. The `100%`-affinity cells
are controls for false positives:

| Run / affinity | Active paths | Paths with misses | Node misses / coordinator retries | Busiest-quarter miss share | Paths with at least 16 misses / captured misses |
| --- | ---: | ---: | ---: | ---: | ---: |
| `1 / 0%` | `114` | `114` | `2894 / 2885` | `38.4%` | `71.1% / 83.5%` |
| `2 / 0%` | `110` | `110` | `2690 / 2681` | `37.4%` | `83.6% / 91.7%` |
| `3 / 0%` | `120` | `120` | `2852 / 2842` | `37.4%` | `81.7% / 90.4%` |
| `1 / 100%` | `120` | `0` | `0 / 0` | `0%` | `0% / 0%` |
| `2 / 100%` | `125` | `0` | `0 / 0` | `0%` | `0% / 0%` |
| `3 / 100%` | `124` | `0` | `0 / 0` | `0%` | `0% / 0%` |

All shapes converged, every cell had zero failures and zero measured splits,
and setup reached the ten-second quiet period. The small excess of observed
node failures over coordinator retries is consistent with failed direct-path
CASes, which use the same node objects but are outside the coordinator counter.
At thresholds of four and eight failures per 30 seconds, effectively every
0%-affinity path qualifies and captures effectively every miss.

The signal is broad, not concentrated. The busiest quarter of paths is the
best possible subset of that size, yet it captures only `37–38%` of misses.
Therefore no threshold can select at most `25%` of paths while capturing at
least `50%` of the observed contention. Splitting enough leaves to address the
signal would approximate the rejected global-cap change, including its extra
structural work and multi-key fan-out cost. A CAS-miss-driven split hint is
rejected for this workload; the remaining cross-Database gap is an ownership
and coordination problem rather than a localized leaf-capacity problem.

### Rejected retry shortcuts

A spread-mode sweep shortened the initial retry from 16 ms down to zero in the
compressed domain. Zero backoff improved `rwSingle` from `14.5` to `18.1`
transactions/s and `rwMany` from `6.29` to `7.42`, but raised node operations
from `5.58` to `6.33` per transaction; aggregate throughput improved only
`3.4%`. An immediate first retry followed by normal backoff produced similar
spread throughput, but reduced hot `rwMany` throughput by about `9%` and raised
its p90 from `7.0` to `10.4 s`. Restricting the shortcut to locally singleton
rounds still reduced hot `rwMany` by about `10%` and left p90 at `8.6 s`:
singleton local membership does not imply low distributed contention.

Proportionally shortening the five-second suspected-deadlock timeout at
`delay-scale=0.5` changed aggregate throughput by only about `3%` and did not
repair the cross-instance gap. No production retry or deadlock-timing change is
supported by these experiments.

### Corrected affinity curves

The first decision-grade sweep uses the corrected `0.2` S3 profile, automatic
`5x` retry-time scaling, three runs, all five affinities, both contention modes,
four Databases, and eight workers per shape. Every one of the 30 cells and all
four shapes converges to a 10% throughput-CI target with zero failures.

Spread setup takes `34.7–39.5 s` and completes `110–126` splits; hot setup
completes no splits and waits the full ten-second quiet window. Split-count
variation is caused by background splits racing the sequential seed batches.
It does not consistently explain throughput: all three 75%-affinity spread
cells complete 124 splits with nearly identical aggregate rates, while the
100%-affinity cells remain within 3% despite completing 116, 126, and 116
splits.

Three-run medians are:

| Mode / affinity | Aggregate tx/s | rwSingle | rwMany | roSingle | roMulti | Backend ops/tx |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| hot / 0% | `62.5` | `5.28` | `3.80` | `33.6` | `19.7` | `2.04` |
| hot / 25% | `57.0` | `4.79` | `3.64` | `31.5` | `17.1` | `2.00` |
| hot / 50% | `50.1` | `4.72` | `4.04` | `28.1` | `14.5` | `2.10` |
| hot / 75% | `53.9` | `4.15` | `3.83` | `28.3` | `15.6` | `1.88` |
| hot / 100% | `159.2` | `7.87` | `5.21` | `102.4` | `43.7` | `0.82` |
| spread / 0% | `227.2` | `30.0` | `11.2` | `157.4` | `26.9` | `4.85` |
| spread / 25% | `224.4` | `29.4` | `11.8` | `158.8` | `24.8` | `4.65` |
| spread / 50% | `187.8` | `26.7` | `11.3` | `128.5` | `21.3` | `4.72` |
| spread / 75% | `263.1` | `45.8` | `17.6` | `169.0` | `27.9` | `4.61` |
| spread / 100% | `340.5` | `97.0` | `35.3` | `166.2` | `44.9` | `4.28` |

The curve is not linear. Hot 25–75% affinity is no better than uniform access;
only complete isolation removes foreign status reads and cross-coordinator CAS
competition. Rare foreign operations retain most of the distributed
coordination cost without providing enough local traffic for the foreign
Database to batch effectively. Spread traffic begins benefiting at 75%, but
the 0% and 50% cells are noisy and the decisive change is again 100%.

At 100%, hot aggregate throughput is `2.55x` the 0% median and backend work
falls to `0.40x`. Spread throughput is `1.50x` and backend work `0.88x`.
Transaction-body replay rates do not explain the cliff: hot medians remain
`0.24–0.30` replays/transaction across the curve. The extra work is below that
counter, in shard-coordinator rounds, CAS misses, reloads, and transaction-record
resolution identified by the phase probe.

### Production-timescale v0.1.0 comparison

A final three-run comparison used `delay-scale=1`, five deterministic
efficiency samples, and three-second contention cells:

```console
BASE=v0.1.0 LABEL_A=v010 LABEL_B=current DELAY_SCALE=1 NUM_RUNS=3 \
  CONTENTION_DURATION=3s COUNT=5 DRAIN_TIMEOUT=90s \
  hack/perf/compare_refs.sh --summary
```

The current and v0.1.0 binaries therefore use their unmodified production
retry intervals and backend-delay ratios. Contention p50 has a `2.16`
geomean ratio, `2.01` median, and `0.92–5.19` range; p90 has a `1.77`
geomean, `2.11` median, and `0.41–4.39` range. These closely reproduce the
previous compressed comparison's `2.00/1.78` p50/p90 geomeans. Simulated-time
distortion did not create the focused latency regression.

The one-key cell needs a narrower interpretation, however. v0.1.0 completes
`54–58` transactions in each nominal three-second run and current completes
`56–57`; current throughput is `17.4–17.8` transactions/s. Current p50 is
`259–266 ms`, versus `51–56 ms` on v0.1.0, because each committed transaction
incurs a median of about `3.18` replays and `4.18` direct candidates.
Five contending workers keep the serialized key busy, so the extra replay
latency does not reduce its aggregate completion rate. The remaining one-key
issue is latency and redundant foreground work, not lost system throughput.

The deterministic efficiency score improves from `403.04` to `97.48` cost per
transaction, a `0.242` ratio. `batchRead10`, `batchWrite100`, and `multiRMW10`
cost ratios are `0.183`, `0.011`, and `0.228`; `singleRMW` is at parity
(`0.982`). `readRepeat` is the only weighted-cost increase at `1.811`, but it
does not add a physical call: the same request moved from v0.1.0's metadata
class to the current object-read class and receives the harness's larger
weight. The aggregate operation-count geomean is `0.18`, confirming that
current does much less backend work than v0.1.0 in these deterministic cases.

This historical comparison cannot run `perfbench mixed`: v0.1.0 predates its
workload schema, split-settlement guard, and result envelope. Porting only the
driver would still leave the old engine without an equivalent completed-split
signal. The retired rw9010 result must therefore not be used as a baseline for
the affinity curve; it combined a different collection layout with unsettled
splitting. The corrected curve is currently an absolute characterization of
the current engine, not a cross-version throughput ratio.

### Current conclusion

The original `0.02` absolute throughput and tail numbers are not
decision-grade. They amplify engine retries by 50 and quantize backend sleeps.
The corrected affinity effect is nevertheless real: it survives the
uncompressed control and is explained by per-instance batching/cache boundaries.
Partial affinity does not gradually recover the cost; complete collection
ownership is qualitatively different.

The production-timescale baseline also separates two signals that were
previously conflated. Current one-key throughput is already at v0.1.0 parity
despite its roughly five-times-higher p50, while deterministic backend work is
substantially lower. The next investigation should therefore target the
current engine's cross-instance shard-CAS rounds, not the `readRepeat`
classification or the retired rw9010 throughput number.

The coordinator counters establish cross-instance leaf false sharing, but
neither a global nor a demand-driven structural change is supported. The
global-cap screen trades lower contention for much more structural work and
worse multi-key fan-out. The per-leaf probe finds no small hot subset: misses
cover every active leaf, and the busiest quarter captures only `37–38%` of them.
Addressing this gap requires reducing cross-Database ownership and coordination
cost rather than interpreting widespread CAS misses as local split pressure.

## 2026-07-29: Inline admission and structural amplification

Status: locked-publication simplification implemented by
[ADR-054](../../docs/adr/054-reserve-inline-publication-for-logless-commits.md);
inline-pressure splitting implemented and validated by
[ADR-056](../../docs/adr/056-demand-driven-inline-pressure-splits.md); budget
tuning completed by the [inline-policy sweep](#inline-policy-sweep) below.

Reference: `5c3e5ac6`, after ADR-053. The goal is to isolate ADR-051's
provisional inline budgets from the later contention fix.

### Initial sweep

A temporary role-counting backend wrapper, removed after the experiment,
distinguishes node, transaction-record, and structural-log operations and bytes.
Three runs sweep no inlining, the then-current 1 KiB / 64 KiB policy, 4 KiB and
16 KiB aggregate budgets, and selected per-value and encoded-object limits.
The workloads cover serial and dense-leaf RMW, batch write, cold and warm read,
cache pressure, and foreground versus background split work under the S3, GCS,
and memory profiles. Every run completes without transaction failures.

#### Direct-path benefit

- On a serial S3-profile RMW, the then-current policy reduces median latency
  from `614` to `177 ms/transaction` for 128 B values and from `627` to
  `192 ms/transaction` for 1 KiB values. A cold inline read uses one node
  operation instead of a node plus transaction-record read; a warm read gains
  little once the transaction record is cached.
- The GCS-profile latency gain is smaller but the operation saving remains:
  median latency falls from `1367` to `1017 ms/transaction` at 128 B and from
  `1176` to `1052 ms/transaction` at 1 KiB.
- Raising the per-value limit makes a serial 4 KiB S3-profile RMW land directly
  and reduces median latency from `525` to `183 ms/transaction`. This does not
  establish that dense leaves should carry 4 KiB inline values, where every CAS
  would rewrite them.

#### Dense-leaf mixed regime

- A locked 128-key batch transaction performs the same number of backend
  operations with or without inlining. At 1 KiB, however, median node-write
  volume rises from `11.26` to `118.24 KiB/transaction`: write-back adds a
  cached copy of values already durable in the transaction record.
- After that batch, the then-current policy lands only `50%` of 1 KiB single-key
  RMWs directly. Median latency remains roughly flat (`457` versus
  `451 ms/transaction`) and operations fall only from `2.48` to `2.38`, while
  node-write volume rises from `4.84` to `95.54 KiB/transaction`.
- Smaller aggregate budgets are worse, not safer. The 4 KiB and 16 KiB policies
  land `3.1%` and `12.5%` of 1 KiB direct candidates, respectively, but increase
  median S3-profile RMW latency to `667` and `626 ms/transaction` and operations
  to `3.63` and `3.42`.
- With 900 keys split across five leaves, the then-current policy lands exactly
  `320/900` 1 KiB candidates: 64 values per leaf, the 64 KiB budget's capacity.
  Compared with no inlining, median mutation work rises from `2.55` to
  `3.45` operations/transaction, node-write volume from `7.89` to
  `108.74 KiB/transaction`, and memory-profile latency by `33%`. At 128 B the
  same leaves have enough budget for every value; direct land rate is `100%`
  and latency improves by `30%`, although node-write bytes still rise by
  `3.9x`.

The aggregate budget is sticky and first-come. Locked write-backs consume it
even though their transaction records remain authoritative; later direct
commits that require inline storage fall back to locking. Existing inline
payloads must be preserved because a direct writer may have no transaction
record, so every later leaf CAS continues to rewrite those bytes. This partial
coverage can therefore cost more than either full direct coverage or no
inlining.

#### Split attribution

Across three waves of 900 inserts, both policies produce exactly five split
candidates, four completed splits, zero deferrals, and 13 structural-log writes.
Inlining increases foreground node-write bytes by `4.1x` at 128 B and `6.0x` at
1 KiB, and background split node-write bytes by `4.6x` and `5.7x`,
respectively. Inline leaf growth alone therefore does not explain the earlier
`3.8–8.1x` increase in structural-log operation counts, although it clearly
amplifies the bytes moved by each structural operation.

### Write-back suppression and split proxy

A second three-run experiment uses 128 interleaved, existing 1 KiB keys on one
leaf. One locked transaction updates the 64 even keys, then two single-key RMW
passes update the 64 odd and 64 even keys. It compares current behavior with a
temporary variant that suppresses only new locked write-back inlining, while
preserving existing inline states and direct publication. A 64-entry leaf split
threshold is an upper-bound proxy for reacting to inline pressure; it is not a
proposed global default.

- Suppressing write-back inlining reduces the locked batch's node-write volume
  from `73.8` to `9.6 KiB` while retaining the same transaction-record write and
  two node writes. A cold scan adds one `65.7 KiB` transaction-record read, because
  every key names the same locked transaction; median scan latency is
  effectively unchanged in both profiles.
- With the normal 256-entry split threshold, current behavior lands `0/64`
  direct commits on the odd keys and `64/64` on the already-inline even keys.
  Suppressing write-back inlining reverses the result: `64/64`, then `0/64`.
  Total direct capacity does not change; the policy only chooses which keys
  receive it.
- The 64-entry split proxy performs one split and three structural-log writes,
  after which both passes land `64/64` direct commits. Combined median RMW
  latency falls from `570` to `265 ms` in the S3 profile and from `2211` to
  `1435 ms` in GCS. It also makes the locked batch span two leaves: node writes
  rise from two to four and median batch latency rises from `7.2` to `9.8 ms`
  in S3 and from `6.9` to `11.4 ms` in GCS.

As secondary guardrails, five deterministic autoresearch runs move the median
score from `99.72` to `97.36` with write-back inlining suppressed; the
`batchWrite100` median falls from `8.32` to `5.94 ms/transaction`, although the
overall score ranges overlap. Three short paired 128 B `lo/shared` mixbench
runs remain at parity: aggregate-throughput median ratio `0.99`, total backend
operations/transaction ratio `0.99`, and zero failures.

The implemented ADR-054 comparison against `ed590a8c` confirms the deterministic
write benefit: `batchWrite100` cost and operations/transaction both fall to
`0.941`, with the overall score at `0.987`. Its broader adaptive mixbench sweep
also exposes a workload not covered by the original `lo/shared` guardrail. In
`hi/per-shape`, `rwMany` throughput falls to `0.377` and p90 rises from
`0.988 s` to `13.762 s`, while object reads/transaction rise from `1.327` to
`1.764`. The same cell's read-only shapes become over `6x` faster and the other
mixed cells are mostly flat or better, so this is not a uniform slowdown.
The result is consistent with smaller leaf transfers helping cached reads while
cross-instance external-value resolution adds transaction-record lookups and a
long tail to contended multi-key mutations. That attribution needs a repeated,
phase-level run before changing policy.

### Multi-RMW tail follow-up

Status: closed as non-reproducible; the measured representation trade-off
supports ADR-054 and does not justify a tail-specific engine change.

The follow-up first isolates ADR-054 by comparing its accepted parent
`f618e738` with implementation `7bc6fb01`. Three alternating S3-profile
`hi/per-shape` pairs use eight workers per shape, four `Database` instances per
shape, eight hot keys, a 10% throughput-CI target, and a 30-second cap. Every
shape converges with zero failures.

- `rwMany` throughput ratios are `1.459`, `1.062`, and `1.473`.
- p50 ratios are `0.998`, `0.995`, and `1.014`; p90 ratios are `0.988`,
  `1.009`, and `0.926`.
- Object-read ratios are `0.923`, `1.021`, and `0.968`; object-write ratios are
  `0.967`, `0.997`, and `0.981`.

The original broad comparison (`ed590a8c` to `7bc6fb01`) is also repeated with
the same settings. Its throughput ratios are `0.961`, `1.593`, and `1.390`,
while p90 ratios are `0.984`, `1.022`, and `1.012`. Neither comparison
reproduces the prior `0.377x` throughput and `13.9x` p90 result. That result was
a one-run outlier, not evidence that ADR-054 regressed multi-RMW.

Temporary instrumentation, applied identically to the isolated refs, wraps
each benchmark Database with role- and byte-aware backend counters and brackets
the measured foreground separately from shutdown. It also records decoded L1
hits and misses. The wrapper perturbs scheduling, so its timing is not used;
the operation and byte deltas are stable and all runs still converge without
failures.

For `rwMany` in the cross-instance `per-shape` topology:

- transaction-record body reads rise by only `11.3–14.8 B/transaction`; physical
  transaction-record calls are too variable to distinguish because unchanged
  conditional reads transfer no body;
- L1 misses rise by `0.12–0.39/transaction`;
- node reads fall by `57–81 B/transaction`; and
- node writes fall by `2.14–2.15 KiB/transaction`.

The shared-Database topology makes the added transaction-record body transfer
almost disappear (`0.071–0.079 B/transaction` across the whole mixed cell),
confirming that the decoded cache absorbs repeated resolution when workers
share it. Cross-instance caches cannot share that entry, but their
extra body transfer remains much smaller than the leaf bytes no longer
rewritten. Shutdown attribution is zero for every per-shape run and negligible
in the shared runs, so this is a foreground representation trade-off rather than
deferred cleanup.

### Demand-driven split validation

A focused scenario in the existing `rtbench` binary fills one 192-entry leaf's
64 KiB aggregate budget with 64 direct 1 KiB mutations. Two distinct external
keys then encounter aggregate rejection. The first requests the root split; the
second, after rerouting, requests a split of the still-saturated child. A final
64-mutation wave alternates between the two leaves with newly available
capacity. The fixture stays below ADR-031's ordinary entry and encoded-byte
thresholds, so pressure is the only possible split cause.

The harness is applied identically to `e88cb819` and `0be65fee`; the historical
copy changes only its statistics-field adapter because ADR-056's pressure
counters do not exist there. Three release-mode pairs per profile are
interleaved by side.

- Every target run processes two pressure candidates, completes two splits,
  and records no deferral or discard. The tree grows from one leaf to three.
  The base remains at one.
- Both discovering mutations still use the locked fallback. The later wave
  changes from `0/64` to `64/64` direct landings and from 64 lock calls to zero.
- S3-profile recovery throughput improves by `3.50–3.65x`, with p50 at
  `0.26–0.27x`, p90 at `0.29–0.32x`, operations/transaction at `0.26–0.29x`,
  and write bytes/transaction at `0.20–0.22x`.
- GCS-profile recovery throughput improves by `3.46–3.90x`, with p50 at
  `0.22–0.25x`, p90 at `0.51–0.66x`, operations/transaction at `0.28–0.29x`,
  and write bytes/transaction at `0.20–0.22x`.
- Including both discovering fallbacks and structural work, total
  operations/transaction fall to `0.53–0.55x` in S3 and `0.53–0.54x` in GCS;
  total write bytes/transaction fall to `0.42–0.45x` and `0.42–0.44x`.

Access order is material under the GCS profile. An initial version grouped 32
recovery mutations on one new leaf before moving to the next. It still doubled
throughput, but target p90 rose to `1.61–1.64x` because the model enforces GCS's
one-write-per-second limit per object and its retry backoff can overshoot the
next token. Alternating the same fixed keys across the two leaves measures the
parallel capacity created by the split and changes p90 to `0.51–0.66x`. This
does not promise relief for a workload that remains concentrated on one leaf;
tree widening helps only when demand spans the new ranges.

### Inline-policy sweep

Status: complete. Among the tested policies, the recommended default is a
1 KiB per-value limit and a 16 KiB aggregate leaf limit. The temporary harness
was removed after recording the results.

The sweep used reference `9fce478d`. It ran three 32-cell
matrices in forward/reverse/forward order over the same policies, values, and
S3/GCS delay profiles. Every cell measured 24 serial RMWs, 128 interleaved
dense RMWs, cold and warm reads after a fresh 256 KiB-cache reopen, and one
128-key locked batch. Fresh strong reads verified the serial and dense markers
after bounded shutdown. All 864 phase rows reported zero failures, every
bounded shutdown completed, and all fresh verification passed. Eligible
partial-admission cells included a separate three-second settle phase so the
splitter's real-time sweep cadence was measured outside foreground throughput.

The dense-wave medians below are relative to `InlinePolicy::none()`. Node bytes
include foreground, settle, and shutdown node mutations, amortized over the 128
logical mutations. Split counts are pressure splits over the same interval.

| Value / aggregate policy | Direct land, S3 / GCS | S3 rate / p50 / p90 | GCS rate / p50 / p90 | Node KiB/tx, S3 / GCS | Splits, S3 / GCS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 B / any inline budget | 100% / 100% | `2.54–2.59x` / `0.37–0.38x` / `0.41x` | `1.12x` / `0.36–0.37x` / `2.36x` | `5.0` / `5.0` | `0` / `0` |
| 128 B / 4 KiB | 25% / 72% | `0.87x` / `1.33x` / `1.25x` | `1.18x` / `0.42x` / `1.28x` | `13.5` / `7.8` | `1` / `3` |
| 128 B / 16 or 64 KiB | 100% / 100% | `2.43–2.48x` / `0.38–0.39x` / `0.42–0.43x` | `1.15–1.16x` / `0.37x` / `2.35x` | `12.8` / `12.8` | `0` / `0` |
| 1 KiB / 4 KiB | 6% / 16% | `0.54x` / `1.47x` / `1.33x` | `0.80x` / `1.01x` / `1.37x` | `16.1` / `11.8` | `3` / `8` |
| 1 KiB / 16 KiB | 13% / 50% | `0.65x` / `1.44x` / `1.32x` | `0.99x` / `0.87x` / `1.29x` | `35.4` / `26.0` | `1` / `6` |
| 1 KiB / 64 KiB | 50% / 50% | `1.09x` / `0.82x` / `1.27x` | `0.75x` / `1.24x` / `1.48x` | `81.4` / `86.7` | `1` / `1` |

The GCS p90 inversion is expected from this model: an uninterrupted sequence
of direct root CASes hits the modeled one-write-per-second same-object limit,
and its retry backoff overshoots the next token. Inlining still removes work and
improves p50, but a single hot leaf has worse modeled tail latency. Splitting
can spread disjoint keys over objects; one hot key cannot benefit. Node-CAS p50
was otherwise stable at roughly `104–109 ms` in S3. The delay model charges no
extra latency for larger payloads, so these results measure operation count and
rate limiting, not the real transfer cost of a 64 KiB CAS.

The cost boundary is sharper than foreground latency alone:

- Full admission at 8 B removes one transaction-record mutation per dense RMW,
  reduces backend operations to `0.36x`, and leaves node bytes effectively
  unchanged. This is an unambiguous win in both profiles.
- Full admission at 128 B also removes one transaction-record mutation and reduces
  operations to `0.35–0.37x`, but node write bytes rise from roughly `5–6` to
  `12.8 KiB/tx`. The 16 KiB and 64 KiB policies are equivalent in this cell;
  4 KiB falls onto the partial-admission cliff.
- At 1 KiB, the 64 KiB policy saves only `0.48` S3 and `0.44` GCS
  transaction-record operations per mutation in the first dense wave. Total write
  bytes rise by `12.5x` and `14.6x`, respectively. Smaller budgets cap each
  leaf but pay more fallbacks and permanent splits; none dominates both
  profiles. The 4 KiB aggregate candidate is not worth carrying forward.
- Over-budget 4 KiB values admit nothing and behave like no inlining, within
  run noise. This confirms that merely enabling an inline policy has no
  material fallback tax.

Reads repay some of the retained inline bytes. At 8 B and fully admitted 128 B,
cold reads fall from `2.01` to `1.01` backend operations per key. At 1 KiB, the
64 KiB policy's median half-coverage lowers cold operations to `1.52`; after a
warm pass, transaction-record reads fall to `0.03–0.04` per key versus `0.27` with
no inlining. External 4 KiB values exceed the 256 KiB cache working set and
still need about `0.98` transaction-record reads per warm key.

Locked batches publish no new inline values, but acquiring and clearing leaves
must preserve existing ones. With 128 B values, fully admitted policies write
`27.6 KiB` of node data versus `11.3 KiB` with no inlining. With 1 KiB values,
the 64 KiB policy writes `75.5 KiB` of node data and `207.3 KiB` total versus
`11.3 KiB` and `143.0 KiB`; narrower policies use smaller leaves but can touch
many more of them after pressure splitting. Batch latency was not consistently
different across the three samples, so bytes and node-CAS count are the useful
signals here.

The best default among the tested policies is therefore:

- `max_value_bytes = 1 KiB`
- `max_leaf_bytes = 16 KiB`

This is a robust default, not a universal optimum. The 4 KiB cap reaches partial
admission too early. The 64 KiB cap behaves identically to 16 KiB for the clear
8 B and 128 B wins, and both retain the one-CAS path for a hot 1 KiB key. Its
extra capacity helps transient S3 admission in the dense 1 KiB cell, but costs
`2.3–3.3x` as many node-write bytes as 16 KiB there and performs worse in the
GCS profile. Because the delay model does not charge for payload size, that
comparison is biased in favor of 64 KiB. A 16 KiB default keeps the proven
small-value and hot-key benefits while placing a four-times lower cap on
aggregate inline payload.

The trade-off is earlier, durable splitting and more leaves for dense 1 KiB
sets. Workloads that have measured request count as more important than leaf
bytes can still opt into 64 KiB through `DatabaseBuilder`. Lowering the default
is correctness-safe: existing inline values are grandfathered and the policy is
not persisted. Database instances of one database should nevertheless deploy the
same configuration, because pressure splits durably change its topology.

### Post-selection guardrails

The default-only comparison uses `fbdb99f5` (1 KiB / 64 KiB) as the base and
`40bc6b8d` (1 KiB / 16 KiB) as the target. All cells complete with zero
transaction failures and bounded drains.

- The permanent inline-pressure scenario is explicitly pinned to 64 KiB, so
  its protocol outcomes are identical: `64/64` recovery mutations land
  directly and both sides complete exactly two pressure splits. Recovery
  throughput is at parity in S3 and `0.97` in GCS.
- Three alternating high-contention/per-shape mixbench pairs all converge. The
  read-shape throughput geomeans are `1.03` (`roSingle`) and `1.00`
  (`roMulti`), with backend-operations geomeans of `0.95` and `0.97`. The eight
  128 B hot values fit under both aggregate limits, so the absence of a stable
  delta is expected.
- Ten alternating autoresearch pairs put the total score at a `1.005` geomean.
  `batchWrite100` cost is `0.990`; its median object-write count is `112.5`
  under 64 KiB and `113.5` under 16 KiB. The suite's 8 B values and locked
  batches do not exercise the aggregate-cap difference.
- The broad rw9010 throughput geomeans are `0.92` balanced, `1.04` read-heavy,
  and `1.04` write-heavy; backend-operation geomeans are `1.08`, `1.02`, and
  `1.10`. Their wide paired ranges, together with the deterministic and focused
  results, do not establish a default-induced regression.

The guardrails therefore retain the 16 KiB default. Its intentional cost
remains the earlier pressure splitting measured by the sweep for dense 1 KiB
values; workloads that prefer fewer objects can select 64 KiB explicitly.

### Current conclusion

ADR-054 removes locked write-back amplification, and ADR-056 supplies the
focused inline-capacity fix without globally lowering split thresholds. The
multi-RMW follow-up finds no durable tail regression and shows that the
cross-instance transaction-record transfer is small beside the saved leaf bytes.
The focused split result proves that pressure is observed, rerouted, converted
into capacity, and repaid by later mutations. It did not establish that the
then-current 1 KiB/64 KiB budgets were optimal, nor quantify permanent widening
under a broad workload.

The inline-policy sweep changed the default from 1 KiB / 64 KiB to 1 KiB /
16 KiB. The post-selection guardrails find no repeatable regression in the
existing below-cap workloads. Real-provider and repeated-wave measurements
remain useful for later tuning, but are not a blocker: 16 KiB is the safer
cross-profile default, while 64 KiB remains an explicit workload-specific
option.
