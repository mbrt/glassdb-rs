# ADR-137: A view that uses snapshots takes a new one after a miss

## Status

Accepted — implemented.

Changes [ADR-133](133-stale-views-fall-back-to-a-snapshot.md): a call whose view used a
snapshot last takes a new snapshot directly after a miss.

## Context

A call of a stale view can start on a shared snapshot. If the snapshot does not have an
object that the call needs, or the cache lost a state of it, the call misses. ADR-133
then runs the call again without a snapshot, and takes a new one only after three failed
validations. So a call never makes writers wait only because it found a shared snapshot.

This rule makes a large query slow when it finds a new collection. The click-stream
example reads thousands of records on a view that stays open. Each run without a snapshot
reads the records that are new, and its validation fails, as it did before the view used
snapshots. Such a query takes many times as long as the others.

## Decision

**If the last call of the view used a snapshot, a call that starts on a shared snapshot
and misses takes a new snapshot immediately.** The new one has the objects of both.
The last call shows that runs without a snapshot fail for this view. The view already
records this to order its calls.

Two cases keep the rule of ADR-133, with a new snapshot only after three failed
validations:

- The shared snapshot has none of the objects that the call read. The reads then have
  evidence, and the call validates them with no other run. This is not so if the cache lost
  a state: the call then takes a new snapshot immediately.
- The call starts without a snapshot, for example because another call found that the cache
  lost a state of the shared one.

The shared snapshot that a call starts on does not count against the three snapshots that
the call can take.

Each other call keeps the rule of ADR-133. In particular, the first call of a new view
does not take a snapshot only because it missed on a shared one.

## Consequences

- The click-stream query after a new collection does not read the new records several
  times. The [investigation log](../../hack/perf/investigations.md) has the results.
- A view that reads different keys in each call misses often. Each miss then takes a
  snapshot, also if a run without one would succeed. On busy
  leaves, such views commit fewer reads. `stale-reads-random-keys` measures this load.
- Loads that open a view for each transaction do not change.

## Alternatives rejected

- **One failed validation after a miss, in place of three.** The query still reads all
  new records once before the snapshot, so it is slower. Views with different keys lose
  about the same throughput.
- **A new snapshot after each miss.** Loads that open a view for each transaction lost
  most of their throughput in some runs (ADR-133).
- **Put a new collection into the snapshot at the next renewal.** The renewal cannot know
  which new collections the query will read. It would mark leaves that no call needs.
