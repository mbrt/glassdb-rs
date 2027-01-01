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
snapshots. One such query takes 5 to 7 s, and the others take 0.15 s.

## Decision

**If the last call of the view used a snapshot, a call that starts on a shared snapshot
and misses takes a new snapshot immediately.** The new one has the objects of both.
The last call shows that runs without a snapshot fail for this view. The view already
records this to order its calls.

Each other call keeps the rule of ADR-133. In particular, the first call of a new view
does not take a snapshot only because it missed on a shared one.

## Consequences

- The click-stream query after a new collection takes 1.6 to 2.6 s.
- A view that reads different keys in each call misses often. Each miss then takes a
  snapshot, also if a run without one would succeed. With 4 such views on 100 busy
  leaves, the views commit about half of the reads. The writers keep their throughput.
  `stale-reads-random-keys` measures this load.
- Loads that open a view for each transaction do not change.

## Alternatives rejected

- **One failed validation after a miss, in place of three.** It is simpler to explain,
  but the query takes 2.3 to 4.3 s, because it still reads all new records once. Views
  with different keys lose the same throughput.
- **A new snapshot after each miss.** Loads that open a view for each transaction lost up
  to nine tenths of their throughput in some runs (ADR-133).
- **Put a new collection into the snapshot at the next renewal.** The renewal cannot know
  which new collections the query will read. It would mark leaves that no call needs.
