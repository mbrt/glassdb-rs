# ADR-123: A persistent cache sync does not block lookups

## Status

Accepted.

Amends [ADR-094](094-persistent-cache-worker-is-a-task-over-blocking-pool-calls.md):
the worker can run one sync next to its current file call.

## Context

[ADR-045](045-optional-persistent-encoded-body-l2-cache.md) syncs the cache
writes after a byte limit or a time limit, whichever comes first. The sync is
not part of database correctness. A process crash loses no write, because the
page cache survives it. After an OS crash, the reopened timeline starts after
every persisted point, so a lost write only loses cache entries. The periodic
sync gives two things:

- It limits the cache entries that an OS crash or a power loss can lose.
- It reports writeback errors. A failed sync marks every index bucket dirty, so
  a pointer that the disk did not keep cannot give back a superseded state
  ([ADR-121](121-the-persistent-cache-skips-dirty-index-buckets-instead-of-turning-off.md)).

The worker of [ADR-094](094-persistent-cache-worker-is-a-task-over-blocking-pool-calls.md)
does one file call at a time, and the sync was one of these calls. A lookup that
came during a sync waited for the sync to end. A sync can take milliseconds on
a local disk, seconds on a slow disk, and tens of seconds when other writeback
fills the disk queue. A lookup that waits longer than its timeout sets the
`stalled` flag, and each L2 lookup misses until the sync returns. So the cost of
the sync went to foreground reads, which then read from the backend.

## Decision

Run the periodic sync next to the other work of the worker.

- The worker starts a sync as a future that owns a clone of the file. It keeps
  the future and polls it at each pass of its loop. Meanwhile it continues
  with lookups and writes.
- At most one sync runs at a time. The worker starts a new sync only after the
  previous one ends.
- When a sync starts, it records the unsynced bytes that it covers. When it
  succeeds, the worker subtracts these bytes. Writes that came after the start
  stay unsynced and count toward the next sync.
- A failed sync marks every index bucket dirty, as before.
- A clean shutdown waits for a running sync before it does its own syncs and
  writes the clean-tail marker. If the running sync fails, the shutdown does not
  write the marker.

The policy of ADR-045 does not change: the same byte limit and the same time
limit start a sync.

## Consequences

- Lookups and writes do not wait for a sync. A slow disk delays only the next
  sync, not the reads.
- The cache uses at most two blocking-pool threads, not one: one for the
  current file call and one for a sync.
- During a long sync, the unsynced bytes can grow past the byte limit, because
  no second sync starts. A crash can then lose more cache entries. These are
  cache losses, not database losses.
- A writeback error is still found at the next sync. A sync that takes long
  delays the report by the same time.

## Alternatives considered

### A smaller byte limit

A smaller limit makes each sync shorter. Lookups still wait for each sync, and
on a slow or busy disk the wait has no bound. A heavy write load also does more
syncs.

### No periodic sync

A sync only at a clean shutdown removes the cost. But the cache then finds no
writeback error while it is open, and ADR-121 needs that report to keep a
superseded pointer out of reach.

### Start the writeback early with `sync_file_range`

`sync_file_range` can start the writeback of a range without a wait. It exists
only on Linux, and the final sync still blocks the worker.
