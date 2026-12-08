# ADR-121: The persistent cache skips dirty index buckets instead of turning off

## Status

Accepted.

Supersedes the rule of
[ADR-045](045-optional-persistent-encoded-body-l2-cache.md) that disables L2
for the open database when required work fails, and the rule of
[ADR-048](048-simulation-aware-disk-cache-media.md) that the cache stays
disabled after a runtime media error.

## Context

L2 is best effort, but the first runtime error turned it off until the next
open: a failed write, a failed sync, a full queue of required work, an
exhausted pending-change limit, or a lookup that timed out. One bad sector or
one slow call removed the whole cache, although almost all of its entries were
still usable.

The disable has a reason. A path change replaces or clears the index pointer of
a path. If that work fails, the index can keep the pointer to a state that the
process already superseded. L1 can then evict the newer state, and L2 can give
back the older one. A later read then sees a state older than one that the
process installed, which breaks the rule that a commit sees its own writes
(ADR-097). A fix must keep that pointer out of reach, not only skip the
disable.

## Decision

### Mark dirty the bucket that can hold a superseded pointer

A bucket is dirty when a change of one of its paths may not have reached the
disk. As with a dirty page, memory knows more than the disk. Unlike a dirty
page, the process cannot write the newer state back, so it clears the bucket
instead.

`Disk` keeps one bit for each index bucket, in memory. A set bit marks the
bucket dirty. A read of a dirty bucket finds no slots, so a lookup misses, and
a promotion or a watermark advance does nothing. These events mark the bucket
of the path dirty:

- a failed write of any work item;
- a full queue for the required work of a path change;
- an exhausted pending-change limit in `begin_change`. Before the mark, the
  change also starts and ends at once, so queued work of the path that
  predates it does nothing.

The mark comes before the path change ends, and before the L1 change becomes
visible when the error is in the foreground.

A failed sync marks every bucket dirty. Any write since the last sync can
read back as its old bytes, in any bucket.

### Clean a dirty bucket with the next write into it

The next replace, store, or invalidation in a dirty bucket writes the whole
bucket block as zeros, and then marks the bucket clean. The cache loses the other
entries of the bucket, which is at most one block of slots.

A store can check its path, then a foreground mark can come, then the store
writes. So a write marks the bucket clean only if no mark came after its work item
started. Each mark increments an epoch, and the worker records the epoch at
the start of each item. If the clear fails, the bucket stays dirty.

Marks are not persistent. After a reopen, an older record is safe because its
evidence comes before the new timeline (ADR-045).

### Skip lookups while a media call is stalled

A lookup that times out sets a `stalled` flag. While the flag is set, each new
lookup misses at once and does not enter the queue. The worker clears the flag
when its current call returns. Without the flag, each read waits for the
lookup timeout behind the stalled call.

### Count every error and warn once for each series

A lookup error is a miss. Each error increments `l2_errors`. Tracing warns for
the first error after the last successful sync, and logs the next errors at
debug level.

### What still turns the cache off

- A failed open. A late open is not safe, because the timeline must start
  after the recovered point before the first operation.
- A stopped worker.
- A shutdown that times out and aborts the worker.

An exhausted sequence point at open now reinitializes the file, which ADR-045
allows.

## Consequences

- A media error costs the entries of one bucket, or of the whole index after a
  failed sync. The cache fills again as reads admit states.
- The marks take one bit for each bucket of the index.
- A disk that fails each call costs one failed media call for each lookup in a
  clean bucket, and each failed write marks one more bucket dirty.
- `l2_errors` counts errors, not disables.
- The isolated simulation oracle checks that, in one open, a lookup after a
  change of a path returns the newest record of that change or nothing. It no
  longer checks that the cache disables.
- A dirty bucket is not a fence in the sense of the glossary: a mark is in
  memory and stops reads, not earlier work.
- The writer counts the bytes that it wrote since the last sync as
  `unsynced_bytes`, so "dirty" has one meaning in the persistent cache.

## Alternatives considered

### Mark single paths

A set of dirty paths grows with each failed path, and each entry must stay
until a clear. A disk that keeps failing then fills memory. Buckets bound the
memory with the geometry.

### Retry the failed work

A retry needs the same mark while it waits, and a queue for the retries.

### Disable only for failed required work

The required work of path changes is most of the disable triggers. The cache
would still turn off on most errors.

### Stay disabled after a failed sync

A failed sync can show media that cannot keep writes. But a mark on all
buckets has the same effect on reads, and lets the cache work again if the
error was temporary.
