# ADR-116: An evicted state that reads use goes to the persistent cache

## Status

Accepted — implemented.

Changes [ADR-045](045-optional-persistent-encoded-body-l2-cache.md): an
ordinary capacity eviction of the decoded cache can now write a body to the
persistent cache.

[ADR-133](133-stale-views-fall-back-to-a-snapshot.md) also stores an evicted earlier
state, if a read used it after its replacement.

## Context

ADR-045 admits a body to the persistent cache only when a backend read returns
it. A mutation of this instance invalidates the persistent copy of its path, and
an eviction from the decoded cache only advances the watermark of a copy that
already exists.

So a state that a CAS of this instance installed has no persistent copy. When
the decoded cache evicts it, the next read of the path fetches it from the
backend. The fetch also gives the state a new evidence cell: its start, its
carried starts
([ADR-115](115-a-leaf-state-carries-the-starts-of-its-unchanged-parts.md)), and
its watermark start again. A database instance that writes and reads the same
leaves pays this on each eviction of a leaf that it wrote, with or without a
stale view.

ADR-045 had a reason: a path that only receives writes must not fill the
persistent cache. That reason holds for a body at the time of its mutation. It
does not hold for a state that reads used while the decoded cache held it.

## Decision

When the decoded cache evicts a latest present state for capacity, and the
persistent cache has no copy of the state, the eviction queues the body of the
state for the persistent cache, with its start, its carried starts, and its
watermark. It does so only when the hit filter of ADR-045 saw a present hit of
the path in its current epoch. A path that only receives writes has no hit, so
it still stays out of the persistent cache.

The decoded cache encodes the body with the codec of the state. The work is
optional work of the worker, under the same queue and payload limits as the
other optional work, so a full queue skips it.

The worker writes the body only when no change of the path started since the
eviction. Each transition of the decoded cache
that makes a persistent copy obsolete starts a change of the path (ADR-045), so
the evicted state was then the latest knowledge of the path. A change that is
pending at the eviction skips the work.

## Consequences

- After the decoded cache evicts a leaf that this instance wrote and read, the
  next read finds it in the persistent cache, and a conditional read confirms
  it. The state keeps its start and its carried starts. With a decoded cache
  that holds the working set with little room for earlier states, reads
  through a view commit more calls, and the backend reads drop to about the
  count of a large decoded cache. The measurements are in [the
  performance
  investigations](../../hack/perf/investigations.md#2026-12-03-an-evicted-state-that-reads-use-goes-to-the-persistent-cache).
- The persistent cache gets more writes: one record for each eviction of a
  state that reads used and that it has no copy of. The promotion budget of
  ADR-045 does not limit them. The queue and payload limits do.
- An eviction encodes the body of the state while it holds the lock of its
  shard of the decoded cache. Only the eviction of a state that the persistent
  cache has no copy of, on a path that reads hit, encodes.
- A latest state in the decoded cache keeps the encoder of its codec.

## Alternatives considered

- **Admit the body of each mutation.** ADR-045 rejected it: writes would fill
  the persistent cache with states that no read needs.
- **Admit an evicted state with no hit condition.** A path that only receives
  writes would fill the persistent cache on each eviction.
- **Keep the start and the carried starts of an evicted state in the decoded
  cache, by revision.** It keeps the evidence, but each read after an eviction
  still fetches the body from the backend.
- **Charge the promotion budget.** The budget limits copies of records that the
  persistent cache already has. An evicted state has no copy, and it saves a
  backend read, as an admission after a read does.
