# ADR-115: A leaf state carries the starts of its unchanged parts

## Status

Accepted — implemented.

Changes [ADR-103](103-a-stale-view-keeps-its-cut-point.md): the start of a
key interval no longer depends on the earlier states that the decoded cache
still has, and the persistent cache stores these starts. The same applies to
the membership interval of
[ADR-114](114-a-stale-view-cuts-a-range-scan-with-the-membership-interval.md).

## Context

A key interval starts at the earliest start among the known leaf states that
show the key with the same writer (ADR-103). The known states are the latest
state of the leaf and its earlier states in the decoded cache. The membership
interval of ADR-114 uses the same states.

These states go away in three cases:

- The decoded cache evicts the earlier states of a leaf. A mark and its
  earlier states are one entry, and the next read through a view makes a new
  empty entry.
- The decoded cache evicts the latest state, and the leaf comes back from the
  persistent cache. The persistent cache does not store earlier states.
- The cache keeps no earlier state of a leaf that no view read before. So the
  first read of a leaf through a view has the interval of its latest state
  only.

Then a key interval starts at the start of the latest state, also when the key
did not change for a long time. Under writes to other keys of the leaf, that
start is recent. The target of a cut is at or after the latest start among its
intervals, so the other reads of the call lag behind the target, and the call
checks their leaves.

The third case is the most frequent. Each call of `Database::stale` and
`Collection::stale` returns a new view, so a caller that does not keep its view
reads each leaf through a view for the first time. Under writes, reads of many
keys with a new view for each call then check leaves in most calls.

## Decision

### A part of a state carries its start to the next state

A part of a leaf state is a piece that a stale view cuts with an interval of
its own:

- Each key with a committed writer. Its value is the writer, as ADR-103 states.
- The membership generation, which every absent key of the leaf shares, as
  ADR-103 states for an absent key.
- The key membership of ADR-114.

The value of a part never comes back after it changes. So when a new state of
a leaf replaces the latest state, and a part has the same value in both, the
part did not change between them. The new state then keeps a carried start for
the part: the earlier of the start of the replaced state and the carried start
of the part in the replaced state. A part with another value, or with no value
in one of the two states, carries no start. A key with an exclusive holder has
no value (ADR-103), so a lock that does not commit ends the carried start of its
key.

The decoded cache carries the starts in every replacement of a leaf state, also
when no stale view lives. A view that starts later then gets intervals that
start before its first read. The codec of an object defines its parts, and only
leaf states have parts.

### The interval of a part uses the carried starts

The interval of a part starts at the earliest start of the part among the known
states that show the part with the same value: the carried start of the part in
the state, or the start of the state. The earlier states still give the end
of the interval and cover the floor, as ADR-103 states.

### The persistent cache stores the carried starts

The persistent cache stores the carried starts of a state with its start and
its watermark. A state that the persistent cache supplies has the carried starts
of its record. The starts follow the timeline across opens, as the start of a
state does.

The persistent cache still does not store earlier states. A state that it has
no copy of loses its carried starts when the decoded cache evicts it.

## Consequences

- A key interval keeps its start after the decoded cache evicts the earlier
  states of its leaf, after a reload from the persistent cache, and for the
  first read of a leaf through a view. Reads of many keys with a new view for
  each call commit many more calls. A view that lives across
  calls gains little: it reads the earlier state that covers its floor, and
  that state already starts before the floor. The measurements are in [the
  performance
  investigations](../../hack/perf/investigations.md#2026-12-03-a-leaf-state-carries-the-starts-of-its-unchanged-parts).
- Each cached leaf state uses one more sequence point for each entry, one for
  the membership generation, and one for the key membership. The decoded cache counts them in its size limit, and the
  persistent cache in the size of the record. A database instance with no view
  pays this too.
- Each replacement of a leaf state compares each entry of the new state with
  the same entry of the replaced state, while it holds the lock of its shard
  of the decoded cache.
- The start of a key interval can be older than any state in the cache. So the
  floor of a view stays older than the bound more often, and the batch check
  of ADR-113 runs more often.
- A state that replaced no known state carries no start. The interval of its
  parts starts at the start of the state, as before.
- The persistent cache format changes. A cache file of the earlier format does
  not open, and the cache starts empty.

## Alternatives considered

- **Keep more earlier states, or keep them longer.** An earlier state costs a
  whole leaf body. A carried start costs one sequence point for each key.
- **Earlier states in the persistent cache.** ADR-103 rejected it. The carried
  starts give the start of the intervals, and the floor needs a state that
  covers it only while the view lives.
- **Carry the starts only for the leaves that a view read.** A database
  instance with no view would not pay for them. But the mark of a view is an
  entry of its own, and the decoded cache evicts it in the case that this
  decision fixes. A view that starts later also gets no carried start.
- **Carry a start across states with another value of the part.** ADR-103
  spans such states, because the value of the part never comes back. A
  carried start then needs the value of the part too, and the states between
  are mostly locks that commit, which change the value of the part anyway.
- **Store the bodies that a CAS installed in the persistent cache.** ADR-045
  rejected it, because writes would fill the cache with states that no read
  needs.
