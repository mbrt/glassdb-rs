# ADR-136: A replaced state stays until the cache evicts it

## Status

Accepted. [ADR-133](133-stale-views-fall-back-to-a-snapshot.md) also keeps earlier states
in the persistent cache.

Changes [ADR-103](103-a-stale-view-keeps-its-cut-point.md): the decoded cache keeps
each replaced state of each object, not only the states that the floors of the live
views can use.

## Context

A stale view reads a leaf as it was at its floor, so the decoded cache must have the
state that a newer state replaced. ADR-103 decides at each change which replaced states
to keep. For this it has three mechanisms:

- A mark on each leaf that a view read.
- A list of the floors of the live views.
- A rule that selects the states for each floor.

They keep few states, but they must know each future reader of an old state. A state
that the rule drops is gone, also when the cache has free space. So the first view that
reads a leaf cannot use a state from before its read. And each new kind of reader, such
as a snapshot ([ADR-133](133-stale-views-fall-back-to-a-snapshot.md)), needs one more
rule.

ADR-103 rejected the option to keep every earlier state, for two reasons. All the
earlier states of a path were one cache entry, so each write copied the list. And
nothing removed a state of a hot leaf while a view used the others.

## Decision

**Each state of an object is a cache entry of its own.** When a newer state replaces the
latest state, or the latest state becomes uncertain, the old one stays as an earlier
state. This is the same for all types of objects, with or without a live view. An
absence does not stay, because no reader uses an old absence.

**All entries have one size limit and one eviction order.** A replaced state goes to the
back of the order, as a new entry does, but it does not count as used. So it goes the
first time that the eviction reaches it, unless a read used it after the replacement.
Then it gets a second chance, as a latest state does.

**A read in a view looks through the earlier states from the newest to the oldest.** It
stops at the first state that started at or before the floor, because an older state
cannot cover the floor. This includes index nodes: a view can route through the index
node as it was at its floor. The range of the leaf still shows if the leaf has the key.

**The search for a key interval or a membership interval skips the states that cannot
extend it.** A state carries the start of its unchanged parts
([ADR-115](115-a-leaf-state-carries-the-starts-of-its-unchanged-parts.md)). So after
the newest state with the same value of the part, the search looks only at states that
started before the known start of the part. A state that hides the part, for example
because a writer holds the key, ends the carried start, so an older state can still
extend the interval. The search stops at the first of these states with another value,
because the value of a part never comes back.

The cut rules and the guarantees of a view do not change. An earlier state keeps its
evidence, so each use of it has the same proof as before.

## Consequences

- The marks, the list of floors, and the selection rule go away. A new reader of old
  states needs no rule in the cache.
- A database instance uses the free space of its decoded cache for earlier states, also
  when it has no stale view. The size limit does not change.
- When the cache is full, an earlier state that nothing read can stay longer than an
  older latest state that nothing read. It takes this space for at most one pass of the
  eviction.
- Nothing guarantees that the cache has the state at a floor. Under memory pressure, the
  floor moves more often, as ADR-103 accepts.
- A read at an old floor looks at each newer state of its leaf. For a hot leaf and a
  large staleness bound, these can be many states. The cache holds the shared lock of
  the shard during this search. For most states, the search compares only their starts.
- This decision is only about the decoded cache. ADR-133 applies the same idea to the
  persistent cache: an earlier state that a read used after its replacement goes to disk
  when the decoded cache evicts it, and a replaced record stays on disk until its place is
  needed.

## Alternatives considered

- **Keep the rule of ADR-103, and add one for each new reader.** The cache then has one
  registry for each kind of reader, and it drops states that fit in its free space.
- **Evict all earlier states before any latest state.** It needs a second eviction
  order. It also removes an old state that a view reads all the time before a latest
  state that nothing reads.
- **A limit on the number of earlier states of each path.** It adds a constant, and the
  state that covers an old floor is the first to go.
- **Keep earlier states only of leaves.** The cache must then know the kind of each
  object. Other objects change rarely or have small states, so the gain is small.
