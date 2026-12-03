# ADR-114: A stale view cuts a range scan with the membership interval

## Status

Accepted — implemented.

Changes [ADR-103](103-a-stale-view-keeps-its-cut-point.md): the cut of a view
call uses the membership interval of each leaf that a range scan covered, not
the interval of the leaf state. Depends on
[ADR-077](077-scans-decide-key-membership-from-the-leaf.md).
[ADR-115](115-a-leaf-state-carries-the-starts-of-its-unchanged-parts.md)
carries the start of an unchanged key membership to the next leaf state.

## Context

ADR-103 cuts a point read of a view call with the interval of its key, so a
write of another key of the leaf does not end the interval. A range scan still
uses the interval of each covered leaf state. Under writes, a large scan almost
always covers a leaf that changed after the floor, so the floor moves and the
call checks every leaf.

In the `stale-reads` grid under writers, a scan of about 10 leaves through a
view cost as much as the same scan in `Database::tx`, and much more than a read
of 10 keys through a view.

A range scan returns keys only. With ADR-077, only a membership writer can
change the key membership of a leaf. A write lock or a create lock whose holder
does not hold the membership lock overwrites its key. So the scan depends on the
key membership of each covered leaf, and an overwrite does not change it.

## Decision

### A covered leaf uses its membership interval

The membership state of a leaf state is its membership generation, its low key,
and its high key. The membership interval of a covered leaf spans every known
state of its path with the same membership state, as the key interval of ADR-103
spans the states with the same writer. The cut of a view call uses it for each
leaf that a scan covered.

Each node path is created once ([ADR-105](105-a-node-state-never-repeats.md)),
and the membership generation of a path only grows, so a membership state never
comes back after it changes. The generation also changes when a membership
writer takes or leaves the lock, and when a split or a merge starts. The range
is part of the state because a merge that GlassDB abandons restores the range of
its target leaf without a new generation.

A drained leaf state is not in the membership interval. A drain keeps the
generation and the range of the source leaf, but the keys of the range move to
the target of the merge.

A state whose membership lock has an exclusive holder is not in the membership
interval. The holder can commit after the observation without a change of the
leaf, and its status at a past point is unknown. This is the rule of ADR-103 for
a key with an exclusive holder.

### A check passes when the membership state did not change

For a covered leaf whose interval does not reach the target, GlassDB checks the
leaf state. If the leaf changed, but the new state has the same membership
state, the leaf reaches the target. If the cached state already has another
membership state, the call replays its body with no check. These are the rules
of ADR-103 for keys.

`Database::tx` and a call without a floor do not change. Their validation
already accepts a covered leaf with the same membership generation.

## Consequences

- An overwrite of a key in a covered leaf no longer moves the floor of a view.
  In the `stale-reads` grid, a scan through a view then uses cached leaf states
  only at each writer count. The measurements are in [the performance
  investigations](../../hack/perf/investigations.md#2026-11-30-a-stale-view-cuts-a-range-scan-with-the-membership-interval).
- A create or a delete in a covered leaf still moves the floor, also when the
  key is outside the scanned range. The membership generation is a counter of
  the whole leaf.
- A floor that is older than the bound can stay older than the bound. After
  a cut, the floor rises to the latest start among the intervals of the cut
  (ADR-102). A membership interval starts at the last create or delete in its
  leaf, which can be older than the staleness cutoff. Then the floor does not
  come back within the bound, and each later call cuts at the cutoff, which
  moves with the clock. A covered leaf then needs a check each time the cutoff
  passes its last confirmation, and the checks of different leaves seldom share
  a call. Under overwrites, a view with a bound shorter than its life commits
  fewer scans than with the interval of each leaf state. Point reads do not
  change. The same investigations entry has the measurements.
- If a range scan returns values in the future, the membership interval is not
  enough, and a covered key also needs its key interval.

## Alternatives considered

- **The key interval of each scanned key, and the membership generation for each
  gap.** Each gap needs the generation of the leaf, and the generation already
  covers the presence of each key. So the intervals of the keys add work and no
  gain.
- **A membership interval only for the scanned range.** A create outside the
  scanned range would not end the interval. The leaf has no counter for a part
  of its range, so this needs a history of the key membership.
- **The generation only, with no range.** An abandoned merge restores the range
  with the same generation. The proof would then depend on the entries that the
  merge added and removed.
