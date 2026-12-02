# ADR-113: A stale view checks its recent leaves when its floor expires

## Status

Accepted — implemented.

Changes the floor rule of
[ADR-102](102-a-stale-view-orders-its-stale-read-only-transactions.md) and
[ADR-103](103-a-stale-view-keeps-its-cut-point.md): after some cuts, the floor
rises to the barrier of the call, not to the latest start among the intervals
of the cut.

## Context

After a cut, the floor of a view rises to the latest start among the intervals
of the cut. When the floor is older than the bound, the call cuts at the
staleness cutoff. If every interval of the cut started before the cutoff, the
raise does nothing, and the floor stays older than the bound. Key intervals
(ADR-103) and membership intervals
([ADR-112](112-a-stale-view-cuts-a-range-scan-with-the-membership-interval.md))
start early, so this case is frequent.

The cutoff moves with the clock. So a leaf of the view needs a check each time
the cutoff passes its last confirmation. The leaves pass at different times, so
a call seldom checks more than one leaf, and each call with a check costs one
backend round trip. These round trips set the throughput of a view. With a
short bound, a scan through a view committed fewer calls with ADR-112 than with
the interval of each leaf state.

Every point from the target up to the earliest watermark of the cut is a cut
point of the call. But no point in this range fixes the case. A point near the
target keeps the floor older than the bound. A point near the present makes the
other leaves of the view lag behind the floor, and each of them then needs a
check of its own. The earliest watermark of a cut with one leaf is often the
present.

ADR-103 rejected a refresh round over the leaves of a view, because most leaves
changed during the round. With key intervals and membership intervals, a
changed leaf still reaches the floor when the part that a call reads did not
change.

## Decision

### A view knows its recent leaves

A stale view keeps the paths of the leaves that its cuts used since its floor
last moved. These are its recent leaves. Clones of a view share them. When the
floor moves, the view clears them. The view keeps at most as many recent leaves
as the leaf parallelism of a transaction, and it drops the oldest first.

### A floor that stays expired moves to the barrier of a batch check

A call checks the recent leaves of its view when all of these are true:

- An earlier call raised the floor of the view, and the floor is older than
  the staleness cutoff.
- Every interval of the cut started before the cutoff, so the raise to the
  latest start leaves the floor older than the bound.
- A part of the cut does not reach the target, so the call must check a leaf.

The call then checks, in one batch with the bounded parallelism of
[ADR-064](064-bounded-parallel-point-leaf-work.md):

- The leaf state of each part of the cut.
- The cached state of each recent leaf that is not in the cut.

Only the parts that do not reach the target decide the outcome, with the rules
of ADR-103 and ADR-112. The other checks only update the decoded cache. A state
that is already current at the barrier needs no backend read.

If every part reaches the target, the call cuts at the target, and the floor
rises to the barrier of the call. The barrier follows the target, so a later
call still cuts after this one, and the order of ADR-102 does not change.

In all other cases, the floor rule of ADR-102 and ADR-103 does not change. A
call whose floor is older than the bound and that needs no check cuts at the
cutoff. When an interval of the cut started within the bound, the raise to the
latest start already brings the floor back within the bound. A view whose floor
was never raised, for example a new view for each call, does not check other
leaves.

## Consequences

- After the floor of a view expires, the first call with a check brings the
  recent leaves of the view to the new floor in one batch. The next calls in
  the bound use cached states with no check, unless a part that they read
  changed. A scan through a view with a short bound commits about twice as many
  calls as with ADR-112. A call that reads a key that changed within the bound
  does not check the recent leaves, because the raise to the latest start
  already brings the floor back. Reads of many keys under writes are mostly in
  this case. A call that reads only keys that did not change within the bound
  checks them each time its floor expires. The measurements are in [the performance
  investigations](../../hack/perf/investigations.md#2026-12-02-a-stale-view-checks-its-recent-leaves-when-its-floor-expires).
- A view reads more leaves from the backend. A batch also checks leaves that
  the view does not read again.
- When writes keep the leaves of a view fresher than its bound, a floor older
  than the bound costs almost nothing, and the new rule costs a little. A floor
  within the bound needs each leaf to have a confirmation after the floor, and
  the cutoff needs less. A view that reads more leaves than a batch covers, from
  a different place each time, seldom reads its recent leaves again. In the
  `stale-reads` grid, `scan-view` is about 1% slower from 50 writers up.
- A batch can have more leaves than the parallelism, and then it takes more
  than one round trip.
- A move of the floor that a write causes does not check the recent leaves.
- Two views share earlier states only if their floors are equal. A view that
  moves its floor to the floor of another view must choose that point in the
  same range: from the target up to the barrier of the call.

## Alternatives considered

- **Raise the floor to the earliest watermark of the cut.** It fixes the scan,
  but the earliest watermark of a cut with one leaf is often the present, and
  point reads through a view commit fewer calls.
- **Check every leaf of the call, with no recent leaves.** The view keeps no
  state, and it fixes the scan. But the other leaves of a view of point reads
  lag behind the new floor, and reads of ten keys commit fewer calls.
- **Choose the point from the recent leaves, with no check.** The point is in
  the same range as the earliest watermark, so it gives the same trade-off. The
  earliest watermark among the recent leaves is almost always the target, which
  is the rule of ADR-112.
- **A separate refresh round when the floor expires.** It adds a round trip to
  calls that need none. A call whose floor is older than the bound and that
  needs no check is cheap.
- **Check the recent leaves on each expired floor, also when the raise to the
  latest start brings it back.** Reads of one key gain more, but reads of ten
  keys commit fewer calls. Their calls already check their lagging leaves
  together, so the batch saves few checks. It also has more leaves than the
  parallelism and takes two round trips, and the floor at the barrier makes the
  leaves outside the batch lag.
- **Check the recent leaves in the background.** The call then waits only for
  its own checks. But the floor at the barrier still makes the leaves outside
  the batch lag, and reads of ten keys still commit fewer calls. It also needs
  a task with a limit of its own.
- **Limit the batch to one round trip.** In a cut with many leaves, few recent
  leaves fit, and reads of ten keys commit fewer calls than with ADR-112.
- **Check the recent leaves on each move of the floor.** It changes the cost of
  the moves that writes cause, which this decision does not measure.
