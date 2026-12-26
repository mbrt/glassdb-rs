# Types of time

GlassDB asks three different questions about time, and each question has its own
type:

| Question | Type | Valid in |
| --- | --- | --- |
| How much time passed in this instance? | `rt::Instant` | one process |
| Is this cache evidence current? | `SequencePoint` | one database instance, and later opens of its L2 |
| How old is a time in the stored state? | `rt::WallTime` | all database instances |

This guide explains what each type is for and why there are three. The terms are
in [GLOSSARY.md](../../GLOSSARY.md).

## Local time: `rt::Instant`

Use `rt::Instant` for waits, timeouts, deadlines, and measured durations. It
never goes back, so a correction of the host clock has no effect on it. It has
no meaning in another process, so never store it.

## Order of evidence: `SequencePoint`

A `Timeline` allocates sequence points to order cache evidence. Two points are
never equal, also when the clock does not move between them. Evidence needs this
property, and a clock reading does not give it.

A timeline also advances with `rt::Instant`, because a stale read-only
transaction accepts a cut point up to a given age. Only its staleness cutoff
subtracts a duration from a point. The result is approximate, so it limits
staleness and is never currentness evidence. The [cache guide](caching.md)
explains what the points prove.

## Shared time: `rt::WallTime`

A `WallTime` is a time that one database instance writes for the others, such as
the last update of a transaction record. The clocks of two instances differ, and
the host can correct a clock at any time. So the type has equality and an
encoding, but no order and no subtraction. You can ask only for its age, in one
of two ways:

| | Likely age | Least age |
| --- | --- | --- |
| Call | `WallTime::likely_age` | `WallClock::least_age` |
| Clock skew | ignored | subtracted |
| Needs | the wall time | an observation of the wall time |
| Use when | a wrong age only makes a decision early or late | an early decision disturbs a live transaction |
| For example | GC retention, yield requests, the age of recent writers | leases, missing transaction records |

A likely age can still allow for the skew in its limit. The GC retention period
includes the allowed clock skew, because a record that GC deletes too early can
cause a false in-doubt outcome.

### An observation makes the age sure

At first sight, only the wall time itself can show its age, so `WallClock`
subtracts the allowed clock skew. After that, the instance has a better source:
its own `rt::Instant`. If it saw the same wall time for 15 s, then that time is
at least 15 s old, whatever the clocks say. A `WallTimeObservation` keeps the
wall time and since when this instance saw it. `least_age` is the longer of the
two ages.

This is also how a lease expires when the clock of a dead owner was far ahead.
Its wall time stays in the future, but the instance sees that it does not
change.

The observation can also hold the absence of a wall time. A transaction record
that stays missing expires in the same way.

### The skew belongs to the clock

`WallClock` holds the allowed clock skew, and no caller passes a skew. It is not
a source of time: `WallTime::now` reads the host clock. `WallClock` also keeps
no earlier result, so after a correction of the host clock, the ages that this
instance computes are correct again. The wall times that it stored before stay
wrong.

### Wall times of one instance are not exact either

Two wall times from the same instance have no skew between them, but the host
can correct its clock between the two readings. Their difference can then be
wrong, and the later one can have the lower number. To measure its own events
exactly, an instance keeps an `rt::Instant` in memory. The age of a stored wall
time is only likely, also when the same instance wrote it.

### Safety does not depend on wall time

A clock can break the allowed skew. An instance can then wound a live
transaction, which must run again, but it cannot break isolation: a conditional
mutation decides each status change. GC safety does not depend on time either
([ADR-079](../adr/079-gc-safety-does-not-depend-on-time.md)). Keep this property
when you add a use of wall time.

### Priority is not a time

The wound-wait priority of a transaction identity comes from the wall time of
its start. Here the number is only a value that all instances order in the same
way. Clock skew makes the order less fair, but not wrong. Use `TxId::older` for
a wound decision, `TxId::cmp_priority` to sort identities, and
`TxId::started_at` to get the age of one.

## Why there is not one clock

One clock for all three questions looks simpler, but the needs conflict:

- Shared time must follow corrections of the host clock, so it can go back.
  Local time and the order of evidence must not.
- Sequence points must be unique, and a new open must start after the points in
  its L2. So the points of one open do not start at any real time.
- A clock that starts at the wall time and then only advances keeps the error of
  its start. Periodic repairs bring back the jumps that it must hide.

So only a duration passes from one type to another. If you need a conversion
between two of these types, first check which question the code asks.

## Model time

Tests and benchmarks can run faster than real time or in a simulation. The
runtime seam (`rt`) scales all its times together, so a duration has the same
meaning for each type ([ADR-058](../adr/058-process-wide-model-time.md)). Engine
code must therefore not use `std::time::SystemTime` or `std::time::Instant`. The
test `crates/glassdb/tests/runtime_seam.rs` finds most such uses.
