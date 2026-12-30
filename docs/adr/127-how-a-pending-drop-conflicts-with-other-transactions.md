# ADR-127: How a pending drop conflicts with other transactions

## Status

Accepted.

Refines [ADR-024](024-hold-and-wait-conflict-resolution.md),
[ADR-118](118-body-loads-do-not-wait-for-a-pending-drop-intent.md), and
[ADR-120](120-read-only-validation-does-not-wait-for-a-pending-directory-holder.md).
Uses the statuses of
[ADR-104](104-a-blind-wound-does-not-prove-that-the-identity-never-committed.md).

[ADR-135](135-a-lock-holder-waits-only-by-priority.md) makes the waits of validation
under locks for a directory holder or a topology freeze follow the priority.

## Context

A drop installs a drop intent on each node of its collection before it commits
(ADR-047). For a large collection this fence takes seconds.

Two rules made that time worse for other transactions, or stopped a faster
fence:

- Validation of a key read waited for the final status of a pending drop
  intent. So a read-only transaction waited for the rest of the fence, although
  ADR-120 already lets a listing of the parent serialize before the same drop.
- The drop fenced one node after the other. ADR-047 allows at most one
  structural gate at a time, but a drop takes no structural gate since the
  fence is one CAS (ADR-117). The order of the nodes had another effect: it is
  the order in which serial acquisition locks leaves. So a drop and a serial
  writer of equal priority, which wait for each other under ADR-024, could not
  make a wait cycle in the collection. A parallel fence has no order. The drop
  can hold node B and wait for a writer on node A, while the writer waits for
  the drop on node B.

## Decision

### Validation serializes before a pending drop

Validation of key reads and scans does not wait for a drop intent whose holder
is **pending at the barrier** of the validation, as ADR-120 defines it: the
transaction record is stored as pending at the barrier or later. Any other
holder is resolved as before.

The rule is the same with and without locks. ADR-120 keeps the wait of
validation under locks for directory holders, and this decision does not change
that.

### A drop wounds a node holder of equal priority

A drop that finds a pending holder on a node of its collection waits only if
the holder is older. It wounds a younger holder, as before, and also a holder of
equal priority. A writer that finds a drop intent of equal priority still waits.

## Correctness

- **The reads are current at the barrier.** The commit point of a drop is its
  transaction record, and a record does not come back to pending (ADR-111). So
  the drop had not committed at the barrier, and the leaf that the validation
  loads shows the keys at the barrier, with its other holders resolved as
  before.
- **A missing record shows nothing.** GC deletes the nodes of a dropped
  collection before the record of the drop (ADR-104), but a loaded leaf can be
  older than both deletes. So the validation does not accept a missing record
  as pending.
- **Validation under locks.** A transaction that commits after its validation
  needs that no foreign drop commits between the two. Its key locks give that: a
  drop can fence a locked leaf only after the holder of the lock has a final
  status, and a wounded or aborted holder cannot commit. The transaction can also
  find its own drop intent from an earlier body run. That intent is pending, and
  a wait for it would not end.
- **One barrier for all reads.** A transaction can read the parent directory
  and the keys of the child, and the drop can commit between the two status
  reads. The first check then serializes before the drop, and the second one
  finds it committed and rejects the read. This also needs a status read for a
  leaf that did not change since the body read it, because a drop commits
  without a new leaf state. So a leaf state with a drop intent never certifies
  a read by itself.
- **No wait cycle in the fence.** A drop waits only for an older holder of a
  node, and an older writer that finds the drop wounds it.
- **No endless wounds.** Only the drop wounds at equal priority. Two drops of
  one collection do not meet on its nodes, because each one first takes the
  write lock on the directory of the parent.

## Consequences

- A read-only transaction reads a collection from before a pending drop, and
  does not wait for the fence.
- The check costs one status read for each pending drop, or none when a cached
  status already satisfies the barrier.
- A drop can fence its nodes in parallel.
- A writer of equal priority loses to a drop. It renews its identity and
  replays its body. Equal priorities are rare, because the priority is a
  nanosecond timestamp.
- A read-write transaction that reads the collection still conflicts with the
  drop through its key locks.

## Alternatives considered

### Fence in parallel, and change to a serial fence after a timeout

Key locks do this (ADR-024). A drop would first have to remove the intents that
it installed, or renew its identity, before the serial fence.

### Fence in object path order

This keeps the ADR-024 rule, but the time of the fence grows with one step for
each node.
