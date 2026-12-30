# ADR-120: Read-only validation does not wait for a pending directory holder

## Status

Accepted.

Refines [ADR-090](090-directory-holds-last-for-the-identity.md) and
[ADR-118](118-body-loads-do-not-wait-for-a-pending-drop-intent.md). Uses the
statuses of [ADR-104](104-a-blind-wound-does-not-prove-that-the-identity-never-committed.md).

[ADR-127](127-how-a-pending-drop-conflicts-with-other-transactions.md) applies
the same rule to the drop intent of a node.

[ADR-135](135-a-lock-holder-waits-only-by-priority.md) makes the waits of validation
under locks follow the priority.

## Context

A drop takes the write lock on the directory of its parent before it fences
the nodes of its collection, and it holds the lock until it commits
(ADR-047, ADR-090). The fence installs a drop intent on each node, one node
after the other. For a large collection, the fence takes seconds.

A listing of the parent is a read-only transaction. Its body load does not wait
for the drop (ADR-090). But a record with a directory writer is no evidence for
a cut point, so the transaction validates at a fresh barrier. That validation
waited for the final status of each foreign directory holder. So a listing on
another database instance waited for the whole fence, while key reads of the
other children did not wait.

A listing is how a reader finds the children of a collection. A cleanup that
drops one old child therefore stopped each reader that looked for the other
children.

## Decision

Validation of directory reads without locks does not wait for a foreign
directory writer or topology freeze that is **pending at the barrier** of the
validation. A read-only transaction validates in this way. The transaction
serializes before the holder, and it sees the bindings from before the change.

A holder is pending at the barrier when a read of its transaction record at
the barrier or later finds the record stored as pending. The owner in this
database instance can also show it from its own record, before it starts its
commit write. Any other holder is resolved as before: the validation waits for
its final status.

Validation under locks does not change. Its directory locks exclude a foreign
writer, so the foreign holders that it finds have a final status (ADR-090).

## Correctness

- **The reads are current at the barrier.** The record that the validation
  loads shows each change whose write-back landed before the load. A committed
  change without its write-back belongs to a holder that the record still
  names. So the bindings at the barrier are the bindings in the record, with
  the changes of the named holders that had committed at the barrier. The
  commit point of a holder is its transaction record, and a record does not
  come back to pending (ADR-111). So a record that is pending at the barrier
  or later shows that the holder had not committed at the barrier. So the bindings in the record are the bindings at the barrier, and
  the validation compares the reads with them as before.
- **A missing record shows nothing.** GC can reclaim the transaction record of a
  committed holder after its write-back removes it from the collection record
  (ADR-079). If the load comes before that write-back, the load can show the
  holder while its record is already gone. A pending status that the monitor
  gives during the grace for a missing record therefore does not prove that
  the holder had not committed. ADR-111 makes sure that a reclaimed committed
  record does not come back as pending.
- **No new wait.** The change removes a wait and adds none, so it cannot make a
  wait cycle.

## Consequences

- A listing of a parent, and an open of one of its children, in a read-only
  transaction do not wait for a pending drop of a child, or for a pending
  create. They see the parent as it was before the change.
- A read-write transaction that lists the parent still takes a read lock, and
  the read lock request resolves the drop with wound-wait.
- The check costs one status read for each pending holder, or none when a
  cached status already satisfies the barrier. The wait also read the status.
  A holder that is not pending at the barrier pays this read and then the
  wait.
- In a load of a record, a pending topology freeze that the load keeps no
  longer ends the resolution. The load also resolves the directory writer. A
  body load can therefore help the write-back of a committed writer when the
  record also has a pending freeze. It does not wait for either holder.
- Read-only validation of a key read on a collection with a pending drop
  intent still waits for the drop.

## Alternatives considered

### Fence the nodes in parallel

A shorter fence makes the wait shorter, but the listing still waits for a
change that it does not need to see.

### Take the directory lock after the fence

This breaks the order of ADR-090, which takes the directory locks of an
identity before its key locks. The drop can also still be pending when the
validation runs, so the wait stays.

### Accept each pending status of the monitor

The monitor reports a missing record as pending during a grace. A committed
holder whose record GC reclaimed also has a missing record, so this can accept
bindings that a committed change already replaced.
