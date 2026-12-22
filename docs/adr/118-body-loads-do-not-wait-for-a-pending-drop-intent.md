# ADR-118: Body loads do not wait for a pending drop intent

## Status

Accepted.

Refines [ADR-047](047-transactional-collection-management.md) and
[ADR-090](090-directory-holds-last-for-the-identity.md).

[ADR-120](120-read-only-validation-does-not-wait-for-a-pending-directory-holder.md)
makes validation without locks not wait for a directory holder that is pending
at the barrier.
[ADR-127](127-how-a-pending-drop-conflicts-with-other-transactions.md) makes
validation with and without locks not wait for a drop intent whose holder is
pending at the barrier.

## Context

A drop installs its identity as a drop intent on each node of the collection
(ADR-047). A key read checks the drop intent of the leaf that it reads. Before
this decision, every key read waited for the final status of a pending intent.
This wait had no step bound, and it did not wound the drop.

A body replay after a failed validation keeps the key locks of its identity
(ADR-024, ADR-090). A drop fences the nodes of its collection one at a time.
When the drop finds a key lock of an older pending identity on a node, it waits
for that identity.

These two waits can make a cycle:

1. An older identity fails validation. Its body replays, and it keeps a key
   lock on leaf B of a collection.
2. A younger drop of that collection fences leaf A. Then it waits for the key
   lock on leaf B, because the holder is older.
3. The replayed body reads a key on leaf A, and waits for the drop.

Neither wait ends, and neither side wounds the other. ADR-090 removed the waits
of a replay for directory holders, but its argument for no wait cycle took the
read wait for a drop intent as safe.

## Decision

A load of a transaction body does not wait for a pending drop intent. This
applies to point reads and to scans. The load sees the collection as it was
before the drop: the pending drop has not removed it yet. A final status has the
same effect as before:

- A committed intent reports a stale collection handle.
- An aborted or wounded intent does not change the load.
- A blind-wounded intent needs a node observation after the wound (ADR-104).

These are the same rules that ADR-090 gives to directory loads of a body, and
that a key read follows for a pending key writer.

Validation continues to wait for a pending drop intent. Lock acquisition
continues to resolve the intent with wound-wait (ADR-047).

## Correctness

- **Serializability.** A body read is not a commit decision. Before the
  transaction commits, it validates the read. Validation reads the leaf again,
  and it waits for a pending intent. So a read of a collection that a drop
  removed cannot commit.
- **No wait cycle.** Optimistic validation holds no lock. Locked validation
  holds the key locks of the leaves that it reads, so a drop cannot fence these
  leaves before the transaction ends, and the validation finds no foreign
  pending intent. A write to the collection takes a key lock, and the lock
  request resolves the intent with wound-wait, with the deadlock timeout and
  the serial fallback of ADR-024. So a transaction that holds a lock waits for a
  drop only through wound-wait, which cannot make a cycle.

## Consequences

- The wait cycle between a body replay and a drop cannot occur.
- A body can read a collection while a drop of it is pending. If the drop
  commits, validation fails and the body replays, then gets a stale collection
  handle.

## Alternatives considered

### The drop wounds each key holder

The fence could wound a pending key holder of any age. This removes the
starvation guarantee of ADR-024 for the older transaction.

### Renew the identity when a replay finds a pending drop intent

The read could end the identity, so that its key locks go away. A body read
does not know its identity, so this needs new wiring through the reader. It
also loses the key holds, which ADR-090 kept for progress.

### Wait in bounded steps

The read could wait in steps and read the node again after each step, as other
holder waits do (ADR-024). The drop still waits for the reader, so the steps
never end. This is only a poll.
