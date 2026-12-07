# ADR-119: Membership writers share the membership lock

## Status

Accepted — implemented.

Amends [ADR-032](032-node-locking-and-coordinated-splits.md): membership
writers no longer exclude each other (`W∥W`), except a writer that also scans
the leaf. Keeps the per-holder rule of
[ADR-077](077-scans-decide-key-membership-from-the-leaf.md) and the direct
commit rule of [ADR-061](061-atomic-logless-single-leaf-commits.md).

## Context

ADR-032 makes the membership write lock of a leaf exclusive. It calls this a
simplicity trade-off: serializability needs only that a create or delete
conflicts with a concurrent range scan, and the key locks already make two
changes of one key conflict.

The cost shows when many writers create keys in one leaf. A direct commit that
changes the key membership gives way to a live membership writer (ADR-061). So
when one create falls back to the locked commit, for example because the leaf
is over its inline budget or behind a split gate, each later create in the
leaf also falls back and waits for the lock. The leaf then commits one create
in each coordinator round, and each of these creates writes a transaction
record, a lock, and a write-back.

## Decision

### Writers share the membership lock

The membership lock has four states: free, held by readers, held by writers,
and held by one exclusive holder. Readers share it with readers, and writers
share it with writers. A reader and a writer exclude each other.

- A range scan that takes the membership lock still waits for, or wounds, each
  live writer. A writer still waits for, or wounds, each live reader.
- A create or delete joins a membership lock that other live writers hold. Its
  CAS can remove the writers with a final status, as before.
- A direct commit that changes the key membership waits for no live writer. It
  still waits for live readers, an exclusive holder, the structural gate, and
  the drop intent.

### A writer that also scans holds the lock exclusively

A transaction that scans a leaf and creates or deletes keys in it reads the key
membership and changes it. It holds both a read and a write, so it excludes
every other holder until it ends. Otherwise two such transactions can each scan
the leaf, join the lock as writers, and commit creates that the other scan did
not see.

- The transaction waits for, or wounds, every foreign holder, and then holds
  the lock alone.
- A writer or a reader that comes later waits for, or wounds, it.
- A transaction that holds the lock as a writer and then scans the leaf, for
  example in a replay, becomes the exclusive holder in the same way.

### The other rules apply to each writer

- Each writer leaves the membership lock only together with its own write and
  create locks in the leaf, as ADR-077 states for one writer. Its removal does
  not change the other writers.
- Each install of a writer and each release of a writer advances the
  membership generation. An optimistic scan records each pending writer that it
  observes, and validation checks all of them (ADR-032).
- A structural gate quiesces each membership holder before it closes.

## Consequences

- Creates and deletes of different keys in one leaf commit in parallel. A
  direct commit no longer falls back only because another create holds the
  membership lock.
- A transaction that scans and writes one leaf still serializes with every
  other writer of the leaf, as before.
- A scan can wait for more writers at once. Wound-wait still bounds the wait:
  a scan wounds the younger writers and waits only for the older ones.
- A leaf can name more transactions in its membership lock, so a scan can read
  more transaction records. It reads them in parallel, with a bound.
- The leaf format gets one more lock type, for the exclusive holder. A leaf
  with more than one membership writer, or with an exclusive holder, is valid
  only from this change on.
- A direct create still falls back when the leaf is over its inline budget.
  Each of these creates pays for a locked commit, but it no longer makes the
  next creates wait.

## Alternatives considered

- **Per-key membership intents.** ADR-032 names this option: a create checks
  the readers of the membership lock and marks only its own key. It needs a new
  lock kind on each leaf entry. A shared writer state gives the same
  concurrency with the lock that exists.
- **Many locked creates under one coordinator round.** This removes the queue
  only for the writers of one instance. Writers in different instances still
  exclude each other.
- **Fewer fallbacks only.** A direct commit could write the value outside the
  leaf when the inline budget is full, and splits could close their gate for a
  shorter time. Each remaining fallback would still start the queue.
- **Exclude only other scanning writers.** A plain writer next to a scanning
  writer cannot form a cycle, because each path back to the scanning writer
  goes through one of its key locks. But the lock would need to mark which
  writers also scan, and the rule would be harder to check. A writer that both
  reads and writes the membership holding it alone is the usual rule.
