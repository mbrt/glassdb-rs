# ADR-135: A lock holder waits only by priority

## Status

Accepted — implemented.

Refines [ADR-090](090-directory-holds-last-for-the-identity.md): waits for a directory
write holder and for a topology freeze use wound-wait. Refines
[ADR-024](024-hold-and-wait-conflict-resolution.md): a transaction does not keep its
locks while it waits for the split of a full leaf.

## Context

Wound-wait prevents a wait cycle because an older transaction never waits for a
younger one ([ADR-002](002-wound-wait-locking.md)). Three waits of a transaction that
can hold locks did not follow this rule:

- **Directory locks.** A request waited for each pending write holder and each pending
  topology freeze, also a younger one. ADR-090 prevented a cycle with the order of the
  locks. That argument breaks when a holder of a directory lock gets another reason to
  wait.
- **Validation under locks.** ADR-090 said that validation can wait for a topology
  freeze, and did not find a cycle there. There is one: an older transaction lists a
  collection and locks one of its keys. A younger drop freezes the collection, and
  waits for the key. Then the older transaction validates, finds the freeze, and waits
  for the drop. Both waited forever, because this wait has no time limit.
- **The split of a full leaf.** A transaction kept its locks while it waited for a
  split. The split has its own identity and priority, and it waits for older holders on
  the leaf, or for a drop to end. So the transaction could wait for itself: a replay
  keeps its locks on a leaf, and then adds keys that do not fit. It could also wait for a
  younger transaction, through the split. After 30 seconds, it failed with an error.

## Decision

A transaction that can hold a lock waits for another transaction only by priority.

- **Directory write holders and topology freezes use wound-wait**, in directory lock
  requests and in validation under locks. The address order of ADR-090 stays, because it
  prevents a cycle between transactions of equal priority. A drop of equal priority
  wounds the transaction that validates
  ([ADR-127](127-how-a-pending-drop-conflicts-with-other-transactions.md)).
- **A transaction releases its locks before it waits for a split.** It renews its
  identity, and the new identity waits before it takes a lock admission. The renewal does
  not lead to serial acquisition. A transaction that holds no locks keeps its identity.
  The time limit of the wait covers the renewals for a full leaf.

These waits do not follow the priority, and cannot be part of a cycle:

- A holder of a structural gate waits for no lock, so a transaction can wait for a
  younger gate ([ADR-044](044-cas-fenced-structural-gate.md)).
- A transaction that waits for a lock admission holds no locks
  ([ADR-125](125-locked-commits-take-a-lock-admission.md)).
- Merges and direct commits wait for no holder.
- A backup closes its list of participants only after it waited for the writers
  ([ADR-134](134-a-commit-before-the-backup-instant-lands-before-it.md)).

## Consequences

- The three wait cycles cannot occur.
- An older transaction that needs a directory, also only to list it, wounds a younger
  create or drop. The younger transaction replays its body, and a drop can lose the work
  of its fence.
- A transaction that finds a full leaf while it holds locks writes an abort record, and
  takes its locks again after the wait. If the leaf is still full, it does this again. A
  transaction with collection changes also replays its body. In this time, other
  transactions can lock its keys, so a replay can lose its read again.
- Transactions that wait for a full leaf do not block writers of other leaves.

## Alternatives considered

**Give the split the priority of the oldest transaction that waits for it.** The split
then wounds younger holders. But it does not wound the transaction that waits for it, and
a drop that froze the topology still blocks it.

**Let the split wound each holder.** A split would then wound older transactions that do
not need it, which breaks the order that prevents starvation.

**A time limit for validation.** It ends the cycle only after a delay, and a transaction
that waits for a slow drop would replay for no reason.
