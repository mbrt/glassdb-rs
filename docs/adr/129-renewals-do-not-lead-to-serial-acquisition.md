# ADR-129: Renewals do not lead to serial acquisition

## Status

Accepted.

Refines [ADR-024](024-hold-and-wait-conflict-resolution.md), which kept a limit
of three renewals as a secondary trigger of serial acquisition. Refines
[ADR-090](090-directory-holds-last-for-the-identity.md), whose renewals counted
toward that limit.

## Context

After three renewals of its identity, a transaction locks its leaves one at a
time, in serial acquisition. The limit comes from the first version of the
commit protocol. A transaction then aborted when it met a holder that it could
not wound, so two transactions of equal priority could abort each other without
end.

Since ADR-024, a transaction waits for such a holder and keeps its locks. A
renewal now almost always means that an older transaction wounded this one.
Serial acquisition does not prevent such a wound.

It does make the transaction slow. The transaction adds a round trip for each
leaf, and it holds the locks of the first leaves for all that time. After
several wounds it is also one of the oldest transactions, so the others wait for
it and cannot wound it.

In four runs of the `order-entry` experiment with probes, all renewals came from
wounds by other transactions. No transaction reached serial acquisition through
the other triggers. The effect of the limit in 60 s runs:

| | Runs | Mean transactions | p99 of `new-order-tx` |
| --- | --- | --- | --- |
| With the limit | 12 | 2,784 | 1.5 to 3.4 s |
| Without the limit | 8 | 2,800 | 1.3 to 1.8 s |

## Decision

The number of renewals does not lead to serial acquisition. These triggers stay:

- The deadlock timeout of a parallel acquisition.
- Repeated parallel acquisition passes that end in a conflict.
- A lock CAS that stays in doubt.

A transaction that changed to serial acquisition keeps it for its later
identities, as today.

## Correctness

Serial acquisition gives progress, not isolation, so only progress can change:

- **Different priorities.** Only an older transaction or an older structural
  worker can wound a transaction to take its lock. A renewal keeps the priority,
  and new identities are younger. So the number of older ones only decreases,
  and the transaction becomes the oldest one.
- **Equal priorities.** They wait for each other and do not wound. The deadlock
  timeout ends that wait and changes to serial acquisition.
- **A drop** wounds a holder of equal priority on a node of its collection
  ([ADR-127](127-how-a-pending-drop-conflicts-with-other-transactions.md)). The
  renewed writer finds the drop intent and waits for the drop.
- **An expired lease** lets any transaction wound the holder. The order of the
  locks has no effect on that.
- **A new directory lock** renews the identity (ADR-090) because the body needs
  one more directory. The order of the key locks has no effect on that.

## Consequences

- The slowest transactions under contention are faster. The throughput does not
  change.
- The count of renewals decides nothing any more. It stays only as a diagnostic.
- If a livelock exists that only the limit hid, it now lasts until the deadlock
  timeout or the limit on conflicts. The simulation must run with transactions
  of equal priority to look for one.

## Alternatives considered

- **Do not count only the wounds.** The other renewals do not need serial
  acquisition either, and the identity would have to keep the cause of each
  renewal.
- **Increase the limit.** This makes the slow case less frequent, but no value
  has a reason.
