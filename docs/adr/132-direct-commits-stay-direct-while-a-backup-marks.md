# ADR-132: Direct commits stay direct while a backup marks

## Status

Accepted — implemented.

Refines [ADR-126](126-writers-continue-through-a-backup.md): a direct commit on a
marked leaf no longer always takes the locked commit before the backup instant.
The other rules of ADR-126 do not change.
[ADR-134](134-a-commit-before-the-backup-instant-lands-before-it.md) extends the
participants to locked commits, and to the last attempt.
[ADR-133](133-stale-views-fall-back-to-a-snapshot.md) lets an object have the marks
of several instants. A direct commit needs a permit for each pending one.

## Context

A direct commit is one CAS and has no record. ADR-126 lets it commit on a marked
leaf only after its database instance knows that the instant identity committed.
Until then, it takes the locked commit, which needs several round trips. A backup
of a large database marks for hours, and for all that time the most common writes
run at a fraction of their speed.

A status read before the CAS does not help. The backup instant can fall between
the read and the CAS, and then the direct commit lands on the wrong side.

The rule must also work for more than one instant at a time. A read-only
transaction at an instant can use the same marks and instant bodies later, and
several of these instants can overlap.

## Decision

### Instances join the backup, not transactions

A database instance that meets the mark of a pending instant identity joins it
with a **backup participant**. The participant is a transaction identity with a
lease, and the backup registry lists it with its instant identity. One
participant serves all direct commits of the instance until the instant.

While its participant is open, the instance gives a permit to each direct commit
on a marked leaf. The commit stays one CAS, and it is before the instant. An
instance without an open participant takes the locked commit, as in ADR-126.

### The backup stops the participants before its instant

After its last mark, the backup does these steps:

1. It closes the list of participants in the registry. No instance can join after
   that.
2. It wounds each listed participant.
3. It waits until each one acknowledges its wound, and then commits the instant
   identity.

A participant that finds its wound gives no more permits. It waits until each
permit ends, and then acknowledges as any owner does, with the status `Aborted`
([ADR-059](059-fence-retired-transaction-publications.md)). So no direct commit
from before the instant can land after it.

A permit can end while its CAS can still land, for example when the caller drops
the transaction. The participant then rewrites that leaf. The rewrite changes the
node sequence, so the old CAS cannot land
([ADR-105](105-a-node-state-never-repeats.md)).

### A silent participant makes the backup mark again

An instance can stop or lose its connection, and then its CAS can land at any later
time. The backup waits for an acknowledgement for one pending timeout. If none
comes, the backup drops the instant identity and marks each object again with a new
one. Each new mark is a CAS on the leaf, so it fences every older CAS.

The number of attempts is bounded, as it is for an expired lease in ADR-126. The last
attempt accepts no participants, so instances that stop cannot make it fail. All
direct commits on marked leaves take the locked commit in that attempt.

### Participants belong to one instant identity

A participant proves the side of its direct commits for one instant identity only. If
a leaf can have the marks of several pending instants, a direct commit needs one
permit for each of them, and else it takes the locked commit. The instants do not wait
for each other. Only backups use the rule now, and one backup runs at a time, so the code
handles one mark for each leaf.

## Consequences

- Direct commits on marked leaves stay one CAS for almost the whole time of the
  marks. The first commits of an instance after it meets a mark still take the locked
  commit, until its participant is open.
- A short slow period remains around the instant. From the close of the list until
  the instant, direct commits on marked leaves take the locked commit. The length of the
  period depends on the round trips of the close, the acknowledgement, and the
  commit. It does not depend on the size of the database. If a participant stays
  silent, the period lasts one pending timeout longer, and all direct commits on marked
  leaves take the locked commit for that time.
- An instance that crashes while the backup marks can double the time of the marks.
- While a backup marks, each instance that writes reads two records at a short fixed
  interval. Each join costs one record and one registry write.
- The records of the participants name the copy identity, so GC keeps them until the
  backup is no longer listed.

## Alternatives considered

- **Fence the leaves instead of the instances.** The backup can visit each leaf a second
  time after the last mark. That doubles the marks for every backup, and the time
  between the two visits has the same problem again.
- **One identity for each direct commit.** It needs a record for each commit, which is the
  cost that the direct commit avoids.
- **Wait for the lease of a silent participant, and then commit.** A lease does not stop a
  CAS that is already in flight. The mutant `MutantBackupInstantNoRemark` shows the
  wrong order.
- **Hold direct commits between the close and the instant.** All direct commits on marked
  leaves then stop for that time, and the throughput around the instant is about the same.
- **Mark again only the leaves that the silent participant wrote.** Nobody else knows
  these leaves. A second visit to only the leaves that had their mark before the
  participant went silent can be cheaper, and can come later.
