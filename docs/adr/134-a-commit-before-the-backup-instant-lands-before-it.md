# ADR-134: A commit before the backup instant lands before it

## Status

Accepted — implemented.

Refines [ADR-126](126-writers-continue-through-a-backup.md): a status read after
the locks does not put a locked commit before the backup instant.
Refines [ADR-132](132-direct-commits-stay-direct-while-a-backup-marks.md): the
backup participants also cover locked commits, and each attempt accepts them.
[ADR-133](133-stale-views-fall-back-to-a-snapshot.md) applies the order rule to
snapshots, with wound-wait instead of participants.

## Context

In ADR-126, a locked commit T that reads a pending instant identity is before the
instant, also if its committed record lands after it. ADR-126 says that the locks
of T keep it in its place, because a read-only transaction between T and a later
writer fails its validation on the write lock of T, or sees the value of T.

That is not true. A read-only transaction does not wait for a pending writer, and
its validation accepts the current value under the lock of one. So this order is
possible:

1. T locks its keys and reads a pending status.
2. The backup instant comes.
3. W writes another key and commits. It is after the instant.
4. A read-only transaction R sees the write of W and the old values of the keys
   of T.
5. T commits.

The order is W, R, T, but the backup has T and not W. A pending create and a
pending drop have the same problem ([ADR-120](120-directory-readers-do-not-wait-for-pending-writers.md),
[ADR-127](127-a-pending-drop-does-not-block-readers.md)).

Only the order of the commits tells how a reader can order T and W. So the rule
must be about the time when a commit lands.

## Decision

A transaction is before the backup instant only if its commit lands before the
commit of the instant identity. Two rules together give this for locked commits.

**A locked commit on a marked object holds a permit of the backup participant of its
instance.** It gets the permit after its validation and its drop intents, and holds it
while it writes its committed record. As for a direct commit, the participant
acknowledges its wound only when each permit has ended. If a commit ends while its
record can still land, the participant wounds the transaction, so that it has a final
status.

Without an open participant, a locked commit on a marked object waits until its
instance joined, or until the instant identity has a final status. After the instant,
it is after it. A read-only transaction that locks its reads has no side, because a
backup holds nothing of it, so it does not wait.

**A mark waits for the writers that it finds.** A writer that locked its keys before the
mark does not know of the backup. So the backup waits for the final status of each
holder of a write lock that it finds on a leaf when the mark lands. The marks of
collection records already do this.

The backup closes the list of participants only after these waits. So it never waits
for a lock of a transaction that waits for the instant.

**Each attempt accepts participants.** ADR-132 has none in the last attempt. A locked
commit would then wait for the instant from the first mark, which can take hours. So a
backup now fails if an instance stops in each of its attempts, and the caller must
start it again.

## Consequences

- Writers pause around the instant. No commit on a marked object lands between the
  acknowledgement of its instance and the instant. In ADR-132, these commits only get
  slower. The pause depends on the wound checks of the participants and on a few round
  trips, and not on the size of the database.
- If an instance stops while the backup marks, that pause lasts one pending timeout
  longer, because the backup waits for its acknowledgement.
- The first commit of an instance on a marked object waits until the instance joined.
  Later locked commits before the instant no longer read the status of the instant
  identity.
- The marks of a leaf with a slow writer wait for that writer.
- ADR-126 says that a holder that the copy finds pending can be before the instant. Now
  it is always after the instant, or it does not commit.

## Alternatives considered

- **Read-only transactions wait for pending writers.** This keeps the rule of ADR-126.
  But readers must then know which locks can belong to a transaction from before the
  instant, and they wait for writers that ADR-120 and ADR-127 let them ignore.
- **Take the side from the commit time of the record.** Object stores give no order
  between the writes of two objects.
- **Let a locked commit without a participant fail.** The transaction then replays until
  the instant, which costs more than a wait.
- **Writers wait in the last attempt.** The backup then does not fail, but all writes on
  marked leaves stop until the marks end.
