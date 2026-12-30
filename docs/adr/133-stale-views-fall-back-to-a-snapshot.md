# ADR-133: Stale views fall back to a snapshot

## Status

Proposed.

Refines [ADR-091](091-read-only-validation-locks-after-repeated-failures.md): a
stale read-only transaction takes a snapshot before it uses read locks. Refines
[ADR-126](126-writers-continue-through-a-backup.md) and
[ADR-132](132-direct-commits-stay-direct-while-a-backup-marks.md): an object can
have the marks of several instants, and an instant can mark only some objects. Adds a
kind of point to the monotonic floor of
[ADR-102](102-a-stale-view-orders-its-stale-read-only-transactions.md) and to the
cut of [ADR-103](103-a-stale-view-keeps-its-cut-point.md).

## Open problems

This draft is not correct yet. Both problems have one cause: a locked commit reads
a pending instant identity, and commits after the instant.

- A read-only transaction does not wait for a pending writer of a key. So it can
  see a writer after the instant, and miss a pending one that is before it. The
  snapshot then has only the second writer. The rule below for a change of a
  directory covers only a part of this. Backups have the same problem.
- A commit reads two instant identities at different times. So one snapshot can have
  T and not W, and another one W and not T.

## Context

A stale view costs almost nothing while its bound covers the states that it
knows. When the bound expires, it must find a new cut point. If another
database instance writes the same leaves all the time, no cut point covers all
the reads, and the validation fails. After three failures, the transaction takes
read locks. A read lock is a CAS on each busy leaf, and a reader on another
instance loses this race almost every time. On ten busy leaves, the worst read of
a view took many times its bound
([investigation](../../hack/perf/investigations.md#2026-12-29-a-stale-view-falls-back-to-a-snapshot)).

So the latency of a stale view depends on the writers of its data, which a
developer cannot see in the query. The usual workaround is to split the query,
and then its parts are no longer consistent with each other.

A backup already reads the state at one instant while writers continue. But it
marks every object, and its proof depends on that: a writer that saw no mark
took all its locks before the last mark, so before the instant.

## Decision

### The third failure takes a snapshot

A **snapshot** is the state of some leaves and collection records at one
instant, which one database instance keeps in memory. A stale read-only
transaction with a bound above zero takes a snapshot after its third failed
validation:

1. It writes the pending records of an instant identity and a copy identity.
2. It marks each leaf and collection record that the failed execution read, the
   recent leaves of the view (ADR-113), and the record of the collection of each
   of these leaves.
3. It waits for each writer that held a lock on an object when the mark landed.
   It wounds a writer as a backup does.
4. It commits the instant identity. That commit is the instant.
5. It reads each marked object as it was at the instant, into memory.
6. It ends the copy identity. If the copy identity already has a final status,
   for example after an expired lease, it does not use the snapshot.

The body then runs on the snapshot without validation. It finds the leaf of a key
by the key ranges of the leaves at the instant. If it needs an object that the
snapshot does not have, the transaction takes a new snapshot that also has this
object. The recent leaves are in each snapshot so that two different queries of a
view do not replace the snapshot of each other all the time. After three
snapshots, the transaction uses read locks. It also uses them if the snapshot is
too large for its share of the cache, or if an object has no room for its mark.

A leaf can split before its mark lands. So the mark follows the right siblings
and, below a root that became an index, the children, until the marked leaves
cover the key range that the leaf had in the failed execution. After the mark, a
split gives it to the new leaf, as for a backup.

### A snapshot waits for the writers that its marks found

Writer T can lock a leaf just before the mark lands, and then lock a leaf that
the snapshot does not mark, after the instant. T saw no mark, so its record
says nothing about the instant, and the snapshot would count it as before the
instant. But a writer W can commit between these two locks, after the instant,
and T then follows W. The snapshot would have T and not W.

The CAS of the mark shows each such writer. When all of them have a final status
before the instant, a writer that saw no mark either finished its locks before
the instant, or wrote nothing that the snapshot shows. A backup needs no wait on
its leaves, because it marks every object.

The wait covers each lock that can change what the snapshot shows: the write and
create locks of keys, the write lock of a directory, and the topology freeze and
the intents of a drop.

### The record of a collection orders its drop

A drop locks the record of the parent collection, which a snapshot does not
always mark. But a drop also puts its topology freeze on the record of the
collection that it drops, before its intents. For a snapshot, this freeze counts as
a lock. A drop that freezes the record before the mark ends before the instant. A
later drop sees the mark, and reads the instant identity after its last intent, so
its record says that it is after the instant.

A snapshot that finds a drop intent on a leaf reads the record of the drop. If the
drop is after the instant, the snapshot ignores the intent. If it committed before
the instant, the collection does not exist in the snapshot. The mark on the record
also stops the deletion of the leaves until the reads end.

### A change of a directory ends a pending snapshot

A read-only transaction does not wait for a pending create or drop of a collection
(ADR-120, ADR-127). So a transaction T that changes a directory can get a new
predecessor after it read the instant identity:

1. T sees the mark of a snapshot on a leaf, and finds the instant identity pending.
2. The instant commits. Then W commits a change of another marked object.
3. A read-only transaction sees the change of W, and not the one of T.
4. T commits.

T follows W, but only T is before the instant. The read-only transaction cannot see
this, because the directory of T need not have a mark.

So a locked commit that changes a directory wounds the copy identity of each
snapshot whose instant identity it finds pending. The snapshot then ends, and the
transaction that needs it takes a new one. A wait for the instant could close a
cycle, because the snapshot can wait for the same commit. Creates and drops of
collections are rare, so they seldom end a snapshot.

A collection that is created after the mark does not get the mark of a snapshot,
because the snapshot shows only the objects that it marked.

### An object can have several marks

The marks of an object are a list: at most one of a backup, and at most four of
snapshots. Each instant is independent of the others:

- The record of a locked commit lists each instant that the commit is after.
- The first change of an object after an instant keeps an instant body for that
  instant. One CAS can keep a body for several instants.
- A direct commit lands on a marked object only if its instance knows for each
  mark that the instant committed or the copy ended, or has a permit for it.
  Snapshots accept no participants, so before the instant of a snapshot the
  commit is a locked commit.

### Snapshots are not in the backup registry

Every instance would change the registry for each snapshot, and it is one
object. A mark tells whether it belongs to a backup or to a snapshot. Both
records of a snapshot exist before its first mark, so a missing record of a
snapshot means that the snapshot ended.

- The status read of a snapshot identity does not wound a missing record, as it does
  for other transactions. Without this rule, each old mark would cost a wait and
  leave a new record.
- GC keeps the instant record of a snapshot until its copy identity is final.
- A snapshot deletes its own instant bodies when it ends. It also deletes the
  bodies of other snapshots that ended: a stopped instance or a late create can
  leave some, and snapshots repeat more often than backups. Every cleanup of instant
  bodies skips the bodies of a snapshot whose copy identity is pending.
- GC does not keep the records with values for a snapshot. After the instant, a
  holder in a body has a final status or gets one, and only GC removes its record. If
  the record is missing, or another instance replaced it with a wound because it was
  missing, its value is not known. The transaction then does not use the snapshot,
  and takes a new one. It never reads such a holder as a writer that did not commit.

### All views of an instance share its snapshots

A call can use a snapshot if the bound of its view covers the start of the
commit of the instant, and if the monotonic floor of the view is not after that
start. The transaction that took a snapshot can always use it, because the
instant is after the start of the call.

When a call uses a snapshot, the floor moves to the end of the reads of the
snapshot, because a writer before the instant can commit until then. Later calls of
the view can use the same snapshot again while each call in between used it too.
After a call of the view returned from a cut point or from another snapshot, the
view cannot go back to the old one: that call can have seen a writer that the old
snapshot does not have. The floor alone does not show this, because a cut point
exactly at the floor does not move it. Clones of a view share this rule, as they
share the floor.

### The instance renews a snapshot in use

If calls used a snapshot, the instance renews it in the background at half of the
shortest bound among the views that used it. If no call used it since the last
renewal, it does not renew it. A renewal first validates the leaves at a fresh
barrier, without marks. If that succeeds, the barrier is the point that the bound
and the floor use, and no mark is necessary. So the marks stop when the writers
stop.

After a snapshot ends, the instance waits at least as long as that snapshot took
before it renews it. Else a short bound would keep a mark on the leaves all the
time, and merges could wait forever.

## Consequences

- One query on a stale view gives consistent results with a stable latency, also
  on busy data. Writers pay nothing until a validation fails three times.
- Only the first read of a view waits, while the renewal keeps up. With a bound
  shorter than about twice the time of a snapshot, it does not keep up, and some
  later reads wait too.
- When the writers are below the limit of the leaves, a snapshot can take longer
  than the retries that it replaces.
- Each renewal under writes costs at least one CAS for each leaf and each
  collection record, besides the records of its identities.
- The marks of a snapshot last until its reads end. Direct commits on marked
  leaves are locked commits until the instant, and merges and drops of marked
  objects wait until the end.
- Each instance marks the leaves for itself. If more than four instances
  snapshot a leaf at the same time, the others use read locks.
- Strong read-only transactions do not change. Each one needs an instant after
  its start, so it cannot share a snapshot, and a mark must win the same CAS as a
  read lock.

`spec/tla/SnapshotInstant.tla` checks the wait, the order of the locks and the
side, several instants, a snapshot during a backup, and an expired snapshot.
[`formal-model.md`](../guides/formal-model.md#model-of-a-snapshot) lists what it
does not check.

## Alternatives considered

- **Keep old versions of values.** Every write pays for it, also when nobody
  reads. [ADR-066](066-reject-timestamp-versioned-snapshot-history.md) and the ADRs after it
  describe such designs.
- **Mark only the leaves that made the validation fail, and check the others
  with their intervals.** A writer that touches only unmarked leaves has no side
  of the instant, so two of these leaves can disagree about it.
- **Mark every leaf, as a backup does.** It needs no wait for writers, but the
  cost grows with the database and not with the query.
- **Keep the copy identity pending until the bound expires.** The snapshot needs
  no memory, but leaves of a view in use then always have a mark, so merges can
  wait forever, and GC must keep more records.
- **Share snapshots between instances.** It limits the marks on a leaf with many
  readers. It needs a rule for the age of an instant of another instance, and can
  come later.
- **Snapshots for strong reads.** A prototype made the worst strong read shorter
  under heavy contention, and the read under light contention longer. It guarantees
  nothing.
- **Put a snapshot in the order of the view with the floor only.** A call at a cut
  point that does not move the floor can see a writer that the snapshot misses.
- **Mark the parent record, to see its drops.** The mark of a view on one collection
  would then change the commits of the creates and drops of all its siblings.
