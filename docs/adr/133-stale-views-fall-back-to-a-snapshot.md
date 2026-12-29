# ADR-133: Stale views fall back to a snapshot

## Status

Proposed.

Refines [ADR-091](091-read-only-validation-locks-after-repeated-failures.md): a
stale read-only transaction takes a snapshot before it uses read locks. Refines
[ADR-126](126-writers-continue-through-a-backup.md) and
[ADR-132](132-direct-commits-stay-direct-while-a-backup-marks.md): an object can
have the marks of several instants, and an instant can mark only some objects.

## Context

A stale view costs almost nothing while its bound covers the states that it
knows. When the bound expires, it must find a new cut point. If another
database instance writes the same leaves all the time, no cut point covers all
the reads, and the validation fails. After three failures, the transaction takes
read locks. A read lock is a CAS on each busy leaf, and a reader on another
instance loses this race almost every time. With 200 writes/s on ten leaves, the
worst read of a view with a 5 s bound took 10 to 32 s.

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
2. It marks each object that the failed execution read, and each object that
   the last snapshot of the view served.
3. It waits for each writer that held a write lock on an object when the mark
   landed. It wounds a writer as a backup does.
4. It commits the instant identity. That commit is the instant.
5. It reads each marked object as it was at the instant, into memory.
6. It ends the copy identity. If the copy identity already has a final status,
   for example after an expired lease, it does not use the snapshot.

The body then runs on the snapshot without validation. If it needs an object
that the snapshot does not have, the transaction takes a new snapshot that also
has this object. After three snapshots, it uses read locks. It also uses them if
the snapshot is too large for its share of the cache, or if an object has no
room for its mark.

### A snapshot waits for the writers that its marks found

Writer T can lock a leaf just before the mark lands, and then lock a leaf that
the snapshot does not mark, after the instant. T saw no mark, so its record
says nothing about the instant, and the snapshot would count it as before the
instant. But a writer W can commit between these two locks, after the instant,
and T then follows W. The snapshot would have T and not W.

The CAS of the mark shows each such writer. When all of them have a final status
before the instant, a writer that saw no mark either finished its locks before
the instant, or wrote nothing that the snapshot shows. A backup needs no wait,
because it marks every object.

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

- GC keeps the instant record of a snapshot until its copy identity is final.
- A snapshot deletes its own instant bodies. The cleanup of instant bodies skips
  the bodies of a snapshot whose copy identity is pending.
- GC does not keep the records with values for a snapshot. If such a record is
  gone, the transaction takes a new snapshot.

### All views of an instance share its snapshots

A call can use a snapshot if the bound of its view covers the start of the
commit of the instant, and if the monotonic floor of the view is not after that
start. The transaction that took a snapshot can always use it, because the
instant is after the start of the call. When a call uses a snapshot, the floor
moves to the end of the reads of the snapshot. A writer before the instant can
commit until then. The view can continue to use that snapshot.

If calls used a snapshot, the instance renews it in the background at half of the
bound. A renewal first tries a cut point without marks. So the marks stop when
the writers stop.

## Consequences

- One query on a stale view gives consistent results with a stable latency, also
  on busy data. Writers pay nothing until a validation fails three times.
- Only the first read of a view waits, while the renewal keeps up. In a
  prototype without the wait for writers, the worst first read at 200 writes/s
  took 1.0 to 3.6 s.
- A bound shorter than the time of a snapshot, about 1 to 2 s on busy leaves,
  gives no stable latency: each call then takes its own snapshot.
- Below the limit of the leaves, a snapshot can take longer than the retries that
  it replaces: 0.6 s and 0.4 s in the prototype at 50 writes/s.
- A renewal of ten leaves takes about 14 to 24 writes.
- The marks of a snapshot last until its reads end. Direct commits on marked
  leaves are locked commits until the instant, and merges and drops of marked
  objects wait until the end.
- Each instance marks the leaves for itself. If more than four instances
  snapshot a leaf at the same time, the others use read locks.
- Strong read-only transactions do not change. Each one needs an instant after
  its start, so it cannot share a snapshot, and a mark must win the same CAS as a
  read lock.

`spec/tla/SnapshotInstant.tla` checks the wait, several instants, a snapshot
during a backup, and an expired snapshot.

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
- **Snapshots for strong reads.** The prototype made the worst strong read shorter
  under heavy contention and the typical one longer. It guarantees nothing.
