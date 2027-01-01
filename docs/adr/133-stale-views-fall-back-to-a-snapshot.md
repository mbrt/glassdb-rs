# ADR-133: Stale views fall back to a snapshot

## Status

Accepted — implemented. [ADR-137](137-a-view-that-uses-snapshots-takes-a-new-one-after-a-miss.md)
changes which call takes a new snapshot after a miss.

Refines [ADR-091](091-read-only-validation-locks-after-repeated-failures.md): a
stale read-only transaction takes a snapshot before it uses read locks. Refines
[ADR-126](126-writers-continue-through-a-backup.md) and
[ADR-132](132-direct-commits-stay-direct-while-a-backup-marks.md): an object can
have the marks of several instants, and an instant can mark only some objects. Applies
the order rule of [ADR-134](134-a-commit-before-the-backup-instant-lands-before-it.md)
to snapshots, with wound-wait instead of backup participants. Relies on
[ADR-135](135-a-lock-holder-waits-only-by-priority.md) to prevent a deadlock. Adds a
kind of point to the monotonic floor of
[ADR-102](102-a-stale-view-orders-its-stale-read-only-transactions.md) and to the
cut of [ADR-103](103-a-stale-view-keeps-its-cut-point.md).

A snapshot reads the earlier states that the cache of
[ADR-036](036-decoded-object-cache-with-bounded-freshness.md) keeps
([ADR-136](136-a-replaced-state-stays-until-the-cache-evicts-it.md)). The disk cache of
[ADR-045](045-optional-persistent-encoded-body-l2-cache.md) now keeps earlier states too,
and [ADR-116](116-an-evicted-state-that-reads-use-goes-to-the-persistent-cache.md) also
applies to them.

## Context

A stale view costs almost nothing while its bound covers the states that it
knows. When the bound expires, it must find a new cut point. If another
database instance writes the same leaves all the time, no cut point covers all
the reads, and the validation fails. After three failures, the transaction takes
read locks. A read lock is a CAS on each busy leaf, and a reader on another
instance loses this race almost every time. On ten busy leaves, the worst read of
a view took 2 to 6 times its bound
([investigation](../../hack/perf/investigations.md#2026-12-29-a-stale-view-falls-back-to-a-snapshot)).

So the latency of a stale view depends on the writers of its data, which a
developer cannot see in the query. The usual workaround is to split the query,
and then its parts are no longer consistent with each other.

A backup already reads the state at one instant while writers continue. It marks
every object, and each instance that writes joins it. Both cost too much for one
query.

## Decision

### The third failure takes a snapshot

A **snapshot** is the state of some leaves and collection records at one
instant, which one database instance keeps in its cache. A stale read-only
transaction with a bound above zero takes a snapshot after its third failed
validation:

1. It writes the pending records of an instant identity and a copy identity.
2. It marks each leaf and collection record that the failed execution read, the
   recent leaves of the view (ADR-113), and the record of the collection of each
   of these leaves.
3. It waits for each writer that held a lock on an object when the mark landed, or
   wounds it.
4. It commits the instant identity. That commit is the instant. If a writer wounded
   the instant identity before that, the transaction takes a new snapshot.
5. It reads each marked object as it was at the instant, into the cache.
6. It ends the copy identity. If the copy identity already has a final status,
   for example after an expired lease, it does not use the snapshot.

The body then runs on the snapshot without validation. It finds the leaf of a key
by the key ranges of the leaves at the instant. If it needs an object that the
snapshot does not have, the transaction takes a new snapshot that also has this
object. The recent leaves are in each snapshot so that two different queries of a
view do not replace the snapshot of each other all the time. After three
snapshots that it could not use, the transaction uses read locks. A snapshot that the
transaction needed counts if it does not have all the objects, or if it failed after
more than one pending timeout. So each expired identity counts, because a peer lets an identity expire only after one
pending timeout. A snapshot that a writer wounds earlier does not count, because its
priority makes sure that it succeeds later. It also uses them if an object has no
room for its mark.

A leaf can split or merge before its mark lands. So the marks must cover the key
range that the leaf had in the failed execution: they follow the right siblings and,
below a root that became an index, the children. If a merge removed the leaf, the
transaction finds the leaves of the range again from the root. After the mark, a
split gives it to the new leaf, as for a backup.

A call that starts on a shared snapshot can also need an object that the snapshot does
not have, for example a new child collection, or an object that the cache lost. It then
runs again without a snapshot, and takes one only after three failed validations, as a
call that starts without one. If the shared snapshot answered none of the reads, the call
validates them without another run. So
a call never makes writers wait only because it found a shared snapshot.

A validation can also find that a collection was dropped. It counts as one failed
validation, for each read-only transaction that holds no locks. Before, such a
transaction used read locks immediately.

### A commit before the instant lands before it

As in ADR-134, a transaction is before the instant only if its commit lands before
the commit of the instant identity. Two rules give this:

- **The snapshot settles the writers that its marks found.** The CAS of a mark shows
  each writer that locked the object earlier, and so does not know of the snapshot.
  The snapshot commits its instant only when each of them has a final status.
- **A locked commit that found the mark of a pending snapshot does not land before
  the instant.** After its last lock and its validation, it waits until the instant
  identity has a final status. If the instant committed, its record says that it is
  after the instant.

These rules cover each lock that can change what the snapshot shows: the write and
create locks of keys, the write lock of a directory, and the topology freeze and
the intents of a drop. A read-only transaction that locks its reads does not wait,
because a snapshot shows nothing of it.

The time when a commit lands is one order for all instants. So two snapshots never
disagree about the order of two writers, and no writer needs a special rule, for
example for a change of a directory.

So the writers that the marks found, and that committed, are the only holders at the
instant that are before it. The reads need no status of another holder: it is after the
instant, or it did not commit.

### Wound-wait decides between a snapshot and a writer

Both rules can wait, so a writer of two marked leaves can wait for the snapshot while
the snapshot waits for the writer. Wound-wait prevents this, as it does for locks:

- The snapshot wounds a writer that it finds if the snapshot has priority, and else
  waits for it.
- A writer that has priority over the snapshot wounds the instant identity instead of
  waiting. If the wound loses to the commit of the instant, the writer is after the
  instant.

If both have equal priority, the snapshot goes first. A commit waits for the pending
snapshots before it takes a permit of a backup participant, so it does not hold up a
backup during that wait.

**A snapshot has a head start of one pending timeout.** Its priority is the start of
the transaction that needs it, or of the renewal, minus the pending timeout of the
database. A wounded snapshot starts again with the same priority.

Without the head start, snapshots fail when they are most necessary. If the writers of
a leaf wait in a queue, almost all of them are older than the snapshot, and each one
wounds it. With it, a writer that loses again and again gets priority over the snapshots of
all transactions that start one pending timeout after it, because it keeps its own
priority. So snapshots can hold back a writer for about as long as a stopped instance can.

The identities of the snapshot carry this priority, as a renewed identity carries the
priority of its transaction. The mark names them, so a writer needs no other data to
compare.

### Lock holders already wait only by priority

Wound-wait prevents a deadlock only if every transaction that holds locks waits by
priority. ADR-135 gives this rule. Its exceptions stay correct with snapshots:

- The holder of a structural gate waits for no snapshot.
- A transaction that waits for a lock admission or for the split of a full leaf holds no
  locks, so no snapshot waits for it.
- A backup and its writers wait for each other without wounds, and that closes no cycle
  with a snapshot. `spec/tla/SnapshotInstant.tla` checks this case.

### The record of a collection orders its drop

A drop locks the record of the parent collection, which a snapshot does not
always mark. But a drop also puts its topology freeze on the record of the
collection that it drops, before its intents, and a snapshot marks that record. So
the snapshot finds a drop that is in progress, and a later drop finds the mark.

A snapshot that finds a drop intent on a leaf reads the record of the drop. If the
drop committed before the instant, the collection does not exist in the snapshot. If
the drop is pending or after the instant, the snapshot ignores the intent. The mark on
the record also stops the deletion of the leaves until the reads end.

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
  commit is a locked commit, and it waits or wounds as above.

### Snapshots are not in the backup registry

Every instance would change the registry for each snapshot, and it is one
object. A mark tells whether it belongs to a backup or to a snapshot. Both
records of a snapshot exist before its first mark, so a missing record of a
snapshot means that the snapshot ended.

- The status read of a snapshot identity does not wound a missing record, as it does
  for other transactions. Without this rule, each old mark would cost a wait and
  leave a new record.
- GC keeps the instant record of a snapshot until its copy identity is final.
- A snapshot deletes its own instant bodies when it ends. At most once each minute, an
  instance then also deletes the bodies of other snapshots that ended: a stopped
  instance or a late create can leave some, and snapshots repeat more often than
  backups. This pass lists the bodies of all instants, also those of a running
  backup, so not each snapshot does it. Every cleanup of instant
  bodies skips the bodies of a snapshot whose copy identity is pending.
- GC does not keep the records with values for a snapshot. So the record of a
  transaction that committed before the instant can be missing: a holder, or the writer
  of a value outside the leaf. If it is missing, or another instance replaced it with a
  wound because it was missing, the value is not known. The transaction then does not use
  the snapshot, and takes a new one. It never reads such a transaction as one that did
  not commit.

### All views of an instance share its snapshots

A call can start to use a snapshot if the bound of its view covers the start of the
commit of the instant, and if the monotonic floor of the view is not after that
start. If the last recorded point of the view is already this snapshot, the call needs
only the bound. The transaction that took a snapshot can always use it, because the
instant is after the start of the call.

When a call uses a snapshot, the floor moves to the end of the reads of the
snapshot, so later cut points of the view are after the instant.

An instance can have several snapshots, for queries that read different objects. A new
one replaces the ones whose objects it has. An instance takes one snapshot at a
time, so that it has one mark on each object, and calls that need the same objects share
one. A task of the instance takes it, so a caller that stops to poll its call does not
hold up the other calls or the writers.

A view can use the same snapshot for many calls, but it cannot go back to it. A call
at a cut point or on another snapshot can see a writer that the old snapshot does not
have, and the floor alone does not show this, because a cut point exactly at the floor
does not move it. So each call records its point in the view before it returns. As
soon as a call records another point, no call that starts later uses the old snapshot.
A call that already runs on it can end, because the two calls overlap, and it does
not make the old snapshot usable again. Clones of a view share this record, as they
share the floor.

### The cache holds the objects of a snapshot

If nothing changed an object after the instant, its current state is also its state at the
instant. Else its instant body has that state. A snapshot reads both from the ordinary entries of the cache. So
its objects share the budget and the eviction of the cache with all other objects, it has no
memory limit of its own, and an unchanged leaf has one copy.

An instant body never changes, so the cache keeps it as any other object. The deletion at the
end of the snapshot removes the body only from the backend. If the cache loses the body after
that, the snapshot does not have the object any more.

A writer can replace the state of the object itself. So a snapshot names this state by its path
and its revision, and nothing else keeps the state:

- **In memory, it is an earlier state** (ADR-136). It stays until the cache evicts it, and a
  read of the snapshot gives it a second chance.
- **On disk, a replaced record also stays.** A newer record of the same path marks the old
  one as superseded, and an ordinary read ignores it. A read by revision can still find it.
  When an index bucket is full, its oldest superseded record goes first. When the memory
  evicts an earlier state that a read used after its replacement, the state goes to the disk.
- **The backend supplies the state only while it is the current one.** If none of the three
  has the revision, the snapshot does not have the object any more. A transaction that needs
  a snapshot then takes a new one, also if the body read nothing before.

A state at the instant can name a holder that committed before the instant. The snapshot
keeps the list of these holders, and a read takes what they wrote from their transaction
records.

The instance keeps the list of the objects of a snapshot, with their key ranges, outside
the cache. So it knows which objects the snapshot had. It drops this list when a newer
snapshot replaces the snapshot, or when no view can start to use it any more.

### The instance renews a snapshot in use

If calls used a snapshot, the instance renews it in the background at half of the
shortest bound among the views that used it. If no call used it since the last
renewal, it does not renew it. A renewal first validates the leaves at a fresh
barrier, without marks. It succeeds if no value, no key membership, and no directory
changed, and no writer holds a lock. Then the barrier is the point that the bound
and the floor use, and no mark is necessary. So the marks stop when the writers
stop, and the marks of other instances do not make a renewal fail. If the cache lost an
object of the snapshot, the renewal takes a new snapshot.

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
- Commits on marked leaves pause until the instant. The pause depends on the time to
  mark the leaves of one query, and on the older writers that the snapshot finds. In
  the measurements, the writers of ten busy leaves paused for less than half a second at
  the median.
- A snapshot can wound a writer, which then replays its body.
- If an instance stops between its marks and its instant, younger writers of these
  leaves wait until the lease of the instant identity expires, as they do for a stopped
  holder of a lock. Older writers wound the identity at once.
- If writers wait in a queue for longer than the pending timeout, they wound the
  snapshots, and stale reads are slow again. A shorter pending timeout makes this more
  likely. The clock skew between instances changes the head start, as it changes each
  priority. It changes only the speed.
- The marks of a snapshot last until its reads end. Until then, merges of marked leaves
  wait, and so does the deletion of the objects of a dropped collection. The drop itself
  waits only for the instant.
- A snapshot competes with the current states for the cache.
- If the cache cannot keep all the objects of one query, and writers replace the evicted
  ones, no snapshot is usable, and the query uses read locks after three snapshots. Each
  call of such a query repeats this, and each snapshot pauses the writers of its leaves. The disk cache makes this less likely, but it
  guarantees nothing: it can skip a write when it is busy.
- A value outside the leaf is only in the record of its writer, and each read of the key
  finds it there. GC can delete the record while the snapshot is in use, if a newer value
  replaced the one in it. If the cache does not have the record then, the snapshot does not
  have the value any more.
- The disk cache keeps records of replaced states, which use its space until a newer
  record needs it.
- Queries of one instance that need different snapshots at the same time wait for each
  other.
- Each instance marks the leaves for itself. If more than four instances
  snapshot a leaf at the same time, the others use read locks.
- Strong read-only transactions do not change. Each one needs an instant after
  its start, so it cannot share a snapshot, and a mark must win the same CAS as a
  read lock.

`spec/tla/SnapshotInstant.tla` checks both waits, that wound-wait prevents a
deadlock, also with a directory lock, several instants, a snapshot during a backup, and an expired snapshot.
[`formal-model.md`](../guides/formal-model.md#model-of-a-snapshot) lists what it
does not check.

## Alternatives considered

- **Keep old versions of values.** Every write pays for it, also when nobody
  reads. [ADR-066](066-reject-timestamp-versioned-snapshot-history.md) and the ADRs after it
  describe such designs.
- **Mark only the leaves that made the validation fail, and check the others
  with their intervals.** A writer that touches only unmarked leaves has no side
  of the instant, so two of these leaves can disagree about it.
- **Mark every leaf, as a backup does.** The cost grows with the database and not with
  the query.
- **Always wound the writers.** The reads were about as fast as with the head start, but
  nothing limits how often a slow writer loses.
- **Wound-wait without a head start.** Under heavy contention, one read needed 30
  attempts, and with transfers the worst reads were about as slow as with read locks.
- **Backup participants (ADR-132) for snapshots.** They wound no writer. But each snapshot
  then changes a shared list and waits for the other instances, and a commit needs a
  permit for each pending snapshot. Reads were slower.
- **A head start from the staleness bound, or a new setting.** The first read of a view
  has no time to try again, for any bound. So a smaller head start for a larger bound would
  make a view with more freedom slower. A setting needs a value that the developer cannot
  know.
- **A head start from the time when a reader starts to wait.** A renewal would then have
  less priority while the old snapshot is still valid. It can come later without a change
  of the writers, because they compare with the identity that the mark names. Its effect on the writers
  is not measured.
- **A separate memory limit for snapshots.** It needs a value that fits no workload well,
  it does not use free space of the cache, and the disk cache cannot help. A query above
  the limit always uses read locks.
- **Entries of their own for the objects of a snapshot, with the values of the writers
  filled in.** A read then needs no transaction record. But the cache holds a second copy of
  each leaf, also of an unchanged one, which the backend cannot supply again. All values of a
  leaf are one entry, so large values make it too large for the cache. Without a disk
  cache, such a query used read locks more often. The cache also needs a second kind of
  state, with rules of its own.
- **A rule that keeps the states of a snapshot while a view can use it.** The cache then
  needs a registry of these states and a record of their own on disk. The use of a state
  already decides how long it stays.
- **Take a new snapshot immediately after a miss on a shared one.** The call saves up to
  three failed validations. But each snapshot makes the writers of its objects wait, also
  if an ordinary run would succeed. When views with different reads shared busy leaves, this
  decreased the throughput to a tenth in some runs.
- **Keep the copy identity pending until the bound expires.** The backend then keeps the
  states at the instant, and an evicted one can load again. But leaves of a view in use then always have a mark, so merges can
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
