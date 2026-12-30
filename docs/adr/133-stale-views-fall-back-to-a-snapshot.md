# ADR-133: Stale views fall back to a snapshot

## Status

Proposed.

Refines [ADR-091](091-read-only-validation-locks-after-repeated-failures.md): a
stale read-only transaction takes a snapshot before it uses read locks. Refines
[ADR-126](126-writers-continue-through-a-backup.md) and
[ADR-132](132-direct-commits-stay-direct-while-a-backup-marks.md): an object can
have the marks of several instants, and an instant can mark only some objects. Applies
the order rule of [ADR-134](134-a-commit-before-the-backup-instant-lands-before-it.md)
to snapshots, with wound-wait instead of backup participants. Refines
[ADR-090](090-directory-holds-last-for-the-identity.md) and
[ADR-044](044-cas-fenced-structural-gate.md): waits for directory locks
follow the priority, and the wait for the split of a full leaf changes. Adds a
kind of point to the monotonic floor of
[ADR-102](102-a-stale-view-orders-its-stale-read-only-transactions.md) and to the
cut of [ADR-103](103-a-stale-view-keeps-its-cut-point.md).

## Open problems

This draft is not ready. These points are not agreed or not solved:

- **Validation under locks** waits for the topology freeze of a pending drop without a
  look at the priority. A younger drop can wait for the same transaction, and then both
  wait forever, also without a snapshot. Proposal: the older transaction wounds the drop.
- **The split of a full leaf** can wait for a lock of the transaction that waits for the
  split, for a younger holder, or for a younger drop. Proposal: a transaction releases its
  locks, with a new identity, before it waits for a split.
- **The limit of three snapshots** counts expired identities and not wounded ones, but the
  record of both has the same status. The owner needs a way to tell them apart.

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
instant, which one database instance keeps in memory. A stale read-only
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
5. It reads each marked object as it was at the instant, into memory.
6. It ends the copy identity. If the copy identity already has a final status,
   for example after an expired lease, it does not use the snapshot.

The body then runs on the snapshot without validation. It finds the leaf of a key
by the key ranges of the leaves at the instant. If it needs an object that the
snapshot does not have, the transaction takes a new snapshot that also has this
object. The recent leaves are in each snapshot so that two different queries of a
view do not replace the snapshot of each other all the time. After three
snapshots that it could not use, for example because an object is missing or an
identity expired, the transaction uses read locks. A snapshot that a writer wounded does
not count, because its priority makes sure that it succeeds later. It also uses them if the snapshot is
too large for its share of the cache, or if an object has no room for its mark.

A leaf can split or merge before its mark lands. So the marks must cover the key
range that the leaf had in the failed execution: they follow the right siblings and,
below a root that became an index, the children. If a merge removed the leaf, the
transaction finds the leaves of the range again from the root. After the mark, a
split gives it to the new leaf, as for a backup.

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

After the instant, the reads do not wait for a pending holder: it can only commit
after the instant.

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

### Every wait that can reach a snapshot follows the priority

Wound-wait prevents a deadlock only if no older transaction waits for a younger one. Two
waits break this rule today, and a snapshot can turn both into a deadlock:

- **Directory locks.** A transaction that needs a directory waits for its pending writer,
  also if that writer is younger. Then a snapshot can wait for an older creator, which waits
  for a younger creator, which waits for the snapshot. So a wait for a directory writer or a
  topology freeze now uses wound-wait, as key locks do. Between equal priorities, the
  address order of ADR-090 still prevents a cycle.
- **The split of a full leaf.** A writer that finds a full leaf keeps its locks and waits for
  a split. The split can wait for a younger holder on that leaf, which can wait for a
  snapshot, which waits for the writer. Only the time limit of the writer ends this, with an
  error. The solution is open, see above.

Some other waits do not follow the priority, and need no change:

- A writer waits for the structural gate of a leaf, also if the gate is younger. The holder of
  a gate waits for no lock and for no snapshot.
- A transaction that waits for a lock admission holds no locks, so no snapshot waits for it.
- Merges and direct commits wait for no holder. They stop, or change to a locked commit.
- A backup and its writers wait for each other without wounds. The backup closes its list of
  participants only after it waited for the writers, so this closes no cycle (ADR-134).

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
- A snapshot deletes its own instant bodies when it ends. It also deletes the
  bodies of other snapshots that ended: a stopped instance or a late create can
  leave some, and snapshots repeat more often than backups. Every cleanup of instant
  bodies skips the bodies of a snapshot whose copy identity is pending.
- GC does not keep the records with values for a snapshot. So the record of any
  transaction that a body names can be missing: a holder, the writer of a value
  outside the leaf, or the holder of a drop intent. If it is missing, or another
  instance replaced it with a wound because it was missing, its result is not known.
  The transaction then does not use the snapshot, and takes a new one. It never reads
  such a transaction as one that did not commit.

### All views of an instance share its snapshots

A call can start to use a snapshot if the bound of its view covers the start of the
commit of the instant, and if the monotonic floor of the view is not after that
start. If the last recorded point of the view is already this snapshot, the call needs
only the bound. The transaction that took a snapshot can always use it, because the
instant is after the start of the call.

When a call uses a snapshot, the floor moves to the end of the reads of the
snapshot, so later cut points of the view are after the instant.

A view can use the same snapshot for many calls, but it cannot go back to it. A call
at a cut point or on another snapshot can see a writer that the old snapshot does not
have, and the floor alone does not show this, because a cut point exactly at the floor
does not move it. So each call records its point in the view before it returns. As
soon as a call records another point, no call that starts later uses the old snapshot.
A call that already runs on it can end, because the two calls overlap, and it does
not make the old snapshot usable again. Clones of a view share this record, as they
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
- Commits on marked leaves pause until the instant. The pause depends on the time to
  mark the leaves of one query, and on the older writers that the snapshot finds. In
  the measurements, the writers of ten busy leaves paused for less than half a second at
  the median.
- A snapshot can wound a writer, which then replays its body. An older transaction
  that needs a directory, also only to list it, now wounds a younger create or drop.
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
