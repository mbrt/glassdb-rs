# ADR-126: Writers continue through a backup

## Status

Accepted. [ADR-132](132-direct-commits-stay-direct-while-a-backup-marks.md)
refines the backup side of a direct commit before the instant.
[ADR-134](134-a-commit-before-the-backup-instant-lands-before-it.md) refines the
backup side of a locked commit.
[ADR-133](133-stale-views-fall-back-to-a-snapshot.md) lets an object have the marks
of several instants.

Supersedes the parts of
[ADR-122](122-a-backup-freezes-every-leaf-at-one-instant.md) that stop
writes: the leaf freeze, the backup freeze, the freeze identity, and the GC
walk that removes leftover leaf freezes. It keeps the copy identity, the
backup registry, the logical format, and the restore of ADR-122. It does not
reopen [ADR-066](066-reject-timestamp-versioned-snapshot-history.md),
[ADR-067](067-reject-backend-versioned-snapshot-ingestion.md), or
[ADR-068](068-reject-demand-activated-dependency-checkpoints.md).

## Context

ADR-122 stops the writes on each leaf from its leaf freeze to the backup
instant. The pause grows with the number of leaves, divided by the rate of
the freezes. The `backup` perfbench experiment shows that more freezes in
flight raise the rate much less than in proportion.

The target is the largest logical database of
[Postgres under production load](../guides/postgres-production-load.md), the
job-execution database. Its log table alone has tens of millions of leaves.
Even at the write limit of one S3 partition, the freezes of that many leaves
take hours. No freeze rate gives a short pause at that size. The frozen bodies
that ADR-122 keeps in memory also grow with the size of the database.

The backup still needs the state at one instant, with the order that ADR-122
states: a transaction that finished before the instant is in the backup, and
a transaction that started after it is not. GlassDB keeps no history, and
commits read no shared object. So an object must keep its state at the
instant when a writer changes it after the instant, and each writer must know
on which side of the instant it commits.

## Decision

### The backup instant is one write

A backup has two identities. The commit of the instant identity is the
backup instant. The copy identity stays as in ADR-122: it pins the records
that the backup reads, until the copy ends. The backup does these steps:

1. It writes the pending records of both identities, and adds the copy
   identity to the backup registry.
2. It puts a backup mark on each collection record and each leaf. The mark
   names both identities. A mark changes no key and wounds no holder, so writes and
   reads continue.
3. When every object has a mark, it commits the instant identity. That
   commit is the backup instant.
4. It copies the state at the instant, and writes the manifest last.
5. It aborts the copy identity. A mark has an effect only while its copy
   identity has no final status.

Only one backup runs at a time. A backup that finds a pending copy identity in
the registry fails.

### Each writer takes a backup side

A writer that changes a marked object takes a side of the backup instant. The
record of a locked commit keeps the side. A direct commit has no record and
needs none, because it commits on a marked leaf only after the instant:

- A locked commit reads the status of the instant identity after it holds all
  its locks, and before its validation. It reads at a fresh barrier, unless
  it already knows a final status. If the identity is pending, the writer
  takes the side before the instant. If it is committed, the writer takes the
  side after it.
- A locked commit that locked no marked object is before the instant: it took
  each lock before the last mark, so before the instant.
- A direct commit on a marked leaf takes the locked commit while it does not
  know that the instant identity committed. After the instant, a direct
  commit is after it, and stays a direct commit.

An instant identity whose lease expires is wounded by the status read, as any
pending identity is. The marks of an identity that did not commit have no
effect.

The side is a place in the order of the transactions, not the time of the
commit. A writer T that reads a pending status can commit after the commit of
the instant identity, and it is still on the side before the instant: the copy
finds its lock and waits for its record. The status can change right after the
read, but T holds all its locks from before the read until its write-back. A
writer U on the side after the instant read the status after T did. So U did
not finish before T started. If U locked a key of T first, T took that lock
after U released it, so after the instant, and then T would read a committed
status. If U locks a key of T later, U follows T. A read-only transaction
between them fails its validation on the write lock of T, or sees the value of
T. So the read needs no fence: the locks hold T in its place from the read to
the commit.

The read after the locks is the rule that keeps the order. Suppose that a
locked writer T reads the status before its locks, sees it pending, and locks
a key after the instant. A transaction U that read that key and committed
after the instant then serializes before T, so a backup with T and without U
is not the state at one instant. A direct commit is one CAS, and its status
read is a separate read. So a direct commit that read a pending status can
land after a writer that is after the instant, and after a read-only
transaction that saw that writer. The model
`spec/tla/BackupInstant.tla` finds both orders.

### A changed object keeps its instant body

The first change of a marked object after the instant keeps its instant body:
the body before the change, with its holders. The writer creates the instant
body as an object of the backup instant, and then sends its CAS. The path of
the object comes from the instant identity, the object, and the sequence
number of the body that the writer read. The CAS puts that sequence number on
the mark. The copy reads only the instant body with the sequence number of the
mark, so it reads the body of the CAS that landed.

The create and the CAS are two operations. A writer can create an instant
body from a stale view of the object, and then its CAS fails. A later writer
then lands the first change from another view. One path for each object would
keep the body of the first create, not the body of the CAS that landed, and
the stale body can miss a lock that a writer before the instant took. The
sequence number gives each view its own path. A body of a CAS that failed
stays under a path that the copy does not read.

Later changes keep the instant body as it is. A change of the locks only, such
as a lock or a release of a read lock, keeps nothing. A writer before the
instant keeps nothing either. Its lock is in the instant body, and the copy
resolves it through its record.

A split moves keys after the instant. It keeps the instant body of the source
node. A node that a split creates after the instant has no state at
the instant, and the walk of the copy does not reach it. A node that a split
creates before the instant gets the mark of its source. If the source gets its
mark after the split created the node, the split marks the node before it
links it.

Merges and drops wait from the first mark until the copy ends, because they
remove nodes that the copy reads. A create continues: the new collection gets
the mark of its parent record, and its creator takes a backup side through
the directory lock on the parent record.

### The copy streams the state at the instant

After the instant, the copy walks the collections and the leaves as they were
at the instant. For each object, it reads the instant body if the mark names
one, and else it uses the current body. In each body:

- A holder that committed before the instant gives its value.
- A holder that committed after the instant, or that has no commit, gives the
  current value of the key.
- The copy wounds a pending holder. The holder then gives no value, on
  either side.

The copy reads each leaf once, in key order, and writes chunks as it goes. It
keeps at most the leaves of its reads in flight in memory. GC keeps the
records that the bodies name while the copy identity is pending, as in
ADR-122.

A writer removes a mark in its own CAS when it knows that the copy identity of
the mark is final. It knows that from a status read, or from a final status
that it already knows. The mark of the next backup replaces an old mark on an
object that nobody changed. No GC walk removes marks.

So marks name the identities of a backup after its copy ends. A mark has an
effect only while the backup registry lists its backup, and GC keeps the
records of the identities of a listed backup:

- The registry lists a backup from before its first mark.
- A backup replaces the mark of each ended backup on each object that it
  visits, before its instant commits. After that commit, it removes from the
  registry each listed backup that has ended. A backup that is still pending
  stays listed. The order of the backups does not depend on clocks.
- The records of dropped collections, index nodes, and drained leaves can keep
  the mark of a backup that is no longer listed. A writer reads the registry
  before it reads the status of a mark, so it never reads a deleted record.
  The status read is then the same as for any transaction.

When its copy ends, a backup deletes the instant bodies. A full GC does the
same, so the next backup or a full GC deletes the bodies that a stopped backup
leaves. Each lists one page of bodies at a time, and then deletes the listed
ones if no copy identity in the registry is pending. A backup that registers
after that check creates its instant bodies after it, so the page does not have
them.

## Consequences

- Writes do not pause. The time of a backup no longer limits the size of the
  database.
- While the backup marks, a direct commit on a marked leaf takes the locked
  commit, which takes several writes instead of one CAS
  ([Postgres under production load](../guides/postgres-production-load.md)).
  A locked commit on a marked object also reads the status of the instant
  identity, which adds one round trip. The marks take about as long as the
  freezes of ADR-122: hours for the target database. After the instant, each
  database instance reads the status once before its first commit on a marked
  object, and later knows it as final. The first change of each object after
  the instant writes one more object before its CAS, and a writer reads the
  status of the copy identity before it removes a mark.
- Each backup costs one CAS for each object and one read for each leaf, plus
  the reads of the external values. Each object that changes during the copy
  costs one more object, two more reads, and one delete.
- The size of a node does not change during a backup, so the node size limits
  and the splits do not count instant bodies.
- Memory stays bounded at any database size.
- Merges and drops wait for the whole backup, which can take hours. Splits and
  creates continue.
- GC keeps the records of the identities of each listed backup: the copy
  identity and each instant identity that the backup tried. The registry lists
  the last backup whose instant committed, each backup that was pending at that
  instant, and each backup after it. If the removal after an instant fails,
  the entries stay until the next instant. That costs one more registry write
  for each backup.
- A writer that does not know the state of a mark reads the registry before
  the status, which adds one round trip. An instance reads them until it knows
  that the instant committed, and later only for a mark whose copy it does not
  know as final.
- GC keeps the committed records with writes for as long as the copy runs, as
  in ADR-122. On a large database the copy runs for hours, so this garbage
  grows for hours.
- A transaction that holds a lock when the copy reaches its leaf can be
  wounded, and then it replays.
- The backup format and the restore do not change.
- The backup mark, the backup side, and the instant body can also serve a
  read-only transaction at the backup instant, with no locks and no
  validation. Such a read needs more than this decision: a lookup by key
  through nodes that a split created after the instant, and more than one
  instant per object. This decision does not include it.

## Alternatives considered

- **Keep the leaf freeze of ADR-122.** The pause grows with the number of
  leaves, to hours for the target database.
- **A faster freeze, with more freezes in flight or with help from other
  instances.** More freezes in flight raise the rate much less than in
  proportion, and the write limit of a partition stays. The pause still grows with the number
  of leaves.
- **Read the status before the locks.** It saves no request, and a writer that
  locks after the instant can then be before it. The mutant
  `MutantBackupInstantCheckBeforeLocks` finds the order.
- **Keep direct commits on marked leaves, with a status read before the
  CAS.** The read and the CAS are two operations, and the instant can fall
  between them. The mutant `MutantBackupInstantDirectBeforeInstant` finds the
  order.
- **Wound the holders when a leaf gets its mark.** The model shows that the
  side rule does not need it. It would add wounds and replays to a step that
  now changes no key.
- **Keep the instant body in the node, in the same CAS as the change.** It saves
  the write of one object for each first change. But a changed node then
  holds its body twice until a writer learns that the copy ended, so each CAS
  on a hot leaf sends about twice the bytes for the hours of the copy. The
  node size limits and the splits must also count the instant body.
- **A shared object that every commit reads.** It charges every commit of
  every database, also when no backup runs. ADR-066 to ADR-068 reject the
  designs that charge every commit.
- **Incremental backups.** Each backup still needs the state of every leaf at
  one instant, so incremental backups do not replace the marks. They can
  lower the cost of the copy later, on top of this decision.
