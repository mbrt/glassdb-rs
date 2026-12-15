# ADR-122: A backup freezes every leaf at one instant

## Status

Proposed. The stop of writes is superseded by
[ADR-126](126-writers-continue-through-a-backup.md): the leaf freeze, the
backup freeze, the freeze identity, and the GC walk that removes leftover leaf
freezes. The copy identity, the backup registry, the logical copy, and the
restore stand.

Refines
[ADR-095](095-the-record-lists-every-lock-of-the-identity.md) and
[ADR-117](117-a-node-cas-is-fenced-and-a-structural-gate-is-a-listed-claim.md):
the record of a freeze identity lists its leaf freezes once for each
collection, not once for each leaf. Refines
[ADR-022](022-garbage-collection-mark-sweep.md): GC keeps committed records
with writes while a backup is in progress. It does not reopen
[ADR-066](066-reject-timestamp-versioned-snapshot-history.md),
[ADR-067](067-reject-backend-versioned-snapshot-ingestion.md), or
[ADR-068](068-reject-demand-activated-dependency-checkpoints.md).

## Context

An application needs periodic backups of a live database, and it needs to
roll back to the state of one backup. The state of a backup must be the state
of the database at one instant: every transaction that finished before that
instant is in it, and no transaction that started after it is. A rollback
that breaks this order can break invariants that span transactions, even when
each transaction is serializable on its own.

GlassDB keeps no history. ADR-066 to ADR-068 reject the designs that keep one,
because each one charges every commit, or depends on the clocks of the object
store. So a backup must read the current state of every leaf, and the states
must be current together.

A copy that reads each leaf and then checks that it did not change cannot
finish under the target load. Each leaf changes several times each second,
about as often as one conditional read takes. A locked read-only transaction
over every key cannot finish either: its record lists one lock for each key.

Writers can continue only if the state of every leaf at the backup instant
stays somewhere. A writer that copies the leaf before it writes keeps the
state, but no rule in storage then puts a later transaction after the instant.
Suppose that transaction T writes a frozen leaf and returns, and then the
client starts transaction U on a leaf that is not frozen yet. U goes into the
backup and T does not, although T finished before U started. The only
information that orders them is the client, which storage cannot see.

## Decision

### Writes on a leaf stop from its freeze to the backup instant

A backup has a freeze identity with the oldest priority, so it wounds the
pending holders that it meets and never waits for a transaction. Two backups
have the same priority, and neither wounds the other. Each backup takes its
backup freezes in the same order, so one backup waits for the other and they
cannot wait for each other. The backup does these steps:

1. It writes the record of the freeze identity. The recovery manifest lists a
   backup freeze, a directory read lock, and the leaf freezes of each
   collection, before any CAS that takes them.
2. It takes a backup freeze and a directory read lock on each collection
   record. Splits, merges, creates, and drops then wait, and the existing
   topology participants complete or are recovered. Writes and reads do not
   wait in this step.
3. It installs a leaf freeze on each leaf, in parallel. Before the freeze, it
   resolves each pending holder of the structural gate, because that holder
   can write the leaf after the freeze. After the freeze, no operation adds a
   holder of a write lock, a create lock, or the membership lock, so the
   frozen body lists all of them. The backup resolves each pending one: it
   wounds the holder, or the holder commits first. The CAS that installs the
   freeze returns the body of the leaf, so the backup reads no leaf again.
   A wound before the freeze CAS would give writers time to change the leaf
   and make the CAS fail, so each holder of a busy leaf would cost more
   rounds.
4. The backup instant is the moment at which the last leaf freeze lands and
   every holder that the frozen bodies list has a final status. At that
   moment the backup holds every leaf, so the bodies that it has, with the
   outcomes of their holders, are the state of the database at that
   instant.
5. It commits the freeze identity. That one write releases every freeze: an
   operation that finds a freeze of a committed holder removes it in its own
   CAS.

A backup freeze is not the topology freeze of a drop. A topology freeze can
change the bindings of its record, so directory validation waits for it, and a
committed topology freeze reports a dropped collection. A backup freeze changes
no binding, so directory reads and their validation ignore it, and its commit
only releases it.

A leaf freeze stops each change of the logical keys of the leaf: a write lock,
a create lock, the membership lock of a writer, a direct commit, a structural
gate, and a merge. A direct commit that finds a freeze uses the locked commit,
and waits. A freeze does not stop the work that does not change the logical
keys: body loads, validation, read locks, write-back, and the release of
locks.

The order is strict. A transaction that finished before the backup instant
wrote each of its leaves before the freeze of that leaf, so it is in the
backup. A transaction that starts after the backup instant writes only frozen
leaves, so it lands after the release. A transaction that overlaps the
instant is on one side as a whole, as strict serializability permits.

### Only the backup instance freezes

Other instances do not help to freeze. With the parallel freezes of step 3,
the pause stays below the target at the `workers` load.

The manifest of the freeze identity lists the leaf freezes of each
collection, not each leaf. This applies the listed-claim rule of ADR-117 at
the granularity of a collection. After the commit, GC removes the freezes
that stay on leaves that nobody wrote, by a walk of the leaves of each listed
collection, before it deletes the record. So help from other instances under
the same freeze identity stays possible later, with no new record.

### GC keeps the records that the backup reads

A leaf names the transaction record that holds an external value. Every value
that a locked commit publishes is external. After the release, a write can
replace the value and GC can delete the record, before the backup reads it.
Reading every external value before the release would make the pause grow with
the number of external values.

So the backup has a second identity, the copy identity. Its record stays
pending, with the ordinary lease refresh, until the copy ends. The backup
registry of the database lists it. The backup adds it to the registry before
the first leaf freeze, and removes it after the copy.

After the barrier of its reference checks, GC reads the backup registry. While
it lists a pending copy identity, GC does not delete a committed record with
writes. A copy identity that stops refreshing its lease is wounded as any
pending identity is, and GC then deletes the records again.

A backup succeeds only if its copy identity is still pending after the last
value read. A wound is final, so the identity was pending during each read,
and GC deleted no record that the backup read, even if a pause of the backup
instance outlasted its lease. Safety does not depend on time. Then the backup
writes its manifest and aborts the copy identity, which ends the pin.

### A backup is a logical copy

The backup holds the collection tree and, for each collection, its keys and
values in key order. It holds no locks, writers, or records, and it has its
own format and version. The backup writes its manifest last, so a backup
without a manifest is not valid. The destination prefix must be empty.

A restore opens a new database and writes the backup through ordinary
transactions. The new database has a new database ID. A persistent cache can
then never give a state of the database before the rollback, because its
identity comes from the database ID
([ADR-045](045-optional-persistent-encoded-body-l2-cache.md)). A restore that
fails leaves a database with part of the data. The caller deletes the prefix
and restores again.

## Consequences

- A backup holds the state of the database at one instant, with no history,
  no clock, and no cost for databases that never take one.
- Writes on a leaf wait from its freeze to the backup instant. The pause grows
  with the number of leaves, divided by the rate at which the backup can
  freeze leaves. The write limit of each partition of the backend
  bounds that rate, and the writes of the workload share the limit. So a
  backup with a short pause is possible only for databases up to a limited
  size. The documentation of the API states the limit.
- Reads do not wait.
- Each backup costs about one conditional write for each leaf, plus the
  removal of the freezes that nobody removed. The cost grows with the size of
  the database, not with its changes.
- GC removes the leftover leaf freezes in one check of the freeze identity.
  That check lists and reads every node of the database once, so it holds one
  GC slot for a long time on a large database.
- A writer that waits longer than the deadlock timeout changes to serial
  acquisition. A workload at the ceiling of a hot key takes longer to drain
  the backlog than the pause itself.
- A transaction that holds locks when the backup reaches its leaves is
  wounded, and replays.
- A backup that stops before the commit of its freeze identity stops the
  writes until its lease expires. Then writers wound it and continue. A
  caller that drops the backup, or a shutdown, stops it sooner: both of its
  identities get a final status in the background, as at the end of a
  backup, and the writes continue.
- Splits wait while the topology is frozen, so a writer that needs room in a
  full leaf waits for the backup.
- GC keeps committed records with writes for as long as a copy runs, so the
  garbage grows for that time.
- A rollback goes to the state of one backup, and a restore rewrites the whole
  database.

## Alternatives considered

- **A copy that checks each leaf again at a barrier.** It needs every leaf
  unchanged between its copy and its check. Under the target load the check
  never passes.
- **A locked read-only transaction over every key.** Its record lists one lock
  for each key, and its locks stop each leaf for the whole scan.
- **Writers that copy a frozen leaf and continue.** Writes never pause, but
  the cut is only dependency-closed, as in ADR-068: a backup can contain a
  transaction without one that finished before it started. Each writer also
  pays one more write for each leaf that it writes first during the backup.
- **One backup for each collection.** It does not shorten the pause of one
  large collection, and it can tear a transaction that writes more than one
  collection.
- **A history of states.** ADR-066, ADR-067, and ADR-068 reject it.
- **Earlier states in the decoded cache of a stale view**
  ([ADR-103](103-a-stale-view-keeps-its-cut-point.md)). They live in the memory
  of one instance, and only for leaves that the view already read. A backup
  needs every leaf, durably.
- **Read every external value before the release.** It keeps GC unchanged, but
  the pause then grows with the number of external values.
- **A record for each helper**, as ADR-117 gives each structural worker. Each
  helper then writes before it helps, and the release must wait until every
  helper record is final.
- **The topology freeze of a drop.** Directory validation waits for a pending
  topology freeze, so reads that validate a collection lookup would wait for
  the backup. A committed topology freeze also reports a dropped collection,
  so the backup would have to remove each one before its commit.
- **A restore that builds the stored objects directly and writes the metadata
  last.** A partial restore then cannot be opened, but the loader must build
  leaves, index nodes, and records for external values outside the engine,
  and change with each change of the layout.
