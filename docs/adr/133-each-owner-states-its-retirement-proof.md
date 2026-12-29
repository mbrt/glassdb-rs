# ADR-133: Each owner states its retirement proof

## Status

Proposed.

Refines [ADR-059](059-pin-foreign-wounds-until-owner-retirement.md): each
owner opens an owner operation, and settles it with a reason. The identities of
a backup ([ADR-126](126-writers-continue-through-a-backup.md)) then follow the
same steps as all others. The effect of an operation on an abort does not
change.

## Context

ADR-059 lets an owner acknowledge an abort only with proof that no late write of
the identity can harm the database. The owner operation is that proof. While
one is active or unresolved, the abort writes `Wounded`, and GC keeps the
record.

An owner does not have to open an owner operation. The database instance then
takes the missing operation as proof: an abort by the owner writes `Aborted`.
So an owner that forgets the operation gets the same result as an owner that
proved the retirement, and no test or log shows the difference.

Two kinds of identity depend on this today:

- **The copy identity and the instant identity of a backup** never open an owner
  operation. Their clean end is correct, but no document or code states the
  whole proof. ADR-126 covers only the late marks.
- **A structural worker** opens its operation after it writes its record. The
  topology participant of the same change opens it before. Both orders are
  before the first claim, so both are safe.

Transactions, topology participants, and backup participants open the
operation before anything can name the identity.

## Decision

### One protocol for each owner

Each owner of an engaged identity does these steps. Direct commits and
optimistic validation do not engage their identity. They write no record, so
only steps 1 and 3 apply to them.

1. **Open** an owner operation before any stored object, the transaction record
   included, can name the identity.
2. **Write the record** before the first claim that needs a recovery manifest.
   A transaction with only ordinary locks can still write it later, as in
   ADR-059.
3. **Settle** the operation once. The owner states that no late write of the
   identity can harm the database, or it leaves the operation unresolved.
4. **End** the identity with a commit or an abort. The settled operation, not
   the caller, decides between `Aborted` and `Wounded`.

An abort without any operation stays a clean abort, as today. So the protocol is
a rule for the code of the owners, and the monitor does not enforce it.

### A backup settles its operations because of the backup registry

The backup opens one owner operation for its copy identity and one for each
instant identity. It settles them as proven also when a write can still land,
because each of these late writes is harmless:

- **A mark.** A mark has an effect only while the registry lists its backup, and
  GC keeps the records of a listed backup (ADR-126). So a late mark always finds
  the final status of its identities, or has no effect.
- **The registry entry.** If it lands late, no mark exists. A reader that finds
  no record for the entry wounds the identity after one pending timeout, as for
  any identity without a record. Until then, no other backup can start.
- **The list of participants.** A late write can open the list again for the
  instant identity. After the abort, the copy identity is final, so no
  instance joins.
- **The pending record.** A late create lands only after GC deleted the aborted
  record. The record then stays, and a peer that finds it wounds it
  after its lease expires. The wound is true
  ([ADR-080](080-commit-recovery-does-not-depend-on-gc-retention.md)).

The commit of the instant identity is not in this list, and its rules do not
change: if the owner sent that write, the abort keeps its result, and does not
replace it.

### Each owner that can be cancelled has an answer

A user can drop a transaction or a backup at any await. A guard then hands the
identities to waited background work, which settles and ends them. The guard of
a backup settles as proven, for the reasons above. The guard of a transaction
leaves the operation of a dropped pass unresolved.

Structural changes and backup participants run as tasks that the shutdown waits
for, so no caller drops them. If one stops early, its operation stays unresolved.

## Consequences

- A forgotten operation stays invisible: the abort is clean, without a proof. A
  review must find it.
- The reason for the clean end of a backup is in the code that ends it.
- No backend operation is added, and the record format does not change. An
  acknowledged abort of a backup stays acknowledged, so GC deletes the same
  records as before.
- A structural worker opens its operation before its record. The formal model
  of the transaction record lifecycle has the present order, so it must change
  and run again.
- If the argument for a late write of a backup is wrong, the backup hides it, as
  it does today. A test must cancel a backup at each stage, and check that no
  identity ends as a pinned wound and that later backups and writes continue.

## Alternatives considered

- **Leave the operations of a cancelled backup unresolved.** This needs no
  argument about late writes. But each cancelled backup then leaves up to two
  pinned wounds, which GC never deletes.
- **One guard type for all owners.** The owners differ in what a commit means,
  when they write the record, and who answers a cancellation. One type needs a
  mode for each of them, and hides the differences that matter.
- **Write the record before every first lock.** Then all identities are the same
  also in this step. But ADR-059 rejected it, because it adds a serial write to
  each locked commit.
- **Pin the abort of an identity without an operation.** A forgotten operation
  then leaves a pinned wound, which a test can see. But after this decision each
  owner opens one, and many tests, which end an identity without one, must change.
