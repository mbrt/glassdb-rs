# Architecture

This document records the structure of GlassDB and the constraints that the
code cannot state by itself: why a boundary exists, which invariants must hold,
and which rules keep the protocol correct. Interfaces, parameters, and module
layouts are in the code. The [ADRs](adr/) record each decision,
[GLOSSARY.md](../GLOSSARY.md) defines the vocabulary, and the
[README](../README.md) covers usage and benchmarks.

## Design goals and trade-offs

GlassDB is a client-side Rust library that stores a transactional key-value
database in object storage. It has these hard constraints:

- **No server.** Database instances are stateless and never talk to each other.
  All coordination happens through object storage, so processes can scale to
  zero and back without coordination.
- **Object storage is the only dependency.** The backend must give linearizable
  single-object operations and conditional mutations. GCS and S3 do.
- **Strict serializability by default.** Transactions behave as if they run one
  at a time, in an order consistent with real time. Stale reads are available
  only when the caller asks for them.
- **Optimistic concurrency.** GlassDB assumes that conflicts are rare and that
  the cache is current. It uses a slower algorithm only when it proves that the
  fast one cannot work.

The trade-offs follow from object storage, where one operation takes tens of
milliseconds but the service scales almost without limit (`s3_delays` and
`gcs_delays` in `glassdb-backend` hold the measured latency of each
operation):

- Correct and slow is better than fast and wrong when transactions race.
- Throughput is more important than latency. Independent backend calls must run
  in parallel.
- Expects small key values (below 1 MB), small transactions and high
  parallelism.
- Background work must not cost anything that the workload does not need.

[docs/principles.md](principles.md) lists the complete principles.

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│  Process A  │  │  Process B  │  │  Process C  │
│  App code   │  │  App code   │  │  App code   │
│  GlassDB    │  │  GlassDB    │  │  GlassDB    │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       └────────────────┼────────────────┘
                        ▼
              ┌───────────────────┐
              │  Object storage   │
              └───────────────────┘
```

## Crates and boundaries

The Cargo dependency graph enforces the layering at compile time. For example,
`glassdb-storage` cannot call into `glassdb-trans`:

```
glassdb-data → glassdb-backend → glassdb-storage → glassdb-trans → glassdb
glassdb-proto ─┘                  ↑                      ↑
glassdb-concurr ──────────────────┴──────────────────────┘
glassdb-backend-s3, glassdb-backend-gcs → glassdb (optional, feature-gated)
```

A `--cfg sim` build adds one edge from `glassdb-data` to the `glassdb-concurr`
runtime, so that identifier and path entropy comes from the deterministic run.
Normal builds do not have that edge. See [testing-dst.md](guides/testing-dst.md).

Only `glassdb` is a public API. The other crates are implementation details.

`glassdb` talks to `glassdb-trans` only through `Engine` and logical access and
result types. No physical node, lock, or store crosses that boundary. The public
crate keeps the metadata bootstrap, operation admission, the body-replay loop,
public errors, and public handles. `Engine` owns the runtime: it opens caches
and stores, builds the complete component graph, and starts the graph only
after construction is complete. It dispatches reads, scans, and collection
snapshots, and it gives the transaction lifecycle to `Algo`.

### Time

Each question about time has one type, and only a duration passes from one to
another:

| Question | Type |
| --- | --- |
| How much time passed in this instance? | `rt::Instant` |
| Is this cache evidence current? | a sequence point |
| How old is a time in the stored state? | `rt::WallTime` |

A wall time alone gives a likely age, for decisions that can be wrong. `rt::WallClock`,
which knows the allowed clock skew, gives a sure age from an observation of the
wall time. The [time guide](guides/time.md) explains how to choose, and why there
is not one clock.

### Database metadata

The database metadata holds the hard coordination limits and the transaction
timing, because every database instance must agree on them. Creation writes
them with the database ID, and each open loads them before the engine starts. A
concurrent creator uses the metadata that won. Recovery, lease refresh, and GC
use the stored timing. Databases in earlier formats must be recreated
([ADR-072](adr/072-persisted-database-settings.md)).

Soft thresholds, such as the split and underfull thresholds, stay local to each
database instance. A capacity rejection requests a split without regard to
those thresholds.

The key-size limit is also local, so only write admission applies it. Reads,
deletions, and scans ignore it, because a database instance must be able to
access keys that another instance with a different limit created.

A database instance does not limit concurrent transactions or stale reads. It
counts active calls only so that shutdown can reject new calls and wait for the
active ones.

## Transaction engine components

```mermaid
flowchart TD
  API["glassdb public API<br/>body-replay loop · public errors"]

  subgraph TRANS["glassdb-trans"]
    direction TB
    Engine["Engine<br/>runtime owner"]
    Accesses["AccessSet<br/>access facts"]
    Algo["Algo<br/>commit policy"]
    Reader["Reader / KeyResolver<br/>reads"]
    Validator["ReadValidator<br/>read certification and validation"]
    Acquisition["LockAcquisition<br/>lock order and conflict policy"]
    Identities["TxIdentities<br/>identity life and commit point"]
    Backup["CommitSides<br/>sides of the instants"]
    Snapshots["Snapshots<br/>snapshots of stale views"]
    Locker["Locker<br/>lock policy"]
    Direct["DirectCommit"]
    Monitor["Monitor<br/>transaction-record lifecycle"]
    Hints["GcHints"]
    Restructurer["Restructurer<br/>splits and merges"]
    Recovery["StructuralRecovery"]
    Coord["LeafCoordinator<br/>one CAS per leaf and attempt"]
    Gc["Gc<br/>GC scheduling"]
    Reclaimer["Reclaimer<br/>check and reclamation of one record"]

    Engine -->|"transaction lifecycle"| Algo
    Engine -->|"reads · scans · snapshots"| Reader
    Accesses --> Algo
    Accesses --> Acquisition
    Accesses --> Direct
    Algo -->|"certify · validate"| Validator
    Validator -->|"resolve again"| Reader
    Validator -->|"status"| Monitor
    Algo -->|"take all locks"| Acquisition
    Algo -->|"engage · commit · renew"| Identities
    Algo -->|"directly before the commit"| Backup
    Algo -->|"after failed validations"| Snapshots
    Snapshots -->|"marks"| Coord
    Snapshots -->|"instant · waits · wounds"| Monitor
    Acquisition -->|"lock access set"| Locker
    Acquisition -->|"wounds · lock set"| Monitor
    Identities -->|"write-back"| Locker
    Identities -->|"status"| Monitor
    Backup -->|"marks of held locks"| Locker
    Algo -->|"direct candidate"| Direct
    Identities --> Hints
    Direct --> Hints
    Restructurer --> Hints
    Hints -->|"candidates · wake"| Gc
    Restructurer <-->|"start · resume · parent split"| Recovery
    Locker -->|"acquire · write-back · release"| Coord
    Direct --> Coord
    Restructurer -->|"structural gate"| Coord
    Recovery -->|"fencing · gate release"| Coord
    Gc -->|"check · reclaim"| Reclaimer
    Reclaimer -->|"reclaim through unlock"| Locker
  end

  Stores["glassdb-storage<br/>typed stores over CachedStore"]
  Backend["glassdb-backend"]

  API --> Engine
  Reader --> Stores
  Validator --> Stores
  Monitor --> Stores
  Coord -->|"node CAS"| Stores
  Restructurer --> Stores
  Recovery --> Stores
  Gc -->|"LIST"| Stores
  Reclaimer --> Stores
  Stores --> Backend
```

`Engine` also owns and wires `Locker`, `Monitor`, `ReadValidator`,
`Restructurer`, `LeafCoordinator`, `Reclaimer`, and `Gc`. The diagram leaves out those
edges.

### Separate policy from mechanism

The central split is between policy, which decides what must happen, and
mechanism, which does it. The table gives each component's job and what it must
not depend on. These limits keep a change to one policy from spreading. The
top-level modules of `glassdb-trans` have no import cycle.

| Component | Decides | Must not know |
| --- | --- | --- |
| `glassdb` (`tx_impl`) | admission, body execution, body replay, public handles and errors | stores, locks, nodes, transaction records, identity renewal |
| `Engine` | runtime construction, lifetime, shutdown order, read entry points | transaction bodies, body-replay policy |
| `AccessSet` | normalization, deterministic order, merged point facts, direct-commit shape | routing, locking, I/O, commit policy |
| `Algo` | direct or locked commit, the order of the commit phases, when to validate and with which locks, when to replay the body or renew the identity | leaf routing, CAS details, caching, barriers, how reads are certified, transaction records, instant marks, GC |
| `LockAcquisition` | lock admission of an identity, order of directory and key locks, conflict policy, when an identity must be renewed for its locks | how a lock is taken, identity renewal, validation, commit policy |
| `TxIdentities` | how an identity engages, commits, aborts, and is renewed, and the work after its commit | when to commit or renew, lock acquisition, validation |
| `ListedBackups` | the backup registry: which backups run or can have marks, their participants | what a mark means, how a backup runs |
| `Backups` | the phases of one backup, the end of its identities | how each phase works |
| `InstantBodyCleanup` | when instant bodies can be deleted, and their deletion | how a backup runs |
| `BackupInstants` | the marks of all objects, the wait for the writers that the marks find, the stop of the participants, the commit of the instant, its retries | the copy, the destination |
| `InstantReader` | the state of one marked object at an instant: its instant body or its current state | the side of each holder, which objects to read |
| `InstantCopy` | the copy of a backup: the walk of the trees, the side of each holder, the chunks and the manifest | how marks are put or replaced, locks, the registry, how the instant is taken |
| `BackupParticipants` | whether a commit on a marked object can land before the instant, when this instance acknowledges its wound | the commit decision, how a backup runs |
| `CommitSides` | the side of each instant that a locked commit is on, the marks of the collections that it creates | the commit decision, how a backup or a snapshot runs |
| `Snapshots` | when a stale read-only transaction uses, takes, or shares a snapshot, its renewal, the place of a snapshot in the order of a view | how a snapshot is taken, the validation of other reads |
| `SnapshotTaker` | how a snapshot is taken: the marks, the writers that they find, the instant, the state at the instant | which calls use it |
| `ReadValidator` | whether key and directory reads hold at a cut point or at a validation barrier, the monotonic floor of a stale view | when to certify or validate, locks, commit policy |
| `DirectCommit` | direct-commit eligibility, publication, recovery classification | transaction records, range validation, waiting on or wounding holders |
| `CollectionCommit` | collection replay state, recovery manifest fields, drop intents, cleanup | key locking, the commit decision |
| `Locker` | the admission limits for key and directory locks | key routing, directory semantics |
| `Locker::keys` | key-to-leaf grouping, parallel and serial acquisition, hold-and-wait | collection directory semantics, the admission limits |
| `Locker::collections` | directory locks | key routing, B-link topology, the admission limits |
| `CollectionStateResolver` | collection record loads, foreign holder reconciliation | key routing, B-link topology, catalog semantics |
| `CollectionCatalog` | logical snapshots, read-your-writes, precondition checks | locking, CAS, wound-wait |
| `LeafCoordinator` | batching, mutation plans, admission, one CAS per attempt, in-doubt recovery, turns for one caller | operation-specific results, commit orchestration, GC selection |
| `Restructurer` | split and merge scheduling, planning, and node writes | durable intent phases, recovery classification |
| `StructuralIdentity` | the owner operation and the end of a topology participant or a structural worker | gates, the topology, structural intents |
| `TopologyMembership` | topology participant admission and departure | structural intents, GC eligibility |
| `StructuralRecovery` | structural intent lifecycle, fencing, orphan cleanup | split and merge planning, maintenance causes |
| `Monitor` | the lifecycle of an identity: commit, abort, wound, wait, value lookup | leaves |
| `LocalTxs` | what one database instance knows of identities: owner state, final statuses, waiters, and what stays known of an ended identity | backend I/O, tasks, when a lease expires |
| `RecordWrites` | commit, abort, and pending writes of transaction records, their in-doubt results | when to commit or abort, liveness |
| `PeerStatus` | the status and the liveness of foreign identities, the wound after an expired lease | the lifecycle of owned identities |
| `Gc` | GC hints, scans, queues, write budget, check concurrency | how one record is checked or reclaimed |
| `Reclaimer` | the check and reclamation of one record, retention period | hints, scans, budgets, commit policy, structural recovery |

These rules are not visible from any one module:

- **Every leaf mutation goes through one `LeafCoordinator`.** Lock acquisition,
  direct commit, write-back, release, GC reclamation, and structural gates all
  use it, and a split without a gate writes the leaf in a turn that the
  coordinator gives it. The coordinator loads the leaf once per attempt and
  persists all changes with one CAS ([ADR-028](adr/028-shard-mutation-coordinator.md),
  [ADR-029](adr/029-gc-through-shard-coordinator.md)). The coordinator is a
  transaction-aware mutation engine: it owns identity, ordering, admission, and
  recovery across a round of different operations. `Algo`, the `Locker`, and
  the `Restructurer` supply each operation's target, member policy, and typed
  result. The coordinator reads a member's outcome only for admission,
  exclusion, and delivery, never for operation-specific policy.
- **`Algo` never routes a key or does a CAS.** It works with logical keys,
  observed writers, and staged writes.
- **GlassDB does not schedule backend calls across transactions.** Each
  transaction runs its independent point work with one bounded parallelism
  value. Backend adapters own queues, connections, retries, and throttling
  ([ADR-064](adr/064-bounded-parallel-point-leaf-work.md)).
- **Serial acquisition needs a new identity.** `LockAcquisition` asks for the
  change. `Algo` then ends the old identity, and waits for a durable abort-side
  status before it renews the identity. The new identity keeps its priority and cannot publish until the
  old identity has a final status. Point and range work continue without a body
  replay. Collection changes need a body replay, because their physical
  resources belonged to the old identity
  ([ADR-065](adr/065-renewed-transaction-identity-on-serial-fallback.md)).

### Leaf coordination order

A coordinator round evaluates its members in priority order: the oldest
wound-wait priority first, and transaction identity bytes as a tie-break. The
tie-break only makes a round deterministic. It does not change the persistent
wound-wait priority. A later member cannot wound an earlier one.

A member's changes pass admission all together or not at all. A later member
policy sees the changes admitted from earlier members. Evaluation can do
protocol work, such as a wound, so building a mutation plan is not a pure
computation. One of the callers runs the round. If that caller is dropped, a
new task continues the same round for the other callers, so the round does not
lose its in-doubt state or a CAS that is in flight. A plan with no staged
changes keeps the loaded observation and does no CAS. After contention or an
in-doubt result, the coordinator loads the leaf again and builds a new plan,
and each member keeps its unresolved in-doubt state. A member receives an
outcome with staged changes only after the CAS succeeds. A member that is
skipped because an earlier member already staged its change also waits for that
CAS.

### Rounds yield to a starving writer of another instance

On a busy leaf, the next round of a database instance sends its CAS right after
the last one lands. A writer on another instance must read the leaf first, so
it can lose almost every race. Only that writer knows that it starves. When a
key change of another writer rejects `REJECTIONS_TO_REQUEST` leaf CASes in a
row of a round, and at most one in `LANDED_SHARE` of the recent leaf CASes of
the instance on that leaf landed, the instance writes a yield request to the
`_y` object of the collection. An instance whose rounds of a leaf run back to
back for `POLL_EVERY` reads those requests. While a request of another instance
lasts, its rounds in the collection leave the requested gap after the last
round of each leaf
([ADR-110](adr/110-a-starving-leaf-writer-asks-other-instances-to-yield.md)).

### Keep physical state out of the lock boundary

The calls between `LockAcquisition` and `Locker` carry only logical data:

- **Down:** the key view gets the access set, the serial flag, and the
  validation bound. The collection view gets directory reads and binding
  changes, and derives a stable lock order.
- **Up:** the result is a locked-transaction handle or a conflict. A normal
  conflict causes a body replay under the same identity, and the transaction
  keeps the leaf locks that it has. After sustained parallel conflict, `LockAcquisition`
  asks `Algo` to renew the identity, and changes to serial acquisition.

Validation is not part of this boundary. After locking, `Algo` asks
`ReadValidator` to resolve the effective writer of each read again and compare
it with what the body saw. Optimistic validation uses the same routine, so
validation logic exists in one place only. The deadlock timeout, the serial
fallback, and backoff are also policy and stay in `LockAcquisition`. The locker
has only an internal CAS retry budget, and it reports sustained contention as a
conflict instead of retrying without limit.

## Backend contract

The `Backend` trait has six conditional-only methods, and a caller can cancel
each one by dropping its future. The methods are: read,
revision-conditional read, conditional replace, create-if-absent write,
conditional delete, and paginated prefix listing
([ADR-042](adr/042-conditional-only-backend-mutations.md)). S3 and GCS provide
each one natively. All coordination state is in object content. There are no
tags, metadata, writer IDs, or unconditional mutations.

Correctness depends on these properties:

- **Linearizability.** Single-object reads and conditional mutations are
  linearizable. A read after a definitive completion sees that result or a
  later one. An eventually consistent backend is not supported.
- **Opaque revisions.** A revision identifies content for conditional
  operations. GCS uses the object generation and S3 uses the ETag. Callers only
  pass it back. A revision-conditional read returns `Precondition`
  without the body when the revision still matches, so a hot, unchanged object
  costs no body transfer ([ADR-023](adr/023-slimmed-backend-trait.md)).
- **`Unavailable` is not an answer.** For a mutation, `Unavailable` means that
  the outcome is in doubt, so a blind retry is not safe
  ([ADR-009](adr/009-in-doubt-conditional-writes.md)). For a read or a list, a
  retry is safe. The reader retries in place and reports a sustained outage as
  an unavailability error ([ADR-015](adr/015-read-unavailability.md)). Only a
  definitive response creates an ordering edge. Provider retries stay inside one
  backend call, so they do not create ordering edges.
- **A conditional delete of a missing object succeeds.**
- **Listing is not a snapshot.** A cursor binds a provider token to its prefix.
  Only a page without a next cursor ends a traversal. A rejected token lets the
  caller restart the prefix
  ([ADR-035](adr/035-paginated-listing-and-sharded-transaction-logs.md)).

The in-memory backend and the middleware wrappers are for tests and debugging.
The PR benchmarks add modeled provider latency and throttling to the in-memory
backend. See [the benchmark conditions](../crates/glassdb-bench-scale/README.md).
Each modeled request takes the latency of its outcome: a read, an unchanged
read, a write, a failed write, or a list. It applies after a lead of half the
mean of the fast outcome of its kind, so a write is visible before its caller
gets the reply.

## Transaction algorithm

GlassDB gets strict serializability from two properties. Object storage gives
linearizable single-object operations. A modified strict two-phase locking
protocol gives serializable isolation, because every lock stays held until
after commit. The
[blog post](https://blog.mbrt.dev/posts/transactional-object-storage) compares
this with other databases.

### Transaction lifecycle

```
Begin ─► Execute ─► Validate ──no conflict──► Commit ─► Write-back (async)
            ▲           │
            └─ replay ◄─┘ invalidated read
```

1. **Execute.** The body reads through the cache and stages writes in memory.
   It holds no locks, so transactions on different keys never wait for each
   other.
2. **Validate.** The transaction locks the access set and checks that every
   observed writer is still the effective writer. If a read is invalidated, the
   transaction does a locked replay.
3. **Commit.** The transaction record becomes committed. That CAS is the commit
   point.
4. **Write-back.** The transaction publishes new values, releases locks, and
   reports a GC hint. Write-back can be asynchronous, because the transaction
   record is the source of truth. If the owner crashes, another transaction can
   help forward or read the values from the record.

`Database::tx` takes the body by value and owns the body-replay loop, so a
conflict only causes a body replay. Dropping the transaction future at any
point is equal to a crash. Recovery handles the state that it leaves.

A range scan follows the right links of the leaves. It also loads the next
leaves that the cached index node lists, in parallel batches of at most
`Parallelism::transaction_leaf` leaves. The right links alone decide which leaf
comes next, so a stale index node can only cost reads. A scan without a limit
loads full batches, but no leaf after the end of its range. A scan with a limit
can stop early, so it loads at most as many leaves in a batch as it used
before. While the cached index node is current, it thus never loads more unused
leaves than used ones. A leaf that the index node does not list still costs one
read after another. Examples are the new leaf of a split that a stale index node
does not show, and a drained leaf that a right link still names.

### Locks live in leaf content

Each leaf holds one entry per key. An entry records the lock type, the holders,
and the current state of the key.

| Requested | None | Read | Write | Create |
| --- | :-: | :-: | :-: | :-: |
| Read | ✓ | ✓ | wait | wait |
| Write | ✓ | upgrade if sole holder | wait | wait |
| Create | ✓ | upgrade if sole holder | wait | wait |

A put to a key outside the key membership takes a create lock, so that two
transactions cannot create the same key.

Locking is a CAS of the leaf object. Keys that route to the same leaf share one
read and one CAS ([ADR-017](adr/017-shard-object.md),
[ADR-020](adr/020-commit-write-back-protocol.md)). Transactions that contend
for the same leaf batch into one coordinator round instead of racing
([ADR-025](adr/025-dedup-shard-lock-acquisition.md),
[ADR-026](adr/026-dedup-shard-release-write-back.md)). A round waits for the
batching window before it loads the leaf, so that the operations that arrive
during the window share its CAS
([ADR-087](adr/087-coordinator-rounds-wait-for-a-batching-window.md)).

A lock request removes the holders of its keys that ended aborted or wounded.
A holder whose record stays missing is wounded first. If this database
instance already knows the final status of such a holder, the same CAS also
removes its locks on the other keys of the leaf. The CAS changes the leaf
anyway, so this adds no request. On keys that nobody writes, this cleans up
locks that a wound or a GC release did not reach. A committed holder keeps its
other locks, because write-back or help-forward still needs them.

The current state is absent, an external value, an inline value, or a
tombstone ([ADR-051](adr/051-inline-latest-values.md)). A read of an inline value or a
tombstone needs no transaction record read. Only a direct commit creates an
inline value, because there the leaf is the only durable copy of the value.
Locked write-back and help-forward publish external values. They never demote
an existing inline value to an external value of the same writer, because that
writer can have no transaction record ([ADR-054](adr/054-reserve-inline-publication-for-logless-commits.md)).

A read of a key whose current state is absent records the membership generation
of its leaf. If the physical leaf changes, validation requires that the key is
still absent and that the generation is the same. In a locked commit, the
generation to compare is the one before the lock CAS: the key lock keeps the
key membership unchanged after it, but the membership lock of the transaction
itself advances the generation. A tombstone read records its
writer instead. A structural change never returns a leaf to an
earlier generation. The restructurer removes tombstones without holders when it
has the leaf for itself, before its final split decision. If that removes the
pressure, it cancels the split
([ADR-062](adr/062-splitter-driven-tombstone-reclamation.md)). A capacity
rejection also starts this removal in a leaf with one entry, which cannot split.

Only a holder of the membership lock of a leaf can create or delete its keys.
Writers share the membership lock with writers, and readers with readers. A
reader and a writer exclude each other. So creates and deletes of different
keys in one leaf commit in parallel, and a range scan still conflicts with each
of them. A transaction that scans a leaf and also creates or deletes keys in it
holds the lock exclusively, so that no other writer changes the key membership
that it read ([ADR-119](adr/119-membership-writers-share-the-membership-lock.md)).
A transaction that removes a committed holder from that lock help-forwards the
holder in the same CAS. So a range scan reads the transaction record of a key
holder only when that holder holds the membership lock
([ADR-077](adr/077-scans-decide-key-membership-from-the-leaf.md)).

Readers of the membership lock stay in it after their transaction ends, until a
membership writer removes them. A wounded scan that replays can leave many of
them. A writer reads their transaction records in parallel, with a bound, and a
new reader removes in its own CAS the holders whose final status its database
instance already knows.

A stage that adds leaf entries is a create, or a lock on an absent key. A leaf
admits it only if the leaf content before the stage is within the create limit,
and the content after it is within the content limit
([ADR-093](adr/093-one-transaction-can-overfill-a-leaf.md)). Each database
instance computes its create limit so that the leaf keeps room for the largest
stage of its local transaction limits. The default hard cap has room for that
stage. So one transaction can take a leaf over the create limit, and the leaf
then admits no new entries until its splits make it smaller. The check after the
stage uses only shared settings, so these stages never use the split headroom.
A split cannot divide a leaf with fewer than two entries, so the create limit
does not apply to such a leaf
([ADR-124](adr/124-a-leaf-with-large-keys-keeps-room-for-creates.md)).

A stage that adds no entries is admitted up to the hard cap. A rejected lock
request of either kind gets `LeafFull`. The split of the leaf can wait for a lock
of the transaction, or for a peer that waits for one. So a transaction that can
hold locks first renews its identity, which releases them
([ADR-135](adr/135-a-lock-holder-waits-only-by-priority.md)). It retries when its
backoff ends, or at once when a split lands in its database instance, so that it
uses the new leaves before a merge can join them again. The first capacity
result starts one bounded wait. Leaf revisions, reroutes, and other full leaves
do not reset it. Without that bound, a split that cannot happen or continuous
churn would make the foreground wait forever. A split divides the new keys of a
stage only at an existing key between them, and it does not separate them from
the nearest entry below them. When the leaf has no such key, and the stage with
that entry is over the content limit, the transaction fails at once with invalid
input. The nearest entry counts only if it has a value and no lock holders.
Otherwise it can get smaller, and the stage waits. A stage that does not fit in
a leaf with fewer than two entries also fails at once, because that leaf cannot
split.

A split copies an existing key into a bound key of each new node. So one entry
gets only a quarter of the content limit, and a leaf has room for two entries
and its two bound keys
([ADR-124](adr/124-a-leaf-with-large-keys-keeps-room-for-creates.md)).

### Transaction records

Each transaction identity has one record at a path that comes from the
identity:

```
<db-prefix>/_t/<first-encoded-symbol>/<second-encoded-symbol>/<base64-encoded-tx-id>
```

The identity has 16 bytes: an 8-byte random prefix, then an 8-byte big-endian
nanosecond timestamp. The timestamp gives the wound-wait priority. The random
bytes come first so that record paths spread across object storage partitions,
instead of putting sequential commits in one hot partition. The first two
encoded symbols are separate path segments, so a GC scan can list the root, one
of 64 prefixes, or one of 4,096 prefixes
([ADR-070](adr/070-demand-driven-garbage-collection.md)). There is no migration
from older layouts, and older binaries must not use the same database.

The record holds the transaction status, the lease timestamp, the recovery
manifest, and, after commit, the committed values
([ADR-019](adr/019-unified-transaction-object.md)). A `Wounded` record holds
only the identity and the status. Lock state is in the leaves,
not in the record. The record has two jobs:

1. **Commit point.** A locked commit takes effect if and only if its record is
   committed. One object write makes all its writes durable.
2. **Recovery arbiter.** Other transactions read the record to find out whether
   a holder is still active. They wound a holder whose lease expired with a CAS
   of its record.

`Wounded` has the same meaning as aborted for readers, but GC cannot delete it
until the owner acknowledges it as `Aborted`
([ADR-059](adr/059-pin-foreign-wounds-until-owner-retirement.md)).

The owner keeps one lock set for the identity, for all its commit passes. It
adds each lock before it sends the CAS that takes the lock, and it writes the
`Aborted` and committed records from this set. A `Wounded` record holds only
the identity and the status
([ADR-095](adr/095-the-record-lists-every-lock-of-the-identity.md)).

A TLA+ model checks this lifecycle with lost replies, late mutations, and GC
at any step. See [formal-model.md](guides/formal-model.md).

### Locked commit

1. **Lock in parallel.** The transaction locks all read and written keys, with
   a limit on incomplete leaf operations. Wound-wait resolves conflicts. A
   deadlock timeout changes to serial acquisition only when contention stops
   progress.
   Parallel acquisition finds the leaves of the scans from the cache, and checks
   after the lock CASes that it locked all of them. These CASes make the cached leaves current,
   so with a warm cache and no conflict, the check needs no backend read.
2. **Validate.** Optimistic validation first checks the retained leaf
   observations, and resolves the logical point reads only if a physical state
   changed. Locked validation always resolves the logical reads, and treats the
   transaction's own exclusive lock as protection for the previous state. An
   invalidated read causes a locked replay.
3. **Commit.** The transaction record becomes committed. If a create of the
   pending record can still land, the owner does not commit. The transaction
   then replays under a new identity, so that a late create cannot bring back
   the pending record of a committed identity
   ([ADR-111](adr/111-an-owner-does-not-commit-while-a-pending-create-can-land.md)).
4. **Write-back.** Write-back uses the same bounded parallelism over routed leaf
   groups. If a live structural holder is present, write-back leaves the work to
   lazy recovery.

### Fast paths

**Read-only transactions** use optimistic validation. After the last read, the
transaction looks for a cut point that is not before the start of the call, as
a stale read-only transaction with a zero bound does
([ADR-099](adr/099-read-only-transactions-certify-at-a-zero-staleness-cut-point.md)).
A body that reads only one state and fetched it in the call needs no check.
When no such cut point exists, the transaction checks that every writer is
still current and that no read key has a write lock. If the check passes, the
transaction returns with no locks and no writes. Each checked key costs one
leaf read, plus one record read if the value is not inline. If the check fails,
the transaction replays its body and checks again.
After a few failed checks, its replays use the locked commit
([ADR-091](adr/091-read-only-validation-locks-after-repeated-failures.md)), or
a snapshot if it is stale with a bound above zero.
A near miss then leaves no read lock, so it cannot push the writers of a hot
leaf from direct commits to locked commits.

**Stale read-only transactions** (`StaleDatabaseView::read_tx`) validate at a
cut point that can be in the past
([ADR-097](adr/097-stale-read-only-transactions-choose-a-past-cut-point.md)).
Each cached state knows its currentness interval: from the completion of the
first operation that observed it to its currentness watermark. The cut point
is a point inside the intervals of every leaf and collection record that the
body read. These states do not change inside the common span, so every point
of it gives the same result. The cut point must be at most `max_staleness`
older than the start of the call, and not before the monotonic floor of its
stale view. GlassDB targets the latest start among the states, raised to these
bounds. Only the states whose interval ends before the target need a
conditional read, in parallel. A changed state, a read that depends on a
holder, or a read that finds a missing collection falls back to the validation
of `Database::tx`.
`Collection::stale` and `Database::stale` return views whose read helpers each
run one stale read-only transaction with the body of the strong helper. A
stale read, `stale(max_staleness).read(key)`, is the helper with one read
([ADR-098](adr/098-a-stale-read-is-a-stale-read-only-transaction.md)). Each
call returns a new view with its own floor, and clones of a view share it. So
the calls through one view are ordered, and the calls through two views are
not ([ADR-102](adr/102-a-stale-view-orders-its-stale-read-only-transactions.md)).

A view keeps its cut point
([ADR-103](adr/103-a-stale-view-keeps-its-cut-point.md)). While the floor is
within the bound, the first body execution of a call reads each node at the
floor, if the decoded cache still has the state of that point. A point read of a
view uses the interval of its key, not of its leaf state: the leaf states that
show the key
with the same writer, or an absent key with the same membership generation,
never have the key changed between them. So a write of another key of the leaf
does not end the interval. When a leaf state replaces another one, each key
with the same writer, the generation of the absent keys, and an unchanged key
membership carry their start to the new state, also into the persistent cache
([ADR-115](adr/115-a-leaf-state-carries-the-starts-of-its-unchanged-parts.md)).
So an interval keeps its start after the cache evicts the earlier states. A
range scan of a view uses the membership interval
of each covered leaf: the leaf states with the same membership generation and
range, no membership writer, no drop intent, and no drain
([ADR-114](adr/114-a-stale-view-cuts-a-range-scan-with-the-membership-interval.md)).
A scan returns keys only, so an overwrite does not end it. When the floor is
older than the bound, or a read key or a covered key membership changed after
it, the call reads the cached states. After the cut, the floor rises to the
latest start among the intervals of the cut. When every interval started before
the staleness cutoff, the floor stays older than the bound. Then the first call
that must check a leaf also checks the other leaves of its cut and the recent
leaves of the view in the same batch, and the floor rises to the barrier of the
call ([ADR-113](adr/113-a-stale-view-checks-its-recent-leaves-when-its-floor-expires.md)).
So one batch brings the leaves of the view back within the bound.

```text
leaf A   [start ─────────── watermark]
leaf B          [start ──────────────── watermark]
record C     [start ──────── watermark]
                ^ cut point: no backend operation
```

**A snapshot** replaces the cut point when writers of other instances change the
leaves faster than a view can check them
([ADR-133](adr/133-stale-views-fall-back-to-a-snapshot.md)). It is the state of the
leaves and collection records of a query at one instant, in the cache of the
instance:

```text
mark each object ── settle the writers found ── commit the instant ── read ── end
                    wait, or wound by priority   writers continue here
```

A snapshot uses the marks, the instant bodies, and the two identities of a
[backup](#backups), but only for the objects of the query, and with wound-wait
instead of participants: a locked commit that finds the mark of a pending snapshot
waits for the instant, or wounds it. A snapshot has the priority of a
transaction that started one pending timeout earlier. The body then runs on the
snapshot with no validation. The views of an instance share its snapshots, and a
background task renews each one while calls use it, so only the first read of a view
waits. A renewal puts no marks if nothing changed. A snapshot names each of its states by
revision, and reads it from the cache also after a newer one replaced it. A
call that needs more than its shared snapshot has takes a new one immediately if the last
call of its view used a snapshot. If not, it runs without one first. If the shared
snapshot answered none of the reads, the call validates them first
([ADR-137](adr/137-a-view-that-uses-snapshots-takes-a-new-one-after-a-miss.md)).

**Direct commit** applies when all point reads and point writes of a transaction
route to one leaf. One leaf CAS validates every read and publishes every output,
with no lock, transaction record, or write-back
([ADR-061](adr/061-atomic-logless-single-leaf-commits.md)). Every put becomes an
inline value and every delete a tombstone. All values must fit the inline
limits and the result must fit the leaf. Range scans, collection changes,
directory reads that are not covered binding reads, cross-leaf access,
structural gates, drop intents, instant marks whose instant is not known to
have committed, and live or unknown holders use the locked commit. A direct
commit never waits for or wounds a holder. A failed multi-key direct commit does not request a split, because a split can
make the transaction ineligible. A failed single-key direct commit still reports
inline pressure.

GlassDB classifies a direct commit that does not land as a whole
([ADR-053](adr/053-replay-definitive-logless-rmw-losses.md)). If the loss is
certain and the transaction read data, the body replays under the same
identity. The identity is not engaged yet, so it has no durable effects to
settle. A blind write, or a transaction that needs coordination, uses the
locked commit. In one coordinator round, an earlier direct member reserves all
its output keys, so a later member that overlaps is excluded. Direct members
that do not overlap share the same CAS.

Recovery of an in-doubt direct commit uses only local information. Any inline
value or tombstone with this identity proves that the whole commit landed. If
there is no marker, unchanged previous states prove that it did not land, but
only if at least one output could not return to its previous state through
tombstone reclamation, and only after the leaf changed. Each change of a node
changes its node sequence, so a state of a node never repeats. Before a
round plans on a leaf in the state that an in-doubt CAS expected, it writes the
leaf again to fence that CAS
([ADR-105](adr/105-a-node-state-never-repeats.md)). Each node convergence
outside the coordinator fences an in-doubt CAS in the same way, and a CAS that
adds a holder and stays in doubt pins its owner. The record of each holder of
a structural gate lists the gate before the gate CAS, so GC removes the gate
before it deletes the record
([ADR-117](adr/117-a-node-cas-is-fenced-and-a-structural-gate-is-a-listed-claim.md)).
Otherwise, the transaction can report an in-doubt error.
If the reads are still valid, the transaction can try a direct commit again. An
invalidated read causes a body replay. If pruning a holder with a final status
changed the temporary generation and caused validation to
fail, the transaction uses the locked commit. The locked commit makes the
pruning durable, and a body replay against a change that was never stored would
fail again. Cancellation before dispatch leaves no state. Cancellation after
dispatch is equal to a crash.

**Locked replay** keeps the key locks, membership locks, and directory locks of
the transaction. Other transactions cannot write those keys, so sustained writes
cannot cause body replays without limit. A replay that needs a directory lock
that its identity does not hold, or the split of a full leaf, renews the identity
([ADR-090](adr/090-directory-holds-last-for-the-identity.md)).

### Transaction interruption

Snapshot transparency applies to commit outcomes and validated error outcomes.
A panic is not an error outcome. Its payload propagates without validation or
body replay, even when the body saw an inconsistent snapshot.

An active identity and its retirement guard are one resource. The guard is
disarmed only after finalization succeeds. On cancellation or unwinding, the
retirement handoff moves the identity to the engine before control leaves the
owner. The engine then settles or pins the identity in background work. Locks
and prepared collection objects stay recoverable through the recovery manifest.
Helpers and GC release them later. A process abort skips unwinding and uses
normal crash recovery.

### Wound-wait prevents deadlocks

When a lock request conflicts with a holder
([ADR-002](adr/002-wound-wait-locking.md),
[ADR-024](adr/024-hold-and-wait-conflict-resolution.md)):

- An **older** requester wounds the holder. The holder's record gets a final
  status before the requester takes the lock. A foreign or in-doubt wound
  writes a pinned `Wounded`. A database instance that can prove its own victim
  retired writes `Aborted`.
- A **younger** requester waits and keeps the locks that it has
  (hold-and-wait). The wait has bounded steps, and the requester reads the
  held object again after each step, because the holder can leave the object
  before the requester learns its final status.

An older transaction never waits for a lock of a younger one, so no wait
cycle can form. A wounded transaction renews its identity and replays its body. The new
identity keeps the original priority, so the transaction does not starve.

Serial acquisition is a safety net. If the deadlock timeout fires, because of
sustained contention or two transactions with equal priority, the transaction
locks its leaves one at a time in ascending object path order. A total order cannot deadlock.
The number of identity renewals has no effect: almost all of them come from
wounds, which serial acquisition does not prevent
([ADR-129](adr/129-renewals-do-not-lead-to-serial-acquisition.md)).
A drop fences nodes with no such order, so it wounds a holder of equal priority
instead (see "Drops").

Directory locks and topology freezes follow the same rule, also in validation
under locks ([ADR-135](adr/135-a-lock-holder-waits-only-by-priority.md)).
Directory locks have no deadlock timeout. Between equal priorities, the order of
acquisition prevents a cycle: an identity takes all its directory locks, in
address order, before its key locks. A directory load of a transaction body does not wait for a pending
holder, as a key read does not
([ADR-090](adr/090-directory-holds-last-for-the-identity.md)).

Priority comes only from the timestamp, never from the random prefix. Identity
renewal changes the prefix. If priority used the prefix, two transactions with
the same timestamp could change order at each renewal and livelock.

### Locked commits take a lock admission

When many transactions write the same hot keys, hold-and-wait builds chains of
waiters, and the throughput of multi-key writers collapses. So an identity takes
a lock admission of its database instance when it engages, for a locked commit
or for locked validation, before its first lock. It keeps the lock admission
while it is engaged, also through a locked replay, and gives it back when it
commits or renews.

Until an identity of a transaction waits for a lock holder, each identity gets
its lock admission at once, outside the instance's admission limit. After that,
each new identity of the transaction waits for a lock admission within the
limit. The oldest waiting transaction by priority goes first. So a transaction that does
not conflict is not held back by hot keys of the same instance.

The admission limit adapts to the share of the admitted transactions within
the limit that wait for a lock holder, on a leaf or a directory, including
holders of other instances.
It shrinks while that share is high, and grows while the limit binds and the
share is low. Lock admissions outside the limit do not count. Every identity
that holds locks has a lock admission, so the wait for one cannot form a cycle
with lock waits. The `Locker` owns the limits and gives the lock admissions. Key
and directory locking take a lock admission and only report their waits. Each
instance keeps its own limit
([ADR-125](adr/125-locked-commits-take-a-lock-admission.md)).

Each hot leaf also has an admission limit, which holds for the first passes too.
A leaf gets one when a high share of its admitted identities waits for a lock
holder on it. An identity first takes the lock admissions of all the leaves that
it writes, all at once, and only then its lock admission of the instance. So a
hot leaf holds back only its writers, and the two waits cannot form a cycle
([ADR-130](adr/130-writers-of-a-hot-leaf-wait-in-their-first-pass.md)).

### Crash recovery

The `Monitor` handles a crash or a dropped transaction future:

1. **Lease.** While a transaction holds locks, it refreshes its record at half
   the pending-transaction timeout. The lease is expired when the last refresh
   is surely older than the timeout. Two facts can prove it: the timestamp of
   the record, less the allowed clock skew, or the time since this instance
   first saw that timestamp, which needs no skew.
2. **Wound.** A competitor changes the expired record to `Wounded` with a CAS.
   If the record does not exist yet, because the owner writes it lazily, the
   competitor creates it. If the CAS loses to a refresh or a commit, the
   competitor waits longer. CAS makes sure that only one of a wound and a
   commit wins. When the competitor wounds a pending record, it gives the
   lock list of that record to GC, which releases it as for a pinned
   identity (step 3). The list can be older than the lock set of the owner,
   so the release can miss locks. If the wound write was in doubt and
   landed, the competitor reads back an existing wound, and the release is
   lost.
3. **Owner acknowledgement.** An owner that returns and proves that no operation
   can still publish changes `Wounded` to `Aborted`. Only then does normal GC
   retention apply. Local pending state cannot rule out a wound from another
   instance, so a confirmed wound always causes identity renewal and a body
   replay. A wound from the same instance has the same effect, even if its
   write failed, because it closed the owner and the identity cannot commit.
   The replay does not depend on the acknowledgement, so the owner
   acknowledges the wound in the background and the replay does not wait.

   An identity that retires without a record can be wounded after it
   retired, through an old view of one of its holders. Its owner state is
   gone, so the `Monitor` keeps the retirement
   proof in a bounded set. When GC finds a `Wounded` record of such an
   identity, it acknowledges the wound for the owner. GC does not look for
   these records: it finds them only when it checks records for other
   reasons. A restart or an eviction from the set loses the proof, and the
   wound stays pinned. We accept this cost instead of a read or a record
   write each time such an identity retires.

   An owner that pins its own identity cannot acknowledge, but it knows its
   lock set. The `Monitor` keeps that set, with a limit on the number of
   sets, and the GC hint of the pinned identity makes GC release the locks
   inside its write budget. GC tries again after a failed release, and drops
   the set after one release completes. The record stays pinned. A lock that
   an unresolved operation adds later stays until a lock request on the same
   leaf removes it (see "Locks live in leaf content"). A reader drops it at
   once, so it costs no grace wait. A single release does not repeat the cost
   that ADR-071 rejects.
4. **Retirement handoff.** Cancellation, unwinding, and failed finalization keep
   the retirement guard armed, and the handoff gives the identity to waited
   recovery before control leaves the owner. A failed retirement is only a
   diagnostic. Wounds, leases, help-forward, and GC still recover the state.
   After a failed owner abort, the `Monitor` retries the abort until it
   succeeds or the lease of the identity expires. A success wakes the local
   waiters at once. At lease expiry, the `Monitor` turns the identity into a
   foreign one, so the waiters in the same database instance use the same
   recovery as peers. It also recovers the identity as a peer until its
   record has a final status, so a lock of the identity never stays without
   a record.

   A structural worker has no retirement guard. A worker writes its record
   before its gate, so graceful shutdown must not cancel it. Thus graceful
   shutdown waits for a structural recovery pass that started, and starts no
   new one. A sweep stops in the same way (see
   [Restructurer schedules, StructuralRecovery owns durability](#restructurer-schedules-structuralrecovery-owns-durability)).
   A collection drop that settles a topology participant waits for clean-shutdown
   work, so a cancelled drop does not cancel the workers of the settlement.
   Graceful shutdown stops a settlement between two structural intents.

## Collections

`CollectionPath` holds raw names. Resolution walks the directory in each parent
collection record and returns a collection bound to an opaque collection ID.
Point operations route by ID and do not check the ancestors again.

Every collection has an `_i` collection record with a bounded, sorted directory
of child names to child IDs, and an `_r` tree root with only node state. The
entry in the parent directory decides whether a collection exists, not the
presence of its objects. The root collection is permanent, holds keys, and has
a reserved ID outside the generated range.

A load of a collection record does not wait for pending readers. A write lock
request resolves them with wound-wait
([ADR-089](adr/089-directory-loads-do-not-wait-for-readers.md)). A body load
does not wait for a pending writer or a pending topology freeze
([ADR-090](adr/090-directory-holds-last-for-the-identity.md)). Validation without
locks, as in a read-only transaction, does not wait for a holder whose
transaction record is pending at the barrier: that holder had not committed at
the barrier, so the transaction serializes before it. A missing transaction
record does not show this, because GC can reclaim the record of a committed
holder
([ADR-120](adr/120-read-only-validation-does-not-wait-for-a-pending-directory-holder.md)).

A binding of a collection can change only through a drop, and a drop cannot
commit while a transaction holds a lock on a leaf of the collection, or before
a direct commit on that leaf. So a commit pass takes no directory lock and does
no directory validation for a covered binding read
([ADR-092](adr/092-key-accesses-cover-the-binding-of-their-collection.md)). The
point accesses of the pass decide the coverage, because each one locks a leaf
of its collection. A covered binding of a child also covers the binding of its
parent, because a collection with a child cannot be dropped. If the binding is
stale, the access to the leaf reports `StaleCollection`, and the body replays
after the directory reads are checked again. A missing leaf means that its
collection was dropped, except after an in-doubt CAS on it, which stays in
doubt.

A create prepares an unreachable record and root at a fresh ID, then publishes
`name → ID` through the locked commit. An abort and GC reclaim the prepared
objects. An in-doubt create of one of them that lands after GC checked the
aborted record leaves an orphan. Nothing reads it, and nothing deletes it: a
sweep for unbound collections would list every node of the database. Open,
create, drop, and child listing all use the transaction machinery, and `Transaction` overlays their changes for
read-your-writes. `Algo` runs collection and key locking around the same
validation barrier and the same commit point.

### Drops

A drop freezes the topology of the target collection and installs its identity
as a drop intent on every root, index node, and leaf. Every earlier participant
must settle before the drop enumerates nodes. A point operation checks only the
node that it already reads. An aborted intent can be removed, a pending intent
takes part in wound-wait, and a committed intent reports a stale collection
handle. A load of a transaction body does not wait for a pending intent,
because a body replay can hold a key lock that the drop waits for
([ADR-118](adr/118-body-loads-do-not-wait-for-a-pending-drop-intent.md)).
Validation does not wait for a drop whose transaction record is pending at the
barrier. It waits for any other drop
([ADR-127](adr/127-how-a-pending-drop-conflicts-with-other-transactions.md)).

A drop commits without a new state of the nodes that it fenced. So a leaf state
with a drop intent proves nothing about its keys when it is unchanged:
validation reads the status of the drop, and a cut point does not use the state.

A drop fences the standalone nodes in parallel, and then the tree root. So it
can hold one node while it waits for a holder of another, and a drop also
wounds a holder of equal priority (ADR-127). After the commit, a background
task deletes the objects of the collection, and the drop does not wait for it.
Shutdown stops this task, and GC deletes the objects that stay.

A later drop replaces the drop intent of an aborted or wounded owner in the same
CAS that installs its own fence. A final status does not clear the stored
intent, and reading again does not make progress. Other pending holders must be
resolved before that CAS. A committed drop from another transaction rejects the
new drop.

Cleanup after an aborted drop needs separate evidence of completion for the
root, each standalone node, and the collection record. It must check the
topology freeze even if the record lists no directory locks, because a record
can list a drop before it lists the directory locks.

### Identities own collection resources

A transaction identity owns its collection ID reservations and prepared
objects. A body replay reuses them. An identity renewal replaces them, because
GC can reclaim resources of the retired identity. For that reason the engine
allocates the identity before the first body execution. The allocation is local.
The transaction record and the locks come only when the commit needs them.

`Engine` gives the same `CollectionStateResolver` to `CollectionCatalog` and to
`Locker`. The catalog can then resolve collection state without access to the
locker, and neither `NodeStore` nor the catalog coordinates collection records.

## Collection trees and structural changes

A small collection has one leaf, `_r`. When `_r` splits, it becomes an index
node over leaves with contiguous key ranges. Each level has right-sibling links,
so a traversal from stale cached index nodes can move right after a split and
still be correct.

An index needs at least four children for a soft cap split, so each half keeps
two. With long keys, an index with two children can be over the soft cap. Its
split would make the parent over the soft cap too, and the root split would
repeat without end.

```mermaid
flowchart LR
  Root["_r index"] --> Left["leaf · low range"]
  Root --> Right["leaf · high range"]
  Left -->|right sibling| Right
```

An underfull node merges into its right sibling
([ADR-073](adr/073-merge-nodes-into-right-sibling.md)). The drained node stays
until its collection is dropped, so a stale route passes through its right link.
Each node stores its low key, so a route that finds an old cached copy of a
merge target reads it again. Until the drain lands, a merge reservation on the
target keeps its copies of the drained entries, and only the merge intent can
remove the reservation. `_r` never merges, so the tree height never decreases.

`TreeRouter` has the routing logic. Key resolution, the key-lock view, GC, and
the `Restructurer` each have their own handle for their own workflow. The
handles share one decoded cache, and none of them has structural intent access
or its own topology state.

### Restructurer schedules, StructuralRecovery owns durability

`StructuralRecovery` owns each structural intent from its first write to its
deletion or recovery. It classifies phases, fences source writers, checks
reachability, removes unreachable nodes, and settles topology participants. The
`Restructurer` does not read durable phases. Toward recovery, it only runs a
requested recursive parent split and returns the result.

Splits and merges share one lifecycle and one parent reconciliation step. The
`Restructurer` gives each candidate to the split module or the merge module.

Graceful shutdown stops a sweep between batches and parent reconciliations,
and waits for the step that already started. A cancelled step would keep its
topology participants and gates, and the writers of other instances would wait
for them until the pending timeout.

### The topology policy decides, the restructurer changes

Each topology policy is one struct with two traits. `SizeCausesPolicy` has
the soft caps, the underfull threshold, and inline pressure, and only the leaf
sizes decide. `TopologyPolicy::SizeCauses` selects it alone, for a topology
that is predictable. `WritersPolicy`, the default, contains one, and gives it
the reasons that it does not refine.
`TopologySignals` receives the topology signals of the transactions and the
leaf coordinator, and queues candidates. `TopologyDecisions` answers the split
and merge modules, which check each candidate again on the current node:
whether and where a leaf splits, and whether two leaves merge. Each policy
keeps the state that its decisions need. The split and merge modules keep the
checks that do not depend on the policy, with their own node size limits:
capacity splits, index nodes, tombstone reclamation, and the limits that a
node must fit.

`StructuralHintSink` is the single intake of the topology signals. It queues
the capacity splits and the merges of underfull index nodes itself, with every
policy. It gives the other signals to the policy, which ignores the ones that
it does not use. `MaintenanceCandidates` is only the queue.

Committed leaf writes, parent reconciliation, and capacity rejections queue
candidates. The leaf write that only takes a structural gate queues none,
because the structural change checks the node again itself, and a merge
candidate of the gated leaf could undo its split. With the default writers
topology policy, the soft caps, the underfull threshold, and inline pressure
decide, and the write spans that the writers of the leaf entries show move soft
cap splits and cause merges
([ADR-084](adr/084-size-causes-are-the-default-topology-policy.md)). A database
instance that loses leaf CASes on a key to other database instances also splits
the key away from their keys. It knows its own writers from the transaction
identities of its recent owner operations
([ADR-085](adr/085-lost-leaf-cas-separates-the-keys-of-database-instances.md)).
Contention comes before write spans, and write spans come before leaf sizes. So
a contention split can divide a write span, and a database instance merges two
leaves, for either cause, only when all the recent writers of live values in
the two leaves are local, or when one of the leaves has no live value of a
recent writer
([ADR-088](adr/088-contention-comes-before-write-spans-and-sizes.md)).
No policy merges leaves because scans cross their boundary
([ADR-086](adr/086-remove-the-avoidable-time-policy.md)). A new candidate wakes
the restructurer after a short delay, so that one sweep takes a burst of
writes. A deferred candidate waits for the next sweep, which comes at most a
fixed interval later, so a busy node cannot cause a tight retry loop. A deferred
capacity split waits only for the next batch of capacity splits. A merge
defers while a live transaction holds a lock on its source or target.

A sweep can have many more leaf changes than one change at a time can make. So
it changes different nodes at the same time, in batches of a fixed size. Each
change keeps its own topology participant, but the participants of one
collection share one CAS. Two changes of the same node go in different batches,
because the gate or the reservation of one stops the other. The batches come
from cached state, so a change of a batch can still meet another one, and
defer.

A bulk load can queue soft cap splits faster than the restructurer makes them,
so a sweep can take longer than the bounded wait for leaf capacity. Thus the
capacity splits do not wait for all the changes of a sweep: it starts with one
batch of them, and makes the next batch of them after each batch of other
changes. So neither kind can stop the other. Of the other changes, a sweep takes
the splits first and the merges last. A merge of a node that also needs one of
these splits waits for the split, and then checks again the leaves that the
split made.

The changes of one batch often have the same parent. A batch makes the node
writes of its changes first, and then reconciles each parent once for all of its
changes, with one gate and one CAS. Different parents change at the same time,
because the changes of a bulk load have many parents. The sweep, the deferred
reconciliations, and structural recovery of one database instance take turns
for each collection. Without the turns, they lose the gates of the parents to
each other, and each loss sends changes to recovery. The turns do not cover
other database instances, and their recovery and deferred reconciliations
mostly find parents that already agree. So a reconciliation takes the gate of a
parent only if a read shows that the parent does not agree with its children
yet. Without this read, these reconciliations hold the gates that the sweep
needs.

### A leaf split first tries without a gate

A split of a leaf that is not the root runs in a turn of the leaf coordinator, so
the local writers of the leaf wait. It records the leaf revision in its intent
and creates the right node at the same time, and then shrinks the leaf with one
CAS on that revision. If a writer of another database instance wins, the next
attempt takes the structural gate
([ADR-128](adr/128-a-leaf-split-lands-in-one-coordinator-round.md)). All other
splits, and merges, always take the gate.

So a Preparing intent can already have a node. Recovery changes the intent to
Cancelled before it deletes that node, and the worker can then not link it.

### Fence on the recorded revision

Recovery fences a source writer against the source revision that the Ready
transition of the intent recorded, not against the current structural gate. A
worker publishes its split shrink or merge drain with one CAS that expects that
revision. The revision alone tells whether the worker can still land, and a
later structural change of the same source cannot protect an abandoned intent.
A source at that revision without a gate belongs to a split in one coordinator
round, and then the topology participant of the intent is the worker.
A state of a node never comes back while the node exists, so the recorded
revision cannot come back
([ADR-105](adr/105-a-node-state-never-repeats.md)). Structural recovery runs on its own schedule in its
own namespace, and does not use the GC candidate queue.

## Storage, caching, and consistency

The decoded object cache is the coordination boundary for point operations, not
only an optimization. It combines the typed cache of
[ADR-036](adr/036-decoded-object-cache-with-bounded-freshness.md) with the causal
order of [ADR-043](adr/043-causally-coordinated-backend-operations.md). The
[cache guide](guides/caching.md) gives the full model and why it is sound. The
[storage evidence rules](guides/storage-consistency.md) give the type rules.

```mermaid
flowchart TD
  Access["Reader · KeyResolver · Monitor"]
  L1["CachedStore<br/>decoded L1 · evidence · path lanes"]
  L2["Optional persistent L2<br/>encoded bodies and evidence"]
  Backend["Backend"]

  Access -->|"freshness requirement"| L1
  L1 -->|"miss or insufficient evidence"| L2
  L2 -->|"miss or validation"| Backend
```

All typed objects share one byte-weighted cache with one budget. It evicts in
an order near least-recently-used, with second chances (CLOCK): a hit only sets
an access bit under the shared lock of its shard, so that the readers of a hot
path, such as the root of a tree, do not wait for each other. A state that a
newer one replaces stays as an entry of its own. It does not count as used, so
it gets no second chance unless a read uses it
([ADR-136](adr/136-a-replaced-state-stays-until-the-cache-evicts-it.md)). Each physical
path has one decoded type. Values are not cached separately: the reader gets
them from the inline bytes of the leaf or from the decoded transaction record
of the writer. Eviction does not revoke observations that readers or
transactions already hold.

The optional L2 stores encoded bodies, revisions, and currentness points on
disk. It admits a body that a backend read returned, and a state that L1
evicts when reads used it and L2 has no copy of it
([ADR-116](adr/116-an-evicted-state-that-reads-use-goes-to-the-persistent-cache.md)).
A replaced record stays until its index bucket needs the place, or its segment is used
again. Only a
[snapshot](#fast-paths) reads it, by its revision (ADR-133).
One bounded worker task owns all its file I/O. It runs each file call on
Tokio's blocking pool and has one call in flight, so under overload GlassDB
skips L2 instead of queuing blocking tasks without limit. A periodic sync is
the exception: it runs next to the other calls, so lookups do not wait for it
([ADR-123](adr/123-a-persistent-cache-sync-does-not-block-lookups.md)). Open
and shutdown have deadlines and fail open. A shutdown that times out aborts the worker task, but a
file call that already runs keeps the file lock until it returns. Open therefore
retries the lock until the open deadline, so a reopen of the same directory
survives a slow shutdown.

After the open, an L2 error does not turn L2 off. A failed write marks the
index bucket of its path dirty, and a failed sync marks every bucket dirty.
Reads skip a dirty bucket, so a pointer that a failed change left cannot return
a superseded state. The next write into the bucket clears it
([ADR-121](adr/121-the-persistent-cache-skips-dirty-index-buckets-instead-of-turning-off.md)).

### Evidence rules

A cache entry is always usable knowledge: a decoded value with its revision and
evidence, or a definitive absence. Uncertainty is the absence of an entry, so no
lookup can use it by accident.

A sequence point is an ordered event that one open database allocates just
before a backend call. A definitive result with that point proves that its state
was current at some time no earlier than the point. Sequence points are local to
one open database. L2 persists them only to continue the timeline at the next
open of the same database.

A caller states the evidence that it needs as a freshness requirement:

| Requirement | Accepts |
| --- | --- |
| `ANY` | any usable entry |
| `after(barrier)` | evidence that reaches a currentness barrier |

An `ANY` decision needs a separate proof, such as later validation or a
conditional mutation
([cache guide](guides/caching.md#decisions-from-any-reads)). A conditional
mutation proves only the changes that it makes. So the read-modify-write step of
a store (`NodeStore::converge`, `CollectionStore::converge`) accepts a result
without a write, or a missing object, only from a state that satisfies the
freshness requirement of the caller. A currentness barrier is captured after the
prerequisite work and before the operations that depend on it. Transaction
validation captures one after the body and before the lock CASes. GC and
structural recovery capture their own. Higher layers can hold and compare
barriers and requirements, but cannot create evidence ([currentness
barriers](guides/caching.md#currentness-barriers)).

A CAS receipt proves that one conditional change took effect. It does not prove
that the installed state is still current, and a later read cannot renew its
proof. In a coordinator round, only a member whose changes were in the CAS gets
the receipt. A skipped member keeps the loaded observation
([CAS receipts](guides/caching.md#cas-receipts),
[coordinator rules](guides/caching.md#coordinator-mutation-evidence)).

### One backend call per path at a time

In one open database, `CachedStore` serializes backend point calls on the same
path:

```text
check cache → acquire the path lane → check cache again → allocate invocation point
→ call backend → reconcile cache and observations → release lane → complete
```

The second check stops a waiter from calling the backend when an earlier call
made it unnecessary. The invocation point is allocated inside the lane, so local
order and backend order agree. Reconciliation happens before the lane is
released, so no caller sees a completed call whose result is not in the cache.
Different paths run concurrently, and code must never hold two path lanes at the
same time. Compatible reads can share one backend read when its invocation point
satisfies their requirements.

An `ANY` cache hit does not take the lane. It can return an older state while a
mutation on the same path runs, but never a state already marked obsolete or in
doubt.

Listing is not coordinated per path. Each page gets its own invocation point.
Database metadata uses raw backend calls, because it is created or checked once
before concurrent access starts.

Reconciliation never guesses. A definitive result installs the exact state. A
rejected mutation invalidates only the matching knowledge. An in-doubt mutation
removes all knowledge for the path. If a caller cancels a mutation after
dispatch, a guard invalidates the path before it releases the lane, because the
mutation can still take effect. A cancelled read needs no invalidation.

### Invariants

The cache and the coordinator depend on, and keep, these properties:

1. Backend single-object reads and conditional mutations are linearizable. A
   read after a definitive mutation sees that mutation or a later state.
2. A conditional mutation stays safe if its predicate becomes true again,
   because revisions can repeat (ABA). A node, a collection record, or the
   backup registry never comes back to an earlier state, because each change changes its sequence
   ([ADR-105](adr/105-a-node-state-never-repeats.md),
   [ADR-106](adr/106-a-collection-record-state-never-repeats.md)), and each
   create starts the sequence at a random value
   ([ADR-109](adr/109-a-created-object-starts-at-a-random-sequence.md)).
   Create-if-absent is only for permanent idempotent paths, or fresh identity
   paths whose existence alone cannot publish newer live state.
3. In one open database, no two backend point calls on the same path overlap.
   The only exception is a cancelled mutation that can still run remotely.
4. A call on a path starts only after the earlier definitive result on that path
   is reconciled. Different paths do not wait for each other.
5. A cache entry that a lookup can find is always usable. A clean conflict
   cannot overwrite newer knowledge. An in-doubt or cancelled mutation leaves no
   knowledge for its path. The delete of an instant body is the only exception:
   the body never changes, so the cached state stays correct.
6. Evidence never goes past the invocation point that created it. Evidence for
   an unchanged state only increases.
7. A successful mutation publishes the exact installed state, so its caller can
   use the result without a read to verify it.
8. Path lanes and sequence points are local to one open database. Other opens
   and external writers are ordered only by backend linearizability and
   revisions.

A transaction body can use cached state freely, because validation checks every
dependency at the validation barrier. Committed and aborted statuses never
change, so the cache can keep them forever. `Wounded` can still change to
`Aborted`, so the object cache checks it again. The final-status cache of the
monitor keeps `Wounded` as well, because both mean that the identity cannot
commit. GC reads the durable record. Owner acknowledgement starts from its own
durable observation of the wound. A cached committed status can outlive the
cached record body. A blind wound, which created the record at an empty path,
does not prove that the identity never committed. When the monitor finds a
committed record reclaimed, or sees a blind wound, it keeps the first
requirement after that observation. A leaf observation that reaches it shows no
value of the identity, so the resolver drops the holder. An older observation
is reloaded at that requirement and resolved again. A decision of the leaf
coordinator drops the holder at once, because its CAS fails on a stale leaf
([ADR-104](adr/104-a-blind-wound-does-not-prove-that-the-identity-never-committed.md)).
A missing historical body never becomes a missing key or a missing collection.

## Backups

A backup copies the whole database at one instant, the backup instant, and
writers continue through it
([ADR-126](adr/126-writers-continue-through-a-backup.md)). It uses two
identities:

- The instant identity. The backup puts an instant mark on each collection
  record, parents first, and on each leaf, in parallel. A mark names both
  identities, and changes no key. A leaf mark goes through the leaf
  coordinator, so it shares the CAS of the writers of the leaf. When every object has a mark, the backup
  commits the instant identity. That commit is the backup instant.
- The copy identity stays pending while the backup reads the values. The
  backup registry `mydb/_b` lists it, so GC keeps the committed records that
  the marked objects name. Only one copy runs at a time.

A writer on a marked object takes a side of the instant. It is before the instant only
if its commit lands before the instant
([ADR-134](adr/134-a-commit-before-the-backup-instant-lands-before-it.md)). So it
needs a permit of the backup participant with which its instance joined the backup
([ADR-132](adr/132-direct-commits-stay-direct-while-a-backup-marks.md)). Without a
permit, a direct commit takes the locked commit, and a locked commit waits for
the participant or for the instant. The record of a locked commit keeps the
side. A writer that took its locks before a mark does not know of it, so the
backup waits for each writer that its marks find.
Before the instant, the backup closes the list of participants, wounds each
one, and waits for its acknowledgement. Each change of the registry changes its
sequence, so a late CAS cannot open the closed list again. If a participant
stays silent, the backup marks again with a new instant identity. Merges and
drops wait for a mark until the copy ends. Splits and creates continue: a new
node or collection gets the mark of its source or parent.

An object can also have the marks of up to four snapshots
([ADR-133](adr/133-stale-views-fall-back-to-a-snapshot.md)). A snapshot has no
participants: a commit on an object with the mark of a pending snapshot waits for the
instant, or wounds the instant identity if it has priority over the snapshot.

The first change of a marked object after the instant creates its instant
body, with create-if-absent, before its CAS. The body is a separate object at
`mydb/_v/<instant>/<collection>/...`, named by the object and the sequence
number of the body that the writer read. The CAS puts that sequence number on
the mark, so the copy reads the body of the CAS that landed and not the body
of a CAS that failed.

The copy walks each tree in key order. It keeps in memory at most one batch
of nodes for each level, the entries of a fixed number of leaves, and the
values of its reads in flight. It reads the instant body that a mark names, or
else the current body. It resolves each holder to its side of the instant.
Then it checks that the copy identity is still pending, writes its manifest
last, aborts the copy identity, and deletes the instant bodies. A writer
removes an old mark in its own CAS when it knows that the copy identity is
final. If the caller drops the backup, or the database shuts down, a
background task gives both identities a final status. The registry keeps the
copy identity, because the marks stay. Shutdown waits for that task. The next
backup or a full GC deletes the instant bodies that a stopped backup leaves. A
restore writes the backup into a new, empty database through ordinary
transactions.

## Object layout

| Marker | Object | Path |
| --- | --- | --- |
| `_c` | collection namespace | `mydb/_c/<collection-id>` |
| `_i` | collection record | `mydb/_c/<collection-id>/_i` |
| `_r` | tree root | `mydb/_c/<collection-id>/_r` |
| `_n` | standalone node | `mydb/_c/<collection-id>/_n/<node-id>` |
| `_y` | yield requests | `mydb/_c/<collection-id>/_y` |
| `_t` | transaction record | `mydb/_t/<a>/<b>/<transaction-identity>` |
| `_s` | structural intent | `mydb/_s/<participant-id>/<intent-id>` |
| `_b` | backup registry, with the backup participants | `mydb/_b` |
| `_v` | instant body | `mydb/_v/<instant>/<collection-id>/i/<sequence>` (record), `.../r/<sequence>` (tree root), `.../n/<node-id>/<sequence>` (node) |

Collection IDs, node IDs, transaction identities, and structural intent IDs have
16 bytes. Paths encode them with an order-preserving base64 alphabet, so paths
sort the same as the raw bytes. Keys stay as raw bytes inside leaves.
Transaction records and structural intents store raw IDs and keys, not paths, so
a database stays valid after it moves to a different prefix.

A writer and a revision are different things
([ADR-023](adr/023-slimmed-backend-trait.md)). The writer is the transaction
identity that committed a value. For an external value, it tells the reader
which transaction record holds the value. The revision identifies the content of an object for
conditional mutations and cache checks. Validation compares writers. The lock
CAS uses revisions.

## Garbage collection

A transaction record is live while a node or collection record refers to its
identity. GC is therefore a reachability problem, not a timer. A direct commit
names writers that never had a record, and that is not a dangling reference:
only existing records are candidates. GC is a candidate-driven reverse
mark-sweep ([ADR-022](adr/022-garbage-collection-mark-sweep.md)):

- **GC check from the candidate.** A forward mark would read the whole database on each
  cycle. Instead, each record lists its own claims in its recovery manifest, so
  a GC check reads only the few nodes and records that the candidate names.
  Terminal leaves must meet the GC freshness bound. Collection and node IDs are
  never reused, objects are created before a commit or link publishes them, and
  published nodes stay until the collection is reclaimed. For those reasons a
  cached absence cannot hide a later live route. It can hide an unreachable
  node: a structural change names a node before it creates it. So when GC
  lists the nodes of a dropped collection, it reads a cached absence again
  under its barrier.
- **GC hints.** `TxIdentities`, `DirectCommit`, and `Restructurer` report candidates
  through `GcHints`. A report never waits for queue space, the backend, or GC. A
  full queue drops the report and counts the loss. A hint wakes GC but does not
  start a LIST. GC scans find the records that dropped hints miss.
- **Local state.** Each opened `Database` has its own GC state, and clones share
  it. Memory, admission, and concurrency are all bounded. GC scans have their
  own capacity, so they can find work after hints are dropped.
- **Status before leaves.** GC checks only committed and aborted records
  ([ADR-071](adr/071-gc-skips-pending-and-wounded-transactions.md)). The two
  exceptions are the owner acknowledgement of a wound that GC makes from a
  retirement proof of its own instance, and the single release of the lock
  set of an identity that its own instance pinned, or wounded after its
  lease expired. Crash recovery describes both. GC reads the status first,
  then captures a currentness barrier, and makes the reads that prove the
  absence of a reference after that barrier. Write-back sets a committed
  transaction as the writer of each key it wrote, and only an owner with a
  retirement proof writes `Aborted`
  ([ADR-059](adr/059-pin-foreign-wounds-until-owner-retirement.md)). So the
  check cannot miss a writer or a value-bearing lock, and its safety does not
  depend on time ([ADR-079](adr/079-gc-safety-does-not-depend-on-time.md)).
  Before GC deletes a committed record, it releases the locks on keys that the
  transaction did not write
  ([ADR-095](adr/095-the-record-lists-every-lock-of-the-identity.md)). A CAS
  that adds a holder cannot land after GC deleted the record of its identity,
  on a leaf or on a collection record, so no stray holder exists
  ([ADR-105](adr/105-a-node-state-never-repeats.md),
  [ADR-106](adr/106-a-collection-record-state-never-repeats.md)). An in-doubt
  create of a `Pending` record can still land after GC deleted the final
  record of its identity. The new `Pending` record has no holders, and GC
  never deletes it.
  [ADR-071](adr/071-gc-skips-pending-and-wounded-transactions.md) accepts
  this storage cost, as it does for the record of a crashed owner. After the
  reference checks, GC reads the backup registry fresh. While it lists a
  pending copy identity, GC defers the delete of a committed record with
  writes. Marks name the identities of a backup after its copy ends, so GC
  keeps their records while the registry lists the backup. A backup removes
  the ended backups from the registry after its instant commits, because its
  marks replaced theirs on the objects that it visits. A mark has an effect
  only while the registry lists its backup, and a writer reads the registry
  before the status of a mark
  ([ADR-126](adr/126-writers-continue-through-a-backup.md)).
- **Retention period.** GC still waits the pending timeout plus the allowed
  clock skew, from the last update of the record, before it checks a final
  record ([ADR-079](adr/079-gc-safety-does-not-depend-on-time.md)). The wait
  makes false in-doubt commit outcomes and leaked wounds rarer. It is not a
  safety rule.
- **Reclamation through the coordinator.** GC releases locks through the unlock
  methods of `Locker`, so its changes batch with live traffic in the same
  coordinator round ([ADR-029](adr/029-gc-through-shard-coordinator.md)). Entry
  references, membership locks, directory holders, and topology participants
  each need their own completion evidence. GC deletes only the exact revision
  that it checked. It reclaims a dropped collection one node page at a time,
  then its yield requests, and removes the root and the collection record last.
- **Writer independence.** GC backlog never blocks transaction admission or
  completion, adds requests to the commit path, or runs inside transaction
  bodies. At the GC limit, garbage only stays longer. Shared CPU, backend
  requests, and coordinator rounds can still affect transaction latency.

GC deletion counts are approximate: a delete of a missing object succeeds, so
two database instances can count the same deletion.

### Write budget and check scheduling

Background GC limits its writes with a write budget
([ADR-078](adr/078-full-gc-and-gc-write-budget.md)). The engine gives GC a
read-only `WriteMeter` of the writes of its `StatsBackend`. GC estimates its own
writes from the outcomes of its checks, and earns budget from the other writes
of the instance: about one GC write for each other write, spent over about ten
minutes, plus `GcLimits::base_write_rate`. So under a sustained load GC keeps
up with the garbage of its instance, and after a burst it uses the budget of
the burst. Each check reserves a write before it starts, so a refill cannot
start a burst of checks. The count needs no attribution in the write path, so
it is rough: splits, merges, and lost CASes also add budget.

The scan capacity follows the budget: about the checks that the spend limit
allows while a candidate holds its slot, between a floor and the maximum of
`GcLimits`. The hint capacity is the maximum of `GcLimits`, so that hints wait
instead of being dropped while the budget limits GC
([ADR-101](adr/101-hints-wait-while-the-write-budget-limits-gc.md)).
Concurrency starts at one check. Below 8 it grows while ready work waits. Above
8 it grows only while most checks of a round write, so checks that only read, of
records that stay live, keep it at 8. `Parallelism::gc` is only a safety limit.

Checks run in a pipeline. Status reads run without pauses. A reclaimable record
gets a currentness barrier when its status read completes
([ADR-079](adr/079-gc-safety-does-not-depend-on-time.md)), and joins an epoch.
The reference checks of an epoch start together, when the epoch is full or its
wait ends, after one second or less. They share their leaf reads and complete
independently. When a writer confirmed a leaf after the barrier, the check needs
no read of it, so GC seldom delays the writers of a busy leaf
([ADR-131](adr/131-gc-reads-a-leaf-only-when-no-writer-confirms-it.md)).

### Full GC

`Database::collect_garbage` runs a full GC
([ADR-078](adr/078-full-gc-and-gc-write-budget.md)). It lists every transaction
record once and checks each one with the same rules and the same check
pipeline as background GC, outside the candidate queues, the scan cadence, and
the write budget. It does not wait for retention periods, so the caller repeats
it until no record is deferred. It runs in the
caller's task. A caller that drops it can stop a check partway, which is safe
for the same reason as a background check that stops at shutdown. Benchmarks
use it to start a measurement with no garbage from the warm-up.

### Adaptive GC scans

GC scans are a backup for dropped hints. Each scan turn does at most one LIST.
Database instances scan shuffled prefixes independently, with no reservations,
leases, or coordination writes. LIST is not a snapshot, so scans must repeat.
A LIST waits until the check pipeline has taken each listed record.

Each instance scans at one depth: the transaction root, 64 prefixes, or 4,096
prefixes. A traversal that still has a cursor after enough pages makes the depth
narrower. To make it broader, the instance counts records in random prefixes and
picks the broadest depth that its page budget per prefix can cover. A depth
change resets the samples and the schedule, but running traversals keep their
prefixes. A prefix can have only one active traversal, which limits the number
of held cursors.

The delay between turns follows the recent share of scan-origin checks that
made progress, with random variation and a cap tied to the pending-transaction
timeout. So scans slow down when other instances reclaim their records first.
A hint dropped since the last turn also counts as progress, because only a scan
can find its record
([ADR-078](adr/078-full-gc-and-gc-write-budget.md)). Errors use separate
retries and never count as idle turns. These limits are initial values.
Production workloads must guide later tuning.

GC runs only while a `Database` handle is open. To add GC capacity, open a
database instance that submits no transactions. All local GC state is
disposable. Reclamation needs running instances, a working backend, and enough
GC capacity.
