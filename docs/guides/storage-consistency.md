# Storage evidence rules

The modules that keep these rules name them in their module documentation, in
the form "Changes to this module require the review in
`docs/guides/storage-consistency.md` (E1, E5)." They are in
`crates/glassdb-storage/src/`.

Review every change to these modules, including visibility, conversions, tests,
and moves. Changes to their exports must preserve the same restrictions. The
[cache guide](caching.md) explains the currentness model and the constraints
that the cache keeps; [GLOSSARY.md](../../GLOSSARY.md) defines the terms.

## E1: Sequence points belong to one database instance

An operation's point is allocated immediately before backend invocation. It is
a lower bound on when its exact state was current, not a revision or a
completion point. Completion time cannot advance its evidence, and a newer
point cannot order the contents returned by overlapping operations. Points
from different database instances are not comparable.

Raw allocation and representation helpers are storage implementation details.
Their only uses are backend invocation, shared evidence, and persistent-cache
encoding and decoding. They must not derive barriers or requirements from an
observation. The one permitted recovery handoff passes the opaque recovered
point from the opened persistent cache to the new timeline of the same database
identity. That timeline and its approximate staleness cutoffs must follow every
recoverable point.

## E2: Requirements and barriers are opaque

Only `Timeline` constructs a currentness barrier. Capture it after prerequisite
work and before dependent operations. Requirements are constructed only as
`ANY` or `after`, and combining two requirements preserves the stronger one.

Neither barriers nor requirements expose their point, including to other storage
modules. Use predicates to check evidence. Do not add raw-point constructors,
getters, serialization, defaults, or conversions from observations, receipts, or
requirements, including implicit conversions. Copying a barrier does not capture
another barrier. A requirement states what must be proved and must never become
evidence itself.

## E3: An observation retains one exact state

Keep its path, decoded value or absence, revision, and evidence together. The
internal fields and evidence operations stay `pub(super)` to the cached-store
module and its implementation children. Do not widen them to `pub(crate)`, and
do not expose payload mapping, raw watermark accessors, setters, or constructors
to typed stores. Preserving the
cache implementation's existing access does not give other storage modules
permission to manufacture observations.

The shared evidence cell and the backend revision inside a `Revision` remain
private to their module. The cache implementation advances evidence through the
provided operations and borrows that token for conditional operations; neither
can be stored, swapped, or replaced directly. Do not add public constructors,
`Default`, conversion traits, or mutable access to the backend revision. Higher
layers may retain, compare, and serialize a `Revision`, but cannot manufacture
one.

Advance evidence only from a definitive backend result or confirmed evidence
for that exact state. Equal contents at different paths are not the same state.
Independent absence observations must not be assumed to share evidence.
Changed-state and error results cannot advance an old state's evidence.
Eviction removes discoverable knowledge, not the historical facts retained by
an observation. A requirement alone cannot supply evidence for an update.

## E4: A CAS receipt proves one applied CAS

An applied result confirms that one CAS took effect. It does not establish a
transaction commit or promise that the installed state remains current when the
reply arrives.

Only an applied backend CAS may construct a receipt. Keep the expected revision,
exact installed observation, and original invocation point bound to that
mutation. Checking the installed state later cannot renew the precondition
proof.

Reads, failed or in-doubt mutations, and plans with no staged changes cannot
become receipts. Conversion to the installed observation remains explicit, and
that observation does not prove the mutation. Do not build an observation from
the expected revision and the installed body, because they identify different
sides of the transition. Do not add `Deref`, `AsRef`, `From`, payload mapping,
or raw-point extraction. Participation in a coordinator batch is a separate
proof owned by that coordinator.

## E5: A cut point lies inside every currentness interval

The shared evidence of a state also keeps the start of its currentness
interval: the completion point of the first operation that observed the state.
It is allocated after the operation completes, so it can only begin an
interval. It never advances a watermark, and a later completion never moves the
start. The persistent cache stores the start with the watermark, and a reopened
timeline follows both, so a start can come from an earlier open of the same
cache. A state that the persistent cache supplied with no stored start has no
interval, but a part of it can have one from its carried start. An absence has
no interval either: it has no revision, so a later absence shares its evidence
even if the object existed between them. When the decoded cache evicts a
present state that the persistent cache has no copy of, and reads hit its path,
the persistent cache can store the state with its start, its watermark, and its
carried starts, if no change of the path started since the eviction. When the
decoded cache evicts a present state that the persistent cache has a copy of,
and at clean shutdown, the persistent cache keeps a newer watermark for the
same path and revision. It writes it only in the index slot, under the slot's
integrity check, and the reopened timeline follows it too.

While a snapshot uses a state of a leaf or a collection record, the decoded cache keeps it as
an earlier state after a replacement or an invalidation, and an evicted one goes to a persistent record
of its own. The state keeps its start and the watermark that it had. A state that
comes back from that record is an earlier state, never the latest state of its path.

A leaf state can also keep a carried start for each of its parts: a key with
a committed writer, the membership generation, or the key membership. Only
the install that makes a new state the latest state of its path sets them,
from the state that it replaces, and only for a part with the same value in
both. The value of a part never comes back after it changes, so the part did
not change between the two states. A carried start can only begin the interval
of its part, never the interval of the state. The persistent cache stores the
carried starts in the record, under the record digest, and the reopened
timeline follows them as it follows the start.

A cut search reads the starts and the watermarks only inside the cached-store
module. A planned target is the latest start among several states, raised to
the staleness cutoff and to the monotonic floor of the stale view, if there is
one. A read-only `Database::tx` has no floor. The transaction captures the
staleness cutoff when it starts, and it is not a barrier. One state needs no
start.
A state whose watermark is before the target is checked against the barrier
that the plan captures after the target. That barrier follows the target, so
the target never becomes a requirement. The plan runs after the body, so the
same barrier also serves as the validation barrier when a state changed.

Only a stale read-only transaction raises the floor. A completed cut raises
it to the latest start of its states. A cut raises it to the barrier of its
plan instead, which follows the target, when an earlier cut raised the floor,
the floor and the latest start of the states are older than the staleness
cutoff, and a state of the cut did not reach the target before its check. A
fallback to optimistic validation raises it to the validation barrier, and a
locked validation raises it to a barrier captured after the locked pass. A
body that ran on a snapshot raises it to the barrier captured after the reads
of the snapshot (`ViewOrder::record_snapshot`).

The floor exposes its point only to storage modules. Do not convert it to a
barrier or a requirement, and do not raise it from a requirement.

## Review

For a change to these modules, identify the affected rules and check every new
export or conversion. Trace the facts used to construct or advance evidence.

The type contract relies on correct backend ordering and reconciliation in
`cached_store`. Those rules remain in the [cache guide](caching.md). The types
do not by themselves make every read-based decision safe.
