# ADR-117: A node CAS is fenced, and a structural gate is a listed claim

## Status

Accepted — implemented.

Extends [ADR-105](105-a-node-state-never-repeats.md) from coordinator rounds
to every node convergence, as
[ADR-106](106-a-collection-record-state-never-repeats.md) does for collection
records. Refines [ADR-104](104-a-blind-wound-does-not-prove-that-the-identity-never-committed.md):
a writer that finds a structural gate always finds the record of its holder.

## Context

A structural gate must not outlive the transaction record of its holder.
Otherwise each writer that needs the node waits for the pending timeout, and
then wounds the holder blind (ADR-104).

A transaction keeps this rule for its locks through its recovery manifest. GC
removes each listed claim before it deletes the record, and it keeps a wounded
record until the owner acknowledges the wound (ADR-059). No recovery manifest
listed a structural gate. The rule held only through a chain:

- GC keeps the record of a topology participant while the participant has a
  structural intent.
- The gate of the participant must not outlive that intent.

A worker beneath the participant of another change, and a parent
reconciliation worker, had no record at all.

The simulation shows the gaps when its stray-holder check also reads the
structural gates:

- A gate CAS lands, but its result is lost. The node convergence returned the
  doubt as a storage error, so the worker took the gate as not taken and never
  released it. The leaf coordinator fenced such a CAS (ADR-105), but the other
  node convergences did not.
- Recovery deleted an intent and left the gate of its participant.
- A worker that could not release its gate discarded its intent.
- A wounded participant whose worker was still running took the gate again
  after recovery deleted its intent.

No CAS covers both a node and an intent, so a fix of each link leaves a race.

## Decision

### Each node convergence fences an in-doubt CAS

A node convergence fences an in-doubt CAS as a collection record convergence
does (ADR-106). It loads the node again at a fresh barrier:

- If the node sequence differs from the expected one, the CAS can never land,
  and the convergence decides again on the loaded state.
- If the node sequence is the expected one, the convergence writes the loaded
  state again, which changes only the node sequence. A lost write fences the
  CAS too. Then it decides again.

The node store and the collection store share one convergence. A decision must
give the same result on a state that its own CAS changed, for example "already
held". A merge absorb sees its own merge reservation as an absorb that landed.

### The record of a gate holder lists the gate

A structural gate is a claim in the recovery manifest of its holder. Each
structural identity writes its record, with the gate in its recovery manifest,
before its gate CAS:

- An owned topology participant lists the gate in the record that it writes
  before its structural intent.
- A worker beneath the participant of another change, and a parent
  reconciliation worker, write a record of their own. Each one gates one node.

The worker gives its record a final status when it ends. Before GC deletes the
record, it removes each listed gate, as it does for each other claim. GC keeps
a wounded record until its owner acknowledges the wound, so a wounded worker
that still runs keeps its record while it can take the gate again.

### A CAS that stays in doubt keeps the owner operation unresolved

A removal decides on the current state, and it writes nothing when the gate is
not there. So a gate CAS that is still in flight can land after GC removed the
claims and deleted the record. The owner operation prevents that, as for a
join (ADR-106).

When the fence is in doubt too, the convergence reports that the CAS can still
land. A caller whose CAS adds a holder reports the error as in doubt, so that
its owner keeps its owner operation unresolved, and a later abort stays pinned
(ADR-059). This applies to the structural gates of leaves and index nodes, and
to the drop intent of each node of a dropped collection.

## Consequences

- A lost result of a gate CAS or of a drop intent CAS ends as if the result
  had arrived, for one more load and one more CAS.
- A structural gate cannot outlive the record of its holder. A writer that
  finds a gate reads the status of its holder at once, and it does not wait
  for the pending timeout.
- Recovery and the workers do not need to order the end of a gate and the end
  of a structural intent.
- A worker beneath the participant of another change, and a parent
  reconciliation worker, cost one record for each gate: its write, its final
  status, and its deletion by GC. An owned participant writes no more records.

## Alternatives considered

- **Pin only, with no fence.** Each lost result would pin the worker, and the
  worker would not learn that it holds the gate.
- **Fence only the CASes that add a holder.** Two convergences would exist,
  and a caller that picks the wrong one would bring the gap back.
- **Recovery removes the gate before it deletes an intent, and a worker keeps
  its intent while its gate can stay.** This fixes each link of the chain, but
  a wounded worker can still take the gate again after recovery deleted its
  intent. Workers without a participant record stay uncovered.
- **GC removal always writes the node, instead of the pin.** This costs one
  write for each record that lists a gate.
- **One identity for each parent reconciliation, which adds each gate to its
  recovery manifest.** This costs a record CAS before each gate, instead of
  one record for each gate.
