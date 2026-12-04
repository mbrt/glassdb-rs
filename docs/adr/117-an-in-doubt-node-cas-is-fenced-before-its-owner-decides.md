# ADR-117: An in-doubt node CAS is fenced before its owner decides

## Status

Accepted — implemented.

Extends [ADR-105](105-a-node-state-never-repeats.md) from coordinator rounds
to every node convergence, as
[ADR-106](106-a-collection-record-state-never-repeats.md) does for collection
records.

## Context

ADR-105 makes each state of a node unique, and the leaf coordinator fences an
in-doubt CAS before it plans again. A node convergence outside the coordinator
did not do that. It returned an in-doubt CAS as a storage error, and the owner
took that error as a CAS that cannot land.

Three node CASes add a holder outside the coordinator, or report the doubt
wrong inside it:

- The structural gate of an index node, which a structural change or a parent
  reconciliation takes.
- The structural gate of a leaf. The coordinator knows that the CAS is in
  doubt, but the gate reported it as a conflict.
- The drop intent of a dropped collection on each of its nodes.

The simulation shows the cost when its stray-holder check also reads the
structural gates and the drop intents of all nodes. In some runs, a gate CAS
lands but its result is lost. The worker takes the gate as not taken,
so it never releases it. It ends, GC deletes its record, and the gate stays.
Each writer that later needs the gate waits for the pending timeout, and then
wounds the holder blind (ADR-104).

## Decision

### Each node convergence fences an in-doubt CAS

A node convergence fences an in-doubt CAS as a collection record convergence
does (ADR-106). It loads the node again at a fresh barrier:

- If the node sequence differs from the expected one, the CAS can never land,
  and the convergence decides again on the loaded state.
- If the node sequence is the expected one, the convergence writes the loaded
  state again, which changes only the node sequence. A lost write fences the
  CAS too. Then it decides again.

The node store and the collection store share one convergence. It works on
each value that has a sequence.

A decision must give the same result on a state that its own CAS changed, for
example "already held". A merge absorb sees its own merge reservation as an
absorb that landed.

### A CAS that stays in doubt keeps the owner operation unresolved

When the fence is in doubt too, the convergence reports that the CAS can still
land. A caller whose CAS adds a holder reports the error as in doubt, so that
its owner keeps its owner operation unresolved and a later abort stays pinned
(ADR-059). A leaf gate whose coordinator round ends with its CAS in doubt
reports the same error.

- A commit pass whose drop intent stays in doubt pins its identity, as for a
  directory lock (ADR-106).
- A structural change whose gate stays in doubt is aborted as pinned, as for a
  join. A change beneath the topology participant of another change, for
  example a parent split of recovery, runs under an owner operation of its
  own worker for this.
- A parent reconciliation runs under an owner operation. Its worker is aborted
  as pinned when its gate stays in doubt.

A CAS that removes a holder needs no pin, for the reason that ADR-106 gives.

## Limits

A structural gate can still outlive the record of its worker without an
in-doubt CAS that adds it. The worker can fail to release its gate, or it can
leave the gate to recovery with a Ready intent. The transaction record of the
worker does not list the gate, so GC can delete the record first. A writer
then waits for the pending timeout before it wounds the worker blind.

## Consequences

- A lost result of a gate CAS or of a drop intent CAS ends as if the result
  had arrived, for one more load and one more CAS.
- A node CAS that adds a holder cannot land after GC deleted the record of its
  identity.
- A structural worker has no record of its own unless it joins the topology
  participants. When its gate stays in doubt, its pinned abort writes a
  wounded record. A peer that finds a late gate then reads a final status at
  once, and GC keeps the record while the abort is pinned.

## Alternatives considered

- **Pin only, with no fence.** Each lost result would pin the worker, and the
  worker would not learn that it holds the gate.
- **Fence only the CASes that add a holder.** Two convergences would exist,
  and a caller that picks the wrong one would bring the gap back.
