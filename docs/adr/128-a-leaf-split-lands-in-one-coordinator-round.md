# ADR-128: A leaf split lands in one coordinator round

## Status

Proposed.

Refines [ADR-044](044-cas-fenced-structural-gate.md): most splits of leaves take
no structural gate. Refines
[ADR-049](049-participant-owned-topology-intents.md): a split can create its
node while its structural intent becomes Ready.

## Context

A split of a leaf stops the writers of the leaf for four backend writes, one
after the other:

1. Install the structural gate.
2. Change the structural intent to Ready, with the revision of the gated leaf.
3. Create the right node.
4. Shrink the source, which also removes the gate.

With the latency of S3, that is about 160 ms. Transactions that append keys to
the end of a collection often write a leaf that splits. In the `order-entry`
experiment, the throughput fell by about 14% when the splits kept up with the
growth of the leaves (GLA-125).

The gate has two purposes. It clears the lock holders of the leaf, and it keeps
the later writers out until the split lands, so that they cannot starve it.

The leaf coordinator already gives both inside one database instance. A member
policy clears holders before it stages, and the other operations on the leaf
wait for the round. Only the writers of other database instances can change the
leaf during a round.

## Decision

This decision applies to the splits of leaves that are not the root. Splits of
root leaves and of index nodes, and merges, do not change.

### One round makes the split

The split is a member of a coordinator round. It shares its CAS with no other
member. The round does these steps:

1. Load the leaf and clear its lock holders, with the rules of the gate
   acquisition. If an older holder is pending, the split ends and a later sweep
   tries it again.
2. Plan the two halves.
3. At the same time, change the intent to Ready and create the right node. The
   intent records the revision of the loaded leaf and the split key.
4. When both writes landed, shrink the source with a CAS that expects the
   recorded revision. The CAS advances the membership generation, as a gate
   does.

The shrink stays the linearization point. The writers wait for two write
latencies, not four. The split makes one backend write less.

### One intent allows one shrink

The worker sends at most one shrink CAS for an intent, and it never records a
second revision. After a lost CAS, the worker deletes the right node and the
intent. A new attempt uses a new intent and a new node ID.

So recovery keeps its fence. If the source is still at the recorded revision and
the worker has a final status, recovery writes the source once, and the shrink
can never land. The leaf at that revision has no gate that names the worker, so
recovery reads the status of the topology participant of the intent. That is the
worker, because only splits of index nodes and of the root run beneath the
participant of another change.

### Recovery closes a Preparing intent before it deletes the node

A Preparing intent can now have a created node. When its participant has a final
status, recovery does these steps in this order:

1. Change the intent to Cancelled with a conditional write. The worker can then
   no longer make it Ready, so it never sends the shrink.
2. Delete the reserved node, if it exists.
3. Delete the intent.

The order is necessary. If recovery deleted the node first, the intent could
still become Ready, and the shrink would link a node that does not exist.

### The gate stays for a split that loses

A writer of another database instance can win against the shrink. After a small
number of lost attempts, the next attempt takes the gate and works as today. So
other database instances cannot starve a split. The number is a constant in the
code.

## Correctness

- **No committed write is lost.** The right node is a copy of the state that the
  shrink expects. If any write changed the source after the load, the shrink
  loses, because a state of a node never repeats
  ([ADR-105](105-a-node-state-never-repeats.md)).
- **No holder is left behind.** The round clears the holders of the state that
  the shrink replaces. A new holder needs a CAS on the source, and then the
  shrink loses. A late write-back finds its holder gone and routes again, as
  after a gated split.
- **A linked node exists.** The worker sends the shrink only after the create
  landed and the intent was Ready. From then on, recovery deletes the node only
  after its fence, and only if the shrink did not land.
- **A shrink in doubt has one result.** The coordinator fences the CAS and loads
  the leaf again. The right link of the leaf shows if the shrink landed. If the
  fence stays in doubt too, the intent stays for recovery, and the owner
  operation stays unresolved
  ([ADR-117](117-a-node-cas-is-fenced-and-a-structural-gate-is-a-listed-claim.md)).
- **A drop stays safe.** The topology freeze settles each participant through its
  intents, which now includes the nodes of Preparing intents.

## Consequences

- Transactions wait less for splits. An emulation that made the two saved writes
  free gave 2,962 transactions, against 2,800 without it (60 s of `order-entry`,
  mean of 4 and 8 runs, both with the change of
  [ADR-129](129-renewals-do-not-lead-to-serial-acquisition.md)). It was 3,239
  when the splits fell behind. The real gain must be measured.
- The local writers wait in the queue of the coordinator. They do not poll the
  holder of a gate.
- A round with a split takes two write latencies more than its CAS alone would.
- A lost attempt costs its writes, and the transactions that it wounded replay.
- There are two ways to split a leaf, and both need tests with failures and with
  several database instances.
- A late create can leave an orphan, as today
  ([ADR-043](043-causally-coordinated-backend-operations.md)). It can now also
  happen after recovery of a Preparing intent.
- The leaf coordinator must let a member change the shape of the leaf, and must
  let it do backend writes before the CAS. Neither may put split policy into the
  coordinator.

## Alternatives considered

- **Split without the coordinator, from a leaf that is quiet.** The writers would
  not wait at all. But only about 45% of the leaves that split have no live
  holder and no write for 80 ms. An emulation gave no clear gain.
- **Write the intent as Ready before the round, without a revision.** This also
  needs only two writes in the round. But then a worker that lost its lease can
  load the source again after the fence of recovery, and link a node that
  recovery deleted.
- **Record the revision before the round.** This keeps the fence, but each write
  of the leaf between the two steps makes the split fail. The leaves that need
  the split most have the most writes.
- **Keep the gate, and make steps 2 and 3 parallel.** This saves one write
  latency, not two, and needs the same change of recovery. It is a smaller change
  of the coordinator, and a possible first step.
- **Split near the growing end of the leaf.** This makes fewer splits. An
  emulation that knew the new keys of each leaf gave no gain.
