# Formal model of the record lifecycle

`spec/tla/RecordLifecycle.tla` is a TLA+ model of the lifecycle of a
transaction record and the claims that the record lists: key locks, the
membership lock, and a structural gate. TLC checks it
for every interleaving within small bounds. The model is separate from the
code: it states the protocol, and this guide maps each of its actions to the
code that does the same step.

The deterministic simulation (`testing-dst.md`) runs the real code on sampled
schedules. The model runs an abstract protocol on every schedule within its
bounds. Use the model for races between the owner, the peers, and GC that the
PCT sweeps seldom find.

## Run the check

`make test-formal` runs `hack/tla/check.sh`. The script downloads
`tla2tools.jar` 1.7.4 into `target/tla`, and it checks every config in
`spec/tla`. It needs Java 11 or later. It is not part of `make test`.

Each config states its expected result in a `\* expect:` line:

- `expect: pass`: TLC finds no error.
- `expect: <Name>`: TLC finds a violation of that invariant or action
  property.

The script fails if a result is different from the expected result. A config
that expects a violation and checks more than one property runs on one TLC
worker. The search order is then fixed, so TLC always reports the shortest
counterexample and the same name. To check
only some configs, give a glob: `hack/tla/check.sh 'Mutant*'`. The output of
each run, with the counterexample, is in `target/tla/<config>.out`.

The full suite takes about 4.5 minutes on 22 cores. The three base configs
take most of it.

## What the model contains

The model has one leaf with two keys and the membership lock `mem`, and one
node with a structural gate. Each config picks the identities that run:

- A key identity (`KeyTx`) creates `kw`, so it takes the membership lock with
  the lock of `kw` (ADR-077). It also overwrites `kl`. With `LockStages = 2`,
  the lock of `kl` is a second lock member.
- A claim identity (`ClaimTx`) is a gated worker. Its record lists the gate
  before the gate CAS (ADR-117). The node store and the collection store share
  one convergence, so the gate also stands for a topology participant in a
  collection record (ADR-106).

`LocalPreempt` lets an older transaction on the owner's instance wound the
identity while its owner runs.

| Actor | Steps | Code |
| --- | --- | --- |
| Key owner | Lock the keys in one or two lock members. Reload, fence an in-doubt CAS, or end the pass. A round skips a member of an identity that the instance knows as final. | `LeafCoordinator` round, `fence`, and `fences` in `glassdb-trans/src/leaf_coord.rs` |
| Key owner | Write back: one CAS that makes the identity the writer of `kw` and releases every lock. | `AlgoCore::write_back` in `glassdb-trans/src/algo.rs` |
| Worker | Create the `Pending` record, open the owner operation, take the gate, release it, and settle the owner operation. | `begin_owned_worker`, `begin_gated_worker`, `end_worker` in `glassdb-trans/src/structural/nodes.rs`; `acquire_gate`, `release_gate` in `node_locking.rs` |
| Both owners | Commit: create the record as `Committed`, or replace the seen `Pending` record. Classify the read-back. | `Monitor::commit_tx`, `persist_committed_record`, `classify_commit_observation` in `glassdb-trans/src/monitor.rs` |
| Both owners | Abort: choose the transition, then write `Aborted`, `Wounded`, or `BlindWounded`. | `OwnerLifecycle::close`, `close_and_abort_owned_tx`, `advance_abort_transition`, `classify_abort_observation` in `monitor.rs` |
| Local preemption | Close admission, choose the transition, and write it. | `preempt_tx`, `preemption_plan`, `OwnerLifecycle::close` in `monitor.rs` |
| Refresher | Create the `Pending` record of a key owner lazily. Count the creates that can still land. | `refresh_pending`, `pending_write_snapshot`, `write_pending` in `monitor.rs` |
| Peer | Observe the leaf and the node, and later resolve one holder from that observation: wound, blind-wound, help forward, or remove. | `resolve_and_lock`, `sweep_aborted_holders` in `glassdb-trans/src/tlocker.rs`; `gate_locks`, `admit_non_structural` in `node_locking.rs` |
| Other writer | Write `kw` when it is free. Its record always exists. | (environment) |
| GC | Read the status, check the leaf after the status read, release the listed leaf locks and the listed gate, and delete the record. | `filter_candidate`, `reclaim_committed`, `reclaim_aborted`, `entries_referenced`, `release_locks` in `glassdb-trans/src/gc.rs` |

Each model action is one backend call or one local decision, with one
exception. An action can read an object and send a mutation that expects the
value that it read. That is sound, because the mutation applies only if the
object still has that value when it lands. A peer reads the leaf or the
node and the record in two separate actions, so its observation can be
stale.

### Fault model

- Each mutation is a message. It can land at any later step, or never.
- A sender can stop waiting at any step and take the result as in doubt. The
  mutation can have landed already, or it can land later.
- A conditional mutation applies only if the object is equal to the expected
  value when it lands. A revision depends only on the content.
- There is no clock. A lease expiry and the missing-record grace can happen at
  any step. GC can check at any step: the retention period does not count for
  safety (ADR-079).
- Reads are atomic and current.
- Two equal mutations in flight are two copies, and each copy can land.

`MaxMsgs` limits the number of mutations that one run sends.

## Invariants

| Invariant | Property |
| --- | --- |
| `NoHolderWithoutRecord` | A lock of the identity on the leaf, or its gate on the node, has a record, unless the record was never written. |
| `OutcomeAgreesWithHistory` | The owner reports `Lost` only if no commit landed, and `Committed` only if a commit landed. |
| `FinalStatusStable` | A record that was `Committed` never becomes `Aborted` or `Wounded`. A blind wound after GC deleted the committed record is allowed (ADR-104). |
| `NoPendingAfterCommit` | A `Pending` record never lands after a `Committed` record (ADR-111). |
| `MembershipLeavesWithKeyLocks` | An action property: a holder leaves the membership lock only in a CAS that also removes each of its key locks (ADR-077). `no_key_lock_outlives_membership` in `glassdb-storage/src/node_store.rs` checks the same rule. |

The base configs are `RecordLifecycle` (a key identity), `KeysStaged` (a key
identity with two lock members and local preemption), and `Claims` (a worker
with local preemption).

## Mutants

Each `Fix*` constant turns on the fix of a bug. A mutant config turns one fix
off, and it expects the invariant or property that the bug breaks.

| Config | Fix that it removes | Expected violation |
| --- | --- | --- |
| `Mutant172BlindReadBack` | #172: after a seen `Pending` record, a blind wound shows a reclaimed commit, and after an in-doubt create it is in doubt. | `OutcomeAgreesWithHistory` |
| `Mutant172NodeSeq` | #172, ADR-105: each replace changes the node sequence, and a round fences an in-doubt CAS before it plans. | `NoHolderWithoutRecord` |
| `Mutant172InDoubtUnresolved` | #172, ADR-105: a lock CAS that stays in doubt keeps the owner operation unresolved. | `NoHolderWithoutRecord` |
| `Mutant111PendingCreateGuard` | ADR-111: the owner does not commit while a create of its `Pending` record can land. | `NoPendingAfterCommit` |
| `Mutant196NoStageForFinal` | #196: a round stages no member that adds holders of an identity that the instance knows as final. | `MembershipLeavesWithKeyLocks` |
| `Mutant196OpBeforeClaim` | #196: a worker opens its owner operation before its claim CAS. | `NoHolderWithoutRecord` |
| `Mutant177ClaimSeq` | #177, ADR-106, ADR-117: each replace changes the node sequence, and a convergence fences an in-doubt CAS. | `NoHolderWithoutRecord` |
| `Mutant197GateFence` | #197, ADR-117: an in-doubt gate CAS can still land, so it keeps the worker pinned. | `NoHolderWithoutRecord` |
| `Mutant197GateListed` | #197, ADR-117: the record of a worker lists its gate, and GC releases it. | `NoHolderWithoutRecord` |

## Reachability checks

An invariant that holds can hold only because the model never reaches the
state that it is about. Each `Reach*` config states that a state is never
reached, and it expects a violation:

- `ReachNotReclaimedCommit`: GC deletes a committed record.
- `ReachNotLeakedWound`: a blind wound lands after GC deleted a committed
  record.
- `ReachNotReclaimedReadBack`: the owner reads back a blind wound and reports
  `Committed`.
- `ReachNotReclaimedAbort`: GC deletes an aborted record.
- `ReachNotPinned`: an owner abort stays pinned as a wound.
- `ReachNotPendingAfterAbort`: a late `Pending` create lands after GC deleted
  an acknowledged abort. ADR-080 and ADR-111 accept this case: it costs
  storage, and nothing commits with it.
- `ReachStagedNotFinalBeforeStage`: the instance knows the identity as final
  while it holds the membership lock and has a lock member to send.
- `ReachClaimsNotPreemptedInDoubt`: a local wound lands while the gate CAS is
  in doubt.
- `ReachClaimsNotReclaimedCommit` and `ReachClaimsNotReclaimedAbort`: GC
  deletes the committed or the aborted record of a worker.
- `ReachClaimsNotPinned`: a worker abort stays pinned as a wound.

## Bounds and limits

- One identity in each config, one leaf with two keys, and one node. The
  `MaxMsgs` of the base configs: 7 for `RecordLifecycle`, 6 for `KeysStaged`,
  and 8 for `Claims`. The mutants of a key identity and the reachability
  configs use 6. The mutants of a worker use 8.
- Local preemption runs only with two lock members (`KeysStaged`) or with a
  worker (`Claims`). No config checks a preemption during the single lock CAS
  of `RecordLifecycle`.
- The model does not have a timestamp refresh of the `Pending` record,
  cancellation of an owner operation, readers, the final-status map, a
  topology participant with its structural intent, or a worker that changes
  the node.
- Without cancellation, the owner never closes with `WoundIfPresent`. The
  model has the transition, but no run reaches it.
- A bounded check is not a proof. A bug that needs more than `MaxMsgs`
  mutations is out of reach.

## Change the model

When a change touches a step in the table above, update the action in the
model, run `make test-formal`, and update the commit below.

If a mutant stops failing, the model no longer reaches the bug. Find the
action that changed before you change the mutant. If the base config fails,
read the counterexample in `target/tla/<config>.out`. Then map each
state to the code before you decide whether the code or the model is wrong.

The model matches the code at commit `2ff759b02`.
