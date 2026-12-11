# Formal model of the record lifecycle

`spec/tla/RecordLifecycle.tla` is a TLA+ model of the lifecycle of one
transaction record and the leaf locks that the record lists. TLC checks it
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
- `expect: <Invariant>`: TLC finds a violation of that invariant.

The script fails if a result is different from the expected result. To check
only some configs, give a glob: `hack/tla/check.sh 'Mutant*'`. The output of
each run, with the counterexample, is in `target/tla/<config>.out`.

The full suite takes about 4 minutes on 22 cores. The base config takes most
of it.

## What the model contains

The model has one leaf with two keys. The identity locks both keys and
writes `kw`.

| Actor | Steps | Code |
| --- | --- | --- |
| Owner | Lock both keys in one leaf CAS. Reload, fence an in-doubt CAS, or end the pass. | `LeafCoordinator` round, `fence`, and `fences` in `glassdb-trans/src/leaf_coord.rs` |
| Owner | Commit: create the record as `Committed`, or replace the seen `Pending` record. Classify the read-back. | `Monitor::commit_tx`, `persist_committed_record`, `classify_commit_observation` in `glassdb-trans/src/monitor.rs` |
| Owner | Write back: one CAS that makes the identity the writer of `kw` and releases every lock. | `AlgoCore::write_back` in `glassdb-trans/src/algo.rs` |
| Owner | Abort: choose the transition, then write `Aborted`, `Wounded`, or `BlindWounded`. | `OwnerLifecycle::close`, `close_and_abort_owned_tx`, `advance_abort_transition`, `classify_abort_observation` in `monitor.rs` |
| Refresher | Create the `Pending` record lazily. Count the creates that can still land. | `refresh_pending`, `pending_write_snapshot`, `write_pending` in `monitor.rs` |
| Peer | Observe the leaf, and later resolve one holder from that observation: wound, blind-wound, help forward, or remove. | `resolve_and_lock` and `sweep_aborted_holders` in `glassdb-trans/src/tlocker.rs` |
| Other writer | Write `kw` when it is free. Its record always exists. | (environment) |
| GC | Read the status, check the leaf after the status read, release the listed locks, and delete the record. | `filter_candidate`, `reclaim_committed`, `reclaim_aborted`, `entries_referenced`, `release_locks` in `glassdb-trans/src/gc.rs` |

Each model action is one backend call or one local decision, with one
exception. An action can read an object and send a mutation that expects the
value that it read. That is sound, because the mutation applies only if the
object still has that value when it lands. A peer reads the leaf and the
record in two separate actions, so its leaf observation can be stale.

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
| `NoHolderWithoutRecord` | A lock of the identity on the leaf has a record, unless the record was never written. |
| `OutcomeAgreesWithHistory` | The owner reports `Lost` only if no commit landed, and `Committed` only if a commit landed. |
| `FinalStatusStable` | A record that was `Committed` never becomes `Aborted` or `Wounded`. A blind wound after GC deleted the committed record is allowed (ADR-104). |
| `NoPendingAfterCommit` | A `Pending` record never lands after a `Committed` record (ADR-111). |

## Mutants

Each `Fix*` constant turns on the fix of a bug. A mutant config turns one fix
off, and it expects the invariant that the bug breaks.

| Config | Fix that it removes | Expected violation |
| --- | --- | --- |
| `Mutant172BlindReadBack` | #172: after a seen `Pending` record, a blind wound shows a reclaimed commit, and after an in-doubt create it is in doubt. | `OutcomeAgreesWithHistory` |
| `Mutant172NodeSeq` | #172, ADR-105: each replace changes the node sequence, and a round fences an in-doubt CAS before it plans. | `NoHolderWithoutRecord` |
| `Mutant172InDoubtUnresolved` | #172, ADR-105: a lock CAS that stays in doubt keeps the owner operation unresolved. | `NoHolderWithoutRecord` |
| `Mutant111PendingCreateGuard` | ADR-111: the owner does not commit while a create of its `Pending` record can land. | `NoPendingAfterCommit` |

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

## Bounds and limits

- One identity, one leaf, and two keys. The base config uses `MaxMsgs = 8`.
  The reachability configs use `MaxMsgs = 6`.
- The model does not have a timestamp refresh of the `Pending` record, local
  preemption, cancellation of an owner operation, readers, the final-status
  map, collection records, or structural gates.
- Without cancellation, the owner never closes with `WoundIfPresent`. The
  model has the transition, but no run reaches it.
- A bounded check is not a proof. A bug that needs more than `MaxMsgs`
  mutations is out of reach.

## Change the model

When a change touches a step in the table above, update the action in the
model, run `make test-formal`, and update the commit below.

If a mutant stops failing, the model no longer reaches the bug. Find the
action that changed before you change the mutant. If the base config fails,
read the counterexample in `target/tla/RecordLifecycle.out`. Then map each
state to the code before you decide whether the code or the model is wrong.

The model matches the code at commit `0d453c514`.
