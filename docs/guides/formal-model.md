# Formal model of the record lifecycle

`spec/tla/RecordLifecycle.tla` is a TLA+ model of the lifecycle of a
transaction record and the claims that the record lists: key locks, the
membership lock, and a structural gate. It also has a reader and a directory
locker on other instances. TLC checks it for every interleaving within small
bounds. The model is separate from the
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
that expects a violation checks only that invariant or property, so the result
does not depend on the order of the search. To check only some configs, give a
glob: `hack/tla/check.sh 'Mutant*'`. The output of
each run, with the counterexample, is in `target/tla/<config>.out`.

The full suite takes about 23 minutes on 22 cores. The base configs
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
  collection record (ADR-106). For the directory locker, the gate stands for
  a directory lock of a collection record.

`LocalPreempt` lets an older transaction on the owner's instance wound the
identity while its owner runs. `Reads` is the number of point reads of `kw`
by a reader on another instance. `Helper` adds a directory locker on another
instance that knows the claim identity as committed. `MaxOthers` is the number
of other identities that write `kw`. With a reader, GC deletes the record of
each other writer that no leaf names.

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
| Reader | Load `kw` from the leaf cache or at a fresh barrier. Resolve the holder, then the writer, through the final-status cache. Load again at a fresh barrier after `ValidateRetry`, or after a writer that GC reclaimed. The cache entry can be evicted. | `Reader::resolve_value` in `glassdb-trans/src/reader.rs`; `KeyResolver::resolve_key` in `key_resolver.rs`; `resolve_effective`, `require_no_value` in `key_state_resolver.rs`; `committed_value`, `final_record` in `monitor.rs`; `FinalStatusCache` in `monitor/final_status.rs` |
| Directory locker | Observe the node, learn the holder as committed in a separate step, and help it: read the record, and remove the holder, or load again if the record is reclaimed. | `help_committed_write_back` in `glassdb-trans/src/collection_coordination.rs` |
| Other writer | Write `kw` when it is free. | (environment) |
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
| `NoCommittedValueDropped` | A read never decides from a final status to drop a committed holder of a key that the holder wrote. It would lose the committed value. ADR-104 allows a drop only from an observation that reaches the no-value requirement, and such an observation does not name the holder. A holder that reads as `Pending`, for example after its cache entry was evicted and GC deleted its record, keeps the earlier writer. Validation must reject that read, and the model does not check it. |
| `ReadValueMatchesWriter` | A read returns the value of the writer that it reports. Validation compares only the writer. |
| `NoErrorToUser` | No read and no directory locker ends with an error. |
| `MembershipLeavesWithKeyLocks` | An action property: a holder leaves the membership lock only in a CAS that also removes each of its key locks (ADR-077). `no_key_lock_outlives_membership` in `glassdb-storage/src/node_store.rs` checks the same rule. |

Every base config checks every invariant and the action property:

- `RecordLifecycle`: a key identity.
- `KeysPreempt`: a key identity with local preemption.
- `KeysStaged`: a key identity with two lock members and local preemption.
- `Claims`: a worker with local preemption and a directory locker.
- `Reader`: a key identity, a reader with one point read, and two other
  writers.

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
| `Mutant172NoValueRule` | #172, ADR-104: a read drops a blind-wounded or reclaimed holder only from an observation that reaches the no-value requirement. Before the fix, a blind wound was a wound. | `NoCommittedValueDropped` |
| `Mutant172FinalRecordReclaimed` | #172: a known commit whose record has another status is reclaimed, not an error. | `NoErrorToUser` |
| `Mutant173ResolveAgain` | #173: a read resolves again after each writer that it finds reclaimed. Before the fix, the second miss returned no value. | `ReadValueMatchesWriter` |
| `Mutant177HelpReclaimed` | #177: a directory locker that finds a blind wound of a holder that it knows as committed takes the record as reclaimed. | `NoErrorToUser` |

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
- `ReachClaimsNotHelperBlindWound`: the directory locker meets a blind wound
  of a holder that it knows as committed.
- `ReachReaderNotReadRetried`: a read loads again at a fresh barrier, and
  returns.
- `ReachReaderNotReadCommittedValue`: a read returns the value of the key
  identity.
- `ReachReaderNotReadAfterMiss`: a read finds a reclaimed writer, loads again,
  and returns a value.

## Bounds and limits

- One identity in each config, one leaf with two keys, and one node. The
  `MaxMsgs` of the base configs: 7 for `RecordLifecycle`, 6 for `KeysPreempt`
  and `KeysStaged`, 8 for `Claims`, and 5 for `Reader`. Mutants and
  reachability configs use 6, or 5 for the reader.
- The reader does one point read. It does not run range scans, it does not
  validate, and it does not wound. The invariants state what each read
  returns, not what validation accepts at a cut point.
- The reader has one leaf cache, and a fresh load replaces it. A stale view
  that keeps an older leaf across fresh loads is not in the model. So no read
  meets a holder with a `Committed` cache entry and a no-value requirement:
  `Mutant172NoValueRule` shows only the blind-wound half of the rule, and the
  stray-holder retry of ADR-104 is out of reach.
- The configs of a key identity have two other writers of `kw`. Without a
  reader, their records always exist.
- The model does not have a timestamp refresh of the `Pending` record,
  cancellation of an owner operation, a topology participant with its
  structural intent, or a worker that changes the node.
- Without cancellation, the owner never closes with `WoundIfPresent`. The
  model has the transition, but no run reaches it.
- A bounded check is not a proof. A bug that needs more than `MaxMsgs`
  mutations is out of reach.

## Inductive proof of NoHolderWithoutRecord

TLC checks every interleaving up to `MaxMsgs` mutations. For one property, an
inductive invariant removes that bound on the history: `NoHolderWithoutRecord`
holds after any number of steps on the phase 1 slice.

### What is proved

`spec/apalache/Core.tla` is the phase 1 model (commit `2ff759b02`): one key
identity on one leaf with two keys, its record, the refresher, a peer, and
GC. It has no membership lock, gates, reader, or local preemption. Its header
lists how it differs from that commit. Two of the differences are reductions
of the model:

- The mutations in flight are a set, not a bag. Two equal leaf mutations can
  never both land, because the node sequence changes. A second copy of a
  record mutation can only write a record again. So the set loses no
  violation of `NoHolderWithoutRecord`.
- The identity is the string `"t1"`, not a model value.

`spec/apalache/CoreLemmas.tla` defines `IndInv`: a type invariant,
`NoHolderWithoutRecord`, and the lemmas that make it inductive. Apalache 0.62.4
checked:

- `Init => IndInv`;
- `IndInv /\ A => IndInv'` for each of the 32 actions `A_*` in
  `spec/apalache/CoreInd.tla`;
- that `IndInv` admits each probed state: an adding lock CAS that can land, a
  deleted record, GC before its delete, a pinned wound, and a commit in
  flight.

The arbitrary state of the step check comes from `Gen(3)`. So the proof
covers any history, but only states with at most 3 mutations in flight and
sets of at most 3 elements.

### The lemmas

About half of the lemmas give the shapes of states and messages. The others
are the arguments of the protocol:

| Group | Statement | Source |
| --- | --- | --- |
| `S1`, `S2` | Each leaf mutation moves the node sequence by one, from a past state. Every observation is a past state. So a mutation lands only if it expects the current leaf. | ADR-105 |
| `S3`, `S4` | Only a lock CAS of the owner adds locks of the identity. While one can land, the owner tracks it as `exp` or `inDoubt`, or its commit pass ended unresolved. | ADR-095, ADR-105 |
| `S5`, `N` | While an adding CAS can land, no `Committed` or `Aborted` record exists, landed before, or is in flight. | ADR-059, ADR-079 |
| `G`, `H` | GC deletes only after it released every lock of the identity, and no lock comes back after a final record. A record is gone only after a final record. | ADR-079 |
| `P` | The count of pending creates that can land covers each create in flight. After the commit write starts, no pending create can land, and the record does not become `Pending` again. | ADR-111 |
| `M` | Each record mutation applies one transition that `relation_to` allows. | ADR-104 |
| `Q` | After a commit, the owner never reports `Lost` or acknowledges. An acknowledgement after a commit write needs a fenced create. A lost commit with a create that can land keeps a pinned wound. | #172, ADR-059, ADR-080 |
| `S6`, `S7`, `I`, `O`, `R` | The state machines of the owner and the refresher, and the shapes of records, leaves, and tagged messages. | |

### Run the checks

- `make test-formal` runs `spec/apalache/CoreLemmas.cfg` with TLC. It checks
  that `IndInv` holds in each reachable state of the slice, with
  `MaxMsgs = 7`, in about 40 seconds. A change that makes a lemma false
  fails here.
- `hack/tla/prove.sh --quick` runs the Apalache type check, `Init => IndInv`,
  and the probes, in about 30 seconds.
- `hack/tla/prove.sh` runs the step check of every action. It takes about 4
  hours on 22 cores, and `A_LandRec` takes most of it. To check some actions
  only, name them: `hack/tla/prove.sh A_OwnerClose A_LandRec`. No regular
  check runs it.

After a failed step, `hack/tla/cti.sh ACTION` shows the counterexample to
induction: the variables that the step changes, and the lemma groups that the
state after the step breaks.

### Repair a broken lemma

A counterexample to induction starts from a state that satisfies `IndInv`,
but that the protocol does not always reach. Decide which case it is:

- **The state is unreachable.** A lemma is missing. Add the fact that excludes
  the state, and state it from the code or an ADR. Most facts are shapes, for
  example "in `commitWait` the tracked message is the commit".
- **The state is reachable.** The step breaks a property of the protocol.
  Check the same scenario with TLC on the main model before you change a
  lemma.

Then run the failing actions until they pass, and run every action once at
the end, because a new lemma can break an action that passed before. Run
`--quick` after each change too: a lemma that excludes every state makes each
step pass for nothing, and the probes catch it.

These pitfalls cost time in the first attempt:

- `Gen(n)` bounds every nested set and function, not only the top level.
  `Gen(1)` cannot make a leaf with two keys, and the step check then passes
  for nothing.
- If two guards of a `CASE` hold, TLA+ allows either arm. TLC takes the first
  one, but Apalache checks both.
- A bag of messages with `CHOOSE` and changing function domains made steps
  time out after an hour. A set does not.
- Apalache checks for deadlock by default. The step check needs
  `--no-deadlock`.

### Make the proof faster

Possible next steps, not tried yet:

- Split `A_LandRec` by the status that the mutation writes.
- Give each variable its own `Gen` size, instead of 3 for all of them.
- Try the array SMT encoding of Apalache (`--smt-encoding=arrays`).
- After a change, check only the actions that read or write what the changed
  lemmas mention, and run every action once at the end.

### Keep the slice in sync

The slice does not follow the main model by itself. When a change touches a
rule of the phase 1 slice, update `Core.tla` as well as
`spec/tla/RecordLifecycle.tla`. `make test-formal` then checks the lemmas with
TLC. The full proof needs `hack/tla/prove.sh`, so run it when a change touches
the commit, abort, or GC rules of the slice.

## Keep the model in sync

`spec/tla/coverage.txt` lists the files and the functions that the model
follows, and the sync commit: the last commit where the model was checked
against that code. `hack/tla/drift.sh` lists the changes to those functions
since the sync commit, or between two commits:

```sh
hack/tla/drift.sh                                   # sync commit to working tree
hack/tla/drift.sh "$(git merge-base main HEAD)" HEAD # a branch
```

It exits with status 1 when a listed function changed, or when a listed file
or function is gone, and with status 2 on an error. The `glassdb-formal`
skill gives the steps to check such a change, to update the model, to read a
counterexample, and to move the sync commit. A review of a `protocol` change
runs the drift check too.
