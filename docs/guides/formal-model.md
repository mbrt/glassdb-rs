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
`spec/tla` and `spec/apalache`. It needs Java 11 or later. It is not part of
`make test`.

Each config states its expected result in a `\* expect:` line:

- `expect: pass`: TLC finds no error.
- `expect: <Name>`: TLC finds a violation of that invariant or action
  property.
- `expect: exact view`: the view of the model is exact at the bounds of the
  config. See [Views](#views).

The script fails if a result is different from the expected result. A config
that expects a violation checks only that invariant or property, so the result
does not depend on the order of the search. To check only some configs, give a
glob: `hack/tla/check.sh 'Mutant*'`. The output of each run, with the
counterexample, is in `target/tla/<config>.out`.

The full suite takes about 15 minutes on 4 cores. The configs with a
`\* slow:` line start first.

The result depends only on the files in `spec/` and `hack/tla/`. The CI
workflow `formal.yml` runs `make test-formal` and the
[inductive proofs](#inductive-proofs) on each pull request that changes these
files. A change to the Rust code alone does not start it: use the
[drift check](#drift-check) for that case.

`make test-formal-proof` runs the inductive proofs. `make test-formal-all` runs
`make test-formal`, and then the proofs.

## What the model contains

The model has one leaf with two keys and the membership lock `mem`, and one
node with a structural gate. Each config picks the identities that run:

- A key identity (`KeyTx`) puts `kw`. While `kw` does not exist, it takes the
  membership lock with the lock of `kw` (ADR-077). It also locks `kl`, but it
  writes only `kw`. With `LockStages = 2`, the lock of `kl` is a second round
  member. With `Replay`, its validation can fail, and then it runs its commit
  pass again under the same identity and keeps its locks.
- A claim identity (`ClaimTx`) is a gated worker. Its record lists the gate
  before the gate CAS (ADR-117). The node store and the collection store share
  one convergence, so the gate also stands for a topology participant in a
  collection record (ADR-106). For the directory locker, the gate stands for
  a directory lock of a collection record.

`LocalPreempt` lets older transactions on the owner's instance wound the
identity while its owner runs. `Reads` is the number of point reads of `kw` by
a reader on another instance. With `LateStatus`, a slow status read of another
task fills the final-status cache of the reader late. `Helper` adds a directory
locker on another instance that knows the claim identity as committed.
`MaxOthers` is the number of other identities that write `kw`. With a reader,
GC deletes the record of each other writer that no leaf names.

| Actor | Steps | Code |
| --- | --- | --- |
| Key owner | Lock the keys in one or two round members. Reload, fence an in-doubt CAS, or end the pass. A round skips a member of an identity that the instance knows as final. | `LeafCoordinator` round, `fence`, and `fences` in `glassdb-trans/src/leaf_coord.rs` |
| Key owner | Replay: settle the owner operation after a failed validation, and start the next commit pass. | `Algo::commit_pass` in `algo.rs`, `TxPass::finish` in `algo/identity.rs`, and `begin_owner_operation` in `monitor.rs` |
| Key owner | Write back: one CAS that makes the identity the writer of `kw` and releases every lock. | `TxPass::write_back` in `glassdb-trans/src/algo/identity.rs` |
| Worker | Create the `Pending` record, open the owner operation, take the gate, release it, and settle the owner operation. | `begin_gated_worker` in `glassdb-trans/src/structural/nodes.rs`; `StructuralIdentity` in `structural/identity.rs`; `acquire_gate`, `release_gate` in `node_locking.rs` |
| Both owners | Commit: create the record as `Committed`, or replace the seen `Pending` record. Classify the read-back. | `Monitor::commit_tx` in `glassdb-trans/src/monitor.rs`; `persist_committed_record`, `classify_commit_observation` in `monitor/record_writes.rs` |
| Both owners | Abort: choose the transition, then write `Aborted`, `Wounded`, or `BlindWounded`. A close before the commit write makes the instance know the identity as final. | `OwnerLifecycle::close` in `monitor/owner.rs`; `close_and_abort_owned_tx` in `monitor.rs`; `advance_abort_transition`, `classify_abort_observation` in `monitor/record_writes.rs` |
| Local preemption | Close owner admission, choose the transition, and write it. A close before the commit write makes the instance know the identity as final. A close during the commit write does not acknowledge. Preemptions can follow one after the other, also during the owner abort. | `preempt_tx`, `preemption_plan` in `monitor.rs`; `OwnerLifecycle::close`, `OwnedTxRuntime::cannot_commit` in `monitor/owner.rs` |
| Refresher | Create the `Pending` record of a key owner lazily. Count the creates that can still land. | `refresh_pending`, `write_pending` in `monitor/record_writes.rs`; `next_pending_write` in `monitor/owner.rs` |
| Peer | Observe the leaf and the node, and later resolve one holder from that observation: wound, blind-wound, help-forward, or remove. It removes the lock of one key, all key locks, or all locks. If it changes the key membership, one CAS resolves every lock of a final holder. | `resolve_and_lock`, `sweep_aborted_holders` in `glassdb-trans/src/tlocker.rs`; `remove_membership_writers`, `gate_locks`, `admit_non_structural` in `node_locking.rs` |
| Reader | Load `kw` from the leaf cache or at a fresh barrier. Resolve the holder, then the writer, through the final-status cache. Load again at a fresh barrier after `ValidateRetry`, or after a writer that GC reclaimed. The cache entry can be evicted. | `Reader::resolve_value` in `glassdb-trans/src/reader.rs`; `KeyResolver::resolve_key` in `key_resolver.rs`; `resolve_effective`, `require_no_value` in `key_state_resolver.rs`; `committed_value`, `final_record` in `monitor.rs`; `FinalStatusCache` in `monitor/final_status.rs` |
| Directory locker | Observe the node, learn the holder as committed in a separate step, and help it: read the record, and remove the holder, or load again if the record is reclaimed. | `help_committed_write_back` in `glassdb-trans/src/collection_coordination.rs` |
| Other writer | Write `kw` when it is free. | (environment) |
| GC | Read the status, check the leaf after the status read, release the listed leaf locks and the listed gate, and delete the record. For a pinned identity, release its kept lock set once, and keep the wound. | `Reclaimer::check`, `Reclaimer::reclaim`, `reclaim_committed`, `reclaim_aborted`, `entries_referenced`, `release_locks` in `glassdb-trans/src/gc/reclaim.rs` |

Each model action is one backend call or one local decision, with one
exception. An action can read an object and send a mutation that expects the
value that it read. That is sound, because the mutation applies only if the
object still has that value when it lands. A peer reads the leaf or the
node and the record in two separate actions, so its observation can be
stale.

### Fault model

- Each mutation is a message. It can land at any later step, or never. A
  mutation that never lands stays in flight.
- A sender can stop waiting at any step and take the result as in doubt. The
  mutation can have landed already, or it can land later.
- A conditional mutation applies only if the object is equal to the expected
  value when it lands. A revision depends only on the content.
- There is no clock. A lease expiry and the missing-record grace can happen at
  any step. GC can check at any step: the retention period does not count for
  safety (ADR-079).
- Reads are atomic and current.
- Two equal mutations in flight are two copies, and each copy can land.

Two constants limit the mutations of a run:

- `MaxInFlight` limits the mutations in flight at one time. A run can send any
  number of mutations. A mutation that can have no effect any more does not
  count, and two CAS on the same leaf or node state count as one if only their
  copy number is different.
- `MaxMsgs` limits the number of mutations that the run sends.

The value 0 is no limit.

### Reader

The reader only reads, and it sees only a small part of the protocol state: the
lock and the writer of `kw`, the status of the record, and the history of the
final records (`Observed`). `ObservedNext` states each change of this part that
the protocol can make. The check has two halves:

- The base configs of a key identity check that each step of `Next` obeys
  `ObservedNext` (`ObservedByReader`).
- The reader configs use `ReaderSpec`, which replaces the protocol with
  `ObservedNext` and with leaf writes that change nothing else that the reader
  sees (`LeafRewrite`).

So TLC does not search each state of the protocol for each state of the reader.
`ObservedNext` can allow a step that the protocol does not make. Then a reader
config can fail for a run that is not possible, or a `Reach*` config of the
reader can reach a state that is not possible. If a change to the protocol
breaks `ObservedByReader`, add the new step to `ObservedNext`.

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

The base configs of the protocol check every invariant and the action
property. The configs of a key identity also check `ObservedByReader`. The base
configs of the reader check the invariants that `ReaderSpec` can break:

- `RecordLifecycle`: a key identity.
- `KeysPreempt`: a key identity with local preemption.
- `KeysStaged`: a key identity with two round members and local preemption.
- `Claims`: a worker with local preemption and a directory locker.
- `Reader`: a key identity, a reader with one point read, and two other
  writers.
- `ReaderLateStatus`: `Reader` with one other writer and `LateStatus`.

## Views

Many states differ only in data that no later step reads, for example the old
observation of an idle peer, or a CAS from a state that never returns.
`spec/tla/RecordView.tla` and `spec/tla/BackupView.tla` define a `View` that
resets this data. `spec/apalache/RecordLemmas.tla` has its own `View`, which
resets less, because the lemmas read more. A config with the line `VIEW View`
makes TLC take two states with the same view as one state.

With `MaxMsgs`, most states of a search are at the limit: the run cannot send a
mutation any more. Then most steps of the owner, the peer, and GC change nothing
that a property reads, and the view resets their data (`Spent` in
`RecordView.tla`). The `View*` configs with `View <- FullView` compare the view
without these resets.

A view is exact if all states with the same view have the same next views. If
a view is not exact, TLC can miss states, and then a check passes for nothing.
The rules that keep a view exact are in the header of `RecordView.tla`. The
`View*` configs run the models without the view and compare the next views of
all states (`hack/tla/exact_view.py`). If a comparison fails, the output shows
two states with the same view and a next view that only one of them has.

The `View*` configs have two limits:

- Their bounds are smaller than the bounds of the other configs. After a
  change to a view, raise the bounds one time and run them again.
- They do not check that the view keeps the data that an invariant reads.
  `View` in `RecordView.tla` and `BackupView.tla` has the value of `TypeOK`,
  because `TypeOK` reads data that no step reads. All other properties,
  `IndInv` included, must read no data that the view resets.

These configs have no view:

- `Mutant172NodeSeq` and `Mutant177ClaimSeq`: without these fixes, an old
  state can return.
- `ReachNotPendingAfterAbort`, `ReachNotWoundedInReplay`,
  `ReachClaimsNotPreemptedInDoubt`, `ReachReaderNotReadRetried`,
  `ReachReaderNotReadAfterMiss`, `ReachReaderNotLateWound`,
  `ReachReaderNotLateBlindWound`, and `ReachBackupInstantStaleBody`: the
  property reads data that the view resets.

If two runs of a config that passes find different numbers of distinct states,
its view is not exact.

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
| `MutantAckDuringCommit` | ADR-104: a preemption does not acknowledge a wound while commit recovery can read the record. | `OutcomeAgreesWithHistory` |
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
  while it holds the membership lock and has a round member to send.
- `ReachNotWoundedInReplay`: a wound closes the owner between two commit passes.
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
- `ReachReaderNotLateWound` and `ReachReaderNotLateBlindWound`: a late wound
  meets an `Aborted` entry of the final-status cache, and a late blind wound
  meets a `Committed` one.

## Bounds and limits

- One identity in each config, one leaf with two keys, and one node.
- `RecordLifecycle`, `Claims`, the mutants, and the reachability configs of the
  protocol have `MaxInFlight = 2`. `KeysPreempt` and `KeysStaged` have
  `MaxMsgs = 6`, because the search with `MaxInFlight = 2` is too long. The
  reader configs have no limit, but `ObservedByReader` is checked only within
  the limits of the base configs.
- The reader does one point read. It does not run range scans, it does not
  validate, and it does not wound. The invariants state what each read
  returns, not what validation accepts at a cut point.
- The reader has one leaf cache, and a fresh load replaces it. A stale view
  that keeps an older leaf across fresh loads is not in the model. So no read
  meets a holder with a `Committed` cache entry and a no-value requirement:
  `Mutant172NoValueRule` shows only the blind-wound half of the rule, and the
  stray-holder retry of ADR-104 is out of reach.
- The configs of a key identity have one or two other writers of `kw`.
  Without a reader, their records always exist.
- The model does not have a timestamp refresh of the `Pending` record,
  cancellation of an owner operation, a topology participant with its
  structural intent, or a worker that changes the node.
- Without cancellation, the owner never closes with `WoundIfPresent`. The
  model has the transition, but no run reaches it.
- Two local preemptions of one identity do not run at the same time. In the
  code, their reads and writes can mix. Then a preemption can write a wound
  that it planned before another one acknowledged. A stale peer can write the
  same wound, and the model has that peer.
- A replayed body writes the same keys again. The reader configs have no
  replay.
- A leaf split without a gate (ADR-128) is not in the model. For a holder,
  the split is a peer that resolves all locks of the holder in one CAS on the
  observed leaf. The peer of the model does this for an abort-side holder and
  for a committed holder of the membership lock. It helps any other committed
  holder one key at a time.
- GC acknowledges a wound for an identity that retired without a record
  (`acknowledge_retired_wound`). Every identity of the model lists locks or a
  gate, so it never retires without a record, and the model has no such
  path.
- A bounded check is not a proof. A bug that needs more mutations than the
  limit of the config is out of reach.

## Inductive proofs

TLC checks every interleaving within the limits of a config. For some
properties, an inductive invariant extends the check on a slice of the model:
the property holds after any number of steps with at most 3 mutations in
flight.

### What is proved

There are two proofs, one for each kind of owner. Both run on
`spec/tla/RecordLifecycle.tla` itself. `SliceConstants` in the lemma module
chooses the slice:

| Proof | Modules in `spec/apalache` | Slice |
| --- | --- | --- |
| `record` | `RecordLemmas.tla`, `RecordInd.tla` | A key identity with one lock stage, two keys and the membership lock, its record, the refresher, a peer, one other writer, and GC. The identity runs any number of commit passes. |
| `worker` | `WorkerLemmas.tla`, `WorkerInd.tla` | A gated worker, its record, local preemption, a peer, and GC. |

Both prove `NoHolderWithoutRecord`, `OutcomeAgreesWithHistory`,
`FinalStatusStable`, and `NoPendingAfterCommit`. The `record` proof also proves
`MembershipLeavesWithKeyLocks`. A worker holds no membership lock.

No proof has a reader, a directory locker, two lock stages, or a key identity
with local preemption. The configs for TLC set the same constants as the
proofs, and an `ASSUME` fails if they differ. Only `MaxMsgs` can differ, because
the proofs take any budget.

Each lemma module defines `IndInv`: a type invariant, the properties, and the
lemmas that make them inductive. Apalache 0.62.4 checks:

- `Init => IndInv`;
- `IndInv /\ A => IndInv'` for each step operator `A_*` of the lemma module.
  One operator covers one action, or the landing of one kind of mutation.
  `A_Disabled` covers the actions that the constants switch off. TLC checks the
  action property `StepsCoverNext`: each step of `Next` on the slice is a step
  of one operator;
- `IndInv /\ Next => MembershipStep`, for the `record` proof;
- that `IndInv` admits the state of each probe (`No*` in the lemma module), for
  example an adding lock CAS that can land, a deleted record, a pinned wound,
  or a commit that landed with the outcome `InDoubt`.

`IndInit` gives the arbitrary state of the step check, with a set of at most 3
mutations. So the proofs cover the runs that have at most 3 mutations in flight
at any time, with any number of steps. The proofs add a step that `Next` does
not have: a mutation can be lost (`Drop`), so that lost mutations do not count
for this bound.

`IndInit` builds the state from flat values, such as a status and a flag for
each lock. A solver finds the states of `LooseInit` much more slowly, because
there each part is any value of its type. Apalache checks that `IndInit`
covers `LooseInit`: each part of a state that satisfies `IndInv` is a value
that `IndInit` builds (`Covers`).

### The lemmas

About half of the lemmas give the shapes of states and messages. The others
are the arguments of the protocol. A group has the same name in both proofs if
it states the same argument. In the `worker` proof, the gate takes the place of
the leaf locks:

| Group | Statement | Source |
| --- | --- | --- |
| `S1`, `S2` | Each leaf mutation moves the node sequence by one, from a past state. Every observation is a past state. So a mutation lands only if it expects the current leaf. | ADR-105 |
| `S3`, `S4` | Only a lock CAS of the owner adds locks of the identity. While one can land, the owner tracks it as `exp` or `inDoubt`, or its commit pass ended unresolved. | ADR-095, ADR-105 |
| `S5`, `N` | While an adding CAS can land, no `Committed` or `Aborted` record exists, landed before, or is in flight. | ADR-059, ADR-079 |
| `G`, `H` | GC deletes only after it released every lock of the identity, and no lock comes back after a final record. A record is gone only after a final record. | ADR-079 |
| `P` | The count of pending creates that can land covers each create in flight. After the commit write starts, no pending create can land, and the record does not become `Pending` again. | ADR-111 |
| `M` | Each record mutation applies one transition that `relation_to` allows. | ADR-104 |
| `Q` | After a commit, the owner never reports `Lost` or acknowledges. An acknowledgement after a commit write needs a fenced create. A lost commit with a create that can land keeps a pinned wound. A wound that the owner saw during the commit write shows that the commit did not land. | #172, ADR-059, ADR-080 |
| `W` | Only an acknowledgement replaces a wound. If a pending record that the owner wrote or saw is gone, a commit or an acknowledgement landed. | #172, ADR-104 |
| `L` (`record`) | A CAS that removes the identity from the membership lock removes each of its key locks. | ADR-077 |
| `A` (`worker`) | The owner or a preemption acknowledges a wound only when the commit write is fenced, and never while the write is in flight. | ADR-059, ADR-080, ADR-104 |
| `K` (`worker`) | A local preemption closes admission before its transition. | ADR-104 |
| `D` | The parts that the slice switches off keep their initial values. | |
| `S6`, `S7`, `I`, `O`, `R` | The state machines of the owner and the refresher, and the shapes of records, leaves, and tagged messages. | |

### Run the checks

- `make test-formal` runs `RecordLemmas.cfg` and `WorkerLemmas.cfg` of
  `spec/apalache` with TLC. They check that `IndInv` holds in each reachable
  state of the slice, with `MaxMsgs` 5 and 6, and that the step operators cover
  `Next`. A change that makes a lemma false, or a new action without a step
  operator, fails here.
- `hack/tla/prove.sh --quick` runs `Init => IndInv`, the check of `Covers`, and
  the check `reached`: each step operator except `A_Disabled` has a successor
  state, and `IndInv` admits the state of each probe. It takes about one minute.
- `make test-formal-proof` runs `hack/tla/prove.sh`: the quick checks, and the
  step check of every step operator with `MembershipStep`. It takes about 3
  minutes on 4 cores. One run of Apalache checks many steps, and it stops at the
  first step that fails. To check some steps only, name them:
  `hack/tla/prove.sh record/A_OwnerClose worker/A_PreClose`.

After a failed step, `hack/tla/cti.sh PROOF/CHECK` shows the counterexample to
induction: the variables that the step changes, and the lemma groups that the
state after the step breaks.

### Pitfalls

- `Gen(n)` bounds every nested set and function, not only the top level.
  `Gen(1)` cannot make a leaf with three slots, and the step check then
  passes for nothing. The probes of `--quick` catch this.
- A `Gen` of a nested set or function is slow for the solver, also when a later
  condition permits only a few values. Use `Gen` on flat values, and build the
  nested value from them.
- If two guards of a `CASE` hold, TLA+ allows either arm. TLC takes the first
  one, but Apalache checks both.
- A bag of messages with `CHOOSE` and changing function domains made steps
  time out. The model keeps equal messages as numbered copies in a set.
- Apalache checks for deadlock by default. The step check needs
  `--no-deadlock`.
- Apalache needs integer ranges with constant bounds, and an explicit value
  for each Boolean constant in the constant initializer.

## Model of the backup instant

`spec/tla/BackupInstant.tla` is a separate model. It checks the order of the
backup instant of
[ADR-126](../adr/126-writers-continue-through-a-backup.md) and the participants
of [ADR-132](../adr/132-direct-commits-stay-direct-while-a-backup-marks.md) and
[ADR-134](../adr/134-a-commit-before-the-backup-instant-lands-before-it.md), not
the record lifecycle. Three transactions run on two leaves while a backup marks the
leaves, commits its instant identity, and copies each leaf. Each config picks
one of four scenarios: `chain` (a locked writer, a read-only transaction,
and a direct commit), `anti` (two locked writers and a reader, where one writer
reads a key of the other), `reader` (two independent locked writers and a reader
of both), and `mixed` (two locked writers and a direct commit on one leaf). A config of this model
names the module with a `\* module: BackupInstant` line.

| Invariant | What it states |
| --- | --- |
| `Serializable` | Each edge of the precedence of the history goes forward in the commit order. This checks the model itself. |
| `InstantIsPrefix` | No writer before the instant follows a writer after it, through real-time order or a read or write dependency. |
| `CopyMatchesInstant` | When every transaction and the copy end, the copy holds the last value of each key before the instant. |

| Mutant | Rule that it turns off | Expected violation |
| --- | --- | --- |
| `MutantBackupInstantCheckBeforeLocks` | A locked writer takes its side after its locks. | `InstantIsPrefix` |
| `MutantBackupInstantLockedNoPermit` | A locked commit on a marked leaf needs a participant before the instant. | `InstantIsPrefix` |
| `MutantBackupInstantNoAwaitHolders` | The backup waits for each writer that a mark finds. | `InstantIsPrefix` |
| `MutantBackupInstantDirectBeforeInstant` | A direct commit on a marked leaf without a participant takes the locked commit before the instant. | `InstantIsPrefix` |
| `MutantBackupInstantNoInstantBody` | The first change after the instant keeps the instant body. | `CopyMatchesInstant` |
| `MutantBackupInstantNoBodySequence` | The path of an instant body has the sequence of the revision that it holds. | `CopyMatchesInstant` |
| `MutantBackupInstantNoAwaitParticipants` | The instant waits until each participant acknowledged. | `InstantIsPrefix` |
| `MutantBackupInstantAckBeforeCas` | A participant acknowledges only when no CAS of it can still land. | `InstantIsPrefix` |
| `MutantBackupInstantLateJoin` | No participant joins after the backup closed the list. | `InstantIsPrefix` |
| `MutantBackupInstantNoRemark` | The backup marks again when a participant does not acknowledge. | `InstantIsPrefix` |

`ReachBackupInstantParticipant` and `ReachBackupInstantLateCas` show that the base
configs reach a direct commit of a participant, and an instant that comes while a
silent participant still waits for its CAS. `ReachBackupInstantLockedPermit`,
`ReachBackupInstantSecondPermit`, and `ReachBackupInstantFoundWriter` show that they
reach a locked commit with a permit, one with a permit of the second attempt, and a
mark that waits for a writer. `ReachBackupInstantInstantBody`,
`ReachBackupInstantPostWriter`, and `ReachBackupInstantStaleBody` show that the base configs reach an instant body,
a writer after the instant, and an instant body that a writer created from a
stale revision, on a leaf whose mark names another body.

A writer creates the instant body as its own object, from a revision of the
leaf that it loaded (`Load`, `CreateBody`), and then its CAS expects that
revision and puts its sequence on the mark (`KeepBody`). The CAS keeps the body
when its instance knows that the instant committed, also for a writer before
the instant. A load can come from any time after the mark, as a cached load in
the code does. A leaf mark is one CAS in a round of the leaf coordinator, so
`Mark` is one atomic change of the leaf.

Each writer runs on its own instance with its own participant. The CAS of a direct
commit on a marked leaf has two steps, `Send` and `Land`, so it can land late. A
locked commit has the steps `Check` and `Commit`, and it holds a permit between them.
A silent participant is one that never does `Ack`. Then `Again` starts the next
attempt.

A reader does not wait for a pending writer, and its validation does not see one, as
in the code. A model where a reader waits hides the order of ADR-134.

The constant `MaxAttempts` is the number of attempts. A config with
`MaxAttempts = 1` makes the checks of the rules that need one attempt faster.

Each other backend call is atomic and its reply arrives. A failed transaction
does not replay, and locks are taken in key order, so the model has no wound-wait.
The model has no splits, creates, removal of marks, in-doubt CASes, or GC. It also
has no read-only transaction that locks its reads, which has no backup side.

## Model of a snapshot

`spec/tla/SnapshotInstant.tla` is a separate model of the snapshots of
[ADR-133](../adr/133-stale-views-fall-back-to-a-snapshot.md), which is a
proposal. No code follows this model yet, so `spec/tla/coverage.txt` does not
list it. Two or three transactions run on three leaves while a snapshot marks
two of them. The `Same`, `Shifted`, and `Backup` configs add a second snapshot of
the same leaves, a snapshot that shares one leaf, or a backup. The `Ranked` configs give
each transaction and each snapshot a priority, in every order. In the other configs,
each side can wound or wait, so their result does not depend on the priority. A write lock in the
model stands for each lock that changes state, for example a create lock or the
topology freeze of a drop.

| Invariant | What it states |
| --- | --- |
| `Serializable` | Each edge of the precedence of the history goes forward in the commit order. This checks the model itself. |
| `InstantIsPrefix` | No writer that a snapshot shows follows a writer that it does not show, also through transactions on leaves without a mark. |
| `SnapshotMatchesInstant` | A snapshot that is used has the last value of each key before its instant. |
| `SnapshotIsFresh` | A snapshot has each writer of its leaves that committed before the commit of its instant. |
| `SideIsLanding` | A snapshot has only writers whose commit landed before the commit of its instant. |
| `SnapshotsAgree` | Of two snapshots of the same leaves, one has all the writers that the other one has. |
| `LaterInstantHasMore` | A snapshot whose instant commits after the reads of another one has each writer of the shared leaves that the other one has. |
| `NoDeadlock` | The waits between the snapshots and the writers always end, without the expiry of a lease. |

| Mutant | Rule that it turns off | Expected violation |
| --- | --- | --- |
| `MutantSnapshotInstantNoWait` | A snapshot waits for the writers that held a lock when its marks landed. | `InstantIsPrefix` |
| `MutantSnapshotInstantNoInstantWait` | A writer that saw the mark of a pending snapshot waits for its instant. | `InstantIsPrefix` |
| `MutantSnapshotInstantDisagree` | The same rule, with two snapshots. | `SnapshotsAgree` |
| `MutantSnapshotInstantOlderWaits` | A writer that has priority over a pending snapshot wounds it. | `NoDeadlock` |
| `MutantSnapshotInstantDirectoryWait` | A wait for a directory lock wounds a younger holder. | `NoDeadlock` |
| `MutantSnapshotInstantOneSide` | A locked writer keeps its side of each instant. | `SnapshotMatchesInstant` |
| `MutantSnapshotInstantOneBody` | A change keeps the instant body for each instant. | `SnapshotMatchesInstant` |
| `MutantSnapshotInstantReadExpired` | A snapshot is used only if its copy identity was pending after its reads. | `SnapshotMatchesInstant` |

The `ReachSnapshotInstant*` configs show that the base configs reach a writer that
the snapshot waited for, a writer after two instants, a writer between two instants, a
leaf with two instant bodies, a snapshot after another one that has a writer, and a
writer that commits after it wounded a snapshot.

The model does not check these parts:

- The path of an instant body and the backup participants, which
  `BackupInstant.tla` checks. Here, a CAS keeps the body in one step, and each
  direct commit before an instant becomes a locked commit. A locked commit has a permit
  of a backup from the time when it finds the pending instant.
- The calls of a view: the floor, the cut points between two snapshots, the
  bound, and the renewal.
- Splits, GC of records, the deletion of a dropped collection, and the cache of
  snapshots.
- An expired identity together with a second instant.
- A new snapshot after a wounded one, the head start, and starvation. The `Ranked`
  configs have only locked writers, and no two equal priorities.
- The split of a full leaf: a transaction waits for it without locks (ADR-135).
- A read-only transaction that locks its reads.

## Drift check

`spec/tla/coverage.txt` lists the files and the functions that the two models
follow, and the sync commit: the last commit where the model was checked
against that code. `hack/tla/drift.sh` lists the changes to those functions
since the sync commit, or between two commits:

```sh
hack/tla/drift.sh                                   # sync commit to working tree
hack/tla/drift.sh "$(git merge-base main HEAD)" HEAD # a branch
```

It exits with status 1 when a listed function changed, or when a listed file
or function is gone, and with status 2 on an error. The `glassdb-formal`
skill says when and how to use it.
