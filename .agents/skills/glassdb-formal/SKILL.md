---
name: glassdb-formal
description: Check a protocol change against the TLA+ model of the transaction record lifecycle, keep the model in sync with the code, and run its inductive proof. An optional tool, not a step of every change. Use when the user asks for it, for deep protocol work, and before a release.
---

# Check a change against the formal model

`spec/tla/RecordLifecycle.tla` models the commit, wound, and GC lifecycle of a
transaction record, the claims that the record lists, and the reads that
resolve its holders. [`docs/guides/formal-model.md`](../../../docs/guides/formal-model.md)
has the scope, the invariants, the mutants, the proof, the limits, and the map
from each action to the code. Read it first.

The model is useful only while it says what the code does. A model that you
change until it passes proves nothing.

## When to use this skill

The model is an extra check. Ordinary changes do not run it. CI runs both
levels on a pull request that changes `spec/` or `hack/tla/`. Use it:

- when the user asks to check, extend, or debug the model;
- for a deep change to a rule that the model follows, for example a new wound,
  fence, or GC rule;
- before a release, to bring the model in sync and to run the full proof.

There are two levels of check:

| Check | Command | Time | When |
| --- | --- | --- | --- |
| Bounded | `make test-formal` | about 20 minutes on 4 cores | Each time that you change the model or bring it in sync |
| Full proof | `hack/tla/prove.sh` | about 10 minutes on 4 cores | Each time that you change the model or its lemmas, before a release, or when the user asks |

## 1. Find what changed

Run `hack/tla/drift.sh`. Without arguments, it compares the working tree with
the sync commit in `spec/tla/coverage.txt`. For a branch, run
`hack/tla/drift.sh $(git merge-base main HEAD) HEAD`.

- Each `MODEL` line names a changed function that the model follows, and the
  model actions that follow its file. Read the change of each function, and
  the actions that follow it.
- A `MISSING` line names a listed file or function that is gone, for example
  after a move or a rename. Find where its rules went, and update
  `coverage.txt` in step 5.
- An `other` line only counts other changed items of a listed file. Look at
  them only if the change can move a modelled step, for example a new caller
  of a listed function, or a rule that moves to another function.

The script reports too much, not too little: a change between two functions
counts for the function before it.

The change does not affect the model when it keeps each modelled step: the
same backend calls in the same order, the same preconditions, and the same
decisions on each status. Examples are a refactor, a new metric, or a change
to timing. Then go to step 5.

## 2. Map the change to the model

For each changed rule, find the action that states it. The action table in the
guide and the comments in the spec name the code. Check three things:

- **Atomic steps.** One model action is one backend call or one local
  decision. An action can read an object and send a mutation that expects the
  value that it read. If the change splits a step, split the action. If it
  merges steps, check that the code makes them atomic.
- **Decisions.** Each branch on a status or an observation in the code has a
  branch in the action.
- **New state.** A new field that a decision reads needs a variable or a
  field in the model.

## 3. Update the model

- Change the action so that it states the new rule. Keep the code's names.
- A new mechanism that fixes a bug gets a `Fix*` constant. Turn it on in every
  config, and add a `Mutant*` config that turns it off. The mutant checks
  `TypeOK` and only the property that the bug breaks, and its `\* expect:`
  line names that property.
- A new property gets an invariant, and a `Reach*` config that shows that a
  base config reaches the state that the property is about.
- Keep the model typed for Apalache: run `hack/tla/prove.sh --quick` after a
  change to its variables or messages.
- A new action of `Next` needs a step operator `A_*` in
  `spec/apalache/RecordLemmas.tla`, also when the slice switches it off
  (`A_Disabled`). `make test-formal` fails otherwise.
- Keep `spec/tla/RecordView.tla` and `spec/tla/BackupView.tla` exact. A new
  field stays in the view on its own in `RecordView.tla`. A new variable, and
  a new field in `BackupView.tla`, needs a place in `View`. If an action starts
  to read a field that the view resets, keep the field in the view. If a
  property of a config reads such a field, keep it in the view, or remove the
  `VIEW` line of the config. After a change to a view, run the `View*` configs
  one time with larger bounds.
- Do not weaken an invariant to get a pass. If an invariant states more than
  the code promises, show the ADR or the code that says so, and ask the user
  before you change it.

## 4. Run the bounded check

Run the configs that the change affects, for example
`hack/tla/check.sh 'Mutant17*'`, while you work. Before you finish, run
`make test-formal`.

If a base config fails, read the counterexample in `target/tla/<config>.out`.
Map each state to the code, and tell the user the steps in code terms. Then
decide:

- **A real bug:** the code can do each step of the trace. Report it with the
  trace. Do not fix the product code unless the user asks, and do not change
  the model to hide it.
- **A modelling error:** a step of the trace is not possible in the code.
  Name the code that prevents it, and fix the action.
- **An accepted case:** an ADR accepts the outcome. Turn the state into a
  `Reach*` check, and name the ADR in its comment.

If a mutant stops failing, the model no longer reaches its bug. Find the
action that changed before you touch the mutant.

`make test-formal` also checks the lemmas of the proof in each reachable
state of the proof slice (`RecordLemmas`). If a change makes a lemma false,
the proof needs repair, and CI fails until then: tell the user, and repair it
as in step 6.

## 5. Move the sync commit

Update the lists in `spec/tla/coverage.txt` with the change: add new modelled
functions, and remove the ones that no longer exist. Update the action table
in the guide when an action changes what it maps to. Commit the code, the
model, and the lists together.

Then set `sync:` to that commit, in a second commit that changes only
`coverage.txt`. A commit cannot name itself, and the second commit changes no
listed file, so the next drift check starts clean.

If a rebase drops the sync commit, `drift.sh` exits with status 2. Set
`sync:` to the rebased commit.

## 6. Run the full proof

Run the full proof after each change to the model or its lemmas, before a
release, or when the user asks. For a tag, it needs a commit whose model is in
sync with its code.

1. Run `make test-formal`, and then `hack/tla/prove.sh`. If a step fails,
   repair the lemmas as below.
2. When both pass, tag the commit with an annotated tag
   `formal-proof-YYYY-MM-DD`. The message names the property, the slice, the
   bounds, and the time of the run, for example:

   ```sh
   git tag -a formal-proof-2026-12-13 -m "NoHolderWithoutRecord is inductive
   on the slice of SliceConstants, for runs with at most 3 mutations in
   flight. make test-formal and hack/tla/prove.sh pass."
   ```

   Tag a commit on `main`: a rebase changes the commits of a branch. Do not
   push the tag. Tell the user, who decides when to push it.

`git describe --match 'formal-proof-*'` names the newest proved commit before
the current one.

### Repair a broken lemma

`hack/tla/cti.sh ACTION` shows the counterexample to induction of a failed
step. It starts from a state that satisfies `IndInv`, but that the protocol
does not always reach. Decide which case it is:

- **The state is unreachable.** A lemma is missing. Add the fact that excludes
  the state to `spec/apalache/RecordLemmas.tla`, and state it from the code or
  an ADR. Most facts are shapes, for example "in `commitWait` the tracked
  message is the commit".
- **The state is reachable.** The step breaks a property of the protocol.
  Check the same scenario with TLC on the model before you change a lemma,
  and report it as in step 4.

After each change to the lemmas, run `make test-formal` (a new lemma must hold
in each reachable state) and `hack/tla/prove.sh --quick` (a lemma that
excludes every state makes each step pass for nothing, and the probes catch
it). Then run the failing steps until they pass, and run every step once at
the end, because a new lemma can break a step that passed before.
