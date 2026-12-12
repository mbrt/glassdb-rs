---
name: glassdb-formal
description: Keep the TLA+ model of the transaction record lifecycle in sync with the code, and check a protocol change against it. Use when a change touches code that spec/tla/coverage.txt lists (transaction records, wounds, GC, key locks, membership locks, structural gates, reads through the final-status cache), when hack/tla/drift.sh reports a change, or when the user asks to check, extend, or debug the formal model.
---

# Check a change against the formal model

`spec/tla/RecordLifecycle.tla` models the commit, wound, and GC lifecycle of a
transaction record, the claims that the record lists, and the reads that
resolve its holders. [`docs/guides/formal-model.md`](../../../docs/guides/formal-model.md)
has the scope, the invariants, the mutants, the limits, and the map from each
action to the code. Read it first.

The model is useful only while it says what the code does. A model that you
change until it passes proves nothing.

## 1. Find what the change touches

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
- Do not weaken an invariant to get a pass. If an invariant states more than
  the code promises, show the ADR or the code that says so, and ask the user
  before you change it.

## 4. Run the check

Run the configs that the change affects, for example
`hack/tla/check.sh 'Mutant17*'`, while you work. Before you finish, run
`make test-formal`. It takes about 23 minutes.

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

### The inductive proof

`spec/apalache/Core.tla` is a copy of the phase 1 model, with an inductive
proof of `NoHolderWithoutRecord`. If the change touches a rule of that slice
(the owner, the refresher, the peer, or GC of a key identity), update the
slice too. `make test-formal` checks its lemmas with TLC. Tell the user when
the full proof needs a new run (`hack/tla/prove.sh`, about 4 hours), and
follow "Repair a broken lemma" in the guide if it fails.

## 5. Move the sync commit

Update the lists in `spec/tla/coverage.txt` with the change: add new modelled
functions, and remove the ones that no longer exist. Update the action table
in the guide when an action changes what it maps to. Commit the code, the
model, and the lists together.

Then set `sync:` to that commit, in a second commit that changes only
`coverage.txt`. A commit cannot name itself, and the second commit changes no
listed file, so the next drift check starts clean. Move the sync commit also
when the change does not affect the model.

If a rebase drops the sync commit, `drift.sh` exits with status 2. Set
`sync:` to the rebased commit.
