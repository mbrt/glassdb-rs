# How to find the protocol decisions that the simulation tests do not reach

Use this guide to find the branches of the protocol that no PCT sweep and no
explored scenario reaches. More seeds rarely reach such a branch. Usually a
workload, a fault, or a configuration is missing.

## Add temporary probes

The probes are a temporary patch. Do not commit them.

1. Add a thread-local set of strings in `glassdb-concurr`, and a macro that
   adds a string to the set. Gate both with `#[cfg(sim)]`.
2. Clear the set at the start of `block_on_with` in
   `crates/glassdb-concurr/src/exec/executor.rs`. When the run ends, write the
   set as one JSON line to a file named after the thread, which is the test.
   Every PCT run and every explored run goes through this function. The
   runtime seam test allows `std::fs` in this file only.
3. At each decision, record a tuple of the decision and its inputs. For
   example, record `coord.member Release reroute LostCas` for a member of a
   coordinator round.
4. Run the sweeps and the scenarios, and list the tuples that no run reaches.

Put the probes in the modules that choose between protocol branches, for
example `leaf_coord`, `tlocker`, `node_locking`, and `wound_wait`. Record the
inputs of a decision before the code acts on them. If the code changes an input
first, the probe records the changed input and reports a wrong decision.

To list the tuples that a branch can make, read the code. A tuple that no run
reaches can still be unreachable.

## Fill a hole

A tuple that no run reaches is usually missing from the workloads, not from the
schedules. For example, no schedule reaches capacity admission if no workload
fills a leaf. Add the operation, the fault, or the configuration to a workload
or to a scenario of `schedules.rs`, instead of more seeds.
