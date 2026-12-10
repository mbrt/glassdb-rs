# ADR-124: A leaf with one entry has no create limit

## Status

Accepted.

Refined by [ADR-125](125-the-key-budget-counts-the-bound-keys-of-a-leaf.md),
which counts the bound keys of a leaf in the key budget.

Refines [ADR-093](093-one-transaction-can-overfill-a-leaf.md): the create
limit does not apply to a leaf that a split cannot divide.

## Context

ADR-093 admits a stage that adds leaf entries only if the leaf content before
the stage is within the create limit. Over the create limit, the stage gets
`LeafFull`, asks for a capacity split, and waits for it.

A capacity split divides a leaf only at an existing key, so it needs a leaf
with at least two entries. One entry can be larger than the create limit. The
budget for one entry is half of the content limit, and it does not depend on
the create limit. For example, an inline value or a long key can make such an
entry. A create into the leaf of that entry then waits for a split that never
comes, until the bounded wait for capacity ends it with an error.

## Decision

The create limit applies only to a leaf with at least two entries. A leaf
with fewer entries admits a stage that adds entries if the leaf content after
the stage is within the content limit, as in ADR-093. The leaf entries are the
entries that the leaf keeps after the stage, so vestigial entries do not count.

The rule applies to the stages of locked commits and to direct commits that
create a key, as the create limit does.

## Consequences

- A create next to one large entry commits at once, and needs no split.
- The guarantee of ADR-093 holds in the same cases as before. If the entry is
  within the create limit, nothing changes. If the entry is over the create
  limit, the largest stage does not fit next to it in any leaf, with or
  without this rule.
- A stage can fit alone but not next to the one entry. If no split can
  separate the stage from the entry, and the entry has a value and no lock
  holders, the stage fails at once with invalid input, as ADR-093 says. The
  result depends on the entry: if another transaction deletes it, the same
  stage can commit. If the entry can get smaller, the stage waits.
- After the stage, the leaf can have two entries and be over the create limit.
  The next stage that adds entries gets `LeafFull`, and a capacity split can
  divide the leaf.

## Alternatives considered

### Keep the create limit at or above the budget for one entry

A floor at half of the content limit also admits the create. But this floor
can be above the content limit minus the largest stage. Then a leaf with many
entries can be within the create limit and have no room for the largest stage,
which breaks ADR-093.

### Split a leaf with one entry next to its key

A split at the key of the entry, or at the key just after it, can move the
entry to its own leaf. But the capacity split does not know on which side the
new keys are. The separator just after the key can be too large for the parent.
A merge can also join the leaves again.

### Keep each entry within the create limit

Each entry within the create limit makes room for the largest stage next to
any entry. It needs a limit on write keys that each database instance computes
from its own create limit, so it rejects writes that other instances admit.
This rule is larger than the fix of the wait, and it can come later.
