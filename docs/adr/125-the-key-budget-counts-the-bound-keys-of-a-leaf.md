# ADR-125: The key budget counts the bound keys of a leaf

## Status

Accepted.

Refines [ADR-031](031-dynamic-range-sharding.md),
[ADR-093](093-one-transaction-can-overfill-a-leaf.md), and
[ADR-124](124-a-leaf-with-one-entry-has-no-create-limit.md): the budget for one
key leaves room for the bound keys of a leaf, a split keeps its new leaf within
the content limit, and a stage that does not fit in a leaf that cannot split
fails at once.

## Context

A key fits only if one entry of the key fits in half of the content limit. So
two entries fit in one leaf, and a split can always divide a leaf that is over
a limit. The budget measures a leaf that holds only its entries.

But the content of a node also holds its low key, its high key, and other
fields, such as the node sequence. A split copies an existing key into the high
key of the left node and into the low key of the right node. So a leaf can hold
one entry and two bound keys, and each of them can be as long as the longest
key. With long keys, such a leaf has no room for a second entry. A split cannot
divide a leaf with one entry, so a create into it waits until the bounded wait
for capacity ends it with an error.

The bound key can also make a split worse. The right node of a split gets the
split key as its new low key, so it can be larger than its source. A median
split of a leaf with short keys on the left and long keys on the right can make
a node over the content limit, and also over the hard cap. Such a node has no
room for a lock, so its creates fail and its overwrites retry with no end.

The check of a stage that never fits (ADR-093) has a similar gap. It measures a
leaf with only the entries of the stage. A stage that fits there, but not in
its node, waits for a split. In a leaf that cannot split, the wait ends only
with the bound.

## Decision

### One entry gets a quarter of the content limit

A key fits only if one entry of the key, with the largest coordination shape,
fits in a quarter of the content limit. The budget for one exact entry, for
example an entry with an inline value, is the same quarter.

A leaf then has room for two entries and its two bound keys. A bound key is
shorter than an entry of the same key by more than the other node fields take,
so the approximation also covers these fields. A test checks it against a real
node whose fields have their largest values.

### A split keeps its new leaf within the content limit

A leaf split first tries its usual key: the median, or the key that the
topology policy chose. When the new right leaf is over the content limit, the
split tries the next key up, which moves one more entry to the left leaf. The
left leaf is never larger than its source, because it loses the entry of the
split key. With the budget above, a split at the last key always fits.

### A stage that does not fit in a leaf that cannot split fails

A leaf with fewer than two entries cannot split. When a stage that adds entries
does not fit in such a leaf, no split can make room. The stage fails at once
with invalid input. The exceptions of ADR-124 stay, and they apply to the one
entry of the leaf too: when it can get smaller, the stage waits.

## Consequences

- A leaf with one entry always has room for one more entry, also with the
  longest bound keys. A create next to a large key commits.
- The longest key is about a quarter of the content limit, not half of it. With
  the defaults, writes still accept keys up to their transaction limit, but
  reads and deletes of longer keys fail with invalid input.
- A split can divide a leaf less evenly than a median split does. The new
  leaves are still within the content limit, and later splits divide them
  further.
- A stage that cannot fit in an empty leaf fails at once, and does not wait for
  a split that cannot happen.
- The quarter is an approximation. It rejects some keys that would fit by a
  small margin.

## Alternatives considered

### An exact budget from the node encoding

The policy could compute the size of every node field and find the exact
longest key. This rejects fewer keys, but it copies the field layout of the
node into the size policy, and every change of the encoding must update it.

### A larger split headroom

The split headroom could hold the bound keys instead of the key budget. But
with the defaults the headroom would need room for two of the longest keys, and
a leaf with one entry would still be over the content limit.

### Shorter bound keys

A split could store the shortest key that separates the two nodes, as a B-tree
with prefix compression does. The tree, its routes, and the reconciliation of
parents all use existing keys as separators, so this change is much larger.
