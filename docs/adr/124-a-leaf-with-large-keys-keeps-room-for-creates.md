# ADR-124: A leaf with large keys keeps room for creates

## Status

Accepted.

Refines [ADR-031](031-dynamic-range-sharding.md) and
[ADR-093](093-one-transaction-can-overfill-a-leaf.md): a leaf that a split
cannot divide has no create limit, the budget for one key leaves room for the
bound keys of a leaf, a split keeps its new leaf within the content limit, and a
stage that no split can make room for fails at once.

## Context

ADR-093 admits a stage that adds leaf entries only if the leaf content before
the stage is within the create limit, and the content after it is within the
content limit. A rejected stage gets `LeafFull`, asks for a capacity split, and
waits for it. A stage that never fits fails at once with invalid input.

A split divides a leaf only at an existing key, so it needs a leaf with at
least two entries. Several gaps let a stage wait for a split that cannot happen,
until the bounded wait for capacity ends it with an error:

- One entry can be larger than the create limit, for example an entry with an
  inline value or a long key. The budget for one entry is half of the content
  limit, and it does not depend on the create limit.
- The content of a node also holds its low key, its high key, and other fields,
  such as the node sequence. A split copies an existing key into the high key
  of the left node and into the low key of the right node. So a leaf can hold
  one entry and two bound keys, each as long as the longest key, and have no
  room for a second entry.
- The check of a stage that never fits measures only the entries of the stage.
  But no split separates new keys from the nearest entry below them. And a
  stage that fits as bare entries can still be too large for its node.

The bound keys can also make a split worse. The right node of a split gets the
split key as its low key, so it can be larger than its source. A median split
of a leaf with short keys on the left and long keys on the right can make a node
over the content limit, and also over the hard cap. Such a node has no room for
a lock, so its creates fail and its overwrites retry with no end.

## Decision

### A leaf with one entry has no create limit

The create limit applies only to a leaf with at least two entries. A leaf with
fewer entries admits a stage that adds entries if the leaf content after the
stage is within the content limit. Vestigial entries do not count. The rule
applies to the stages of locked commits and to direct commits that create a
key, as the create limit does.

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

### A stage that no split can make room for fails at once

The check of a stage that never fits also counts the nearest entry below the
stage, because no split separates them. An existing entry at the smallest key
of the stage is the exception: a split there separates the stage.

A leaf with fewer than two entries cannot split. When a stage does not fit in
such a leaf, no split can make room either.

In both cases the stage fails at once with invalid input. But an entry counts
only if it has a value and no lock holders. A tombstone, a lock on an absent
key, or the holder of a lock can make the entry smaller, so with such an entry
the stage waits.

## Consequences

- A create next to one large entry commits at once, and needs no split.
- The guarantee of ADR-093 holds in the same cases as before. If an entry is
  within the create limit, nothing changes. If it is over the create limit, the
  largest stage does not fit next to it in any leaf, with or without these
  rules.
- A leaf with one entry always has room for one more entry, also with the
  longest bound keys.
- The longest key is about a quarter of the content limit, not half of it. With
  the defaults, writes still accept keys up to their transaction limit, but
  reads and deletes of longer keys fail with invalid input.
- The quarter is an approximation. It rejects some keys that would fit by a
  small margin.
- A split can divide a leaf less evenly than a median split does. The new
  leaves are still within the content limit, and later splits divide them
  further.
- A stage that cannot fit in an empty leaf, or next to the entry below it,
  fails at once. The result depends on the data: if another transaction deletes
  that entry, the same stage can commit.

## Alternatives considered

### Keep the create limit at or above the budget for one entry

A floor at half of the content limit also admits the create. But this floor can
be above the content limit minus the largest stage. Then a leaf with many
entries can be within the create limit and have no room for the largest stage,
which breaks ADR-093.

### Keep each entry within the create limit

Each entry within the create limit makes room for the largest stage next to any
entry. It needs a limit on write keys that each database instance computes from
its own create limit, so it rejects writes that other instances admit. A stage
next to a small entry can also still be too large, so this limit alone does not
remove the wait.

### An exact budget from the node encoding

The policy could compute the size of every node field and find the exact
longest key. This rejects fewer keys, but it copies the field layout of the
node into the size policy, and every change of the encoding must update it.

### A larger split headroom

The split headroom could hold the bound keys instead of the key budget. But with
the defaults the headroom would need room for two of the longest keys, and a
leaf with one entry would still be over the content limit.

### Split a leaf with one entry next to its key, or store shorter bound keys

A split at the key of the entry, or at the key just after it, can move the entry
to its own leaf. But the capacity split does not know on which side the new keys
are, and a merge can join the leaves again. A split could also store the
shortest key that separates the two nodes, as a B-tree with prefix compression
does. The tree, its routes, and the reconciliation of parents all use existing
keys as separators, so this change is much larger.
