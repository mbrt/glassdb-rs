# ADR-130: Writers of a hot leaf wait in their first pass

## Status

Accepted.

Refines [ADR-125](125-locked-commits-take-a-lock-admission.md): the admission
limit of the database instance stays, and each hot leaf gets an admission limit
of its own.

## Context

The admission limit of ADR-125 holds back only a transaction that waited for a
lock holder before. The first passes on hot keys have no limit, so they still
form chains of waiters. When transactions write the same few keys and half of
them also write one other hot key, the instance commits only about half as often
as when all of them write both keys.

A limit on every pass of the instance ends these chains, but it also holds back
the writers of other keys. The limit must therefore depend on what a transaction
writes.

## Decision

Each database instance keeps an admission limit for each hot leaf. When an
identity engages, it takes a lock admission of every leaf that it writes, also
in the first pass of its transaction.

- **A leaf becomes hot through waits.** A leaf has no limit until a high share of
  its admitted identities waits for a lock holder on that leaf. Then the limit
  adapts by the rules of ADR-125. The limit ends when no identity uses the leaf
  or waits for it, so there is no timer and no setting.
- **The share that makes a leaf hot is higher than the one that shrinks a limit.**
  A new limit holds back all the writers of the leaf, also those that do not
  conflict. If the share that shrinks a limit also makes a leaf hot, leaves with
  moderate conflicts get a limit, and the writers of single hot keys lose more
  throughput. Both shares are constants in the code.
- **An identity takes all its leaves at once.** It waits with no lock admission
  and no lock until every leaf has room. So the waits cannot form a cycle. The
  oldest transaction by priority keeps its place on each of its leaves, so a
  transaction that writes many hot leaves does not starve.
- **Only writes count.** A leaf that a transaction only reads needs no lock
  admission. Readers share their locks, and a limit for them removes parallel
  commits.
- **The instance limit stays.** A transaction that waited for a lock holder takes
  a lock admission within the instance limit after those of its leaves. An
  identity that holds one never waits for a leaf, so the order has no cycle.
- **The leaves are those at the engagement.** A split, a merge, or a locked
  replay can add a leaf later. The identity locks it with no lock admission,
  because an identity that can hold locks must not wait for one. A leaf that a
  split creates starts with no limit.

## Consequences

- A hot leaf slows down only the transactions that write it. Writers of other
  leaves commit as often as before.
- Transactions that cross on a few hot keys commit about as often as when all of
  them write the same keys. Multi-key writers of many hot keys gain less.
- Writers of single hot keys commit less often than with the instance limit
  alone when multi-key writers use the same keys.
- The longest latencies stay above those of a limit on every pass, because a
  transaction that waited before still also waits for the instance limit.
- A transaction body that awaits another transaction of the same instance can
  block forever, when both need the same limit. Transaction bodies must not do
  that.
- A writer of a key with no conflict waits when the key is in a hot leaf. So the
  median latency of multi-key writers of a large set of hot keys rises.
- The limit does not see the writers of other instances. It only sees the waits
  that they cause.
- Each new identity of a locked commit routes its written keys once more, from
  the cache.

## Alternatives considered

- **Replace the instance limit.** It leaves one mechanism and shorter tail
  latencies. But the instance then admits more lock holders in total, and
  writers of single hot keys, which use direct commits, commit much less often.
- **A limit on every pass of the instance.** It holds back the writers of all
  other keys.
- **Count the readers of a leaf.** Readers of a hot key that write different keys
  then commit less often, although they do not conflict.
- **Take the lock admissions in a global order.** An identity then holds lock
  admissions of some leaves while it waits for others, so it takes room that it
  cannot use yet.
