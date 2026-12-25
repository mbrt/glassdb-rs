# ADR-131: GC reads a leaf only when no writer confirms it

## Status

Accepted — implemented.

Refines the barrier epochs of [ADR-078](078-full-gc-and-gc-write-budget.md).
The rule of [ADR-079](079-gc-safety-does-not-depend-on-time.md) does not change.

## Context

Before GC deletes a committed record, it proves that no leaf references the
record. The proof needs a state of each leaf from after a currentness barrier
(ADR-079). ADR-078 captures one barrier for an epoch of checks and starts the
checks right after it. So almost no cached leaf meets the barrier, and GC reads
the leaf.

The cached store lets one operation on a path through at a time (ADR-043). A
writer of the leaf waits for the read of GC, and then reads the leaf again,
because the read of GC started before the bound of the writer. When many writers
wait for one hot key, this delay adds to each lock holder in turn.

Such a leaf needs no read of GC. Its writers read or write it many times in a
second, and each of these operations confirms its state.

## Decision

### Each check has its own barrier

GC captures the barrier of a candidate when the status read of that candidate
completes. The candidate then waits for its epoch to seal, and its reference check
uses each leaf state from after its barrier. A writer that confirmed the leaf
during the wait gives that state. GC reads only the leaves that nobody confirmed.

The checks of an epoch still share these reads. The reads start after the epoch
seals, so they meet the barriers of all its candidates.

### Background GC always waits for the epoch

Background GC sealed an epoch early when it had no more candidates. Under a light
load, each candidate then had an epoch of its own, with no wait. Now an epoch of
background GC seals only when it is full or when its wait ends. A full GC still
seals its last epoch early, because its caller waits for it.

The wait is a small part of the retention period, up to a maximum. So GC still
deletes records soon after a short retention period, as in the simulation tests,
where these deletions must run together with the transactions.

## Consequences

- The writers of a busy leaf seldom wait for a read of GC, and the length of the
  other steps of a check does not change that.
- GC sends fewer leaf reads, because fewer epochs are small.
- Background GC deletes a record up to one epoch wait later.
- A candidate whose status read completes just before its epoch seals has a short
  wait, so its check can still read a busy leaf.

## Alternatives considered

### Reads that do not wait for each other

The path lane could let several reads of a path run at the same time. Then a
writer that reads would not wait for GC, but a leaf CAS still would, and the
cached store would have to order overlapping reads. GC would still send reads that
it does not need.

### A wait after the shared barrier

GC could keep one barrier for an epoch and wait before it starts the checks. This
gives the same effect with a second wait. The wait of the forming epoch already
exists.
