# ADR-125: Locked commits take a lock admission

## Status

Accepted.

Refines [ADR-024](024-hold-and-wait-conflict-resolution.md): hold-and-wait
stays, and each database instance limits how many of its transactions that
waited for a lock holder can hold locks at the same time.

Refined by [ADR-130](130-writers-of-a-hot-leaf-wait-in-their-first-pass.md):
each hot leaf also has an admission limit, which holds for the first passes of
its writers.

## Context

Under hold-and-wait, a lock requester that cannot wound a holder waits for it
and keeps the locks that it already has. Other requesters can then wait for the
waiter. With few conflicts, the waits are short and rare. When many
transactions write a small set of hot keys, the waits form chains: most
transactions wait for a holder that itself waits. The throughput of
multi-key writers then falls far below its peak as more of them run, and their
latency grows with it. Wound-wait still makes the oldest transaction progress,
so nothing deadlocks, but the instance does a fraction of the work that fewer
concurrent writers would do.

This is the thrashing of two-phase locking under data contention. Two answers
are known: abort a requester instead of letting it wait while it holds locks,
or admit fewer transactions.

A waiter that gives up its locks does not help a transaction that writes many
hot keys. After it takes its locks again, it meets a new holder on almost every
attempt, so the blocking becomes restarts.

A fixed number of lock admissions works for one workload, but the right number
depends on the key space, the size of the transactions, and the other
instances. A rule that admits only while few admitted transactions wait does
not converge either: a new lock admission counts as not waiting, so each one
makes the next one easier, and the instance admits bursts.

A limit for every locked commit also holds back the transactions that do not
conflict. In a measurement with 200 writers of 10 hot keys, 10 writers of 10
cold keys on the same instance committed about 30 times less often than
without the limit, because they waited in the queue behind the hot writers.

## Decision

### Each instance keeps an admission limit

Before a transaction identity takes locks, it takes a lock admission of its
database instance. Until an identity of the transaction waits for a lock
holder, each identity gets a lock admission at once, outside the admission
limit. After that, each new identity of the transaction waits for a lock
admission within the limit. The instance admits it only while fewer
transactions than its admission limit hold a lock admission within the limit.
The oldest transaction in the queue by priority goes first. A younger
transaction that has not waited can engage before an older one in the queue.
This is safe, because the queued transaction holds no locks, and once it is
admitted, it wounds the younger holders as wound-wait does.

The limit does not hold back a transaction that has not waited for a lock
holder. Such a transaction can still have renewed for another reason, for
example after a wound or a failed validation. On hot keys, a transaction usually waits
in an early pass, so the limit applies to its later passes.

The lock admissions outside the limit do not count in the limit or in its
waiting share. If they counted, the waits of first passes on hot keys would
keep the share high, and the limit would stay low for the transactions that
need it.

The limit adapts as a congestion window does. At the end of each lock admission
within the limit, the instance compares the share of the admitted transactions
within the limit that wait for a lock holder with two ratios:

- Above the higher ratio, the limit shrinks multiplicatively.
- Below the lower ratio, and while the limit binds, the limit grows
  multiplicatively.
- Between the two, and while the limit binds, the limit grows additively.

The limit never falls below one, so an instance always admits a transaction. It
grows only while it binds, so a quiet period does not leave a high limit that
admits a burst. The ratios and the initial limit are constants in the code.
There is no setting.

A transaction waits for a lock holder from its first wait on a leaf or a
directory until it locks that leaf or directory. A wait on a holder of another
instance counts too. A requester that wounds a holder does not wait for it.

### A lock admission belongs to an engaged identity

An identity takes a lock admission when it engages, for a locked commit or for
locked validation, and so before it takes its first lock. It keeps the lock
admission while it is engaged, also through a locked replay, because other
transactions can wait for its locks. It gives the lock admission back when it
commits or when its identity ends and renews.

So every identity that holds locks has a lock admission, an admitted
transaction never waits for one that is not admitted, and the wait for a lock
admission cannot form a cycle with lock waits. Wound-wait and the serial
fallback keep their guarantees among the admitted transactions.

Direct commits and optimistic read-only validation take no locks and do not
wait for a lock admission.

### Each instance decides alone

The instances do not share their limits. Each instance sees the waits of its
own transactions, including the waits on holders of other instances, so every
instance that writes the hot keys lowers its limit. A busy instance does not
take the lock admissions of a light writer on another instance, because each
instance has its own.

## Consequences

- When many transactions write the same hot keys, multi-key writers get back
  most of their peak throughput, and their latency falls with it. Their
  throughput does not reach the peak, because their first passes are not
  limited.
- The latency of multi-key writers on hot keys splits in two. A transaction
  that commits without a wait for a lock holder is fast. A transaction that
  waited once waits for a lock admission within the limit in each later pass,
  so the tail of the latency stays about as long as without the limit. A limit
  for every pass shortens the tail, but it holds back the transactions that
  do not conflict.
- A transaction that waited for a lock holder can wait for a lock admission
  before the first lock of its next identity. With few conflicts, the limit
  grows above the transactions that need it and the wait does not happen. A
  transaction that does not wait for a lock holder never waits for a lock
  admission.
- The first passes on hot keys are not limited, so they still form some wait
  chains. A limit for every pass gets back more of the throughput of the
  multi-key writers on hot keys, but it holds back the transactions that do
  not conflict.
- Writers of single hot keys use direct commits, which do not wait for a lock
  admission. They meet fewer lock holders and commit more often, so they take
  a larger share of the hot keys from the multi-key writers.
- When every transaction admitted within the limit waits for the same holder,
  no lock admission within the limit ends, so the limit cannot change. Until
  that holder ends, the transactions of the instance that need a lock
  admission within the limit wait for it, also on keys with no conflict.
  Without the limit, they would run. Transactions that did not wait for a lock
  holder are not affected. A holder that crashed ends when its lease expires
  and a waiter wounds it. A live holder that the waiters cannot wound is older
  than all of them, so wound-wait lets it progress.
- An admission limit in each instance does not limit the total lock
  admissions of several instances. With several loaded instances, the polled
  waits on holders of other instances remain a separate cost.
- The limit reacts to waits, not to throughput. A workload where many admitted
  transactions wait for a reason that more lock admissions would not make worse
  gets a lower limit than it needs.

## Alternatives considered

- **Release the locks before a wait.** A waiter ends its identity, waits for the
  holder, and renews. It does not improve the throughput of multi-key writers
  on hot keys, and it adds an abort-side record for each wait.
- **Limit every identity.** It holds back the transactions that do not
  conflict, as the context says.
- **Count the lock admissions outside the limit.** The waits of the first
  passes on hot keys keep the waiting share high, so the limit stays low, and
  the transactions that waited before wait long for a lock admission.
- **A limit for each hot leaf.** It limits only the transactions that write a
  hot leaf, also in their first pass. It needs a rule to take the lock
  admissions of several leaves without a cycle, and it is a possible next step.
- **A fixed admission limit.** It needs a value for each workload, and a low
  value caps an instance whose transactions seldom conflict.
- **Admit while few admitted transactions wait.** It admits bursts and does not
  converge, as the context says.
- **Limit the depth of wait chains.** A requester does not wait for a waiter.
  It needs to know whether a holder of another instance waits, and an instance
  cannot see that.
- **A shorter deadlock timeout.** It ends the longest waits sooner, but the
  chains form again.
