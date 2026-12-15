------------------------------ MODULE BackupInstant ------------------------------
(***************************************************************************)
(* The backup instant of a backup that does not stop writes (ADR-126).   *)
(*                                                                         *)
(* The backup marks every leaf, and writers continue. Then one write,    *)
(* the commit of the instant identity, is the backup instant. A locked    *)
(* writer reads the status of the instant identity after it holds all its *)
(* locks, and its record keeps its backup side. A direct commit on a      *)
(* marked leaf takes the locked commit until the instant. The first       *)
(* change of a marked leaf after the instant keeps the instant body, in   *)
(* the same CAS. After the instant, the backup reads each leaf: the       *)
(* instant body if there is one, else the current body.                   *)
(*                                                                         *)
(* The property: the writers before the instant are closed under the      *)
(* precedence of the history (real-time order and the read and write      *)
(* dependencies), and the backup holds their values.                       *)
(*                                                                         *)
(* Abstractions:                                                            *)
(*   - Each backend call is atomic and its reply is not lost. The record  *)
(*     lifecycle model checks the in-doubt cases.                          *)
(*   - A failed transaction does not replay. A replay is a new            *)
(*     transaction with the same plan.                                     *)
(*   - Locks are taken in key order, so the model has no wound-wait. The  *)
(*     backup wounds a pending holder that it meets in the copy.           *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Scenario,             \* The plans of the transactions, see Plan.
    \* Each flag turns on one rule of the instant. A mutant config turns one off.
    FixCheckAfterLocks,     \* A locked writer reads the backup status after all its locks.
    FixNoDirectBeforeInstant, \* A direct commit on a marked leaf before the instant takes the locked commit.
    FixKeepBody             \* The first change of a marked leaf after the instant keeps the instant body.

NONE == "none"
INIT == "init"

Keys == {"k1", "k2", "k3"}
Leaves == {"L1", "L2"}
LeafOf(k) == IF k = "k2" THEN "L2" ELSE "L1"
KeysOf(l) == {k \in Keys : LeafOf(k) = l}
KeyOrder == <<"k1", "k2", "k3">>

\* kind: "locked", "direct", or "ro". A direct plan has all its keys on one leaf.
P(kind, reads, writes) == [kind |-> kind, reads |-> reads, writes |-> writes]

\* "chain": a writer X, a read-only U that reads X, and a direct T that
\* overwrites what U read. X -> U -> T.
\* "anti": U reads k1 and writes k2, and T overwrites k1. U -> T.
\* "mixed": two locked writers and a direct one on the same leaf.
Plans ==
    CASE Scenario = "chain" ->
            [x |-> P("locked", {}, {"k2"}),
             u |-> P("ro", {"k1", "k2"}, {}),
             t |-> P("direct", {"k1"}, {"k1"})]
      [] Scenario = "anti" ->
            [u |-> P("locked", {"k1"}, {"k2"}),
             t |-> P("locked", {}, {"k1"}),
             v |-> P("ro", {"k1", "k2"}, {})]
      [] Scenario = "mixed" ->
            [a |-> P("locked", {"k1"}, {"k3"}),
             b |-> P("direct", {"k1", "k3"}, {"k1"}),
             c |-> P("locked", {"k3"}, {"k2"})]

Txs == DOMAIN Plans
KeysOfTx(t) == Plans[t].reads \cup Plans[t].writes
LeavesOfTx(t) == {LeafOf(k) : k \in KeysOfTx(t)}

VARIABLES
    bstat,      \* The status of the instant identity: "pending" or "committed".
    marked,     \* The leaves with the mark of the backup.
    kept,       \* <<b>> for the instant body b that a leaf keeps, or <<>>.
    copied,     \* The value of each key that the backup copied, or NONE.
    cur,        \* The writer of the current value of each key.
    wl,         \* The holder of the write lock of each key, or NONE.
    rl,         \* The holders of the read locks of each key.
    pc,         \* The step of each transaction.
    kind,       \* The commit path of each transaction. A direct one can change to locked.
    rec,        \* The record of each transaction: NONE, "pending", "committed", "aborted".
    side,       \* The backup side that the record keeps: NONE, "pre", "post".
    obs,        \* The backup status that a direct commit read, or NONE.
    readVer,    \* The writer of the value that each transaction read, for each key.
    toLock,     \* The keys that a locked transaction still locks, in order.
    wb,         \* The leaves that a committed transaction still writes back.
    sawMark,    \* A locked transaction locked a marked leaf.
    after,      \* Ghost: the transactions that finished before each one started.
    hist        \* Ghost: the serialization order, by commit point.

vars == <<bstat, marked, kept, copied, cur, wl, rl, pc, kind, rec, side, obs,
          readVer, toLock, wb, sawMark, after, hist>>

Writers == Txs \cup {INIT}
Body(l) == [k \in KeysOf(l) |-> [cur |-> cur[k], wl |-> wl[k]]]

Init ==
    /\ bstat = "pending"
    /\ marked = {}
    /\ kept = [l \in Leaves |-> <<>>]
    /\ copied = [k \in Keys |-> NONE]
    /\ cur = [k \in Keys |-> INIT]
    /\ wl = [k \in Keys |-> NONE]
    /\ rl = [k \in Keys |-> {}]
    /\ pc = [t \in Txs |-> "idle"]
    /\ kind = [t \in Txs |-> Plans[t].kind]
    /\ rec = [t \in Txs |-> NONE]
    /\ side = [t \in Txs |-> NONE]
    /\ obs = [t \in Txs |-> NONE]
    /\ readVer = [t \in Txs |-> [k \in Keys |-> NONE]]
    /\ toLock = [t \in Txs |-> <<>>]
    /\ wb = [t \in Txs |-> {}]
    /\ sawMark = [t \in Txs |-> FALSE]
    /\ after = [t \in Txs |-> {}]
    /\ hist = <<>>

Finished == {t \in Txs : pc[t] \in {"wb", "done"}}

\* The ordered keys that a locked transaction locks.
LockSeq(t) == SelectSeq(KeyOrder, LAMBDA k : k \in KeysOfTx(t))

-----------------------------------------------------------------------------
(* The body.                                                                *)

Start(t) ==
    /\ pc[t] = "idle"
    /\ pc' = [pc EXCEPT ![t] = "body"]
    /\ after' = [after EXCEPT ![t] = Finished]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, kind, rec, side,
                   obs, readVer, toLock, wb, sawMark, hist>>

\* A read resolves a committed holder to its value. It waits for a pending one.
Read(t, k) ==
    /\ pc[t] = "body"
    /\ k \in Plans[t].reads
    /\ readVer[t][k] = NONE
    /\ IF wl[k] \in Txs THEN rec[wl[k]] # "pending" ELSE TRUE
    /\ readVer' = [readVer EXCEPT ![t][k] =
                     IF wl[k] \in Txs THEN IF rec[wl[k]] = "committed" THEN wl[k] ELSE cur[k] ELSE cur[k]]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, pc, kind, rec,
                   side, obs, toLock, wb, sawMark, after, hist>>

BodyDone(t) ==
    /\ pc[t] = "body"
    /\ \A k \in Plans[t].reads : readVer[t][k] # NONE
    /\ pc' = [pc EXCEPT ![t] = IF kind[t] = "locked" THEN "lock"
                               ELSE IF kind[t] = "direct" THEN "direct"
                               ELSE "validate"]
    /\ toLock' = [toLock EXCEPT ![t] = LockSeq(t)]
    \* The mutant reads the status before it locks.
    /\ side' = IF kind[t] = "locked" /\ ~FixCheckAfterLocks
               THEN [side EXCEPT ![t] =
                       IF LeavesOfTx(t) \cap marked # {} /\ bstat = "committed" THEN "post" ELSE "pre"]
               ELSE side
    /\ rec' = IF kind[t] = "locked" THEN [rec EXCEPT ![t] = "pending"] ELSE rec
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, kind, obs, readVer,
                   wb, sawMark, after, hist>>

-----------------------------------------------------------------------------
(* The locked commit.                                                       *)

\* One lock CAS. A read lock waits for a write lock, and a write lock waits
\* for every other lock. The CAS changes no value, so it keeps no body.
Lock(t) ==
    /\ pc[t] = "lock"
    /\ rec[t] = "pending"
    /\ toLock[t] # <<>>
    /\ LET k == Head(toLock[t]) IN
         /\ wl[k] = NONE
         /\ IF k \in Plans[t].writes
              THEN /\ rl[k] \subseteq {t}
                   /\ wl' = [wl EXCEPT ![k] = t]
                   /\ rl' = rl
              ELSE /\ rl' = [rl EXCEPT ![k] = @ \cup {t}]
                   /\ wl' = wl
         /\ sawMark' = [sawMark EXCEPT ![t] = @ \/ LeafOf(k) \in marked]
    /\ toLock' = [toLock EXCEPT ![t] = Tail(@)]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, pc, kind, rec, side, obs,
                   readVer, wb, after, hist>>

\* A fresh read of the backup status, after the last lock. A transaction that
\* locked no marked leaf took each lock before the instant.
Check(t) ==
    /\ pc[t] = "lock"
    /\ rec[t] = "pending"
    /\ toLock[t] = <<>>
    /\ side' = IF FixCheckAfterLocks
               THEN [side EXCEPT ![t] =
                       IF sawMark[t] /\ bstat = "committed" THEN "post" ELSE "pre"]
               ELSE side
    /\ pc' = [pc EXCEPT ![t] = "commit"]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, kind, rec, obs,
                   readVer, toLock, wb, sawMark, after, hist>>

\* Validation under the locks. A failed one aborts.
Valid(t) == \A k \in Plans[t].reads : readVer[t][k] = cur[k]

Commit(t) ==
    /\ pc[t] = "commit"
    /\ rec[t] = "pending"
    /\ IF Valid(t)
         THEN /\ rec' = [rec EXCEPT ![t] = "committed"]
              /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "wb"]
         ELSE /\ rec' = [rec EXCEPT ![t] = "aborted"]
              /\ hist' = hist
              /\ pc' = [pc EXCEPT ![t] = "release"]
    /\ wb' = [wb EXCEPT ![t] = LeavesOfTx(t)]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, kind, side, obs,
                   readVer, toLock, sawMark, after>>

\* A wounded transaction stops and releases its locks.
Stop(t) ==
    /\ pc[t] \in {"lock", "commit"}
    /\ rec[t] = "aborted"
    /\ pc' = [pc EXCEPT ![t] = "release"]
    /\ wb' = [wb EXCEPT ![t] = LeavesOfTx(t)]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, kind, rec, side,
                   obs, readVer, toLock, sawMark, after, hist>>

\* The first change of a value on a marked leaf by a writer that knows that the
\* instant committed keeps the instant body.
KeepBody(l, changes, knows) ==
    IF FixKeepBody /\ changes /\ knows /\ l \in marked /\ kept[l] = <<>>
    THEN [kept EXCEPT ![l] = <<Body(l)>>]
    ELSE kept

\* One write-back CAS on leaf l: it applies the writes and releases the locks.
WriteBack(t, l) ==
    /\ pc[t] \in {"wb", "release"}
    /\ l \in wb[t]
    /\ LET ws == IF pc[t] = "wb" THEN Plans[t].writes \cap KeysOf(l) ELSE {} IN
         /\ kept' = KeepBody(l, ws # {}, side[t] = "post")
         /\ cur' = [k \in Keys |-> IF k \in ws THEN t ELSE cur[k]]
    /\ wl' = [k \in Keys |-> IF k \in KeysOf(l) /\ wl[k] = t THEN NONE ELSE wl[k]]
    /\ rl' = [k \in Keys |-> IF k \in KeysOf(l) THEN rl[k] \ {t} ELSE rl[k]]
    /\ wb' = [wb EXCEPT ![t] = @ \ {l}]
    /\ pc' = IF wb[t] = {l} THEN [pc EXCEPT ![t] = "done"] ELSE pc
    /\ UNCHANGED <<bstat, marked, copied, kind, rec, side, obs, readVer, toLock,
                   sawMark, after, hist>>

-----------------------------------------------------------------------------
(* The direct commit.                                                       *)

\* A fresh read of the backup status, at any time before the CAS.
Observe(t) ==
    /\ pc[t] = "direct"
    /\ obs' = [obs EXCEPT ![t] = bstat]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, pc, kind, rec, side,
                   readVer, toLock, wb, sawMark, after, hist>>

DirectLeaf(t) == CHOOSE l \in LeavesOfTx(t) : TRUE

\* One CAS on the body that the transaction read. Each change of a leaf
\* changes its state, so the CAS lands only if no CAS changed the leaf
\* since the reads, and the leaf has no lock.
Direct(t) ==
    LET l == DirectLeaf(t) IN
    /\ pc[t] = "direct"
    /\ \A k \in KeysOf(l) : wl[k] = NONE /\ rl[k] = {}
    /\ Valid(t)
    \* A direct commit that sees the mark reads the backup status first.
    /\ l \in marked => obs[t] # NONE
    /\ IF l \in marked /\ obs[t] # "committed" /\ FixNoDirectBeforeInstant
         \* The leaf is marked and the transaction does not know of an instant.
         THEN /\ kind' = [kind EXCEPT ![t] = "locked"]
              /\ pc' = [pc EXCEPT ![t] = "lock"]
              /\ rec' = [rec EXCEPT ![t] = "pending"]
              /\ toLock' = [toLock EXCEPT ![t] = LockSeq(t)]
              /\ UNCHANGED <<kept, cur, side, hist>>
         ELSE /\ side' = [side EXCEPT ![t] =
                            IF l \in marked /\ obs[t] = "committed" THEN "post" ELSE "pre"]
              /\ kept' = KeepBody(l, Plans[t].writes # {}, obs[t] = "committed")
              /\ cur' = [k \in Keys |-> IF k \in Plans[t].writes THEN t ELSE cur[k]]
              /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "done"]
              /\ UNCHANGED <<kind, rec, toLock>>
    /\ UNCHANGED <<bstat, marked, copied, wl, rl, obs, readVer, wb, sawMark, after>>

-----------------------------------------------------------------------------
(* The read-only transaction.                                               *)

\* Every read value is still current and no read key has a write lock.
Validate(t) ==
    /\ pc[t] = "validate"
    /\ IF Valid(t) /\ \A k \in Plans[t].reads : wl[k] = NONE
         THEN /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "done"]
         ELSE /\ hist' = hist
              /\ pc' = [pc EXCEPT ![t] = "failed"]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, kind, rec, side,
                   obs, readVer, toLock, wb, sawMark, after>>

-----------------------------------------------------------------------------
(* The backup.                                                              *)

\* A mark changes no value and wounds nobody.
Mark(l) ==
    /\ bstat = "pending"
    /\ l \notin marked
    /\ marked' = marked \cup {l}
    /\ UNCHANGED <<bstat, kept, copied, cur, wl, rl, pc, kind, rec, side, obs,
                   readVer, toLock, wb, sawMark, after, hist>>

Instant ==
    /\ bstat = "pending"
    /\ marked = Leaves
    /\ bstat' = "committed"
    /\ UNCHANGED <<marked, kept, copied, cur, wl, rl, pc, kind, rec, side, obs,
                   readVer, toLock, wb, sawMark, after, hist>>

\* The copy wounds a pending holder of a write lock.
Wound(t) ==
    /\ bstat = "committed"
    /\ rec[t] = "pending"
    /\ \E k \in Keys : wl[k] = t
    /\ rec' = [rec EXCEPT ![t] = "aborted"]
    /\ UNCHANGED <<bstat, marked, kept, copied, cur, wl, rl, pc, kind, side, obs,
                   readVer, toLock, wb, sawMark, after, hist>>

\* The value of a key in body b: a committed holder before the instant gives its
\* value, and every other holder gives the current value.
ValueIn(b, k) ==
    IF b[k].wl \in Txs
    THEN IF rec[b[k].wl] = "committed" /\ side[b[k].wl] # "post" THEN b[k].wl ELSE b[k].cur
    ELSE b[k].cur

\* One read of a leaf. It waits for each pending holder of a write lock.
Copy(l) ==
    /\ bstat = "committed"
    /\ \A k \in KeysOf(l) : copied[k] = NONE
    /\ LET b == IF kept[l] # <<>> THEN kept[l][1] ELSE Body(l) IN
         /\ \A k \in KeysOf(l) : IF b[k].wl \in Txs THEN rec[b[k].wl] # "pending" ELSE TRUE
         /\ copied' = [k \in Keys |-> IF k \in KeysOf(l) THEN ValueIn(b, k) ELSE copied[k]]
    /\ UNCHANGED <<bstat, marked, kept, cur, wl, rl, pc, kind, rec, side, obs,
                   readVer, toLock, wb, sawMark, after, hist>>

-----------------------------------------------------------------------------

Next ==
    \/ \E t \in Txs :
         \/ Start(t) \/ BodyDone(t) \/ Lock(t) \/ Check(t) \/ Commit(t)
         \/ Stop(t) \/ Observe(t) \/ Direct(t) \/ Validate(t) \/ Wound(t)
         \/ \E k \in Keys : Read(t, k)
         \/ \E l \in Leaves : WriteBack(t, l)
    \/ \E l \in Leaves : Mark(l) \/ Copy(l)
    \/ Instant

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties.                                                              *)

Committed == {hist[i] : i \in 1..Len(hist)}
Pos(t) == CHOOSE i \in 1..Len(hist) : hist[i] = t
IsWriter(t) == Plans[t].writes # {}
\* The writers of a key, in serialization order.
Before(a, b) == Pos(a) < Pos(b)

\* The precedence of the history, between committed transactions.
Edge(a, b) ==
    /\ a # b
    /\ \/ a \in after[b]
       \/ \E k \in Keys :
            \/ k \in Plans[a].writes /\ k \in Plans[b].writes /\ Before(a, b)
            \/ k \in Plans[b].reads /\ readVer[b][k] = a
            \* b overwrote the value that a read.
            \/ /\ k \in Plans[a].reads /\ k \in Plans[b].writes
               /\ \/ readVer[a][k] = INIT
                  \/ readVer[a][k] \in Committed /\ Before(readVer[a][k], b)

RECURSIVE Reach(_, _)
Reach(S, n) ==
    IF n = 0 THEN S
    ELSE Reach(S \cup {b \in Committed : \E a \in S : Edge(a, b)}, n - 1)

\* The model itself is strictly serializable: each edge goes forward.
Serializable ==
    \A a, b \in Committed : Edge(a, b) => Before(a, b)

PostWriters == {t \in Committed : IsWriter(t) /\ side[t] = "post"}
PreWriters == {t \in Committed : IsWriter(t) /\ side[t] # "post"}

\* No transaction before the instant follows one after it.
InstantIsPrefix ==
    Reach(PostWriters, Cardinality(Txs)) \cap PreWriters = {}

\* The last writer of k before the instant, or INIT.
LastPre(k) ==
    LET ws == {t \in PreWriters : k \in Plans[t].writes} IN
    IF ws = {} THEN INIT
    ELSE CHOOSE t \in ws : \A u \in ws : u = t \/ Before(u, t)

\* When every transaction and the copy end, the copy holds the state at the instant.
AllDone ==
    /\ \A t \in Txs : pc[t] \in {"done", "failed"}
    /\ \A k \in Keys : copied[k] # NONE

CopyMatchesInstant ==
    AllDone => \A k \in Keys : copied[k] = LastPre(k)

\* Reachability: each is false in some state of a base config.
NoInstantBody == \A l \in Leaves : kept[l] = <<>>
NoPostWriter == PostWriters = {}

TypeOK ==
    /\ bstat \in {"pending", "committed"}
    /\ marked \subseteq Leaves
    /\ \A t \in Txs : side[t] \in {NONE, "pre", "post"}

=============================================================================
