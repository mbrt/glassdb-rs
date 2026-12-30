-------------------------- MODULE SnapshotInstant --------------------------
(***************************************************************************)
(* Snapshots for stale views, while writers continue.                      *)
(*                                                                         *)
(* A snapshot marks only the leaves that a read needs, and then commits    *)
(* its instant identity: its instant. It reads each marked leaf as it was  *)
(* at the instant, and then ends its copy identity. Several snapshots and  *)
(* a backup can overlap. A backup is an instant that marks every leaf.     *)
(*                                                                         *)
(* A commit is before an instant only if it lands before it (ADR-134). A   *)
(* mark shows the writers that did not see it, and the snapshot waits for  *)
(* them or wounds them. A writer that saw the mark waits for the instant   *)
(* or wounds the instant identity. The older of the two wounds, so no      *)
(* waits close a cycle.                                                    *)
(*                                                                         *)
(* BackupInstant.tla checks the parts that a snapshot shares with a backup *)
(* and that this model takes as one step: the CAS that keeps an instant    *)
(* body names the body of the revision that it expects. It also checks     *)
(* backup participants. Here, a locked commit that finds a pending backup  *)
(* instant has a permit, and the instant waits for its end. A direct       *)
(* commit on a leaf with a pending instant takes the locked commit.        *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Scenario,        \* The plans of the transactions, see Plans.
    Setup,           \* The instants and their leaves, see InstantLeaves.
    \* Each flag turns on one rule. A mutant config turns one off.
    FixWaitHolders,  \* An instant waits for the writers that held a lock when its marks landed.
    FixWaitInstant,  \* A locked writer that saw a pending snapshot commits only after its instant.
    FixOlderWounds,  \* A locked writer that is older than a pending snapshot wounds its instant identity.
    FixWaitPriority, \* A wait for a directory lock wounds a younger holder.
    FixSideEach,     \* A locked writer keeps its side of each instant, not only of one.
    FixBodyEach,     \* A change keeps the instant body for each instant, not only for one.
    FixReadPending,  \* A snapshot is used only if its copy identity was pending after its reads.
    Ranked           \* Each transaction and snapshot has a priority, see MayWound.

NONE == "none"
INIT == "init"
\* TLC cannot compare a body with a string.
NOBODY == [cur |-> NONE, wl |-> NONE]

Keys == {"k1", "k2", "k3"}
Leaves == {"L1", "L2", "L3"}
LeafOf(k) == CASE k = "k1" -> "L1" [] k = "k2" -> "L2" [] k = "k3" -> "L3"
KeyOf(l) == CHOOSE k \in Keys : LeafOf(k) = l
KeyOrder == <<"k1", "k2", "k3">>

InstantLeaves ==
    CASE Setup = "one" -> [s1 |-> {"L1", "L2"}]
      [] Setup = "same" -> [s1 |-> {"L1", "L2"}, s2 |-> {"L1", "L2"}]
      [] Setup = "shifted" -> [s1 |-> {"L1", "L2"}, s2 |-> {"L2", "L3"}]
      [] Setup = "backup" -> [s1 |-> {"L1", "L2"}, b |-> Leaves]

Instants == DOMAIN InstantLeaves

\* Three bounds of the configs with two instants, to keep them small. Two instants
\* with the same leaves differ only in their names, so they start in one order.
\* One of the two instants marks its leaves in one order. BackupInstant.tla marks
\* the leaves of a backup in every order.
\* A copy identity expires only in the configs with one instant: an instant
\* reads no state of another one.
CanBegin(i, started) == (Setup = "same" /\ i = "s2") => "s1" \in started
LeafRank(l) == CASE l = "L1" -> 1 [] l = "L2" -> 2 [] l = "L3" -> 3
CanMark(i, l, done) ==
    (Setup \in {"same", "backup"} /\ i # "s1")
        => \A m \in InstantLeaves[i] : LeafRank(m) < LeafRank(l) => m \in done
CanExpire == Cardinality(Instants) = 1 /\ ~Ranked

IsBackup(i) == InstantLeaves[i] = Leaves

\* kind: "locked", "direct", or "ro". A direct plan has all its keys on one leaf.
P(kind, reads, writes) == [kind |-> kind, reads |-> reads, writes |-> writes]

\* The names say which conflict on the leaf L3, which s1 does not mark, orders
\* the writer w before the writer t.
Plans ==
    CASE Scenario = "ww" ->
            [t |-> P("locked", {}, {"k1", "k3"}), w |-> P("locked", {}, {"k2", "k3"})]
      [] Scenario = "rw" ->
            [t |-> P("locked", {}, {"k1", "k3"}), w |-> P("locked", {"k3"}, {"k2"})]
      [] Scenario = "wr" ->
            [t |-> P("locked", {"k3"}, {"k1"}), w |-> P("locked", {}, {"k2", "k3"})]
      \* A direct commit on the unmarked leaf is between the writers.
      [] Scenario = "via" ->
            [t |-> P("locked", {}, {"k1", "k3"}), w |-> P("locked", {}, {"k2", "k3"}),
             d |-> P("direct", {"k3"}, {"k3"})]
      \* A direct commit on a marked leaf.
      [] Scenario = "direct" ->
            [t |-> P("locked", {}, {"k1", "k3"}), w |-> P("locked", {"k1"}, {"k2"}),
             d |-> P("direct", {"k1"}, {"k1"})]
      \* A read-only transaction sees one writer and misses another.
      [] Scenario = "reader" ->
            [t |-> P("locked", {}, {"k1"}), w |-> P("locked", {}, {"k2"}),
             v |-> P("ro", {"k1", "k2"}, {})]
      \* As "reader", but t also writes the leaf that s1 does not mark, and the
      \* read-only transaction misses t only there.
      [] Scenario = "unmarked" ->
            [t |-> P("locked", {}, {"k1", "k3"}), w |-> P("locked", {}, {"k2"}),
             v |-> P("ro", {"k2", "k3"}, {})]
      \* Two writers that create a collection in the same directory, k3.
      [] Scenario = "directory" ->
            [t |-> P("locked", {}, {"k1", "k3"}), w |-> P("locked", {}, {"k2", "k3"})]
      \* Two independent writers of the marked leaves.
      [] Scenario = "two" ->
            [t |-> P("locked", {}, {"k1"}), w |-> P("locked", {}, {"k2"})]
      \* Two writers of both marked leaves, for the waits.
      [] Scenario = "both" ->
            [t |-> P("locked", {}, {"k1", "k2"}), w |-> P("locked", {}, {"k1", "k2"})]
      \* A writer of both marked leaves, and a direct commit on one.
      [] Scenario = "pair" ->
            [t |-> P("locked", {}, {"k1", "k2"}), d |-> P("direct", {"k1"}, {"k1"})]
      \* One writer of both marked leaves, for the largest setup.
      [] Scenario = "solo" -> [t |-> P("locked", {"k1"}, {"k1", "k2"})]

Txs == DOMAIN Plans

\* The keys that stand for a directory lock. The split of a full leaf is not modelled.
DirKeys == IF Scenario = "directory" THEN {"k3"} ELSE {}

KeysOfTx(t) == Plans[t].reads \cup Plans[t].writes
LeavesOfTx(t) == {LeafOf(k) : k \in KeysOfTx(t)}
Writes(t, l) == KeyOf(l) \in Plans[t].writes

VARIABLES
    rank,       \* The priority of each transaction and instant: a lower rank is older.
    istat,      \* The instant identity: "idle", "pending", "committed", or "aborted".
    copy,       \* The copy identity: "pending", "done" after its reads, or "expired".
    marked,     \* The leaves with the mark of each instant.
    waitFor,    \* The writers that held a lock when a mark of each instant landed.
    kept,       \* The instant body of each leaf for each instant, or NOBODY.
    copied,     \* The value of each key that each instant read, or NONE.
    cur,        \* The writer of the current value of each key.
    wl,         \* The holder of the write lock of each key, or NONE.
    rl,         \* The holders of the read locks of each key.
    pc,         \* The step of each transaction.
    kind,       \* The commit path of each transaction. A direct one can change to locked.
    rec,        \* The record of each transaction: NONE, "pending", "committed", "aborted".
    seen,       \* The instants whose mark each locked transaction saw and did not check yet.
    side,       \* The side of each transaction for each instant, see below.
    obs,        \* The status of each instant that a transaction read, or NONE. A locked writer
                \* with "pending" has a permit of a backup.
    readVer,    \* The writer of the value that each transaction read, for each key.
    toLock,     \* The keys that a locked transaction still locks, in order.
    wb,         \* The leaves that a transaction still writes back or releases.
    after,      \* Ghost: the transactions that finished before each one started.
    earlier,    \* Ghost: the instants whose reads ended before each instant committed.
    settled,    \* Ghost: the writers that committed before each instant committed.
    hist        \* Ghost: the serialization order, by commit point.

\* A side is "pre" or "post", or "lost": after the instant, but the record does
\* not say so, because the copy identity was final.

ivars == <<istat, copy, marked, waitFor, kept, copied, earlier, settled>>
tvars == <<cur, wl, rl, pc, kind, rec, seen, side, obs, readVer, toLock, wb, after, hist>>
vars == <<ivars, tvars, rank>>

\* Without ranks, each side can wound the other one and each one can wait, so the
\* safety properties do not depend on the priority. With ranks, all orders are
\* checked, and only the older one wounds. A snapshot has the rank that its mark
\* names. Both sides use this rank.
Actors == Txs \cup Instants
Ranks ==
    IF Ranked THEN {f \in [Actors -> 1..Cardinality(Actors)] :
                      \A a, b \in Actors : a # b => f[a] # f[b]}
              ELSE {[a \in Actors |-> 0]}
MayWound(a, b) == ~Ranked \/ rank[a] < rank[b]

Init ==
    /\ rank \in Ranks
    /\ istat = [i \in Instants |-> "idle"]
    /\ copy = [i \in Instants |-> "pending"]
    /\ marked = [i \in Instants |-> {}]
    /\ waitFor = [i \in Instants |-> {}]
    /\ kept = [i \in Instants |-> [l \in Leaves |-> NOBODY]]
    /\ copied = [i \in Instants |-> [k \in Keys |-> NONE]]
    /\ earlier = [i \in Instants |-> {}]
    /\ settled = [i \in Instants |-> {}]
    /\ cur = [k \in Keys |-> INIT]
    /\ wl = [k \in Keys |-> NONE]
    /\ rl = [k \in Keys |-> {}]
    /\ pc = [t \in Txs |-> "idle"]
    /\ kind = [t \in Txs |-> Plans[t].kind]
    /\ rec = [t \in Txs |-> NONE]
    /\ seen = [t \in Txs |-> {}]
    /\ side = [t \in Txs |-> [i \in Instants |-> "pre"]]
    /\ obs = [t \in Txs |-> [i \in Instants |-> NONE]]
    /\ readVer = [t \in Txs |-> [k \in Keys |-> NONE]]
    /\ toLock = [t \in Txs |-> <<>>]
    /\ wb = [t \in Txs |-> {}]
    /\ after = [t \in Txs |-> {}]
    /\ hist = <<>>

Finished == {t \in Txs : pc[t] \in {"wb", "done"}}
MarksOn(l) == {i \in Instants : l \in marked[i]}
LockSeq(t) == SelectSeq(KeyOrder, LAMBDA k : k \in KeysOfTx(t))

-----------------------------------------------------------------------------
(* The body.                                                               *)

Start(t) ==
    /\ pc[t] = "idle"
    /\ pc' = [pc EXCEPT ![t] = "body"]
    /\ after' = [after EXCEPT ![t] = Finished]
    /\ UNCHANGED <<ivars, cur, wl, rl, kind, rec, seen, side, obs, readVer, toLock, wb, hist>>

\* A read resolves a committed holder to its value. It ignores a pending one.
Read(t, k) ==
    /\ pc[t] = "body"
    /\ k \in Plans[t].reads
    /\ readVer[t][k] = NONE
    /\ readVer' = [readVer EXCEPT ![t][k] =
                     IF wl[k] # NONE /\ rec[wl[k]] = "committed" THEN wl[k] ELSE cur[k]]
    /\ UNCHANGED <<ivars, cur, wl, rl, pc, kind, rec, seen, side, obs, toLock, wb, after, hist>>

BodyDone(t) ==
    /\ pc[t] = "body"
    /\ \A k \in Plans[t].reads : readVer[t][k] # NONE
    /\ pc' = [pc EXCEPT ![t] = CASE kind[t] = "locked" -> "lock"
                                 [] kind[t] = "direct" -> "direct"
                                 [] kind[t] = "ro" -> "validate"]
    /\ toLock' = [toLock EXCEPT ![t] = LockSeq(t)]
    /\ rec' = IF kind[t] = "locked" THEN [rec EXCEPT ![t] = "pending"] ELSE rec
    /\ UNCHANGED <<ivars, cur, wl, rl, kind, seen, side, obs, readVer, wb, after, hist>>

-----------------------------------------------------------------------------
(* The locked commit.                                                      *)

\* One lock CAS. It sees the marks that are on the leaf. A write lock here stands
\* for each lock that changes state: a create lock, the write lock of a directory,
\* and the topology freeze and the intents of a drop.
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
         /\ seen' = [seen EXCEPT ![t] = @ \cup MarksOn(LeafOf(k))]
    /\ toLock' = [toLock EXCEPT ![t] = Tail(@)]
    /\ UNCHANGED <<ivars, cur, pc, kind, rec, side, obs, readVer, wb, after, hist>>

\* A fresh read of the statuses of one instant that marked a locked leaf, after
\* the last lock. The reads for two instants are two steps. The writer waits
\* while the instant of a snapshot is pending. For a backup, it gets a permit.
Check(t, i) ==
    /\ pc[t] = "lock"
    /\ rec[t] = "pending"
    /\ toLock[t] = <<>>
    /\ i \in seen[t]
    /\ istat[i] # "pending" \/ copy[i] # "pending" \/ IsBackup(i) \/ ~FixWaitInstant
    /\ seen' = [seen EXCEPT ![t] = @ \ {i}]
    /\ obs' = [obs EXCEPT ![t][i] = istat[i]]
    /\ LET keeps == FixSideEach \/ \A j \in Instants : side[t][j] # "post" IN
       side' = [side EXCEPT ![t][i] =
                  IF istat[i] # "committed" THEN "pre"
                  ELSE IF copy[i] = "pending" /\ keeps THEN "post" ELSE "lost"]
    /\ UNCHANGED <<ivars, cur, wl, rl, pc, kind, rec, readVer, toLock, wb, after, hist>>

\* A writer that is older than a pending snapshot wounds its instant identity.
WoundInstant(t, i) ==
    /\ FixOlderWounds
    /\ pc[t] = "lock"
    /\ rec[t] = "pending"
    /\ toLock[t] = <<>>
    /\ i \in seen[t]
    /\ istat[i] = "pending"
    /\ ~IsBackup(i)
    /\ MayWound(t, i)
    /\ istat' = [istat EXCEPT ![i] = "aborted"]
    /\ UNCHANGED <<tvars, copy, marked, waitFor, kept, copied, earlier, settled>>

\* Validation under the locks. A failed one aborts.
Valid(t) == \A k \in Plans[t].reads : readVer[t][k] = cur[k]

Commit(t) ==
    /\ pc[t] = "lock"
    /\ rec[t] = "pending"
    /\ toLock[t] = <<>>
    /\ seen[t] = {}
    /\ IF Valid(t)
         THEN /\ rec' = [rec EXCEPT ![t] = "committed"]
              /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "wb"]
         ELSE /\ rec' = [rec EXCEPT ![t] = "aborted"]
              /\ hist' = hist
              /\ pc' = [pc EXCEPT ![t] = "release"]
    /\ wb' = [wb EXCEPT ![t] = LeavesOfTx(t)]
    /\ UNCHANGED <<ivars, cur, wl, rl, kind, seen, side, obs, readVer, toLock, after>>

\* A wounded transaction stops and releases its locks.
Stop(t) ==
    /\ pc[t] = "lock"
    /\ rec[t] = "aborted"
    /\ pc' = [pc EXCEPT ![t] = "release"]
    /\ wb' = [wb EXCEPT ![t] = LeavesOfTx(t)]
    /\ UNCHANGED <<ivars, cur, wl, rl, kind, rec, seen, side, obs, readVer, toLock, after, hist>>

\* The first change of the value of leaf l after the instants `known` keeps the
\* body before the change, with its holder, for each of them.
Keep(l, known) ==
    LET need == {i \in known : l \in marked[i] /\ kept[i][l] = NOBODY}
        body == [cur |-> cur[KeyOf(l)], wl |-> wl[KeyOf(l)]] IN
    IF FixBodyEach \/ need = {}
      THEN kept' = [i \in Instants |-> IF i \in need THEN [kept[i] EXCEPT ![l] = body] ELSE kept[i]]
      ELSE \E one \in need : kept' = [kept EXCEPT ![one][l] = body]

\* The instants whose copy identity is pending, so that their mark has an effect.
Live == {i \in Instants : copy[i] = "pending"}

\* One write-back CAS on leaf l. The instance knows of each instant that the
\* writer is after, and it can know of others from other reads of the status.
WriteBack(t, l) ==
    /\ pc[t] \in {"wb", "release"}
    /\ l \in wb[t]
    /\ LET k == KeyOf(l)
           writes == pc[t] = "wb" /\ Writes(t, l)
           must == {i \in Live : side[t][i] = "post"}
           may == {i \in Live : istat[i] = "committed"} IN
         /\ IF writes
              THEN \E known \in SUBSET may : must \subseteq known /\ Keep(l, known)
              ELSE kept' = kept
         /\ cur' = IF writes THEN [cur EXCEPT ![k] = t] ELSE cur
         /\ wl' = IF wl[k] = t THEN [wl EXCEPT ![k] = NONE] ELSE wl
         /\ rl' = [rl EXCEPT ![k] = @ \ {t}]
    /\ wb' = [wb EXCEPT ![t] = @ \ {l}]
    /\ pc' = IF wb[t] = {l}
             THEN [pc EXCEPT ![t] = IF pc[t] = "wb" THEN "done" ELSE "failed"] ELSE pc
    /\ UNCHANGED <<istat, copy, marked, waitFor, copied, earlier, settled, kind, rec, seen, side, obs,
                   readVer, toLock, after, hist>>

-----------------------------------------------------------------------------
(* The direct commit.                                                      *)

DirectLeaf(t) == CHOOSE l \in LeavesOfTx(t) : TRUE

\* A fresh read of the statuses of one instant, at any time before the CAS.
Observe(t, i) ==
    /\ pc[t] = "direct"
    /\ i \in MarksOn(DirectLeaf(t))
    /\ LET status == IF copy[i] # "pending" THEN "ended" ELSE istat[i] IN
         /\ obs[t][i] # status
         /\ obs' = [obs EXCEPT ![t][i] = status]
    /\ UNCHANGED <<ivars, cur, wl, rl, pc, kind, rec, seen, side, readVer, toLock, wb, after, hist>>

\* One CAS on the body that the transaction read. It lands on a marked leaf only
\* if the transaction knows that each instant committed or ended.
Direct(t) ==
    LET l == DirectLeaf(t)
        k == KeyOf(l)
        marks == MarksOn(l) IN
    /\ pc[t] = "direct"
    /\ wl[k] = NONE /\ rl[k] = {}
    /\ Valid(t)
    /\ \A i \in marks : obs[t][i] \in {"committed", "ended"}
    /\ side' = [side EXCEPT ![t] = [i \in Instants |->
                  IF i \in marks /\ istat[i] = "committed" THEN "post" ELSE "pre"]]
    /\ Keep(l, {i \in marks \cap Live : obs[t][i] = "committed"})
    /\ cur' = [cur EXCEPT ![k] = t]
    /\ hist' = Append(hist, t)
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<istat, copy, marked, waitFor, copied, earlier, settled, wl, rl, kind, rec, seen, obs,
                   readVer, toLock, wb, after>>

\* An instant can be pending, so the transaction takes the locked commit.
Escalate(t) ==
    /\ pc[t] = "direct"
    /\ \E i \in MarksOn(DirectLeaf(t)) : obs[t][i] = "pending"
    /\ kind' = [kind EXCEPT ![t] = "locked"]
    /\ pc' = [pc EXCEPT ![t] = "lock"]
    /\ rec' = [rec EXCEPT ![t] = "pending"]
    /\ obs' = [obs EXCEPT ![t] = [i \in Instants |-> NONE]]
    /\ UNCHANGED <<ivars, cur, wl, rl, seen, side, readVer, toLock, wb, after, hist>>

-----------------------------------------------------------------------------
(* The read-only transaction.                                              *)

Validate(t) ==
    /\ pc[t] = "validate"
    /\ IF Valid(t) /\ \A k \in Plans[t].reads :
                        wl[k] = NONE \/ rec[wl[k]] = "pending"
         THEN /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "done"]
         ELSE /\ hist' = hist
              /\ pc' = [pc EXCEPT ![t] = "failed"]
    /\ UNCHANGED <<ivars, cur, wl, rl, kind, rec, seen, side, obs, readVer, toLock, wb, after>>

-----------------------------------------------------------------------------
(* The snapshot, or the backup.                                            *)

Begin(i) ==
    /\ istat[i] = "idle"
    /\ CanBegin(i, {j \in Instants : istat[j] # "idle"})
    /\ istat' = [istat EXCEPT ![i] = "pending"]
    /\ UNCHANGED <<tvars, copy, marked, waitFor, kept, copied, earlier, settled>>

\* The CAS of a mark shows the writers that hold a lock on the leaf.
Mark(i, l) ==
    /\ istat[i] = "pending"
    /\ l \in InstantLeaves[i] \ marked[i]
    /\ CanMark(i, l, marked[i])
    /\ marked' = [marked EXCEPT ![i] = @ \cup {l}]
    /\ waitFor' = [waitFor EXCEPT ![i] = @ \cup ({wl[KeyOf(l)]} \ {NONE})]
    /\ UNCHANGED <<tvars, istat, copy, kept, copied, earlier, settled>>

\* The writers whose commit can still land before instant i.
Awaited(i) ==
    (IF FixWaitHolders THEN waitFor[i] ELSE {})
        \cup {t \in Txs : IsBackup(i) /\ kind[t] = "locked" /\ obs[t][i] = "pending"}

Instant(i) ==
    /\ istat[i] = "pending"
    /\ marked[i] = InstantLeaves[i]
    /\ \A t \in Awaited(i) : rec[t] # "pending"
    /\ istat' = [istat EXCEPT ![i] = "committed"]
    /\ earlier' = [earlier EXCEPT ![i] = {j \in Instants : copy[j] = "done"}]
    /\ settled' = [settled EXCEPT ![i] = {hist[n] : n \in 1..Len(hist)}]
    /\ UNCHANGED <<tvars, copy, marked, waitFor, kept, copied>>

\* The transaction u waits for a lock that t holds.
LockWaits(u, t) ==
    /\ u # t
    /\ pc[u] = "lock" /\ rec[u] = "pending" /\ toLock[u] # <<>>
    /\ LET k == Head(toLock[u]) IN
         wl[k] = t \/ (k \in Plans[u].writes /\ t \in rl[k])

\* Wound-wait: a pending instant wounds a writer that its mark found, or a
\* transaction wounds the holder of a lock that it needs.
Wound(t) ==
    /\ rec[t] = "pending"
    /\ \/ \E i \in Instants : istat[i] = "pending" /\ t \in waitFor[i] /\ MayWound(i, t)
       \/ \E u \in Txs : /\ LockWaits(u, t) /\ MayWound(u, t)
                          /\ (FixWaitPriority \/ Head(toLock[u]) \notin DirKeys)
    /\ rec' = [rec EXCEPT ![t] = "aborted"]
    /\ UNCHANGED <<ivars, cur, wl, rl, pc, kind, seen, side, obs, readVer, toLock, wb, after, hist>>

\* The value of a body for instant i: a committed holder whose record is not
\* after the instant gives its value, and else the current value counts. A holder
\* that is pending now, after the instant, cannot land before it.
ValueIn(b, i) ==
    IF b.wl # NONE /\ rec[b.wl] = "committed" /\ side[b.wl][i] # "post" THEN b.wl ELSE b.cur

\* One read of a leaf. It does not wait for a pending holder.
Copy(i, l) ==
    /\ istat[i] = "committed"
    /\ copy[i] # "done"
    /\ l \in marked[i]
    /\ copied[i][KeyOf(l)] = NONE
    /\ LET b == IF kept[i][l] # NOBODY THEN kept[i][l]
                ELSE [cur |-> cur[KeyOf(l)], wl |-> wl[KeyOf(l)]] IN
         copied' = [copied EXCEPT ![i][KeyOf(l)] = ValueIn(b, i)]
    /\ UNCHANGED <<tvars, istat, copy, marked, waitFor, kept, earlier, settled>>

\* Another instance wounds the copy identity after its lease expired.
Expire(i) ==
    /\ CanExpire
    /\ istat[i] # "idle"
    /\ copy[i] = "pending"
    /\ copy' = [copy EXCEPT ![i] = "expired"]
    /\ UNCHANGED <<tvars, istat, marked, waitFor, kept, copied, earlier, settled>>

\* The same for the instant identity.
ExpireInstant(i) ==
    /\ CanExpire
    /\ istat[i] = "pending"
    /\ istat' = [istat EXCEPT ![i] = "aborted"]
    /\ UNCHANGED <<tvars, copy, marked, waitFor, kept, copied, earlier, settled>>

\* The snapshot ends its copy identity after its last read. The write fails if
\* the identity has a final status, and then the result is not used.
Finish(i) ==
    /\ copy[i] = "pending" \/ (~FixReadPending /\ copy[i] = "expired")
    /\ marked[i] # {}
    /\ \A l \in InstantLeaves[i] : copied[i][KeyOf(l)] # NONE
    /\ copy' = [copy EXCEPT ![i] = "done"]
    /\ UNCHANGED <<tvars, istat, marked, waitFor, kept, copied, earlier, settled>>

-----------------------------------------------------------------------------

Step ==
    \/ \E t \in Txs :
         \/ Start(t) \/ BodyDone(t) \/ Lock(t) \/ Commit(t) \/ Stop(t)
         \/ Direct(t) \/ Escalate(t) \/ Validate(t) \/ Wound(t)
         \/ \E k \in Keys : Read(t, k)
         \/ \E l \in Leaves : WriteBack(t, l)
         \/ \E i \in Instants : Check(t, i) \/ Observe(t, i) \/ WoundInstant(t, i)
    \/ \E i \in Instants :
         \/ Begin(i) \/ Instant(i) \/ Expire(i) \/ ExpireInstant(i) \/ Finish(i)
         \/ \E l \in Leaves : Mark(i, l) \/ Copy(i, l)

Next == Step /\ UNCHANGED rank

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties.                                                             *)

Committed == {hist[n] : n \in 1..Len(hist)}
Pos(t) == CHOOSE n \in 1..Len(hist) : hist[n] = t
Before(a, b) == Pos(a) < Pos(b)

\* The precedence of the history, between committed transactions.
Edge(a, b) ==
    /\ a # b
    /\ \/ a \in after[b]
       \/ \E k \in Keys :
            \/ k \in Plans[a].writes /\ k \in Plans[b].writes /\ Before(a, b)
            \/ k \in Plans[b].reads /\ readVer[b][k] = a
            \/ /\ k \in Plans[a].reads /\ k \in Plans[b].writes
               /\ \/ readVer[a][k] = INIT
                  \/ readVer[a][k] \in Committed /\ Before(readVer[a][k], b)

RECURSIVE Reach(_, _)
Reach(S, n) ==
    IF n = 0 THEN S
    ELSE Reach(S \cup {b \in Committed : \E a \in S : Edge(a, b)}, n - 1)

\* The model itself is strictly serializable: each edge goes forward.
Serializable == \A a, b \in Committed : Edge(a, b) => Before(a, b)

\* The committed writers of the leaves of instant i. A snapshot does not show
\* the other writers, but they can order these ones.
Shown(i) == {t \in Committed : \E l \in InstantLeaves[i] : Writes(t, l)}
Post(i) == {t \in Shown(i) : side[t][i] # "pre"}
Pre(i) == Shown(i) \ Post(i)

\* No writer that the snapshot has follows one that it does not have.
InstantIsPrefix ==
    \A i \in Instants :
        istat[i] = "committed" /\ copy[i] # "expired" =>
            Reach(Post(i), Cardinality(Txs)) \cap Pre(i) = {}

LastPre(k, i) ==
    LET ws == {t \in Pre(i) : k \in Plans[t].writes} IN
    IF ws = {} THEN INIT ELSE CHOOSE t \in ws : \A u \in ws : u = t \/ Before(u, t)

\* A snapshot that is used has the state at its instant.
SnapshotMatchesInstant ==
    \A i \in Instants : copy[i] = "done" =>
        \A l \in InstantLeaves[i] : copied[i][KeyOf(l)] = LastPre(KeyOf(l), i)

\* A view can go from instant j to an instant i whose commit starts after the
\* reads of j ended: i has each writer that j has.
LaterInstantHasMore ==
    \A i \in Instants : \A j \in earlier[i] :
        copy[i] = "done" /\ copy[j] = "done" =>
            \A t \in Pre(j) \cap Shown(i) : t \in Pre(i)

\* The commit of the instant is in the bound of a view, so each writer that
\* committed before it must be in the snapshot.
SnapshotIsFresh ==
    \A i \in Instants : \A t \in settled[i] \cap Shown(i) : t \in Pre(i)

\* A writer that a snapshot has landed before its instant. With SnapshotIsFresh,
\* the time of the landing alone gives the side (ADR-134).
SideIsLanding ==
    \A i \in Instants :
        istat[i] = "committed" /\ copy[i] # "expired" => Pre(i) \subseteq settled[i]

\* Two snapshots that overlap do not disagree about the order of two writers.
SnapshotsAgree ==
    \A i, j \in Instants : copy[i] = "done" /\ copy[j] = "done" =>
        LET both == Shown(i) \cap Shown(j) IN
        \/ Pre(i) \cap both \subseteq Pre(j)
        \/ Pre(j) \cap both \subseteq Pre(i)

\* A wait always ends without the expiry of a lease. For the configs with ranks.
AllEnded ==
    /\ \A t \in Txs : pc[t] \in {"done", "failed"}
    /\ \A i \in Instants : istat[i] = "aborted" \/ copy[i] # "pending"
NoDeadlock == AllEnded \/ ENABLED Step

\* Reachability: each is false in some state of a base config.
NoWaitedWriter ==
    \A i \in Instants : ~(istat[i] = "committed" /\ copy[i] = "done"
                            /\ \E t \in waitFor[i] : rec[t] = "committed" /\ side[t][i] = "pre")
NoTwoSides ==
    \A t \in Committed : Cardinality({i \in Instants : side[t][i] = "post"}) < 2
NoTwoBodies ==
    \A l \in Leaves : Cardinality({i \in Instants : kept[i][l] # NOBODY /\ copy[i] = "done"}) < 2
NoWoundedInstant ==
    \A i \in Instants : ~(istat[i] = "aborted" /\ Post(i) \cup Pre(i) # {})
NoWriterBetween ==
    \A i \in Instants : ~(copy[i] = "done" /\ \E t \in Committed :
                            kind[t] = "locked" /\ side[t][i] = "post" /\ \E j \in Instants \ {i} :
                                copy[j] = "done" /\ side[t][j] = "pre")
NoLaterInstant ==
    \A i \in Instants : ~(copy[i] = "done" /\ \E j \in earlier[i] : copy[j] = "done"
                            /\ Pre(j) # {})

TypeOK ==
    /\ \A i \in Instants :
         /\ istat[i] \in {"idle", "pending", "committed", "aborted"}
         /\ copy[i] \in {"pending", "done", "expired"}
         /\ marked[i] \subseteq InstantLeaves[i]
         /\ waitFor[i] \subseteq Txs
         /\ earlier[i] \subseteq Instants
         /\ settled[i] \subseteq Txs
         /\ \A k \in Keys : copied[i][k] \in Txs \cup {INIT, NONE}
    /\ \A t \in Txs :
         /\ rec[t] \in {NONE, "pending", "committed", "aborted"}
         /\ seen[t] \subseteq Instants
         /\ \A i \in Instants : side[t][i] \in {"pre", "post", "lost"}
    /\ \A k \in Keys : cur[k] \in Txs \cup {INIT} /\ wl[k] \in Txs \cup {NONE}

=============================================================================
