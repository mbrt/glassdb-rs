------------------------------ MODULE BackupInstant ------------------------------
(***************************************************************************)
(* The backup instant of a backup that does not stop writes (ADR-126).   *)
(*                                                                         *)
(* The backup marks every leaf, and writers continue. Then one write,    *)
(* the commit of the instant identity, is the backup instant. A commit on *)
(* a marked leaf before the instant needs a backup participant (ADR-132,  *)
(* ADR-134). Without one, a direct commit takes the locked commit, and a  *)
(* locked commit waits for the participant or for the instant. A mark     *)
(* waits for the writers that it finds, because they do not know of it.   *)
(* The backup stops the participants before the instant, and marks again  *)
(* if one does not acknowledge. So a commit before the instant lands      *)
(* before it, and the record of a locked commit keeps its backup side. The *)
(* first change of a marked leaf after the instant keeps the instant body: the  *)
(* writer creates it as an object, from a revision of the leaf that it    *)
(* loaded, and then its CAS expects that revision and puts its sequence   *)
(* on the mark. After the instant, the backup reads each leaf: the        *)
(* instant body that the mark names, else the current body.               *)
(*                                                                         *)
(* The property: the writers before the instant are closed under the      *)
(* precedence of the history (real-time order and the read and write      *)
(* dependencies), and the backup holds their values. A reader does not    *)
(* wait for a pending writer, so it can order the writer after itself.    *)
(*                                                                         *)
(* Abstractions:                                                            *)
(*   - Each backend call is atomic and its reply is not lost. The record  *)
(*     lifecycle model checks the in-doubt cases.                          *)
(*   - A failed transaction does not replay. A replay is a new            *)
(*     transaction with the same plan.                                     *)
(*   - Locks are taken in key order, so the model has no wound-wait. The  *)
(*     backup wounds a pending holder that it meets in the copy.           *)
(*   - A leaf coordinator round is one CAS, so a mark that shares the     *)
(*     round of writers is one more atomic change of the leaf.             *)
(*   - Each writer runs on its own database instance, so it has its own   *)
(*     participant. The wound of a participant is the close of the list.   *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Scenario,             \* The plans of the transactions, see Plan.
    \* Each flag turns on one rule of the instant. A mutant config turns one off.
    FixCheckAfterLocks,     \* A locked writer reads the backup status after all its locks.
    FixNoDirectBeforeInstant, \* A direct commit on a marked leaf before the instant takes the locked commit.
    FixKeepBody,            \* The first change of a marked leaf after the instant keeps the instant body.
    FixBodySequence,        \* The path of an instant body has the sequence of the revision that it holds.
    FixAwaitParticipants,   \* The instant waits until each participant acknowledged.
    FixAckAfterCas,         \* A participant acknowledges only when no CAS of it can still land.
    FixCloseJoin,           \* No participant joins after the backup closed the list.
    FixRemark,              \* The backup marks again when a participant does not acknowledge.
    FixLockedPermit,        \* A locked commit on a marked leaf before the instant needs a participant.
    FixAwaitHolders,        \* The instant waits for each writer that a mark found.
    MaxAttempts             \* The instant identities that the backup tries.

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
\* "reader": two independent locked writers, and R reads both. If R sees W and not
\* T, the order is W -> R -> T.
\* "mixed": two locked writers and a direct one on the same leaf.
\* "pair": one locked writer and a direct one on the same leaf. It is small, for
\* the check of BackupView.tla.
Plans ==
    CASE Scenario = "chain" ->
            [x |-> P("locked", {}, {"k2"}),
             u |-> P("ro", {"k1", "k2"}, {}),
             t |-> P("direct", {"k1"}, {"k1"})]
      [] Scenario = "anti" ->
            [u |-> P("locked", {"k1"}, {"k2"}),
             t |-> P("locked", {}, {"k1"}),
             v |-> P("ro", {"k1", "k2"}, {})]
      [] Scenario = "reader" ->
            [w |-> P("locked", {}, {"k2"}),
             r |-> P("ro", {"k1", "k2"}, {}),
             t |-> P("locked", {}, {"k1"})]
      [] Scenario = "mixed" ->
            [a |-> P("locked", {"k1"}, {"k3"}),
             b |-> P("direct", {"k1", "k3"}, {"k1"}),
             c |-> P("locked", {"k3"}, {"k2"})]
      [] Scenario = "pair" ->
            [a |-> P("locked", {"k1"}, {"k3"}),
             b |-> P("direct", {"k1", "k3"}, {"k1"})]

Txs == DOMAIN Plans
KeysOfTx(t) == Plans[t].reads \cup Plans[t].writes
LeavesOfTx(t) == {LeafOf(k) : k \in KeysOfTx(t)}

VARIABLES
    bstat,      \* The status of the instant identity: "pending" or "committed".
    marked,     \* The leaves with the mark of the backup.
    seq,        \* The sequence of the current revision of each leaf. Each CAS adds one.
    loaded,     \* The revision of each leaf that each writer loaded: [seq, body], seq 0 for none.
    bodies,     \* The instant body objects: [leaf, seq, body]. A seq of 0 is a path without one.
    markSeq,    \* The sequence of the instant body that the mark of each leaf names, or 0.
    view,       \* The revision of each leaf that each writer created an instant body from, or 0.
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
    joinable,   \* Participants can join the instant identity.
    found,      \* The writers that held a lock on a leaf when its mark landed.
    part,       \* The participant of each writer: "none", "open", "closing", or "acked".
    sent,       \* The sequence that the CAS in flight of each direct transaction expects, or 0.
    attempt,    \* The number of the instant identity.
    after,      \* Ghost: the transactions that finished before each one started.
    hist        \* Ghost: the serialization order, by commit point.

vars == <<bstat, marked, seq, loaded, bodies, markSeq, view, copied, cur, wl, rl,
          pc, kind, rec, side, obs, readVer, toLock, wb, sawMark, joinable, found, part, sent, attempt,
          after, hist>>

\* The variables of participants, which most actions leave unchanged.
pvars == <<joinable, found, part, sent, attempt>>

\* The variables of instant bodies, which most actions leave unchanged.
bodyVars == <<loaded, bodies, markSeq, view>>

Writers == Txs \cup {INIT}
BodyOf(c, w, l) == [k \in KeysOf(l) |-> [cur |-> c[k], wl |-> w[k]]]
Body(l) == BodyOf(cur, wl, l)
\* Each CAS on leaf l adds a revision.
Changed(ls) == [l \in Leaves |-> IF l \in ls THEN seq[l] + 1 ELSE seq[l]]
\* The sequence part of the path of an instant body of revision s.
PathSeq(s) == IF FixBodySequence THEN s ELSE 0

Init ==
    /\ bstat = "pending"
    /\ marked = {}
    /\ seq = [l \in Leaves |-> 1]
    /\ loaded = [t \in Txs |-> [l \in Leaves |-> [seq |-> 0, body |-> NONE]]]
    /\ bodies = {}
    /\ markSeq = [l \in Leaves |-> 0]
    /\ view = [t \in Txs |-> [l \in Leaves |-> 0]]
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
    /\ joinable = TRUE
    /\ found = {}
    /\ part = [t \in Txs |-> "none"]
    /\ sent = [t \in Txs |-> 0]
    /\ attempt = 1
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
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, kind, rec, side,
                   obs, readVer, toLock, wb, sawMark, hist, pvars>>

\* The value of a key that a reader sees: a committed holder gives its value,
\* and a pending one does not change the current value.
Seen(k) == IF wl[k] \in Txs /\ rec[wl[k]] = "committed" THEN wl[k] ELSE cur[k]

Read(t, k) ==
    /\ pc[t] = "body"
    /\ k \in Plans[t].reads
    /\ readVer[t][k] = NONE
    /\ readVer' = [readVer EXCEPT ![t][k] = Seen(k)]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, pc, kind, rec,
                   side, obs, toLock, wb, sawMark, after, hist, pvars>>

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
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, kind, obs, readVer,
                   wb, sawMark, after, hist, pvars>>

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
         /\ seq' = Changed({LeafOf(k)})
    /\ toLock' = [toLock EXCEPT ![t] = Tail(@)]
    /\ UNCHANGED <<bstat, marked, bodyVars, copied, cur, pc, kind, rec, side, obs,
                   readVer, wb, after, hist, pvars>>

\* The backup side, after the last lock. A transaction that locked no marked
\* leaf took each lock before the marks, so the backup waits for it. On a marked
\* leaf, it waits for its participant or for the instant.
Check(t) ==
    /\ pc[t] = "lock"
    /\ rec[t] = "pending"
    /\ toLock[t] = <<>>
    /\ sawMark[t] /\ FixLockedPermit => part[t] = "open" \/ bstat = "committed"
    /\ side' = IF FixCheckAfterLocks
               THEN [side EXCEPT ![t] =
                       IF sawMark[t] /\ bstat = "committed" THEN "post" ELSE "pre"]
               ELSE side
    /\ pc' = [pc EXCEPT ![t] = "commit"]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, kind, rec, obs,
                   readVer, toLock, wb, sawMark, after, hist, pvars>>

\* The committed record of t can still land under a permit of its participant.
PermitHeld(t) ==
    /\ kind[t] = "locked"
    /\ pc[t] = "commit"
    /\ rec[t] = "pending"
    /\ sawMark[t]
    /\ side[t] = "pre"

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
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, kind, side, obs,
                   readVer, toLock, sawMark, after, pvars>>

\* A wounded transaction stops and releases its locks.
Stop(t) ==
    /\ pc[t] \in {"lock", "commit"}
    /\ rec[t] = "aborted"
    /\ pc' = [pc EXCEPT ![t] = "release"]
    /\ wb' = [wb EXCEPT ![t] = LeavesOfTx(t)]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, kind, rec, side,
                   obs, readVer, toLock, sawMark, after, hist, pvars>>

\* The first change of a value on a marked leaf keeps the instant body if its
\* instance knows that the instant committed.
NeedsBody(l, changes, knows) ==
    FixKeepBody /\ changes /\ knows /\ l \in marked /\ markSeq[l] = 0

\* The CAS of a change that keeps the instant body expects the revision of
\* that body, and puts its sequence on the mark. A CAS that expects another
\* revision fails, and its writer creates a body from a newer view first.
KeepBody(t, l, needs) ==
    /\ needs => view[t][l] = seq[l]
    /\ markSeq' = IF needs THEN [markSeq EXCEPT ![l] = view[t][l]] ELSE markSeq

\* The instance of a locked writer knows that the instant committed: the
\* writer is after the instant, or the instance read the status since.
KnowsInstant(t) == side[t] = "post" \/ bstat = "committed"

DirectLeaf(t) == CHOOSE l \in LeavesOfTx(t) : TRUE

\* A writer of leaf l loads it, into its cache, at any time after the mark. A
\* load before the mark shows no mark, so the writer keeps no body from it.
Load(t, l) ==
    /\ pc[t] \notin {"idle", "done", "failed"}
    /\ Plans[t].writes \cap KeysOf(l) # {}
    /\ l \in marked
    /\ loaded[t][l].seq # seq[l]
    /\ loaded' = [loaded EXCEPT ![t][l] = [seq |-> seq[l], body |-> Body(l)]]
    /\ UNCHANGED <<bstat, marked, seq, bodies, markSeq, view, copied, cur, wl, rl,
                   pc, kind, rec, side, obs, readVer, toLock, wb, sawMark, after, hist, pvars>>

\* Before its CAS, a writer that keeps the instant body of leaf l creates it,
\* if absent, from the revision of l that it loaded, which can be stale.
CreateBody(t, l) ==
    /\ \/ /\ pc[t] = "wb"
          /\ l \in wb[t]
          /\ NeedsBody(l, Plans[t].writes \cap KeysOf(l) # {}, KnowsInstant(t))
       \/ /\ pc[t] = "direct"
          /\ l = DirectLeaf(t)
          /\ NeedsBody(l, Plans[t].writes # {}, obs[t] = "committed")
    /\ LET v == loaded[t][l] IN
         /\ v.seq # 0
         /\ view[t][l] # v.seq
         /\ bodies' = IF \E b \in bodies : b.leaf = l /\ b.seq = PathSeq(v.seq)
                      THEN bodies
                      ELSE bodies \cup {[leaf |-> l, seq |-> PathSeq(v.seq), body |-> v.body]}
         /\ view' = [view EXCEPT ![t][l] = v.seq]
    /\ UNCHANGED <<bstat, marked, seq, loaded, markSeq, copied, cur, wl, rl, pc,
                   kind, rec, side, obs, readVer, toLock, wb, sawMark, after, hist, pvars>>

\* One write-back CAS on leaf l: it applies the writes and releases the locks.
\* A writer before the instant also keeps the instant body if its instance
\* learned of the instant, from another read of the status.
WriteBack(t, l) ==
    /\ pc[t] \in {"wb", "release"}
    /\ l \in wb[t]
    /\ \E learned \in BOOLEAN :
       LET ws == IF pc[t] = "wb" THEN Plans[t].writes \cap KeysOf(l) ELSE {}
           knows == side[t] = "post" \/ (learned /\ bstat = "committed") IN
         /\ KeepBody(t, l, NeedsBody(l, ws # {}, knows))
         /\ cur' = [k \in Keys |-> IF k \in ws THEN t ELSE cur[k]]
    /\ wl' = [k \in Keys |-> IF k \in KeysOf(l) /\ wl[k] = t THEN NONE ELSE wl[k]]
    /\ rl' = [k \in Keys |-> IF k \in KeysOf(l) THEN rl[k] \ {t} ELSE rl[k]]
    /\ seq' = Changed({l})
    /\ wb' = [wb EXCEPT ![t] = @ \ {l}]
    /\ pc' = IF wb[t] = {l} THEN [pc EXCEPT ![t] = "done"] ELSE pc
    /\ UNCHANGED <<bstat, marked, loaded, bodies, view, copied, kind, rec, side, obs,
                   readVer, toLock, sawMark, after, hist, pvars>>

-----------------------------------------------------------------------------
(* The direct commit.                                                       *)

\* A fresh read of the backup status, at any time before the CAS.
Observe(t) ==
    /\ pc[t] = "direct"
    /\ obs' = [obs EXCEPT ![t] = bstat]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, pc, kind, rec, side,
                   readVer, toLock, wb, sawMark, after, hist, pvars>>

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
              /\ UNCHANGED <<seq, markSeq, cur, side, hist>>
         ELSE /\ side' = [side EXCEPT ![t] =
                            IF l \in marked /\ obs[t] = "committed" THEN "post" ELSE "pre"]
              /\ KeepBody(t, l, NeedsBody(l, Plans[t].writes # {}, obs[t] = "committed"))
              /\ cur' = [k \in Keys |-> IF k \in Plans[t].writes THEN t ELSE cur[k]]
              /\ seq' = Changed({l})
              /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "done"]
              /\ UNCHANGED <<kind, rec, toLock>>
    /\ UNCHANGED <<bstat, marked, loaded, bodies, view, copied, wl, rl, obs,
                   readVer, wb, sawMark, after, pvars>>

-----------------------------------------------------------------------------
(* The backup participants.                                                 *)

\* What no action of a participant changes.
partRest == <<bstat, bodyVars, copied, wl, rl, kind, obs, readVer, toLock, wb, after>>

\* The CAS in flight of t can still land. Each change of the leaf fences it.
InFlight(t) == sent[t] # 0 /\ sent[t] = seq[DirectLeaf(t)]

\* The writer t locked a marked leaf and waits for its participant.
WaitsForPart(t) == pc[t] = "lock" /\ toLock[t] = <<>> /\ sawMark[t]

\* The instance of t met a mark, and adds its participant to the registry. It
\* does not check the status of the instant identity in the same step, so only
\* the closed list stops it.
Join(t) ==
    /\ pc[t] = "direct" \/ (WaitsForPart(t) /\ FixLockedPermit)
    /\ part[t] = "none"
    /\ marked # {}
    /\ joinable \/ ~FixCloseJoin
    /\ part' = [part EXCEPT ![t] = "open"]
    /\ UNCHANGED <<partRest, marked, seq, cur, pc, side, sawMark, hist, joinable, found, rec, sent, attempt>>

\* The instance sends the CAS of a direct commit on a marked leaf.
Send(t) ==
    LET l == DirectLeaf(t) IN
    /\ pc[t] = "direct"
    /\ part[t] = "open"
    /\ l \in marked
    /\ obs[t] # "committed"
    /\ \A k \in KeysOf(l) : wl[k] = NONE /\ rl[k] = {}
    /\ Valid(t)
    /\ sent' = [sent EXCEPT ![t] = seq[l]]
    /\ pc' = [pc EXCEPT ![t] = "sent"]
    /\ UNCHANGED <<partRest, marked, seq, cur, side, sawMark, hist, joinable, found, rec, part, attempt>>

\* The CAS lands. The instance did not know of the instant, so it keeps no
\* instant body.
Land(t) ==
    /\ pc[t] = "sent"
    /\ InFlight(t)
    /\ side' = [side EXCEPT ![t] = "pre"]
    /\ cur' = [k \in Keys |-> IF k \in Plans[t].writes THEN t ELSE cur[k]]
    /\ seq' = Changed({DirectLeaf(t)})
    /\ hist' = Append(hist, t)
    /\ sent' = [sent EXCEPT ![t] = 0]
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<partRest, marked, sawMark, joinable, found, rec, part, attempt>>

Lose(t) ==
    /\ pc[t] = "sent"
    /\ ~InFlight(t)
    /\ sent' = [sent EXCEPT ![t] = 0]
    /\ pc' = [pc EXCEPT ![t] = "direct"]
    /\ UNCHANGED <<partRest, marked, seq, cur, side, sawMark, hist, joinable, found, rec, part, attempt>>

\* The backup closes the list of participants after its last mark, and after the
\* writers that its marks found.
Close ==
    /\ bstat = "pending"
    /\ marked = Leaves
    /\ FixAwaitHolders => \A t \in found : rec[t] # "pending"
    /\ joinable
    /\ joinable' = FALSE
    /\ UNCHANGED <<partRest, marked, seq, cur, pc, side, sawMark, hist, found, rec, part, sent, attempt>>

\* A participant that stops fences a commit whose caller is gone: it rewrites the
\* leaf of a CAS, or wounds a locked commit.
Fence(t) ==
    /\ ~joinable
    /\ part[t] = "open"
    /\ InFlight(t) \/ PermitHeld(t)
    /\ part' = [part EXCEPT ![t] = "closing"]
    /\ seq' = IF InFlight(t) THEN Changed({DirectLeaf(t)}) ELSE seq
    /\ rec' = IF PermitHeld(t) THEN [rec EXCEPT ![t] = "aborted"] ELSE rec
    /\ UNCHANGED <<partRest, marked, cur, pc, side, sawMark, hist, joinable, found, sent, attempt>>

Ack(t) ==
    /\ ~joinable
    /\ part[t] \in {"open", "closing"}
    /\ FixAckAfterCas => ~InFlight(t) /\ ~PermitHeld(t)
    /\ part' = [part EXCEPT ![t] = "acked"]
    /\ UNCHANGED <<partRest, marked, seq, cur, pc, side, sawMark, hist, joinable, found, rec, sent, attempt>>

\* A participant does not acknowledge, for example because its instance
\* stopped. The backup tries a new instant identity. The marks of the old one
\* have no effect, and a commit in flight stays in flight. Each instance can
\* join the new identity, also one that was only slow.
Again ==
    /\ bstat = "pending"
    /\ ~joinable
    /\ attempt < MaxAttempts
    /\ \E t \in Txs : part[t] \in {"open", "closing"}
    /\ attempt' = attempt + 1
    /\ joinable' = TRUE
    /\ found' = {}
    /\ marked' = IF FixRemark THEN {} ELSE marked
    /\ sawMark' = IF FixRemark THEN [t \in Txs |-> FALSE] ELSE sawMark
    /\ part' = [t \in Txs |-> "none"]
    /\ UNCHANGED <<partRest, seq, cur, pc, side, hist, rec, sent>>

-----------------------------------------------------------------------------
(* The read-only transaction.                                               *)

\* Every read value is still current. A pending holder does not matter.
Validate(t) ==
    /\ pc[t] = "validate"
    /\ IF \A k \in Plans[t].reads : readVer[t][k] = Seen(k)
         THEN /\ hist' = Append(hist, t)
              /\ pc' = [pc EXCEPT ![t] = "done"]
         ELSE /\ hist' = hist
              /\ pc' = [pc EXCEPT ![t] = "failed"]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, kind, rec, side,
                   obs, readVer, toLock, wb, sawMark, after, pvars>>

-----------------------------------------------------------------------------
(* The backup.                                                              *)

\* A mark changes no value and wounds nobody. It is a CAS, in a round of the
\* leaf coordinator, so it adds a revision of the leaf.
Mark(l) ==
    /\ bstat = "pending"
    /\ l \notin marked
    /\ marked' = marked \cup {l}
    /\ seq' = Changed({l})
    /\ found' = found \cup {t \in Txs : \E k \in KeysOf(l) : wl[k] = t}
    /\ UNCHANGED <<bstat, bodyVars, copied, cur, wl, rl, pc, kind, rec, side, obs,
                   readVer, toLock, wb, sawMark, after, hist, joinable, part, sent, attempt>>

Instant ==
    /\ bstat = "pending"
    /\ marked = Leaves
    /\ ~joinable
    /\ FixAwaitParticipants => \A t \in Txs : part[t] \notin {"open", "closing"}
    /\ bstat' = "committed"
    /\ UNCHANGED <<marked, seq, bodyVars, copied, cur, wl, rl, pc, kind, rec, side, obs,
                   readVer, toLock, wb, sawMark, after, hist, pvars>>

\* The copy wounds a pending holder of a write lock, and a mark wounds a holder
\* whose lease expired.
Wound(t) ==
    /\ rec[t] = "pending"
    /\ \/ bstat = "committed" /\ \E k \in Keys : wl[k] = t
       \/ bstat = "pending" /\ t \in found
    /\ rec' = [rec EXCEPT ![t] = "aborted"]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, copied, cur, wl, rl, pc, kind, side, obs,
                   readVer, toLock, wb, sawMark, after, hist, pvars>>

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
    /\ LET b == IF markSeq[l] # 0
                THEN (CHOOSE o \in bodies : o.leaf = l /\ o.seq = PathSeq(markSeq[l])).body
                ELSE Body(l) IN
         /\ \A k \in KeysOf(l) : IF b[k].wl \in Txs THEN rec[b[k].wl] # "pending" ELSE TRUE
         /\ copied' = [k \in Keys |-> IF k \in KeysOf(l) THEN ValueIn(b, k) ELSE copied[k]]
    /\ UNCHANGED <<bstat, marked, seq, bodyVars, cur, wl, rl, pc, kind, rec, side, obs,
                   readVer, toLock, wb, sawMark, after, hist, pvars>>

-----------------------------------------------------------------------------

Next ==
    \/ \E t \in Txs :
         \/ Start(t) \/ BodyDone(t) \/ Lock(t) \/ Check(t) \/ Commit(t)
         \/ Stop(t) \/ Observe(t) \/ Direct(t) \/ Validate(t) \/ Wound(t)
         \/ Join(t) \/ Send(t) \/ Land(t) \/ Lose(t) \/ Fence(t) \/ Ack(t)
         \/ \E k \in Keys : Read(t, k)
         \/ \E l \in Leaves : WriteBack(t, l) \/ Load(t, l) \/ CreateBody(t, l)
    \/ \E l \in Leaves : Mark(l) \/ Copy(l)
    \/ Instant \/ Close \/ Again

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
NoInstantBody == \A l \in Leaves : markSeq[l] = 0
\* Each instant body of a leaf whose mark names a body is that body.
NoStaleBody ==
    \A b \in bodies : markSeq[b.leaf] # 0 => b.seq = PathSeq(markSeq[b.leaf])
NoPostWriter == PostWriters = {}
\* A direct commit lands on a marked leaf, and its participant acknowledges.
NoParticipantCommit ==
    \A t \in Txs : ~(part[t] = "acked" /\ side[t] = "pre" /\ pc[t] = "done"
                       /\ kind[t] = "direct" /\ bstat = "pending")
\* A locked commit lands before the instant with a permit.
NoLockedPermit ==
    \A t \in Txs : ~(rec[t] = "committed" /\ part[t] = "acked" /\ bstat = "pending")
\* The backup waits for a writer that a mark found.
NoFoundWriter == \A t \in Txs : ~(t \in found /\ rec[t] = "pending" /\ marked = Leaves)
\* The instant comes while a CAS from an earlier instant identity did not get a reply.
NoLateCas == \A t \in Txs : ~(part[t] = "none" /\ sent[t] # 0 /\ bstat = "committed")
\* A commit lands with a permit of the second attempt.
NoSecondPermit ==
    \A t \in Txs : ~(attempt = 2 /\ rec[t] = "committed" /\ part[t] = "acked" /\ bstat = "pending")

TypeOK ==
    /\ bstat \in {"pending", "committed"}
    /\ marked \subseteq Leaves
    /\ \A t \in Txs : side[t] \in {NONE, "pre", "post"}
    /\ joinable \in BOOLEAN
    /\ found \subseteq Txs
    /\ attempt \in 1..MaxAttempts
    /\ \A t \in Txs : part[t] \in {"none", "open", "closing", "acked"}
    /\ \A t \in Txs : (sent[t] # 0) = (pc[t] = "sent")
    /\ \A l \in Leaves : seq[l] \in Nat /\ markSeq[l] \in 0..seq[l]
    /\ \A t \in Txs, l \in Leaves :
         /\ loaded[t][l].seq \in 0..seq[l]
         /\ view[t][l] \in 0..seq[l]
    /\ \A b \in bodies :
         /\ b.leaf \in Leaves
         /\ b.seq \in 0..seq[b.leaf]
         /\ DOMAIN b.body = KeysOf(b.leaf)

=============================================================================
