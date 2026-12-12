--------------------------- MODULE RecordLifecycle ---------------------------
(***************************************************************************)
(* The lifecycle of a transaction record, and the claims that it lists.   *)
(*                                                                         *)
(* A key identity takes key locks and the membership lock on one leaf,    *)
(* creates its pending record lazily, commits, and writes back. A claim   *)
(* identity is a structural worker: it writes its pending record with the *)
(* gate in its manifest, takes the structural gate of one node, releases  *)
(* it, and commits. Peers wound, blind-wound, help forward, and remove    *)
(* holders. GC deletes final records. See docs/guides/formal-model.md for  *)
(* the scope, the bounds, and the map from each action to the code.       *)
(*                                                                         *)
(* Fault model:                                                            *)
(*   - Each mutation is a message. It lands at any later step, or never.  *)
(*   - A sender can stop waiting at any time and take the result as in    *)
(*     doubt, also after the mutation landed (lost reply).                 *)
(*   - There is no clock. A lease expiry and the missing-record grace can *)
(*     happen at any step, and GC can run at any step (ADR-079).          *)
(*   - A conditional mutation applies only if the object is equal to the  *)
(*     expected value when it lands. A revision depends only on the       *)
(*     content, as on S3 (ADR-043).                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    KeyTx,                 \* The identities that lock keys of the leaf.
    ClaimTx,               \* The identities that take the gate of the node.
    MaxMsgs,               \* The bound on the mutations that the run sends.
    LockStages,            \* 1: one lock CAS. 2: the lock of LKey is a second member.
    LocalPreempt,          \* An older transaction on the owner's instance can wound the identity.
    \* Each flag turns on the fix of a bug. A mutant config turns one off.
    FixBlindReadBack,      \* #172: a blind wound after a seen pending record is a reclaimed commit.
    FixNodeSeq,            \* #172, ADR-105: a leaf state never repeats, and a round fences an in-doubt CAS.
    FixInDoubtUnresolved,  \* #172, ADR-105: a lock CAS still in doubt keeps the owner operation unresolved.
    FixPendingCreateGuard, \* ADR-111: an owner does not commit while a pending create can land.
    FixNoStageForFinal,    \* #196: a round stages no holder of an identity that the instance knows as final.
    FixOpBeforeClaim,      \* #196: a worker opens its owner operation before its claim CAS.
    FixClaimSeq,           \* #177, ADR-106/117: a node state never repeats, and a convergence fences an in-doubt CAS.
    FixGateFence,          \* #197, ADR-117: an in-doubt gate CAS can still land, and it keeps the worker pinned.
    FixGateListed,         \* #197, ADR-117: the record of a worker lists its gate.
    Reads,                 \* The number of point reads of WKey by a reader on another instance.
    Helper,                \* A directory locker on another instance helps a committed claim holder.
    MaxOthers,             \* The number of other identities that write WKey.
    FixNoValueRule,        \* #172, ADR-104: a blind wound or a reclaimed commit drops a holder only from a newer observation.
    FixFinalRecordReclaimed, \* #172: a known commit with a record of another status is reclaimed.
    FixResolveAgain,       \* #173: a read resolves again after each writer that it finds reclaimed.
    FixHelpReclaimed       \* #177: a blind wound of a holder known as committed is reclaimed.

ASSUME LockStages \in {1, 2}
ASSUME MaxOthers \in {1, 2}
ASSUME Reads \in Nat

Tx == KeyTx \cup ClaimTx

\* The keys of the leaf. A key identity creates WKey and overwrites LKey. The
\* create takes the membership lock Mem of the leaf (ADR-077).
WKey == "kw"
LKey == "kl"
Mem == "mem"
Keys == {WKey, LKey}
Slots == Keys \cup {Mem}
WriteKeys == {WKey}

\* The lock slots of each lock member of a key identity.
StageSlots(n) ==
    IF LockStages = 1 THEN Slots
    ELSE IF n = 1 THEN {WKey, Mem} ELSE {LKey}

\* Other committed identities that write WKey, in this order. GC deletes the
\* record of each one that no leaf names.
OtherIds == IF MaxOthers = 1 THEN <<"u1">> ELSE <<"u1", "u2">>
Others == {OtherIds[i] : i \in 1..MaxOthers}
NoWriter == "none"

-----------------------------------------------------------------------------
(* Stored values. A record holds its status and its recovery manifest.     *)

Gate == "gate"
Manifest(t) ==
    IF t \in KeyTx THEN Slots
    ELSE IF FixGateListed THEN {Gate} ELSE {}
Writes(t) == IF t \in KeyTx THEN WriteKeys ELSE {}

Rec(st, locks, writes) == [st |-> st, locks |-> locks, writes |-> writes]
Missing == Rec("Missing", {}, {})
PendingRec(t) == Rec("Pending", Manifest(t), {})
CommittedRec(t) == Rec("Committed", Manifest(t), Writes(t))
AbortedRec(t) == Rec("Aborted", Manifest(t), {})
\* A wound holds no manifest (ADR-095).
WoundRec(st) == Rec(st, {}, {})

FinalStatuses == {"Committed", "Aborted", "Wounded", "BlindWounded"}
AbortSide == {"Aborted", "Wounded", "BlindWounded"}

InitLeaf == [lk |-> [s \in Slots |-> {}], wr |-> [k \in Keys |-> NoWriter], seq |-> 0]
InitNode == [gate |-> {}, seq |-> 0]
\* No observation.
NoObs == [none |-> TRUE]

\* Each replace of a leaf gives it a new node sequence (ADR-105). Without the
\* fix, a leaf holds no sequence, and an earlier state can come back.
Bump(l) == IF FixNodeSeq THEN [l EXCEPT !.seq = @ + 1] ELSE l
\* The same for the node of the gate (ADR-117).
ClaimBump(n) == IF FixClaimSeq THEN [n EXCEPT !.seq = @ + 1] ELSE n

AddLocks(l, t, ss) ==
    [l EXCEPT !.lk = [s \in Slots |-> IF s \in ss THEN l.lk[s] \cup {t} ELSE l.lk[s]]]
RemoveLocks(l, t, ss) ==
    [l EXCEPT !.lk = [s \in Slots |-> IF s \in ss THEN l.lk[s] \ {t} ELSE l.lk[s]]]
\* A write-back replaces each lock of t on a key that it wrote with t as the
\* writer, and releases its other locks, in one CAS.
WriteBack(l, t, writes) ==
    [lk |-> [s \in Slots |-> l.lk[s] \ {t}],
     wr |-> [k \in Keys |-> IF k \in writes /\ t \in l.lk[k] THEN t ELSE l.wr[k]],
     seq |-> l.seq]
\* A help-forward resolves one key of a committed holder.
HelpForward(l, t, k, writes) ==
    [l EXCEPT !.lk[k] = @ \ {t}, !.wr[k] = IF k \in writes THEN t ELSE @]
Holds(l, t, ss) == \A s \in ss : t \in l.lk[s]
Names(l, t) == \E s \in Slots : t \in l.lk[s]

AddGate(n, t) == [n EXCEPT !.gate = @ \cup {t}]
RemoveGate(n, t) == [n EXCEPT !.gate = @ \ {t}]

-----------------------------------------------------------------------------
VARIABLES
    leaf,   \* The stored leaf.
    node,   \* The stored node that holds the structural gate.
    rec,    \* rec[t]: the stored record of t.
    msgs,   \* The mutations in flight, as a bag: msgs[m] copies of m.
    budget, \* The number of mutations that the run can still send.
    own,    \* own[t]: the owner state of t on its database instance.
    ref,    \* ref[t]: the lease refresher of t.
    pre,    \* pre[t]: a local preemption of t (preempt_tx).
    peer,   \* A writer on another database instance.
    gc,     \* The GC of any database instance.
    hist,   \* hist[t]: history variables, for the invariants only.
    env,    \* The other writers of WKey, and which of their records exist.
    rd,     \* A reader on another instance, with its leaf cache and its final-status cache.
    hp      \* A directory locker on another instance that helps a claim holder.

vars == <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, rd, hp>>

\* The sender of a mutation. A sender waits for at most one mutation. When it
\* stops waiting, its mutation becomes an orphan, which can still land.
OwnTag(t) == <<"own", t>>
RefTag(t) == <<"ref", t>>
PreTag(t) == <<"pre", t>>
GcTag == <<"gc">>
Orphan == <<"orphan">>

InitOwner ==
    [pc |-> "init",
     rep |-> "none",
     stage |-> 1,               \* The lock member that the owner sends.
     leaf |-> InitLeaf,         \* The cached leaf observation.
     node |-> InitNode,         \* The cached node observation.
     exp |-> NoObs,             \* The object that the last claim CAS expected.
     inDoubt |-> NoObs,         \* The object that an in-doubt CAS expected.
     admission |-> "open",      \* OwnerAdmission
     guarded |-> FALSE,         \* An owner operation was opened (OwnerOperations::Guarded).
     active |-> FALSE,          \* An owner operation is active.
     unresolved |-> FALSE,      \* An owner operation ended unresolved.
     mayLand |-> FALSE,         \* The claim of a worker can still land.
     pendObs |-> FALSE,         \* The owner saw its own pending record.
     commitWrite |-> "NotStarted",
     commitCreate |-> FALSE,    \* The last commit write was a create.
     sawPending |-> FALSE,      \* CommitAttempts::saw_pending
     createMayLand |-> FALSE,   \* CommitAttempts::create_may_land
     writeMayLand |-> FALSE,    \* CommitAttempts::write_may_land
     commitCreateMayLand |-> FALSE, \* OwnerLifecycle::commit_create_may_land
     recSt |-> "Other",         \* OwnerRecordState
     knownFinal |-> FALSE,      \* The instance knows an abort-side status.
     trans |-> "none",
     outcome |-> "none"]

InitRd ==
    [pc |-> "idle",
     reads |-> Reads,           \* The reads that the reader can still start.
     req |-> "any",             \* The requirement of the next load: any cached leaf, or fresh.
     snap |-> InitLeaf,         \* The leaf that the read loaded.
     afterNva |-> FALSE,        \* The load reaches the no-value requirement.
     cache |-> InitLeaf,        \* The cached leaf of the instance.
     cacheAfterNva |-> FALSE,   \* The cached leaf reaches the no-value requirement.
     fst |-> "none",            \* The final-status cache entry of the identity.
     nva |-> FALSE,             \* The entry has a no-value requirement.
     misses |-> 0,              \* The read found a reclaimed writer at least once.
     w |-> NoWriter,            \* The effective writer of the loaded entry.
     v |-> NoWriter,            \* The value that the read returns, as the identity that wrote it.
     lw |-> NoWriter,           \* The writer that the read reports for validation.
     dropped |-> FALSE]         \* The read dropped a committed holder of WKey.

InitHp == [pc |-> "idle", known |-> FALSE, node |-> InitNode]

InitRef == [pc |-> "off", rep |-> "none", creates |-> 0, stop |-> FALSE]
InitPre == [pc |-> "idle", rep |-> "none", trans |-> "none", new |-> Missing]

Init ==
    /\ leaf = InitLeaf
    /\ node = InitNode
    /\ rec = [t \in Tx |-> Missing]
    /\ msgs = [m \in {} |-> 0]
    /\ budget = MaxMsgs
    /\ own = [t \in Tx |-> InitOwner]
    /\ ref = [t \in Tx |-> InitRef]
    /\ pre = [t \in Tx |-> InitPre]
    /\ peer = [pc |-> "idle", leaf |-> InitLeaf, node |-> InitNode]
    /\ gc = [pc |-> "idle", t |-> CHOOSE t \in Tx : TRUE, obs |-> Missing, rep |-> "none"]
    /\ hist = [t \in Tx |-> [written |-> FALSE, committed |-> FALSE,
                             abortSide |-> FALSE, final |-> FALSE,
                             pendingAfterFinal |-> FALSE,
                             pendingAfterCommit |-> FALSE]]
    /\ env = [n |-> 0, live |-> {}]
    /\ rd = InitRd
    /\ hp = InitHp

Cur(obj) ==
    CASE obj = "leaf" -> leaf
      [] obj = "node" -> node
      [] OTHER -> rec[obj]

\* A bag keeps two equal mutations in flight as two copies.
BagAdd(b, m) == IF m \in DOMAIN b THEN [b EXCEPT ![m] = @ + 1] ELSE b @@ (m :> 1)
BagRemove(b, m) ==
    IF b[m] = 1 THEN [x \in DOMAIN b \ {m} |-> b[x]] ELSE [b EXCEPT ![m] = @ - 1]

\* The sender from sends a mutation of obj that expects exp and writes new.
Send(from, obj, exp, new) ==
    /\ budget > 0
    /\ msgs' = BagAdd(msgs, [from |-> from, obj |-> obj, exp |-> exp, new |-> new])
    /\ budget' = budget - 1

\* The sender stops waiting. The result is in doubt. A sender has at most one
\* mutation in flight under its own tag.
StopWaiting(from) ==
    msgs' = IF \E m \in DOMAIN msgs : m.from = from
            THEN LET m == CHOOSE x \in DOMAIN msgs : x.from = from
                 IN BagAdd(BagRemove(msgs, m), [m EXCEPT !.from = Orphan])
            ELSE msgs

-----------------------------------------------------------------------------
(* Backend *)

\* A mutation lands. Its sender gets the result, unless it stopped waiting.
Land(m) ==
    LET ok == Cur(m.obj) = m.exp
        rep == IF ok THEN "ok" ELSE "rej"
        isRec == m.obj \notin {"leaf", "node"}
    IN
    /\ msgs' = BagRemove(msgs, m)
    /\ leaf' = IF ok /\ m.obj = "leaf" THEN m.new ELSE leaf
    /\ node' = IF ok /\ m.obj = "node" THEN m.new ELSE node
    /\ IF ok /\ isRec
       THEN /\ rec' = [rec EXCEPT ![m.obj] = m.new]
            /\ hist' = [hist EXCEPT ![m.obj] =
                 [written |-> @.written \/ m.new.st # "Missing",
                  committed |-> @.committed \/ m.new.st = "Committed",
                  abortSide |-> @.abortSide \/ m.new.st \in {"Aborted", "Wounded"},
                  final |-> @.final \/ m.new.st \in FinalStatuses,
                  pendingAfterFinal |-> @.pendingAfterFinal \/
                                        (m.new.st = "Pending" /\ @.final),
                  pendingAfterCommit |-> @.pendingAfterCommit \/
                                         (m.new.st = "Pending" /\ @.committed)]]
       ELSE UNCHANGED <<rec, hist>>
    /\ own' = [t \in Tx |-> IF m.from = OwnTag(t) THEN [own[t] EXCEPT !.rep = rep] ELSE own[t]]
    /\ ref' = [t \in Tx |-> IF m.from = RefTag(t) THEN [ref[t] EXCEPT !.rep = rep] ELSE ref[t]]
    /\ pre' = [t \in Tx |-> IF m.from = PreTag(t) THEN [pre[t] EXCEPT !.rep = rep] ELSE pre[t]]
    /\ gc' = IF m.from = GcTag THEN [gc EXCEPT !.rep = rep] ELSE gc
    /\ UNCHANGED <<budget, peer, env, rd, hp>>

\* A mutation never lands.
Drop(m) ==
    /\ msgs' = BagRemove(msgs, m)
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, gc, hist, env, rd, hp>>

-----------------------------------------------------------------------------
(* The owner lifecycle: OwnerLifecycle in glassdb-trans/src/monitor.rs.    *)

SetOwn(t, o) == own' = [own EXCEPT ![t] = o]

\* record_durable_observation: the instance keeps the abort-side status that
\* it wrote or saw (known_final_status), and the owner keeps a wound.
KnowFinal(o, r) ==
    [o EXCEPT !.knownFinal = @ \/ r.st \in AbortSide,
              !.recSt = IF r.st \in {"Wounded", "BlindWounded"} THEN r.st ELSE @]

\* OwnerRetirementProof
Retirement(o) ==
    IF ~o.guarded THEN "Internal"
    ELSE IF ~o.active /\ ~o.unresolved THEN "Guarded"
    ELSE "Unavailable"

\* commit_write_fenced in OwnerLifecycle::close.
CommitFenced(o) ==
    \/ o.commitWrite = "NotStarted"
    \/ ~o.commitCreateMayLand /\ (o.commitWrite = "Lost" \/ o.recSt = "Wounded")

\* The record of the identity is engaged once the owner registered it. A
\* worker that sends its pending create again goes back to "init" for one
\* step. The resend does not read admission, so a preemption in that step is
\* the same as one just before or after it.
Engaged(o) == o.pc # "init"

StopRefresh(t) ==
    ref' = [ref EXCEPT ![t].stop = TRUE, ![t].pc = IF @ = "run" THEN "done" ELSE @]

\* The end of a commit pass with an error. A CAS that is still in doubt keeps
\* the owner operation unresolved (ADR-105).
EndPass(o) ==
    [o EXCEPT !.pc = "abort", !.active = FALSE,
              !.unresolved = @ \/ (FixInDoubtUnresolved /\ o.inDoubt # NoObs)]

-----------------------------------------------------------------------------
(* Key owner. Maps to the commit pass in glassdb-trans/src/algo.rs and the *)
(* leaf coordinator round in leaf_coord.rs.                                *)

\* Sends the lock member of the current stage from the leaf l. The owner
\* lists the locks before it sends the CAS (ADR-095), so its records name
\* them. A round stages no member that adds holders of an identity that the
\* instance knows as final (#196).
SendLock(t, o, l) ==
    IF FixNoStageForFinal /\ o.knownFinal
    THEN SetOwn(t, EndPass(o)) /\ UNCHANGED <<msgs, budget>>
    ELSE /\ Send(OwnTag(t), "leaf", l, Bump(AddLocks(l, t, StageSlots(o.stage))))
         /\ SetOwn(t, [o EXCEPT !.pc = "lockWait", !.rep = "none", !.leaf = l, !.exp = l])

\* The lock member of the current stage holds its slots.
Locked(o, l) ==
    IF o.stage < LockStages
    THEN [o EXCEPT !.pc = "stage", !.stage = @ + 1, !.leaf = l, !.inDoubt = NoObs]
    ELSE [o EXCEPT !.pc = "locked", !.leaf = l, !.inDoubt = NoObs]

\* The commit pass opens its owner operation, and the refresher starts.
OwnerStart(t) ==
    /\ t \in KeyTx
    /\ own[t].pc = "init"
    /\ IF own[t].admission = "closed"
       THEN SetOwn(t, [own[t] EXCEPT !.pc = "done"]) /\ UNCHANGED <<msgs, budget, ref>>
       ELSE /\ SendLock(t, [own[t] EXCEPT !.active = TRUE, !.guarded = TRUE], own[t].leaf)
            /\ ref' = [ref EXCEPT ![t].pc = "run"]
    /\ UNCHANGED <<leaf, node, rec, pre, peer, gc, hist, env, rd, hp>>

\* The next lock member, from the leaf that the last CAS wrote.
OwnerStage(t) ==
    /\ own[t].pc = "stage"
    /\ SendLock(t, own[t], own[t].leaf)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

\* In one round of the owner's instance, an older member removes every lock
\* of t, which the instance knows as final, and the member of t stages its
\* lock in the same CAS (#196). With the fix, SendLock skips the member.
OwnerStageMerged(t) ==
    LET o == own[t]
        swept == RemoveLocks(leaf, t, Slots)
    IN
    /\ o.pc = "stage"
    /\ o.knownFinal
    /\ ~FixNoStageForFinal
    /\ t \in leaf.lk[Mem]
    /\ Send(OwnTag(t), "leaf", leaf, Bump(AddLocks(swept, t, StageSlots(o.stage))))
    /\ SetOwn(t, [o EXCEPT !.pc = "lockWait", !.rep = "none", !.leaf = leaf, !.exp = leaf])
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerLockReply(t) ==
    LET o == own[t] IN
    /\ o.pc = "lockWait"
    /\ o.rep # "none"
    /\ SetOwn(t, IF o.rep = "ok"
                 THEN Locked(o, Bump(AddLocks(o.exp, t, StageSlots(o.stage))))
                 ELSE [o EXCEPT !.pc = "reload"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* The reply is lost, or it is late. The CAS can still land.
OwnerLockInDoubt(t) ==
    /\ own[t].pc = "lockWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "reload", !.inDoubt = own[t].exp])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* The round loads the leaf again. It plans only on a leaf that fences each
\* in-doubt CAS (ADR-105): while the leaf is in the state that the CAS
\* expected, the round writes the loaded state again.
OwnerReload(t) ==
    LET o == own[t]
        l == leaf
    IN
    /\ o.pc = "reload"
    /\ IF Holds(l, t, StageSlots(o.stage))
       THEN SetOwn(t, Locked(o, l)) /\ UNCHANGED <<msgs, budget>>
       ELSE IF FixNodeSeq /\ o.inDoubt = l
       THEN /\ Send(OwnTag(t), "leaf", l, Bump(l))
            /\ SetOwn(t, [o EXCEPT !.pc = "fenceWait", !.rep = "none", !.leaf = l])
       \* A changed leaf fences the CAS. Without a node sequence, the round
       \* takes this as proof, but an earlier state can come back.
       ELSE SendLock(t, [o EXCEPT !.inDoubt = NoObs], l)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerFenceEnd(t) ==
    /\ own[t].pc = "fenceWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "reload"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* The commit pass ends with an error.
OwnerGiveUp(t) ==
    /\ own[t].pc = "reload"
    /\ SetOwn(t, EndPass(own[t]))
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* AlgoCore::write_back, from the current leaf.
OwnerWriteBack(t) ==
    LET o == own[t] IN
    /\ o.pc = "wb"
    /\ IF Names(leaf, t)
       THEN /\ Send(OwnTag(t), "leaf", leaf, Bump(WriteBack(leaf, t, Writes(t))))
            /\ SetOwn(t, [o EXCEPT !.pc = "wbWait", !.rep = "none"])
       ELSE /\ SetOwn(t, [o EXCEPT !.pc = "done"])
            /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerWriteBackEnd(t) ==
    /\ own[t].pc = "wbWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wb"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

-----------------------------------------------------------------------------
(* Claim owner: a gated worker. begin_owned_worker, begin_gated_worker,    *)
(* end_worker, and finalize_worker in structural/nodes.rs; acquire_gate    *)
(* and release_gate in node_locking.rs.                                     *)

\* begin_persisted_tx: create the pending record with the gate in its
\* manifest, before the gate CAS. A create that can land stays in the count
\* of pending_creates_may_land until it lands or is rejected.
WorkerRecord(t) ==
    /\ t \in ClaimTx
    /\ own[t].pc = "init"
    /\ Send(OwnTag(t), t, Missing, PendingRec(t))
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wRecWait", !.rep = "none"])
    /\ ref' = [ref EXCEPT ![t].creates = @ + 1]
    /\ UNCHANGED <<leaf, node, rec, pre, peer, gc, hist, env, rd, hp>>

\* persist_pending_tx: a rejection reads the record. A final or absent
\* record ends the worker.
WorkerRecordReply(t) ==
    LET o == own[t]
        seen == o.rep = "ok" \/ rec[t].st = "Pending"
    IN
    /\ o.pc = "wRecWait"
    /\ o.rep # "none"
    /\ SetOwn(t, IF seen THEN [o EXCEPT !.pc = "wOp", !.pendObs = TRUE]
                 ELSE [KnowFinal(o, rec[t]) EXCEPT !.pc = "abort"])
    /\ ref' = [ref EXCEPT ![t].creates = @ - 1]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, pre, peer, gc, hist, env, rd, hp>>

\* An in-doubt create is sent again.
WorkerRecordInDoubt(t) ==
    /\ own[t].pc = "wRecWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "init"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* begin_owner_operation fails when admission is closed, and the worker
\* finalizes at once. Without the fix of #196, the worker sends its claim
\* CAS without an owner operation.
WorkerOp(t) ==
    LET o == own[t] IN
    /\ o.pc = "wOp"
    /\ SetOwn(t, IF ~FixOpBeforeClaim THEN [o EXCEPT !.pc = "wGate"]
                 ELSE IF o.admission = "closed" THEN [o EXCEPT !.pc = "locked"]
                 ELSE [o EXCEPT !.pc = "wGate", !.active = TRUE, !.guarded = TRUE])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

SendGate(t, o, n) ==
    /\ Send(OwnTag(t), "node", n, ClaimBump(AddGate(n, t)))
    /\ SetOwn(t, [o EXCEPT !.pc = "wGateWait", !.rep = "none", !.node = n, !.exp = n])

WorkerGate(t) ==
    /\ own[t].pc = "wGate"
    /\ SendGate(t, own[t], own[t].node)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

WorkerGateReply(t) ==
    LET o == own[t] IN
    /\ o.pc = "wGateWait"
    /\ o.rep # "none"
    /\ SetOwn(t, IF o.rep = "ok"
                 THEN [o EXCEPT !.pc = "wWork", !.inDoubt = NoObs]
                 ELSE [o EXCEPT !.pc = "wGateReload"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

WorkerGateInDoubt(t) ==
    /\ own[t].pc = "wGateWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wGateReload", !.inDoubt = own[t].exp])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* NodeStore::converge: load the node again. It fences an in-doubt CAS as
\* the leaf round does (ADR-117). Without the fix of #197, the worker takes
\* an in-doubt gate CAS as not taken.
WorkerGateReload(t) ==
    LET o == own[t]
        n == node
    IN
    /\ o.pc = "wGateReload"
    /\ IF t \in n.gate
       THEN SetOwn(t, [o EXCEPT !.pc = "wWork", !.node = n, !.inDoubt = NoObs])
            /\ UNCHANGED <<msgs, budget>>
       ELSE IF ~FixGateFence /\ o.inDoubt # NoObs
       THEN SetOwn(t, [o EXCEPT !.pc = "wEnd", !.mayLand = FALSE])
            /\ UNCHANGED <<msgs, budget>>
       ELSE IF FixClaimSeq /\ o.inDoubt = n
       THEN /\ Send(OwnTag(t), "node", n, ClaimBump(n))
            /\ SetOwn(t, [o EXCEPT !.pc = "wFenceWait", !.rep = "none", !.node = n])
       ELSE SendGate(t, [o EXCEPT !.inDoubt = NoObs], n)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

WorkerFenceEnd(t) ==
    /\ own[t].pc = "wFenceWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wGateReload"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* The convergence ends with an error. A CAS that is still in doubt is
\* MutationInDoubt.
WorkerGateGiveUp(t) ==
    /\ own[t].pc = "wGateReload"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wEnd", !.mayLand = own[t].inDoubt # NoObs])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* release_gate, from the current node.
WorkerRelease(t) ==
    LET o == own[t] IN
    /\ o.pc = "wWork"
    /\ IF t \in node.gate
       THEN /\ Send(OwnTag(t), "node", node, ClaimBump(RemoveGate(node, t)))
            /\ SetOwn(t, [o EXCEPT !.pc = "wRelWait", !.rep = "none"])
       ELSE /\ SetOwn(t, [o EXCEPT !.pc = "wEnd", !.mayLand = FALSE])
            /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

\* A rejected release loads again. An in-doubt release is Unavailable: it
\* removes a holder, so it does not pin the worker.
WorkerReleaseEnd(t) ==
    LET o == own[t] IN
    /\ o.pc = "wRelWait"
    /\ SetOwn(t, IF o.rep = "rej" THEN [o EXCEPT !.pc = "wWork"]
                 ELSE [o EXCEPT !.pc = "wEnd", !.mayLand = FALSE])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* end_worker: settle the owner operation. A claim that can land keeps it
\* unresolved, and the worker aborts. Otherwise it commits its record with
\* the manifest (finish_persisted_tx). Without the fix of #196, an in-doubt
\* claim opens an owner operation only now (abandon_in_doubt), and only if
\* admission is still open.
WorkerEnd(t) ==
    LET o == own[t]
        settled ==
            IF FixOpBeforeClaim
            THEN [o EXCEPT !.active = FALSE, !.unresolved = @ \/ o.mayLand]
            ELSE IF o.mayLand /\ o.admission = "open"
            THEN [o EXCEPT !.guarded = TRUE, !.unresolved = TRUE]
            ELSE o
    IN
    /\ o.pc = "wEnd"
    /\ SetOwn(t, [settled EXCEPT !.pc = IF o.mayLand THEN "abort" ELSE "locked"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

-----------------------------------------------------------------------------
(* Commit and abort, shared by both kinds of owner: commit_tx,              *)
(* persist_committed_record, close_and_abort_owned_tx in monitor.rs.       *)

\* commit_tx: stop the refresh, then begin_commit_write. Closed admission,
\* or a pending create that can still land (ADR-111), refuses the commit.
OwnerCommit(t) ==
    LET o == own[t]
        exp == IF o.pendObs THEN PendingRec(t) ELSE Missing
    IN
    /\ o.pc = "locked"
    /\ StopRefresh(t)
    /\ IF o.admission = "closed" \/ (FixPendingCreateGuard /\ ref[t].creates > 0)
       THEN /\ SetOwn(t, [o EXCEPT !.pc = "abort", !.active = FALSE])
            /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(OwnTag(t), t, exp, CommittedRec(t))
            /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                   !.commitWrite = "InFlight",
                                   !.commitCreate = ~o.pendObs,
                                   !.sawPending = o.pendObs])
    /\ UNCHANGED <<leaf, node, rec, pre, peer, gc, hist, env, rd, hp>>

\* The end of persist_committed_record, and of the commit pass.
CommitEnd(o, outcome, write, next) ==
    [o EXCEPT !.pc = next, !.outcome = outcome, !.commitWrite = write,
              !.active = FALSE,
              !.commitCreateMayLand = o.createMayLand]

OwnerCommitReply(t) ==
    /\ own[t].pc = "commitWait"
    /\ own[t].rep # "none"
    /\ SetOwn(t, IF own[t].rep = "ok"
                 THEN CommitEnd(own[t], "Committed", "Finished", "wb")
                 ELSE [own[t] EXCEPT !.pc = "commitRead"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerCommitInDoubt(t) ==
    /\ own[t].pc = "commitWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "commitRead",
                                !.writeMayLand = TRUE,
                                !.createMayLand = @ \/ own[t].commitCreate])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* read_in_doubt_commit_before_reclaim: the deadline passes.
OwnerCommitDeadline(t) ==
    /\ own[t].pc = "commitRead"
    /\ own[t].writeMayLand
    /\ SetOwn(t, CommitEnd(own[t], "InDoubt", "Finished", "done"))
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* classify_commit_observation on a fresh read of the record.
OwnerCommitRead(t) ==
    LET o == own[t]
        st == rec[t].st
    IN
    /\ o.pc = "commitRead"
    /\ CASE st = "Committed" ->
              SetOwn(t, CommitEnd(o, "Committed", "Finished", "wb")) /\ UNCHANGED <<msgs, budget>>
         [] st \in {"Aborted", "Wounded"} ->
              SetOwn(t, KnowFinal(CommitEnd(o, "Lost", "Lost", "abort"), rec[t]))
              /\ UNCHANGED <<msgs, budget>>
         \* The guards of a CASE must exclude each other: if two hold, TLA+
         \* leaves the choice open, and only TLC takes the first one.
         [] st = "BlindWounded" ->
              /\ SetOwn(t, IF o.sawPending /\ FixBlindReadBack
                           THEN CommitEnd(o, "Committed", "Finished", "done")
                           ELSE IF o.createMayLand /\ FixBlindReadBack
                           THEN CommitEnd(o, "InDoubt", "Finished", "done")
                           ELSE KnowFinal(CommitEnd(o, "Lost", "Lost", "abort"), rec[t]))
              /\ UNCHANGED <<msgs, budget>>
         [] st = "Missing" ->
              SetOwn(t, CommitEnd(o, "InDoubt", "Finished", "done")) /\ UNCHANGED <<msgs, budget>>
         [] st = "Pending" ->
              /\ Send(OwnTag(t), t, PendingRec(t), CommittedRec(t))
              /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                     !.commitCreate = FALSE, !.sawPending = TRUE,
                                     !.pendObs = TRUE])
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

\* OwnerLifecycle::close with OwnerCloseReason::OwnerAbort.
OwnerClose(t) ==
    LET o == own[t]
        retired == Retirement(o) # "Unavailable"
        started == o.commitWrite # "NotStarted"
        trans == IF started /\ o.recSt \notin {"Wounded", "BlindWounded"}
                 THEN IF retired THEN "PreserveCommit" ELSE "WoundIfPresent"
                 ELSE IF retired /\ CommitFenced(o) THEN "Acknowledge" ELSE "EnsureWounded"
    IN
    /\ o.pc = "abort"
    /\ SetOwn(t, [o EXCEPT !.pc = IF trans = "PreserveCommit" THEN "done" ELSE "abortStep",
                           !.trans = trans, !.admission = "closed"])
    /\ StopRefresh(t)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, pre, peer, gc, hist, env, rd, hp>>

\* classify_abort_observation: the record that a transition writes on r, or
\* r itself when the transition is settled.
AbortTarget(trans, r, t) ==
    IF trans = "WoundIfPresent" /\ r.st = "Missing" THEN r
    ELSE IF trans = "Acknowledge"
    THEN IF r.st \in {"Aborted", "Committed"} THEN r ELSE AbortedRec(t)
    ELSE IF r.st = "Missing" THEN WoundRec("BlindWounded")
    ELSE IF r.st \in FinalStatuses THEN r
    ELSE WoundRec("Wounded")

\* advance_abort_transition, on a fresh read.
OwnerAbortStep(t) ==
    LET o == own[t]
        new == AbortTarget(o.trans, rec[t], t)
    IN
    /\ o.pc = "abortStep"
    /\ IF new = rec[t]
       THEN SetOwn(t, [o EXCEPT !.pc = "done"]) /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(OwnTag(t), t, rec[t], new)
            /\ SetOwn(t, [o EXCEPT !.pc = "abortWait", !.rep = "none"])
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerAbortEnd(t) ==
    /\ own[t].pc = "abortWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = IF own[t].rep = "ok" THEN "done" ELSE "abortStep"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

-----------------------------------------------------------------------------
(* Local preemption: preempt_tx and preemption_plan in monitor.rs. An      *)
(* older transaction on the owner's instance wounds t, while the owner of  *)
(* t keeps running.                                                        *)

\* OwnerLifecycle::close with OwnerCloseReason::Preemption.
PreClose(t) ==
    LET o == own[t]
        trans == IF Engaged(o) /\ Retirement(o) = "Guarded" /\ CommitFenced(o)
                 THEN "Acknowledge" ELSE "EnsureWounded"
    IN
    /\ LocalPreempt
    /\ pre[t].pc = "idle"
    /\ Engaged(o)
    /\ o.admission = "open"
    /\ SetOwn(t, [o EXCEPT !.admission = "closed"])
    /\ pre' = [pre EXCEPT ![t].pc = "step", ![t].trans = trans]
    /\ StopRefresh(t)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, peer, gc, hist, env, rd, hp>>

PreStep(t) ==
    LET new == AbortTarget(pre[t].trans, rec[t], t) IN
    /\ pre[t].pc = "step"
    /\ IF new = rec[t]
       THEN /\ pre' = [pre EXCEPT ![t].pc = "done"]
            /\ SetOwn(t, KnowFinal(own[t], rec[t]))
            /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(PreTag(t), t, rec[t], new)
            /\ pre' = [pre EXCEPT ![t].pc = "wait", ![t].rep = "none", ![t].new = new]
            /\ UNCHANGED own
    /\ UNCHANGED <<leaf, node, rec, ref, peer, gc, hist, env, rd, hp>>

PreEnd(t) ==
    /\ pre[t].pc = "wait"
    /\ IF pre[t].rep = "ok"
       THEN /\ pre' = [pre EXCEPT ![t].pc = "done"]
            /\ SetOwn(t, KnowFinal(own[t], pre[t].new))
       ELSE /\ pre' = [pre EXCEPT ![t].pc = "step"]
            /\ UNCHANGED own
    /\ UNCHANGED <<leaf, node, rec, budget, ref, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(PreTag(t))

-----------------------------------------------------------------------------
(* Lease refresher of a key owner: refresh_pending and write_pending in    *)
(* monitor.rs. It creates the pending record. A refresh of the timestamp  *)
(* is not modelled.                                                        *)

RefCreate(t) ==
    /\ ref[t].pc = "run"
    /\ ~own[t].pendObs
    /\ Send(RefTag(t), t, Missing, PendingRec(t))
    /\ ref' = [ref EXCEPT ![t].pc = "wait", ![t].rep = "none",
                          ![t].creates = @ + 1]
    /\ UNCHANGED <<leaf, node, rec, own, pre, peer, gc, hist, env, rd, hp>>

\* A create that landed or was rejected leaves the count of creates that can
\* land (write_pending). The refresher keeps the observation in a later step.
RefReply(t) ==
    /\ ref[t].pc = "wait"
    /\ ref[t].rep # "none"
    /\ ref' = [ref EXCEPT ![t].pc = "observe", ![t].creates = @ - 1]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, pre, peer, gc, hist, env, rd, hp>>

\* record_durable_observation of the create, or of a fresh read after a
\* rejection.
RefObserve(t) ==
    LET st == rec[t].st IN
    /\ ref[t].pc = "observe"
    /\ ref' = [ref EXCEPT ![t].pc = "done"]
    /\ IF ref[t].rep = "ok" \/ st = "Pending"
       THEN SetOwn(t, [own[t] EXCEPT !.pendObs = TRUE])
       ELSE SetOwn(t, KnowFinal(own[t], rec[t]))
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, pre, peer, gc, hist, env, rd, hp>>

\* An in-doubt create stays in the count. The next cycle sends it again.
RefInDoubt(t) ==
    /\ ref[t].pc = "wait"
    /\ ref' = [ref EXCEPT ![t].pc = IF ref[t].stop THEN "done" ELSE "run"]
    /\ UNCHANGED <<leaf, node, rec, budget, own, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(RefTag(t))

-----------------------------------------------------------------------------
(* Peer: a writer on another instance that meets a holder of t. Its        *)
(* observation of the leaf or the node can be stale. The lease of a        *)
(* pending holder can expire at any step.                                  *)

\* The wound of a holder that has no final status: a blind wound of a
\* missing record, or a wound of a pending one.
PeerWound(t, r) ==
    IF r.st = "Missing" THEN Send(Orphan, t, Missing, WoundRec("BlindWounded"))
    ELSE Send(Orphan, t, r, WoundRec("Wounded"))

PeerObserve ==
    /\ peer.pc = "idle"
    /\ \/ \E t \in Tx : Names(leaf, t)
       \/ node.gate # {}
    /\ peer' = [pc |-> "seen", leaf |-> leaf, node |-> node]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, gc, hist, env, rd, hp>>

\* resolve_and_lock in tlocker.rs, for a key that t holds.
PeerResolve(t, k) ==
    LET l == peer.leaf
        r == rec[t]
    IN
    /\ peer.pc = "seen"
    /\ t \in l.lk[k]
    /\ CASE r.st \in {"Missing", "Pending"} -> PeerWound(t, r)
         [] r.st = "Committed" -> Send(Orphan, "leaf", l, Bump(HelpForward(l, t, k, r.writes)))
         \* Remove every lock of a holder with an abort-side status
         \* (sweep_aborted_holders).
         [] OTHER -> Send(Orphan, "leaf", l, Bump(RemoveLocks(l, t, Slots)))
    /\ peer' = [peer EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, gc, hist, env, rd, hp>>

\* gate_locks and admit_non_structural in node_locking.rs: a final gate
\* holder is removed in the CAS of the peer, also a committed one. A peer
\* that takes the gate under wound-wait wounds a pending holder.
PeerResolveGate(t) ==
    LET n == peer.node
        r == rec[t]
    IN
    /\ peer.pc = "seen"
    /\ t \in n.gate
    /\ IF r.st \in {"Missing", "Pending"} THEN PeerWound(t, r)
       ELSE Send(Orphan, "node", n, ClaimBump(RemoveGate(n, t)))
    /\ peer' = [peer EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, gc, hist, env, rd, hp>>

\* Another identity writes a free key and commits. It takes and releases its
\* lock in one step.
OtherWrite(k) ==
    LET u == OtherIds[env.n + 1] IN
    /\ k \in WriteKeys
    /\ KeyTx # {}
    /\ env.n < MaxOthers
    /\ leaf.lk[k] = {}
    /\ leaf' = Bump([leaf EXCEPT !.wr[k] = u])
    /\ env' = [n |-> env.n + 1, live |-> env.live \cup {u}]
    /\ UNCHANGED <<node, rec, msgs, budget, own, ref, pre, peer, gc, hist, rd, hp>>

\* GC deletes the record of another writer that no leaf names (ADR-079).
OtherReclaim(u) ==
    /\ Reads > 0
    /\ u \in env.live
    /\ \A k \in Keys : leaf.wr[k] # u
    /\ env' = [env EXCEPT !.live = @ \ {u}]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, rd, hp>>

-----------------------------------------------------------------------------
(* Reader: a point read of WKey on another instance. Reader::resolve_value *)
(* in glassdb-trans/src/reader.rs, KeyResolver::resolve_key in             *)
(* key_resolver.rs, KeyStateResolver::resolve_effective in                 *)
(* key_state_resolver.rs, and Monitor::committed_value and final_record in *)
(* monitor.rs. The final-status cache of the instance has one entry, for the *)
(* key identity RT (monitor/final_status.rs).                              *)

RT == CHOOSE t \in KeyTx : TRUE

\* The first no-value requirement of the entry is a fresh barrier after the
\* observation. No load before it reaches it.
SetNva(r) ==
    IF r.nva THEN r
    ELSE [r EXCEPT !.nva = TRUE, !.afterNva = FALSE, !.cacheAfterNva = FALSE]

\* FinalStatusCache::insert: an Aborted entry is not replaced by a wound, and a
\* Committed entry is not replaced by a blind wound. A blind wound has a
\* no-value requirement.
Remember(r, st) ==
    IF \/ r.fst = "Aborted" /\ st \in {"Wounded", "BlindWounded"}
       \/ r.fst = "Committed" /\ st = "BlindWounded"
       \/ r.fst = st
    THEN r
    ELSE LET n == [r EXCEPT !.fst = st, !.nva = FALSE] IN
         IF st = "BlindWounded" THEN SetNva(n) ELSE n

\* resolve_tx_status_at: the map entry, else a read of the record. A missing
\* record is Pending during the missing-record grace.
Status(t) ==
    IF rd.fst # "none" THEN rd.fst
    ELSE IF rec[t].st = "Missing" THEN "Pending" ELSE rec[t].st

\* The map after Status reads a final record.
Learned(t) ==
    IF rd.fst = "none" /\ rec[t].st \in FinalStatuses THEN Remember(rd, rec[t].st) ELSE rd

\* A blind wound, or a reclaimed commit, has no value after the requirement.
NoValue(r, st) ==
    \/ st = "BlindWounded"
    \/ FixNoValueRule /\ st = "Committed" /\ r.nva

\* ValidateRetry: load again at a fresh barrier.
Retry(r) == [r EXCEPT !.pc = "load", !.req = "fresh"]

\* The instance fills its leaf cache. A stale view keeps an older leaf.
RdObserve ==
    /\ Reads > 0
    /\ KeyTx # {}
    /\ rd.cache # leaf
    /\ rd' = [rd EXCEPT !.cache = leaf, !.cacheAfterNva = rd.nva]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* The map entry is evicted (LRU).
RdEvict ==
    /\ rd.fst # "none"
    /\ rd' = [rd EXCEPT !.fst = "none", !.nva = FALSE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

RdStart ==
    /\ rd.pc \in {"idle", "done"}
    /\ rd.reads > 0
    /\ rd' = [rd EXCEPT !.pc = "load", !.req = "any", !.misses = 0, !.reads = @ - 1,
                        !.dropped = FALSE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* locate_key: the first load takes any cached leaf. A retry loads at a
\* fresh barrier, which reaches the no-value requirement.
RdLoad ==
    /\ rd.pc = "load"
    /\ rd' = IF rd.req = "any"
             THEN [rd EXCEPT !.pc = "holder", !.snap = rd.cache, !.afterNva = rd.cacheAfterNva]
             ELSE [rd EXCEPT !.pc = "holder", !.snap = leaf, !.afterNva = TRUE,
                             !.cache = leaf, !.cacheAfterNva = TRUE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* resolve_effective: resolve the holder of the loaded entry.
RdHolder ==
    LET t == RT
        l == rd.snap
        cur == l.wr[WKey]
        st == Status(t)
        r == Learned(t)
        toWriter(x, w) == [x EXCEPT !.pc = "writer", !.w = w]
        drop(x) == [toWriter(x, cur) EXCEPT !.dropped = @ \/ hist[t].committed]
    IN
    /\ rd.pc = "holder"
    /\ rd' =
        IF t \notin l.lk[WKey] THEN toWriter(rd, cur)
        ELSE CASE st = "Pending" -> toWriter(r, cur)
               [] st \in {"Wounded", "Aborted"} -> drop(r)
               \* require_no_value. Without the fix of #172, a blind wound is
               \* a wound, and the read drops the holder.
               [] NoValue(r, st) ->
                    IF r.afterNva \/ (~FixNoValueRule /\ st = "BlindWounded")
                    THEN drop(r) ELSE Retry(r)
               \* final_record. Without the fix of #172, a record with
               \* another status is an error.
               [] OTHER ->
                    IF rec[t].st = "Committed" THEN toWriter(r, t)
                    ELSE IF rec[t].st # "Missing" /\ ~FixFinalRecordReclaimed
                    THEN [r EXCEPT !.pc = "error"]
                    ELSE IF FixNoValueRule THEN Retry(SetNva(r)) ELSE Retry(r)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* Resolve the value of the effective writer at a fresh barrier. A writer
\* that is not Committed was reclaimed after the load: load again. Without
\* the fix of #173, the second miss returns no value.
RdWriter ==
    LET t == RT
        w == rd.w
        r == Learned(t)
        done(x, v) == [x EXCEPT !.pc = "done", !.v = v, !.lw = w]
        miss(x) == IF FixResolveAgain \/ x.misses = 0
                   THEN Retry([x EXCEPT !.misses = 1])
                   ELSE done(x, NoWriter)
        st == Status(t)
    IN
    /\ rd.pc = "writer"
    /\ rd' =
        IF w = NoWriter THEN done(rd, NoWriter)
        ELSE IF w \in Others THEN IF w \in env.live THEN done(rd, w) ELSE miss(rd)
        ELSE IF FixNoValueRule /\ NoValue(r, st) THEN Retry(r)
        ELSE IF st = "Committed"
        THEN IF rec[t].st = "Committed" THEN done(r, t)
             ELSE IF rec[t].st # "Missing" /\ ~FixFinalRecordReclaimed
             THEN [r EXCEPT !.pc = "error"]
             ELSE IF FixNoValueRule THEN Retry(SetNva(r)) ELSE Retry(r)
        ELSE miss(r)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

-----------------------------------------------------------------------------
(* Helper: a directory locker on another instance that knows the claim    *)
(* holder as Committed, and helps its write-back from a cached object      *)
(* (help_committed_write_back in collection_coordination.rs).              *)

HT == CHOOSE t \in ClaimTx : TRUE

\* The locker observes the node. Its observation can be older than what it
\* knows about the holder.
HpObserve ==
    /\ Helper
    /\ ClaimTx # {}
    /\ hp.pc \in {"idle", "seen"}
    /\ hp' = [hp EXCEPT !.pc = "seen", !.node = node]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, rd>>

\* The instance of the locker reads the record of the holder as Committed.
HpLearn ==
    /\ Helper
    /\ ClaimTx # {}
    /\ ~hp.known
    /\ rec[HT].st = "Committed"
    /\ hp' = [hp EXCEPT !.known = TRUE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, rd>>

\* It reads the record. A missing record is reclaimed: wait and load again.
\* Without the fix of #177, a blind wound is an Internal error.
HpHelp ==
    LET t == HT
        n == hp.node
        st == rec[t].st
    IN
    /\ hp.pc = "seen"
    /\ hp.known
    /\ t \in n.gate
    /\ IF st = "Committed"
       THEN Send(Orphan, "node", n, ClaimBump(RemoveGate(n, t)))
       ELSE UNCHANGED <<msgs, budget>>
    /\ hp' = [hp EXCEPT !.pc =
                IF st \in {"Committed", "Missing"} \/ (st = "BlindWounded" /\ FixHelpReclaimed)
                THEN "idle" ELSE "error"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, gc, hist, env, rd>>

-----------------------------------------------------------------------------
(* GC: filter_candidate, reclaim_committed, reclaim_aborted, release_locks *)
(* in gc.rs. The retention period does not count for safety, so GC can     *)
(* check at any step (ADR-079).                                            *)

\* Read the status. Only a Committed or Aborted record is a candidate.
GcRead(t) ==
    /\ gc.pc = "idle"
    /\ rec[t].st \in {"Committed", "Aborted"}
    /\ gc' = [gc EXCEPT !.pc = "check", !.t = t, !.obs = rec[t]]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, hist, env, rd, hp>>

\* entries_referenced, at a barrier after the status read.
GcCheck ==
    LET t == gc.t
        r == gc.obs
        referenced == \E k \in r.writes : leaf.wr[k] = t \/ t \in leaf.lk[k]
    IN
    /\ gc.pc = "check"
    /\ gc' = [gc EXCEPT !.pc = IF r.st = "Committed" /\ referenced THEN "idle" ELSE "release"]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, hist, env, rd, hp>>

\* Locker::release: remove each listed leaf lock that the leaf still shows.
GcRelease ==
    LET t == gc.t
        r == gc.obs
        listed == (r.locks \cap Slots) \ (IF r.st = "Committed" THEN r.writes ELSE {})
        held == {s \in listed : t \in leaf.lk[s]}
    IN
    /\ gc.pc = "release"
    /\ IF held = {}
       THEN gc' = [gc EXCEPT !.pc = "releaseGate"] /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(GcTag, "leaf", leaf, Bump(RemoveLocks(leaf, t, held)))
            /\ gc' = [gc EXCEPT !.pc = "relWait", !.rep = "none"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, hist, env, rd, hp>>

\* A rejected removal loads again. An in-doubt one ends the check.
GcReleaseEnd ==
    /\ gc.pc = "relWait"
    /\ \/ gc.rep = "ok" /\ gc' = [gc EXCEPT !.pc = "releaseGate"]
       \/ gc.rep = "rej" /\ gc' = [gc EXCEPT !.pc = "release"]
       \/ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, hist, env, rd, hp>>
    /\ StopWaiting(GcTag)

\* GateLocker::release: remove a listed gate that the node still shows.
GcReleaseGate ==
    LET t == gc.t IN
    /\ gc.pc = "releaseGate"
    /\ IF Gate \in gc.obs.locks /\ t \in node.gate
       THEN /\ Send(GcTag, "node", node, ClaimBump(RemoveGate(node, t)))
            /\ gc' = [gc EXCEPT !.pc = "relGateWait", !.rep = "none"]
       ELSE gc' = [gc EXCEPT !.pc = "delete"] /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, hist, env, rd, hp>>

GcReleaseGateEnd ==
    /\ gc.pc = "relGateWait"
    /\ \/ gc.rep = "ok" /\ gc' = [gc EXCEPT !.pc = "delete"]
       \/ gc.rep = "rej" /\ gc' = [gc EXCEPT !.pc = "releaseGate"]
       \/ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, hist, env, rd, hp>>
    /\ StopWaiting(GcTag)

\* Delete the exact revision that the status read saw.
GcDelete ==
    /\ gc.pc = "delete"
    /\ Send(Orphan, gc.t, gc.obs, Missing)
    /\ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, hist, env, rd, hp>>

-----------------------------------------------------------------------------
Next ==
    \/ \E m \in DOMAIN msgs : Land(m) \/ Drop(m)
    \/ \E t \in KeyTx :
        \/ OwnerStart(t) \/ OwnerStage(t) \/ OwnerStageMerged(t)
        \/ OwnerLockReply(t) \/ OwnerLockInDoubt(t)
        \/ OwnerReload(t) \/ OwnerFenceEnd(t) \/ OwnerGiveUp(t)
        \/ OwnerWriteBack(t) \/ OwnerWriteBackEnd(t)
        \/ RefCreate(t) \/ RefReply(t) \/ RefObserve(t) \/ RefInDoubt(t)
        \/ \E k \in Keys : PeerResolve(t, k)
    \/ \E t \in ClaimTx :
        \/ WorkerRecord(t) \/ WorkerRecordReply(t) \/ WorkerRecordInDoubt(t)
        \/ WorkerOp(t) \/ WorkerGate(t) \/ WorkerGateReply(t) \/ WorkerGateInDoubt(t)
        \/ WorkerGateReload(t) \/ WorkerFenceEnd(t) \/ WorkerGateGiveUp(t)
        \/ WorkerRelease(t) \/ WorkerReleaseEnd(t) \/ WorkerEnd(t)
        \/ OwnerWriteBack(t)
        \/ PeerResolveGate(t)
    \/ \E t \in Tx :
        \/ OwnerCommit(t) \/ OwnerCommitReply(t) \/ OwnerCommitInDoubt(t)
        \/ OwnerCommitDeadline(t) \/ OwnerCommitRead(t)
        \/ OwnerClose(t) \/ OwnerAbortStep(t) \/ OwnerAbortEnd(t)
        \/ PreClose(t) \/ PreStep(t) \/ PreEnd(t)
        \/ GcRead(t)
    \/ PeerObserve
    \/ \E k \in Keys : OtherWrite(k)
    \/ \E u \in Others : OtherReclaim(u)
    \/ RdObserve \/ RdEvict \/ RdStart \/ RdLoad \/ RdHolder \/ RdWriter
    \/ HpObserve \/ HpLearn \/ HpHelp
    \/ GcCheck \/ GcRelease \/ GcReleaseEnd \/ GcReleaseGate \/ GcReleaseGateEnd
    \/ GcDelete

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants *)

\* I1: a holder on the leaf or on the node has a record, unless the record
\* was never written (the owner can stop before its lazy create).
NoHolderWithoutRecord ==
    \A t \in Tx :
        (Names(leaf, t) \/ t \in node.gate) => rec[t].st # "Missing" \/ ~hist[t].written

\* I2: the owner reports the outcome that the history shows.
OutcomeAgreesWithHistory ==
    \A t \in Tx :
        /\ own[t].outcome = "Lost" => ~hist[t].committed
        /\ own[t].outcome = "Committed" => hist[t].committed

\* I5: a final status never changes. A blind wound after a reclaimed commit
\* is allowed (ADR-104), and it is not abort-side here.
FinalStatusStable ==
    \A t \in Tx : ~(hist[t].committed /\ hist[t].abortSide)

\* A pending record never lands after a committed record (ADR-111).
NoPendingAfterCommit ==
    \A t \in Tx : ~hist[t].pendingAfterCommit

\* I4, an action property: a holder leaves the membership lock of the leaf
\* only in a CAS that also removes each of its key locks (ADR-077,
\* no_key_lock_outlives_membership in glassdb-storage/src/node_store.rs).
MembershipLeavesWithKeyLocks ==
    [][\A t \in KeyTx :
         (t \in leaf.lk[Mem] /\ t \notin leaf'.lk[Mem]) =>
             \A k \in Keys : t \notin leaf'.lk[k]]_leaf

\* I6: a read never decides from a final status to drop a committed holder
\* of a key that the holder wrote. It would lose the committed value
\* (ADR-104). A holder that reads as Pending, for example after the cache
\* entry was evicted and GC deleted the record, keeps the earlier writer.
\* Validation rejects that read, because its observation has an exclusive
\* holder (CutStates::collect in algo/validation.rs). The model does not
\* have validation, so it does not check that case.
NoCommittedValueDropped == ~rd.dropped

\* I7: a read returns the value of the writer that it reports. Validation
\* compares only the writer.
ReadValueMatchesWriter == rd.pc = "done" => rd.v = rd.lw

\* I3: no error reaches the user.
NoErrorToUser == rd.pc # "error" /\ hp.pc # "error"

-----------------------------------------------------------------------------
(* Reachability. Each of these must fail on a base model. A failure shows  *)
(* that the model reaches the state, so that an invariant that holds does  *)
(* not hold only because the state is out of reach.                       *)

\* GC deletes a committed record.
NotReclaimedCommit == \A t \in Tx : ~(hist[t].committed /\ rec[t].st = "Missing")
\* A blind wound lands after GC deleted a committed record (a leaked wound).
NotLeakedWound == \A t \in Tx : ~(hist[t].committed /\ rec[t].st = "BlindWounded")
\* The owner reads back a blind wound and knows that it committed.
NotReclaimedReadBack ==
    \A t \in Tx : ~(own[t].outcome = "Committed" /\ own[t].pc = "done" /\ rec[t].st = "BlindWounded")
\* GC deletes an aborted record.
NotReclaimedAbort == \A t \in Tx : ~(hist[t].abortSide /\ ~hist[t].committed /\ rec[t].st = "Missing")
\* A late pending create lands after GC deleted an acknowledged abort. ADR-080
\* and ADR-111 accept this: it costs storage, and nothing commits with it.
NotPendingAfterAbort == \A t \in Tx : ~(hist[t].pendingAfterFinal /\ ~hist[t].committed)
\* An owner abort stays pinned as a wound.
NotPinned == \A t \in Tx : ~(own[t].trans = "EnsureWounded" /\ rec[t].st \in {"Wounded", "BlindWounded"})
\* A local preemption wounds the identity while its claim CAS is in doubt.
NotPreemptedInDoubt ==
    \A t \in Tx : ~(pre[t].pc = "done" /\ own[t].inDoubt # NoObs /\ rec[t].st = "Wounded")
\* The instance knows the identity as final while the identity holds the
\* membership lock and has a lock member to send.
NotFinalBeforeStage ==
    \A t \in KeyTx : ~(own[t].knownFinal /\ own[t].pc = "stage" /\ t \in leaf.lk[Mem])

\* A read loads again at a fresh barrier, and returns.
NotReadRetried == ~(rd.pc = "done" /\ rd.req = "fresh")
\* A read returns the value of the key identity after it committed.
NotReadCommittedValue == ~(rd.pc = "done" /\ rd.v \in KeyTx)
\* A read finds a writer reclaimed, and then returns a value.
NotReadAfterMiss == ~(rd.pc = "done" /\ rd.misses = 1 /\ rd.v # NoWriter)
\* The helper meets a blind wound of a holder that it knows as committed.
NotHelperBlindWound == ~(hp.pc = "seen" /\ hp.known /\ HT \in hp.node.gate /\ rec[HT].st = "BlindWounded")

TypeOK ==
    /\ budget \in 0..MaxMsgs
    /\ \A t \in Tx : rec[t].st \in {"Missing", "Pending"} \cup FinalStatuses
    /\ rd.pc \in {"idle", "load", "holder", "writer", "done", "error"}
    /\ rd.fst \in {"none"} \cup FinalStatuses
    /\ rd.req \in {"any", "fresh"}
    /\ {rd.w, rd.v, rd.lw} \subseteq Tx \cup Others \cup {NoWriter}
    /\ hp.pc \in {"idle", "seen", "error"}
    /\ env.live \subseteq Others
=============================================================================
