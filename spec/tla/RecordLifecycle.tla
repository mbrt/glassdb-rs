--------------------------- MODULE RecordLifecycle ---------------------------
(***************************************************************************)
(* The lifecycle of a transaction record, and the locks that it lists.    *)
(*                                                                         *)
(* An owner takes the locks of an identity on one leaf, creates its       *)
(* pending record lazily, and commits. Peers wound it, blind-wound it,    *)
(* help its committed values forward, and remove its holders. GC deletes  *)
(* its final record. See docs/guides/formal-model.md for the scope, the   *)
(* bounds, and the map from each action to the code.                       *)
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
    Tx,                    \* The identities that an owner runs.
    MaxMsgs,               \* The bound on the mutations that the run sends.
    \* Each flag turns on the fix of a bug. A mutant config turns one off.
    FixBlindReadBack,      \* #172: a blind wound after a seen pending record is a reclaimed commit.
    FixNodeSeq,            \* #172, ADR-105: a node state never repeats, and a round fences an in-doubt CAS.
    FixInDoubtUnresolved,  \* #172, ADR-105: a lock CAS still in doubt keeps the owner operation unresolved.
    FixPendingCreateGuard  \* ADR-111: an owner does not commit while a pending create can land.

\* The keys of the leaf. Each identity locks both and writes WKey.
WKey == "kw"
LKey == "kl"
Keys == {WKey, LKey}
WriteKeys == {WKey}

\* Another committed identity that writes a key. Its record always exists.
Other == "u"
NoWriter == "none"

-----------------------------------------------------------------------------
(* Stored values. A record holds its status and its recovery manifest.     *)

Rec(st, locks, writes) == [st |-> st, locks |-> locks, writes |-> writes]
Missing == Rec("Missing", {}, {})
PendingRec == Rec("Pending", Keys, {})
CommittedRec == Rec("Committed", Keys, WriteKeys)
AbortedRec == Rec("Aborted", Keys, {})
\* A wound holds no manifest (ADR-095).
WoundRec(st) == Rec(st, {}, {})

FinalStatuses == {"Committed", "Aborted", "Wounded", "BlindWounded"}

InitLeaf == [lk |-> [k \in Keys |-> {}], wr |-> [k \in Keys |-> NoWriter], seq |-> 0]
NoLeaf == [none |-> TRUE]

\* Each replace of a node gives it a new node sequence (ADR-105). Without the
\* fix, a node holds no sequence, and an earlier state can come back.
Bump(l) == IF FixNodeSeq THEN [l EXCEPT !.seq = @ + 1] ELSE l

AddLocks(l, t) == [l EXCEPT !.lk = [k \in Keys |-> l.lk[k] \cup {t}]]
RemoveLocks(l, t, ks) ==
    [l EXCEPT !.lk = [k \in Keys |-> IF k \in ks THEN l.lk[k] \ {t} ELSE l.lk[k]]]
\* A write-back replaces each lock of t on a key that it wrote with t as the
\* writer, and releases its other locks, in one CAS.
WriteBack(l, t, writes) ==
    [lk |-> [k \in Keys |-> l.lk[k] \ {t}],
     wr |-> [k \in Keys |-> IF k \in writes /\ t \in l.lk[k] THEN t ELSE l.wr[k]],
     seq |-> l.seq]
\* A help-forward resolves one key of a committed holder.
HelpForward(l, t, k, writes) ==
    [l EXCEPT !.lk[k] = @ \ {t}, !.wr[k] = IF k \in writes THEN t ELSE @]
Holds(l, t) == \A k \in Keys : t \in l.lk[k]
Names(l, t) == \E k \in Keys : t \in l.lk[k]

-----------------------------------------------------------------------------
VARIABLES
    leaf,   \* The stored leaf.
    rec,    \* rec[t]: the stored record of t.
    msgs,   \* The mutations in flight, as a bag: msgs[m] copies of m.
    budget, \* The number of mutations that the run can still send.
    own,    \* own[t]: the owner state of t on its database instance.
    ref,    \* ref[t]: the lease refresher of t.
    peer,   \* A writer on another database instance.
    gc,     \* The GC of any database instance.
    hist    \* hist[t]: history variables, for the invariants only.

vars == <<leaf, rec, msgs, budget, own, ref, peer, gc, hist>>

\* The sender of a mutation. A sender waits for at most one mutation. When it
\* stops waiting, its mutation becomes an orphan, which can still land.
OwnTag(t) == <<"own", t>>
RefTag(t) == <<"ref", t>>
GcTag == <<"gc">>
Orphan == <<"orphan">>

InitOwner ==
    [pc |-> "init",
     rep |-> "none",
     leaf |-> InitLeaf,         \* The cached leaf observation.
     exp |-> NoLeaf,            \* The leaf that the last lock CAS expected.
     inDoubt |-> NoLeaf,        \* The leaf that an in-doubt CAS expected.
     active |-> FALSE,          \* An owner operation is active.
     unresolved |-> FALSE,      \* An owner operation ended unresolved.
     pendObs |-> FALSE,         \* The owner saw its own pending record.
     commitWrite |-> "NotStarted",
     commitCreate |-> FALSE,    \* The last commit write was a create.
     sawPending |-> FALSE,      \* CommitAttempts::saw_pending
     createMayLand |-> FALSE,   \* CommitAttempts::create_may_land
     writeMayLand |-> FALSE,    \* CommitAttempts::write_may_land
     commitCreateMayLand |-> FALSE, \* OwnerLifecycle::commit_create_may_land
     recSt |-> "Other",         \* OwnerRecordState
     trans |-> "none",
     outcome |-> "none"]

InitRef == [pc |-> "off", rep |-> "none", creates |-> 0, stop |-> FALSE]

Init ==
    /\ leaf = InitLeaf
    /\ rec = [t \in Tx |-> Missing]
    /\ msgs = [m \in {} |-> 0]
    /\ budget = MaxMsgs
    /\ own = [t \in Tx |-> InitOwner]
    /\ ref = [t \in Tx |-> InitRef]
    /\ peer = [pc |-> "idle", leaf |-> InitLeaf]
    /\ gc = [pc |-> "idle", t |-> CHOOSE t \in Tx : TRUE, obs |-> Missing, rep |-> "none"]
    /\ hist = [t \in Tx |-> [written |-> FALSE, committed |-> FALSE,
                             abortSide |-> FALSE, final |-> FALSE,
                             pendingAfterFinal |-> FALSE,
                             pendingAfterCommit |-> FALSE]]

Cur(obj) == IF obj = "leaf" THEN leaf ELSE rec[obj]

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
    IN
    /\ msgs' = BagRemove(msgs, m)
    /\ IF ok /\ m.obj = "leaf" THEN leaf' = m.new ELSE leaf' = leaf
    /\ IF ok /\ m.obj # "leaf"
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
    /\ gc' = IF m.from = GcTag THEN [gc EXCEPT !.rep = rep] ELSE gc
    /\ UNCHANGED <<budget, peer>>

\* A mutation never lands.
Drop(m) ==
    /\ msgs' = BagRemove(msgs, m)
    /\ UNCHANGED <<leaf, rec, budget, own, ref, peer, gc, hist>>

-----------------------------------------------------------------------------
(* Owner. Maps to the commit pass in glassdb-trans/src/algo.rs, the leaf  *)
(* coordinator round in leaf_coord.rs, and the owner lifecycle in          *)
(* monitor.rs.                                                             *)

SetOwn(t, o) == own' = [own EXCEPT ![t] = o]

\* Sends a lock CAS from the leaf l. The owner lists the locks before it
\* sends the CAS (ADR-095), so its records name them.
SendLock(t, o, l) ==
    /\ Send(OwnTag(t), "leaf", l, Bump(AddLocks(l, t)))
    /\ SetOwn(t, [o EXCEPT !.pc = "lockWait", !.rep = "none",
                           !.leaf = l, !.exp = l])

\* The commit pass opens its owner operation, and the refresher starts.
OwnerStart(t) ==
    /\ own[t].pc = "init"
    /\ SendLock(t, [own[t] EXCEPT !.active = TRUE], own[t].leaf)
    /\ ref' = [ref EXCEPT ![t].pc = "run"]
    /\ UNCHANGED <<leaf, rec, peer, gc, hist>>

OwnerLockReply(t) ==
    /\ own[t].pc = "lockWait"
    /\ own[t].rep # "none"
    /\ SetOwn(t, IF own[t].rep = "ok"
                 THEN [own[t] EXCEPT !.pc = "locked", !.inDoubt = NoLeaf]
                 ELSE [own[t] EXCEPT !.pc = "reload"])
    /\ UNCHANGED <<leaf, rec, msgs, budget, ref, peer, gc, hist>>

\* The reply is lost, or it is late. The CAS can still land.
OwnerLockInDoubt(t) ==
    /\ own[t].pc = "lockWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "reload", !.inDoubt = own[t].exp])
    /\ UNCHANGED <<leaf, rec, budget, ref, peer, gc, hist>>
    /\ StopWaiting(OwnTag(t))

\* The round loads the leaf again. It plans only on a leaf that fences each
\* in-doubt CAS (ADR-105): while the leaf is in the state that the CAS
\* expected, the round writes the loaded state again.
OwnerReload(t) ==
    LET o == own[t]
        l == leaf
    IN
    /\ o.pc = "reload"
    /\ IF Holds(l, t)
       THEN /\ SetOwn(t, [o EXCEPT !.pc = "locked", !.leaf = l, !.inDoubt = NoLeaf])
            /\ UNCHANGED <<msgs, budget>>
       ELSE IF FixNodeSeq /\ o.inDoubt = l
       THEN /\ Send(OwnTag(t), "leaf", l, Bump(l))
            /\ SetOwn(t, [o EXCEPT !.pc = "fenceWait", !.rep = "none", !.leaf = l])
       \* A changed leaf fences the CAS. Without a node sequence, the round
       \* takes this as proof, but an earlier state can come back.
       ELSE SendLock(t, [o EXCEPT !.inDoubt = NoLeaf], l)
    /\ UNCHANGED <<leaf, rec, ref, peer, gc, hist>>

OwnerFenceEnd(t) ==
    /\ own[t].pc = "fenceWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "reload"])
    /\ UNCHANGED <<leaf, rec, budget, ref, peer, gc, hist>>
    /\ StopWaiting(OwnTag(t))

\* The commit pass ends with an error. A CAS that is still in doubt keeps
\* the owner operation unresolved (ADR-105).
OwnerGiveUp(t) ==
    /\ own[t].pc = "reload"
    /\ SetOwn(t, [own[t] EXCEPT
                    !.pc = "abort", !.active = FALSE,
                    !.unresolved = @ \/ (FixInDoubtUnresolved /\ own[t].inDoubt # NoLeaf)])
    /\ UNCHANGED <<leaf, rec, msgs, budget, ref, peer, gc, hist>>

\* commit_tx: stop the refresh, then begin_commit_write. A pending create that
\* can still land refuses the commit (ADR-111).
OwnerCommit(t) ==
    LET o == own[t]
        exp == IF o.pendObs THEN PendingRec ELSE Missing
    IN
    /\ o.pc = "locked"
    /\ ref' = [ref EXCEPT ![t].stop = TRUE,
                          ![t].pc = IF @ = "run" THEN "done" ELSE @]
    /\ IF FixPendingCreateGuard /\ ref[t].creates > 0
       THEN /\ SetOwn(t, [o EXCEPT !.pc = "abort", !.active = FALSE])
            /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(OwnTag(t), t, exp, CommittedRec)
            /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                   !.commitWrite = "InFlight",
                                   !.commitCreate = ~o.pendObs,
                                   !.sawPending = o.pendObs])
    /\ UNCHANGED <<leaf, rec, peer, gc, hist>>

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
    /\ UNCHANGED <<leaf, rec, msgs, budget, ref, peer, gc, hist>>

OwnerCommitInDoubt(t) ==
    /\ own[t].pc = "commitWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "commitRead",
                                !.writeMayLand = TRUE,
                                !.createMayLand = @ \/ own[t].commitCreate])
    /\ UNCHANGED <<leaf, rec, budget, ref, peer, gc, hist>>
    /\ StopWaiting(OwnTag(t))

\* read_in_doubt_commit_before_reclaim: the deadline passes.
OwnerCommitDeadline(t) ==
    /\ own[t].pc = "commitRead"
    /\ own[t].writeMayLand
    /\ SetOwn(t, CommitEnd(own[t], "InDoubt", "Finished", "done"))
    /\ UNCHANGED <<leaf, rec, msgs, budget, ref, peer, gc, hist>>

\* classify_commit_observation on a fresh read of the record.
OwnerCommitRead(t) ==
    LET o == own[t]
        st == rec[t].st
    IN
    /\ o.pc = "commitRead"
    /\ CASE st = "Committed" ->
              SetOwn(t, CommitEnd(o, "Committed", "Finished", "wb")) /\ UNCHANGED <<msgs, budget>>
         [] st \in {"Aborted", "Wounded"} ->
              SetOwn(t, [CommitEnd(o, "Lost", "Lost", "abort") EXCEPT !.recSt = st])
              /\ UNCHANGED <<msgs, budget>>
         [] st = "BlindWounded" /\ o.sawPending /\ FixBlindReadBack ->
              SetOwn(t, CommitEnd(o, "Committed", "Finished", "done")) /\ UNCHANGED <<msgs, budget>>
         [] st = "BlindWounded" /\ o.createMayLand /\ FixBlindReadBack ->
              SetOwn(t, CommitEnd(o, "InDoubt", "Finished", "done")) /\ UNCHANGED <<msgs, budget>>
         [] st = "BlindWounded" ->
              SetOwn(t, [CommitEnd(o, "Lost", "Lost", "abort") EXCEPT !.recSt = st])
              /\ UNCHANGED <<msgs, budget>>
         [] st = "Missing" ->
              SetOwn(t, CommitEnd(o, "InDoubt", "Finished", "done")) /\ UNCHANGED <<msgs, budget>>
         [] st = "Pending" ->
              /\ Send(OwnTag(t), t, PendingRec, CommittedRec)
              /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                     !.commitCreate = FALSE, !.sawPending = TRUE,
                                     !.pendObs = TRUE])
    /\ UNCHANGED <<leaf, rec, ref, peer, gc, hist>>

\* AlgoCore::write_back, from the current leaf.
OwnerWriteBack(t) ==
    LET o == own[t] IN
    /\ o.pc = "wb"
    /\ IF Names(leaf, t)
       THEN /\ Send(OwnTag(t), "leaf", leaf, Bump(WriteBack(leaf, t, WriteKeys)))
            /\ SetOwn(t, [o EXCEPT !.pc = "wbWait", !.rep = "none"])
       ELSE /\ SetOwn(t, [o EXCEPT !.pc = "done"])
            /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, rec, ref, peer, gc, hist>>

OwnerWriteBackEnd(t) ==
    /\ own[t].pc = "wbWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wb"])
    /\ UNCHANGED <<leaf, rec, budget, ref, peer, gc, hist>>
    /\ StopWaiting(OwnTag(t))

\* OwnerLifecycle::close with OwnerCloseReason::OwnerAbort.
OwnerClose(t) ==
    LET o == own[t]
        guarded == ~o.active /\ ~o.unresolved
        started == o.commitWrite # "NotStarted"
        fenced == \/ o.commitWrite = "NotStarted"
                  \/ ~o.commitCreateMayLand /\ (o.commitWrite = "Lost" \/ o.recSt = "Wounded")
        trans == IF started /\ o.recSt \notin {"Wounded", "BlindWounded"}
                 THEN IF guarded THEN "PreserveCommit" ELSE "WoundIfPresent"
                 ELSE IF guarded /\ fenced THEN "Acknowledge" ELSE "EnsureWounded"
    IN
    /\ o.pc = "abort"
    /\ SetOwn(t, [o EXCEPT !.pc = IF trans = "PreserveCommit" THEN "done" ELSE "abortStep",
                           !.trans = trans])
    /\ ref' = [ref EXCEPT ![t].stop = TRUE,
                          ![t].pc = IF @ = "run" THEN "done" ELSE @]
    /\ UNCHANGED <<leaf, rec, msgs, budget, peer, gc, hist>>

\* advance_abort_transition with classify_abort_observation, on a fresh read.
OwnerAbortStep(t) ==
    LET o == own[t]
        r == rec[t]
        target ==
            IF o.trans = "Acknowledge" THEN "Aborted"
            ELSE IF r.st = "Missing" THEN "BlindWounded" ELSE "Wounded"
        settled ==
            \/ o.trans = "WoundIfPresent" /\ r.st = "Missing"
            \/ target = "Aborted" /\ r.st \in {"Aborted", "Committed"}
            \/ target = "Wounded" /\ r.st \in FinalStatuses
        new == IF target = "Aborted" THEN AbortedRec ELSE WoundRec(target)
    IN
    /\ o.pc = "abortStep"
    /\ IF settled
       THEN SetOwn(t, [o EXCEPT !.pc = "done"]) /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(OwnTag(t), t, r, new)
            /\ SetOwn(t, [o EXCEPT !.pc = "abortWait", !.rep = "none"])
    /\ UNCHANGED <<leaf, rec, ref, peer, gc, hist>>

OwnerAbortEnd(t) ==
    /\ own[t].pc = "abortWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = IF own[t].rep = "ok" THEN "done" ELSE "abortStep"])
    /\ UNCHANGED <<leaf, rec, budget, ref, peer, gc, hist>>
    /\ StopWaiting(OwnTag(t))

-----------------------------------------------------------------------------
(* Lease refresher: refresh_pending and write_pending in monitor.rs. It    *)
(* creates the pending record. A refresh of the timestamp is not modelled. *)

RefCreate(t) ==
    /\ ref[t].pc = "run"
    /\ ~own[t].pendObs
    /\ Send(RefTag(t), t, Missing, PendingRec)
    /\ ref' = [ref EXCEPT ![t].pc = "wait", ![t].rep = "none",
                          ![t].creates = @ + 1]
    /\ UNCHANGED <<leaf, rec, own, peer, gc, hist>>

\* A create that landed or was rejected leaves the count of creates that can
\* land (write_pending). The refresher keeps the observation in a later step.
RefReply(t) ==
    /\ ref[t].pc = "wait"
    /\ ref[t].rep # "none"
    /\ ref' = [ref EXCEPT ![t].pc = "observe", ![t].creates = @ - 1]
    /\ UNCHANGED <<leaf, rec, msgs, budget, own, peer, gc, hist>>

\* record_durable_observation of the create, or of a fresh read after a
\* rejection.
RefObserve(t) ==
    LET st == rec[t].st IN
    /\ ref[t].pc = "observe"
    /\ ref' = [ref EXCEPT ![t].pc = "done"]
    /\ IF ref[t].rep = "ok" \/ st = "Pending"
       THEN SetOwn(t, [own[t] EXCEPT !.pendObs = TRUE])
       ELSE SetOwn(t, [own[t] EXCEPT !.recSt = IF st \in {"Wounded", "BlindWounded"}
                                               THEN st ELSE @])
    /\ UNCHANGED <<leaf, rec, msgs, budget, peer, gc, hist>>

\* An in-doubt create stays in the count. The next cycle sends it again.
RefInDoubt(t) ==
    /\ ref[t].pc = "wait"
    /\ ref' = [ref EXCEPT ![t].pc = IF ref[t].stop THEN "done" ELSE "run"]
    /\ UNCHANGED <<leaf, rec, budget, own, peer, gc, hist>>
    /\ StopWaiting(RefTag(t))

-----------------------------------------------------------------------------
(* Peer: a writer on another instance that needs a key that t holds        *)
(* (resolve_and_lock in tlocker.rs). Its leaf observation can be stale.   *)
(* The lease of a pending holder can expire at any step.                   *)

PeerObserve ==
    /\ peer.pc = "idle"
    /\ \E t \in Tx : Names(leaf, t)
    /\ peer' = [pc |-> "seen", leaf |-> leaf]
    /\ UNCHANGED <<leaf, rec, msgs, budget, own, ref, gc, hist>>

PeerResolve(t, k) ==
    LET l == peer.leaf
        r == rec[t]
    IN
    /\ peer.pc = "seen"
    /\ t \in l.lk[k]
    /\ CASE r.st = "Missing"   -> Send(Orphan, t, Missing, WoundRec("BlindWounded"))
         [] r.st = "Pending"   -> Send(Orphan, t, r, WoundRec("Wounded"))
         [] r.st = "Committed" -> Send(Orphan, "leaf", l, Bump(HelpForward(l, t, k, r.writes)))
         \* Remove every lock of a holder with an abort-side status
         \* (sweep_aborted_holders).
         [] OTHER              -> Send(Orphan, "leaf", l, Bump(RemoveLocks(l, t, Keys)))
    /\ peer' = [peer EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, rec, own, ref, gc, hist>>

\* Another identity writes a free key and commits. It takes and releases its
\* lock in one step, and its record stays.
OtherWrite(k) ==
    /\ k \in WriteKeys
    /\ leaf.lk[k] = {}
    /\ leaf.wr[k] # Other
    /\ leaf' = Bump([leaf EXCEPT !.wr[k] = Other])
    /\ UNCHANGED <<rec, msgs, budget, own, ref, peer, gc, hist>>

-----------------------------------------------------------------------------
(* GC: filter_candidate, reclaim_committed, reclaim_aborted in gc.rs.      *)
(* The retention period does not count for safety, so GC can check at any *)
(* step (ADR-079).                                                         *)

\* Read the status. Only a Committed or Aborted record is a candidate.
GcRead(t) ==
    /\ gc.pc = "idle"
    /\ rec[t].st \in {"Committed", "Aborted"}
    /\ gc' = [gc EXCEPT !.pc = "check", !.t = t, !.obs = rec[t]]
    /\ UNCHANGED <<leaf, rec, msgs, budget, own, ref, peer, hist>>

\* entries_referenced, at a barrier after the status read.
GcCheck ==
    LET t == gc.t
        r == gc.obs
        referenced == \E k \in r.writes : leaf.wr[k] = t \/ t \in leaf.lk[k]
    IN
    /\ gc.pc = "check"
    /\ gc' = [gc EXCEPT !.pc = IF r.st = "Committed" /\ referenced THEN "idle" ELSE "release"]
    /\ UNCHANGED <<leaf, rec, msgs, budget, own, ref, peer, hist>>

\* release_locks: remove each listed lock that the leaf still shows.
GcRelease ==
    LET t == gc.t
        r == gc.obs
        listed == IF r.st = "Committed" THEN r.locks \ r.writes ELSE r.locks
        held == {k \in listed : t \in leaf.lk[k]}
    IN
    /\ gc.pc = "release"
    /\ IF held = {}
       THEN gc' = [gc EXCEPT !.pc = "delete"] /\ UNCHANGED <<msgs, budget>>
       ELSE /\ Send(GcTag, "leaf", leaf, Bump(RemoveLocks(leaf, t, held)))
            /\ gc' = [gc EXCEPT !.pc = "relWait", !.rep = "none"]
    /\ UNCHANGED <<leaf, rec, own, ref, peer, hist>>

\* A rejected removal loads again. An in-doubt one ends the check.
GcReleaseEnd ==
    /\ gc.pc = "relWait"
    /\ \/ gc.rep = "ok" /\ gc' = [gc EXCEPT !.pc = "delete"]
       \/ gc.rep = "rej" /\ gc' = [gc EXCEPT !.pc = "release"]
       \/ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, rec, budget, own, ref, peer, hist>>
    /\ StopWaiting(GcTag)

\* Delete the exact revision that the status read saw.
GcDelete ==
    /\ gc.pc = "delete"
    /\ Send(Orphan, gc.t, gc.obs, Missing)
    /\ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, rec, own, ref, peer, hist>>

-----------------------------------------------------------------------------
Next ==
    \/ \E m \in DOMAIN msgs : Land(m) \/ Drop(m)
    \/ \E t \in Tx :
        \/ OwnerStart(t) \/ OwnerLockReply(t) \/ OwnerLockInDoubt(t)
        \/ OwnerReload(t) \/ OwnerFenceEnd(t) \/ OwnerGiveUp(t)
        \/ OwnerCommit(t) \/ OwnerCommitReply(t) \/ OwnerCommitInDoubt(t)
        \/ OwnerCommitDeadline(t) \/ OwnerCommitRead(t)
        \/ OwnerWriteBack(t) \/ OwnerWriteBackEnd(t)
        \/ OwnerClose(t) \/ OwnerAbortStep(t) \/ OwnerAbortEnd(t)
        \/ RefCreate(t) \/ RefReply(t) \/ RefObserve(t) \/ RefInDoubt(t)
        \/ GcRead(t)
        \/ \E k \in Keys : PeerResolve(t, k)
    \/ PeerObserve
    \/ \E k \in Keys : OtherWrite(k)
    \/ GcCheck \/ GcRelease \/ GcReleaseEnd \/ GcDelete

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants *)

\* I1: a holder on the leaf has a record, unless the record was never
\* written (the owner can stop before its lazy create).
NoHolderWithoutRecord ==
    \A t \in Tx : Names(leaf, t) => rec[t].st # "Missing" \/ ~hist[t].written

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

-----------------------------------------------------------------------------
(* Reachability. Each of these must fail on the base model. A failure      *)
(* shows that the model reaches the state, so that an invariant that holds *)
(* does not hold only because the state is out of reach.                   *)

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

TypeOK ==
    /\ budget \in 0..MaxMsgs
    /\ \A t \in Tx : rec[t].st \in {"Missing", "Pending"} \cup FinalStatuses
=============================================================================
