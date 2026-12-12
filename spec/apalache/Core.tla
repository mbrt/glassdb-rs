------------------------------- MODULE Core -------------------------------
(***************************************************************************)
(* The phase 1 slice of the record lifecycle, for the inductive proof of   *)
(* NoHolderWithoutRecord (see CoreLemmas.tla and the proof section of      *)
(* docs/guides/formal-model.md).                                           *)
(*                                                                         *)
(* It is spec/tla/RecordLifecycle.tla at commit 2ff759b02: one identity    *)
(* that locks two keys of one leaf, its record, peers, and GC. It differs  *)
(* from that commit only so that Apalache can type it, and so that the     *)
(* proof stays small:                                                      *)
(*   - the constants are definitions, and the identity is the string "t1";*)
(*   - a message has one shape, with a leaf part and a record part;        *)
(*   - an absent leaf observation is a leaf with node sequence -1;         *)
(*   - the mutations in flight are a set, not a bag. Two equal leaf        *)
(*     mutations can never both land, and a second copy of a record        *)
(*     mutation can only write a record again, so the set loses no         *)
(*     violation of NoHolderWithoutRecord;                                 *)
(*   - the owner keeps only Wounded and BlindWounded as its record state,  *)
(*     and the commit read-back has exclusive guards, as in the main model;*)
(*   - a history flag records an Aborted record.                           *)
(*                                                                         *)
(* The slice does not follow later changes to the main model by itself.    *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

Tx == {"t1"}
\* The bound of the TLC check of the lemmas. The Apalache proof has no bound
\* on the history, so it does not use it.
MaxMsgs == 7
FixBlindReadBack == TRUE
FixNodeSeq == TRUE
FixInDoubtUnresolved == TRUE
FixPendingCreateGuard == TRUE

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
NoLeaf == [lk |-> [k \in Keys |-> {}], wr |-> [k \in Keys |-> NoWriter], seq |-> -1]

\* Each replace of a node gives it a new node sequence (ADR-105). Without the
\* fix, a node holds no sequence, and an earlier state can come back.
\* @type: ($leaf) => $leaf;
Bump(l) == IF FixNodeSeq THEN [l EXCEPT !.seq = @ + 1] ELSE l

\* @type: ($leaf, Str) => $leaf;
AddLocks(l, t) == [l EXCEPT !.lk = [k \in Keys |-> l.lk[k] \cup {t}]]
\* @type: ($leaf, Str, Set(Str)) => $leaf;
RemoveLocks(l, t, ks) ==
    [l EXCEPT !.lk = [k \in Keys |-> IF k \in ks THEN l.lk[k] \ {t} ELSE l.lk[k]]]
\* A write-back replaces each lock of t on a key that it wrote with t as the
\* writer, and releases its other locks, in one CAS.
\* @type: ($leaf, Str, Set(Str)) => $leaf;
WriteBack(l, t, writes) ==
    [lk |-> [k \in Keys |-> l.lk[k] \ {t}],
     wr |-> [k \in Keys |-> IF k \in writes /\ t \in l.lk[k] THEN t ELSE l.wr[k]],
     seq |-> l.seq]
\* A help-forward resolves one key of a committed holder.
\* @type: ($leaf, Str, Str, Set(Str)) => $leaf;
HelpForward(l, t, k, writes) ==
    [l EXCEPT !.lk[k] = @ \ {t}, !.wr[k] = IF k \in writes THEN t ELSE @]
\* @type: ($leaf, Str) => Bool;
Holds(l, t) == \A k \in Keys : t \in l.lk[k]
\* @type: ($leaf, Str) => Bool;
Names(l, t) == \E k \in Keys : t \in l.lk[k]

-----------------------------------------------------------------------------
\* @typeAlias: leaf = { lk: Str -> Set(Str), wr: Str -> Str, seq: Int };
\* @typeAlias: rec = { st: Str, locks: Set(Str), writes: Set(Str) };
\* @typeAlias: msg = { from: <<Str, Str>>, obj: Str, lexp: $leaf, lnew: $leaf, rexp: $rec, rnew: $rec };
\* @typeAlias: own = { pc: Str, rep: Str, leaf: $leaf, exp: $leaf, inDoubt: $leaf, active: Bool, unresolved: Bool, pendObs: Bool, commitWrite: Str, commitCreate: Bool, sawPending: Bool, createMayLand: Bool, writeMayLand: Bool, commitCreateMayLand: Bool, recSt: Str, trans: Str, outcome: Str };
\* @typeAlias: hist = { written: Bool, committed: Bool, aborted: Bool, abortSide: Bool, final: Bool, pendingAfterFinal: Bool, pendingAfterCommit: Bool };
Core_aliases == TRUE

VARIABLES
    \* @type: $leaf;
    leaf,
    \* @type: Str -> $rec;
    rec,
    \* @type: Set($msg);
    msgs,
    \* @type: Int;
    budget,
    \* @type: Str -> $own;
    own,
    \* @type: Str -> { pc: Str, rep: Str, creates: Int, stop: Bool };
    ref,
    \* @type: { pc: Str, leaf: $leaf };
    peer,
    \* @type: { pc: Str, t: Str, obs: $rec, rep: Str };
    gc,
    \* @type: Str -> $hist;
    hist

vars == <<leaf, rec, msgs, budget, own, ref, peer, gc, hist>>

\* The sender of a mutation. A sender waits for at most one mutation. When it
\* stops waiting, its mutation becomes an orphan, which can still land.
\* @type: (Str) => <<Str, Str>>;
OwnTag(t) == <<"own", t>>
\* @type: (Str) => <<Str, Str>>;
RefTag(t) == <<"ref", t>>
\* @type: <<Str, Str>>;
GcTag == <<"gc", "">>
\* @type: <<Str, Str>>;
Orphan == <<"orphan", "">>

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
    /\ msgs = {}
    /\ budget = MaxMsgs
    /\ own = [t \in Tx |-> InitOwner]
    /\ ref = [t \in Tx |-> InitRef]
    /\ peer = [pc |-> "idle", leaf |-> InitLeaf]
    /\ gc = [pc |-> "idle", t |-> CHOOSE t \in Tx : TRUE, obs |-> Missing, rep |-> "none"]
    /\ hist = [t \in Tx |-> [written |-> FALSE, committed |-> FALSE, aborted |-> FALSE,
                             abortSide |-> FALSE, final |-> FALSE,
                             pendingAfterFinal |-> FALSE,
                             pendingAfterCommit |-> FALSE]]


\* A bag keeps two equal mutations in flight as two copies.
\* The sender from sends a mutation of the leaf, or of a record.
\* @type: ($msg) => Bool;
SendMsg(m) ==
    /\ budget > 0
    /\ msgs' = msgs \cup {m}
    /\ budget' = budget - 1
\* @type: (<<Str, Str>>, $leaf, $leaf) => Bool;
SendL(from, exp, new) ==
    SendMsg([from |-> from, obj |-> "leaf", lexp |-> exp, lnew |-> new, rexp |-> Missing, rnew |-> Missing])
\* @type: (<<Str, Str>>, Str, $rec, $rec) => Bool;
SendR(from, t, exp, new) ==
    SendMsg([from |-> from, obj |-> t, lexp |-> NoLeaf, lnew |-> NoLeaf, rexp |-> exp, rnew |-> new])

\* The sender stops waiting. The result is in doubt. A sender has at most one
\* mutation in flight under its own tag.
\* @type: (<<Str, Str>>) => Bool;
StopWaiting(from) ==
    msgs' = {IF m.from = from THEN [m EXCEPT !.from = Orphan] ELSE m : m \in msgs}

-----------------------------------------------------------------------------
(* Backend *)

\* A mutation lands. Its sender gets the result, unless it stopped waiting.
\* @type: ($msg) => Bool;
Land(m) ==
    LET ok == IF m.obj = "leaf" THEN leaf = m.lexp ELSE rec[m.obj] = m.rexp
        rep == IF ok THEN "ok" ELSE "rej"
    IN
    /\ msgs' = msgs \ {m}
    /\ IF ok /\ m.obj = "leaf" THEN leaf' = m.lnew ELSE leaf' = leaf
    /\ IF ok /\ m.obj # "leaf"
       THEN /\ rec' = [rec EXCEPT ![m.obj] = m.rnew]
            /\ hist' = [hist EXCEPT ![m.obj] =
                 [written |-> @.written \/ m.rnew.st # "Missing",
                  committed |-> @.committed \/ m.rnew.st = "Committed",
                  aborted |-> @.aborted \/ m.rnew.st = "Aborted",
                  abortSide |-> @.abortSide \/ m.rnew.st \in {"Aborted", "Wounded"},
                  final |-> @.final \/ m.rnew.st \in FinalStatuses,
                  pendingAfterFinal |-> @.pendingAfterFinal \/
                                        (m.rnew.st = "Pending" /\ @.final),
                  pendingAfterCommit |-> @.pendingAfterCommit \/
                                         (m.rnew.st = "Pending" /\ @.committed)]]
       ELSE UNCHANGED <<rec, hist>>
    /\ own' = [t \in Tx |-> IF m.from = OwnTag(t) THEN [own[t] EXCEPT !.rep = rep] ELSE own[t]]
    /\ ref' = [t \in Tx |-> IF m.from = RefTag(t) THEN [ref[t] EXCEPT !.rep = rep] ELSE ref[t]]
    /\ gc' = IF m.from = GcTag THEN [gc EXCEPT !.rep = rep] ELSE gc
    /\ UNCHANGED <<budget, peer>>

\* A mutation never lands.
\* @type: ($msg) => Bool;
Drop(m) ==
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<leaf, rec, budget, own, ref, peer, gc, hist>>

-----------------------------------------------------------------------------
(* Owner. Maps to the commit pass in glassdb-trans/src/algo.rs, the leaf  *)
(* coordinator round in leaf_coord.rs, and the owner lifecycle in          *)
(* monitor.rs.                                                             *)

\* @type: (Str, $own) => Bool;
SetOwn(t, o) == own' = [own EXCEPT ![t] = o]

\* Sends a lock CAS from the leaf l. The owner lists the locks before it
\* sends the CAS (ADR-095), so its records name them.
\* @type: (Str, $own, $leaf) => Bool;
SendLock(t, o, l) ==
    /\ SendL(OwnTag(t), l, Bump(AddLocks(l, t)))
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
       THEN /\ SendL(OwnTag(t), l, Bump(l))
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
       ELSE /\ SendR(OwnTag(t), t, exp, CommittedRec)
            /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                   !.commitWrite = "InFlight",
                                   !.commitCreate = ~o.pendObs,
                                   !.sawPending = o.pendObs])
    /\ UNCHANGED <<leaf, rec, peer, gc, hist>>

\* The end of persist_committed_record, and of the commit pass.
\* @type: ($own, Str, Str, Str) => $own;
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
              SetOwn(t, [CommitEnd(o, "Lost", "Lost", "abort") EXCEPT !.recSt = IF st \in {"Wounded", "BlindWounded"} THEN st ELSE @])
              /\ UNCHANGED <<msgs, budget>>
         [] st = "BlindWounded" ->
              /\ SetOwn(t, IF o.sawPending /\ FixBlindReadBack
                           THEN CommitEnd(o, "Committed", "Finished", "done")
                           ELSE IF o.createMayLand /\ FixBlindReadBack
                           THEN CommitEnd(o, "InDoubt", "Finished", "done")
                           ELSE [CommitEnd(o, "Lost", "Lost", "abort") EXCEPT !.recSt = "BlindWounded"])
              /\ UNCHANGED <<msgs, budget>>
         [] st = "Missing" ->
              SetOwn(t, CommitEnd(o, "InDoubt", "Finished", "done")) /\ UNCHANGED <<msgs, budget>>
         [] st = "Pending" ->
              /\ SendR(OwnTag(t), t, PendingRec, CommittedRec)
              /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                     !.commitCreate = FALSE, !.sawPending = TRUE,
                                     !.pendObs = TRUE])
    /\ UNCHANGED <<leaf, rec, ref, peer, gc, hist>>

\* AlgoCore::write_back, from the current leaf.
OwnerWriteBack(t) ==
    LET o == own[t] IN
    /\ o.pc = "wb"
    /\ IF Names(leaf, t)
       THEN /\ SendL(OwnTag(t), leaf, Bump(WriteBack(leaf, t, WriteKeys)))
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
       ELSE /\ SendR(OwnTag(t), t, r, new)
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
    /\ SendR(RefTag(t), t, Missing, PendingRec)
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
    /\ CASE r.st = "Missing"   -> SendR(Orphan, t, Missing, WoundRec("BlindWounded"))
         [] r.st = "Pending"   -> SendR(Orphan, t, r, WoundRec("Wounded"))
         [] r.st = "Committed" -> SendL(Orphan, l, Bump(HelpForward(l, t, k, r.writes)))
         \* Remove every lock of a holder with an abort-side status
         \* (sweep_aborted_holders).
         [] OTHER              -> SendL(Orphan, l, Bump(RemoveLocks(l, t, Keys)))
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
       ELSE /\ SendL(GcTag, leaf, Bump(RemoveLocks(leaf, t, held)))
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
    /\ SendR(Orphan, gc.t, gc.obs, Missing)
    /\ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, rec, own, ref, peer, hist>>

-----------------------------------------------------------------------------
Next ==
    \/ \E m \in msgs : Land(m) \/ Drop(m)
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
