---------------------------- MODULE RecordLemmas ----------------------------
(***************************************************************************)
(* The inductive invariant IndInv of Safety on a slice of                  *)
(* spec/tla/RecordLifecycle.tla (SliceConstants): one key identity, one    *)
(* lock stage, and no preemption, reader, helper, or claim. IndInv is a    *)
(* type invariant, the properties, and the lemmas that make it inductive.  *)
(* IndInv also implies MembershipStep in each step.                        *)
(* hack/tla/prove.sh checks with Apalache that Init implies IndInv and     *)
(* that each step operator A_x keeps it (RecordInd.tla). TLC checks that   *)
(* IndInv holds in each reachable state of the slice, and that the step    *)
(* operators cover Next (RecordLemmas.cfg).                                *)
(***************************************************************************)
EXTENDS RecordLifecycle

SliceModel ==
    /\ KeyTx = {"t1"}
    /\ ClaimTx = {}
    /\ LockStages = 1
    /\ LocalPreempt = FALSE
    /\ Replay = TRUE
    /\ LateStatus = FALSE
    /\ Reads = 0
    /\ Helper = FALSE
    /\ MaxOthers = 1
    /\ FixBlindReadBack = TRUE
    /\ FixNodeSeq = TRUE
    /\ FixInDoubtUnresolved = TRUE
    /\ FixPendingCreateGuard = TRUE
    /\ FixNoStageForFinal = TRUE
    /\ FixOpBeforeClaim = TRUE
    /\ FixClaimSeq = TRUE
    /\ FixGateFence = TRUE
    /\ FixGateListed = TRUE
    /\ FixNoValueRule = TRUE
    /\ FixFinalRecordReclaimed = TRUE
    /\ FixResolveAgain = TRUE
    /\ FixHelpReclaimed = TRUE
    /\ FixNoAckDuringCommit = TRUE

\* MaxMsgs bounds only the runs of TLC: the proof takes any budget.
SliceConstants == SliceModel /\ MaxMsgs = 7

\* The configs for TLC must set the constants of the slice.
ASSUME SliceModel

Writers == Tx \cup Others \cup {NoWriter}
Statuses == {"Missing", "Pending"} \cup FinalStatuses

\* @type: ($leaf) => Bool;
LeafOK(l) ==
    /\ DOMAIN l.lk = Slots
    /\ DOMAIN l.wr = Keys
    /\ \A s \in Slots : l.lk[s] \subseteq Tx
    /\ \A k \in Keys : l.wr[k] \in Writers
    /\ l.seq >= 0

\* @type: ($leaf) => Bool;
LeafOrNone(l) == LeafOK(l) \/ l = NoLeaf

\* @type: ($rec) => Bool;
RecOK(r) == r.st \in Statuses /\ r.locks \subseteq Slots /\ r.writes \subseteq WriteKeys

Tags == {OwnTag(t) : t \in Tx} \cup {RefTag(t) : t \in Tx} \cup {PreTag(t) : t \in Tx} \cup {GcTag, Orphan}

\* @type: ($msg) => Bool;
MsgOK(m) ==
    /\ m.from \in Tags
    /\ m.obj \in {"leaf"} \cup Tx
    /\ m.nexp = NoNode /\ m.nnew = NoNode
    /\ m.copy >= 1
    /\ IF m.obj = "leaf"
       THEN LeafOK(m.lexp) /\ LeafOK(m.lnew) /\ m.rexp = Missing /\ m.rnew = Missing
       ELSE m.lexp = NoLeaf /\ m.lnew = NoLeaf /\ RecOK(m.rexp) /\ RecOK(m.rnew)

OwnPCs == {"init", "lockWait", "reload", "fenceWait", "locked", "replay", "commitWait", "commitRead",
           "wb", "wbWait", "abort", "abortStep", "abortWait", "done"}
Reps == {"none", "ok", "rej"}

\* @type: ($own) => Bool;
OwnOK(o) ==
    /\ o.pc \in OwnPCs
    /\ o.rep \in Reps
    /\ LeafOK(o.leaf) /\ LeafOrNone(o.exp) /\ LeafOrNone(o.inDoubt)
    /\ o.stage = 1 /\ o.node = InitNode /\ o.nexp = NoNode /\ o.nInDoubt = NoNode
    /\ o.admission \in {"open", "closed"} /\ ~o.mayLand
    /\ o.commitWrite \in {"NotStarted", "InFlight", "Finished", "Lost"}
    /\ o.recSt \in {"Other", "Wounded", "BlindWounded"}
    /\ o.trans \in {"none", "PreserveCommit", "WoundIfPresent", "Acknowledge", "EnsureWounded"}
    /\ o.outcome \in {"none", "Committed", "Lost", "InDoubt"}

TypeInv ==
    /\ LeafOK(leaf)
    /\ DOMAIN rec = Tx /\ \A t \in Tx : RecOK(rec[t])
    /\ \A m \in msgs : MsgOK(m)
    /\ budget >= 0
    /\ DOMAIN own = Tx /\ \A t \in Tx : OwnOK(own[t])
    /\ DOMAIN ref = Tx
    /\ \A t \in Tx : /\ ref[t].pc \in {"off", "run", "wait", "observe", "done"}
                     /\ ref[t].rep \in Reps /\ ref[t].creates >= 0
    /\ peer.pc \in {"idle", "seen"} /\ LeafOK(peer.leaf)
    /\ gc.pc \in {"idle", "check", "release", "relWait", "releaseGate", "relGateWait", "delete"}
    /\ gc.t \in Tx /\ RecOK(gc.obs) /\ gc.rep \in Reps /\ gc.pinDone \subseteq Tx
    /\ DOMAIN hist = Tx
    \* The copies of one content are numbered 1..k (Copies).
    /\ \A m \in msgs : m.copy > 1 => [m EXCEPT !.copy = m.copy - 1] \in msgs

Safety == NoHolderWithoutRecord /\ OutcomeAgreesWithHistory /\ FinalStatusStable /\ NoPendingAfterCommit

T == "t1"
LMsgs == {m \in msgs : m.obj = "leaf"}
RMsgs == {m \in msgs : m.obj = T}
\* @type: ($leaf) => Set(Str);
TLocks(l) == {s \in Slots : T \in l.lk[s]}
\* A past leaf state: never newer than the leaf, and equal to it at the same
\* node sequence.
\* @type: ($leaf) => Bool;
Past(l) == l.seq <= leaf.seq /\ (l.seq = leaf.seq => l = leaf)
\* @type: ($msg) => Bool;
Adding(m) == ~(TLocks(m.lnew) \subseteq TLocks(m.lexp))
\* @type: ($msg) => Bool;
Live(m) == m.lexp = leaf
\* @type: ($msg) => Bool;
PendingCreate(m) == m.rexp = Missing /\ m.rnew.st = "Pending"
LiveAdding == \E m \in LMsgs : Live(m) /\ Adding(m)
OW == own[T]
Lock1 == {"lockWait", "reload", "fenceWait"}
Waiting == {"lockWait", "fenceWait", "commitWait", "wbWait", "abortWait"}

\* S1: each leaf mutation moves the node sequence by one, from a past state.
S1 == \A m \in LMsgs : m.lnew.seq = m.lexp.seq + 1 /\ Past(m.lexp)
\* S2: the observations of the owner and the peer are past states.
S2 == /\ Past(OW.leaf) /\ Past(peer.leaf)
      /\ (OW.exp # NoLeaf => Past(OW.exp))
      /\ (OW.inDoubt # NoLeaf => Past(OW.inDoubt))
      \* A reply "ok" to the lock CAS means that the leaf passed through the
      \* state that the CAS wrote.
      /\ (OW.pc = "lockWait" /\ OW.rep = "ok" =>
            Past(Bump(AddLocks(OW.exp, T, PlanSlots(OW.exp, 1)))))
\* S3: only a lock CAS of the owner adds locks of T.
S3 == \A m \in LMsgs : Adding(m) => m.lnew = Bump(AddLocks(m.lexp, T, PlanSlots(m.lexp, 1)))
\* S4: the owner knows each adding CAS that can land, or it is unresolved.
S4 == \A m \in LMsgs : (Live(m) /\ Adding(m)) =>
        \/ OW.unresolved
        \/ /\ OW.active /\ OW.pc \in Lock1
           /\ \/ m.lexp = OW.inDoubt
              \/ OW.pc = "lockWait" /\ m.lexp = OW.exp /\ OW.rep = "none"
\* S5: an adding CAS that can land blocks every final record.
S5 == LiveAdding =>
       (/\ ~hist[T].committed /\ ~hist[T].aborted
        /\ OW.commitWrite = "NotStarted"
        /\ OW.trans # "Acknowledge"
        /\ \A m \in RMsgs : m.rnew.st \notin {"Committed", "Aborted"})
\* S6: the owner state machine.
S6 == /\ (OW.pc = "lockWait" => OW.inDoubt = NoLeaf)
      /\ (OW.pc \in Lock1 => OW.active /\ ~OW.unresolved /\ OW.commitWrite = "NotStarted" /\ OW.trans = "none")
      /\ (OW.pc = "lockWait" /\ OW.rep # "none" => OW.exp.seq < leaf.seq)
      /\ (OW.pc = "init" => ~OW.active /\ ~OW.unresolved /\ OW.trans = "none")
      /\ (OW.pc \notin {"init"} \cup Lock1 => ~OW.active \/ OW.pc \in {"locked", "commitWait", "commitRead"})
      /\ (OW.trans = "Acknowledge" => ~OW.unresolved)
      /\ (OW.pc \in {"locked", "replay", "commitWait", "commitRead", "wb", "wbWait"} => ~OW.unresolved)
\* S7: at most one mutation under each sender tag, and only while it waits.
S7 == /\ \A m1, m2 \in msgs :
           (m1.from = m2.from /\ m1.from # Orphan) => m1 = m2
      /\ \A m \in msgs : m.from = OwnTag(T) =>
           (/\ OW.pc \in Waiting /\ OW.rep = "none"
            /\ (OW.pc = "lockWait" => m.obj = "leaf" /\ m.lexp = OW.exp /\ m.lnew = Bump(AddLocks(OW.exp, T, PlanSlots(OW.exp, 1))))
            /\ (OW.pc = "fenceWait" => m.obj = "leaf" /\ m.lnew = Bump(m.lexp))
            /\ (OW.pc \in {"commitWait", "abortWait"} => m.obj = T)
            /\ (OW.pc = "commitWait" => m.rnew = CommittedRec(T))
            /\ (OW.pc = "abortWait" => m.rnew.st \in {"Aborted", "Wounded", "BlindWounded"})
            /\ (OW.pc = "wbWait" => m.obj = "leaf" /\ ~Adding(m)))
      /\ \A m \in msgs : m.from = GcTag => gc.pc = "relWait" /\ gc.rep = "none" /\ m.obj = "leaf"
      /\ \A m \in msgs : m.from = RefTag(T) =>
           ref[T].pc = "wait" /\ ref[T].rep = "none" /\ m.obj = T /\ PendingCreate(m)
      /\ \A m \in RMsgs : m.from = OwnTag(T) =>
           m.rnew.st \in {"Committed", "Aborted", "Wounded", "BlindWounded"}
\* H: a record is gone only after a final record, and GC observed one.
H == /\ (rec[T].st = "Missing" /\ hist[T].written) => (hist[T].committed \/ hist[T].aborted)
     /\ rec[T].st = "Committed" => hist[T].committed
     /\ rec[T].st = "Aborted" => hist[T].aborted
     /\ rec[T].st # "Missing" => hist[T].written
     /\ (hist[T].committed \/ hist[T].aborted \/ hist[T].abortSide) => hist[T].written
     /\ rec[T].st = "Wounded" => hist[T].abortSide
     /\ (hist[T].aborted /\ OW.commitWrite # "NotStarted") =>
          rec[T].st \in {"Aborted", "Missing", "BlindWounded"}
     /\ (gc.pc # "idle" /\ gc.obs.st \in {"Wounded", "BlindWounded"}) =>
          gc.pc \in {"release", "relWait", "releaseGate", "relGateWait", "delete"}
     /\ gc.pc # "idle" => (/\ gc.obs.st \in {"Committed", "Aborted", "Wounded", "BlindWounded"}
                           /\ (gc.obs.st = "Committed" => hist[T].committed)
                           /\ (gc.obs.st = "Aborted" => hist[T].aborted))
     /\ \A m \in RMsgs : m.rnew = Missing =>
           (/\ m.rexp.st \in {"Committed", "Aborted"}
            /\ (m.rexp.st = "Committed" => hist[T].committed)
            /\ (m.rexp.st = "Aborted" => hist[T].aborted))
\* G: GC deletes a record only when T holds no lock.
\* After a final record, no lock of T comes back (S5), so these hold also
\* when the record changed since GC observed it.
\* A release of the pinned lock set of a wound (release_pinned_locks) can be
\* followed by a late lock CAS, so these hold for a final record only.
GcFinal == gc.obs.st \in {"Committed", "Aborted"}
G == /\ (gc.pc \in {"release", "relWait", "releaseGate", "delete"} /\ gc.obs.st = "Committed"
         => T \notin leaf.lk[WKey])
     /\ (gc.pc \in {"releaseGate", "relGateWait", "delete"} /\ GcFinal => TLocks(leaf) = {})
     /\ (gc.pc = "relWait" /\ gc.rep = "ok" /\ GcFinal => TLocks(leaf) = {})
     /\ \A m \in LMsgs : m.from = GcTag => TLocks(m.lnew) = {}
     /\ \A m \in RMsgs : m.rnew = Missing => TLocks(leaf) = {}
\* N: with a final record, no adding CAS can land.
N == rec[T].st \in {"Committed", "Aborted"} => ~LiveAdding

RecShapes == {Missing, PendingRec(T), CommittedRec(T), AbortedRec(T), WoundRec("Wounded"), WoundRec("BlindWounded")}
\* @type: ($leaf) => Bool;
LeafShape(l) == /\ l.wr[LKey] # T
                /\ (l.wr[WKey] = T => hist[T].committed)
\* R: records and leaves take only the shapes that the protocol writes.
R == /\ rec[T] \in RecShapes /\ gc.obs \in RecShapes
     /\ \A m \in RMsgs : m.rexp \in RecShapes /\ m.rnew \in RecShapes
     /\ LeafShape(leaf) /\ LeafShape(OW.leaf) /\ LeafShape(peer.leaf)
     /\ LeafShape(OW.exp) /\ LeafShape(OW.inDoubt)
     /\ \A m \in LMsgs : LeafShape(m.lexp) /\ LeafShape(m.lnew)
\* I: the owner and the refresher before the commit pass starts.
I == /\ OW.pc = "init" => /\ OW = [InitOwner EXCEPT !.leaf = OW.leaf]
                          /\ ref[T] = InitRef
                          /\ TLocks(leaf) = {} /\ TLocks(OW.leaf) = {} /\ TLocks(peer.leaf) = {}
                          /\ \A m \in LMsgs : TLocks(m.lexp) = {} /\ TLocks(m.lnew) = {}
     /\ ref[T].pc = "wait" => ref[T].creates >= 1

PostCommit == {"commitWait", "commitRead", "wb", "wbWait", "abort", "abortStep", "abortWait", "done"}
AbortPCs == {"abortStep", "abortWait", "done"}
\* O: the progress of the owner, and who writes a final record.
O == /\ (OW.pc \in Lock1 \cup {"init", "locked", "replay"} =>
            /\ OW.commitWrite = "NotStarted" /\ OW.outcome = "none" /\ OW.trans = "none"
            /\ ~OW.commitCreate /\ ~OW.sawPending /\ ~OW.createMayLand
            /\ ~OW.writeMayLand /\ ~OW.commitCreateMayLand)
     /\ (OW.pc \in {"commitWait", "commitRead"} =>
            OW.commitWrite = "InFlight" /\ OW.outcome = "none" /\ OW.trans = "none")
     /\ (OW.pc \in {"wb", "wbWait"} =>
            OW.outcome = "Committed" /\ hist[T].committed /\ OW.trans = "none")
     /\ (OW.pc = "abort" => OW.trans = "none")
     /\ (OW.pc \in {"commitWait", "commitRead"} => OW.commitCreate \/ OW.sawPending)
     /\ (OW.trans # "none" => OW.pc \in AbortPCs)
     /\ (OW.trans = "PreserveCommit" => OW.pc = "done")
     /\ (OW.pc \in {"abort"} \cup AbortPCs /\ OW.commitWrite = "Finished" =>
            OW.outcome = "InDoubt" \/ OW.pc = "done")
     /\ (OW.pc \in {"abortStep", "abortWait"} => OW.trans \notin {"none", "PreserveCommit"})
     /\ (OW.commitWrite = "InFlight" => OW.pc \in {"commitWait", "commitRead"})
     /\ (OW.outcome = "Lost" => OW.commitWrite = "Lost")
     /\ (OW.outcome = "none" => OW.commitWrite \in {"NotStarted", "InFlight"})
     /\ (hist[T].committed => OW.commitWrite # "NotStarted" /\ OW.pc \in PostCommit)
     /\ (\A m \in RMsgs : m.rnew.st = "Committed" =>
            OW.commitWrite # "NotStarted" /\ OW.pc \in PostCommit)
     /\ (hist[T].aborted => OW.trans = "Acknowledge")
     /\ (\A m \in RMsgs : m.rnew.st = "Aborted" => OW.trans = "Acknowledge")

\* P: ADR-111. Once the commit write starts, no pending create can land.
P == /\ ref[T].creates >= Cardinality({m \in RMsgs : PendingCreate(m)})
                           + (IF ref[T].pc = "wait" /\ ref[T].rep # "none" THEN 1 ELSE 0)
     /\ OW.commitWrite # "NotStarted" =>
          /\ ref[T].pc \notin {"run", "wait"}
          /\ \A m \in RMsgs : ~PendingCreate(m)
     /\ hist[T].committed => rec[T].st \in {"Committed", "Missing", "BlindWounded"}
     /\ (OW.pc = "commitWait" /\ OW.rep = "ok") => hist[T].committed

\* M: the record transitions that a mutation can apply (relation_to).
M == \A m \in RMsgs :
       /\ (m.rnew.st = "Wounded" => m.rexp = PendingRec(T))
       /\ (m.rnew.st = "BlindWounded" => m.rexp = Missing)
       /\ (m.rnew.st = "Pending" => m.rexp = Missing)
       /\ (m.rnew.st = "Committed" => m.rexp \in {Missing, PendingRec(T)})
       /\ (m.rnew.st = "Aborted" => m.rexp.st \in {"Missing", "Pending", "Wounded", "BlindWounded"})
       /\ (m.rnew = Missing => m.rexp.st \in {"Committed", "Aborted"})

\* Q: the read-back of the commit (classify_commit_observation). After a
\* commit, the owner never takes its commit as lost.
Q == /\ (OW.commitWrite = "Finished" => OW.outcome \in {"Committed", "InDoubt"})
     /\ (OW.commitWrite = "Lost" => OW.outcome = "Lost")
     /\ (hist[T].committed =>
            /\ OW.outcome # "Lost" /\ OW.trans # "Acknowledge" /\ ~hist[T].aborted
            /\ \A m \in RMsgs : m.rnew.st # "Aborted")
     /\ (hist[T].committed /\ OW.pc \in {"commitWait", "commitRead"} =>
            \/ OW.sawPending \/ OW.createMayLand
            \/ OW.pc = "commitWait" /\ OW.rep = "ok")
     /\ \A m \in RMsgs : m.rnew.st = "Committed" =>
            /\ (m.rexp = PendingRec(T) => OW.sawPending)
            /\ (m.rexp = Missing =>
                   \/ OW.createMayLand
                   \/ m.from = OwnTag(T) /\ OW.commitCreate /\ OW.pc = "commitWait")
     \* ADR-080: an acknowledgement after a commit write needs a fenced create.
     /\ (OW.commitWrite \in {"Finished", "Lost"} => OW.commitCreateMayLand = OW.createMayLand)
     /\ (OW.trans = "Acknowledge" => OW.commitWrite = "NotStarted" \/ ~OW.commitCreateMayLand)
     \* ADR-111: after the commit write starts, the record never becomes Pending
     \* again, so a late set_if of the commit cannot land after an abort.
     /\ (OW.commitWrite = "Lost" => rec[T].st # "Pending")
     \* The same for a wound that the owner saw during the commit write. It
     \* replaced the pending record, so the commit did not land before.
     /\ (OW.commitWrite # "NotStarted" /\ OW.recSt = "Wounded" =>
            ~hist[T].committed /\ hist[T].abortSide /\ rec[T].st # "Pending")
     /\ (OW.trans = "Acknowledge" /\ OW.commitWrite = "Finished" => rec[T].st # "Pending")
     \* A seen wound closes admission, and only the owner replaces it.
     /\ (OW.recSt = "Wounded" =>
            /\ OW.admission = "closed"
            /\ OW.trans # "Acknowledge" => rec[T].st = "Wounded")
     \* A lost commit with a create that can land reads back a wound that stays
     \* pinned (ADR-059, ADR-080), so the create never lands.
     /\ (OW.commitWrite = "Lost" /\ OW.createMayLand =>
            rec[T].st = "Wounded" /\ OW.recSt = "Wounded")

\* W: only the acknowledgement of the owner replaces a wound. A pending record
\* that the owner or the refresher wrote or saw goes only to a final record.
\* If it is gone without an acknowledgement, the commit landed.
W == /\ (hist[T].abortSide /\ ~hist[T].aborted /\ ~hist[T].committed =>
            rec[T].st \in {"Wounded", "BlindWounded"})
     /\ (OW.pendObs \/ OW.sawPending \/ (ref[T].pc \in {"wait", "observe"} /\ ref[T].rep = "ok") =>
            /\ hist[T].written
            /\ (OW.trans # "Acknowledge" /\ rec[T].st \in {"Missing", "BlindWounded"} =>
                  hist[T].committed))

\* L: ADR-077. A CAS that removes T from the membership lock removes each of
\* its key locks.
L == \A m \in LMsgs :
       (T \in m.lexp.lk[Mem] /\ T \notin m.lnew.lk[Mem]) => TLocks(m.lnew) = {}

\* D: the parts of the model that the constants of the slice switch off
\* keep their initial values, and the new fields of the owner follow its
\* commit pass.
D == /\ node = InitNode /\ peer.node = InitNode
     /\ \A m \in msgs : m.from \in {OwnTag(T), RefTag(T), GcTag, Orphan}
     /\ pre = [t \in Tx |-> InitPre] /\ rd = InitRd /\ hp = InitHp
     /\ env.n \in 0..MaxOthers
     /\ env.live \subseteq Others
     /\ \A i \in 1..MaxOthers : OtherIds[i] \in env.live <=> i <= env.n
     /\ (OW.pc # "init" => OW.guarded)
     /\ (OW.pc = "init" => ~OW.guarded /\ OW.admission = "open")
     /\ (OW.pc \in AbortPCs \ {"done"} => OW.admission = "closed")

Strengthen == S1 /\ S2 /\ S3 /\ S4 /\ S5 /\ S6 /\ S7 /\ H /\ G /\ N /\ R /\ I /\ O /\ P /\ M /\ Q /\ W /\ L /\ D

IndInv == TypeInv /\ Safety /\ Strengthen

-----------------------------------------------------------------------------
(* Vacuity probes. Each must fail on IndInit: a failure shows that IndInv  *)
(* admits such a state, so that the proof does not hold only because      *)
(* IndInv excludes it.                                                     *)

NoState == FALSE
NotLiveAdding == ~LiveAdding
NotDeleted == ~(rec[T].st = "Missing" /\ hist[T].written)
NotGcDeleting == ~(gc.pc = "delete")
NotPinnedWound == ~(OW.unresolved /\ rec[T].st = "Wounded")
NotCommitInFlight == ~(\E m \in RMsgs : m.rnew.st = "Committed")
NotHolderWithLiveAdd == ~(LiveAdding /\ TLocks(leaf) # {} /\ rec[T].st = "Pending")
NotLostCommit == ~(OW.outcome = "Lost")
NotReportedCommit == ~(OW.outcome = "Committed")
NotLivePendingCreate == ~(\E m \in RMsgs : PendingCreate(m) /\ m.rexp = rec[T])
NotCommittedInDoubt == ~(OW.outcome = "InDoubt" /\ hist[T].committed)
NotReadBackOfReclaimed == ~(OW.pc = "commitRead" /\ hist[T].committed /\ rec[T].st = "BlindWounded")
NotMembershipRelease == ~(\E m \in LMsgs : Live(m) /\ T \in m.lexp.lk[Mem] /\ T \notin m.lnew.lk[Mem])

-----------------------------------------------------------------------------
(* Step operators of the proof                                             *)

\* The mutations: a leaf mutation, and a record mutation by the status that
\* it writes, so that each check stays small.
\* Next has no step that loses a mutation. The proof adds one: it bounds the
\* mutations in flight at one time, and without Drop each lost mutation would
\* use a part of that bound for the rest of the run.
\* @type: ($msg) => Bool;
Drop(m) ==
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, gc, hist, env, rd, hp>>
\* @type: ($msg) => Bool;
LandOrDrop(m) == Top(m) /\ (Land(m) \/ Drop(m))
A_LandLeaf == \E m \in msgs : m.obj = "leaf" /\ LandOrDrop(m)
A_LandCommitted == \E m \in msgs : m.obj # "leaf" /\ m.rnew.st = "Committed" /\ LandOrDrop(m)
A_LandAborted == \E m \in msgs : m.obj # "leaf" /\ m.rnew.st = "Aborted" /\ LandOrDrop(m)
A_LandWound == \E m \in msgs : m.obj # "leaf" /\ m.rnew.st \in {"Wounded", "BlindWounded"} /\ LandOrDrop(m)
A_LandPending == \E m \in msgs : m.obj # "leaf" /\ m.rnew.st = "Pending" /\ LandOrDrop(m)
A_LandDelete == \E m \in msgs : m.obj # "leaf" /\ m.rnew.st = "Missing" /\ LandOrDrop(m)
A_OwnerStart == OwnerStart(T)
A_OwnerLockReply == OwnerLockReply(T)
A_OwnerLockInDoubt == OwnerLockInDoubt(T)
A_OwnerReload == OwnerReload(T)
A_OwnerFenceEnd == OwnerFenceEnd(T)
A_OwnerGiveUp == OwnerGiveUp(T)
A_OwnerCommit == OwnerCommit(T)
A_OwnerCommitReply == OwnerCommitReply(T)
A_OwnerCommitInDoubt == OwnerCommitInDoubt(T)
A_OwnerCommitDeadline == OwnerCommitDeadline(T)
A_OwnerCommitRead == OwnerCommitRead(T)
A_OwnerReplay == OwnerReplay(T)
A_OwnerNextPass == OwnerNextPass(T)
A_OwnerWriteBack == OwnerWriteBack(T)
A_OwnerWriteBackEnd == OwnerWriteBackEnd(T)
A_OwnerClose == OwnerClose(T)
A_OwnerAbortStep == OwnerAbortStep(T)
A_OwnerAbortEnd == OwnerAbortEnd(T)
A_RefCreate == RefCreate(T)
A_RefReply == RefReply(T)
A_RefObserve == RefObserve(T)
A_RefInDoubt == RefInDoubt(T)
A_GcRead == GcRead(T)
A_GcReadPinned == GcReadPinned(T)
A_PeerResolveW == PeerResolve(T, WKey)
A_PeerResolveL == PeerResolve(T, LKey)
A_PeerResolveM == PeerResolve(T, Mem)
A_PeerObserve == PeerObserve
A_OtherWrite == \E k \in Keys : OtherWrite(k)
A_GcCheck == GcCheck
A_GcRelease == GcRelease
A_GcReleaseEnd == GcReleaseEnd
A_GcReleaseGate == GcReleaseGate
A_GcReleaseGateEnd == GcReleaseGateEnd
A_GcDelete == GcDelete
\* The actions that the constants of the slice switch off. The actions of a
\* claim identity quantify over ClaimTx = {}, so Next has none of them.
A_Disabled ==
    \/ OwnerStage(T) \/ OwnerStageMerged(T)
    \/ PreClose(T) \/ PreStep(T) \/ PreEnd(T)
    \/ \E u \in Others : OtherReclaim(u)
    \/ RdObserve \/ RdEvict \/ RdLateMiss \/ RdLateRead \/ RdLateInsert
    \/ RdStart \/ RdLoad \/ RdHolder \/ RdWriter
    \/ HpObserve \/ HpLearn \/ HpHelp

\* The step operators cover Next: TLC checks this action property on the
\* slice, so that a new action of Next without a step operator fails.
Steps == A_LandLeaf \/ A_LandCommitted \/ A_LandAborted \/ A_LandWound \/ A_LandPending \/ A_LandDelete \/ A_OwnerStart \/ A_OwnerLockReply \/ A_OwnerLockInDoubt \/ A_OwnerReload \/ A_OwnerFenceEnd \/ A_OwnerGiveUp \/ A_OwnerCommit \/ A_OwnerCommitReply \/ A_OwnerCommitInDoubt \/ A_OwnerCommitDeadline \/ A_OwnerCommitRead \/ A_OwnerReplay \/ A_OwnerNextPass \/ A_OwnerWriteBack \/ A_OwnerWriteBackEnd \/ A_OwnerClose \/ A_OwnerAbortStep \/ A_OwnerAbortEnd \/ A_RefCreate \/ A_RefReply \/ A_RefObserve \/ A_RefInDoubt \/ A_GcRead \/ A_GcReadPinned \/ A_PeerResolveW \/ A_PeerResolveL \/ A_PeerResolveM \/ A_PeerObserve \/ A_OtherWrite \/ A_GcCheck \/ A_GcRelease \/ A_GcReleaseEnd \/ A_GcReleaseGate \/ A_GcReleaseGateEnd \/ A_GcDelete \/ A_Disabled
StepsCoverNext == [][Steps]_vars

-----------------------------------------------------------------------------
(* The view for the TLC check of the lemmas. It follows the rules of       *)
(* spec/tla/RecordView.tla. It resets much less, because the lemmas read   *)
(* data that no step reads. ViewLemmas.cfg checks that it is exact.        *)
(* IndInv must read no data that View resets, or TLC can miss a state that *)
(* breaks a lemma. If a new lemma reads such data, keep the data in View. *)

View ==
    LET o == OW
        r == ref[T]
        \* I compares the owner and the refresher with their initial states.
        started == o.pc # "init"
        ended == o.pc \in PostCommit \ {"commitWait", "commitRead"}
    IN
    <<leaf, node, rec, msgs, budget, pre, peer, env, rd, hp,
      [o EXCEPT !.rep = IF started /\ o.pc \notin Waiting THEN "none" ELSE @,
                !.knownFinal = o.pc \in {"init", "locked", "replay"} \cup Lock1 /\ @,
                !.writeMayLand = ~ended /\ @,
                !.commitCreate = ~ended /\ @],
      [r EXCEPT !.rep = IF started /\ r.pc \notin {"wait", "observe"} THEN "none" ELSE @,
                !.stop = (~started \/ r.pc = "wait") /\ @],
      [gc EXCEPT !.obs = IF gc.pc = "idle" THEN Missing ELSE @,
                 !.rep = IF gc.pc \in {"relWait", "relGateWait"} THEN @ ELSE "none"],
      [hist[T] EXCEPT !.final = FALSE, !.pendingAfterFinal = FALSE],
      \* What TypeInv and R need of the replies and of gc.obs in each state.
      {o.rep, r.rep, gc.rep} \subseteq Reps /\ gc.obs \in RecShapes>>

\* For the View* configs. hack/tla/exact_view.py reads the lines. The
\* comparison makes TLC sort the parts of a value, so that equal values print
\* the same text.
PrintSorted(v) == LET w == TLCEval(v) IN w = w /\ PrintT(ToString(w))
PrintState == PrintSorted(<<"state", vars>>) /\ PrintSorted(<<"view", View>>)
PrintStep == PrintState /\ PrintSorted(<<"next", View'>>)
=============================================================================
