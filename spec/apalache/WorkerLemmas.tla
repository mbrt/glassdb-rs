---------------------------- MODULE WorkerLemmas ----------------------------
(***************************************************************************)
(* The inductive invariant IndInv of Safety on a second slice of           *)
(* spec/tla/RecordLifecycle.tla (SliceConstants): one gated worker with    *)
(* local preemption, and no key identity, reader, or directory locker.     *)
(* The lemma groups have the names of RecordLemmas.tla where they state    *)
(* the same argument. The gate takes the place of the leaf locks.          *)
(* hack/tla/prove.sh checks with Apalache that Init implies IndInv and     *)
(* that each step operator A_x keeps it (WorkerInd.tla). TLC checks that   *)
(* IndInv holds in each reachable state of the slice, and that the step    *)
(* operators cover Next (WorkerLemmas.cfg).                                *)
(***************************************************************************)
EXTENDS RecordLifecycle

SliceModel ==
    /\ KeyTx = {}
    /\ ClaimTx = {"s1"}
    /\ LockStages = 1
    /\ LocalPreempt = TRUE
    /\ Replay = FALSE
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

T == "s1"
OW == own[T]
PR == pre[T]
NMsgs == {m \in msgs : m.obj = "node"}
RMsgs == {m \in msgs : m.obj = T}
Reps == {"none", "ok", "rej"}

\* The owner before its owner operation, during it, and after it.
PreOp == {"init", "wRecWait", "wOp"}
InOp == {"wGate", "wGateWait", "wGateReload", "wFenceWait", "wWork", "wRelWait", "wEnd"}
CommitPCs == {"commitWait", "commitRead"}
AbortPCs == {"abortStep", "abortWait", "done"}
OwnPCs == PreOp \cup InOp \cup {"locked", "wb", "abort"} \cup CommitPCs \cup AbortPCs

RecShapes == {Missing, PendingRec(T), CommittedRec(T), AbortedRec(T), WoundRec("Wounded"), WoundRec("BlindWounded")}

\* @type: ($node) => Bool;
NodeOK(n) == n.gate \subseteq Tx /\ n.seq >= 0
\* @type: ($node) => Bool;
NodeOrNone(n) == NodeOK(n) \/ n = NoNode

\* @type: ($msg) => Bool;
MsgOK(m) ==
    /\ m.from \in {OwnTag(T), PreTag(T), GcTag, Orphan}
    /\ m.obj \in {"node", T}
    /\ m.lexp = NoLeaf /\ m.lnew = NoLeaf
    /\ m.copy >= 1
    /\ IF m.obj = "node"
       THEN NodeOK(m.nexp) /\ NodeOK(m.nnew) /\ m.rexp = Missing /\ m.rnew = Missing
       ELSE m.nexp = NoNode /\ m.nnew = NoNode /\ m.rexp \in RecShapes /\ m.rnew \in RecShapes

\* @type: ($own) => Bool;
OwnOK(o) ==
    /\ o.pc \in OwnPCs
    /\ o.rep \in Reps
    /\ NodeOK(o.node) /\ NodeOrNone(o.nexp) /\ NodeOrNone(o.nInDoubt)
    /\ o.admission \in {"open", "closed"}
    /\ o.commitWrite \in {"NotStarted", "InFlight", "Finished", "Lost"}
    /\ o.recSt \in {"Other", "Wounded", "BlindWounded"}
    /\ o.trans \in {"none", "PreserveCommit", "WoundIfPresent", "Acknowledge", "EnsureWounded"}
    /\ o.outcome \in {"none", "Committed", "Lost", "InDoubt"}

TypeInv ==
    /\ NodeOK(node)
    /\ DOMAIN rec = Tx /\ rec[T] \in RecShapes
    /\ \A m \in msgs : MsgOK(m)
    /\ budget >= 0
    /\ DOMAIN own = Tx /\ OwnOK(OW)
    /\ DOMAIN ref = Tx /\ ref[T].creates >= 0
    /\ DOMAIN pre = Tx
    /\ PR.pc \in {"idle", "step", "wait"} /\ PR.rep \in Reps
    /\ PR.trans \in {"none", "Acknowledge", "EnsureWounded"} /\ PR.new \in RecShapes
    /\ peer.pc \in {"idle", "seen"} /\ NodeOK(peer.node)
    /\ gc.pc \in {"idle", "check", "release", "releaseGate", "relGateWait", "delete"}
    /\ gc.t = T /\ gc.obs \in RecShapes /\ gc.rep \in Reps /\ gc.pinDone \subseteq Tx
    /\ DOMAIN hist = Tx
    \* The copies of one content are numbered 1..k (Copies).
    /\ \A m \in msgs : m.copy > 1 => [m EXCEPT !.copy = m.copy - 1] \in msgs

Safety == NoHolderWithoutRecord /\ OutcomeAgreesWithHistory /\ FinalStatusStable /\ NoPendingAfterCommit

\* A past node state: never newer than the node, and equal to it at the same
\* node sequence.
\* @type: ($node) => Bool;
Past(n) == n.seq <= node.seq /\ (n.seq = node.seq => n = node)
\* @type: ($msg) => Bool;
Adding(m) == T \in m.nnew.gate /\ T \notin m.nexp.gate
\* @type: ($msg) => Bool;
Live(m) == m.nexp = node
\* @type: ($msg) => Bool;
PendingCreate(m) == m.rexp = Missing /\ m.rnew.st = "Pending"
LiveAdding == \E m \in NMsgs : Live(m) /\ Adding(m)

\* S1: each node mutation moves the node sequence by one, from a past state.
S1 == \A m \in NMsgs : m.nnew.seq = m.nexp.seq + 1 /\ Past(m.nexp)
\* S2: the observations of the owner and the peer are past states.
S2 == /\ Past(OW.node) /\ Past(peer.node)
      /\ (OW.nexp # NoNode => Past(OW.nexp))
      /\ (OW.nInDoubt # NoNode => Past(OW.nInDoubt))
\* S3: only a gate CAS of the owner adds the gate of T.
S3 == \A m \in NMsgs : Adding(m) => m.nnew = ClaimBump(AddGate(m.nexp, T))
\* S4: the owner knows each adding CAS that can land, or it is unresolved
\* (ADR-117).
S4 == \A m \in NMsgs : (Live(m) /\ Adding(m)) =>
        \/ OW.unresolved
        \/ /\ OW.active
           /\ \/ OW.pc = "wGateWait" /\ OW.rep = "none" /\ m.nexp = OW.nexp
              \/ OW.pc \in {"wGateReload", "wFenceWait"} /\ m.nexp = OW.nInDoubt
              \/ OW.pc = "wEnd" /\ OW.mayLand
\* S5: no commit write and no acknowledgement starts before the owner settled
\* its owner operation. So an adding CAS that can land blocks every final
\* record (S4).
S5 == (\/ hist[T].committed \/ hist[T].aborted
       \/ OW.commitWrite # "NotStarted"
       \/ OW.trans = "Acknowledge" \/ PR.trans = "Acknowledge"
       \/ \E m \in RMsgs : m.rnew.st \in {"Committed", "Aborted"}) =>
         ~OW.active /\ ~OW.unresolved /\ OW.pc \notin PreOp
\* S6: the owner operation in the states of the owner.
S6 == /\ (OW.pc \in PreOp => ~OW.guarded /\ OW.nInDoubt = NoNode)
      /\ (OW.pc \in InOp => OW.active /\ OW.guarded /\ ~OW.unresolved)
      /\ (OW.pc \notin InOp => ~OW.active)
      /\ (~OW.guarded => ~OW.active /\ ~OW.unresolved)
      /\ (OW.pc \in {"locked", "wb"} \cup CommitPCs => ~OW.unresolved)
      /\ (OW.pc = "wGate" => OW.nInDoubt = NoNode)
      /\ (OW.pc = "wGateWait" => OW.nInDoubt = NoNode /\ OW.nexp # NoNode)
      /\ (OW.pc = "wGateWait" /\ OW.rep # "none" => OW.nexp.seq < node.seq)
\* S7: at most one mutation under each sender tag, and only while it waits.
S7 == /\ \A m1, m2 \in msgs :
           (m1.from = m2.from /\ m1.from # Orphan) => m1 = m2
      /\ \A m \in msgs : m.from = OwnTag(T) =>
           /\ OW.rep = "none"
           /\ \/ OW.pc = "wRecWait" /\ m.obj = T /\ PendingCreate(m)
              \/ /\ OW.pc = "wGateWait" /\ m.obj = "node"
                 /\ m.nexp = OW.nexp /\ m.nnew = ClaimBump(AddGate(m.nexp, T))
              \/ OW.pc = "wFenceWait" /\ m.obj = "node" /\ m.nnew = ClaimBump(m.nexp)
              \/ OW.pc = "wRelWait" /\ m.obj = "node" /\ m.nnew = ClaimBump(RemoveGate(m.nexp, T))
              \/ OW.pc = "commitWait" /\ m.obj = T /\ m.rnew = CommittedRec(T)
              \/ OW.pc = "abortWait" /\ m.obj = T /\ m.rnew.st \in AbortSide
      /\ \A m \in msgs : m.from = PreTag(T) =>
           PR.pc = "wait" /\ PR.rep = "none" /\ m.obj = T /\ m.rnew = PR.new
      /\ \A m \in msgs : m.from = GcTag =>
           gc.pc = "relGateWait" /\ gc.rep = "none" /\ m.obj = "node"
\* H: a record is gone only after a final record, and GC observed one.
H == /\ (rec[T].st = "Missing" /\ hist[T].written => hist[T].committed \/ hist[T].aborted)
     /\ (rec[T].st = "Committed" => hist[T].committed)
     /\ (rec[T].st = "Aborted" => hist[T].aborted)
     /\ (rec[T].st = "Wounded" => hist[T].abortSide)
     /\ (rec[T].st # "Missing" => hist[T].written)
     /\ (hist[T].aborted => hist[T].abortSide)
     /\ (hist[T].committed \/ hist[T].abortSide => hist[T].written)
     /\ (hist[T].aborted /\ OW.commitWrite # "NotStarted" =>
           rec[T].st \in {"Aborted", "Missing", "BlindWounded"})
     /\ (gc.pc # "idle" =>
           /\ gc.obs.st \in FinalStatuses
           /\ (gc.obs.st = "Committed" => hist[T].committed)
           /\ (gc.obs.st = "Aborted" => hist[T].aborted))
     /\ (gc.pc = "check" => gc.obs.st \in {"Committed", "Aborted"})
     /\ \A m \in RMsgs : m.rnew = Missing =>
           /\ m.rexp.st \in {"Committed", "Aborted"}
           /\ (m.rexp.st = "Committed" => hist[T].committed)
           /\ (m.rexp.st = "Aborted" => hist[T].aborted)
\* G: GC deletes a record only when T does not hold the gate. After a final
\* record, the gate of T does not come back (S5). A release of the pinned gate
\* of a wound can be followed by a late gate CAS, so G holds for a final
\* record only.
GcFinal == gc.obs.st \in {"Committed", "Aborted"}
G == /\ (gc.pc = "delete" /\ GcFinal => T \notin node.gate)
     /\ (gc.pc = "relGateWait" /\ gc.rep = "ok" /\ GcFinal => T \notin node.gate)
     /\ \A m \in NMsgs : m.from = GcTag => T \notin m.nnew.gate
     /\ \A m \in RMsgs : m.rnew = Missing => T \notin node.gate
\* O: the progress of the owner, and who writes a commit.
O == /\ (OW.commitWrite = "NotStarted" <=> OW.outcome = "none" /\ OW.pc \notin CommitPCs)
     /\ (OW.commitWrite = "InFlight" <=> OW.pc \in CommitPCs)
     /\ (OW.commitWrite = "Finished" => OW.outcome \in {"Committed", "InDoubt"})
     /\ (OW.commitWrite = "Lost" <=> OW.outcome = "Lost")
     /\ (OW.commitWrite # "NotStarted" => OW.pc \in CommitPCs \cup {"wb", "abort"} \cup AbortPCs)
     /\ (OW.commitWrite = "NotStarted" =>
           ~OW.sawPending /\ ~OW.createMayLand /\ ~OW.commitCreateMayLand /\ ~OW.commitCreate)
     /\ (OW.commitWrite = "InFlight" => ~OW.commitCreateMayLand)
     /\ (OW.commitWrite \in {"Finished", "Lost"} => OW.commitCreateMayLand = OW.createMayLand)
     /\ (OW.pc = "wb" => OW.outcome = "Committed")
     /\ (OW.outcome = "Committed" => OW.pc \in {"wb", "done"} /\ OW.trans = "none")
     /\ (OW.pc = "commitWait" => OW.commitCreate \/ OW.sawPending)
     /\ (OW.trans # "none" => OW.pc \in AbortPCs /\ OW.admission = "closed")
     /\ (OW.pc \in {"abortStep", "abortWait"} => OW.trans \notin {"none", "PreserveCommit"})
     /\ (hist[T].committed \/ (\E m \in RMsgs : m.rnew.st = "Committed") =>
           OW.commitWrite # "NotStarted")
     \* A worker saw its pending record before it takes the gate.
     /\ (OW.pc \in {"wOp"} \cup InOp => OW.pendObs)
\* A: ADR-059, ADR-080, ADR-104. The owner or a preemption acknowledges a
\* wound only when the commit write is fenced, and never while the write is in
\* flight.
A == (\/ hist[T].aborted
      \/ OW.trans = "Acknowledge" \/ PR.trans = "Acknowledge"
      \/ \E m \in RMsgs : m.rnew.st = "Aborted") =>
        /\ OW.admission = "closed"
        /\ OW.commitWrite # "InFlight"
        /\ ~OW.createMayLand
        /\ ~hist[T].committed
        /\ (OW.commitWrite # "NotStarted" => rec[T].st # "Pending")
\* P: ADR-111. Once the commit write starts, no pending create can land.
P == /\ ref[T].creates >= Cardinality({m \in RMsgs : PendingCreate(m)})
                           + (IF OW.pc = "wRecWait" /\ OW.rep # "none" THEN 1 ELSE 0)
     /\ (OW.commitWrite # "NotStarted" => \A m \in RMsgs : ~PendingCreate(m))
     /\ (hist[T].committed => rec[T].st \in {"Committed", "Missing", "BlindWounded"})
     /\ (OW.pc = "commitWait" /\ OW.rep = "ok" => hist[T].committed)
\* M: the record transitions that a mutation can apply (relation_to).
M == \A m \in RMsgs :
       /\ (m.rnew.st = "Wounded" => m.rexp = PendingRec(T))
       /\ (m.rnew.st = "BlindWounded" => m.rexp = Missing)
       /\ (m.rnew.st = "Pending" => m.rexp = Missing)
       /\ (m.rnew.st = "Committed" => m.rexp \in {Missing, PendingRec(T)})
       /\ (m.rnew.st = "Aborted" => m.rexp.st \in {"Missing", "Pending", "Wounded", "BlindWounded"})
\* Q: the read-back of the commit (classify_commit_observation). After a
\* commit, the owner never takes its commit as lost.
Q == /\ (hist[T].committed => OW.outcome # "Lost")
     /\ (hist[T].committed /\ OW.pc \in CommitPCs =>
            \/ OW.sawPending \/ OW.createMayLand
            \/ OW.pc = "commitWait" /\ OW.rep = "ok")
     /\ \A m \in RMsgs : m.rnew.st = "Committed" =>
            /\ (m.rexp = PendingRec(T) => OW.sawPending)
            /\ (m.rexp = Missing =>
                   \/ OW.createMayLand
                   \/ m.from = OwnTag(T) /\ OW.commitCreate /\ OW.pc = "commitWait")
     /\ (OW.commitWrite = "Lost" => rec[T].st # "Pending")
     \* A lost commit with a create that can land reads back a wound that stays
     \* pinned (ADR-059, ADR-080), so the create never lands.
     /\ (OW.commitWrite = "Lost" /\ OW.createMayLand =>
            rec[T].st = "Wounded" /\ OW.recSt = "Wounded")
     \* A seen wound closes admission.
     /\ (OW.recSt # "Other" => OW.admission = "closed" /\ hist[T].written)
     /\ (OW.recSt = "Wounded" => ~hist[T].committed /\ hist[T].abortSide)
\* W: only an acknowledgement replaces a wound. If the pending record that the
\* owner wrote or saw is gone, a commit or an acknowledgement landed.
W == /\ (hist[T].abortSide /\ ~hist[T].aborted => rec[T].st = "Wounded")
     /\ (OW.pendObs \/ OW.sawPending \/ (OW.pc = "wRecWait" /\ OW.rep = "ok") =>
            /\ hist[T].written
            /\ (rec[T].st \in {"Missing", "BlindWounded"} => hist[T].committed \/ hist[T].aborted))
\* K: a local preemption closes admission before its transition.
K == /\ (PR.pc # "idle" => PR.trans # "none")
     /\ (PR.trans # "none" => OW.admission = "closed")
     /\ (PR.trans = "Acknowledge" => OW.guarded)
     /\ (PR.pc = "wait" =>
           /\ PR.new.st \in AbortSide
           /\ (PR.new.st = "Aborted" => PR.trans = "Acknowledge"))
     /\ (PR.pc = "wait" /\ PR.rep = "ok" =>
           /\ (PR.new.st = "Aborted" => hist[T].aborted)
           /\ (PR.new.st = "Wounded" => hist[T].abortSide)
           /\ (PR.new.st = "BlindWounded" =>
                 hist[T].written /\ (rec[T].st = "BlindWounded" \/ hist[T].aborted)))
\* D: the parts of the model that the constants of the slice switch off
\* keep their initial values. A worker has no refresher, but it counts its
\* pending creates in ref.
D == /\ leaf = InitLeaf /\ peer.leaf = InitLeaf
     /\ OW.stage = 1 /\ OW.leaf = InitLeaf /\ OW.exp = NoLeaf /\ OW.inDoubt = NoLeaf
     /\ ref[T].pc = "off" /\ ref[T].rep = "none"
     /\ env = [n |-> 0, live |-> {}] /\ rd = InitRd /\ hp = InitHp

Strengthen == S1 /\ S2 /\ S3 /\ S4 /\ S5 /\ S6 /\ S7 /\ H /\ G /\ O /\ A /\ P /\ M /\ Q /\ W /\ K /\ D

IndInv == TypeInv /\ Safety /\ Strengthen

-----------------------------------------------------------------------------
(* Vacuity probes. Each must fail on IndInit: a failure shows that IndInv  *)
(* admits such a state, so that the proof does not hold only because      *)
(* IndInv excludes it.                                                     *)

NoState == FALSE
NotLiveAdding == ~LiveAdding
NotDeleted == ~(rec[T].st = "Missing" /\ hist[T].written)
NotGcDeleting == ~(gc.pc = "delete" /\ GcFinal)
NotPinnedWound == ~(OW.unresolved /\ rec[T].st = "Wounded")
NotCommitInFlight == ~(\E m \in RMsgs : m.rnew.st = "Committed")
NotGateWithRecord == ~(T \in node.gate /\ rec[T].st = "Pending")
NotLostCommit == ~(OW.outcome = "Lost")
NotReportedCommit == ~(OW.outcome = "Committed")
NotLivePendingCreate == ~(\E m \in RMsgs : PendingCreate(m) /\ m.rexp = rec[T])
NotCommittedInDoubt == ~(OW.outcome = "InDoubt" /\ hist[T].committed)
NotReadBackOfReclaimed == ~(OW.pc = "commitRead" /\ hist[T].committed /\ rec[T].st = "BlindWounded")
NotPreemptedDuringCommit == ~(PR.pc = "wait" /\ OW.pc \in CommitPCs)
NotPreemptionAcknowledges == ~(\E m \in RMsgs : m.from = PreTag(T) /\ m.rnew.st = "Aborted")

-----------------------------------------------------------------------------
(* Step operators of the proof                                             *)

\* The mutations: a node mutation, and a record mutation by the status that
\* it writes. Drop is a step of the proof only (RecordLemmas.tla).
\* @type: ($msg) => Bool;
Drop(m) ==
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, gc, hist, env, rd, hp>>
\* @type: ($msg) => Bool;
LandOrDrop(m) == Top(m) /\ (Land(m) \/ Drop(m))
A_LandNode == \E m \in msgs : m.obj = "node" /\ LandOrDrop(m)
A_LandCommitted == \E m \in msgs : m.obj # "node" /\ m.rnew.st = "Committed" /\ LandOrDrop(m)
A_LandAborted == \E m \in msgs : m.obj # "node" /\ m.rnew.st = "Aborted" /\ LandOrDrop(m)
A_LandWound == \E m \in msgs : m.obj # "node" /\ m.rnew.st \in {"Wounded", "BlindWounded"} /\ LandOrDrop(m)
A_LandPending == \E m \in msgs : m.obj # "node" /\ m.rnew.st = "Pending" /\ LandOrDrop(m)
A_LandDelete == \E m \in msgs : m.obj # "node" /\ m.rnew.st = "Missing" /\ LandOrDrop(m)
A_WorkerRecord == WorkerRecord(T)
A_WorkerRecordReply == WorkerRecordReply(T)
A_WorkerRecordInDoubt == WorkerRecordInDoubt(T)
A_WorkerOp == WorkerOp(T)
A_WorkerGate == WorkerGate(T)
A_WorkerGateReply == WorkerGateReply(T)
A_WorkerGateInDoubt == WorkerGateInDoubt(T)
A_WorkerGateReload == WorkerGateReload(T)
A_WorkerFenceEnd == WorkerFenceEnd(T)
A_WorkerGateGiveUp == WorkerGateGiveUp(T)
A_WorkerRelease == WorkerRelease(T)
A_WorkerReleaseEnd == WorkerReleaseEnd(T)
A_WorkerEnd == WorkerEnd(T)
A_OwnerCommit == OwnerCommit(T)
A_OwnerCommitReply == OwnerCommitReply(T)
A_OwnerCommitInDoubt == OwnerCommitInDoubt(T)
A_OwnerCommitDeadline == OwnerCommitDeadline(T)
A_OwnerCommitRead == OwnerCommitRead(T)
A_OwnerWriteBack == OwnerWriteBack(T)
A_OwnerClose == OwnerClose(T)
A_OwnerAbortStep == OwnerAbortStep(T)
A_OwnerAbortEnd == OwnerAbortEnd(T)
A_PreClose == PreClose(T)
A_PreStep == PreStep(T)
A_PreEnd == PreEnd(T)
A_PeerObserve == PeerObserve
A_PeerResolveGate == PeerResolveGate(T)
A_GcRead == GcRead(T)
A_GcReadPinned == GcReadPinned(T)
A_GcCheck == GcCheck
A_GcRelease == GcRelease
A_GcReleaseGate == GcReleaseGate
A_GcReleaseGateEnd == GcReleaseGateEnd
A_GcDelete == GcDelete
\* The actions that the slice switches off. The actions of a key identity
\* quantify over KeyTx = {}, so Next has none of them. GC releases no leaf
\* lock, so it never waits for a release.
A_Disabled ==
    \/ GcReleaseEnd
    \/ \E k \in Keys : OtherWrite(k)
    \/ \E u \in Others : OtherReclaim(u)
    \/ RdObserve \/ RdEvict \/ RdLateMiss \/ RdLateRead \/ RdLateInsert
    \/ RdStart \/ RdLoad \/ RdHolder \/ RdWriter
    \/ HpObserve \/ HpLearn \/ HpHelp

\* The step operators cover Next: TLC checks this action property on the
\* slice, so that a new action of Next without a step operator fails.
Steps == A_LandNode \/ A_LandCommitted \/ A_LandAborted \/ A_LandWound \/ A_LandPending \/ A_LandDelete \/ A_WorkerRecord \/ A_WorkerRecordReply \/ A_WorkerRecordInDoubt \/ A_WorkerOp \/ A_WorkerGate \/ A_WorkerGateReply \/ A_WorkerGateInDoubt \/ A_WorkerGateReload \/ A_WorkerFenceEnd \/ A_WorkerGateGiveUp \/ A_WorkerRelease \/ A_WorkerReleaseEnd \/ A_WorkerEnd \/ A_OwnerCommit \/ A_OwnerCommitReply \/ A_OwnerCommitInDoubt \/ A_OwnerCommitDeadline \/ A_OwnerCommitRead \/ A_OwnerWriteBack \/ A_OwnerClose \/ A_OwnerAbortStep \/ A_OwnerAbortEnd \/ A_PreClose \/ A_PreStep \/ A_PreEnd \/ A_PeerObserve \/ A_PeerResolveGate \/ A_GcRead \/ A_GcReadPinned \/ A_GcCheck \/ A_GcRelease \/ A_GcReleaseGate \/ A_GcReleaseGateEnd \/ A_GcDelete \/ A_Disabled
StepsCoverNext == [][Steps]_vars
=============================================================================
