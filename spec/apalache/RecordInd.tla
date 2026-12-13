------------------------------ MODULE RecordInd ------------------------------
(***************************************************************************)
(* The Apalache part of the proof: the constants of the slice, an          *)
(* arbitrary state that satisfies IndInv, and one step operator for each  *)
(* group of actions of Next. hack/tla/prove.sh checks                      *)
(* IndInv /\ A_x => IndInv' for each A_x, in parallel.                     *)
(***************************************************************************)
EXTENDS RecordLemmas, Apalache

\* The slice: as RecordLemmas.cfg.
SliceConstInit ==
    /\ KeyTx = {"t1"}
    /\ ClaimTx = {}
    /\ MaxMsgs = 7
    /\ LockStages = 1
    /\ LocalPreempt = FALSE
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

\* An arbitrary state with at most 3 mutations in flight. Gen(n) bounds each
\* nested set and function too, so n must cover the largest one: 3 where a
\* leaf (3 slots) or a record (3 locks) nests, and 1 where each nested set
\* has at most one element (one identity, one other writer). The parts that
\* the slice switches off start at their initial values, as D requires.
IndInit ==
    /\ leaf = Gen(3)
    /\ rec = Gen(3)
    /\ msgs = Gen(3)
    /\ budget = Gen(1)
    /\ own = Gen(3)
    /\ ref = Gen(1)
    /\ peer = Gen(3)
    /\ gc = Gen(3)
    /\ hist = Gen(1)
    /\ env = Gen(1)
    /\ node = InitNode
    /\ pre = [t \in Tx |-> InitPre]
    /\ rd = InitRd
    /\ hp = InitHp
    /\ IndInv

\* The mutations: a leaf mutation, and a record mutation by the status that
\* it writes, so that each check stays small.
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
A_PeerResolveW == PeerResolve(T, WKey)
A_PeerResolveL == PeerResolve(T, LKey)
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
    \/ RdObserve \/ RdEvict \/ RdStart \/ RdLoad \/ RdHolder \/ RdWriter
    \/ HpObserve \/ HpLearn \/ HpHelp
=============================================================================
