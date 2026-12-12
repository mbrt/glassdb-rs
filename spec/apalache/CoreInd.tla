------------------------------ MODULE CoreInd ------------------------------
(***************************************************************************)
(* The Apalache part of the proof: an arbitrary state that satisfies       *)
(* IndInv, and one step operator for each action of Next. hack/tla/prove.sh *)
(* checks IndInv /\ A_x => IndInv' for each A_x, in parallel.              *)
(***************************************************************************)
EXTENDS CoreLemmas, Apalache

\* An arbitrary state with at most 3 mutations in flight.
IndInit ==
    /\ leaf = Gen(3)
    /\ rec = Gen(3)
    /\ msgs = Gen(3)
    /\ budget = Gen(3)
    /\ own = Gen(3)
    /\ ref = Gen(3)
    /\ peer = Gen(3)
    /\ gc = Gen(3)
    /\ hist = Gen(3)
    /\ IndInv

\* One action of Next each, so that the step checks run in parallel.
A_LandLeaf == \E m \in msgs : m.obj = "leaf" /\ Land(m)
A_LandRec == \E m \in msgs : m.obj # "leaf" /\ Land(m)
A_Drop == \E m \in msgs : Drop(m)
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
A_GcDelete == GcDelete

=============================================================================
