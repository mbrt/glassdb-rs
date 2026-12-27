----------------------------- MODULE RecordView -----------------------------
(***************************************************************************)
(* A view of RecordLifecycle.tla for TLC. TLC takes two states with the   *)
(* same View as one state, so it searches fewer states.                   *)
(*                                                                         *)
(* View resets the data that no later step and no checked property reads, *)
(* for example the leaf of an idle peer. Three rules keep it exact:       *)
(*   - Two states with the same View allow the same steps, to states with *)
(*     the same View. The View* configs check this at small bounds.       *)
(*   - A property that a config checks reads no data that View resets. A  *)
(*     config with another property has no VIEW line. TypeOK reads all   *)
(*     data, so View has its value.                                       *)
(*   - Each part is a record of the model with some fields reset, so a    *)
(*     new field stays in the view until someone resets it here. A new    *)
(*     variable needs a place in View.                                    *)
(*                                                                         *)
(* An observation of the leaf holds only its relation to the stored leaf. *)
(* With FixNodeSeq, a leaf state never repeats, so an observation is      *)
(* either the stored leaf or a state that never returns. A CAS that       *)
(* expects such an old state never applies. FixClaimSeq gives the same    *)
(* for the node. A config without one of these fixes has no VIEW line.    *)
(***************************************************************************)
EXTENDS RecordLifecycle

ASSUME FixNodeSeq /\ FixClaimSeq

\* An observation that is not the stored state any more.
OldLeaf == [NoLeaf EXCEPT !.seq = -2]
OldNode == [NoNode EXCEPT !.seq = -2]
SeenLeaf(l) == IF l = NoLeaf THEN NoLeaf ELSE IF l.seq = leaf.seq THEN InitLeaf ELSE OldLeaf
SeenNode(n) == IF n = NoNode THEN NoNode ELSE IF n.seq = node.seq THEN InitNode ELSE OldNode

\* A CAS that expects an old state cannot apply. From an orphan, it has no
\* effect at all. Two copies of a CAS on one state act as one, because the
\* first one that applies makes the other one old.
NoEffect(m) ==
    /\ m.from = Orphan
    /\ \/ m.obj = "leaf" /\ m.lexp.seq # leaf.seq
       \/ m.obj = "node" /\ m.nexp.seq # node.seq
ViewMsg(m) ==
    CASE m.obj = "leaf" ->
            [m EXCEPT !.lexp = SeenLeaf(@), !.copy = 1,
                      !.lnew = IF m.lexp.seq = leaf.seq THEN [@ EXCEPT !.seq = 0] ELSE NoLeaf]
      [] m.obj = "node" ->
            [m EXCEPT !.nexp = SeenNode(@), !.copy = 1,
                      !.nnew = IF m.nexp.seq = node.seq THEN [@ EXCEPT !.seq = 0] ELSE NoNode]
      [] OTHER -> m
ViewMsgs == {ViewMsg(m) : m \in {x \in msgs : ~NoEffect(x)}}

Locking == {"init", "lockWait", "reload", "fenceWait", "stage"}
           \cup (IF Replay THEN {"locked", "replay"} ELSE {})
FromCommit == {"commitWait", "commitRead", "wb", "wbWait", "abort", "abortStep", "abortWait", "done"}
\* The owner does not close its lifecycle again from here.
OwnerClosed == {"wb", "wbWait", "abortStep", "abortWait", "done"}

\* The leaf that the last lock CAS expected. After an "ok" reply, the next
\* round member starts from the leaf that this CAS wrote.
ViewExp(o) ==
    IF o.pc # "lockWait" THEN NoLeaf
    ELSE IF o.rep = "none" THEN SeenLeaf(o.exp)
    ELSE IF o.rep = "ok" /\ o.stage < LockStages
    THEN IF o.exp.seq + 1 = leaf.seq THEN InitLeaf ELSE OldLeaf
    ELSE NoLeaf

\* TLC copies the record once for each field that an EXCEPT changes, and it
\* makes the view of each state that it generates. So the fields are in groups,
\* and a group that keeps its values costs nothing.
ViewOwn(t) ==
    LET o == own[t]
        pc == o.pc
        \* OwnerClose or PreClose can still read the lifecycle.
        closes == \/ pc \notin OwnerClosed
                  \/ LocalPreempt /\ pc # "done"
        lifecycle ==
            IF closes THEN o
            ELSE [o EXCEPT !.admission = "closed", !.guarded = FALSE, !.active = FALSE,
                           !.unresolved = FALSE, !.commitWrite = "NotStarted",
                           !.recSt = "Other", !.commitCreateMayLand = FALSE]
        locks ==
            IF pc \in Locking
            THEN [lifecycle EXCEPT !.leaf = IF pc \in {"init", "stage"} THEN SeenLeaf(@) ELSE InitLeaf,
                                   !.exp = ViewExp(o),
                                   !.inDoubt = SeenLeaf(@)]
            ELSE [lifecycle EXCEPT !.leaf = InitLeaf, !.exp = NoLeaf, !.inDoubt = NoLeaf,
                                   !.stage = 1, !.knownFinal = FALSE]
        gate ==
            IF t \notin ClaimTx THEN locks
            ELSE [locks EXCEPT
                    !.node = IF pc = "wGate" THEN SeenNode(@) ELSE InitNode,
                    !.nexp = IF pc = "wGateWait" THEN SeenNode(@) ELSE NoNode,
                    !.nInDoubt = IF pc \in {"wGateReload", "wFenceWait"} THEN SeenNode(@) ELSE NoNode,
                    !.mayLand = pc = "wEnd" /\ @]
        commit ==
            IF pc \in {"commitWait", "commitRead"} THEN gate
            ELSE [gate EXCEPT !.sawPending = FALSE, !.createMayLand = FALSE, !.writeMayLand = FALSE]
        waits == pc \in {"lockWait", "commitWait", "abortWait", "wRecWait", "wGateWait", "wRelWait"}
    IN [commit EXCEPT
        !.rep = IF waits THEN @ ELSE "none",
        !.commitCreate = pc = "commitWait" /\ @,
        !.pendObs = (pc \notin FromCommit \/ ref[t].pc = "run") /\ @,
        \* GC reads only whether an owner that is done ended with a wound.
        !.trans = IF pc = "done" /\ @ \notin {"EnsureWounded", "WoundIfPresent"} THEN "none" ELSE @]

ViewRef(t) ==
    LET r == ref[t] IN
    [r EXCEPT !.rep = IF r.pc \in {"wait", "observe"} THEN @ ELSE "none",
              !.creates = IF own[t].pc \in FromCommit THEN 0 ELSE @,
              !.stop = r.pc = "wait" /\ @]

ViewPre(t) ==
    LET p == pre[t] IN
    IF ~LocalPreempt THEN p
    ELSE [p EXCEPT !.rep = IF p.pc = "wait" THEN @ ELSE "none",
                   !.trans = IF p.pc \in {"step", "wait"} THEN @ ELSE "none",
                   !.new = IF p.pc = "wait" THEN @ ELSE Missing]

\* The holders of an old observation still decide what the peer resolves.
ViewPeer ==
    IF peer.pc = "idle" THEN [peer EXCEPT !.leaf = InitLeaf, !.node = InitNode]
    ELSE [peer EXCEPT
            !.leaf = IF @.seq = leaf.seq THEN InitLeaf ELSE [OldLeaf EXCEPT !.lk = peer.leaf.lk],
            !.node = IF @.seq = node.seq THEN InitNode ELSE [OldNode EXCEPT !.gate = peer.node.gate]]

ViewGc ==
    [gc EXCEPT !.t = IF gc.pc = "idle" THEN NoWriter ELSE @,
               !.obs = IF gc.pc = "idle" THEN Missing ELSE @,
               !.rep = IF gc.pc \in {"relWait", "relGateWait"} THEN @ ELSE "none"]

\* `aborted` serves only the lemmas of the proof, and `final` and
\* `pendingAfterFinal` only NotPendingAfterAbort.
ViewHist(t) ==
    [hist[t] EXCEPT !.aborted = FALSE, !.final = FALSE, !.pendingAfterFinal = FALSE]

\* A read uses only the entry of WKey. A cached leaf also counts as equal to
\* the stored leaf or not (RdObserve).
Entry(l) == [lk |-> l.lk[WKey], wr |-> l.wr[WKey]]
ViewRd ==
    [rd EXCEPT !.req = IF rd.pc = "load" THEN @ ELSE "any",
               !.snap = IF rd.pc = "holder" THEN Entry(@) ELSE Entry(InitLeaf),
               !.afterNva = rd.pc = "holder" /\ @,
               !.cache = [entry |-> Entry(@), current |-> @ = leaf],
               !.misses = IF FixResolveAgain THEN 0 ELSE @,
               !.w = IF rd.pc = "writer" THEN @ ELSE NoWriter,
               !.v = IF rd.pc = "done" THEN @ ELSE NoWriter,
               !.lw = IF rd.pc = "done" THEN @ ELSE NoWriter]
\* The caches do not matter after the last read.
ViewReader ==
    IF Reads = 0 THEN rd
    ELSE IF rd.pc = "done" /\ rd.reads = 0
    THEN [ViewRd EXCEPT !.cache = InitLeaf, !.cacheAfterNva = FALSE, !.fst = "none", !.nva = FALSE,
                            !.late = "none"]
    ELSE ViewRd

ViewHp ==
    IF ~Helper THEN hp
    ELSE [hp EXCEPT !.node = IF hp.pc # "seen" \/ @.seq = node.seq THEN InitNode
                             ELSE [OldNode EXCEPT !.gate = hp.node.gate]]

View ==
    <<[leaf EXCEPT !.seq = 0], [node EXCEPT !.seq = 0], rec, ViewMsgs, budget,
      [t \in Tx |-> ViewOwn(t)], [t \in Tx |-> ViewRef(t)], [t \in Tx |-> ViewPre(t)],
      ViewPeer, ViewGc, [t \in Tx |-> ViewHist(t)],
      [env EXCEPT !.live = IF Reads > 0 THEN @ ELSE {}], ViewReader, ViewHp,
      TypeOK>>

\* The state after the lock CAS and the commit create of t1. It lets
\* ViewReaderCommitted.cfg check the steps after a commit at small bounds.
CommittedInit ==
    LET locked == Bump(AddLocks(InitLeaf, "t1", Slots)) IN
    /\ leaf = locked
    /\ node = InitNode
    /\ rec = [t \in Tx |-> CommittedRec(t)]
    /\ msgs = {}
    /\ budget = MaxMsgs
    /\ own = [t \in Tx |-> [InitOwner EXCEPT
                !.pc = "wb", !.rep = "ok", !.leaf = locked, !.exp = InitLeaf,
                !.guarded = TRUE, !.commitWrite = "Finished", !.commitCreate = TRUE,
                !.outcome = "Committed"]]
    /\ ref = [t \in Tx |-> [InitRef EXCEPT !.pc = "done", !.stop = TRUE]]
    /\ pre = [t \in Tx |-> InitPre]
    /\ peer = [pc |-> "idle", leaf |-> InitLeaf, node |-> InitNode]
    /\ gc = [pc |-> "idle", t |-> "t1", obs |-> Missing, rep |-> "none", pinDone |-> {}]
    /\ hist = [t \in Tx |-> [written |-> TRUE, committed |-> TRUE, aborted |-> FALSE,
                             abortSide |-> FALSE, final |-> TRUE,
                             pendingAfterFinal |-> FALSE,
                             pendingAfterCommit |-> FALSE]]
    /\ env = [n |-> 0, live |-> {}]
    /\ rd = InitRd
    /\ hp = InitHp
CommittedSpec == CommittedInit /\ [][Next]_vars

\* For the View* configs. hack/tla/exact_view.py reads the lines. The
\* comparison makes TLC sort the parts of a value, so that equal values print
\* the same text.
PrintSorted(v) == LET w == TLCEval(v) IN w = w /\ PrintT(ToString(w))
PrintState == PrintSorted(<<"state", vars>>) /\ PrintSorted(<<"view", View>>)
PrintStep == PrintState /\ PrintSorted(<<"next", View'>>)
=============================================================================
