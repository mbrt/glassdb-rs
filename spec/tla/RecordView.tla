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
(*     variable needs a place in View. The exception is a state with no   *)
(*     budget left (Spent): a new step that sends no mutation, and that   *)
(*     changes data of a property, needs its fields there.                *)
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

\* A CAS that expects an old state has no effect, and copies of a CAS on one
\* state act as one (InFlight).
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
              \* The steps read only whether a create can land. A create that a
              \* sender waits for leaves the count with its reply. A create in
              \* doubt never leaves it.
              !.creates = LET waited == IF r.pc = "wait" \/ own[t].pc = "wRecWait" THEN 1 ELSE 0 IN
                          IF own[t].pc \in FromCommit \/ @ <= waited THEN 0 ELSE 1,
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

\* `aborted` serves only the lemmas of the proof and ObservedNext, and `final`
\* and `pendingAfterFinal` only NotPendingAfterAbort.
ViewHist(t) ==
    [hist[t] EXCEPT !.aborted = KeyTx # {} /\ @, !.final = FALSE, !.pendingAfterFinal = FALSE]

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

\* With MaxMsgs, most states of a search have no budget left. Then no step
\* sends a mutation. The mutations in flight can still land, and an owner in its
\* commit can still learn its outcome. All other steps of the owner, the
\* refresher, the preemption, the peer, and GC change nothing that a property
\* reads.
Spent == MaxMsgs > 0 /\ budget = 0
ViewSpentOwn(t) ==
    LET o == ViewOwn(t) IN
    IF o.pc \in {"commitWait", "commitRead"}
    THEN [o EXCEPT !.admission = "closed", !.guarded = FALSE, !.active = FALSE,
                   !.unresolved = FALSE, !.commitWrite = "NotStarted", !.recSt = "Other",
                   !.commitCreateMayLand = FALSE, !.pendObs = FALSE]
    ELSE [InitOwner EXCEPT !.outcome = o.outcome]
\* Only a sender in its commit reads the reply. For the others, the number of
\* mutations with the same effect is enough.
ViewSpentMsgs ==
    LET effect(m) ==
            [ViewMsg(m) EXCEPT !.copy = 0,
                !.from = IF \E t \in Tx : own[t].pc = "commitWait" /\ @ = OwnTag(t) THEN @ ELSE Orphan]
        live == {m \in msgs : ~ExpectsOld(m)}
        \* Copies of a CAS on one state act as one (InFlight).
        count(e) == IF e.obj \in {"leaf", "node"} THEN 1
                    ELSE Cardinality({m \in live : effect(m) = e})
    IN {<<e, count(e)>> : e \in {effect(m) : m \in live}}

FullView ==
    <<[leaf EXCEPT !.seq = 0], [node EXCEPT !.seq = 0], rec, ViewMsgs, budget,
      [t \in Tx |-> ViewOwn(t)], [t \in Tx |-> ViewRef(t)], [t \in Tx |-> ViewPre(t)],
      ViewPeer, ViewGc, [t \in Tx |-> ViewHist(t)],
      [env EXCEPT !.live = IF Reads > 0 THEN @ ELSE {}], ViewReader, ViewHp,
      TypeOK>>

View ==
    IF Spent
    THEN <<[leaf EXCEPT !.seq = 0], [node EXCEPT !.seq = 0], rec, ViewSpentMsgs,
           [t \in Tx |-> ViewSpentOwn(t)], [t \in Tx |-> ViewHist(t)],
           [env EXCEPT !.live = IF Reads > 0 THEN @ ELSE {}], ViewReader, ViewHp, TypeOK>>
    ELSE FullView

\* For the View* configs. hack/tla/exact_view.py reads the lines. The
\* comparison makes TLC sort the parts of a value, so that equal values print
\* the same text.
PrintSorted(v) == LET w == TLCEval(v) IN w = w /\ PrintT(ToString(w))
PrintState == PrintSorted(<<"state", vars>>) /\ PrintSorted(<<"view", View>>)
\* TLC runs the parts in order, so it prints a state one time before all its steps.
PrintNext == PrintState /\ Next /\ PrintSorted(<<"next", View'>>)
=============================================================================
