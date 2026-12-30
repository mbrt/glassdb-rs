----------------------------- MODULE BackupView -----------------------------
(***************************************************************************)
(* A view of BackupInstant.tla for TLC. RecordView.tla gives the rules    *)
(* that keep a view exact. The ViewBackupInstant* configs check it.       *)
(*                                                                         *)
(* Each change of a leaf adds one to its sequence, so a leaf state never  *)
(* repeats. A revision that a writer created a body from holds only        *)
(* whether it is the current one, because a CAS from an old one fails. A   *)
(* loaded revision that is old matters only without FixBodySequence: then  *)
(* a body from it can get the path that a mark names later. The CAS in    *)
(* flight of a participant holds only whether it can still land.           *)
(***************************************************************************)
EXTENDS BackupInstant

\* A transaction that ended, or that ends, without a commit.
Failed(t) == pc[t] \in {"done", "failed", "release"} /\ t \notin Committed

\* The writer t can still keep the instant body of leaf l.
CanKeepBody(t, l) ==
    /\ markSeq[l] = 0
    /\ pc[t] \notin {"done", "failed"}
    /\ Plans[t].writes \cap KeysOf(l) # {}

\* The instant body of leaf l that the mark names, or can name later.
BodiesOf(l) == {b.body : b \in {x \in bodies : x.leaf = l /\ x.seq = PathSeq(markSeq[l])}}

\* The copy did not read leaf l yet. It reads only the body that the mark
\* names, and only once.
NotCopied(l) == \A k \in KeysOf(l) : copied[k] = NONE

ViewLoaded(t, l) ==
    LET v == loaded[t][l]
        old == [state |-> "old", body |-> <<>>]
    IN
    IF ~CanKeepBody(t, l) THEN old
    ELSE IF v.seq = seq[l] THEN [state |-> "current", body |-> <<>>]
    \* The first body on a path stays, so a later one has no effect.
    ELSE IF FixBodySequence \/ v.seq = 0 \/ BodiesOf(l) # {} \/ ~NotCopied(l) THEN old
    ELSE [state |-> "old", body |-> v.body]

\* After the instant, only a transaction that can still commit uses its
\* participant.
ViewPart(t) ==
    IF bstat = "committed" /\ pc[t] \notin {"idle", "body", "direct", "sent", "lock", "commit"}
    THEN "none" ELSE part[t]

ViewTx(t) ==
    [pc |-> pc[t],
     kind |-> IF pc[t] \in {"idle", "body"} THEN kind[t] ELSE NONE,
     rec |-> rec[t],
     side |-> IF Failed(t) THEN NONE ELSE side[t],
     obs |-> IF pc[t] \in {"direct", "sent"} THEN obs[t] ELSE NONE,
     part |-> ViewPart(t),
     inFlight |-> InFlight(t),
     readVer |-> IF Failed(t) THEN [k \in Keys |-> NONE] ELSE readVer[t],
     toLock |-> IF pc[t] = "lock" THEN toLock[t] ELSE <<>>,
     wb |-> IF pc[t] \in {"wb", "release"} THEN wb[t] ELSE {},
     sawMark |-> pc[t] \in {"lock", "commit"} /\ sawMark[t],
     after |-> IF Failed(t) THEN {} ELSE after[t] \cap Committed,
     loaded |-> [l \in Leaves |-> ViewLoaded(t, l)],
     view |-> {l \in Leaves : CanKeepBody(t, l) /\ view[t][l] = seq[l]}]

ViewLeaf(l) ==
    [marked |-> l \in marked,
     keptBody |-> markSeq[l] # 0,
     body |-> IF NotCopied(l) THEN BodiesOf(l) ELSE {}]

View ==
    <<bstat, [l \in Leaves |-> ViewLeaf(l)], copied, cur, wl, rl,
      [t \in Txs |-> ViewTx(t)], joinable,
      IF bstat = "pending" THEN {t \in found : rec[t] = "pending"} ELSE {},
      IF bstat = "pending" THEN attempt ELSE 0, hist, TypeOK>>

\* For the View* configs. hack/tla/exact_view.py reads the lines. The
\* comparison makes TLC sort the parts of a value, so that equal values print
\* the same text.
PrintSorted(v) == LET w == TLCEval(v) IN w = w /\ PrintT(ToString(w))
PrintState == PrintSorted(<<"state", vars>>) /\ PrintSorted(<<"view", View>>)
\* TLC runs the parts in order, so it prints a state one time before all its steps.
PrintNext == PrintState /\ Next /\ PrintSorted(<<"next", View'>>)
=============================================================================
