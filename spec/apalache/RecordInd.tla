------------------------------ MODULE RecordInd ------------------------------
(***************************************************************************)
(* The Apalache part of the proof: the constants of the slice, and an     *)
(* arbitrary state that satisfies IndInv. hack/tla/prove.sh checks         *)
(* IndInv /\ A_x => IndInv' for each step operator A_x of RecordLemmas.tla,*)
(* in parallel.                                                            *)
(*                                                                         *)
(* IndInit builds the state from flat values, so each part has the shape  *)
(* that IndInv requires before the solver starts. This makes the step      *)
(* checks fast. LooseInit takes any value for each part and is slow. The   *)
(* job `covers` of prove.sh checks that IndInit misses no state of         *)
(* LooseInit (Covers).                                                     *)
(***************************************************************************)
EXTENDS RecordLemmas, Apalache

\* The constants of the slice (RecordLemmas.tla).
SliceConstInit == SliceConstants

\* A leaf: the slots that T locks, the writers, and the node sequence.
\* @typeAlias: flatLeaf = { w: Bool, l: Bool, m: Bool, wrW: Str, wrL: Str, seq: Int };
\* A mutation: the kind of its sender, whether its object is the leaf, the
\* leaves, and the statuses of the records.
\* @typeAlias: flatMsg = { from: Str, onLeaf: Bool, lexp: $flatLeaf, lnew: $flatLeaf, rexp: Str, rnew: Str, copy: Int };
\* The fields of the owner that the slice uses, except its leaves.
\* @typeAlias: flatOwn = { pc: Str, rep: Str, admission: Str, guarded: Bool, active: Bool, unresolved: Bool, pendObs: Bool, commitWrite: Str, commitCreate: Bool, sawPending: Bool, createMayLand: Bool, writeMayLand: Bool, commitCreateMayLand: Bool, recSt: Str, knownFinal: Bool, trans: Str, outcome: Str };
RecordInd_aliases == TRUE

\* @type: ($flatLeaf) => $leaf;
MkLeaf(f) ==
    [lk |-> [s \in Slots |->
                {t \in Tx : (s = WKey /\ f.w) \/ (s = LKey /\ f.l) \/ (s = Mem /\ f.m)}],
     wr |-> [k \in Keys |-> IF k = WKey THEN f.wrW ELSE f.wrL],
     seq |-> f.seq]

\* The status gives the locks and the writes of a record (RecShapes).
\* @type: (Str) => $rec;
MkRec(st) ==
    [st |-> st,
     locks |-> {s \in Slots : st \in {"Pending", "Committed", "Aborted"}},
     writes |-> {k \in WriteKeys : st = "Committed"}]

\* @type: ($flatMsg) => $msg;
MkMsg(f) ==
    [from |-> <<f.from, IF f.from \in {"own", "ref"} THEN T ELSE "">>,
     obj |-> IF f.onLeaf THEN "leaf" ELSE T,
     lexp |-> MkLeaf(f.lexp), lnew |-> MkLeaf(f.lnew),
     nexp |-> NoNode, nnew |-> NoNode,
     rexp |-> MkRec(f.rexp), rnew |-> MkRec(f.rnew),
     copy |-> f.copy]

\* @type: ($flatOwn, $flatLeaf, $flatLeaf, $flatLeaf) => $own;
MkOwn(o, l, exp, inDoubt) ==
    [pc |-> o.pc, rep |-> o.rep, stage |-> 1,
     leaf |-> MkLeaf(l), node |-> InitNode,
     exp |-> MkLeaf(exp), inDoubt |-> MkLeaf(inDoubt),
     nexp |-> NoNode, nInDoubt |-> NoNode,
     admission |-> o.admission, guarded |-> o.guarded, active |-> o.active,
     unresolved |-> o.unresolved, mayLand |-> FALSE, pendObs |-> o.pendObs,
     commitWrite |-> o.commitWrite, commitCreate |-> o.commitCreate,
     sawPending |-> o.sawPending, createMayLand |-> o.createMayLand,
     writeMayLand |-> o.writeMayLand, commitCreateMayLand |-> o.commitCreateMayLand,
     recSt |-> o.recSt, knownFinal |-> o.knownFinal,
     trans |-> o.trans, outcome |-> o.outcome]

\* An arbitrary state with at most 3 mutations in flight. The parts that the
\* slice switches off start at their initial values, as D requires.
IndInit ==
    LET \* @type: $flatLeaf;
        stored == Gen(1)
        \* @type: $flatLeaf;
        ownLeaf == Gen(1)
        \* @type: $flatLeaf;
        ownExp == Gen(1)
        \* @type: $flatLeaf;
        ownInDoubt == Gen(1)
        \* @type: $flatLeaf;
        peerLeaf == Gen(1)
        \* @type: Set($flatMsg);
        inFlight == Gen(3)
        \* @type: $flatOwn;
        o == Gen(1)
        \* @type: $ref;
        r == Gen(1)
        \* @type: $hist;
        h == Gen(1)
        \* @type: { rec: Str, peerPc: Str, gcPc: Str, gcObs: Str, gcRep: Str, pinDone: Bool, otherWrote: Bool };
        rest == Gen(1)
    IN
    /\ leaf = MkLeaf(stored)
    /\ rec = [t \in Tx |-> MkRec(rest.rec)]
    /\ msgs = {MkMsg(f) : f \in inFlight}
    /\ budget = Gen(1)
    /\ own = [t \in Tx |-> MkOwn(o, ownLeaf, ownExp, ownInDoubt)]
    /\ ref = [t \in Tx |-> r]
    /\ peer = [pc |-> rest.peerPc, leaf |-> MkLeaf(peerLeaf), node |-> InitNode]
    /\ gc = [pc |-> rest.gcPc, t |-> T, obs |-> MkRec(rest.gcObs), rep |-> rest.gcRep,
             pinDone |-> {t \in Tx : rest.pinDone}]
    /\ hist = [t \in Tx |-> h]
    /\ env = [n |-> IF rest.otherWrote THEN 1 ELSE 0, live |-> {u \in Others : rest.otherWrote}]
    /\ node = InitNode
    /\ pre = [t \in Tx |-> InitPre]
    /\ rd = InitRd
    /\ hp = InitHp
    /\ IndInv

\* The same states, from any value of each part. Gen(n) bounds each nested
\* set and function too, so n must cover the largest one: 3 where a leaf (3
\* slots) or a record (3 locks) nests, and 1 where each nested set has at
\* most one element (one identity, one other writer).
LooseInit ==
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

\* @type: ($leaf) => $leaf;
Rebuilt(l) ==
    MkLeaf([w |-> T \in l.lk[WKey], l |-> T \in l.lk[LKey], m |-> T \in l.lk[Mem],
            wrW |-> l.wr[WKey], wrL |-> l.wr[LKey], seq |-> l.seq])

\* Each part of the state is a value that IndInit builds. Checked on
\* LooseInit.
Covers ==
    /\ leaf = Rebuilt(leaf)
    /\ rec = [t \in Tx |-> MkRec(rec[T].st)]
    /\ \A m \in msgs :
        /\ m.from \in {OwnTag(T), RefTag(T), GcTag, Orphan}
        /\ m.obj \in {"leaf", T}
        /\ m.lexp = Rebuilt(m.lexp) /\ m.lnew = Rebuilt(m.lnew)
        /\ m.nexp = NoNode /\ m.nnew = NoNode
        /\ m.rexp = MkRec(m.rexp.st) /\ m.rnew = MkRec(m.rnew.st)
    /\ own = [t \in Tx |-> OW]
    /\ OW.leaf = Rebuilt(OW.leaf)
    /\ OW.exp = Rebuilt(OW.exp) /\ OW.inDoubt = Rebuilt(OW.inDoubt)
    /\ OW.stage = 1 /\ OW.node = InitNode /\ ~OW.mayLand
    /\ OW.nexp = NoNode /\ OW.nInDoubt = NoNode
    /\ ref = [t \in Tx |-> ref[T]]
    /\ peer.leaf = Rebuilt(peer.leaf) /\ peer.node = InitNode
    /\ gc.t = T /\ gc.obs = MkRec(gc.obs.st)
    /\ gc.pinDone = {t \in Tx : T \in gc.pinDone}
    /\ hist = [t \in Tx |-> hist[T]]
    /\ (env = [n |-> 0, live |-> {}] \/ env = [n |-> 1, live |-> Others])

=============================================================================
