------------------------------ MODULE WorkerInd ------------------------------
(***************************************************************************)
(* The Apalache part of the proof for a gated worker: the constants of the *)
(* slice, and an arbitrary state that satisfies IndInv of                  *)
(* WorkerLemmas.tla. The header of RecordInd.tla explains IndInit,         *)
(* LooseInit, and Covers.                                                  *)
(***************************************************************************)
EXTENDS WorkerLemmas, Apalache

\* The constants of the slice (WorkerLemmas.tla).
SliceConstInit == SliceConstants

\* A node: whether T holds the gate, and the node sequence.
\* @typeAlias: flatNode = { g: Bool, seq: Int };
\* A mutation: the kind of its sender, whether its object is the node, the
\* nodes, and the statuses of the records.
\* @typeAlias: flatMsg = { from: Str, onNode: Bool, nexp: $flatNode, nnew: $flatNode, rexp: Str, rnew: Str, copy: Int };
\* The fields of the owner that the slice uses, except its nodes.
\* @typeAlias: flatOwn = { pc: Str, rep: Str, admission: Str, guarded: Bool, active: Bool, unresolved: Bool, mayLand: Bool, pendObs: Bool, commitWrite: Str, commitCreate: Bool, sawPending: Bool, createMayLand: Bool, writeMayLand: Bool, commitCreateMayLand: Bool, recSt: Str, knownFinal: Bool, trans: Str, outcome: Str };
WorkerInd_aliases == TRUE

\* @type: ($flatNode) => $node;
MkNode(f) == [gate |-> {t \in Tx : f.g}, seq |-> f.seq]

\* The status gives the locks of a record (RecShapes).
\* @type: (Str) => $rec;
MkRec(st) ==
    [st |-> st,
     locks |-> {s \in {Gate} : st \in {"Pending", "Committed", "Aborted"}},
     writes |-> {}]

\* @type: ($flatMsg) => $msg;
MkMsg(f) ==
    [from |-> <<f.from, IF f.from \in {"own", "pre"} THEN T ELSE "">>,
     obj |-> IF f.onNode THEN "node" ELSE T,
     lexp |-> NoLeaf, lnew |-> NoLeaf,
     nexp |-> MkNode(f.nexp), nnew |-> MkNode(f.nnew),
     rexp |-> MkRec(f.rexp), rnew |-> MkRec(f.rnew),
     copy |-> f.copy]

\* @type: ($flatOwn, $flatNode, $flatNode, $flatNode) => $own;
MkOwn(o, n, nexp, nInDoubt) ==
    [pc |-> o.pc, rep |-> o.rep, stage |-> 1,
     leaf |-> InitLeaf, node |-> MkNode(n),
     exp |-> NoLeaf, inDoubt |-> NoLeaf,
     nexp |-> MkNode(nexp), nInDoubt |-> MkNode(nInDoubt),
     admission |-> o.admission, guarded |-> o.guarded, active |-> o.active,
     unresolved |-> o.unresolved, mayLand |-> o.mayLand, pendObs |-> o.pendObs,
     commitWrite |-> o.commitWrite, commitCreate |-> o.commitCreate,
     sawPending |-> o.sawPending, createMayLand |-> o.createMayLand,
     writeMayLand |-> o.writeMayLand, commitCreateMayLand |-> o.commitCreateMayLand,
     recSt |-> o.recSt, knownFinal |-> o.knownFinal,
     trans |-> o.trans, outcome |-> o.outcome]

\* An arbitrary state with at most 3 mutations in flight. The parts that the
\* slice switches off start at their initial values, as D requires.
IndInit ==
    LET \* @type: $flatNode;
        stored == Gen(1)
        \* @type: $flatNode;
        ownNode == Gen(1)
        \* @type: $flatNode;
        ownExp == Gen(1)
        \* @type: $flatNode;
        ownInDoubt == Gen(1)
        \* @type: $flatNode;
        peerNode == Gen(1)
        \* @type: Set($flatMsg);
        inFlight == Gen(3)
        \* @type: $flatOwn;
        o == Gen(1)
        \* @type: $hist;
        h == Gen(1)
        \* @type: { rec: Str, creates: Int, stop: Bool, prePc: Str, preRep: Str, preTrans: Str, preNew: Str, peerPc: Str, gcPc: Str, gcObs: Str, gcRep: Str, pinDone: Bool };
        rest == Gen(1)
    IN
    /\ node = MkNode(stored)
    /\ rec = [t \in Tx |-> MkRec(rest.rec)]
    /\ msgs = {MkMsg(f) : f \in inFlight}
    /\ budget = Gen(1)
    /\ own = [t \in Tx |-> MkOwn(o, ownNode, ownExp, ownInDoubt)]
    /\ ref = [t \in Tx |-> [pc |-> "off", rep |-> "none", creates |-> rest.creates, stop |-> rest.stop]]
    /\ pre = [t \in Tx |-> [pc |-> rest.prePc, rep |-> rest.preRep, trans |-> rest.preTrans,
                            new |-> MkRec(rest.preNew)]]
    /\ peer = [pc |-> rest.peerPc, leaf |-> InitLeaf, node |-> MkNode(peerNode)]
    /\ gc = [pc |-> rest.gcPc, t |-> T, obs |-> MkRec(rest.gcObs), rep |-> rest.gcRep,
             pinDone |-> {t \in Tx : rest.pinDone}]
    /\ hist = [t \in Tx |-> h]
    /\ leaf = InitLeaf
    /\ env = [n |-> 0, live |-> {}]
    /\ rd = InitRd
    /\ hp = InitHp
    /\ IndInv

\* The same states, from any value of each part. Gen(n) uses 3 where a leaf
\* (3 slots) nests, and 1 where each nested set has at most one element.
LooseInit ==
    /\ node = Gen(1)
    /\ rec = Gen(1)
    /\ msgs = Gen(3)
    /\ budget = Gen(1)
    /\ own = Gen(3)
    /\ ref = Gen(1)
    /\ pre = Gen(1)
    /\ peer = Gen(3)
    /\ gc = Gen(1)
    /\ hist = Gen(1)
    /\ leaf = InitLeaf
    /\ env = [n |-> 0, live |-> {}]
    /\ rd = InitRd
    /\ hp = InitHp
    /\ IndInv

\* @type: ($node) => $node;
Rebuilt(n) == MkNode([g |-> T \in n.gate, seq |-> n.seq])

\* Each part of the state is a value that IndInit builds. Checked on
\* LooseInit.
Covers ==
    /\ node = Rebuilt(node)
    /\ rec = [t \in Tx |-> MkRec(rec[T].st)]
    /\ \A m \in msgs :
        /\ m.from \in {OwnTag(T), PreTag(T), GcTag, Orphan}
        /\ m.obj \in {"node", T}
        /\ m.lexp = NoLeaf /\ m.lnew = NoLeaf
        /\ m.nexp = Rebuilt(m.nexp) /\ m.nnew = Rebuilt(m.nnew)
        /\ m.rexp = MkRec(m.rexp.st) /\ m.rnew = MkRec(m.rnew.st)
    /\ own = [t \in Tx |-> OW]
    /\ OW.stage = 1 /\ OW.leaf = InitLeaf /\ OW.exp = NoLeaf /\ OW.inDoubt = NoLeaf
    /\ OW.node = Rebuilt(OW.node)
    /\ OW.nexp = Rebuilt(OW.nexp) /\ OW.nInDoubt = Rebuilt(OW.nInDoubt)
    /\ ref = [t \in Tx |-> ref[T]]
    /\ ref[T].pc = "off" /\ ref[T].rep = "none"
    /\ pre = [t \in Tx |-> PR] /\ PR.new = MkRec(PR.new.st)
    /\ peer.leaf = InitLeaf /\ peer.node = Rebuilt(peer.node)
    /\ gc.t = T /\ gc.obs = MkRec(gc.obs.st)
    /\ gc.pinDone = {t \in Tx : T \in gc.pinDone}
    /\ hist = [t \in Tx |-> hist[T]]

=============================================================================
