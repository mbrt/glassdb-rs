------------------------------ MODULE RecordInd ------------------------------
(***************************************************************************)
(* The Apalache part of the proof: the constants of the slice, and an     *)
(* arbitrary state that satisfies IndInv. hack/tla/prove.sh checks         *)
(* IndInv /\ A_x => IndInv' for each step operator A_x of RecordLemmas.tla,*)
(* in parallel.                                                            *)
(***************************************************************************)
EXTENDS RecordLemmas, Apalache

\* The constants of the slice (RecordLemmas.tla).
SliceConstInit == SliceConstants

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

=============================================================================
