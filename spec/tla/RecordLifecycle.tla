--------------------------- MODULE RecordLifecycle ---------------------------
(***************************************************************************)
(* The lifecycle of a transaction record, and the claims that it lists.   *)
(*                                                                         *)
(* A key identity takes key locks and the membership lock on one leaf,    *)
(* creates its pending record lazily, commits, and writes back. A claim   *)
(* identity is a structural worker: it writes its pending record with the *)
(* gate in its manifest, takes the structural gate of one node, releases  *)
(* it, and commits. Peers wound, blind-wound, help forward, and remove    *)
(* holders. GC deletes final records. See docs/guides/formal-model.md for  *)
(* the scope, the bounds, and the map from each action to the code.       *)
(*                                                                         *)
(* Fault model:                                                            *)
(*   - Each mutation is a message. It lands at any later step, or never:  *)
(*     then it stays in flight. No guard needs an empty network, so the   *)
(*     model needs no step that loses a mutation.                          *)
(*   - A sender can stop waiting at any time and take the result as in    *)
(*     doubt, also after the mutation landed (lost reply).                 *)
(*   - There is no clock. A lease expiry and the missing-record grace can *)
(*     happen at any step, and GC can run at any step (ADR-079).          *)
(*   - A conditional mutation applies only if the object is equal to the  *)
(*     expected value when it lands. A revision depends only on the       *)
(*     content, as on S3 (ADR-043).                                        *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    \* @type: Set(Str);
    KeyTx,                 \* The identities that lock keys of the leaf.
    \* @type: Set(Str);
    ClaimTx,               \* The identities that take the gate of the node.
    \* @type: Int;
    MaxMsgs,               \* The bound on the mutations that the run sends. 0 is no bound.
    \* @type: Int;
    MaxInFlight,           \* The bound on the mutations in flight at one time. 0 is no bound.
    \* @type: Int;
    LockStages,            \* 1: one lock CAS. 2: the lock of LKey is a second member.
    \* @type: Bool;
    LocalPreempt,          \* Older transactions on the owner's instance can wound the identity.
    \* @type: Bool;
    Replay,                \* A key identity can run its commit pass again after a failed validation.
    \* Each flag turns on the fix of a bug. A mutant config turns one off.
    \* @type: Bool;
    FixBlindReadBack,      \* #172: a blind wound after a seen pending record is a reclaimed commit.
    \* @type: Bool;
    FixNodeSeq,            \* #172, ADR-105: a leaf state never repeats, and a round fences an in-doubt CAS.
    \* @type: Bool;
    FixInDoubtUnresolved,  \* #172, ADR-105: a lock CAS still in doubt keeps the owner operation unresolved.
    \* @type: Bool;
    FixPendingCreateGuard, \* ADR-111: an owner does not commit while a pending create can land.
    \* @type: Bool;
    FixNoStageForFinal,    \* #196: a round stages no holder of an identity that the instance knows as final.
    \* @type: Bool;
    FixOpBeforeClaim,      \* #196: a worker opens its owner operation before its claim CAS.
    \* @type: Bool;
    FixClaimSeq,           \* #177, ADR-106/117: a node state never repeats, and a convergence fences an in-doubt CAS.
    \* @type: Bool;
    FixGateFence,          \* #197, ADR-117: an in-doubt gate CAS can still land, and it keeps the worker pinned.
    \* @type: Bool;
    FixGateListed,         \* #197, ADR-117: the record of a worker lists its gate.
    \* @type: Int;
    Reads,                 \* The number of point reads of WKey by a reader on another instance.
    \* @type: Bool;
    LateStatus,            \* A slow status read of another task fills the final-status cache of the reader late.
    \* @type: Bool;
    Helper,                \* A directory locker on another instance helps a committed claim holder.
    \* @type: Int;
    MaxOthers,             \* The number of other identities that write WKey.
    \* @type: Bool;
    FixNoValueRule,        \* #172, ADR-104: a blind wound or a reclaimed commit drops a holder only from a newer observation.
    \* @type: Bool;
    FixFinalRecordReclaimed, \* #172: a known commit with a record of another status is reclaimed.
    \* @type: Bool;
    FixResolveAgain,       \* #173: a read resolves again after each writer that it finds reclaimed.
    \* @type: Bool;
    FixHelpReclaimed,      \* #177: a blind wound of a holder known as committed is reclaimed.
    \* @type: Bool;
    FixNoAckDuringCommit   \* A preemption does not acknowledge while the commit write is in flight.

ASSUME LockStages \in {1, 2}
ASSUME MaxOthers \in {1, 2}
ASSUME Reads \in Nat
ASSUME LateStatus => Reads > 0

Tx == KeyTx \cup ClaimTx

\* The keys of the leaf. A key identity puts WKey and overwrites LKey. While
\* WKey does not exist, its lock also takes the membership lock Mem of the leaf
\* (ADR-077).
WKey == "kw"
LKey == "kl"
Mem == "mem"
Keys == {WKey, LKey}
Slots == Keys \cup {Mem}
WriteKeys == {WKey}

\* The lock slots of each round member of a key identity, if WKey does not
\* exist.
StageSlots(n) ==
    IF LockStages = 1 THEN Slots
    ELSE IF n = 1 THEN {WKey, Mem} ELSE {LKey}

\* Other committed identities that write WKey, in this order. GC deletes the
\* record of each one that no leaf names.
\* @type: Seq(Str);
OtherIds == IF MaxOthers = 1 THEN <<"u1">> ELSE <<"u1", "u2">>
Others == {OtherIds[i] : i \in 1..MaxOthers}
NoWriter == "none"

-----------------------------------------------------------------------------
(* Stored values. A record holds its status and its recovery manifest.     *)

Gate == "gate"
Manifest(t) ==
    IF t \in KeyTx THEN Slots
    ELSE IF FixGateListed THEN {Gate} ELSE {}
Writes(t) == IF t \in KeyTx THEN WriteKeys ELSE {}

\* @type: (Str, Set(Str), Set(Str)) => $rec;
Rec(st, locks, writes) == [st |-> st, locks |-> locks, writes |-> writes]
Missing == Rec("Missing", {}, {})
PendingRec(t) == Rec("Pending", Manifest(t), {})
CommittedRec(t) == Rec("Committed", Manifest(t), Writes(t))
AbortedRec(t) == Rec("Aborted", Manifest(t), {})
\* A wound holds no manifest (ADR-095).
WoundRec(st) == Rec(st, {}, {})

FinalStatuses == {"Committed", "Aborted", "Wounded", "BlindWounded"}
AbortSide == {"Aborted", "Wounded", "BlindWounded"}

InitLeaf == [lk |-> [s \in Slots |-> {}], wr |-> [k \in Keys |-> NoWriter], seq |-> 0]
InitNode == [gate |-> {}, seq |-> 0]
\* No observation.
NoLeaf == [lk |-> [s \in Slots |-> {}], wr |-> [k \in Keys |-> NoWriter], seq |-> -1]
NoNode == [gate |-> {}, seq |-> -1]

\* Each replace of a leaf gives it a new node sequence (ADR-105). Without the
\* fix, a leaf holds no sequence, and an earlier state can come back.
\* @type: ($leaf) => $leaf;
Bump(l) == IF FixNodeSeq THEN [l EXCEPT !.seq = @ + 1] ELSE l
\* The same for the node of the gate (ADR-117).
\* @type: ($node) => $node;
ClaimBump(n) == IF FixClaimSeq THEN [n EXCEPT !.seq = @ + 1] ELSE n

\* @type: ($leaf, Str, Set(Str)) => $leaf;
AddLocks(l, t, ss) ==
    [l EXCEPT !.lk = [s \in Slots |-> IF s \in ss THEN l.lk[s] \cup {t} ELSE l.lk[s]]]
\* @type: ($leaf, Str, Set(Str)) => $leaf;
RemoveLocks(l, t, ss) ==
    [l EXCEPT !.lk = [s \in Slots |-> IF s \in ss THEN l.lk[s] \ {t} ELSE l.lk[s]]]
\* A write-back replaces each lock of t on a key that it wrote with t as the
\* writer, and releases its other locks, in one CAS.
\* @type: ($leaf, Str, Set(Str)) => $leaf;
WriteBack(l, t, writes) ==
    [lk |-> [s \in Slots |-> l.lk[s] \ {t}],
     wr |-> [k \in Keys |-> IF k \in writes /\ t \in l.lk[k] THEN t ELSE l.wr[k]],
     seq |-> l.seq]
\* A help-forward resolves one key of a committed holder.
\* @type: ($leaf, Str, Str, Set(Str)) => $leaf;
HelpForward(l, t, k, writes) ==
    [l EXCEPT !.lk[k] = @ \ {t}, !.wr[k] = IF k \in writes THEN t ELSE @]
\* The slots that a round member locks on the leaf l: a put of a key that
\* exists does not change the key membership (changes_membership in
\* resolve_and_lock).
\* @type: ($leaf, Int) => Set(Str);
PlanSlots(l, n) == StageSlots(n) \ (IF l.wr[WKey] = NoWriter THEN {} ELSE {Mem})
\* @type: ($leaf, Str, Set(Str)) => Bool;
Holds(l, t, ss) == \A s \in ss : t \in l.lk[s]
\* @type: ($leaf, Str) => Bool;
Names(l, t) == \E s \in Slots : t \in l.lk[s]

\* @type: ($node, Str) => $node;
AddGate(n, t) == [n EXCEPT !.gate = @ \cup {t}]
\* @type: ($node, Str) => $node;
RemoveGate(n, t) == [n EXCEPT !.gate = @ \ {t}]

-----------------------------------------------------------------------------
\* @typeAlias: leaf = { lk: Str -> Set(Str), wr: Str -> Str, seq: Int };
\* @typeAlias: node = { gate: Set(Str), seq: Int };
\* @typeAlias: rec = { st: Str, locks: Set(Str), writes: Set(Str) };
\* @typeAlias: msg = { from: <<Str, Str>>, obj: Str, lexp: $leaf, lnew: $leaf, nexp: $node, nnew: $node, rexp: $rec, rnew: $rec, copy: Int };
\* @typeAlias: own = { pc: Str, rep: Str, stage: Int, leaf: $leaf, node: $node, exp: $leaf, inDoubt: $leaf, nexp: $node, nInDoubt: $node, admission: Str, guarded: Bool, active: Bool, unresolved: Bool, mayLand: Bool, pendObs: Bool, commitWrite: Str, commitCreate: Bool, sawPending: Bool, createMayLand: Bool, writeMayLand: Bool, commitCreateMayLand: Bool, recSt: Str, knownFinal: Bool, trans: Str, outcome: Str };
\* @typeAlias: ref = { pc: Str, rep: Str, creates: Int, stop: Bool };
\* @typeAlias: pre = { pc: Str, rep: Str, trans: Str, new: $rec };
\* @typeAlias: hist = { written: Bool, committed: Bool, aborted: Bool, abortSide: Bool, final: Bool, pendingAfterFinal: Bool, pendingAfterCommit: Bool };
\* @typeAlias: rd = { pc: Str, reads: Int, req: Str, snap: $leaf, afterNva: Bool, cache: $leaf, cacheAfterNva: Bool, fst: Str, nva: Bool, misses: Int, w: Str, v: Str, lw: Str, dropped: Bool, late: Str };
RecordLifecycle_aliases == TRUE

VARIABLES
    \* @type: $leaf;
    leaf,   \* The stored leaf.
    \* @type: $node;
    node,   \* The stored node that holds the structural gate.
    \* @type: Str -> $rec;
    rec,    \* rec[t]: the stored record of t.
    \* @type: Set($msg);
    msgs,   \* The mutations in flight (see Copies).
    \* @type: Int;
    budget, \* The number of mutations that the run can still send (MaxMsgs).
    \* @type: Str -> $own;
    own,    \* own[t]: the owner state of t on its database instance.
    \* @type: Str -> $ref;
    ref,    \* ref[t]: the lease refresher of t.
    \* @type: Str -> $pre;
    pre,    \* pre[t]: a local preemption of t (preempt_tx).
    \* @type: { pc: Str, leaf: $leaf, node: $node };
    peer,   \* A writer on another database instance.
    \* @type: { pc: Str, t: Str, obs: $rec, rep: Str, pinDone: Set(Str) };
    gc,     \* The GC of any database instance.
    \* @type: Str -> $hist;
    hist,   \* hist[t]: history variables, for the invariants only.
    \* @type: { n: Int, live: Set(Str) };
    env,    \* The other writers of WKey, and which of their records exist.
    \* @type: $rd;
    rd,     \* A reader on another instance, with its leaf cache and its final-status cache.
    \* @type: { pc: Str, known: Bool, node: $node };
    hp      \* A directory locker on another instance that helps a claim holder.

vars == <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, rd, hp>>

\* The sender of a mutation. A sender waits for at most one mutation. When it
\* stops waiting, its mutation becomes an orphan, which can still land.
\* @type: (Str) => <<Str, Str>>;
OwnTag(t) == <<"own", t>>
\* @type: (Str) => <<Str, Str>>;
RefTag(t) == <<"ref", t>>
\* @type: (Str) => <<Str, Str>>;
PreTag(t) == <<"pre", t>>
\* @type: <<Str, Str>>;
GcTag == <<"gc", "">>
\* @type: <<Str, Str>>;
Orphan == <<"orphan", "">>

InitOwner ==
    [pc |-> "init",
     rep |-> "none",
     stage |-> 1,               \* The round member that the owner sends.
     leaf |-> InitLeaf,         \* The cached leaf observation.
     node |-> InitNode,         \* The cached node observation.
     exp |-> NoLeaf,            \* The leaf that the last lock CAS expected.
     inDoubt |-> NoLeaf,        \* The leaf that an in-doubt lock CAS expected.
     nexp |-> NoNode,           \* The node that the last gate CAS expected.
     nInDoubt |-> NoNode,       \* The node that an in-doubt gate CAS expected.
     admission |-> "open",      \* OwnerAdmission
     guarded |-> FALSE,         \* An owner operation was opened (OwnerOperations::Guarded).
     active |-> FALSE,          \* An owner operation is active.
     unresolved |-> FALSE,      \* An owner operation ended unresolved.
     mayLand |-> FALSE,         \* The claim of a worker can still land.
     pendObs |-> FALSE,         \* The owner saw its own pending record.
     commitWrite |-> "NotStarted",
     commitCreate |-> FALSE,    \* The last commit write was a create.
     sawPending |-> FALSE,      \* CommitAttempts::saw_pending
     createMayLand |-> FALSE,   \* CommitAttempts::create_may_land
     writeMayLand |-> FALSE,    \* CommitAttempts::write_may_land
     commitCreateMayLand |-> FALSE, \* OwnerLifecycle::commit_create_may_land
     recSt |-> "Other",         \* OwnerRecordState
     knownFinal |-> FALSE,      \* The instance knows an abort-side status, or that the identity cannot commit.
     trans |-> "none",
     outcome |-> "none"]

InitRd ==
    [pc |-> "idle",
     reads |-> Reads,           \* The reads that the reader can still start.
     req |-> "any",             \* The requirement of the next load: any cached leaf, or fresh.
     snap |-> InitLeaf,         \* The leaf that the read loaded.
     afterNva |-> FALSE,        \* The load reaches the no-value requirement.
     cache |-> InitLeaf,        \* The cached leaf of the instance.
     cacheAfterNva |-> FALSE,   \* The cached leaf reaches the no-value requirement.
     fst |-> "none",            \* The final-status cache entry of the identity.
     nva |-> FALSE,             \* The entry has a no-value requirement.
     misses |-> 0,              \* The read found a reclaimed writer at least once.
     w |-> NoWriter,            \* The effective writer of the loaded entry.
     v |-> NoWriter,            \* The value that the read returns, as the identity that wrote it.
     lw |-> NoWriter,           \* The writer that the read reports for validation.
     late |-> "none",           \* The status read of a slow task that missed the map.
     dropped |-> FALSE]         \* The read dropped a committed holder of WKey.

InitHp == [pc |-> "idle", known |-> FALSE, node |-> InitNode]

InitRef == [pc |-> "off", rep |-> "none", creates |-> 0, stop |-> FALSE]
InitPre == [pc |-> "idle", rep |-> "none", trans |-> "none", new |-> Missing]

Init ==
    /\ leaf = InitLeaf
    /\ node = InitNode
    /\ rec = [t \in Tx |-> Missing]
    /\ msgs = {}
    /\ budget = MaxMsgs
    /\ own = [t \in Tx |-> InitOwner]
    /\ ref = [t \in Tx |-> InitRef]
    /\ pre = [t \in Tx |-> InitPre]
    /\ peer = [pc |-> "idle", leaf |-> InitLeaf, node |-> InitNode]
    /\ gc = [pc |-> "idle", t |-> CHOOSE t \in Tx : TRUE, obs |-> Missing, rep |-> "none",
             pinDone |-> {}]
    /\ hist = [t \in Tx |-> [written |-> FALSE, committed |-> FALSE, aborted |-> FALSE,
                             abortSide |-> FALSE, final |-> FALSE,
                             pendingAfterFinal |-> FALSE,
                             pendingAfterCommit |-> FALSE]]
    /\ env = [n |-> 0, live |-> {}]
    /\ rd = InitRd
    /\ hp = InitHp

\* The mutations in flight are a set of messages. A message holds the part of
\* its object (leaf, node, or record), and dummy values in the other parts.
\* Equal mutations in flight are copies 1..k of one content, so the set is a
\* bag of contents: a new copy takes the next number, and only the top copy
\* lands.
\* @type: ($msg) => $msg;
Content(m) == [m EXCEPT !.copy = 0]
\* @type: ($msg) => Int;
Copies(c) == Cardinality({x \in msgs : Content(x) = c})
\* @type: ($msg) => Bool;
Top(m) == m.copy = Copies(Content(m))

\* A CAS that expects an old state cannot apply, because a leaf or node state
\* never repeats (FixNodeSeq, FixClaimSeq). From an orphan, it has no effect at
\* all.
\* @type: ($msg) => Bool;
ExpectsOld(m) ==
    \/ m.obj = "leaf" /\ m.lexp.seq # leaf.seq
    \/ m.obj = "node" /\ m.nexp.seq # node.seq
\* @type: ($msg) => Bool;
NoEffect(m) == m.from = Orphan /\ ExpectsOld(m)
\* The mutations that count for MaxInFlight. Two copies of a CAS on one leaf or
\* node state act as one, because the first one that applies makes the other one
\* old.
InFlight ==
    {IF m.obj \in {"leaf", "node"} THEN Content(m) ELSE m : m \in {x \in msgs : ~NoEffect(x)}}

\* A step uses one unit of the budget.
Spend ==
    IF MaxMsgs = 0 THEN UNCHANGED budget
    ELSE budget > 0 /\ budget' = budget - 1

\* @type: ($msg) => Bool;
SendMsg(c) ==
    /\ MaxInFlight = 0 \/ Cardinality(InFlight) < MaxInFlight
    /\ Spend
    /\ msgs' = msgs \cup {[c EXCEPT !.copy = Copies(c) + 1]}
\* The sender from sends a mutation that expects exp and writes new.
\* @type: (<<Str, Str>>, $leaf, $leaf) => Bool;
SendL(from, exp, new) ==
    SendMsg([from |-> from, obj |-> "leaf", lexp |-> exp, lnew |-> new,
             nexp |-> NoNode, nnew |-> NoNode, rexp |-> Missing, rnew |-> Missing, copy |-> 0])
\* @type: (<<Str, Str>>, $node, $node) => Bool;
SendN(from, exp, new) ==
    SendMsg([from |-> from, obj |-> "node", lexp |-> NoLeaf, lnew |-> NoLeaf,
             nexp |-> exp, nnew |-> new, rexp |-> Missing, rnew |-> Missing, copy |-> 0])
\* @type: (<<Str, Str>>, Str, $rec, $rec) => Bool;
SendR(from, t, exp, new) ==
    SendMsg([from |-> from, obj |-> t, lexp |-> NoLeaf, lnew |-> NoLeaf,
             nexp |-> NoNode, nnew |-> NoNode, rexp |-> exp, rnew |-> new, copy |-> 0])

\* The sender stops waiting. The result is in doubt. A sender has at most one
\* mutation in flight under its own tag. It becomes the next copy of the
\* orphan content.
\* @type: (<<Str, Str>>) => Bool;
StopWaiting(from) ==
    msgs' = {IF x.from = from
             THEN LET c == [Content(x) EXCEPT !.from = Orphan]
                  IN [c EXCEPT !.copy = Copies(c) + 1]
             ELSE x : x \in msgs}

-----------------------------------------------------------------------------
(* Backend *)

\* A mutation lands. Its sender gets the result, unless it stopped waiting.
\* @type: ($msg) => Bool;
Land(m) ==
    LET ok == CASE m.obj = "leaf" -> leaf = m.lexp
                [] m.obj = "node" -> node = m.nexp
                [] OTHER -> rec[m.obj] = m.rexp
        rep == IF ok THEN "ok" ELSE "rej"
        isRec == m.obj \notin {"leaf", "node"}
    IN
    /\ msgs' = msgs \ {m}
    /\ leaf' = IF ok /\ m.obj = "leaf" THEN m.lnew ELSE leaf
    /\ node' = IF ok /\ m.obj = "node" THEN m.nnew ELSE node
    /\ IF ok /\ isRec
       THEN /\ rec' = [rec EXCEPT ![m.obj] = m.rnew]
            /\ hist' = [hist EXCEPT ![m.obj] =
                 [written |-> @.written \/ m.rnew.st # "Missing",
                  committed |-> @.committed \/ m.rnew.st = "Committed",
                  aborted |-> @.aborted \/ m.rnew.st = "Aborted",
                  abortSide |-> @.abortSide \/ m.rnew.st \in {"Aborted", "Wounded"},
                  final |-> @.final \/ m.rnew.st \in FinalStatuses,
                  pendingAfterFinal |-> @.pendingAfterFinal \/
                                        (m.rnew.st = "Pending" /\ @.final),
                  pendingAfterCommit |-> @.pendingAfterCommit \/
                                         (m.rnew.st = "Pending" /\ @.committed)]]
       ELSE UNCHANGED <<rec, hist>>
    /\ own' = [t \in Tx |-> IF m.from = OwnTag(t) THEN [own[t] EXCEPT !.rep = rep] ELSE own[t]]
    /\ ref' = [t \in Tx |-> IF m.from = RefTag(t) THEN [ref[t] EXCEPT !.rep = rep] ELSE ref[t]]
    /\ pre' = [t \in Tx |-> IF m.from = PreTag(t) THEN [pre[t] EXCEPT !.rep = rep] ELSE pre[t]]
    /\ gc' = IF m.from = GcTag THEN [gc EXCEPT !.rep = rep] ELSE gc
    /\ UNCHANGED <<budget, peer, env, rd, hp>>

-----------------------------------------------------------------------------
(* The owner lifecycle: OwnerLifecycle in                                   *)
(* glassdb-trans/src/monitor/owner.rs.                                      *)

\* @type: (Str, $own) => Bool;
SetOwn(t, o) == own' = [own EXCEPT ![t] = o]

\* record_durable_observation: the instance keeps the abort-side status that
\* it wrote or saw (known_final_status), and the owner keeps a wound.
\* @type: ($own, $rec) => $own;
KnowFinal(o, r) ==
    [o EXCEPT !.knownFinal = @ \/ r.st \in AbortSide,
              !.recSt = IF r.st \in {"Wounded", "BlindWounded"} THEN r.st ELSE @,
              !.admission = IF r.st \in FinalStatuses THEN "closed" ELSE @]

\* OwnedTxRuntime::cannot_commit: a close before the commit write makes the
\* identity aborted for its own instance, because begin_commit_write refuses it
\* now. Its record can still be pending.
\* @type: ($own) => $own;
CloseKnown(o) ==
    [o EXCEPT !.admission = "closed",
              !.knownFinal = @ \/ o.commitWrite = "NotStarted"]

\* OwnerRetirementProof
\* @type: ($own) => Str;
Retirement(o) ==
    IF ~o.guarded THEN "Internal"
    ELSE IF ~o.active /\ ~o.unresolved THEN "Guarded"
    ELSE "Unavailable"

\* commit_write_fenced in OwnerLifecycle::close.
\* @type: ($own) => Bool;
CommitFenced(o) ==
    \/ o.commitWrite = "NotStarted"
    \/ ~o.commitCreateMayLand /\ (o.commitWrite = "Lost" \/ o.recSt = "Wounded")

\* The record of the identity is engaged once the owner registered it. A
\* worker that sends its pending create again goes back to "init" for one
\* step. The resend does not read admission, so a preemption in that step is
\* the same as one just before or after it.
\* @type: ($own) => Bool;
Engaged(o) == o.pc # "init"

StopRefresh(t) ==
    ref' = [ref EXCEPT ![t].stop = TRUE, ![t].pc = IF @ = "run" THEN "done" ELSE @]

\* The end of a commit pass with an error. A CAS that is still in doubt keeps
\* the owner operation unresolved (ADR-105).
\* @type: ($own) => $own;
EndPass(o) ==
    [o EXCEPT !.pc = "abort", !.active = FALSE,
              !.unresolved = @ \/ (FixInDoubtUnresolved /\ o.inDoubt # NoLeaf)]

-----------------------------------------------------------------------------
(* Key owner. Maps to the commit pass in glassdb-trans/src/algo.rs and the *)
(* leaf coordinator round in leaf_coord.rs.                                *)

\* Sends the round member of the current stage from the leaf l. The owner
\* lists the locks before it sends the CAS (ADR-095), so its records name
\* them. A round stages no member that adds holders of an identity that the
\* instance knows as final (#196).
\* @type: (Str, $own, $leaf) => Bool;
SendLock(t, o, l) ==
    IF FixNoStageForFinal /\ o.knownFinal
    THEN SetOwn(t, EndPass(o)) /\ UNCHANGED <<msgs, budget>>
    ELSE /\ SendL(OwnTag(t), l, Bump(AddLocks(l, t, PlanSlots(l, o.stage))))
         /\ SetOwn(t, [o EXCEPT !.pc = "lockWait", !.rep = "none", !.leaf = l, !.exp = l])

\* The round member of the current stage holds its slots.
\* @type: ($own, $leaf) => $own;
Locked(o, l) ==
    IF o.stage < LockStages
    THEN [o EXCEPT !.pc = "stage", !.stage = @ + 1, !.leaf = l, !.inDoubt = NoLeaf]
    ELSE [o EXCEPT !.pc = "locked", !.leaf = l, !.inDoubt = NoLeaf]

\* The commit pass opens its owner operation, and the refresher starts.
OwnerStart(t) ==
    /\ t \in KeyTx
    /\ own[t].pc = "init"
    /\ IF own[t].admission = "closed"
       THEN SetOwn(t, [own[t] EXCEPT !.pc = "done"]) /\ UNCHANGED <<msgs, budget, ref>>
       ELSE /\ SendLock(t, [own[t] EXCEPT !.active = TRUE, !.guarded = TRUE], own[t].leaf)
            /\ ref' = [ref EXCEPT ![t].pc = "run"]
    /\ UNCHANGED <<leaf, node, rec, pre, peer, gc, hist, env, rd, hp>>

\* The next round member, from the leaf that the last CAS wrote. After a
\* replay, the identity can hold the locks already, and the round sends no CAS.
OwnerStage(t) ==
    LET o == own[t] IN
    /\ o.pc = "stage"
    /\ IF ~(FixNoStageForFinal /\ o.knownFinal) /\ Holds(leaf, t, PlanSlots(leaf, o.stage))
       THEN SetOwn(t, Locked(o, leaf)) /\ UNCHANGED <<msgs, budget>>
       ELSE SendLock(t, o, o.leaf)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

\* In one round of the owner's instance, an older member removes every lock
\* of t, which the instance knows as final, and the member of t stages its
\* lock in the same CAS (#196). With the fix, SendLock skips the member.
OwnerStageMerged(t) ==
    LET o == own[t]
        swept == RemoveLocks(leaf, t, Slots)
    IN
    /\ o.pc = "stage"
    /\ o.knownFinal
    /\ ~FixNoStageForFinal
    /\ t \in leaf.lk[Mem]
    /\ SendL(OwnTag(t), leaf, Bump(AddLocks(swept, t, PlanSlots(swept, o.stage))))
    /\ SetOwn(t, [o EXCEPT !.pc = "lockWait", !.rep = "none", !.leaf = leaf, !.exp = leaf])
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerLockReply(t) ==
    LET o == own[t] IN
    /\ o.pc = "lockWait"
    /\ o.rep # "none"
    /\ SetOwn(t, IF o.rep = "ok"
                 THEN Locked(o, Bump(AddLocks(o.exp, t, PlanSlots(o.exp, o.stage))))
                 ELSE [o EXCEPT !.pc = "reload"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* The reply is lost, or it is late. The CAS can still land.
OwnerLockInDoubt(t) ==
    /\ own[t].pc = "lockWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "reload", !.inDoubt = own[t].exp])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* The round loads the leaf again. It plans only on a leaf that fences each
\* in-doubt CAS (ADR-105): while the leaf is in the state that the CAS
\* expected, the round writes the loaded state again. It skips a member of an
\* identity that the instance knows as final before it looks at the locks
\* (plan_mutation).
OwnerReload(t) ==
    LET o == own[t]
        l == leaf
    IN
    /\ o.pc = "reload"
    /\ IF FixNoStageForFinal /\ o.knownFinal
       THEN SetOwn(t, EndPass(o)) /\ UNCHANGED <<msgs, budget>>
       ELSE IF Holds(l, t, PlanSlots(l, o.stage))
       THEN SetOwn(t, Locked(o, l)) /\ UNCHANGED <<msgs, budget>>
       ELSE IF FixNodeSeq /\ o.inDoubt = l
       THEN /\ SendL(OwnTag(t), l, Bump(l))
            /\ SetOwn(t, [o EXCEPT !.pc = "fenceWait", !.rep = "none", !.leaf = l])
       \* A changed leaf fences the CAS. Without a node sequence, the round
       \* takes this as proof, but an earlier state can come back.
       ELSE SendLock(t, [o EXCEPT !.inDoubt = NoLeaf], l)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerFenceEnd(t) ==
    /\ own[t].pc = "fenceWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "reload"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* The commit pass ends with an error. It can be in doubt also when the leaf
\* fenced each lock CAS: a round that ends with an error reports each member
\* that was in doubt once (ever_in_doubt), and a lock timeout does not know
\* what the round did.
OwnerGiveUp(t) ==
    /\ own[t].pc = "reload"
    /\ \E doubt \in {FALSE, FixInDoubtUnresolved} :
         SetOwn(t, [EndPass(own[t]) EXCEPT !.unresolved = @ \/ doubt])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* The validation under the locks fails (TransError::Retry). The pass settles
\* its owner operation, and the body runs again under the same identity, which
\* keeps its locks.
OwnerReplay(t) ==
    /\ Replay
    /\ t \in KeyTx
    /\ own[t].pc = "locked"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "replay", !.active = FALSE])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* The next commit pass. begin_owner_operation fails when admission is closed.
\* The body writes the same keys again.
OwnerNextPass(t) ==
    /\ own[t].pc = "replay"
    /\ SetOwn(t, IF own[t].admission = "closed" THEN [own[t] EXCEPT !.pc = "abort"]
                 ELSE [own[t] EXCEPT !.pc = "reload", !.active = TRUE, !.stage = 1])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* TxPass::write_back, from the current leaf.
OwnerWriteBack(t) ==
    LET o == own[t] IN
    /\ o.pc = "wb"
    /\ IF Names(leaf, t)
       THEN /\ SendL(OwnTag(t), leaf, Bump(WriteBack(leaf, t, Writes(t))))
            /\ SetOwn(t, [o EXCEPT !.pc = "wbWait", !.rep = "none"])
       ELSE /\ SetOwn(t, [o EXCEPT !.pc = "done"])
            /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerWriteBackEnd(t) ==
    /\ own[t].pc = "wbWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wb"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

-----------------------------------------------------------------------------
(* Claim owner: a gated worker. begin_owned_worker and begin_gated_worker   *)
(* in structural/nodes.rs; persist_and_open, end, and finalize in           *)
(* structural/identity.rs; acquire_gate and release_gate in                 *)
(* node_locking.rs.                                                         *)

\* begin_persisted_tx: create the pending record with the gate in its
\* manifest, before the gate CAS. A create that can land stays in the count
\* of pending_creates_may_land until it lands or is rejected.
WorkerRecord(t) ==
    /\ t \in ClaimTx
    /\ own[t].pc = "init"
    /\ SendR(OwnTag(t), t, Missing, PendingRec(t))
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wRecWait", !.rep = "none"])
    /\ ref' = [ref EXCEPT ![t].creates = @ + 1]
    /\ UNCHANGED <<leaf, node, rec, pre, peer, gc, hist, env, rd, hp>>

\* persist_pending_tx: a rejection reads the record. A final or absent
\* record ends the worker.
WorkerRecordReply(t) ==
    LET o == own[t]
        seen == o.rep = "ok" \/ rec[t].st = "Pending"
    IN
    /\ o.pc = "wRecWait"
    /\ o.rep # "none"
    /\ SetOwn(t, IF seen THEN [o EXCEPT !.pc = "wOp", !.pendObs = TRUE]
                 ELSE [KnowFinal(o, rec[t]) EXCEPT !.pc = "abort"])
    /\ ref' = [ref EXCEPT ![t].creates = @ - 1]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, pre, peer, gc, hist, env, rd, hp>>

\* An in-doubt create is sent again.
WorkerRecordInDoubt(t) ==
    /\ own[t].pc = "wRecWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "init"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* begin_owner_operation fails when admission is closed, and the worker
\* finalizes at once. Without the fix of #196, the worker sends its claim
\* CAS without an owner operation.
WorkerOp(t) ==
    LET o == own[t] IN
    /\ o.pc = "wOp"
    /\ SetOwn(t, IF ~FixOpBeforeClaim THEN [o EXCEPT !.pc = "wGate"]
                 ELSE IF o.admission = "closed" THEN [o EXCEPT !.pc = "locked"]
                 ELSE [o EXCEPT !.pc = "wGate", !.active = TRUE, !.guarded = TRUE])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* @type: (Str, $own, $node) => Bool;
SendGate(t, o, n) ==
    /\ SendN(OwnTag(t), n, ClaimBump(AddGate(n, t)))
    /\ SetOwn(t, [o EXCEPT !.pc = "wGateWait", !.rep = "none", !.node = n, !.nexp = n])

WorkerGate(t) ==
    /\ own[t].pc = "wGate"
    /\ SendGate(t, own[t], own[t].node)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

WorkerGateReply(t) ==
    LET o == own[t] IN
    /\ o.pc = "wGateWait"
    /\ o.rep # "none"
    /\ SetOwn(t, IF o.rep = "ok"
                 THEN [o EXCEPT !.pc = "wWork", !.nInDoubt = NoNode]
                 ELSE [o EXCEPT !.pc = "wGateReload"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

WorkerGateInDoubt(t) ==
    /\ own[t].pc = "wGateWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wGateReload", !.nInDoubt = own[t].nexp])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* NodeStore::converge: load the node again. It fences an in-doubt CAS as
\* the leaf round does (ADR-117). Without the fix of #197, the worker takes
\* an in-doubt gate CAS as not taken.
WorkerGateReload(t) ==
    LET o == own[t]
        n == node
    IN
    /\ o.pc = "wGateReload"
    /\ IF t \in n.gate
       THEN SetOwn(t, [o EXCEPT !.pc = "wWork", !.node = n, !.nInDoubt = NoNode])
            /\ UNCHANGED <<msgs, budget>>
       ELSE IF ~FixGateFence /\ o.nInDoubt # NoNode
       THEN SetOwn(t, [o EXCEPT !.pc = "wEnd", !.mayLand = FALSE])
            /\ UNCHANGED <<msgs, budget>>
       ELSE IF FixClaimSeq /\ o.nInDoubt = n
       THEN /\ SendN(OwnTag(t), n, ClaimBump(n))
            /\ SetOwn(t, [o EXCEPT !.pc = "wFenceWait", !.rep = "none", !.node = n])
       ELSE SendGate(t, [o EXCEPT !.nInDoubt = NoNode], n)
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

WorkerFenceEnd(t) ==
    /\ own[t].pc = "wFenceWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wGateReload"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* The convergence ends with an error. A CAS that is still in doubt is
\* MutationInDoubt.
WorkerGateGiveUp(t) ==
    /\ own[t].pc = "wGateReload"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "wEnd", !.mayLand = own[t].nInDoubt # NoNode])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* release_gate, from the current node.
WorkerRelease(t) ==
    LET o == own[t] IN
    /\ o.pc = "wWork"
    /\ IF t \in node.gate
       THEN /\ SendN(OwnTag(t), node, ClaimBump(RemoveGate(node, t)))
            /\ SetOwn(t, [o EXCEPT !.pc = "wRelWait", !.rep = "none"])
       ELSE /\ SetOwn(t, [o EXCEPT !.pc = "wEnd", !.mayLand = FALSE])
            /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

\* A rejected release loads again. An in-doubt release is Unavailable: it
\* removes a holder, so it does not pin the worker.
WorkerReleaseEnd(t) ==
    LET o == own[t] IN
    /\ o.pc = "wRelWait"
    /\ SetOwn(t, IF o.rep = "rej" THEN [o EXCEPT !.pc = "wWork"]
                 ELSE [o EXCEPT !.pc = "wEnd", !.mayLand = FALSE])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* StructuralIdentity::end: settle the owner operation. A claim that can
\* land keeps it unresolved, and the worker aborts. Otherwise it commits
\* its record with the manifest (finish_persisted_tx). Without the fix of
\* #196, an in-doubt claim opens an owner operation only now, and only if
\* admission is still open.
WorkerEnd(t) ==
    LET o == own[t]
        settled ==
            IF FixOpBeforeClaim
            THEN [o EXCEPT !.active = FALSE, !.unresolved = @ \/ o.mayLand]
            ELSE IF o.mayLand /\ o.admission = "open"
            THEN [o EXCEPT !.guarded = TRUE, !.unresolved = TRUE]
            ELSE o
    IN
    /\ o.pc = "wEnd"
    /\ SetOwn(t, [settled EXCEPT !.pc = IF o.mayLand THEN "abort" ELSE "locked"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

-----------------------------------------------------------------------------
(* Commit and abort, shared by both kinds of owner: commit_tx,              *)
(* close_and_abort_owned_tx in monitor.rs, and persist_committed_record in  *)
(* monitor/record_writes.rs.                                                *)

\* commit_tx: stop the refresh, then begin_commit_write. Closed admission,
\* or a pending create that can still land (ADR-111), refuses the commit.
OwnerCommit(t) ==
    LET o == own[t]
        exp == IF o.pendObs THEN PendingRec(t) ELSE Missing
    IN
    /\ o.pc = "locked"
    /\ StopRefresh(t)
    /\ IF o.admission = "closed" \/ (FixPendingCreateGuard /\ ref[t].creates > 0)
       THEN /\ SetOwn(t, [o EXCEPT !.pc = "abort", !.active = FALSE])
            /\ UNCHANGED <<msgs, budget>>
       ELSE /\ SendR(OwnTag(t), t, exp, CommittedRec(t))
            /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                   !.commitWrite = "InFlight",
                                   !.commitCreate = ~o.pendObs,
                                   !.sawPending = o.pendObs])
    /\ UNCHANGED <<leaf, node, rec, pre, peer, gc, hist, env, rd, hp>>

\* The end of persist_committed_record, and of the commit pass. After a commit
\* that ends in doubt, the owner aborts (Algo::end, finalize in
\* structural/identity.rs), which keeps a commit that can have landed.
\* @type: ($own, Str, Str, Str) => $own;
CommitEnd(o, outcome, write, next) ==
    [o EXCEPT !.pc = next, !.outcome = outcome, !.commitWrite = write,
              !.active = FALSE,
              !.commitCreateMayLand = o.createMayLand]

OwnerCommitReply(t) ==
    /\ own[t].pc = "commitWait"
    /\ own[t].rep # "none"
    /\ SetOwn(t, IF own[t].rep = "ok"
                 THEN CommitEnd(own[t], "Committed", "Finished", "wb")
                 ELSE [own[t] EXCEPT !.pc = "commitRead"])
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerCommitInDoubt(t) ==
    /\ own[t].pc = "commitWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = "commitRead",
                                !.writeMayLand = TRUE,
                                !.createMayLand = @ \/ own[t].commitCreate])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

\* read_in_doubt_commit_before_reclaim: the deadline passes.
OwnerCommitDeadline(t) ==
    /\ own[t].pc = "commitRead"
    /\ own[t].writeMayLand
    /\ SetOwn(t, CommitEnd(own[t], "InDoubt", "Finished", "abort"))
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, ref, pre, peer, gc, hist, env, rd, hp>>

\* classify_commit_observation on a fresh read of the record.
OwnerCommitRead(t) ==
    LET o == own[t]
        st == rec[t].st
    IN
    /\ o.pc = "commitRead"
    /\ CASE st = "Committed" ->
              SetOwn(t, CommitEnd(o, "Committed", "Finished", "wb")) /\ UNCHANGED <<msgs, budget>>
         [] st \in {"Aborted", "Wounded"} ->
              SetOwn(t, KnowFinal(CommitEnd(o, "Lost", "Lost", "abort"), rec[t]))
              /\ UNCHANGED <<msgs, budget>>
         \* The guards of a CASE must exclude each other: if two hold, TLA+
         \* leaves the choice open, and only TLC takes the first one.
         [] st = "BlindWounded" ->
              /\ SetOwn(t, IF o.sawPending /\ FixBlindReadBack
                           THEN CommitEnd(o, "Committed", "Finished", "done")
                           ELSE IF o.createMayLand /\ FixBlindReadBack
                           THEN CommitEnd(o, "InDoubt", "Finished", "abort")
                           ELSE KnowFinal(CommitEnd(o, "Lost", "Lost", "abort"), rec[t]))
              /\ UNCHANGED <<msgs, budget>>
         [] st = "Missing" ->
              SetOwn(t, CommitEnd(o, "InDoubt", "Finished", "abort")) /\ UNCHANGED <<msgs, budget>>
         [] st = "Pending" ->
              /\ SendR(OwnTag(t), t, PendingRec(t), CommittedRec(t))
              /\ SetOwn(t, [o EXCEPT !.pc = "commitWait", !.rep = "none",
                                     !.commitCreate = FALSE, !.sawPending = TRUE,
                                     !.pendObs = TRUE])
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

\* OwnerLifecycle::close with OwnerCloseReason::OwnerAbort.
OwnerClose(t) ==
    LET o == own[t]
        retired == Retirement(o) # "Unavailable"
        started == o.commitWrite # "NotStarted"
        trans == IF started /\ o.recSt \notin {"Wounded", "BlindWounded"}
                 THEN IF retired THEN "PreserveCommit" ELSE "WoundIfPresent"
                 ELSE IF retired /\ CommitFenced(o) THEN "Acknowledge" ELSE "EnsureWounded"
    IN
    /\ o.pc = "abort"
    /\ SetOwn(t, [CloseKnown(o) EXCEPT !.pc = IF trans = "PreserveCommit" THEN "done" ELSE "abortStep",
                                     !.trans = trans])
    /\ StopRefresh(t)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, pre, peer, gc, hist, env, rd, hp>>

\* classify_abort_observation: the record that a transition writes on r, or
\* r itself when the transition is settled.
\* @type: (Str, $rec, Str) => $rec;
AbortTarget(trans, r, t) ==
    IF trans = "WoundIfPresent" /\ r.st = "Missing" THEN r
    ELSE IF trans = "Acknowledge"
    THEN IF r.st \in {"Aborted", "Committed"} THEN r ELSE AbortedRec(t)
    ELSE IF r.st = "Missing" THEN WoundRec("BlindWounded")
    ELSE IF r.st \in FinalStatuses THEN r
    ELSE WoundRec("Wounded")

\* advance_abort_transition, on a fresh read.
OwnerAbortStep(t) ==
    LET o == own[t]
        new == AbortTarget(o.trans, rec[t], t)
    IN
    /\ o.pc = "abortStep"
    /\ IF new = rec[t]
       THEN SetOwn(t, [o EXCEPT !.pc = "done"]) /\ UNCHANGED <<msgs, budget>>
       ELSE /\ SendR(OwnTag(t), t, rec[t], new)
            /\ SetOwn(t, [o EXCEPT !.pc = "abortWait", !.rep = "none"])
    /\ UNCHANGED <<leaf, node, rec, ref, pre, peer, gc, hist, env, rd, hp>>

OwnerAbortEnd(t) ==
    /\ own[t].pc = "abortWait"
    /\ SetOwn(t, [own[t] EXCEPT !.pc = IF own[t].rep = "ok" THEN "done" ELSE "abortStep"])
    /\ UNCHANGED <<leaf, node, rec, budget, ref, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(OwnTag(t))

-----------------------------------------------------------------------------
(* Local preemption: preempt_tx and preemption_plan in monitor.rs. An older *)
(* transaction on the owner's instance wounds t, while the owner of t keeps *)
(* running. More preemptions can follow, one after the other, also during   *)
(* the owner abort. When the owner is done, a wound from its instance is    *)
(* the same as the wound of a peer.                                         *)

\* OwnerLifecycle::close with OwnerCloseReason::Preemption. While the commit
\* write is in flight, commit recovery can still read the record, so it does
\* not acknowledge.
PreClose(t) ==
    LET o == own[t]
        trans == IF /\ Engaged(o) /\ Retirement(o) = "Guarded" /\ CommitFenced(o)
                    /\ ~(FixNoAckDuringCommit /\ o.commitWrite = "InFlight")
                 THEN "Acknowledge" ELSE "EnsureWounded"
    IN
    /\ LocalPreempt
    /\ pre[t].pc = "idle"
    /\ Engaged(o)
    /\ o.pc # "done"
    /\ SetOwn(t, CloseKnown(o))
    /\ pre' = [pre EXCEPT ![t].pc = "step", ![t].trans = trans]
    /\ StopRefresh(t)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, peer, gc, hist, env, rd, hp>>

PreStep(t) ==
    LET new == AbortTarget(pre[t].trans, rec[t], t) IN
    /\ pre[t].pc = "step"
    /\ IF new = rec[t]
       THEN /\ pre' = [pre EXCEPT ![t].pc = "idle"]
            /\ SetOwn(t, KnowFinal(own[t], rec[t]))
            /\ UNCHANGED <<msgs, budget>>
       ELSE /\ SendR(PreTag(t), t, rec[t], new)
            /\ pre' = [pre EXCEPT ![t].pc = "wait", ![t].rep = "none", ![t].new = new]
            /\ UNCHANGED own
    /\ UNCHANGED <<leaf, node, rec, ref, peer, gc, hist, env, rd, hp>>

PreEnd(t) ==
    /\ pre[t].pc = "wait"
    /\ IF pre[t].rep = "ok"
       THEN /\ pre' = [pre EXCEPT ![t].pc = "idle"]
            /\ SetOwn(t, KnowFinal(own[t], pre[t].new))
       ELSE /\ pre' = [pre EXCEPT ![t].pc = "step"]
            /\ UNCHANGED own
    /\ UNCHANGED <<leaf, node, rec, budget, ref, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(PreTag(t))

-----------------------------------------------------------------------------
(* Lease refresher of a key owner: refresh_pending and write_pending in    *)
(* monitor/record_writes.rs. It creates the pending record. A refresh of    *)
(* the timestamp is not modelled.                                           *)

RefCreate(t) ==
    /\ ref[t].pc = "run"
    /\ ~own[t].pendObs
    /\ SendR(RefTag(t), t, Missing, PendingRec(t))
    /\ ref' = [ref EXCEPT ![t].pc = "wait", ![t].rep = "none",
                          ![t].creates = @ + 1]
    /\ UNCHANGED <<leaf, node, rec, own, pre, peer, gc, hist, env, rd, hp>>

\* A create that landed or was rejected leaves the count of creates that can
\* land (write_pending). The refresher keeps the observation in a later step.
RefReply(t) ==
    /\ ref[t].pc = "wait"
    /\ ref[t].rep # "none"
    /\ ref' = [ref EXCEPT ![t].pc = "observe", ![t].creates = @ - 1]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, pre, peer, gc, hist, env, rd, hp>>

\* record_durable_observation of the create, or of a fresh read after a
\* rejection.
RefObserve(t) ==
    LET st == rec[t].st IN
    /\ ref[t].pc = "observe"
    /\ ref' = [ref EXCEPT ![t].pc = "done"]
    /\ IF ref[t].rep = "ok" \/ st = "Pending"
       THEN SetOwn(t, [own[t] EXCEPT !.pendObs = TRUE])
       ELSE SetOwn(t, KnowFinal(own[t], rec[t]))
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, pre, peer, gc, hist, env, rd, hp>>

\* An in-doubt create stays in the count. The next cycle sends it again.
RefInDoubt(t) ==
    /\ ref[t].pc = "wait"
    /\ ref' = [ref EXCEPT ![t].pc = IF ref[t].stop THEN "done" ELSE "run"]
    /\ UNCHANGED <<leaf, node, rec, budget, own, pre, peer, gc, hist, env, rd, hp>>
    /\ StopWaiting(RefTag(t))

-----------------------------------------------------------------------------
(* Peer: a writer on another instance that meets a holder of t. Its        *)
(* observation of the leaf or the node can be stale. The lease of a        *)
(* pending holder can expire at any step.                                  *)

\* The wound of a holder that has no final status: a blind wound of a
\* missing record, or a wound of a pending one.
\* @type: (Str, $rec) => Bool;
PeerWound(t, r) ==
    IF r.st = "Missing" THEN SendR(Orphan, t, Missing, WoundRec("BlindWounded"))
    ELSE SendR(Orphan, t, r, WoundRec("Wounded"))

PeerObserve ==
    /\ peer.pc = "idle"
    /\ \/ \E t \in Tx : Names(leaf, t)
       \/ node.gate # {}
    /\ peer' = [pc |-> "seen", leaf |-> leaf, node |-> node]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, gc, hist, env, rd, hp>>

\* resolve_and_lock in tlocker.rs, for a key that t holds, and
\* remove_membership_writers in node_locking.rs, for the membership lock.
PeerResolve(t, k) ==
    LET l == peer.leaf
        r == rec[t]
    IN
    /\ peer.pc = "seen"
    /\ t \in l.lk[k]
    /\ CASE r.st \in {"Missing", "Pending"} -> PeerWound(t, r)
         \* The peer changes the key membership: one CAS resolves every lock of a
         \* final holder, and removes the holder from the membership lock.
         [] r.st \in FinalStatuses /\ k = Mem ->
              SendL(Orphan, l, Bump(WriteBack(l, t, r.writes)))
         [] r.st = "Committed" /\ k # Mem -> SendL(Orphan, l, Bump(HelpForward(l, t, k, r.writes)))
         \* An abort-side status. The peer removes the lock of its key. It
         \* removes the other key locks if its cache still has the status
         \* (sweep_aborted_holders), and the membership lock only with all key
         \* locks, if its own CAS changes the key membership
         \* (remove_membership_writers).
         [] OTHER -> \E gone \in {{k}, Keys, Slots} :
                       SendL(Orphan, l, Bump(RemoveLocks(l, t, gone)))
    /\ peer' = [peer EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, gc, hist, env, rd, hp>>

\* gate_locks and admit_non_structural in node_locking.rs: a final gate
\* holder is removed in the CAS of the peer, also a committed one. A peer
\* that takes the gate under wound-wait wounds a pending holder.
PeerResolveGate(t) ==
    LET n == peer.node
        r == rec[t]
    IN
    /\ peer.pc = "seen"
    /\ t \in n.gate
    /\ IF r.st \in {"Missing", "Pending"} THEN PeerWound(t, r)
       ELSE SendN(Orphan, n, ClaimBump(RemoveGate(n, t)))
    /\ peer' = [peer EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, gc, hist, env, rd, hp>>

\* Another identity writes a free key and commits. It takes and releases its
\* lock in one step.
OtherWrite(k) ==
    LET u == OtherIds[env.n + 1] IN
    /\ k \in WriteKeys
    /\ KeyTx # {}
    /\ env.n < MaxOthers
    /\ leaf.lk[k] = {}
    /\ leaf' = Bump([leaf EXCEPT !.wr[k] = u])
    /\ env' = [n |-> env.n + 1, live |-> env.live \cup {u}]
    /\ UNCHANGED <<node, rec, msgs, budget, own, ref, pre, peer, gc, hist, rd, hp>>

\* GC deletes the record of another writer that no leaf names (ADR-079).
OtherReclaim(u) ==
    /\ u \in env.live
    /\ \A k \in Keys : leaf.wr[k] # u
    /\ env' = [env EXCEPT !.live = @ \ {u}]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, rd, hp>>

-----------------------------------------------------------------------------
(* Reader: a point read of WKey on another instance. Reader::resolve_value *)
(* in glassdb-trans/src/reader.rs, KeyResolver::resolve_key in             *)
(* key_resolver.rs, KeyStateResolver::resolve_effective in                 *)
(* key_state_resolver.rs, and Monitor::committed_value and final_record in *)
(* monitor.rs. The final-status cache of the instance has one entry, for the *)
(* key identity RT (monitor/final_status.rs).                              *)

RT == CHOOSE t \in KeyTx : TRUE

\* The first no-value requirement of the entry is a fresh barrier after the
\* observation. No load before it reaches it.
\* @type: ($rd) => $rd;
SetNva(r) ==
    IF r.nva THEN r
    ELSE [r EXCEPT !.nva = TRUE, !.afterNva = FALSE, !.cacheAfterNva = FALSE]

\* FinalStatusCache::insert: an Aborted entry is not replaced by a wound, and a
\* Committed entry is not replaced by a blind wound. A blind wound has a
\* no-value requirement.
\* @type: ($rd, Str) => $rd;
Remember(r, st) ==
    IF \/ r.fst = "Aborted" /\ st \in {"Wounded", "BlindWounded"}
       \/ r.fst = "Committed" /\ st = "BlindWounded"
       \/ r.fst = st
    THEN r
    ELSE LET n == [r EXCEPT !.fst = st, !.nva = FALSE] IN
         IF st = "BlindWounded" THEN SetNva(n) ELSE n

\* resolve_tx_status_at: the map entry, else a read of the record. A missing
\* record is Pending during the missing-record grace.
Status(t) ==
    IF rd.fst # "none" THEN rd.fst
    ELSE IF rec[t].st = "Missing" THEN "Pending" ELSE rec[t].st

\* The map after Status reads a final record.
Learned(t) ==
    IF rd.fst = "none" /\ rec[t].st \in FinalStatuses THEN Remember(rd, rec[t].st) ELSE rd

\* A blind wound, or a reclaimed commit, has no value after the requirement.
\* @type: ($rd, Str) => Bool;
NoValue(r, st) ==
    \/ st = "BlindWounded"
    \/ FixNoValueRule /\ st = "Committed" /\ r.nva

\* ValidateRetry: load again at a fresh barrier.
\* @type: ($rd) => $rd;
Retry(r) == [r EXCEPT !.pc = "load", !.req = "fresh"]

\* The instance fills its leaf cache. A stale view keeps an older leaf.
RdObserve ==
    /\ Reads > 0
    /\ KeyTx # {}
    /\ rd.cache # leaf
    /\ rd' = [rd EXCEPT !.cache = leaf, !.cacheAfterNva = rd.nva]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* The map entry is evicted (LRU).
RdEvict ==
    /\ rd.fst # "none"
    /\ rd' = [rd EXCEPT !.fst = "none", !.nva = FALSE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* Another task of the instance resolves t: it finds no map entry, reads the
\* final record, and inserts its status. Between two of these steps, the map
\* can get another entry. An earlier miss is the same as a miss after the
\* record is final, because the map gets no entry before.
RdLateMiss ==
    /\ LateStatus
    /\ rd.late = "none"
    /\ rd.fst = "none"
    /\ rec[RT].st \in FinalStatuses
    /\ rd' = [rd EXCEPT !.late = "missed"]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

RdLateRead ==
    /\ rd.late = "missed"
    /\ rec[RT].st \in FinalStatuses
    /\ rd' = [rd EXCEPT !.late = rec[RT].st]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

RdLateInsert ==
    /\ rd.late \in FinalStatuses
    /\ rd' = [Remember(rd, rd.late) EXCEPT !.late = "none"]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

RdStart ==
    /\ rd.pc \in {"idle", "done"}
    /\ rd.reads > 0
    /\ rd' = [rd EXCEPT !.pc = "load", !.req = "any", !.misses = 0, !.reads = @ - 1,
                        !.dropped = FALSE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* locate_key: the first load takes any cached leaf. A retry loads at a
\* fresh barrier, which reaches the no-value requirement.
RdLoad ==
    /\ rd.pc = "load"
    /\ rd' = IF rd.req = "any"
             THEN [rd EXCEPT !.pc = "holder", !.snap = rd.cache, !.afterNva = rd.cacheAfterNva]
             ELSE [rd EXCEPT !.pc = "holder", !.snap = leaf, !.afterNva = TRUE,
                             !.cache = leaf, !.cacheAfterNva = TRUE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* resolve_effective: resolve the holder of the loaded entry.
RdHolder ==
    LET t == RT
        l == rd.snap
        cur == l.wr[WKey]
        st == Status(t)
        r == Learned(t)
        \* @type: ($rd, Str) => $rd;
        toWriter(x, w) == [x EXCEPT !.pc = "writer", !.w = w]
        \* @type: ($rd) => $rd;
        drop(x) == [toWriter(x, cur) EXCEPT !.dropped = @ \/ hist[t].committed]
    IN
    /\ rd.pc = "holder"
    /\ rd' =
        IF t \notin l.lk[WKey] THEN toWriter(rd, cur)
        ELSE CASE st = "Pending" -> toWriter(r, cur)
               [] st \in {"Wounded", "Aborted"} -> drop(r)
               \* require_no_value. Without the fix of #172, a blind wound is
               \* a wound, and the read drops the holder.
               [] NoValue(r, st) ->
                    IF r.afterNva \/ (~FixNoValueRule /\ st = "BlindWounded")
                    THEN drop(r) ELSE Retry(r)
               \* final_record. Without the fix of #172, a record with
               \* another status is an error.
               [] OTHER ->
                    IF rec[t].st = "Committed" THEN toWriter(r, t)
                    ELSE IF rec[t].st # "Missing" /\ ~FixFinalRecordReclaimed
                    THEN [r EXCEPT !.pc = "error"]
                    ELSE IF FixNoValueRule THEN Retry(SetNva(r)) ELSE Retry(r)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* Resolve the value of the effective writer at a fresh barrier. A writer
\* that is not Committed was reclaimed after the load: load again. Without
\* the fix of #173, the second miss returns no value.
RdWriter ==
    LET t == RT
        w == rd.w
        r == Learned(t)
        \* @type: ($rd, Str) => $rd;
        done(x, v) == [x EXCEPT !.pc = "done", !.v = v, !.lw = w]
        \* @type: ($rd) => $rd;
        miss(x) == IF FixResolveAgain \/ x.misses = 0
                   THEN Retry([x EXCEPT !.misses = 1])
                   ELSE done(x, NoWriter)
        st == Status(t)
    IN
    /\ rd.pc = "writer"
    /\ rd' =
        IF w = NoWriter THEN done(rd, NoWriter)
        ELSE IF w \in Others THEN IF w \in env.live THEN done(rd, w) ELSE miss(rd)
        ELSE IF FixNoValueRule /\ NoValue(r, st) THEN Retry(r)
        ELSE IF st = "Committed"
        THEN IF rec[t].st = "Committed" THEN done(r, t)
             ELSE IF rec[t].st # "Missing" /\ ~FixFinalRecordReclaimed
             THEN [r EXCEPT !.pc = "error"]
             ELSE IF FixNoValueRule THEN Retry(SetNva(r)) ELSE Retry(r)
        ELSE miss(r)
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, hp>>

\* The reader only reads. Of the steps of Next, it sees only the lock and the
\* writer of WKey, the status of the record, and the history of the final
\* records. ReaderSpec replaces Next with the changes of this view that
\* ObservedNext allows, so TLC does not search each state of the owner, the
\* peer, and GC for each state of the reader. ObservedByReader checks in the
\* base configs that Next makes no other change of this view. ObservedNext can
\* allow more than Next does.
\*
\* The reader also sees that the leaf is not the one in its cache. A leaf write
\* that keeps the view, for example a fence, is the step LeafRewrite.
\* @typeAlias: observed = { held: Bool, wr: Str, st: Str, committed: Bool, aborted: Bool };
Observed ==
    [held |-> RT \in leaf.lk[WKey], wr |-> leaf.wr[WKey], st |-> rec[RT].st,
     committed |-> hist[RT].committed, aborted |-> hist[RT].aborted]

\* @type: (Bool, $observed) => Set($observed);
If(cond, o) == IF cond THEN {o} ELSE {}

\* @type: ($observed) => Set($observed);
ObservedNext(o) ==
    LET final == o.committed \/ o.aborted IN
    \* The leaf: no lock lands after a final record. A committed holder leaves
    \* with its write, and another holder leaves only with an abort-side record.
    If(~o.held /\ ~final, [o EXCEPT !.held = TRUE])
    \cup If(o.held /\ o.committed, [o EXCEPT !.held = FALSE, !.wr = RT])
    \cup If(o.held /\ ~o.committed /\ o.st \in AbortSide, [o EXCEPT !.held = FALSE])
    \* The record. A commit needs the lock. A late create of the commit can land
    \* again after GC deleted the record.
    \cup If(o.st = "Missing" /\ ~o.committed, [o EXCEPT !.st = "Pending"])
    \cup If(o.st \in {"Missing", "Pending"} /\ ~final /\ o.held,
            [o EXCEPT !.st = "Committed", !.committed = TRUE])
    \cup If(o.st = "Missing" /\ o.committed, [o EXCEPT !.st = "Committed"])
    \cup If(o.st = "Pending", [o EXCEPT !.st = "Wounded"])
    \cup If(o.st = "Missing", [o EXCEPT !.st = "BlindWounded"])
    \cup If(o.st # "Committed" /\ ~o.committed, [o EXCEPT !.st = "Aborted", !.aborted = TRUE])
    \* GC deletes a final record that the leaf does not name.
    \cup If(o.st = "Committed" /\ ~o.held /\ o.wr # RT, [o EXCEPT !.st = "Missing"])
    \cup If(o.st = "Aborted" /\ ~o.held, [o EXCEPT !.st = "Missing"])

\* OtherWrite is a step of ReaderSpec too, so it needs no rule.
ObservedStep ==
    \/ UNCHANGED Observed
    \/ \E k \in Keys : OtherWrite(k)
    \/ Observed' \in ObservedNext(Observed)
ObservedByReader == [][ObservedStep]_vars

ProtocolStep ==
    \E o \in ObservedNext(Observed) :
        /\ leaf' = IF o.held = Observed.held /\ o.wr = Observed.wr THEN leaf
                   ELSE Bump([leaf EXCEPT !.lk[WKey] = IF o.held THEN {RT} ELSE {},
                                          !.wr[WKey] = o.wr])
        /\ rec' = [rec EXCEPT ![RT].st = o.st]
        /\ hist' = [hist EXCEPT ![RT].committed = o.committed, ![RT].aborted = o.aborted]
        /\ Spend
        /\ UNCHANGED <<node, msgs, own, ref, pre, peer, gc, env, rd, hp>>

LeafRewrite ==
    /\ leaf' = Bump(leaf)
    /\ Spend
    /\ UNCHANGED <<node, msgs, rec, hist, own, ref, pre, peer, gc, env, rd, hp>>

ReaderNext ==
    \/ ProtocolStep \/ LeafRewrite
    \/ OtherWrite(WKey)
    \/ \E u \in Others : OtherReclaim(u)
    \/ RdObserve \/ RdEvict \/ RdLateMiss \/ RdLateRead \/ RdLateInsert
    \/ RdStart \/ RdLoad \/ RdHolder \/ RdWriter

-----------------------------------------------------------------------------
(* Helper: a directory locker on another instance that knows the claim    *)
(* holder as Committed, and helps its write-back from a cached object      *)
(* (help_committed_write_back in collection_coordination.rs).              *)

HT == CHOOSE t \in ClaimTx : TRUE

\* The locker observes the node. Its observation can be older than what it
\* knows about the holder.
HpObserve ==
    /\ Helper
    /\ ClaimTx # {}
    /\ hp.pc \in {"idle", "seen"}
    /\ hp' = [hp EXCEPT !.pc = "seen", !.node = node]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, rd>>

\* The instance of the locker reads the record of the holder as Committed.
HpLearn ==
    /\ Helper
    /\ ClaimTx # {}
    /\ ~hp.known
    /\ rec[HT].st = "Committed"
    /\ hp' = [hp EXCEPT !.known = TRUE]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, gc, hist, env, rd>>

\* It reads the record. A missing record is reclaimed: wait and load again.
\* Without the fix of #177, a blind wound is an Internal error.
HpHelp ==
    LET t == HT
        n == hp.node
        st == rec[t].st
    IN
    /\ hp.pc = "seen"
    /\ hp.known
    /\ t \in n.gate
    /\ IF st = "Committed"
       THEN SendN(Orphan, n, ClaimBump(RemoveGate(n, t)))
       ELSE UNCHANGED <<msgs, budget>>
    /\ hp' = [hp EXCEPT !.pc =
                IF st \in {"Committed", "Missing"} \/ (st = "BlindWounded" /\ FixHelpReclaimed)
                THEN "idle" ELSE "error"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, gc, hist, env, rd>>

-----------------------------------------------------------------------------
(* GC: check, reclaim_committed, reclaim_aborted, release_locks            *)
(* in gc/reclaim.rs. The retention period does not count for safety, so GC *)
(* can check at any step (ADR-079).                                        *)

\* Read the status. Only a Committed or Aborted record is a candidate.
GcRead(t) ==
    /\ gc.pc = "idle"
    /\ rec[t].st \in {"Committed", "Aborted"}
    /\ gc' = [gc EXCEPT !.pc = "check", !.t = t, !.obs = rec[t]]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, hist, env, rd, hp>>

\* A pinned identity: its owner abort ended with a wound, and the owner's
\* instance keeps its lock set for GC (LocalTxs::finish).
\* @type: (Str) => Bool;
Pinned(t) ==
    /\ own[t].pc = "done"
    /\ own[t].trans \in {"EnsureWounded", "WoundIfPresent"}
    /\ rec[t].st \in {"Wounded", "BlindWounded"}

\* release_pinned_locks: GC releases the kept lock set of a pinned identity
\* once, and keeps the wound. A wound holds no manifest, so the lock set
\* comes from the owner (Manifest).
GcReadPinned(t) ==
    /\ gc.pc = "idle"
    /\ Pinned(t)
    /\ t \notin gc.pinDone
    /\ gc' = [gc EXCEPT !.pc = "release", !.t = t, !.obs = rec[t]]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, hist, env, rd, hp>>

\* The locks that GC releases: the manifest of a final record, or the kept
\* lock set of a pinned identity.
GcListed ==
    IF gc.obs.st \in {"Wounded", "BlindWounded"} THEN Manifest(gc.t) ELSE gc.obs.locks

\* entries_referenced, at a barrier after the status read.
GcCheck ==
    LET t == gc.t
        r == gc.obs
        referenced == \E k \in r.writes : leaf.wr[k] = t \/ t \in leaf.lk[k]
    IN
    /\ gc.pc = "check"
    /\ gc' = [gc EXCEPT !.pc = IF r.st = "Committed" /\ referenced THEN "idle" ELSE "release"]
    /\ UNCHANGED <<leaf, node, rec, msgs, budget, own, ref, pre, peer, hist, env, rd, hp>>

\* Locker::release: remove each listed leaf lock that the leaf still shows
\* (release_changes).
GcRelease ==
    LET t == gc.t
        held == {s \in GcListed \cap Slots : t \in leaf.lk[s]}
    IN
    /\ gc.pc = "release"
    /\ IF held = {}
       THEN gc' = [gc EXCEPT !.pc = "releaseGate"] /\ UNCHANGED <<msgs, budget>>
       ELSE /\ SendL(GcTag, leaf, Bump(RemoveLocks(leaf, t, held)))
            /\ gc' = [gc EXCEPT !.pc = "relWait", !.rep = "none"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, hist, env, rd, hp>>

\* A rejected removal loads again. An in-doubt one ends the check.
GcReleaseEnd ==
    /\ gc.pc = "relWait"
    /\ \/ gc.rep = "ok" /\ gc' = [gc EXCEPT !.pc = "releaseGate"]
       \/ gc.rep = "rej" /\ gc' = [gc EXCEPT !.pc = "release"]
       \/ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, hist, env, rd, hp>>
    /\ StopWaiting(GcTag)

\* GateLocker::release: remove a listed gate that the node still shows.
GcReleaseGate ==
    LET t == gc.t IN
    /\ gc.pc = "releaseGate"
    /\ IF Gate \in GcListed /\ t \in node.gate
       THEN /\ SendN(GcTag, node, ClaimBump(RemoveGate(node, t)))
            /\ gc' = [gc EXCEPT !.pc = "relGateWait", !.rep = "none"]
       ELSE gc' = [gc EXCEPT !.pc = "delete"] /\ UNCHANGED <<msgs, budget>>
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, hist, env, rd, hp>>

GcReleaseGateEnd ==
    /\ gc.pc = "relGateWait"
    /\ \/ gc.rep = "ok" /\ gc' = [gc EXCEPT !.pc = "delete"]
       \/ gc.rep = "rej" /\ gc' = [gc EXCEPT !.pc = "releaseGate"]
       \/ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, budget, own, ref, pre, peer, hist, env, rd, hp>>
    /\ StopWaiting(GcTag)

\* Delete the exact revision that the status read saw. For a pinned identity,
\* the release is complete: forget its lock set (forget_pinned_locks), and
\* keep the wound.
GcDelete ==
    /\ gc.pc = "delete"
    /\ IF gc.obs.st \in {"Wounded", "BlindWounded"}
       THEN /\ gc' = [gc EXCEPT !.pc = "idle", !.pinDone = @ \cup {gc.t}]
            /\ UNCHANGED <<msgs, budget>>
       ELSE /\ SendR(Orphan, gc.t, gc.obs, Missing)
            /\ gc' = [gc EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<leaf, node, rec, own, ref, pre, peer, hist, env, rd, hp>>

-----------------------------------------------------------------------------
Next ==
    \/ \E m \in msgs : Top(m) /\ Land(m)
    \/ \E t \in KeyTx :
        \/ OwnerStart(t) \/ OwnerStage(t) \/ OwnerStageMerged(t)
        \/ OwnerLockReply(t) \/ OwnerLockInDoubt(t)
        \/ OwnerReload(t) \/ OwnerFenceEnd(t) \/ OwnerGiveUp(t)
        \/ OwnerReplay(t) \/ OwnerNextPass(t)
        \/ OwnerWriteBack(t) \/ OwnerWriteBackEnd(t)
        \/ RefCreate(t) \/ RefReply(t) \/ RefObserve(t) \/ RefInDoubt(t)
        \/ \E k \in Slots : PeerResolve(t, k)
    \/ \E t \in ClaimTx :
        \/ WorkerRecord(t) \/ WorkerRecordReply(t) \/ WorkerRecordInDoubt(t)
        \/ WorkerOp(t) \/ WorkerGate(t) \/ WorkerGateReply(t) \/ WorkerGateInDoubt(t)
        \/ WorkerGateReload(t) \/ WorkerFenceEnd(t) \/ WorkerGateGiveUp(t)
        \/ WorkerRelease(t) \/ WorkerReleaseEnd(t) \/ WorkerEnd(t)
        \/ OwnerWriteBack(t)
        \/ PeerResolveGate(t)
    \/ \E t \in Tx :
        \/ OwnerCommit(t) \/ OwnerCommitReply(t) \/ OwnerCommitInDoubt(t)
        \/ OwnerCommitDeadline(t) \/ OwnerCommitRead(t)
        \/ OwnerClose(t) \/ OwnerAbortStep(t) \/ OwnerAbortEnd(t)
        \/ PreClose(t) \/ PreStep(t) \/ PreEnd(t)
        \/ GcRead(t) \/ GcReadPinned(t)
    \/ PeerObserve
    \/ \E k \in Keys : OtherWrite(k)
    \/ HpObserve \/ HpLearn \/ HpHelp
    \/ GcCheck \/ GcRelease \/ GcReleaseEnd \/ GcReleaseGate \/ GcReleaseGateEnd
    \/ GcDelete

Spec == Init /\ [][Next]_vars
ReaderSpec == Init /\ [][ReaderNext]_vars

-----------------------------------------------------------------------------
(* Invariants *)

\* I1: a holder on the leaf or on the node has a record, unless the record
\* was never written (the owner can stop before its lazy create).
NoHolderWithoutRecord ==
    \A t \in Tx :
        (Names(leaf, t) \/ t \in node.gate) => rec[t].st # "Missing" \/ ~hist[t].written

\* I2: the owner reports the outcome that the history shows.
OutcomeAgreesWithHistory ==
    \A t \in Tx :
        /\ own[t].outcome = "Lost" => ~hist[t].committed
        /\ own[t].outcome = "Committed" => hist[t].committed

\* I5: a final status never changes. A blind wound after a reclaimed commit
\* is allowed (ADR-104), and it is not abort-side here.
FinalStatusStable ==
    \A t \in Tx : ~(hist[t].committed /\ hist[t].abortSide)

\* A pending record never lands after a committed record (ADR-111).
NoPendingAfterCommit ==
    \A t \in Tx : ~hist[t].pendingAfterCommit

\* I4, an action property: a holder leaves the membership lock of the leaf
\* only in a CAS that also removes each of its key locks (ADR-077,
\* no_key_lock_outlives_membership in glassdb-storage/src/node_store.rs).
MembershipStep ==
    \A t \in KeyTx :
        (t \in leaf.lk[Mem] /\ t \notin leaf'.lk[Mem]) =>
            \A k \in Keys : t \notin leaf'.lk[k]
MembershipLeavesWithKeyLocks == [][MembershipStep]_leaf

\* I6: a read never decides from a final status to drop a committed holder
\* of a key that the holder wrote. It would lose the committed value
\* (ADR-104). A holder that reads as Pending, for example after the cache
\* entry was evicted and GC deleted the record, keeps the earlier writer.
\* Validation rejects that read, because its observation has an exclusive
\* holder (ReadValidator::cut_of in algo/validation.rs). The model does not
\* have validation, so it does not check that case.
NoCommittedValueDropped == ~rd.dropped

\* I7: a read returns the value of the writer that it reports. Validation
\* compares only the writer.
ReadValueMatchesWriter == rd.pc = "done" => rd.v = rd.lw

\* I3: no error reaches the user.
NoErrorToUser == rd.pc # "error" /\ hp.pc # "error"

-----------------------------------------------------------------------------
(* Reachability. Each of these must fail on a base model. A failure shows  *)
(* that the model reaches the state, so that an invariant that holds does  *)
(* not hold only because the state is out of reach.                       *)

\* GC deletes a committed record.
NotReclaimedCommit == \A t \in Tx : ~(hist[t].committed /\ rec[t].st = "Missing")
\* A blind wound lands after GC deleted a committed record (a leaked wound).
NotLeakedWound == \A t \in Tx : ~(hist[t].committed /\ rec[t].st = "BlindWounded")
\* The owner reads back a blind wound and knows that it committed.
NotReclaimedReadBack ==
    \A t \in Tx : ~(own[t].outcome = "Committed" /\ own[t].pc = "done" /\ rec[t].st = "BlindWounded")
\* GC deletes an aborted record.
NotReclaimedAbort == \A t \in Tx : ~(hist[t].abortSide /\ ~hist[t].committed /\ rec[t].st = "Missing")
\* A late pending create lands after GC deleted an acknowledged abort. ADR-080
\* and ADR-111 accept this: it costs storage, and nothing commits with it.
NotPendingAfterAbort == \A t \in Tx : ~(hist[t].pendingAfterFinal /\ ~hist[t].committed)
\* An owner abort stays pinned as a wound.
NotPinned == \A t \in Tx : ~(own[t].trans = "EnsureWounded" /\ rec[t].st \in {"Wounded", "BlindWounded"})
\* A local preemption wounds the identity while its claim CAS is in doubt.
NotPreemptedInDoubt ==
    \A t \in Tx : ~(pre[t].pc = "idle" /\ pre[t].trans # "none" /\ own[t].nInDoubt # NoNode /\ rec[t].st = "Wounded")
\* The instance knows the identity as final while the identity holds the
\* membership lock and has a round member to send.
NotFinalBeforeStage ==
    \A t \in KeyTx : ~(own[t].knownFinal /\ own[t].pc = "stage" /\ t \in leaf.lk[Mem])

\* A wound closes the owner between two commit passes.
NotWoundedInReplay == \A t \in Tx : ~(own[t].pc = "replay" /\ own[t].admission = "closed")
\* A late status read brings a wound to an entry of the final-status cache that
\* stays (Remember).
NotLateBlindWound == ~(rd.fst = "Committed" /\ rd.late = "BlindWounded")
NotLateWound == ~(rd.fst = "Aborted" /\ rd.late = "Wounded")

\* A read loads again at a fresh barrier, and returns.
NotReadRetried == ~(rd.pc = "done" /\ rd.req = "fresh")
\* A read returns the value of the key identity after it committed.
NotReadCommittedValue == ~(rd.pc = "done" /\ rd.v \in KeyTx)
\* A read finds a writer reclaimed, and then returns a value.
NotReadAfterMiss == ~(rd.pc = "done" /\ rd.misses = 1 /\ rd.v # NoWriter)
\* The helper meets a blind wound of a holder that it knows as committed.
NotHelperBlindWound == ~(hp.pc = "seen" /\ hp.known /\ HT \in hp.node.gate /\ rec[HT].st = "BlindWounded")

TypeOK ==
    /\ budget \in 0..MaxMsgs
    /\ \A t \in Tx : rec[t].st \in {"Missing", "Pending"} \cup FinalStatuses
    /\ rd.pc \in {"idle", "load", "holder", "writer", "done", "error"}
    /\ rd.fst \in {"none"} \cup FinalStatuses
    /\ rd.late \in {"none", "missed"} \cup FinalStatuses
    /\ rd.req \in {"any", "fresh"}
    /\ {rd.w, rd.v, rd.lw} \subseteq Tx \cup Others \cup {NoWriter}
    /\ hp.pc \in {"idle", "seen", "error"}
    /\ env.live \subseteq Others
=============================================================================
