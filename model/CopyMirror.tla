--------------------------- MODULE CopyMirror ---------------------------
\* SPDX-License-Identifier: BUSL-1.1
\* One key may be deleted then reinserted at either of two source slots.
\* A non-zero value identifies one immutable, already committed version.
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
Init ==
    \E pos \in 0..1 :
        s = [cursor |-> 0, pos |-> pos, active |-> 1, shadow |-> 0,
             reading |-> FALSE, snapshot |-> 0, version |-> 1,
             moved |-> FALSE, pendingChange |-> FALSE, deferred |-> FALSE]

AtCursor == IF s.pos = s.cursor THEN s.active ELSE 0

Plan ==
    /\ ~s.reading
    /\ s' = [s EXCEPT !.reading = TRUE, !.snapshot = AtCursor]

Consume ==
    /\ s.reading
    /\ LET use == s.snapshot # 0 /\ (s.snapshot = AtCursor \/ Fault = "stale")
       IN s' = [s EXCEPT !.reading = FALSE, !.cursor = @ + 1,
                         !.shadow = IF use THEN s.snapshot ELSE @]

\* Existing keys retain their source position. A reinsertion after a
\* tombstone may move in either direction, including across wraparound.
Change ==
    /\ s.version < 5
    /\ \E pos \in 0..1, value \in {0, s.version + 1} :
        /\ s.active # 0 => pos = s.pos
        /\ s.active = 0 => value # 0
        /\ LET pending == s.reading /\ pos = s.cursor
               mirror == (pos < s.cursor /\ Fault # "skipPast")
                         \/ (pending /\ Fault # "skipPending")
               apply == mirror /\ (value # 0 \/ Fault # "skipDelete")
           IN s' = [s EXCEPT !.pos = pos, !.active = value, !.version = @ + 1,
                             !.shadow = IF apply THEN value ELSE @,
                             !.moved = @ \/ pos # s.pos,
                             !.pendingChange = @ \/ pending,
                             !.deferred = @ \/ ~mirror]

Next == IF s.cursor = 2 THEN UNCHANGED s ELSE Change \/ Plan \/ Consume
Ready == s.cursor = 2 => s.shadow = s.active
NoSuccess == ~(s.cursor = 2 /\ s.moved /\ s.pendingChange /\ s.deferred /\ s.active # 0)
=========================================================================
