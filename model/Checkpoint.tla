---------------------------- MODULE Checkpoint ----------------------------
\* SPDX-License-Identifier: BUSL-1.1
\* One key in the authoritative bank, a copying destination, a reader
\* and a later checkpoint that wants to reuse the original data extent.
CONSTANT Fault
VARIABLE s
Init ==
    s = [phase |-> "copy", expected |-> "old", copied |-> FALSE,
         shadow |-> "empty", disk |-> "empty", switched |-> FALSE,
         live |-> FALSE, released |-> FALSE, reused |-> FALSE,
         recovered |-> "none"]

\* One foreground group has completed both source-bank barriers.
\* A deletion is represented by a logical tombstone.
Mutation ==
    /\ s.phase = "copy" /\ s.expected = "old" /\ ~s.live
    /\ \E value \in {"new", "deleted"} :
         s' = [s EXCEPT !.expected = value,
                         !.shadow = IF Fault = "dropMirror" THEN @ ELSE value]
Copy ==
    /\ s.phase = "copy" /\ ~s.copied
    /\ s' = [s EXCEPT !.copied = TRUE, !.shadow = s.expected]
Admit ==
    /\ s.phase = "copy" /\ ~s.live /\ ~s.released
    /\ s' = [s EXCEPT !.live = TRUE]
Consume ==
    /\ s.live
    /\ s' = [s EXCEPT !.live = FALSE, !.released = TRUE]
DataFlush ==
    /\ s.phase = "copy" /\ s.copied
    /\ ~s.live \/ Fault = "reuseLive"
    /\ s' = [s EXCEPT !.phase = "descriptor",
                      !.disk = IF Fault = "skipTargetFlush" THEN @ ELSE s.shadow]
WriteDescriptor ==
    /\ s.phase = "descriptor"
    /\ s' = [s EXCEPT !.phase = "pending"]
\* A device may persist the descriptor before the final flush.
PersistDescriptor ==
    /\ s.phase = "pending" /\ ~s.switched
    /\ s' = [s EXCEPT !.switched = TRUE]
FinalFlush ==
    /\ s.phase = "pending"
    /\ s' = [s EXCEPT !.phase = "published", !.switched = TRUE, !.disk = s.shadow]
Reuse ==
    /\ s.phase = "published" \/ (s.phase = "pending" /\ Fault = "earlyReuse")
    /\ ~s.reused
    /\ s' = [s EXCEPT !.reused = TRUE]
Crash ==
    /\ s' = [s EXCEPT !.phase = "stopped",
              !.recovered = IF s.switched THEN s.disk
                            ELSE IF s.reused THEN "overwritten" ELSE s.expected]
Next ==
    IF s.phase = "stopped" THEN UNCHANGED s
    ELSE Mutation \/ Copy \/ Admit \/ Consume \/ DataFlush \/ WriteDescriptor
         \/ PersistDescriptor \/ FinalFlush \/ Reuse \/ Crash

Recovery == s.phase = "stopped" => s.recovered = s.expected
LiveRead == ~(s.live /\ s.reused)
NoSuccess == ~(s.released /\ s.reused /\ s.recovered = "deleted")
=============================================================================
