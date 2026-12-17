--------------------------- MODULE Publication ---------------------------
\* SPDX-License-Identifier: BUSL-1.1
\* One durable mutation with two data extents. A later GET for the changed
\* key is waiting. A GET for an unchanged key has its own live DMA slot.
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
Extents == {1, 2}
Init ==
    s = [ phase |-> "data", issued |-> {}, persisted |-> {},
          descriptor |-> FALSE, connected |-> TRUE, acked |-> FALSE,
          dependent |-> "waiting", slot |-> "inflight", output |-> "empty",
          recovered |-> "none" ]

\* A device may persist individual completed writes before a flush.
Issue ==
    /\ s.phase = "data"
    /\ s.issued # Extents
    /\ s' = [s EXCEPT !.issued = IF @ = {} THEN {1} ELSE Extents]
Persist ==
    \E page \in s.issued \ s.persisted :
        s' = [s EXCEPT !.persisted = @ \cup {page}]
DataFlush ==
    /\ s.phase = "data" /\ s.issued = Extents
    /\ s' = [s EXCEPT !.phase = "descriptor",
                      !.persisted = IF Fault = "skipFlush" THEN @ ELSE Extents]
WriteDescriptor ==
    /\ s.phase = "descriptor"
    /\ s' = [s EXCEPT !.phase = "final",
                      !.acked = (Fault = "earlyAck" /\ s.connected)]
PersistDescriptor ==
    /\ s.phase = "final" /\ ~s.descriptor
    /\ s' = [s EXCEPT !.descriptor = TRUE]
FinalFlush ==
    /\ s.phase = "final"
    /\ s' = [s EXCEPT !.phase = "published", !.descriptor = TRUE,
                      !.persisted = Extents, !.acked = (@ \/ s.connected)]
Disconnect ==
    /\ s.connected
    /\ s' = [s EXCEPT !.connected = FALSE]
ReadChanged ==
    /\ s.dependent = "waiting"
    /\ s.phase = "published" \/ Fault = "staleRead"
    /\ s' = [s EXCEPT !.dependent = IF s.phase = "published" THEN "new" ELSE "old"]

\* A slow socket can keep the encoded reply after the DMA slot is recycled.
Complete ==
    /\ s.slot = "inflight"
    /\ s' = [s EXCEPT !.slot = "ready"]
Encode ==
    /\ s.slot = "ready" /\ s.output = "empty"
    /\ s' = [s EXCEPT !.output = IF Fault = "borrowReply" THEN "alias" ELSE "owned"]
Recycle ==
    /\ s.slot = "ready" /\ s.output # "empty"
    /\ s' = [s EXCEPT !.slot = "reused"]
Send ==
    /\ s.output \in {"alias", "owned"}
    /\ s' = [s EXCEPT !.output =
        IF @ = "alias" /\ s.slot = "reused" THEN "wrong" ELSE "sent"]

Crash ==
    /\ s' = [s EXCEPT !.phase = "stopped",
              !.recovered = IF ~s.descriptor THEN "old"
                            ELSE IF s.persisted = Extents THEN "new" ELSE "torn"]
Next ==
    IF s.phase = "stopped" THEN UNCHANGED s
    ELSE Issue \/ Persist \/ DataFlush \/ WriteDescriptor \/ PersistDescriptor
         \/ FinalFlush \/ Disconnect \/ ReadChanged \/ Complete \/ Encode
         \/ Recycle \/ Send \/ Crash

AtomicRecovery == s.recovered # "torn"
DurableAck == (s.acked /\ s.phase = "stopped") => s.recovered = "new"
ReadOrder == s.dependent # "old"
ReplyLifetime == s.output # "wrong"
\* Negative reachability check guards against a vacuous model.
NoSuccess == ~(s.acked /\ s.dependent = "new" /\ s.output = "sent"
                /\ s.recovered = "new")
=============================================================================
