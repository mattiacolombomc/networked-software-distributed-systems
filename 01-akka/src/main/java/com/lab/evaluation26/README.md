# Evaluation lab - Akka

## Group number: 08

## Description of message flows

The coordinator creates the two workers in preStart, so it is their parent and the only
actor that talks to them. Clients never see the workers.

Each client runs its script: RecordMsg and ReportMsg are sent to the coordinator with tell.
The reply is printed when the client receives a ReportReplyMsg

The coordinator has two behaviors: in the ready behavior it routes every RecordMsg by key parity
to the workers, with itself as sender. On a ReportMsg it saves the requester, forwards the
ReportMsg to both workers and switches to collecting behavior.

A worker updates count and sum on each RecordMsg. On a ReportMsg it emulates processing
time by scheduling a ProcessingMsg to itself with a non-blocking approach. When it arrives,
the worker replies to the coordinator with a ReportReplyMsg and, if reset was set, clears its state.

While collecting, the coordinator stashes new RecordMsg and ReportMsg, and accepts
ReportReplyMsg from the workers in any order. After the second reply it sums count and sum,
answers the requester with the processed ReportReplyMsg, clears its reply buffer, returns to ready
and calls unstashAll.
