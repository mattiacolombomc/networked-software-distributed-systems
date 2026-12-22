# Contiki-NG and COOJA

Contiki-NG is an operating system for small networked devices with a few kilobytes of RAM. Programs are written in C as protothreads, lightweight processes that share one stack and give up control only at explicit wait points. COOJA is its network simulator: it runs the same C code on simulated nodes connected by a simulated radio.

This folder has two parts: the solution delivered at the evaluation lab, and the setup I built to run the course toolchain on an Apple Silicon Mac.

| Folder | Content |
|---|---|
| [`evaluation/`](evaluation/) | a networked producer-consumer over UDP and RPL, three C programs and a COOJA simulation |
| [`apple-silicon-setup/`](apple-silicon-setup/) | two patches and a script that make COOJA motes run on a 64-bit JVM inside an arm64 Linux VM |

## Concepts covered

- Processes and protothreads: `PROCESS`, `PROCESS_THREAD`, `PROCESS_WAIT_EVENT_UNTIL`, `process_poll` (`server.c`)
- Several processes in one node that cooperate through shared state (`server.c`)
- Event timers with a random interval (`producer.c`, `consumer.c`)
- UDP with `simple_udp`: registration, callback on reception, `simple_udp_sendto` (all three files)
- RPL routing: a node as root of the network, clients that wait until the root is reachable (all three files)
- A small application protocol on top of UDP, with request and reply codes shared by server and clients
- Simulation with COOJA: mote types, radio range, log output

## Evaluation lab

Done in a group of three in a timed lab session.

**The problem.** A server keeps a buffer that holds at most one integer and offers two operations to remote clients: push stores a value, pull returns it and empties the buffer. A push on a full buffer cannot complete, and neither can a pull on an empty one. In that case the server must keep the request, tell the client it is suspended, and complete it by itself as soon as the buffer allows. The server must stay able to receive other requests while one is suspended, and it must not busy-wait or poll with timers. A client has at most one request open at a time.

**The protocol.** Every message is an array of two integers.

| Direction | First integer | Second integer |
|---|---|---|
| request | `OP_PUSH` or `OP_PULL` | value to push |
| reply | `..._COMPLETE`, `..._ON_HOLD` or `..._RESUME`, one set for push and one for pull | value pushed or pulled |

**The server (`server.c`).** It is the RPL root and runs three processes.

- The UDP callback handles the requests that can complete at once: it updates the buffer and replies `COMPLETE`. If the request cannot complete, it saves the client address (and the value, for a push), replies `ON_HOLD` and returns. The callback never blocks.
- `push_process` sleeps on `PROCESS_WAIT_EVENT_UNTIL(push_on_hold == 1 && buffer_full == 0)`. When the condition holds it stores the saved value and sends `RESUME` to the saved client. `pull_process` is its mirror.
- After every operation that changes the buffer, the callback calls `process_poll` on the other process. This is the only thing that wakes a suspended operation.

A suspended operation is a protothread asleep on a condition. No timer runs on the server and no loop checks the buffer.

When a pull frees the buffer while a push is suspended, the server has to send two messages one after the other: the reply to the consumer and the resume to the producer. They leave from two different places, the first from the callback and the second from `push_process` when the scheduler runs it.

**The clients (`producer.c`, `consumer.c`).** Each one waits a random time between 5 and 15 seconds, sends one request and then sleeps until the server reports that the operation completed, at once or after a suspension. The on-hold reply is only logged, so a suspended client sends nothing more. The producer pushes a counter (1, 2, 3, ...), which makes it easy to check in the log that no value is lost or duplicated.

**What I checked.** A 10-minute simulation without the COOJA window, on the files in this folder: 57 pushes and 56 pulls completed, 15 pushes and 5 pulls suspended and then resumed, values received 1 to 56 in order, no request sent while another was open. The same simulation also runs in the COOJA window.

**Known limit.** The UDP callbacks read the two integers of a message without checking its length. In the simulation every sender uses the same two-integer format, so this never fails there. Code meant for real nodes should discard a datagram whose length is not `2 * sizeof(int)` before reading it.

## How to run

The code needs the Contiki-NG tree used in the course (`https://bitbucket.org/neslabpolimi/nsds-contiki-ng`, branch `develop`). The `Makefile` expects the folder two levels below the root of that tree (`CONTIKI = ../..`), for example `nsds-contiki-ng/examples/producer-consumer/`.

```bash
# check that the three programs compile
make TARGET=native

# simulation: open the file in COOJA, then for each of the three mote types press Compile and then Create
cd ../../tools/cooja && ant run      # File, Open simulation, contiking-group25.csc
```

In the simulation node 1 is the server, node 2 the consumer and node 3 the producer. Filter the mote output with `App` to see only the application lines.

On an Apple Silicon Mac the course virtual machine does not run. See [`apple-silicon-setup/`](apple-silicon-setup/README.md).

The three programs started from the `rpl-udp` example of the course tree.
