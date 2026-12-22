# Akka: actor model labs

Akka is a toolkit for building concurrent and distributed programs on the JVM. It implements the actor model: each actor owns its state, has a mailbox, and processes one message at a time, so actors cooperate by exchanging asynchronous messages and share no memory.

This folder holds the solutions to five lab exercises and the solution delivered at the graded evaluation lab of a university course on distributed systems. Everything is written in Java with the classic actor API (`akka.actor`) of Akka 2.7.0.

## Concepts covered

- **Defining and creating actors** (`AbstractActor`, `Props`, `ActorSystem.actorOf`): [`es1/v1/CounterActor.java`](src/main/java/com/es1/v1/CounterActor.java), [`es1/v1/Counter.java`](src/main/java/com/es1/v1/Counter.java)
- **Message passing with `tell`** from several threads to one actor, with no locks on the actor state: [`es1/v1/Counter.java`](src/main/java/com/es1/v1/Counter.java)
- **Selecting on message content** with a predicate in `receiveBuilder().match(...)`: [`es1/v2/CounterActor.java`](src/main/java/com/es1/v2/CounterActor.java)
- **Stash** (`stash`, `unstash`, `unstashAll`) to postpone messages that cannot be handled yet: [`es2/CounterActor.java`](src/main/java/com/es2/CounterActor.java), [`es4/ServerActor.java`](src/main/java/com/es4/ServerActor.java), [`evaluation26/CounterCoordinatorActor.java`](src/main/java/com/lab/evaluation26/CounterCoordinatorActor.java)
- **Request and reply** with `sender()`, and actor references carried inside messages: [`es3/MessageServerActor.java`](src/main/java/com/es3/MessageServerActor.java), [`es3/MessageClientActor.java`](src/main/java/com/es3/MessageClientActor.java), [`es3/ClientInstructions.java`](src/main/java/com/es3/ClientInstructions.java)
- **Behaviours with `become`**: [`es4/ServerActor.java`](src/main/java/com/es4/ServerActor.java), [`evaluation26/CounterCoordinatorActor.java`](src/main/java/com/lab/evaluation26/CounterCoordinatorActor.java)
- **Supervision and fault tolerance** (`OneForOneStrategy`, resume or restart, `preRestart` and `postRestart` hooks): [`es5/SuperVisorActor.java`](src/main/java/com/es5/SuperVisorActor.java), [`es5/MessageServerActor.java`](src/main/java/com/es5/MessageServerActor.java)
- **Ask pattern** (`Patterns.ask` returning a future, used from code that is outside any actor): [`es5/AddressBook.java`](src/main/java/com/es5/AddressBook.java)
- **Actor hierarchies** (children created with `getContext().actorOf`): [`es5/SuperVisorActor.java`](src/main/java/com/es5/SuperVisorActor.java), [`evaluation26/CounterCoordinatorActor.java`](src/main/java/com/lab/evaluation26/CounterCoordinatorActor.java)
- **Scheduling** a message to self with `scheduler().scheduleOnce`, to wait without blocking the actor: [`evaluation26/CounterWorkerActor.java`](src/main/java/com/lab/evaluation26/CounterWorkerActor.java), [`evaluation26/CounterClientActor.java`](src/main/java/com/lab/evaluation26/CounterClientActor.java)

## Exercises

All paths are under `src/main/java/com/`.

| Path | What the program does | Key constructs | Main class |
|---|---|---|---|
| `es1/v1` | A counter actor receives 100 increments and 100 decrements sent in parallel by a pool of 10 threads. One message class per operation. | `AbstractActor`, `Props`, `tell`, `match` by class | `com.es1.v1.Counter` |
| `es1/v2` | Same counter with a single message class that carries a delta. The actor picks the handler from the sign of the delta. | `match` with a predicate | `com.es1.v2.Counter` |
| `es2` | A counter that never goes below zero. A decrement that arrives at zero is stashed and taken back after the next increment. | `AbstractActorWithStash`, `stash`, `unstash` | `com.es2.Counter` |
| `es3` | An address book. The server actor keeps a name to email map. The client sends put and get requests, and the server answers each get to its sender. | actor reference inside a message, `sender()`, reply as a message, Lombok message classes | `com.es3.AddressBook` |
| `es4` | An echo server that can be put to sleep. While asleep it stashes the texts it receives. On wakeup it echoes them in arrival order, before any newer text. | `become`, `stash`, `unstashAll`, telling senders apart with `sender()` | `com.es4.Main` |
| `es5` | The address book of `es3` with a supervisor. The server is created as a child of the supervisor and throws on a put with the name `Fail!`. The supervisor resumes it, so the stored entries survive. Changing the decision to restart gives an empty book. | `OneForOneStrategy`, `DeciderBuilder`, `Patterns.ask`, `getContext().actorOf`, `preRestart`, `postRestart` | `com.es5.AddressBook` |

## Evaluation lab

The evaluation was a timed lab session, done in a group of three, starting from a skeleton given at the beginning of the session.

### Problem

Two clients send requests to a coordinator, which is the only entry point of the system. A request is either a record (an integer key with an integer value) or a report request. Records are spread over two workers. Each worker counts the records it has received and keeps the latest value for each key. A report returns the total number of records and the sum of the latest values over both workers. A report request can carry a reset flag: in that case the workers clear their state after answering. Producing a report takes time on each worker, and the requests that arrive while a report is in progress have to wait until it is complete.

### Design

Actors:

- `CounterClientActor`, two instances. Each one plays a fixed script of requests, one every 500 ms, driven by a message it schedules to itself. It prints every report it receives.
- `CounterCoordinatorActor`. It creates the two workers as its children in `preStart`, so clients never hold a reference to a worker.
- `CounterWorkerActor`, two instances. Each one keeps a count, a key to value map, and the sum of the values in the map.

Messages:

- `RecordMsg(key, value)` and `ReportMsg(reset)`: client to coordinator, then coordinator to workers.
- `ReportReplyMsg(reset, count, sum)`: worker to coordinator, then coordinator to the client that asked.
- `ProcessingMsg`: a worker sends it to itself after 3 seconds with `scheduleOnce` to simulate the processing time. It carries the reset flag and the reference of the coordinator to answer.
- `StartMsg` and `TestInterleaveMsg`: start a client and make it send its next request.

Behaviours of the coordinator:

- `ready`: a record goes to worker 0 if its key is even and to worker 1 if it is odd. On a report request the coordinator stores the sender, forwards the request to both workers and switches to `collecting`.
- `collecting`: new records and report requests are stashed. Replies from the workers are stored in a map keyed by the worker reference, so they can arrive in any order. After the second reply the coordinator adds up counts and sums, answers the stored requester, clears the map, goes back to `ready` and calls `unstashAll`.

Because the coordinator stashes everything while it collects, a worker receives no record between a report request and its own reply, and the two partial reports describe the same point in time.

The message flows are also described in the README delivered with the code: [`src/main/java/com/lab/evaluation26/README.md`](src/main/java/com/lab/evaluation26/README.md).

## How to run

Requirements:

- A JDK, version 11 or newer. The pom targets Java 8 bytecode. The project was compiled with JDK 21, and the programs were run with JDK 11.
- Maven 3
- Internet access on the first run, to download Akka, Lombok and the Maven plugins

The pom does not declare an exec plugin. Maven can still call `exec-maven-plugin` from the command line. From this folder:

```sh
mvn compile
mvn exec:java -Dexec.mainClass=com.es1.v1.Counter
```

Replace the class name with any of these:

```text
com.es1.v1.Counter
com.es1.v2.Counter
com.es2.Counter
com.es3.AddressBook
com.es4.Main
com.es5.AddressBook
com.lab.evaluation26.DistributedCounters
```

The programs of `es1` to `es5` print their output and then wait: press Enter to shut the actor system down. The evaluation program runs both client scripts (each prints `test completed!` at the end, and the last reports follow a few seconds later) and never shuts the actor system down, so stop it with Ctrl+C. The main classes can also be run directly from an IDE that imports the Maven project.

## Origin of the files

`pom.xml` and the starting classes of the evaluation package come from the course material.
