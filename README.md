# Networked Software for Distributed Systems

My lab work for the course **Networked Software for Distributed Systems** (NSDS), M.Sc. in Computer Science and Engineering, Politecnico di Milano, academic year 2026-27.

**Final grade: 30/30**

The course covers six technologies for building distributed software, from actors on a single machine to sensor networks. Each technology ends with a graded evaluation lab: a new problem, a group of three, one timed session. The final grade is the sum of the six labs.

This repository keeps the code I wrote during the course, grouped by technology, with a short explanation of the concepts and of each exercise.

## Contents

| Folder | Technology | Model | Language | Evaluation lab |
|---|---|---|---|---|
| [`01-akka`](01-akka/) | Akka | actors and message passing | Java | distributed counters with a coordinator and two workers |
| [`02-kafka`](02-kafka/) | Apache Kafka | distributed log, publish-subscribe | Java | alerts from windows of sensor readings, with a two-step reactor |
| [`03-node-red`](03-node-red/) | Node-RED | flow-based, event-driven | JavaScript | CO2 monitoring of two rooms with alerts over MQTT |
| [`04-spark`](04-spark/) | Apache Spark | batch and stream processing | Java | hop distances on a transit network, batch queries and streaming windows |
| [`05-mpi`](05-mpi/) | MPI | message passing for parallel computing | C | parallel heat diffusion on a 2D plate |
| [`06-contiki-ng`](06-contiki-ng/) | Contiki-NG and COOJA | protothreads on networked embedded devices | C | producer-consumer over UDP and RPL |

Every folder has its own README with the concepts covered, a table of the programs, the design of the evaluation solution and the commands to run the code.

## What each part shows

- **Akka.** Actors that keep private state and talk only through messages: request and reply with the ask pattern, behaviours that change at run time, stashing messages that cannot be handled yet, supervision of failing children.
- **Kafka.** Producers and consumers on a partitioned log: consumer groups, manual offset management, idempotent and transactional producers, exactly-once read-process-write.
- **Node-RED.** Event-driven flows that glue services together: HTTP APIs, MQTT, Telegram bots, state kept in context or in files.
- **Spark.** Declarative data processing with Datasets and SQL: joins and aggregations in batch, an iterative computation built with repeated joins, Structured Streaming with event-time windows and watermarks.
- **MPI.** Parallel programs with explicit communication: point-to-point and collective operations, domain decomposition with border exchange.
- **Contiki-NG.** Software for constrained devices: protothreads, timers, UDP over an RPL network, simulation with COOJA. The folder also holds the setup I built to run the course toolchain on an Apple Silicon Mac, with a fix that makes the simulator work on a 64-bit JVM.

## Building

Everything in the repository was compiled on macOS (Apple Silicon) before publishing.

| Folder | Toolchain | Command |
|---|---|---|
| `01-akka` | JDK 21, Maven 3 | `mvn compile` |
| `02-kafka` | JDK 21, Maven 3, Kafka 4.4.0 | `mvn compile` |
| `03-node-red` | Node.js 26, Node-RED 5 | import the flows in the editor |
| `04-spark` | JDK 21, Maven 3, Spark 4.3.0 | `mvn compile` |
| `05-mpi` | Open MPI 5 | `./mpi-run.sh <program> [processes]` |
| `06-contiki-ng` | course Contiki-NG tree, COOJA | `make TARGET=native`, then the `.csc` in COOJA |

## What is not here

- Course material: slides, assignment texts, input datasets and official solutions are not included. The READMEs describe each problem in my own words.
- Some files started from a skeleton given by the course (build files, a few starting classes, the base of the evaluation files). Where that is the case, the README of the folder says so.
- The evaluation labs were group work. The names of my teammates are left out.
