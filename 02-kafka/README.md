# Apache Kafka labs

Apache Kafka is a distributed log. Producers append records to topics, each topic is split into partitions, and consumers read the partitions at their own pace, saving their position as an offset. This folder holds my lab work on Kafka for a university course on distributed systems: four guided exercises, two past evaluations solved as practice, the solution delivered at the graded evaluation lab, and a small terminal console I wrote to inspect a local broker. All programs are plain Java on the `kafka-clients` API, version 4.4.0.

Paths below are relative to `src/main/java/it/polimi/nsds/kafka/`.

## Concepts covered

- Producer basics, keyed records, `send()` returning a `Future<RecordMetadata>`: `mc/lab1/ex1/BasicProducer.java`
- Consumer poll loop, group id, automatic offset commit on a timer, `auto.offset.reset`: `mc/lab1/ex1/Consumer1.java`
- Consume, transform and produce in the same program: `mc/lab1/ex1/Consumer2.java`
- Consumer groups: instances with the same group id share the partitions, different groups each receive every record: `mc/lab1/ex2/`
- Partitions and keys: records with the same key go to the same partition, so order and state per key hold with any number of partitions: comments in `mc/lab1/ex2/BasicProducer.java`, `mc/lab2/Consumers32.java` and `eval/Consumers32.java`
- Idempotent and transactional producer (`enable.idempotence`, `transactional.id`, `initTransactions`, `beginTransaction`, `commitTransaction`): `mc/lab1/ex3/Consumer2.java`
- Exactly-once read-process-write with `sendOffsetsToTransaction(offsets, consumer.groupMetadata())`: `mc/lab1/ex3/Consumer2.java`, `mc/lab2/Consumers32.java` (Validator), `mc/eval24/Consumers32_eval24.java` (Consumer1)
- Isolation level `read_committed`: the same three files
- Manual offset commit: `commitSync()` after a flushed batch in `mc/lab2/Consumers32.java` (Merger), `commitSync(Map)` with one explicit offset per record in `eval/Consumers32.java` (Reactor)
- State kept in memory and what happens to it after a crash or a rebalance: `mc/lab1/ex4/Consumer2.java`
- One consumer subscribed to two topics, with `RangeAssignor` so that the same partition number of both topics goes to the same instance: `eval/Consumers32.java` (Monitor)
- Admin API (list, create and delete topics, describe groups, read and move committed offsets) and a consumer without a group that uses `assign()` and `seekToBeginning()`: `admin/TopicManager.java`, `admin/KafkaTui.java`

## Exercises

| Path | What the program does | Key constructs |
| --- | --- | --- |
| `mc/lab1/ex1` | A producer writes keyed strings to a topic. `Consumer1` prints every record. `Consumer2`, in another group, writes the lowercase value to a second topic. | `send`, `subscribe`, `poll`, auto commit |
| `mc/lab1/ex2` | Same pipeline, scaled by starting several `Consumer2` instances in one group. The code is the same as ex1; the comments explain failures and rebalancing. | consumer groups, partition assignment |
| `mc/lab1/ex3` | `Consumer2` forwards with exactly-once semantics: the output records and the input offsets of each polled batch go in one transaction. | transactional producer, `sendOffsetsToTransaction`, `read_committed` |
| `mc/lab1/ex4` | `Consumer2` counts the records of each key and forwards `(key, count)` in a transaction. The comments explain why the in-memory counts are lost on a crash. | ex3 plus a `HashMap` as state, `IntegerSerializer` |
| `mc/lab2` | Past evaluation. `Merger` reads two sensor topics, keeps the latest value of each key from both and publishes their sum at every record, at least once. `Validator` copies each sum to two output topics atomically. | `flush` then `commitSync`, one transaction writing to two topics |
| `mc/eval24` | Past evaluation. `Consumer1` sums the values of every 10 records of the topic and writes each sum exactly once. `Consumer2` sums every 10 records of each key, with auto commit. | transaction per window with offsets collected across polls, maps per key |

Each lab 1 exercise has `BasicProducer`, `Consumer1` and `Consumer2` as separate classes, plus `ConsumersPrettified`: the same logic in a single file, with one nested class per component chosen by the arguments `<stage> <groupId>`. The evaluation uses that layout. The single-file classes also hold, as comments, written answers to design questions (how many partitions, how many instances, which group ids).

## Evaluation lab

Files: `eval/Consumers32.java` (delivered solution) and `eval/Producer.java` (provided). The work was done in a group of three during a timed lab session.

The problem: a producer emits integer temperature and humidity readings, keyed by room, on two topics. Two components had to be written.

- **Monitor** keeps, for each room, the last three readings of each kind. When the average temperature is above 28 and the average humidity is below 40, it publishes an alert for the room on the topic `alerts`.
- **Reactor** runs two reactions in order for every alert and then forwards the alert to `processedAlerts`. A reaction that has already run should stay done if the component fails halfway.

The assignment also asked how many partitions each topic can have and how many instances of each component can run. The answers are the comments at the top of the file.

How the solution works:

- Monitor uses one consumer subscribed to both topics and two maps from room to a deque of three values. Each reading updates its own window. If that window is full and its condition holds, Monitor checks the other window of the same room and sends the alert when that one is full and its condition holds too. Offsets are committed automatically. The windows live in memory.
- With several Monitor instances, both input topics need the same number of partitions. The consumer sets `RangeAssignor`, so one instance receives both kinds of reading for a room.
- Reactor splits the work in two steps through an extra topic, `utilityTopic`. For an alert read from `alerts` it runs the first reaction, writes the alert to `utilityTopic`, flushes and commits the offset of that alert. For a record read from `utilityTopic` it runs the second reaction, forwards the alert to `processedAlerts`, flushes and commits. A crash during the second step restarts from `utilityTopic`, so the first reaction does not run again.
- Reactor has auto commit off and commits one record at a time with `commitSync(Map)`. It does not use transactions, so each step is at least once: a crash between a reaction and the commit of its offset makes that record be processed again.

## The Kafka console

`admin/KafkaTui.java` is an interactive console for a local broker, built on the Kafka admin client. `kafka-tui.sh` compiles that single class against the jars in the local Maven repository and starts it, so run `mvn compile` once before. The menu offers:

- topics: list with partitions and message counts, create (or empty and recreate), delete, read the messages, send one message
- consumer groups: list with state and members, committed offset, log end and lag per partition, which consumer reads which partition, move the offsets to the beginning or to the end, delete
- delete every topic and group, then check that the broker stayed empty

Reading a topic asks for the isolation level (`read_committed` or `read_uncommitted`) and reports how many `(key, value)` pairs appear more than once, which helps to check an exactly-once pipeline by hand.

```
./kafka-tui.sh               # broker at localhost:9092
./kafka-tui.sh host:port     # another broker
./kafka-tui.sh --nuke        # no menu: delete all topics and groups, check, exit
```

Keys: arrows or `j`/`k` to move, Enter to choose, `q` or Esc to go back. When the output is not a terminal (an IDE run window) it falls back to numbered prompts. The script needs zsh. It uses a Temurin 21 JDK if one is installed in the standard macOS location, otherwise `JAVA_HOME` or the `java` on the PATH.

`admin/TopicManager.java` is a command-line helper from the course material. It lists the topics, deletes the given topic if it exists and creates it again. Arguments: `<topic> <partitions> <replicationFactor>`, defaults `temperature 4 1`.

## How to run

Requirements: Java 17 or newer (the build was checked with JDK 21), Maven, and a Kafka 4.4.0 broker on `localhost:9092`.

Start a local broker in KRaft mode:

```
KAFKA=/path/to/kafka_2.13-4.4.0
$KAFKA/bin/kafka-storage.sh format -t $($KAFKA/bin/kafka-storage.sh random-uuid) -c $KAFKA/config/server.properties --standalone
$KAFKA/bin/kafka-server-start.sh $KAFKA/config/server.properties
```

Build, and define a helper to start a main class (the `pom.xml` has no run plugin configured, so this calls the Maven exec plugin directly):

```
mvn compile
run() { mvn -q exec:java -Dexec.mainClass="it.polimi.nsds.kafka.$1" -Dexec.args="$2"; }
```

Evaluation, one terminal per program:

```
run admin.TopicManager "temperature 4 1"
run admin.TopicManager "humidity 4 1"
run eval.Consumers32 "1 monitorGroup"     # Monitor
run eval.Consumers32 "2 reactorGroup"     # Reactor, with a different group id
run eval.Producer
```

Creating the topics first is optional: the broker creates a missing topic by itself, with one partition. `alerts`, `utilityTopic` and `processedAlerts` can be created the same way.

Other programs:

```
run mc.lab1.ex3.BasicProducer                    # ex1 to ex4 have the same class names
run mc.lab1.ex3.Consumer1                        # defaults: group groupA, topic topicLab1Ex1
run mc.lab1.ex3.Consumer2                        # defaults: group groupB
run mc.lab1.ex3.ConsumersPrettified "2 groupB"   # single-file variant: 1 = Consumer1, 2 = Consumer2
run mc.lab2.Consumers32 "1 mergerGroup"          # Merger, start it before the producer
run mc.lab2.Consumers32 "2 validatorGroup"       # Validator
run mc.lab2.Producer
run mc.eval24.Consumers32_eval24 "1 c1Group"     # Consumer1
run mc.eval24.Consumers32_eval24 "2 c2Group"     # Consumer2
run mc.eval24.Producer
```

For ex2, create `topicLab1Ex1` with 4 partitions first and start `Consumer2` several times with the same group id. All programs run until stopped with Ctrl-C.

## Origin of the files

The build file, `eval/Producer.java`, `admin/TopicManager.java` and the starting structure of `eval/Consumers32.java` (class layout, constants, the two reaction methods) come from the course material, and so do the producers of the two practice evaluations and the lab 1 `BasicProducer` and `Consumer1`, with small changes.
