# Apache Spark

Apache Spark is an engine for distributed data processing. A program describes transformations over datasets, and Spark splits the work across the cores of one machine or the nodes of a cluster. The same Dataset API serves batch jobs and continuous queries over streams (Structured Streaming).

This folder holds lab work written with the Spark Java API: batch queries on CSV data, iterative jobs with caching, and windowed streaming queries joined with static tables. Every program runs in local mode by default.

## Concepts covered

- **Batch queries with the Dataset API** (`groupBy`, `agg` with `sum`, `count`, `max`, `min`, plus `filter`, `sort`, `limit`, `union`, `withColumn`): [Bank.java][bank], [Cities.java][cities], [ProductAnalyticsXX.java][product], [NetworkAnalytics14.java][eval].
- **CSV loading**: explicit `StructType` schema in [Bank.java][bank] and [Cities.java][cities]; header row with `inferSchema` in [ProductAnalyticsXX.java][product] and [NetworkAnalytics14.java][eval].
- **Joins between static tables**: inner joins in [Cities.java][cities] and [ProductAnalyticsXX.java][product]; a left outer join followed by a conditional count of the null rows in [NetworkAnalytics14.java][eval] (Q2).
- **Caching of datasets used by more than one query**: [Bank.java][bank] (a `useCache` flag turns it on and off), [Cities.java][cities], [ProductAnalyticsXX.java][product].
- **Iterative computation**: a DataFrame loop that runs to a fixed point with `join`, `union` and `min`, cached at every iteration, in [NetworkAnalytics14.java][eval] (Q1); an RDD loop with `map` and `reduce`, cached at every step so that earlier iterations are not recomputed, in [Cities.java][cities].
- **RDD API** (`toJavaRDD`, `map`, `reduce`): [Cities.java][cities].
- **Structured Streaming**: `rate` source, sliding time windows with `window`, watermarks with `withWatermark`: [Cities.java][cities], [ProductAnalyticsXX.java][product], [NetworkAnalytics14.java][eval].
- **Stream-static joins**: before the windowed aggregation in all three streaming programs; after it, on the aggregated stream, in [ProductAnalyticsXX.java][product] (Q4) and [NetworkAnalytics14.java][eval] (Q4).
- **Output**: console sink in `update` output mode; two streaming queries started side by side and kept alive with `awaitAnyTermination` in [ProductAnalyticsXX.java][product] and [NetworkAnalytics14.java][eval].

## Exercises

Paths are relative to `src/main/java/it/polimi/spark/my_solutions/`.

| Path | What the program does | Key constructs |
| --- | --- | --- |
| `bank/Bank.java` | Four batch queries on deposits and withdrawals: total withdrawals per person, the person with the highest total, accounts with a negative balance, accounts sorted by balance. | `groupBy` + `agg(sum)`, `max` then `filter`, `union` of deposits with negated withdrawals, `sort(desc)`, `cache` |
| `cities_eval2022/Cities.java` | Practice on a past evaluation. Population per region; number of cities and largest city per region; a year by year simulation (cities above 1000 inhabitants grow by 1%, the others shrink by 1%) that stops when the total reaches 100 million; a streaming count of bookings per region over 30 second windows sliding every 5 seconds. | static join, `groupBy` + `agg`, `JavaRDD` `map`/`reduce` loop with `cache`, `rate` source, watermark, stream-static join, `window`, `update` mode |
| `productanalytics_eval2025/ProductAnalyticsXX.java` | Practice on a past evaluation. Top 5 products by historical quantity; revenue per category and top product; streamed quantity per top product over 15 second windows sliding every 5 seconds; difference between the historical total and the quantity in each window. | `sort(desc)` + `limit`, join with `Price * quantity`, `cache`, `rate` source mapped with `when`/`otherwise`, watermark, two stream-static joins, two console queries |

## Evaluation lab

[NetworkAnalytics14.java][eval] is the solution delivered at the graded evaluation lab. It was written by a group of three students in a timed lab session, starting from a skeleton that loads the data and defines the stream.

The data describes a transit network. `links.csv` lists directed links between stations (`Origin`, `Destination`) and `stations.csv` assigns each station to a line (`StationID`, `Line`). A `rate` source produces 5 rows per second, and each row is mapped to one of eight station IDs and to a number of passengers between 1 and 5. This stream represents passengers entering stations.

- **Q1, hops from the source station.** For every station reachable from `S00`, compute the smallest number of links to cross. The solution starts from a one-row DataFrame `(S00, 0)` built with an explicit schema. Each iteration joins the known stations with `links` on `StationID = Origin`, emits `(Destination, hops + 1)`, unites the candidates with the known rows, and keeps `min(hops)` per station. `links` and the intermediate result are cached. The loop ends when an iteration adds no new station, which is checked by comparing row counts.
- **Q2, total and unreachable stations per line.** `stations` is left outer joined with the Q1 result, so unreachable stations stay in the table with a null `hops`. A `groupBy("Line")` then counts all stations and sums a 1 for each row where `hops` is null.
- **Q3, passengers per hop distance in a sliding window.** The stream gets a 30 second watermark and is inner joined with the Q1 result on `StationID`, which also drops entries at unreachable stations. The rows are grouped by a 20 second window sliding every 5 seconds and by `hops`, and `Passengers` is summed.
- **Q4, average passengers per station.** For each window and hop distance, the Q3 total is divided by the number of stations at that distance. The number of stations per hop value comes from a `groupBy("hops")` on the Q1 result (cached) and is joined to the Q3 stream on `hops`.

Q1 and Q2 are printed with `show`. Q3 and Q4 run as two streaming queries that write to the console in `update` mode until the process is stopped. The session uses `local[4]` and sets `spark.sql.shuffle.partitions` to 4.

## How to run

Requirements: JDK 21 and Maven. The dependencies in `pom.xml` are Spark 4.3.0 for Scala 2.13 (`spark-core`, `spark-sql`, `spark-mllib`) and Log4j 2.

On Java 9 or newer Spark needs these JVM options:

```
--add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.lang.invoke=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED
```

`exec:java` runs the program inside the Maven JVM, so the options go in `MAVEN_OPTS`. In an IDE, put them in the VM options of the run configuration. Run from this folder (`04-spark`):

```sh
export MAVEN_OPTS="--add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.lang.invoke=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED"

# evaluation lab (no arguments)
mvn compile exec:java -Dexec.mainClass=it.polimi.nsds.eval.NetworkAnalytics14

# exercises
mvn compile exec:java -Dexec.mainClass=it.polimi.spark.my_solutions.bank.Bank
mvn compile exec:java -Dexec.mainClass=it.polimi.spark.my_solutions.cities_eval2022.Cities
mvn compile exec:java -Dexec.mainClass=it.polimi.spark.my_solutions.productanalytics_eval2025.ProductAnalyticsXX

# optional arguments: master URL, then the base path of the data (must end with "/")
mvn compile exec:java -Dexec.mainClass=it.polimi.spark.my_solutions.bank.Bank -Dexec.args="local[2] /path/to/data/"
```

The streaming programs (`Cities`, `ProductAnalyticsXX`, `NetworkAnalytics14`) run until stopped with Ctrl+C.

### Master URL and paths

| Program | Master URL | Data path |
| --- | --- | --- |
| `Bank`, `Cities` | `args[0]`, default `local[4]` | `args[1]`, default `./`, prefixed to `files/...` |
| `ProductAnalyticsXX` | fixed, `local[8]` | fixed, `input/...` relative to the working directory |
| `NetworkAnalytics14` | fixed, `local[4]` | fixed, `input/...` relative to the working directory |

No program reads from a socket: every stream comes from the built-in `rate` source, which needs no external process.

### Expected input files

The data files belong to the course material and are not in the repository. Paths are relative to the working directory, or to the base path given as argument.

| Program | File | Format |
| --- | --- | --- |
| `Bank` | `files/bank/deposits.csv`, `files/bank/withdrawals.csv` | no header, comma separated: `person` (string), `account` (string), `amount` (int) |
| `Cities` | `files/cities/cities_population.csv` | header, `;` separated: `id` (int), `city` (string), `population` (int) |
| `Cities` | `files/cities/cities_regions.csv` | header, `;` separated: `city` (string), `region` (string) |
| `ProductAnalyticsXX` | `input/products.csv` | header, types inferred: `ProductID`, `Category`, `Price` |
| `ProductAnalyticsXX` | `input/historicalPurchases.csv` | header, types inferred: `ProductID`, `Quantity` |
| `NetworkAnalytics14` | `input/links.csv` | header, types inferred: `Origin`, `Destination` |
| `NetworkAnalytics14` | `input/stations.csv` | header, types inferred: `StationID`, `Line` |

## Origin of the files

`pom.xml` and the starting skeletons of the exercises and of the evaluation come from the course material.

[bank]: src/main/java/it/polimi/spark/my_solutions/bank/Bank.java
[cities]: src/main/java/it/polimi/spark/my_solutions/cities_eval2022/Cities.java
[product]: src/main/java/it/polimi/spark/my_solutions/productanalytics_eval2025/ProductAnalyticsXX.java
[eval]: src/main/java/it/polimi/nsds/eval/NetworkAnalytics14.java
