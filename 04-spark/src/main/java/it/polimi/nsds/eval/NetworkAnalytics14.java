package it.polimi.nsds.eval;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/*
 * Group 14
 */

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

public class NetworkAnalytics14 {

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .config("spark.sql.shuffle.partitions", "4")
                .master("local[4]")
                .appName("NetworkAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load static datasets
        Dataset<Row> links = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/links.csv");
        // Origin, Destination

        Dataset<Row> stations = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/stations.csv");
        // StationID, Line

        // Streaming source: entriesStream
        Dataset<Row> entriesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        // Map the "value" counter to station IDs and numbers of passengers
        entriesStream = entriesStream
                .select(
                        col("timestamp"),
                        when(col("value").mod(10).lt(3), lit("S02"))
                                .when(col("value").mod(10).equalTo(3), lit("S03"))
                                .when(col("value").mod(10).equalTo(4), lit("S06"))
                                .when(col("value").mod(10).equalTo(5), lit("S09"))
                                .when(col("value").mod(10).equalTo(6), lit("S10"))
                                .when(col("value").mod(10).equalTo(7), lit("S12"))
                                .when(col("value").mod(10).equalTo(8), lit("S16"))
                                .otherwise(lit("S19"))
                                .alias("StationID"),
                        (col("value").mod(5).plus(1)).alias("Passengers")       // 1-5 passengers
                );

        // Source station for the computation of the hops
        final String source = "S00";

        // ==========================================
        // Q1: Hops from the source station
        // ==========================================

        links.cache();

        List<StructField> hopsFields = new ArrayList<>();
        hopsFields.add(DataTypes.createStructField("StationID", DataTypes.StringType, false));
        hopsFields.add(DataTypes.createStructField("hops", DataTypes.IntegerType, false));
        StructType hopsSchema = DataTypes.createStructType(hopsFields);


        List<Row> sourceRow = Arrays.asList(RowFactory.create(source, 0));
        Dataset<Row> hops = spark.createDataFrame(sourceRow, hopsSchema);
        //or Dataset<Row> hops = links.select(lit(source).alias("StationID"), lit(0).alias("hops")).limit(1);



        hops.cache();

        long oldCount = 0;
        long newCount = hops.count(); //at the start it's 1 (with S00 and this input)

        //continue until the latest iteration hasn't added any new station
        while (newCount > oldCount) {

            Dataset<Row> newHops = hops
                    .join(links, col("StationID").equalTo(col("Origin")))  //for every known station take its outgoing links
                    .select(
                            col("Destination").alias("StationID"),  //going to the station pointed by the arrow
                            col("hops").plus(1).alias("hops")); //hops of the Origin station, plus 1 for this link

            hops = hops
                    .union(newHops) //append the candidate rows to the known ones: a station can now appear more than once
                    .groupBy("StationID") //one more link crossed than to reach the Origin station
                    .agg(min("hops").alias("hops"));  //one hop further than the station we came from

            hops.cache(); //for next iteration

            oldCount = newCount;
            newCount = hops.count();
        }

        hops.show(false);

        // a links.unpersist() can be called because it's not used anymore


        // ==========================================
        // Q2: Total and unreachable stations per line
        // ==========================================

        Dataset<Row> lineStats = stations
                .join(hops, "StationID", "left_outer") // the stations unreachable from S00 should be in the join (they have hops() null)
                .groupBy("Line")
                .agg(
                        count("StationID").alias("totalStations"),
                        //turn every row into a 1 if the station is unreachable and into a 0 if it is not
                        sum(when(col("hops").isNull(), lit(1)).otherwise(lit(0))).alias("unreachableStations"));

        lineStats.show(false);

        // ==========================================
        // Q3: Streaming window for hop distances
        // ==========================================

        Dataset<Row> windowed = entriesStream
                .withWatermark("timestamp", "30 seconds")
                .join(hops, "StationID") //filter, joins with no match are dropper (unreachable stations)
                .groupBy(
                        window(col("timestamp"), "20 seconds", "5 seconds"),
                        col("hops"))
                .agg(sum("Passengers").alias("passengers"));

        // ==========================================
        // Q4: Average passengers per station
        // ==========================================

        //passengers entered in W / number of stations with hops = H
        //Q4 = Q3 / stationsPerHop

        //from Q1 - how many stations for each hop?
        Dataset<Row> stationsPerHop = hops
                .groupBy("hops")
                .agg(count("StationID").alias("numStations"));

        stationsPerHop.cache();

        //attach stationsPerHop count to table Q3
        Dataset<Row> avgPassengers = windowed
                .join(stationsPerHop, "hops")
                .select(
                        col("window"),
                        col("hops"),
                        col("passengers"),
                        col("numStations"),
                        col("passengers").divide(col("numStations")).alias("avgPassengers"));


        windowed.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        avgPassengers.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        spark.streams().awaitAnyTermination();

    }
}
