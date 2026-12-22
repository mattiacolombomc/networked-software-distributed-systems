package it.polimi.spark.my_solutions.cities_eval2022;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.*;

public class Cities {
    public static void main(String[] args) throws TimeoutException, IOException {
        final String master = args.length > 0 ? args[0] : "local[4]";
        final String filePath = args.length > 1 ? args[1] : "./";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName("SparkEval")
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> citiesRegionsFields = new ArrayList<>();
        citiesRegionsFields.add(DataTypes.createStructField("city", DataTypes.StringType, false));
        citiesRegionsFields.add(DataTypes.createStructField("region", DataTypes.StringType, false));
        final StructType citiesRegionsSchema = DataTypes.createStructType(citiesRegionsFields);

        final List<StructField> citiesPopulationFields = new ArrayList<>();
        citiesPopulationFields.add(DataTypes.createStructField("id", DataTypes.IntegerType, false));
        citiesPopulationFields.add(DataTypes.createStructField("city", DataTypes.StringType, false));
        citiesPopulationFields.add(DataTypes.createStructField("population", DataTypes.IntegerType, false));
        final StructType citiesPopulationSchema = DataTypes.createStructType(citiesPopulationFields);

        final Dataset<Row> citiesPopulation = spark
                .read()
                .option("header", "true")
                .option("delimiter", ";")
                .schema(citiesPopulationSchema)
                .csv(filePath + "files/cities/cities_population.csv");

        final Dataset<Row> citiesRegions = spark
                .read()
                .option("header", "true")
                .option("delimiter", ";")
                .schema(citiesRegionsSchema)
                .csv(filePath + "files/cities/cities_regions.csv");


        final Dataset<Row> citiesPopulationAndRegion = citiesPopulation.join(citiesRegions, "city");
        // Q1 and Q2 both group by region, but we keep two separate groupBy on the cached join:
        // the expensive part is the join (computed one time), the grouping on data in memory is cheap,
        // and the join must be cached anyway because Q4 needs id and region of every city
        final Dataset<Row> q1 = citiesPopulationAndRegion
                .groupBy("region")
                .agg(sum("population").alias("totPopulation"));

        citiesPopulationAndRegion.cache();
        q1.show();

        final Dataset<Row> q2 = citiesPopulationAndRegion
                .groupBy("region")
                //we need two aggregates: the count of the city after each group has been created and the max
                .agg(count("city").alias("citiesNumber"),
                        max("population").alias("maxPopulation"));

        q2.show();

        // JavaRDD where each element is an integer and represents the population of a city
        // NOTE: toJavaRDD() turns the table into a list of rows; for each row r we keep only the number
        // in position 2 (positions start from 0: id, city, population). Result: a list of numbers, one per city
        JavaRDD<Integer> population = citiesPopulation.toJavaRDD().map(r -> r.getInt(2));


        population.cache();
        int total = population.reduce((a, b) -> a + b);

        int year = 0;
        while (total < 100 * 1000 * 1000) {
            year++;
            // cities with more than 1000 inhabitants grow by 1%, the others lose 1% (a city with exactly 1000 loses 1%)
            population = population.map(p -> p > 1000 ? (int) Math.round(p * 1.01) : (int) Math.round(p * 0.99));
            // NOTE: each iteration adds one map to the lineage (file -> getInt -> map -> map -> ...).
            // Without this cache every reduce would recompute all the previous years starting from the file
            population.cache();
            total = population.reduce((a, b) -> a + b);
            System.out.println("Year: " + year + ", total population: " + total);
        }



        //******************* Q4 *******************

        // Bookings: the value represents the city of the booking
        final Dataset<Row> bookings = spark
                .readStream()
                .format("rate")
                .option("rowsPerSecond", 100)
                .load()
                .withColumn("value", col("value").mod(3500));


        //join bookings [dynamic] as left table over right table citiesPopulationAndRegion joining id=value
        //group by timestamp and region
        //count (not distinct because we could have multiple bookings for one given timestamp)

        Dataset<Row> bookingsTable =  bookings
                .withWatermark("timestamp", "30 seconds")
                .join(citiesPopulationAndRegion, col("value").equalTo(col("id")))
                .groupBy(
                        window(col("timestamp"), "30 seconds", "5 seconds"),
                        col("region"))
                .agg(count("value").alias("totBookingsPerRegion"));


        final StreamingQuery q4 = bookingsTable.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        try {
            q4.awaitTermination();
        } catch (final StreamingQueryException e) {
            e.printStackTrace();
        }

        spark.close();
    }
}