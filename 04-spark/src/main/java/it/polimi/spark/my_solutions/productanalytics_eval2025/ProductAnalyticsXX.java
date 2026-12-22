package it.polimi.spark.my_solutions.productanalytics_eval2025;

/*
 * Group 14
 */

import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;

import static org.apache.spark.sql.functions.*;

public class ProductAnalyticsXX {


    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .master("local[8]")
                .appName("ProductAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load static datasets
        Dataset<Row> products = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/products.csv");
        // ProductID, Category, Price

        Dataset<Row> historicalPurchases = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/historicalPurchases.csv");
        // ProductID, Quantity

        // Streaming source: purchasesStream
        Dataset<Row> purchasesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        // Map the "value" counter to product IDs and quantities
        purchasesStream = purchasesStream
                .select(
                        col("timestamp"), // <- col1: timestamp
                        when(col("value").mod(10).lt(2), lit("P0582"))
                                .when(col("value").mod(10).lt(3), lit("P0112"))
                                .when(col("value").mod(10).lt(5), lit("P0536"))
                                .when(col("value").mod(10).equalTo(6), lit("P0742"))
                                .when(col("value").mod(10).equalTo(8), lit("P0027"))
                                .otherwise(lit("P00" + Math.random() % 100))
                                .alias("Product"), // <- col2: Product
                        (col("value").mod(5).plus(1)).alias("Quantity")       // 1–5 units
                );

        // ==========================================
        // Q1: Top 5 most purchased products (STATIC ONLY)
        // ==========================================

        //1) groupby
        //2) sum on each group
        //3) sort + limit


        Dataset<Row> historicalProductsSales = historicalPurchases
                .groupBy("ProductID")
                .agg(sum("Quantity").alias("totalQuantity"));

        Dataset<Row> topProducts = historicalProductsSales
                .sort(desc("totalQuantity"))
                .limit(5);

        historicalProductsSales.cache();
        topProducts.cache();

        topProducts.show(false);

        // ==========================================
        // Q2: Revenue per (Category, TopProduct)
        // ==========================================

        //revenue for the top 5 products
        Dataset<Row> revenue = topProducts
                .join(products, "ProductID")
                .select(
                        col("Category"),
                        col("ProductID"),
                        col("Price").multiply(col("totalQuantity")).alias("revenue")
                )
                // a product may appear in more than one row of products, so we sum per (Category, ProductID)
                .groupBy("Category", "ProductID") //after a groupBy only columns that we're grouping on and the aggregates survive!!
                .agg(sum("revenue").alias("totalRevenue"));
        

        revenue.show(false);
        //no need to cache, won't be used later

        // ==========================================
        // Q3: Streaming window for top products
        // ==========================================

        Dataset<Row> windowed =  purchasesStream
                .withWatermark("timestamp", "30 seconds")
                .join(topProducts, col("Product").equalTo(col("ProductID"))) //NOTE: Product is a column of purchasesStream, ProductID column of topProducts
                .groupBy(
                        window(col("timestamp"), "15 seconds", "5 seconds"),
                        col("Product"))
                .agg(sum("Quantity").alias("streamQuantity"));






        // ==========================================
        // Q4: Difference historical vs streaming
        // ==========================================

        // the text says that for a window W we can ignore the top products that do not appear in W,
        // so a normal (inner) join is enough: no left join, no rows with null streamQuantity
        Dataset<Row> diff = windowed
                .join(topProducts, col("Product").equalTo(col("ProductID")))
                .select(col("window"),
                        col("Product"),
                        col("totalQuantity"),
                        col("streamQuantity"),
                        col("totalQuantity").minus(col("streamQuantity")).alias("difference")
                        );




        //print the stream for Q3
        windowed.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        //print the stream for Q4
        diff.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();


        spark.streams().awaitAnyTermination(); //NOTE: ALWAYS the last line
    }





}
