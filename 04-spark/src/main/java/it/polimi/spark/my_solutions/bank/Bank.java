package it.polimi.spark.my_solutions.bank;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

/**
 * Bank example
 *
 * Input: csv files with list of deposits and withdrawals, having the following
 * schema ("person: String, account: String, amount: Int)
 *
 * Queries
 * Q1. Print the total amount of withdrawals for each person
 * Q2. Print the person with the maximum total amount of withdrawals
 * Q3. Print all the accounts with a negative balance
 * Q4. Print all accounts in descending order of balance
 *
 * The code exemplifies the use of SQL primitives.  By setting the useCache variable,
 * one can see the differences when enabling/disabling cache.
 */
public class Bank {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {
        final String master = args.length > 0 ? args[0] : "local[4]";
        final String filePath = args.length > 1 ? args[1] : "./";
        final String appName = useCache ? "BankWithCache" : "BankNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> mySchemaFields = new ArrayList<>();
        mySchemaFields.add(DataTypes.createStructField("person", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("account", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("amount", DataTypes.IntegerType, true));
        final StructType mySchema = DataTypes.createStructType(mySchemaFields);

        final Dataset<Row> deposits = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/deposits.csv");

        final Dataset<Row> withdrawals = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/withdrawals.csv");

        // Used in two different queries
        if (useCache) {
            withdrawals.cache();
        }

        // Q1. Total amount of withdrawals for each person
        System.out.println("Total amount of withdrawals for each person");

        final Dataset<Row> withdrawalsPerPerson = withdrawals
                .groupBy("person")
                //NOTE: .agg is necessary to use .alias
                .agg(sum("amount").alias("withdrawals"));

        if (useCache) {
            withdrawalsPerPerson.cache();
        }

        withdrawalsPerPerson.show();

        // Q2. Person with the maximum total amount of withdrawals
        System.out.println("Person with the maximum total amount of withdrawals");


        //In SQL max() returns the max value, doesn't tell us who's from
        //first we find the highest total
        final long maxTotal = withdrawalsPerPerson
                .agg(max("withdrawals"))
                .first()
                .getLong(0);

        //then we filter based on that total
        final Dataset<Row> maxWithdrawals = withdrawalsPerPerson
                .filter(withdrawalsPerPerson.col("withdrawals").equalTo(maxTotal));

        maxWithdrawals.show();

        // Q3 Accounts with negative balance
        System.out.println("Accounts with negative balance");

        //First, we make withdrawals negative so we can sum in the final view
        final Dataset<Row> negWithdrawals = withdrawals.withColumn("amount", col("amount").multiply(-1));

        //Union of all tuples: both deposits and withdrawals
        final Dataset<Row> totalOps = deposits.union(negWithdrawals);

        final Dataset<Row> accountBalances = totalOps
                .groupBy("account")
                .agg(sum("amount").alias("balance"));

        final Dataset<Row> negAccountBalances = accountBalances
                .filter(col("balance").lt(0));

        //NOTE: we only cache what's used 2 or more times
        if(useCache){
            accountBalances.cache();
        }

        negAccountBalances.show();


        // Q4 Accounts in descending order of balance
        System.out.println("Accounts in descending order of balance");

        final Dataset<Row> descAccountBalances = accountBalances
                .sort(desc("balance"));

        descAccountBalances.show();


        spark.close();
    }
}