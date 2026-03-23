package org.example;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.*;

public class Main {
    public static void main(String[] args) {

        SparkSession ss = SparkSession
                .builder()
                .master("local[*]")
                .appName("Spark SQL APP")
                .getOrCreate();

        //  1 - DATA LOADING & EXPLORATION

        // Load CSV file into Spark DataFrame
        Dataset<Row> df = ss.read().option("header" , true).option("inferSchema" , true).csv("bike_sharing_10000.csv");

        // Print The Schema
        df.printSchema();

        // Show 5 firsts row
        df.show(5);

        // How many rentals are in the dataset
        System.out.println("Number of Rentals : " + df.count());

        // 2 - Create a Temporary View
        df.createOrReplaceTempView("rentals");

        // 3 - Basic SQL Queries

        // 1 - List All rentals longer than 30 minutes

          // Utilisation de SQL
         Dataset <Row> result = ss.sql("SELECT * FROM rentals WHERE duration_minutes > 30");
         result.show();
          // Utilisation de DataFrame API
         df.filter(col("duration_minutes").gt(30)).show();

         // 2 - Show All rentals starting at "Station A"

          // Utilisation de SQL
         result = ss.sql("SELECT * FROM rentals WHERE start_station Like 'Station A'");
         result.show();

          // Utilisation de DataFrame API
         df.filter(col("start_station").equalTo("Station A")).show();

         // 3 - Calculate the total revenue (sum of the column price).

          // SQL
         result = ss.sql("SELECT sum(price) as total_revenue FROM rentals");
         result.show();

          // DataFrame API
         df.select(sum("price").alias("total_revenue")).show();

         // 4 - Aggregation Queries

         // 1 - Count how many rentals were made from each start station.
           // SQL
        result =  ss.sql(
                "SELECT start_station , count(*) as Total " +
                        "FROM rentals " +
                        "GROUP BY start_station"
        );

        result.show();

           // DataFrame API
        df.groupBy(col("start_station"))
                .agg(count("rental_id").alias("Total"))
                .show();

            // 2 - Compute the average rental duration per start station

            // SQL
         result = ss.sql(
                 "SELECT start_station, avg(duration_minutes) as Average_Duration " +
                         "FROM rentals " +
                         "GROUP BY start_station"
         );
         result.show();

            // DataFrame API

        df.groupBy(col("start_station"))
                .agg(avg(col("duration_minutes")).alias("Average Duration"))
                .show();


        // 3 - Identify the station with the highest number of rentals.

            // SQL

        result = ss.sql(
                "SELECT start_station , count(*) as Number_of_rentals " +
                        "FROM rentals " +
                        "GROUP BY start_station " +
                        "ORDER BY Number_of_rentals DESC " +
                        "LIMIT 1"
        );
        result.show();

            // DataFrame API

        df.groupBy(col("start_station"))
                .agg(count(col("rental_id")).alias("Number Of Rentals"))
                .orderBy(col("Number Of Rentals").desc())
                .limit(1)
                .show();

        // 5 - Time-Based Analysis

            // 1. Extract the hour from start_time

            // SQL

        result = ss.sql("SELECT hour(start_time) FROM rentals");
        result.show();

            // DataFrame API
        df.select(hour(col("start_time"))).show();

        // 2 - Count how many bikes were rented per hour (identify peak hours)
                // SQL
        result = ss.sql(
                "SELECT hour(start_time) as start_Time , count(*) as Number_of_rentals " +
                        "FROM rentals " +
                        "GROUP BY hour(start_time) " +
                        "ORDER BY Number_of_rentals DESC " +
                        "LIMIT 1"
        );
        result.show();
                // DataFrame API
        df.groupBy(hour(col("start_time")).alias("Start Time"))
                .agg(count(col("rental_id")).alias("Number of Rentals"))
                .orderBy(col("Number of Rentals").desc())
                .limit(1)
                .show();

        // 3 - Determine the most popular start station during the morning (7–12)
                // SQL
        result = ss.sql(
                "SELECT start_station , count(*) as Number_of_rentals " +
                        "FROM rentals " +
                        "WHERE hour(start_time) BETWEEN 7 AND 12 " +
                        "GROUP BY start_station " +
                        "ORDER BY Number_of_rentals DESC " +
                        "LIMIT 1"
        );
        result.show();

                // DataFrame API

        df.filter(hour(col("start_time")).between(7,12))
                .groupBy(col("start_station"))
                .agg(count(col("rental_id")).alias("Number Of Rentals"))
                .orderBy(col("Number Of Rentals").desc())
                .limit(1)
                .show();

        // 6 - User Behavior Analysis

            // 1 - Compute the average age of users.

                // SQL
        result = ss.sql("SELECT avg(age) as Average_Age FROM rentals");
        result.show();

                // DataFrame API
        df.select(avg(col("age")).alias("Average Age")).show();

            // 2 - Count users by gender.

                // SQL
        df.groupBy("gender")
                .count()
                .show();

            // 3 - Age Group Analysis
        df = df.withColumn("age_group",
                when(col("age").between(18, 30), "18-30")
                        .when(col("age").between(31, 40), "31-40")
                        .when(col("age").between(41, 50), "41-50")
                        .otherwise("51+")
        );

            // 4 - Compter les locations par groupe d’âge
        df.groupBy("age_group")
                .count()
                .orderBy(col("count").desc())
                .show();

    }
}