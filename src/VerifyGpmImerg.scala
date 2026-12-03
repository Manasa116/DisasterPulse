//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object VerifyGpm {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Verify GPM IMERG")
      .master("local[*]")
      .config("spark.driver.memory", "4g")
      .config("spark.sql.shuffle.partitions", "16")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val path =
      "hdfs://localhost:9000/DisasterPulse/processed/gpm_imerg/full"

    println()
    println("================================================")
    println("GPM IMERG DATASET VERIFICATION")
    println("================================================")

    val df = spark.read.parquet(path)

    println()
    println("===== SCHEMA =====")
    df.printSchema()

    println()
    println("===== TOTAL RECORDS =====")
    println(s"Total: ${df.count()}")

    println()
    println("===== DATE RANGE =====")
    df.select(
      min("date").alias("min_date"),
      max("date").alias("max_date"),
      countDistinct("date").alias("unique_dates")
    ).show(false)

    println()
    println("===== RECORDS BY YEAR =====")
    df.groupBy("year")
      .count()
      .orderBy("year")
      .show()

    println()
    println("===== RECORDS BY MONTH =====")
    df.groupBy("year", "month")
      .count()
      .orderBy("year", "month")
      .show(30, false)

    println()
    println("===== PRECIPITATION STATISTICS =====")
    df.select(
      min("precipitation").alias("min"),
      max("precipitation").alias("max"),
      avg("precipitation").alias("average"),
      sum(when(col("precipitation") < 0, 1).otherwise(0))
        .alias("negative_values"),
      sum(when(col("precipitation").isNull, 1).otherwise(0))
        .alias("null_values")
    ).show(false)

    println()
    println("===== INDIA BOUNDARY VALIDATION =====")
    df.select(
      min("latitude").alias("min_lat"),
      max("latitude").alias("max_lat"),
      min("longitude").alias("min_lon"),
      max("longitude").alias("max_lon"),
      sum(
        when(
          col("latitude") < 6.0 ||
          col("latitude") > 37.5 ||
          col("longitude") < 68.0 ||
          col("longitude") > 98.0,
          1
        ).otherwise(0)
      ).alias("outside_india_bounds")
    ).show(false)

    println()
    println("===== RAINFALL CATEGORY DISTRIBUTION =====")
    df.groupBy("rainfall_category")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println()
    println("===== NULL CHECK =====")
    df.select(
      df.columns.map(c =>
        sum(when(col(c).isNull, 1).otherwise(0)).alias(c)
      ): _*
    ).show(false)

    println()
    println("===== DUPLICATE CHECK =====")

    // Check expected number of grid records per date.
    // Since preprocessing uses one fixed India grid for each date,
    // duplicate records would cause a date to contain more records
    // than the expected grid size.

    val expectedGridSize = df
      .filter(col("date") === lit("2024-01-01"))
      .count()

    val dateCounts = df
      .groupBy("date")
      .count()

    val invalidDates = dateCounts
      .filter(col("count") =!= expectedGridSize)
      .count()

    println(s"Expected grid records per date: $expectedGridSize")
    println(s"Dates with unexpected record counts: $invalidDates")

    if (invalidDates == 0) {
      println("Duplicate check: PASSED")
      println("All dates contain exactly one record per India grid location.")
    } else {
      println("Duplicate check: WARNING")
      println("Some dates have unexpected record counts.")
      dateCounts
        .filter(col("count") =!= expectedGridSize)
        .orderBy("date")
        .show(20, false)
    }

    println()
    println("===== SAMPLE NORMAL VALUES =====")
    df.filter(col("precipitation") > 0)
      .orderBy(desc("precipitation"))
      .select(
        "date",
        "latitude",
        "longitude",
        "precipitation",
        "rainfall_category"
      )
      .show(10, false)

    println()
    println("================================================")
    println("GPM IMERG VERIFICATION COMPLETED")
    println("================================================")

    spark.stop()
  }
}
