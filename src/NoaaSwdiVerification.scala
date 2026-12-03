//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object NoaaSwdiVerification {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-NOAA-SWDI-Verification")
      .master("local[*]")
      .config("spark.local.dir", "/mnt/d/DisasterPulseData/spark_tmp")
      .config("spark.sql.shuffle.partitions", "32")
      .config("spark.driver.memory", "4g")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/noaa_swdi/full"

    println("================================================")
    println("NOAA SWDI FULL DATASET VERIFICATION")
    println("================================================")

    println()
    println("===== READING PROCESSED PARQUET =====")

    val df = spark.read.parquet(inputPath)

    println()
    println("===== SCHEMA =====")
    df.printSchema()

    println()
    println("===== TOTAL ROW COUNT =====")
    println(df.count())

    println()
    println("===== SAMPLE RECORDS =====")
    df.show(10, truncate = false)

    println()
    println("===== NULL COUNTS =====")

    val nullCounts = df.select(
      df.columns.map { columnName =>
        sum(
          when(col(columnName).isNull, 1).otherwise(0)
        ).alias(columnName)
      }: _*
    )

    nullCounts.show(truncate = false)

    println()
    println("===== DATE RANGE =====")

    df.select(
      min("event_date").alias("min_date"),
      max("event_date").alias("max_date")
    ).show()

    println()
    println("===== YEAR DISTRIBUTION =====")

    df.groupBy("year")
      .count()
      .orderBy("year")
      .show()

    println()
    println("===== VALID VS INVALID MEASUREMENTS =====")

    df.groupBy("is_valid_measurement")
      .count()
      .orderBy("is_valid_measurement")
      .show()

    println()
    println("===== BASIC NUMERIC SUMMARY =====")

    df.select(
      "longitude",
      "latitude",
      "range_km",
      "azimuth",
      "severe_probability",
      "probability",
      "max_hail_size"
    )
      .describe()
      .show(truncate = false)

    println()
    println("================================================")
    println("NOAA SWDI FULL DATASET VERIFICATION COMPLETED")
    println("================================================")

    spark.stop()
  }
}
