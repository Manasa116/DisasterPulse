//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object VerifyNasaFirms {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-Verify-NASA-FIRMS")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/nasa_firms/full"

    val df = spark.read.parquet(inputPath)

    println("\n========================================")
    println("NASA FIRMS PROCESSED DATA VERIFICATION")
    println("========================================")

    println("\n===== SCHEMA =====")
    df.printSchema()

    println("\n===== ROW COUNT =====")
    println(df.count())

    println("\n===== SAMPLE RECORDS =====")
    df.show(10, false)

    println("\n===== NULL COUNTS =====")

    val nullCounts = df.select(
      df.columns.map { column =>
        sum(
          when(col(column).isNull, 1)
            .otherwise(0)
        ).alias(column)
      }: _*
    )

    nullCounts.show(false)

    println("\n===== SUMMARY =====")
    df.describe().show(false)

    println("\n===== DATE RANGE =====")

    if (df.columns.contains("acq_date")) {
      df.select(
        min(col("acq_date")).alias("min_date"),
        max(col("acq_date")).alias("max_date")
      ).show(false)
    }

    spark.stop()
  }
}
