//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object VerifyGdeltEvents {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-GDELT-Events-Verification")
      .master("local[*]")
      .config(
        "spark.driver.extraJavaOptions",
        "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
      )
      .config(
        "spark.executor.extraJavaOptions",
        "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
      )
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/gdelt/events"

    println("================================================")
    println("GDELT EVENTS FINAL VERIFICATION")
    println("================================================")

    val df = spark.read.parquet(inputPath)

    println("")
    println("===== SCHEMA =====")
    df.printSchema()

    println("")
    println("===== TOTAL RECORDS =====")
    println(s"TOTAL RECORDS: ${df.count()}")

    println("")
    println("===== DATE RANGE =====")

    df.select(
      min("event_date").as("earliest_event"),
      max("event_date").as("latest_event"),
      min("date_added").as("earliest_date_added"),
      max("date_added").as("latest_date_added")
    ).show(false)

    println("")
    println("===== NULL CHECK =====")

    df.select(
      sum(when(col("global_event_id").isNull, 1).otherwise(0))
        .as("null_event_ids"),

      sum(when(col("event_date").isNull, 1).otherwise(0))
        .as("null_event_dates"),

      sum(when(col("event_code").isNull, 1).otherwise(0))
        .as("null_event_codes"),

      sum(when(col("source_url").isNull, 1).otherwise(0))
        .as("null_source_urls")
    ).show(false)

    println("")
    println("===== GEO LOCATION VALIDATION =====")

    df.select(
      count("*").as("total_records"),

      sum(
        when(
          col("actor1_geo_fullname").isNotNull,
          1
        ).otherwise(0)
      ).as("actor1_locations"),

      sum(
        when(
          col("actor2_geo_fullname").isNotNull,
          1
        ).otherwise(0)
      ).as("actor2_locations"),

      sum(
        when(col("has_location") === true, 1)
          .otherwise(0)
      ).as("records_with_location")
    ).show(false)

    println("")
    println("===== SAMPLE GEO RECORDS =====")

    df.select(
      "global_event_id",
      "event_date",
      "actor1_name",
      "actor1_geo_fullname",
      "actor1_latitude",
      "actor1_longitude",
      "actor2_name",
      "actor2_geo_fullname",
      "actor2_latitude",
      "actor2_longitude"
    )
    .filter(
      col("actor1_geo_fullname").isNotNull ||
      col("actor2_geo_fullname").isNotNull
    )
    .limit(20)
    .show(false)

    println("")
    println("===== EVENT TYPE DISTRIBUTION =====")

    df.groupBy("event_type")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("")
    println("===== SENTIMENT DISTRIBUTION =====")

    df.groupBy("sentiment_category")
      .count()
      .orderBy(desc("count"))
      .show(false)

    println("")
    println("===== PARTITION CHECK =====")

    df.groupBy("event_year", "event_month")
      .count()
      .orderBy("event_year", "event_month")
      .show(1000, false)

    println("")
    println("===== SAMPLE FINAL RECORDS =====")

    df.select(
      "global_event_id",
      "event_date",
      "actor1_name",
      "actor2_name",
      "event_code",
      "quad_class",
      "num_mentions",
      "avg_tone",
      "actor1_geo_fullname",
      "actor2_geo_fullname",
      "date_added",
      "has_location",
      "event_type"
    )
    .limit(10)
    .show(false)

    println("")
    println("================================================")
    println("GDELT EVENTS FINAL VERIFICATION COMPLETED")
    println("================================================")

    spark.stop()
  }
}
