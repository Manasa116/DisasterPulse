//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object GdeltEventsPreprocessing {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-GDELT-Events-Preprocessing")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "16")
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

    println("================================================")
    println("GDELT EVENTS FULL DATASET PREPROCESSING")
    println("================================================")

    val inputPath =
      "/mnt/d/DisasterPulseData/raw/gdelt_events_extracted/*.export.CSV"

    val outputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/gdelt/events"

    println("")
    println("===== READING RAW GDELT EVENT FILES =====")

    val rawDf = spark.read
      .format("csv")
      .option("header", "false")
      .option("inferSchema", "false")
      .option("sep", "\t")
      .option("mode", "PERMISSIVE")
      .load(inputPath)

    println(s"Raw columns detected: ${rawDf.columns.length}")

    if (rawDf.columns.length != 58) {
      throw new RuntimeException(
        s"Expected 58 GDELT columns but found ${rawDf.columns.length}"
      )
    }

    println("")
    println("===== SELECTING DISASTERPULSE RELEVANT COLUMNS =====")

    val processedDf = rawDf.select(

      col("_c0").as("global_event_id"),

      to_date(
        col("_c1"),
        "yyyyMMdd"
      ).as("event_date"),

      col("_c5").as("actor1_code"),
      col("_c6").as("actor1_name"),
      col("_c7").as("actor1_country_code"),

      col("_c15").as("actor2_code"),
      col("_c16").as("actor2_name"),
      col("_c17").as("actor2_country_code"),

      col("_c26").as("event_code"),
      col("_c27").as("event_base_code"),
      col("_c28").as("event_root_code"),

      col("_c29")
        .cast("double")
        .as("quad_class"),

      col("_c30")
        .cast("double")
        .as("goldstein_scale"),

      col("_c31")
        .cast("double")
        .as("num_mentions"),

      col("_c32")
        .cast("double")
        .as("num_sources"),

      col("_c33")
        .cast("double")
        .as("num_articles"),

      col("_c34")
        .cast("double")
        .as("avg_tone"),

      col("_c36").as("actor1_geo_fullname"),

      col("_c39")
        .cast("double")
        .as("actor1_latitude"),

      col("_c40")
        .cast("double")
        .as("actor1_longitude"),

      col("_c50").as("actor2_geo_fullname"),

      col("_c53")
        .cast("double")
        .as("actor2_latitude"),

      col("_c54")
        .cast("double")
        .as("actor2_longitude"),

      to_date(
        col("_c56"),
        "yyyyMMdd"
      ).as("date_added"),

      col("_c57").as("source_url")
    )

    println("")
    println("===== ADDING DISASTER ANALYTICS FEATURES =====")

    val enrichedDf = processedDf

      .withColumn(
        "has_location",
        (
          col("actor1_latitude").isNotNull &&
          col("actor1_longitude").isNotNull
        ) ||
        (
          col("actor2_latitude").isNotNull &&
          col("actor2_longitude").isNotNull
        )
      )

      .withColumn(
        "is_high_attention",
        col("num_mentions") >= 50
      )

      .withColumn(
        "sentiment_category",
        when(col("avg_tone") <= -5, "strongly_negative")
          .when(col("avg_tone") < 0, "negative")
          .when(col("avg_tone") === 0, "neutral")
          .when(col("avg_tone") < 5, "positive")
          .otherwise("strongly_positive")
      )

      .withColumn(
        "event_year",
        year(col("event_date"))
      )

      .withColumn(
        "event_month",
        month(col("event_date"))
      )

      .withColumn(
        "event_type",
        when(col("quad_class") === 1, "verbal_cooperation")
          .when(col("quad_class") === 2, "material_cooperation")
          .when(col("quad_class") === 3, "verbal_conflict")
          .when(col("quad_class") === 4, "material_conflict")
          .otherwise("unknown")
      )

    println("")
    println("===== PROCESSED SCHEMA =====")

    enrichedDf.printSchema()

    println("")
    println("===== SAMPLE OUTPUT =====")

    enrichedDf
      .limit(10)
      .show(false)

    println("")
    println("===== CALCULATING TOTAL RECORDS =====")

    val totalRecords = enrichedDf.count()

    println(s"TOTAL RECORDS: $totalRecords")

    println("")
    println("===== WRITING PROCESSED DATA TO HDFS =====")

    enrichedDf
      .write
      .mode("overwrite")
      .partitionBy("event_year", "event_month")
      .parquet(outputPath)

    println("")
    println("================================================")
    println("GDELT EVENTS FULL DATASET PREPROCESSING COMPLETED")
    println("================================================")

    println(s"Total Records: $totalRecords")
    println(s"Output: $outputPath")

    spark.stop()
  }
}
