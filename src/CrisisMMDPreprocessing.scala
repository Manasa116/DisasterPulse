//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object CrisisMMDPreprocessing {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CrisisMMD Full Dataset Preprocessing")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/raw/crisismmd/full/crisismmd_full.tsv"

    val outputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/crisismmd/full"

    println("=" * 55)
    println("CRISISMMD FULL DATASET PREPROCESSING")
    println("=" * 55)

    println("\n===== READING RAW TSV FILE =====")

    val rawDF = spark.read
      .option("header", "true")
      .option("sep", "\t")
      .option("inferSchema", "true")
      .csv(inputPath)

    println("\n===== RAW SCHEMA =====")
    rawDF.printSchema()

    println("\n===== CLEANING AND TRANSFORMING DATA =====")

    val processedDF = rawDF
      .select(
        col("tweet_id").cast("string").alias("tweet_id"),
        trim(col("image_id")).alias("image_id"),

        trim(col("text_info")).alias("text_info"),
        col("text_info_conf").cast("double").alias("text_info_conf"),

        trim(col("image_info")).alias("image_info"),
        col("image_info_conf").cast("double").alias("image_info_conf"),

        trim(col("text_human")).alias("text_human"),
        col("text_human_conf").cast("double").alias("text_human_conf"),

        trim(col("image_human")).alias("image_human"),
        col("image_human_conf").cast("double").alias("image_human_conf"),

        trim(col("image_damage")).alias("image_damage"),
        col("image_damage_conf").cast("double").alias("image_damage_conf"),

        trim(col("tweet_text")).alias("tweet_text"),
        trim(col("image_url")).alias("image_url"),
        trim(col("image_path")).alias("image_path")
      )
      .withColumn(
        "disaster_type",
        regexp_extract(
          col("image_path"),
          "^data_image/([^/]+)/",
          1
        )
      )
      .withColumn(
        "is_informative",
        lower(col("text_info")) === "informative"
      )
      .withColumn(
        "has_damage_label",
        !lower(col("image_damage")).isin(
          "nan",
          "",
          "null"
        )
      )
      .filter(
        col("tweet_id").isNotNull &&
        col("image_id").isNotNull &&
        length(trim(col("tweet_id"))) > 0 &&
        length(trim(col("image_id"))) > 0
      )

    println("\n===== PROCESSED SCHEMA =====")
    processedDF.printSchema()

    println("\n===== SAMPLE OUTPUT =====")
    processedDF.show(10, truncate = 80)

    println("\n===== TOTAL RECORDS =====")
    println(processedDF.count())

    println("\n===== PREPARING DATA FOR PARQUET OUTPUT =====")

    val finalDF = processedDF.repartition(
      col("disaster_type")
    )

    println("\n===== WRITING PROCESSED DATA TO HDFS =====")

    finalDF.write
      .mode("overwrite")
      .partitionBy("disaster_type")
      .parquet(outputPath)

    println("\n================================================")
    println("CRISISMMD FULL DATASET PREPROCESSING COMPLETED SUCCESSFULLY")
    println("================================================")
    println(s"Output: $outputPath")

    spark.stop()
  }
}
