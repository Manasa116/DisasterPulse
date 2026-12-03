//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object NasaFirmsPreprocessing {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-NASA-FIRMS-Preprocessing")
      .master("local[4]")
      .config("spark.local.dir", "/mnt/d/DisasterPulseData/spark_tmp")
      .config("spark.sql.shuffle.partitions", "128")
      .config("spark.driver.memory", "4g")
      .config("spark.sql.files.maxPartitionBytes", "134217728")
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/raw/nasa_firms/full"

    val outputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/nasa_firms/full"

    println("================================================")
    println("NASA FIRMS FULL DATASET PREPROCESSING")
    println("================================================")

    println(s"Input:  $inputPath")
    println(s"Output: $outputPath")

    println()
    println("===== READING RAW CSV FILES =====")

    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("mode", "PERMISSIVE")
      .csv(inputPath)

    println("===== RAW SCHEMA =====")
    rawDF.printSchema()

    println()
    println("===== CLEANING DATA =====")

    val cleanedDF = rawDF
      .select(
        col("latitude").cast(DoubleType).as("latitude"),
        col("longitude").cast(DoubleType).as("longitude"),
        col("bright_ti4").cast(DoubleType).as("bright_ti4"),
        col("scan").cast(DoubleType).as("scan"),
        col("track").cast(DoubleType).as("track"),
        to_date(col("acq_date"), "yyyy-MM-dd").as("acq_date"),
        lpad(col("acq_time").cast(StringType), 4, "0").as("acq_time"),
        trim(col("satellite")).as("satellite"),
        trim(col("instrument")).as("instrument"),
        trim(col("confidence")).as("confidence"),
        trim(col("version")).as("version"),
        col("bright_ti5").cast(DoubleType).as("bright_ti5"),
        col("frp").cast(DoubleType).as("frp"),
        trim(col("daynight")).as("daynight"),
        trim(col("type")).as("type")
      )
      .filter(
        col("latitude").isNotNull &&
        col("longitude").isNotNull &&
        col("acq_date").isNotNull &&
        col("frp").isNotNull
      )
      .filter(
        col("latitude").between(-90.0, 90.0) &&
        col("longitude").between(-180.0, 180.0)
      )
      .filter(
        col("acq_time").rlike("^[0-2][0-9][0-5][0-9]$")
      )
      .dropDuplicates()

    println()
    println("===== CREATING TEMPORAL FEATURES =====")

    val processedDF = cleanedDF
      .withColumn(
        "acq_timestamp",
        to_timestamp(
          concat(
            date_format(col("acq_date"), "yyyy-MM-dd"),
            lit(" "),
            substring(col("acq_time"), 1, 2),
            lit(":"),
            substring(col("acq_time"), 3, 2)
          ),
          "yyyy-MM-dd HH:mm"
        )
      )
      .withColumn("year", year(col("acq_date")))
      .withColumn("month", month(col("acq_date")))
      .withColumn("day", dayofmonth(col("acq_date")))

    println()
    println("===== PROCESSED SCHEMA =====")

    processedDF.printSchema()

    println()
    println("===== PREPARING DATA FOR PARQUET OUTPUT =====")

    val outputDF = processedDF.repartition(128)

    println()
    println("===== WRITING PROCESSED DATA TO HDFS =====")

    outputDF.write
      .mode("overwrite")
      .parquet(outputPath)

    println()
    println("================================================")
    println("NASA FIRMS PREPROCESSING COMPLETED SUCCESSFULLY")
    println("================================================")
    println(s"Output: $outputPath")

    spark.stop()
  }
}
