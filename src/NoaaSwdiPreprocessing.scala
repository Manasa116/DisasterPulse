//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object NoaaSwdiPreprocessing {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-NOAA-SWDI-Full-Preprocessing")
      .master("local[*]")
      .config("spark.local.dir", "/mnt/d/DisasterPulseData/spark_tmp")
      .config("spark.sql.shuffle.partitions", "32")
      .config("spark.driver.memory", "4g")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath =
      "hdfs://localhost:9000/DisasterPulse/raw/noaa_swdi/full/*.csv.gz"

    val outputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/noaa_swdi/full"

    println("================================================")
    println("NOAA SWDI FULL DATASET PREPROCESSING")
    println("================================================")

    println()
    println("===== DEFINING RAW SCHEMA =====")

    val rawSchema = StructType(
      Array(
        StructField("ZTIME", StringType, nullable = true),
        StructField("LON", DoubleType, nullable = true),
        StructField("LAT", DoubleType, nullable = true),
        StructField("WSR_ID", StringType, nullable = true),
        StructField("CELL_ID", StringType, nullable = true),
        StructField("RANGE", DoubleType, nullable = true),
        StructField("AZIMUTH", DoubleType, nullable = true),
        StructField("SEVPROB", DoubleType, nullable = true),
        StructField("PROB", DoubleType, nullable = true),
        StructField("MAXSIZE", DoubleType, nullable = true)
      )
    )

    println()
    println("===== READING RAW GZIP CSV FILES =====")

    val rawDF = spark.read
      .option("header", "false")
      .option("comment", "#")
      .option("mode", "PERMISSIVE")
      .schema(rawSchema)
      .csv(inputPath)

    println()
    println("===== RAW SCHEMA =====")
    rawDF.printSchema()

    println()
    println("===== CLEANING DATA =====")

    val cleanedDF = rawDF
      .filter(col("ZTIME").isNotNull)
      .filter(col("ZTIME").rlike("^[0-9]{14}$"))
      .select(
        trim(col("ZTIME")).as("ztime"),
        col("LON").cast(DoubleType).as("longitude"),
        col("LAT").cast(DoubleType).as("latitude"),
        trim(col("WSR_ID")).as("wsr_id"),
        trim(col("CELL_ID")).as("cell_id"),
        col("RANGE").cast(DoubleType).as("range_km"),
        col("AZIMUTH").cast(DoubleType).as("azimuth"),
        col("SEVPROB").cast(DoubleType).as("severe_probability"),
        col("PROB").cast(DoubleType).as("probability"),
        col("MAXSIZE").cast(DoubleType).as("max_hail_size")
      )
      .filter(
        col("longitude").isNotNull &&
        col("latitude").isNotNull &&
        col("wsr_id").isNotNull &&
        col("cell_id").isNotNull
      )
      .filter(
        col("latitude").between(-90.0, 90.0) &&
        col("longitude").between(-180.0, 180.0)
      )
      .filter(
        col("range_km").isNull ||
        col("range_km") >= 0.0
      )
      .filter(
        col("azimuth").isNull ||
        col("azimuth").between(0.0, 360.0)
      )
      .dropDuplicates()

    println()
    println("===== CREATING TEMPORAL FEATURES =====")

    val processedDF = cleanedDF
      .withColumn(
        "event_timestamp",
        to_timestamp(
          col("ztime"),
          "yyyyMMddHHmmss"
        )
      )
      .filter(col("event_timestamp").isNotNull)
      .withColumn(
        "event_date",
        to_date(col("event_timestamp"))
      )
      .withColumn(
        "year",
        year(col("event_timestamp"))
      )
      .withColumn(
        "month",
        month(col("event_timestamp"))
      )
      .withColumn(
        "day",
        dayofmonth(col("event_timestamp"))
      )
      .withColumn(
        "hour",
        hour(col("event_timestamp"))
      )
      .withColumn(
        "is_valid_measurement",
        when(
          col("severe_probability") >= 0 &&
          col("probability") >= 0 &&
          col("max_hail_size") >= 0,
          true
        ).otherwise(false)
      )

    println()
    println("===== PROCESSED SCHEMA =====")
    processedDF.printSchema()

    println()
    println("===== SAMPLE OUTPUT =====")
    processedDF.show(10, truncate = false)

    println()
    println("===== PREPARING DATA FOR PARQUET OUTPUT =====")

    val outputDF = processedDF
      .repartition(32)

    println()
    println("===== WRITING PROCESSED DATA TO HDFS =====")

    outputDF.write
      .mode("overwrite")
      .partitionBy("year")
      .parquet(outputPath)

    println()
    println("================================================")
    println("NOAA SWDI FULL DATASET PREPROCESSING COMPLETED SUCCESSFULLY")
    println("================================================")
    println(s"Output: $outputPath")

    spark.stop()
  }
}
