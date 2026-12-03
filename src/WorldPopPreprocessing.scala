//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.io.{BufferedWriter, File, FileWriter}
import scala.sys.process._

object WorldPopPreprocessing {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-WorldPop-Preprocessing")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .config("spark.driver.memory", "6g")
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("================================================")
    println("WORLDPOP FULL DATASET PREPROCESSING")
    println("================================================")

    val inputPath =
      "/mnt/d/DisasterPulseData/raw/worldpop/ind_pd_2020_1km.tif"

    val tempDir =
      "/mnt/d/DisasterPulseData/spark_tmp/worldpop_xyz"

    val outputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/worldpop/full"

    println(s"Input:  $inputPath")
    println(s"Output: $outputPath")

    val inputFile = new File(inputPath)

    if (!inputFile.exists()) {
      throw new RuntimeException(
        s"WorldPop file not found: $inputPath"
      )
    }

    val tempDirectory = new File(tempDir)

    if (tempDirectory.exists()) {
      println()
      println("===== REMOVING OLD TEMPORARY DATA =====")

      def deleteRecursively(file: File): Unit = {
        if (file.isDirectory) {
          Option(file.listFiles()).getOrElse(Array.empty)
            .foreach(deleteRecursively)
        }

        file.delete()
      }

      deleteRecursively(tempDirectory)
    }

    tempDirectory.mkdirs()

    println()
    println("===== EXTRACTING WORLPOP RASTER USING GDAL =====")

    println("Streaming raster cells to temporary CSV files...")

    val command =
      Seq(
        "gdal_translate",
        "-of", "XYZ",
        inputPath,
        "/vsistdout/"
      )

    var fileIndex = 0
    var recordCount = 0L
    val recordsPerFile = 250000

    var writer: BufferedWriter = null

    def createWriter(): BufferedWriter = {

      if (writer != null) {
        writer.close()
      }

      val outputFile =
        new File(
          tempDirectory,
          f"worldpop_part_$fileIndex%05d.csv"
        )

      fileIndex += 1

      new BufferedWriter(
        new FileWriter(outputFile)
      )
    }

    writer = createWriter()

    val logger = ProcessLogger(
      (line: String) => {

        val parts =
          line.trim.split("\\s+")

        if (parts.length >= 3) {

          try {

            val longitude =
              parts(0).toDouble

            val latitude =
              parts(1).toDouble

            val population =
              parts(2).toDouble

            if (
              !java.lang.Double.isNaN(population) &&
              population != -99999.0 &&
              population >= 0.0
            ) {

              writer.write(
                s"$latitude,$longitude,$population\n"
              )

              recordCount += 1

              if (
                recordCount % recordsPerFile == 0
              ) {

                writer =
                  createWriter()

                println(
                  s"Extracted $recordCount valid cells..."
                )
              }
            }

          } catch {
            case _: NumberFormatException =>
          }
        }
      },
      (error: String) => {
        Console.err.println(error)
      }
    )

    val exitCode =
      Process(command).!(logger)

    if (writer != null) {
      writer.close()
    }

    if (exitCode != 0) {
      throw new RuntimeException(
        s"GDAL extraction failed with exit code: $exitCode"
      )
    }

    println()
    println("===== GDAL EXTRACTION COMPLETED =====")

    println(
      s"Valid population cells extracted: $recordCount"
    )

    println(
      s"Temporary files created: $fileIndex"
    )

    println()
    println("===== READING EXTRACTED DATA WITH SPARK =====")

    val rawDF =
      spark.read
        .option("header", "false")
        .option("inferSchema", "true")
        .csv(tempDir)
        .toDF(
          "latitude",
          "longitude",
          "population"
        )

    println()
    println("===== CLEANING POPULATION DATA =====")

    val cleanedDF =
      rawDF
        .filter(
          col("latitude").between(-90.0, 90.0) &&
          col("longitude").between(-180.0, 180.0) &&
          col("population").isNotNull &&
          col("population") >= 0.0
        )
        .dropDuplicates(
          "latitude",
          "longitude"
        )

    println()
    println("===== ADDING DISASTERPULSE FEATURES =====")

    val processedDF =
      cleanedDF
        .withColumn(
          "population_category",
          when(
            col("population") >= 10000.0,
            "very_high"
          )
            .when(
              col("population") >= 1000.0,
              "high"
            )
            .when(
              col("population") >= 100.0,
              "medium"
            )
            .when(
              col("population") > 0.0,
              "low"
            )
            .otherwise("zero")
        )
        .withColumn(
          "grid_lat",
          round(col("latitude"), 2)
        )
        .withColumn(
          "grid_lon",
          round(col("longitude"), 2)
        )

    println()
    println("===== PROCESSED SCHEMA =====")

    processedDF.printSchema()

    println()
    println("===== SAMPLE OUTPUT =====")

    processedDF
      .orderBy(desc("population"))
      .limit(10)
      .show(false)

    println()
    println("===== CALCULATING TOTAL VALID CELLS =====")

    val totalRecords =
      processedDF.count()

    println(
      s"TOTAL VALID POPULATION CELLS: $totalRecords"
    )

    println()
    println("===== WRITING PROCESSED DATA TO HDFS =====")

    processedDF
      .repartition(64)
      .write
      .mode("overwrite")
      .partitionBy("population_category")
      .parquet(outputPath)

    println()
    println("================================================")
    println("WORLDPOP FULL DATASET PREPROCESSING COMPLETED")
    println("================================================")

    println(s"Total Records: $totalRecords")
    println(s"Output: $outputPath")

    println()
    println("===== CLEANING TEMPORARY FILES =====")

    def deleteRecursively(file: File): Unit = {
      if (file.isDirectory) {
        Option(file.listFiles()).getOrElse(Array.empty)
          .foreach(deleteRecursively)
      }

      file.delete()
    }

    deleteRecursively(tempDirectory)

    spark.stop()
  }
}
