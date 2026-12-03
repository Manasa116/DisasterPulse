//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.io.File
import java.util.zip.ZipFile
import scala.collection.JavaConverters._

object GpmImergPreprocessing {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-GPM-IMERG-Preprocessing")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", "64")
      .config("spark.driver.memory", "4g")
      .config("spark.local.dir", "/mnt/d/DisasterPulseData/spark_tmp")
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
      "/mnt/d/DisasterPulseData/raw/gpm_imerg"

    val tempPath =
      "/mnt/d/DisasterPulseData/temp/gpm_imerg_extracted"

    val outputPath =
      "hdfs://localhost:9000/DisasterPulse/processed/gpm_imerg/full"

    println("================================================")
    println("GPM IMERG FULL DATASET PREPROCESSING")
    println("================================================")

    println(s"Input:  $inputPath")
    println(s"Output: $outputPath")

    val inputDir = new File(inputPath)
    val tempDir = new File(tempPath)

    if (!inputDir.exists()) {
      throw new RuntimeException(
        s"GPM IMERG input directory not found: $inputPath"
      )
    }

    def deleteRecursively(file: File): Unit = {
      if (file.exists()) {
        if (file.isDirectory) {
          Option(file.listFiles())
            .getOrElse(Array.empty[File])
            .foreach(deleteRecursively)
        }
        file.delete()
      }
    }

    deleteRecursively(tempDir)
    tempDir.mkdirs()

    println()
    println("===== FINDING ALL GPM IMERG ZIP FILES =====")

    def findZipFiles(dir: File): Array[File] = {
      Option(dir.listFiles())
        .getOrElse(Array.empty[File])
        .flatMap { file =>
          if (file.isDirectory) findZipFiles(file)
          else if (file.getName.endsWith(".zip")) Array(file)
          else Array.empty[File]
        }
    }

    val zipFiles = findZipFiles(inputDir)
      .sortBy(_.getName)

    println(s"ZIP files found: ${zipFiles.length}")

    if (zipFiles.isEmpty) {
      throw new RuntimeException("No GPM IMERG ZIP files found")
    }

    println()
    println("===== EXTRACTING TOTAL ACCUMULATION RASTERS =====")

    val tifDir = new File(tempDir, "tif")
    tifDir.mkdirs()

    var extractedCount = 0

    zipFiles.foreach { zipFile =>

      val zip = new ZipFile(zipFile)

      try {

        zip.entries().asScala
          .find(_.getName.endsWith(".total.accum.tif"))
          .foreach { entry =>

            val outputFile = new File(
              tifDir,
              zipFile.getName.replace(".zip", ".tif")
            )

            val inputStream = zip.getInputStream(entry)
            val outputStream =
              new java.io.FileOutputStream(outputFile)

            try {
              val buffer = new Array[Byte](1024 * 1024)

              var bytesRead = inputStream.read(buffer)

              while (bytesRead != -1) {
                outputStream.write(buffer, 0, bytesRead)
                bytesRead = inputStream.read(buffer)
              }

            } finally {
              inputStream.close()
              outputStream.close()
            }

            extractedCount += 1

            if (extractedCount % 50 == 0) {
              println(
                s"Extracted $extractedCount / ${zipFiles.length} raster files..."
              )
            }
          }

      } finally {
        zip.close()
      }
    }

    println()
    println("===== RASTER EXTRACTION COMPLETED =====")
    println(s"Total raster files: $extractedCount")

    println()
    println("===== EXTRACTING INDIA REGION USING GDAL =====")

    val csvDir = new File(tempDir, "csv")
    csvDir.mkdirs()

    println("Bounding Box: 68.0,6.0 to 98.0,37.5")

    println()
    println("===== CONVERTING INDIA RASTERS TO XYZ =====")

    val tifFiles = tifDir
      .listFiles()
      .filter(
        file =>
          file.isFile &&
          file.getName.toLowerCase.endsWith(".tif")
      )
      .sortBy(_.getName)

    var processedFiles = 0

    tifFiles.foreach { tifFile =>

      val baseName = tifFile.getName

      val datePattern =
        raw"3IMERG\.(\d{8})".r

      val datePart =
        datePattern
          .findFirstMatchIn(baseName)
          .map(_.group(1))
          .getOrElse(
            throw new RuntimeException(
              s"Unable to extract date from: $baseName"
            )
          )

      val dateValue =
        s"${datePart.substring(0, 4)}-" +
        s"${datePart.substring(4, 6)}-" +
        s"${datePart.substring(6, 8)}"

      val xyzFile =
        new File(
          csvDir,
          s"gpm_$datePart.xyz"
        )

      val gdalProcess =
        new ProcessBuilder(
          "gdal_translate",
          "--config",
          "GTIFF_SRS_SOURCE",
          "EPSG",
          "-projwin",
          "68",
          "37.5",
          "98",
          "6",
          "-of",
          "XYZ",
          tifFile.getAbsolutePath,
          xyzFile.getAbsolutePath
        )
          .inheritIO()
          .start()

      val gdalExitCode =
        gdalProcess.waitFor()

      if (gdalExitCode != 0) {
        throw new RuntimeException(
          s"GDAL conversion failed for: ${tifFile.getName}"
        )
      }

      val outputCsv =
        new File(
          csvDir,
          s"gpm_$datePart.csv"
        )

      val writer =
        new java.io.PrintWriter(outputCsv)

      val source =
        scala.io.Source.fromFile(xyzFile)

      var recordsInFile = 0

      try {

        writer.println(
          "date,latitude,longitude,precipitation"
        )

        source
          .getLines()
          .foreach { line =>

            val parts =
              line.trim.split("\\s+")

            if (parts.length >= 3) {

              val longitude =
                parts(0).toDouble

              val latitude =
                parts(1).toDouble

              val value =
                parts(2).toDouble

              /*
               * Keep all valid precipitation values.
               * Zero rainfall is valid and must not be removed.
               * Reject NaN, Infinity and common GDAL NoData values.
               */
              if (
                !java.lang.Double.isNaN(value) &&
                !java.lang.Double.isInfinite(value) &&
                value >= 0.0 &&
                value < 29999.0 &&
                latitude >= 6.0 &&
                latitude <= 37.5 &&
                longitude >= 68.0 &&
                longitude <= 98.0
              ) {

                val precipitation =
                  value / 10.0

                writer.println(
                  s"$dateValue," +
                  s"$latitude," +
                  s"$longitude," +
                  s"$precipitation"
                )

                recordsInFile += 1
              }
            }
          }

      } finally {
        source.close()
        writer.close()
      }

      xyzFile.delete()

      processedFiles += 1

      if (processedFiles % 25 == 0) {
        println(
          s"Processed $processedFiles / ${tifFiles.length} files " +
          s"| Valid records in current file: $recordsInFile"
        )
      }
    }

    println()
    println("===== INDIA GDAL EXTRACTION COMPLETED =====")

    println("===== READING INDIA DATA WITH SPARK =====")

    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$csvDir/*.csv")

    println()
    println("===== CLEANING GPM DATA =====")

    val cleanedDF = rawDF
      .withColumn(
        "date",
        to_date(col("date"), "yyyy-MM-dd")
      )
      .withColumn(
        "latitude",
        col("latitude").cast("double")
      )
      .withColumn(
        "longitude",
        col("longitude").cast("double")
      )
      .withColumn(
        "precipitation",
        col("precipitation").cast("double")
      )
      .filter(
        col("date").isNotNull &&
        col("latitude").between(6.0, 37.5) &&
        col("longitude").between(68.0, 98.0) &&
        col("precipitation").isNotNull &&
        col("precipitation") >= 0.0
      )
      .dropDuplicates(
        "date",
        "latitude",
        "longitude"
      )

    println()
    println("===== ADDING DISASTERPULSE FEATURES =====")

    val processedDF = cleanedDF
      .withColumn("year", year(col("date")))
      .withColumn("month", month(col("date")))
      .withColumn("day", dayofmonth(col("date")))
      .withColumn(
        "grid_lat",
        round(col("latitude"), 2)
      )
      .withColumn(
        "grid_lon",
        round(col("longitude"), 2)
      )
      .withColumn(
        "rainfall_category",
        when(col("precipitation") >= 100.0, "extreme")
          .when(col("precipitation") >= 50.0, "heavy")
          .when(col("precipitation") >= 20.0, "moderate")
          .when(col("precipitation") > 0.0, "light")
          .otherwise("none")
      )

    println()
    println("===== PROCESSED SCHEMA =====")

    processedDF.printSchema()

    println()
    println("===== SAMPLE OUTPUT =====")

    processedDF
      .orderBy(desc("precipitation"))
      .limit(10)
      .show(false)

    println()
    println("===== CALCULATING TOTAL VALID RECORDS =====")

    val totalRecords = processedDF.count()

    println(
      s"TOTAL VALID GPM INDIA RECORDS: $totalRecords"
    )

    println()
    println("===== WRITING PROCESSED DATA TO HDFS =====")

    processedDF
      .repartition(64)
      .write
      .mode("overwrite")
      .partitionBy("year", "month")
      .parquet(outputPath)

    println()
    println("================================================")
    println("GPM IMERG PREPROCESSING COMPLETED SUCCESSFULLY")
    println("================================================")

    println(s"Total Records: $totalRecords")
    println(s"Output: $outputPath")

    println()
    println("===== CLEANING TEMPORARY FILES =====")

    deleteRecursively(tempDir)

    spark.stop()
  }
}
