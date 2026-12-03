//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"


import org.apache.spark.sql.SparkSession

object InspectProcessed extends App {

  val spark = SparkSession.builder()
    .appName("InspectProcessedDatasets")
    .master("local[*]")
    .getOrCreate()

  spark.sparkContext.setLogLevel("ERROR")

  val datasets = Seq(
    ("NASA FIRMS", "hdfs://localhost:9000/DisasterPulse/processed/nasa_firms/full"),
    ("GDELT Events", "hdfs://localhost:9000/DisasterPulse/processed/gdelt/events"),
    ("GPM IMERG", "hdfs://localhost:9000/DisasterPulse/processed/gpm_imerg/full"),
    ("NOAA SWDI", "hdfs://localhost:9000/DisasterPulse/processed/noaa_swdi/full"),
    ("CrisisMMD", "hdfs://localhost:9000/DisasterPulse/processed/crisismmd/full"),
    ("WorldPop", "hdfs://localhost:9000/DisasterPulse/processed/worldpop/full")
  )

  datasets.foreach { case (name, path) =>
    println()
    println("=" * 100)
    println(s"DATASET: $name")
    println(s"PATH: $path")
    println("=" * 100)

    try {
      val df = spark.read.parquet(path)

      println("\nSCHEMA:")
      df.printSchema()

      println("\nTOTAL RECORDS:")
      println(df.count())

      println("\nSAMPLE ROWS:")
      df.show(5, truncate = 80)

    } catch {
      case e: Exception =>
        println(s"ERROR: ${e.getMessage}")
    }
  }

  spark.stop()
}
