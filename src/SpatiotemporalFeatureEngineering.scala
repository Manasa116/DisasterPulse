//> using scala "2.12.18"
//> using dep "org.apache.spark:spark-sql_2.12:3.5.1"
//> using dep "org.apache.spark:spark-mllib_2.12:3.5.1"
//> using javaOpt "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.lang=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.io=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.net=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.nio=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.util=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED"
//> using javaOpt "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"

package disasterpulse.features

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.io.File

object SpatiotemporalFeatureEngineering {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-Spatiotemporal-Feature-Engineering")
      .master("local[4]")
      .config("spark.driver.memory", "4g")
      .config("spark.sql.shuffle.partitions", "256")
      .config("spark.sql.parquet.enableVectorizedReader", "false")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println("================================================================================")
    println("      DISASTER PULSE - DISTRIBUTED SPATIOTEMPORAL FEATURE ENGINEERING          ")
    println("================================================================================")
    println(s"Spark Version        : ${spark.version}")
    println(s"Configured Partitions: ${spark.conf.get("spark.sql.shuffle.partitions")}")
    println(s"Spark Web UI         : http://localhost:4040")
    println("================================================================================")

    val localBase = "/mnt/d/DisasterPulseData/processed_backup"
    val useLocal = new File(localBase).exists()

    val (firesPath, stormsPath, rainPath, popPath, outputPath) = if (useLocal) {
      println(s"Using High-Speed Storage Path: $localBase")
      (
        s"$localBase/nasa_firms/full",
        s"$localBase/noaa_swdi/full",
        s"$localBase/gpm_imerg/full",
        s"$localBase/worldpop/full",
        "/mnt/d/DisasterPulseData/features/unified_risk_matrix"
      )
    } else {
      val hdfsBase = "hdfs://localhost:9000/DisasterPulse"
      println(s"Using HDFS Storage Path: $hdfsBase")
      (
        s"$hdfsBase/processed/nasa_firms/full",
        s"$hdfsBase/processed/noaa_swdi/full",
        s"$hdfsBase/processed/gpm_imerg/full",
        s"$hdfsBase/processed/worldpop/full",
        s"$hdfsBase/features/unified_risk_matrix"
      )
    }

    // 1. LOAD & AGGREGATE PROCESSED DATASETS BY SPATIAL GRID
    println("[1/5] Loading and Aggregating Hazard Datasets by 1km Spatial Grid...")

    val rawFires = spark.read.parquet(firesPath)
    val fireBrightnessCol = if (rawFires.columns.contains("bright_ti4")) col("bright_ti4")
      else if (rawFires.columns.contains("brightness")) col("brightness")
      else lit(300.0)

    val fireConfidenceCol = if (rawFires.columns.contains("confidence")) {
      when(col("confidence") === "nominal" || col("confidence") === "n", lit(70.0))
        .when(col("confidence") === "high" || col("confidence") === "h", lit(100.0))
        .when(col("confidence") === "low" || col("confidence") === "l", lit(30.0))
        .otherwise(coalesce(col("confidence").cast(DoubleType), lit(50.0)))
    } else lit(50.0)

    val firesDF = rawFires
      .select(
        round(col("latitude").cast(DoubleType), 2).as("grid_lat"),
        round(col("longitude").cast(DoubleType), 2).as("grid_lon"),
        fireBrightnessCol.cast(DoubleType).as("brightness_val"),
        col("frp").cast(DoubleType).as("frp_val"),
        fireConfidenceCol.cast(DoubleType).as("conf_val")
      )
      .groupBy("grid_lat", "grid_lon")
      .agg(
        max("brightness_val").as("fire_brightness"),
        sum("frp_val").as("fire_radiative_power"),
        max("conf_val").as("fire_confidence"),
        count("*").as("fire_incident_count")
      )

    val rawPop = spark.read.parquet(popPath)
    val worldPopDF = (if (rawPop.columns.contains("grid_lat") && rawPop.columns.contains("grid_lon")) {
      rawPop.select(
        col("grid_lat").cast(DoubleType),
        col("grid_lon").cast(DoubleType),
        col("population").cast(DoubleType).as("population_density")
      )
    } else {
      rawPop.select(
        round(col("latitude").cast(DoubleType), 2).as("grid_lat"),
        round(col("longitude").cast(DoubleType), 2).as("grid_lon"),
        col("population").cast(DoubleType).as("population_density")
      )
    }).groupBy("grid_lat", "grid_lon")
      .agg(avg("population_density").as("avg_pop_density"))

    val rawRain = spark.read.parquet(rainPath)
    val rainRateCol = if (rawRain.columns.contains("precipitation")) col("precipitation")
      else if (rawRain.columns.contains("precipitationCal")) col("precipitationCal")
      else lit(0.0)

    val rainDF = (if (rawRain.columns.contains("grid_lat") && rawRain.columns.contains("grid_lon")) {
      rawRain.select(
        col("grid_lat").cast(DoubleType),
        col("grid_lon").cast(DoubleType),
        rainRateCol.cast(DoubleType).as("precip_rate")
      )
    } else {
      rawRain.select(
        round(col("latitude").cast(DoubleType), 2).as("grid_lat"),
        round(col("longitude").cast(DoubleType), 2).as("grid_lon"),
        rainRateCol.cast(DoubleType).as("precip_rate")
      )
    }).groupBy("grid_lat", "grid_lon")
      .agg(avg("precip_rate").as("avg_precip_rate"))

    val rawStorms = spark.read.parquet(stormsPath)
    val stormProbCol = if (rawStorms.columns.contains("probability")) col("probability")
      else if (rawStorms.columns.contains("prob")) col("prob")
      else lit(0.0)

    val hailProbCol = if (rawStorms.columns.contains("severe_probability")) col("severe_probability")
      else if (rawStorms.columns.contains("sevprob")) col("sevprob")
      else lit(0.0)

    val stormsDF = rawStorms
      .select(
        round(col("latitude").cast(DoubleType), 2).as("grid_lat"),
        round(col("longitude").cast(DoubleType), 2).as("grid_lon"),
        stormProbCol.cast(DoubleType).as("severe_storm_prob"),
        hailProbCol.cast(DoubleType).as("hail_severity_prob")
      )
      .groupBy("grid_lat", "grid_lon")
      .agg(
        avg("severe_storm_prob").as("avg_storm_prob"),
        avg("hail_severity_prob").as("avg_hail_prob")
      )

    // 2. BROADCAST OPTIMIZED SPATIOTEMPORAL GEO-JOIN
    println("[2/5] Executing Distributed Spatiotemporal Joins across 256 Partitions...")

    val joinedDF = firesDF
      .join(broadcast(worldPopDF), Seq("grid_lat", "grid_lon"), "left")
      .join(broadcast(rainDF), Seq("grid_lat", "grid_lon"), "left")
      .join(broadcast(stormsDF), Seq("grid_lat", "grid_lon"), "left")
      .na.fill(Map(
        "avg_pop_density" -> 1.0,
        "avg_precip_rate" -> 0.0,
        "avg_storm_prob" -> 0.0,
        "avg_hail_prob" -> 0.0,
        "fire_radiative_power" -> 10.0,
        "fire_confidence" -> 50.0
      ))

    // 3. COMPOSITE DISASTER SEVERITY INDEX (DSI) CALCULATION
    println("[3/5] Computing Composite Disaster Severity Index (DSI) and Risk Labels...")

    val featureDF = joinedDF
      .withColumn("norm_frp", least(col("fire_radiative_power") / 100.0, lit(1.0)) * 40.0)
      .withColumn("norm_storm", (col("avg_storm_prob") / 100.0) * 20.0)
      .withColumn("norm_rain", least(col("avg_precip_rate") / 50.0, lit(1.0)) * 10.0)
      .withColumn("norm_pop", least(log(col("avg_pop_density") + 1.0) / 10.0, lit(1.0)) * 30.0)
      .withColumn("dsi_score", round(col("norm_frp") + col("norm_storm") + col("norm_rain") + col("norm_pop"), 2))
      .withColumn("risk_level",
        when(col("dsi_score") >= 65.0, lit("CRITICAL"))
          .when(col("dsi_score") >= 35.0, lit("MODERATE"))
          .otherwise(lit("LOW"))
      )
      .withColumn("risk_label",
        when(col("risk_level") === "CRITICAL", lit(2.0))
          .when(col("risk_level") === "MODERATE", lit(1.0))
          .otherwise(lit(0.0))
      )
      .repartition(256)

    // 4. METRICS & SUMMARY AUDIT
    println("[4/5] Auditing Feature Engineering Results...")
    println(s"Total Partitions in Feature DataFrame: ${featureDF.rdd.getNumPartitions}")
    
    println("--- Sample Engineered Feature Records ---")
    featureDF.select(
      "grid_lat", "grid_lon", "fire_radiative_power", "avg_pop_density", 
      "avg_storm_prob", "dsi_score", "risk_level"
    ).show(10, truncate = false)

    println("--- Class Distribution by Risk Level ---")
    featureDF.groupBy("risk_level", "risk_label").count().show(truncate = false)

    // 5. WRITE FEATURE MATRIX TO PARQUET
    println(s"[5/5] Writing Unified Feature Matrix to: $outputPath ...")
    
    featureDF.write
      .mode("overwrite")
      .partitionBy("risk_level")
      .parquet(outputPath)

    println("================================================================================")
    println("SUCCESS: SPATIOTEMPORAL FEATURE MATRIX CREATED AND SAVED!")
    println("================================================================================")

    spark.stop()
  }
}
