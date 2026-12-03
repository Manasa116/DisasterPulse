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

package disasterpulse.ml

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{VectorAssembler, StandardScaler}
import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.ml.clustering.KMeans
import org.apache.spark.ml.evaluation.{MulticlassClassificationEvaluator, ClusteringEvaluator}
import java.io.File

object DisasterMLPipeline {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DisasterPulse-Distributed-ML-Pipeline")
      .master("local[4]")
      .config("spark.driver.memory", "4g")
      .config("spark.sql.shuffle.partitions", "256")
      .config("spark.sql.parquet.enableVectorizedReader", "false")
      .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.hadoopConfiguration.set("dfs.client.use.datanode.hostname", "true")
    import spark.implicits._

    println("================================================================================")
    println("           DISASTER PULSE - DISTRIBUTED SPARK MLLIB PIPELINE                   ")
    println("================================================================================")
    println(s"Spark Version        : ${spark.version}")
    println(s"Configured Partitions: ${spark.conf.get("spark.sql.shuffle.partitions")}")
    println(s"Spark Web UI         : http://localhost:4040")
    println("================================================================================")

    val localFeature = "/mnt/d/DisasterPulseData/features/unified_risk_matrix"
    val useLocal = new File(localFeature).exists()

    val (featurePath, modelSavePath, kmeansSavePath) = if (useLocal) {
      (
        localFeature,
        "/mnt/d/DisasterPulseData/models/random_forest_severity",
        "/mnt/d/DisasterPulseData/models/kmeans_hotspots"
      )
    } else {
      val hdfsBase = "hdfs://localhost:9000/DisasterPulse"
      (
        s"$hdfsBase/features/unified_risk_matrix",
        s"$hdfsBase/models/random_forest_severity",
        s"$hdfsBase/models/kmeans_hotspots"
      )
    }

    // 1. LOAD FEATURE MATRIX
    println(s"[1/6] Loading Unified Feature Matrix from: $featurePath ...")
    val rawData = spark.read.parquet(featurePath)
    val data = rawData.na.drop()

    println(s"Loaded records across ${data.rdd.getNumPartitions} partitions.")

    // 2. FEATURE ENGINEERING & VECTOR ASSEMBLY
    println("[2/6] Building Feature Vector Pipeline (VectorAssembler + StandardScaler)...")
    val featureCols = Array(
      "fire_brightness", "fire_radiative_power", "fire_confidence",
      "avg_pop_density", "avg_precip_rate", "avg_storm_prob", "avg_hail_prob"
    )

    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("raw_features")
      .setHandleInvalid("skip")

    val scaler = new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithStd(true)
      .setWithMean(true)

    val Array(trainData, testData) = data.randomSplit(Array(0.8, 0.2), seed = 42)

    // 3. MODEL 1: DISTRIBUTED RANDOM FOREST SEVERITY CLASSIFIER
    println("[3/6] Training Distributed Multi-Class Random Forest Classifier...")
    val rf = new RandomForestClassifier()
      .setLabelCol("risk_label")
      .setFeaturesCol("features")
      .setNumTrees(50)
      .setMaxDepth(8)
      .setSeed(42)

    val pipeline = new Pipeline().setStages(Array(assembler, scaler, rf))
    val model = pipeline.fit(trainData)

    // Evaluate Classifier
    val predictions = model.transform(testData)
    val evaluatorAcc = new MulticlassClassificationEvaluator()
      .setLabelCol("risk_label")
      .setPredictionCol("prediction")
      .setMetricName("accuracy")

    val evaluatorF1 = new MulticlassClassificationEvaluator()
      .setLabelCol("risk_label")
      .setPredictionCol("prediction")
      .setMetricName("f1")

    val accuracy = evaluatorAcc.evaluate(predictions)
    val f1Score = evaluatorF1.evaluate(predictions)

    println("--------------------------------------------------------------------------------")
    println(f"-> CLASSIFIER TEST ACCURACY : ${accuracy * 100}%.2f%%")
    println(f"-> CLASSIFIER TEST F1-SCORE : ${f1Score}%.4f")
    println("--------------------------------------------------------------------------------")

    // 4. MODEL 2: GEOSPATIAL K-MEANS HOTSPOT CLUSTERER
    println("[4/6] Training Distributed Geospatial K-Means Hotspot Clusterer...")
    val geoAssembler = new VectorAssembler()
      .setInputCols(Array("grid_lat", "grid_lon"))
      .setOutputCol("geo_features")

    val geoData = geoAssembler.transform(data.filter(col("risk_label") >= 1.0))
    val kmeans = new KMeans()
      .setK(10)
      .setFeaturesCol("geo_features")
      .setPredictionCol("hotspot_cluster_id")
      .setSeed(42)

    val kmeansModel = kmeans.fit(geoData)
    val clusterPredictions = kmeansModel.transform(geoData)

    val clusteringEvaluator = new ClusteringEvaluator()
      .setFeaturesCol("geo_features")
      .setPredictionCol("hotspot_cluster_id")
      .setMetricName("silhouette")

    val silhouette = clusteringEvaluator.evaluate(clusterPredictions)
    println("--------------------------------------------------------------------------------")
    println(f"-> K-MEANS SILHOUETTE SCORE (Cluster Cohesion): ${silhouette}%.4f")
    println(s"-> Identified Disaster Cluster Centers (k=10):")
    kmeansModel.clusterCenters.zipWithIndex.foreach { case (center, idx) =>
      println(f"    Zone $idx%2d: Latitude = ${center(0)}%7.2f, Longitude = ${center(1)}%7.2f")
    }
    println("--------------------------------------------------------------------------------")

    // 5. SAMPLE PREDICTIONS
    println("[5/6] Sample ML Inference Predictions with Hotspot Zones:")
    predictions.select(
      "grid_lat", "grid_lon", "fire_radiative_power", "avg_pop_density",
      "dsi_score", "risk_level", "prediction"
    ).show(10, truncate = false)

    // 6. SAVE TRAINED PIPELINE MODELS
    println(s"[6/6] Saving Trained ML Pipeline Models to: $modelSavePath ...")
    model.write.overwrite().save(modelSavePath)
    kmeansModel.write.overwrite().save(kmeansSavePath)

    println("================================================================================")
    println(s"SUCCESS: RANDOM FOREST MODEL SAVED TO: $modelSavePath")
    println(s"SUCCESS: K-MEANS HOTSPOT MODEL SAVED TO: $kmeansSavePath")
    println("================================================================================")

    spark.stop()
  }
}
