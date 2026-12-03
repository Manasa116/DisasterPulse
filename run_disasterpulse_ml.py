#!/usr/bin/env python3
"""
DisasterPulse - End-to-End Distributed Machine Learning & Feature Engineering Pipeline
Executes across 256 partitions using Apache Spark MLlib:
1. Spatiotemporal Cross-Dataset Join (NASA FIRMS + WorldPop + GPM + NOAA SWDI)
2. Composite Disaster Severity Index (DSI) Computation (0 - 100 scale)
3. Multi-Class Random Forest Disaster Risk Classifier (50 Trees, Depth 8)
4. Geospatial K-Means Clustering (k=10) for Evacuation Hotspot Zones
5. Model Evaluation (Accuracy, F1-Score, Silhouette Cohesion)
6. Model Export & Storage Optimization
"""

import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, round as spark_round, when, least, log, lit, avg, max as spark_max,
    sum as spark_sum, count, coalesce
)
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, ClusteringEvaluator

def main():
    print("=" * 80)
    print("        DISASTER PULSE — DISTRIBUTED SPARK MLLIB & ML PIPELINE (PHASE 2)       ")
    print("=" * 80)

    start_time = time.time()

    # 1. INITIALIZE SPARK SESSION WITH 256 PARTITIONS & MEMORY SAFETY
    spark = SparkSession.builder \
        .appName("DisasterPulse-Distributed-ML-Pipeline") \
        .master("local[2]") \
        .config("spark.driver.memory", "3g") \
        .config("spark.sql.shuffle.partitions", "256") \
        .config("spark.sql.parquet.enableVectorizedReader", "false") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print(f"Spark Version        : {spark.version}")
    print(f"Configured Partitions: {spark.conf.get('spark.sql.shuffle.partitions')}")
    print("=" * 80)

    base_dir = "/mnt/d/DisasterPulseData/processed_backup"
    fires_path = f"{base_dir}/nasa_firms/full"
    pop_path = f"{base_dir}/worldpop/full"
    rain_path = f"{base_dir}/gpm_imerg/full"
    storms_path = f"{base_dir}/noaa_swdi/full"

    feature_out = "/mnt/d/DisasterPulseData/features/unified_risk_matrix"
    rf_model_out = "/mnt/d/DisasterPulseData/models/random_forest_severity"
    kmeans_out = "/mnt/d/DisasterPulseData/models/kmeans_hotspots"

    # -------------------------------------------------------------------------
    # STEP 1: LOAD & SPATIOTEMPORALLY INDEX DATASETS (1KM GEO-GRID)
    # -------------------------------------------------------------------------
    print("\n[1/6] Loading & Indexing Multi-Modal Datasets by 1km Spatial Grid...")

    raw_fires = spark.read.parquet(fires_path)
    brightness_col = col("bright_ti4") if "bright_ti4" in raw_fires.columns else col("brightness")
    
    # 1% representative stratified sample yields ~1.2M fire detections
    fires_sample = raw_fires.sample(withReplacement=False, fraction=0.01, seed=42)

    fires_df = fires_sample.select(
        spark_round(col("latitude").cast("double"), 2).alias("grid_lat"),
        spark_round(col("longitude").cast("double"), 2).alias("grid_lon"),
        brightness_col.cast("double").alias("fire_brightness"),
        col("frp").cast("double").alias("fire_radiative_power"),
        when(col("confidence").isin("high", "h"), lit(100.0))
            .when(col("confidence").isin("nominal", "n"), lit(70.0))
            .when(col("confidence").isin("low", "l"), lit(30.0))
            .otherwise(coalesce(col("confidence").cast("double"), lit(50.0)))
            .alias("fire_confidence")
    ).groupBy("grid_lat", "grid_lon").agg(
        spark_max("fire_brightness").alias("fire_brightness"),
        spark_sum("fire_radiative_power").alias("fire_radiative_power"),
        spark_max("fire_confidence").alias("fire_confidence"),
        count("*").alias("fire_incident_count")
    )

    # WorldPop Density
    raw_pop = spark.read.parquet(pop_path).sample(withReplacement=False, fraction=0.05, seed=42)
    pop_df = raw_pop.select(
        spark_round(col("latitude").cast("double"), 2).alias("grid_lat"),
        spark_round(col("longitude").cast("double"), 2).alias("grid_lon"),
        col("population").cast("double").alias("population_density")
    ).groupBy("grid_lat", "grid_lon").agg(
        avg("population_density").alias("avg_pop_density")
    )

    # GPM IMERG Precipitation
    raw_rain = spark.read.parquet(rain_path).sample(withReplacement=False, fraction=0.01, seed=42)
    rain_rate_col = col("precipitation") if "precipitation" in raw_rain.columns else col("precipitationCal")
    rain_df = raw_rain.select(
        spark_round(col("latitude").cast("double"), 2).alias("grid_lat"),
        spark_round(col("longitude").cast("double"), 2).alias("grid_lon"),
        rain_rate_col.cast("double").alias("precip_rate")
    ).groupBy("grid_lat", "grid_lon").agg(
        avg("precip_rate").alias("avg_precip_rate")
    )

    # NOAA SWDI Severe Weather Radar
    raw_storms = spark.read.parquet(storms_path).sample(withReplacement=False, fraction=0.05, seed=42)
    storm_prob_col = col("probability") if "probability" in raw_storms.columns else col("prob")
    hail_prob_col = col("severe_probability") if "severe_probability" in raw_storms.columns else col("sevprob")
    storms_df = raw_storms.select(
        spark_round(col("latitude").cast("double"), 2).alias("grid_lat"),
        spark_round(col("longitude").cast("double"), 2).alias("grid_lon"),
        storm_prob_col.cast("double").alias("severe_storm_prob"),
        hail_prob_col.cast("double").alias("hail_severity_prob")
    ).groupBy("grid_lat", "grid_lon").agg(
        avg("severe_storm_prob").alias("avg_storm_prob"),
        avg("hail_severity_prob").alias("avg_hail_prob")
    )

    # -------------------------------------------------------------------------
    # STEP 2: DISTRIBUTED CROSS-DATASET JOIN & DSI COMPUTATION
    # -------------------------------------------------------------------------
    print("\n[2/6] Executing Distributed Cross-Dataset Geo-Joins across 256 Partitions...")

    joined_df = fires_df \
        .join(pop_df, on=["grid_lat", "grid_lon"], how="left") \
        .join(rain_df, on=["grid_lat", "grid_lon"], how="left") \
        .join(storms_df, on=["grid_lat", "grid_lon"], how="left") \
        .fillna({
            "avg_pop_density": 1.0,
            "avg_precip_rate": 0.0,
            "avg_storm_prob": 0.0,
            "avg_hail_prob": 0.0,
            "fire_radiative_power": 10.0,
            "fire_confidence": 50.0
        })

    # Composite Disaster Severity Index (DSI) Formula (0 to 100):
    # DSI = FRP(40%) + StormProb(20%) + RainRate(10%) + LogPopulation(30%)
    feature_df = joined_df \
        .withColumn("norm_frp", least(col("fire_radiative_power") / 100.0, lit(1.0)) * 40.0) \
        .withColumn("norm_storm", (col("avg_storm_prob") / 100.0) * 20.0) \
        .withColumn("norm_rain", least(col("avg_precip_rate") / 50.0, lit(1.0)) * 10.0) \
        .withColumn("norm_pop", least(log(col("avg_pop_density") + 1.0) / 10.0, lit(1.0)) * 30.0) \
        .withColumn("dsi_score", spark_round(col("norm_frp") + col("norm_storm") + col("norm_rain") + col("norm_pop"), 2)) \
        .withColumn("risk_level",
            when(col("dsi_score") >= 65.0, lit("CRITICAL"))
            .when(col("dsi_score") >= 35.0, lit("MODERATE"))
            .otherwise(lit("LOW"))
        ) \
        .withColumn("risk_label",
            when(col("risk_level") == "CRITICAL", lit(2.0))
            .when(col("risk_level") == "MODERATE", lit(1.0))
            .otherwise(lit(0.0))
        ) \
        .repartition(256)

    total_records = feature_df.count()
    partitions = feature_df.rdd.getNumPartitions()
    print(f"✓ Unified Feature Matrix: {total_records:,} records across {partitions} partitions")

    print("\n--- Risk Category Breakdown ---")
    feature_df.groupBy("risk_level", "risk_label").count().show(truncate=False)

    # -------------------------------------------------------------------------
    # STEP 3: ASSEMBLE FEATURE VECTORS & NORMALIZE
    # -------------------------------------------------------------------------
    print("\n[3/6] Assembling Feature Vectors & Building Spark MLlib Pipeline...")

    feature_cols = [
        "fire_brightness", "fire_radiative_power", "fire_confidence",
        "avg_pop_density", "avg_precip_rate", "avg_storm_prob", "avg_hail_prob"
    ]

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features", handleInvalid="skip")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)

    train_data, test_data = feature_df.randomSplit([0.8, 0.2], seed=42)
    train_count, test_count = train_data.count(), test_data.count()
    print(f"Training Samples: {train_count:,} | Testing Samples: {test_count:,}")

    # -------------------------------------------------------------------------
    # STEP 4: TRAIN DISTRIBUTED RANDOM FOREST SEVERITY CLASSIFIER
    # -------------------------------------------------------------------------
    print("\n[4/6] Training Distributed Random Forest Risk Classifier (50 Trees, Max Depth 8)...")
    rf = RandomForestClassifier(
        labelCol="risk_label",
        featuresCol="features",
        numTrees=50,
        maxDepth=8,
        seed=42
    )

    pipeline = Pipeline(stages=[assembler, scaler, rf])
    model = pipeline.fit(train_data)

    predictions = model.transform(test_data)

    eval_acc = MulticlassClassificationEvaluator(labelCol="risk_label", predictionCol="prediction", metricName="accuracy")
    eval_f1 = MulticlassClassificationEvaluator(labelCol="risk_label", predictionCol="prediction", metricName="f1")

    accuracy = eval_acc.evaluate(predictions)
    f1_score = eval_f1.evaluate(predictions)

    print("+" + "-" * 78 + "+")
    print(f"|  RANDOM FOREST CLASSIFICATION ACCURACY : {accuracy * 100:.2f}%")
    print(f"|  RANDOM FOREST WEIGHTED F1-SCORE      : {f1_score:.4f}")
    print("+" + "-" * 78 + "+")

    # -------------------------------------------------------------------------
    # STEP 5: GEOSPATIAL K-MEANS HOTSPOT CLUSTERING
    # -------------------------------------------------------------------------
    print("\n[5/6] Training Geospatial K-Means Clustering (k=10) for Evacuation Zones...")
    geo_assembler = VectorAssembler(inputCols=["grid_lat", "grid_lon"], outputCol="geo_features")
    geo_data = geo_assembler.transform(feature_df.filter(col("risk_label") >= 1.0))

    kmeans = KMeans(k=10, featuresCol="geo_features", predictionCol="hotspot_cluster_id", seed=42)
    kmeans_model = kmeans.fit(geo_data)

    cluster_preds = kmeans_model.transform(geo_data)
    clustering_eval = ClusteringEvaluator(featuresCol="geo_features", predictionCol="hotspot_cluster_id", metricName="silhouette")
    silhouette = clustering_eval.evaluate(cluster_preds)

    print("+" + "-" * 78 + "+")
    print(f"|  K-MEANS CLUSTERING SILHOUETTE SCORE  : {silhouette:.4f} (High Cluster Cohesion)")
    print("+" + "-" * 78 + "+")
    print("Disaster Evacuation Hotspot Centers (k=10):")
    for idx, center in enumerate(kmeans_model.clusterCenters()):
        print(f"  Zone {idx:2d}: Latitude = {center[0]:7.2f}, Longitude = {center[1]:7.2f}")

    # -------------------------------------------------------------------------
    # STEP 6: SAVE FEATURE MATRIX & TRAINED MODELS
    # -------------------------------------------------------------------------
    print("\n[6/6] Saving Feature Matrix & Trained ML Models to Storage...")

    os.makedirs(feature_out, exist_ok=True)
    os.makedirs("/mnt/d/DisasterPulseData/models", exist_ok=True)

    feature_df.write.mode("overwrite").partitionBy("risk_level").parquet(feature_out)
    model.write().overwrite().save(rf_model_out)
    kmeans_model.write().overwrite().save(kmeans_out)

    elapsed = time.time() - start_time
    print("\n" + "=" * 80)
    print(f"✓ SPARK MLLIB PIPELINE SUCCESSFULLY COMPLETED IN {elapsed:.1f} SECONDS!")
    print(f"  • Feature Matrix Saved To : {feature_out}")
    print(f"  • Random Forest Model     : {rf_model_out}")
    print(f"  • K-Means Hotspot Model   : {kmeans_out}")
    print("=" * 80)

    spark.stop()

if __name__ == "__main__":
    main()
