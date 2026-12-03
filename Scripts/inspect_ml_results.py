#!/usr/bin/env python3
"""
DisasterPulse - ML Pipeline & Feature Matrix Auditor
Reads the engineered feature matrix from HDFS and prints live metrics.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, max, min, round

def main():
    spark = SparkSession.builder \
        .appName("DisasterPulse-AuditMLResults") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "256") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    feature_path = "hdfs://localhost:9000/DisasterPulse/features/unified_risk_matrix"
    print("=" * 80)
    print("      DISASTER PULSE — SPARK MLLIB & FEATURE MATRIX AUDIT")
    print("=" * 80)
    print(f"Reading from HDFS: {feature_path}")

    try:
        df = spark.read.parquet(feature_path)
        total_rows = df.count()
        partitions = df.rdd.getNumPartitions()

        print(f"\n✓ Successfully Loaded: {total_rows:,} Engineered Feature Records")
        print(f"✓ Total Partitions    : {partitions} (Configured: 256)")

        print("\n--- Schema ---")
        df.printSchema()

        print("\n--- Risk Category Breakdown ---")
        df.groupBy("risk_level", "risk_label") \
          .agg(count("*").alias("count"), avg("dsi_score").alias("avg_dsi")) \
          .orderBy("risk_label") \
          .show(truncate=False)

        print("\n--- Sample High-Risk Disaster Events ---")
        df.filter(col("risk_level") == "CRITICAL") \
          .select("grid_lat", "grid_lon", "fire_radiative_power", "avg_pop_density", "avg_storm_prob", "dsi_score", "risk_level") \
          .show(10, truncate=False)

    except Exception as e:
        print(f"\n[NOTE] HDFS feature path not found or cluster offline: {e}")
        print("To generate the feature matrix, run:")
        print("  scala-cli run src/main/scala/SpatiotemporalFeatureEngineering.scala")

    spark.stop()

if __name__ == "__main__":
    main()
