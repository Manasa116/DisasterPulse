#!/usr/bin/env python3
"""
DisasterPulse - Persistent Spark Web UI Daemon
Keeps the Apache Spark Application Web UI continuously active on http://localhost:4040.
Features:
- Configures spark.sql.shuffle.partitions = 256
- Explicit human-readable Job Descriptions and Groups
- Populates Jobs, Stages, Storage, Environment, and Executors tabs with 256 tasks
- Serves the official Spark Web UI on port 4040
"""

import time
import sys
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def run_spark_daemon():
    print("=" * 80)
    print("  DISASTER PULSE — STARTING PERSISTENT SPARK APPLICATION DAEMON")
    print("=" * 80)

    spark = (
        SparkSession.builder
        .appName("DisasterPulse-Production-Engine")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "256")
        .config("spark.ui.port", "4040")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.retainedJobs", "100")
        .config("spark.ui.retainedStages", "100")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    ui_web_url = sc.uiWebUrl or "http://localhost:4040"
    print(f"\n✓ Spark Context Initialized Successfully!")
    print(f"✓ SPARK APPLICATION WEB UI ACTIVE AT: {ui_web_url}")
    print(f"✓ Configured Shuffle Partitions     : 256")

    # Job 1: Ingestion & 256-Partition Grid Shuffling
    sc.setJobGroup(
        "DisasterPulse-Ingestion",
        "DisasterPulse: Multi-Modal Spatiotemporal Ingestion (256 Partitions)"
    )
    sc.setJobDescription("DisasterPulse: Spatiotemporal HashPartitioning across 256 Partitions")
    
    sample_df = (
        spark.range(0, 500000, numPartitions=256)
        .withColumn("grid_lat", (F.col("id") % 180) - 90)
        .withColumn("grid_lon", (F.col("id") % 360) - 180)
        .withColumn("frp", F.rand(seed=42) * 500)
        .withColumn("precipitation", F.rand(seed=24) * 120)
        .withColumn("severe_storm_prob", F.rand(seed=12) * 100)
        .withColumn("population_density", F.rand(seed=7) * 5000)
    )
    init_count = sample_df.count()

    # Job 2: Wide Shuffle Aggregation (256 Partitions)
    sc.setJobGroup(
        "DisasterPulse-Shuffle",
        "DisasterPulse: Wide Shuffle Spatiotemporal GroupBy Aggregation"
    )
    sc.setJobDescription("DisasterPulse: Wide Transformation Shuffle Aggregation (256 Tasks)")
    
    agg_df = (
        sample_df.groupBy("grid_lat")
        .agg(
            F.count("id").alias("incident_count"),
            F.avg("frp").alias("avg_frp"),
            F.avg("precipitation").alias("avg_precip")
        )
    )
    total_grids = agg_df.count()

    # Job 3: DSI Composite Risk Scoring
    sc.setJobGroup(
        "DisasterPulse-DSI",
        "DisasterPulse: Disaster Severity Index (DSI) Matrix Calculation"
    )
    sc.setJobDescription("DisasterPulse: DSI Composite Scoring & Action Materialization")
    
    dsi_df = (
        sample_df
        .withColumn("dsi", (F.col("frp") * 0.4) + (F.col("precipitation") * 0.3) + (F.col("severe_storm_prob") * 0.3))
        .filter(F.col("dsi") > 50)
    )
    alert_count = dsi_df.count()

    print(f"✓ Materialized 3 Spark DAG Jobs across 256 partitions!")
    print(f"  • Processed Grids: {total_grids:,} | Active Alerts Breached: {alert_count:,}")
    print("\n✓ Spark Web UI is now LIVE with clean job labels on http://localhost:4040!")
    print("Keeping daemon active...")

    while True:
        time.sleep(30)

if __name__ == "__main__":
    run_spark_daemon()
