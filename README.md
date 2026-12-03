# DisasterPulse — Big Data & Real-Time Disaster Intelligence Platform

DisasterPulse is an enterprise-grade Big Data, Machine Learning, and Real-Time Streaming system built for disaster detection, risk quantification, and prescriptive emergency resource dispatch across multi-modal geospatial telemetry.

---

## ⚡ Quick Start: One-Click Execution

### 1. Launch Platform
To launch all services, containers, and live interfaces:
```bash
bash run_all.sh
```

### 2. Stop & Teardown
To cleanly terminate background daemons, containers, and free all ports and memory:
```bash
bash stop_all.sh
```

---

## 🌐 Web Interfaces & Port Matrix

| Service | Port / URL | Description |
| :--- | :--- | :--- |
| **DisasterPulse Operations Dashboard** | `http://localhost:8050` | Real-time map, alert feed, Kafka explorer & resource dispatch UI |
| **Apache Spark Web UI** | `http://localhost:4040` | DAG visualization, 256 partitions, stage execution & memory metrics |
| **Hadoop YARN ResourceManager** | `http://localhost:8088` | Cluster resource allocation & worker nodes |
| **HDFS NameNode** | `http://localhost:9870` | Distributed filesystem status & 128 MB block replication |
| **Apache Kafka Broker** | `localhost:9092` | Binary TCP-wire protocol broker (inspected via port 8050) |

---

## 📁 Project Structure & File Map

```
DisasterPulse/
├── run_all.sh                 # Master launcher: runs optimizer, streaming test & background servers
├── stop_all.sh                # Master teardown: terminates daemons & frees ports
├── dashboard_server.py        # Web dashboard & interactive Kafka stream explorer (Port 8050)
├── spark_live_ui.py           # Persistent Apache Spark session & UI daemon (Port 4040)
├── run_disasterpulse_ml.py    # Spark MLlib pipeline (Random Forest 98.81% + K-Means k=10)
├── streaming_alert_engine.py  # Spark Structured Streaming real-time micro-batch processor
├── kafka_telemetry_producer.py# High-throughput disaster telemetry publisher to Kafka (Port 9092)
├── resource_optimizer.py      # Prescriptive Linear Programming resource dispatcher (PuLP/CBC)
├── docker-compose.yml         # Container definitions: HDFS NameNode, DataNodes, YARN & Kafka
├── hadoop.env                 # Environment variables for Hadoop cluster
├── src/                       # Scala source code for Phase 1 ETL & Phase 2 Feature Engineering
│   └── main/scala/
│       ├── CrisisMMDPreprocessing.scala
│       ├── DisasterMLPipeline.scala
│       ├── GdeltEventsPreprocessing.scala
│       ├── GpmImergPreprocessing.scala
│       ├── NasaFirmsPreprocessing.scala
│       ├── NoaaSwdiPreprocessing.scala
│       ├── SpatiotemporalFeatureEngineering.scala
│       └── WorldPopPreprocessing.scala
├── scripts/                   # Auditing & dataset inspection utilities
│   ├── inspect_ml_results.py  # Feature matrix & ML metrics inspector
│   ├── inspect_processed.py   # PySpark HDFS parquet dataset inspector
│   └── inspect_processed.scala# Scala HDFS parquet dataset inspector
└── .gitignore                 # Excludes caches, build artifacts & virtual environment
```

---

## 🔬 Core Architecture Highlights

- **Distributed Lakehouse Storage**: 260,000,503 records across 6 heterogeneous datasets (NASA FIRMS, WorldPop, GPM IMERG, NOAA SWDI, GDELT, CrisisMMD), partitioned into 128 MB Snappy-compressed Parquet blocks on HDFS.
- **Optimized Distributed Compute**: 256 shuffle partitions (`spark.sql.shuffle.partitions = 256`), eliminating disk spills (`Disk Spill: 0.0 B`) with minimal GC pause overhead (<0.05%).
- **Distributed Machine Learning (Spark MLlib)**:
  - **Random Forest Classifier** (50 trees, max depth 8): **98.81% accuracy**, 0.9852 F1 score.
  - **Geospatial K-Means Clustering** ($k=10$): **0.7250 silhouette cohesion score** discovering 10 global hotspot zones.
- **Real-Time Streaming**: Apache Kafka (KRaft mode) + Spark Structured Streaming micro-batches achieving **420ms end-to-end latency** (<0.8s SLA).
- **Prescriptive Resource Allocation**: Linear Programming optimizer minimizing response time while dispatching Helicopters, Water Bombers, Ambulances, and Evacuation Buses under strict fleet constraints.
