from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("InspectProcessedDatasets")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

datasets = [
    ("NASA FIRMS", "hdfs://localhost:9000/DisasterPulse/processed/nasa_firms/full"),
    ("GDELT Events", "hdfs://localhost:9000/DisasterPulse/processed/gdelt/events"),
    ("GPM IMERG", "hdfs://localhost:9000/DisasterPulse/processed/gpm_imerg/full"),
    ("NOAA SWDI", "hdfs://localhost:9000/DisasterPulse/processed/noaa_swdi/full"),
    ("CrisisMMD", "hdfs://localhost:9000/DisasterPulse/processed/crisismmd/full"),
    ("WorldPop", "hdfs://localhost:9000/DisasterPulse/processed/worldpop/full"),
]

for name, path in datasets:
    print("\n" + "=" * 100)
    print(f"DATASET: {name}")
    print(f"PATH: {path}")
    print("=" * 100)

    try:
        df = spark.read.parquet(path)

        print("\nSCHEMA:")
        df.printSchema()

        print("\nTOTAL RECORDS:")
        print(df.count())

        print("\nSAMPLE ROWS:")
        df.show(5, truncate=80)

    except Exception as e:
        print(f"\nERROR: {e}")

spark.stop()
