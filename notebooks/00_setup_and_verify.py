# Databricks notebook source
# Read one Parquet file to understand the schema
df_raw = spark.read.parquet("/Volumes/taxi_project/default/raw/yellow_tripdata_2026-01.parquet")

print(f"Row count: {df_raw.count():,}")
print(f"Column count: {len(df_raw.columns)}")
print()
df_raw.printSchema()

# COMMAND ----------

# Read one Parquet file to understand the schema
df_raw = spark.read.parquet("/Volumes/taxi_project/default/raw/yellow_tripdata_2026-02.parquet")

print(f"Row count: {df_raw.count():,}")
print(f"Column count: {len(df_raw.columns)}")
print()
df_raw.printSchema()

# COMMAND ----------

# Read one Parquet file to understand the schema
df_raw = spark.read.parquet("/Volumes/taxi_project/default/raw/green_tripdata_2026-01.parquet")

print(f"Row count: {df_raw.count():,}")
print(f"Column count: {len(df_raw.columns)}")
print()
df_raw.printSchema()

# COMMAND ----------

# Read one Parquet file to understand the schema
df_raw = spark.read.parquet("/Volumes/taxi_project/default/raw/green_tripdata_2026-02.parquet")

print(f"Row count: {df_raw.count():,}")
print(f"Column count: {len(df_raw.columns)}")
print()
df_raw.printSchema()

# COMMAND ----------

# Check for null values in key columns
from pyspark.sql.functions import col, count, when, isnan

key_cols = ["tpep_pickup_datetime", "tpep_dropoff_datetime",
            "fare_amount", "trip_distance", "passenger_count",
            "PULocationID", "DOLocationID"]

null_counts = df_raw.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in key_cols
])
display(null_counts)

# COMMAND ----------

# Check value ranges — are there negative fares or impossible distances?
from pyspark.sql.functions import min as spark_min, max as spark_max, avg

df_raw.select(
    spark_min("fare_amount").alias("min_fare"),
    spark_max("fare_amount").alias("max_fare"),
    avg("fare_amount").alias("avg_fare"),
    spark_min("trip_distance").alias("min_distance"),
    spark_max("trip_distance").alias("max_distance"),
    spark_min("passenger_count").alias("min_passengers"),
    spark_max("passenger_count").alias("max_passengers")
).display()

# COMMAND ----------

# Check payment_type distribution
df_raw.groupBy("payment_type").count().orderBy("payment_type").display()

# COMMAND ----------

# Verify schemas exist
spark.sql("SHOW SCHEMAS IN taxi_project").display()

# Verify volume is accessible
import os
files = os.listdir("/Volumes/taxi_project/default/raw/")
print("Files in volume:", files)

# Confirm both parquet files are there
for f in files:
    print(f"  {f}")

# COMMAND ----------

# ============================================================
# PROJECT CONSTANTS — copy this cell into every notebook
# ============================================================

# Volume paths
RAW_PATH        = "/Volumes/taxi_project/default/raw/"

# Auto Loader writes schema inference metadata here (subfolder inside metadata volume)
SCHEMA_PATH     = "/Volumes/taxi_project/default/metadata/schema_bronze/"

# Auto Loader writes checkpoint files here (tracks which files were already ingested)
CHECKPOINT_PATH = "/Volumes/taxi_project/default/metadata/checkpoints/"

# Table names (fully qualified: catalog.schema.table)
BRONZE_TABLE = "taxi_project.bronze.raw_taxi"
SILVER_TABLE = "taxi_project.silver.clean_taxi"
GOLD_DAILY   = "taxi_project.gold.trips_daily"
GOLD_ZONES   = "taxi_project.gold.revenue_by_zone"

print("Constants loaded.")
print(f"  Bronze: {BRONZE_TABLE}")
print(f"  Silver: {SILVER_TABLE}")
print(f"  Gold daily: {GOLD_DAILY}")
print(f"  Gold zones: {GOLD_ZONES}")