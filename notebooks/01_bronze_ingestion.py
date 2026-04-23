# Databricks notebook source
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

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col

# Read all Parquet files from the Volume using Auto Loader
df_bronze = (
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.inferColumnTypes", "true")
        .load(RAW_PATH)
)

# Add metadata columns — always useful for debugging
df_bronze = (df_bronze
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))  # ← Use _metadata column
)

print("Stream schema:")
df_bronze.printSchema()

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

df_bronze = (
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.inferColumnTypes", "true")
        .load(RAW_PATH)
)

df_bronze = (
    df_bronze
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", df_bronze["_metadata"]["file_path"])
)

print("Stream schema:")
df_bronze.printSchema()

# COMMAND ----------

# Write the stream to the Bronze Delta table
# outputMode("append") = only add new rows, never update or delete
# trigger(availableNow=True) = process all available files then stop
#   (this is the batch-trigger mode — perfect for scheduled jobs)
# checkpointLocation = where Auto Loader tracks which files were processed

bronze_query = (
    df_bronze.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH + "bronze/")
        .trigger(availableNow=True)      # process all files now, then stop
        .toTable(BRONZE_TABLE)
)

# Wait for the stream to finish
bronze_query.awaitTermination()

print("Bronze ingestion complete.")

# COMMAND ----------

# Check the Bronze table exists and has rows
df_check = spark.read.table(BRONZE_TABLE)
print(f"Bronze row count: {df_check.count():,}")
print(f"Bronze columns: {len(df_check.columns)}")

# COMMAND ----------

# Show a sample
spark.read.table(BRONZE_TABLE).limit(5).display()

# COMMAND ----------

# Verify our metadata columns are there
from pyspark.sql.functions import col
spark.read.table(BRONZE_TABLE).select(
    "_ingested_at", "_source_file"
).limit(3).display()

# COMMAND ----------

# Check both source files were ingested
from pyspark.sql.functions import count
(spark.read.table(BRONZE_TABLE)
    .groupBy("_source_file")
    .agg(count("*").alias("rows"))
    .display())

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Quick Bronze sanity check
# MAGIC SELECT
# MAGIC     COUNT(*)                    AS total_rows,
# MAGIC     COUNT(DISTINCT _source_file) AS files_ingested,
# MAGIC     MIN(_ingested_at)           AS first_ingested,
# MAGIC     MAX(_ingested_at)           AS last_ingested
# MAGIC FROM taxi_project.bronze.raw_taxi;

# COMMAND ----------

