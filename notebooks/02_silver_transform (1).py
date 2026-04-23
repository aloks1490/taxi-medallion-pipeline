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

from pyspark.sql.functions import (
    col, unix_timestamp, round as spark_round,
    when, lit, hour as spark_hour
)
from pyspark.sql.types import IntegerType, DoubleType

# Read the full Bronze table
df_bronze = spark.read.table(BRONZE_TABLE)
print(f"Bronze rows: {df_bronze.count():,}")

# COMMAND ----------

from pyspark.sql.functions import (
    col, unix_timestamp, round as spark_round,
    when, lit, hour as spark_hour, coalesce
)
from pyspark.sql.types import IntegerType, DoubleType

df_silver = (
    df_bronze

    # ── FILTER: Remove invalid rows ──────────────────────────────────────────
    # Negative or zero fares are data errors (refunds are handled separately)
    .filter(col("fare_amount") > 0)

    # Zero distance trips are almost always errors or test records
    .filter(col("trip_distance") > 0)

    # Physically impossible distances (200 miles in a NYC taxi is unrealistic)
    .filter(col("trip_distance") < 200)

    # Passenger count must be between 1 and 6 (NYC taxi legal max)
    .filter(col("passenger_count").between(1, 6))

    # Remove rows where pickup or dropoff time is null
    .filter(col("tpep_pickup_datetime").isNotNull())
    .filter(col("tpep_dropoff_datetime").isNotNull())

    # Remove rides where dropoff is before or equal to pickup (impossible)
    .filter(col("tpep_dropoff_datetime") > col("tpep_pickup_datetime"))

    # Only keep rows from 2026 (our dataset year — removes erroneous dates)
    # timestamp_ntz string comparison works correctly here
    .filter(col("tpep_pickup_datetime") >= "2026-01-01")
    .filter(col("tpep_pickup_datetime") <  "2027-01-01")

    # ── CAST: Ensure correct data types ──────────────────────────────────────
    # passenger_count and RatecodeID come in as long — cast to int for efficiency
    .withColumn("passenger_count",  col("passenger_count").cast(IntegerType()))
    .withColumn("payment_type",     col("payment_type").cast(IntegerType()))
    .withColumn("RatecodeID",       col("RatecodeID").cast(IntegerType()))
    # VendorID, PULocationID, DOLocationID are already integer in 2026 data

    # ── DERIVED: Add computed columns ────────────────────────────────────────
    # Trip duration in minutes
    # unix_timestamp() works correctly on timestamp_ntz columns
    .withColumn("trip_duration_minutes",
        spark_round(
            (unix_timestamp("tpep_dropoff_datetime") - unix_timestamp("tpep_pickup_datetime")) / 60,
            2
        )
    )

    # Tip as a percentage of the fare
    .withColumn("tip_pct",
        spark_round(
            when(col("fare_amount") > 0,
                 (col("tip_amount") / col("fare_amount")) * 100
            ).otherwise(lit(0.0)),
            2
        )
    )

    # Total charges including the new CBD congestion fee (2025+ data)
    # cbd_congestion_fee is nullable — use coalesce to treat null as 0
    .withColumn("total_charges",
        spark_round(
            #col("total_amount") + col("cbd_congestion_fee").cast(DoubleType()).fillna(0),
            #2
            col("total_amount") + coalesce(col("cbd_congestion_fee"), lit(0.0)),
            2
        )
    )

    # Human-readable payment type label
    .withColumn("payment_type_label",
        when(col("payment_type") == 0, "Flex Fare trip")
        .when(col("payment_type") == 1, "credit_card")
        .when(col("payment_type") == 2, "cash")
        .when(col("payment_type") == 3, "no_charge")
        .when(col("payment_type") == 4, "dispute")
        .otherwise("other")
    )

    # Flag airport trips (JFK=132, LGA=138, EWR=1 in the TLC zone map)
    .withColumn("is_airport_trip",
        col("PULocationID").isin(1, 132, 138) |
        col("DOLocationID").isin(1, 132, 138)
    )

    # Flag CBD congestion zone trips — trips that incurred the new 2025 surcharge
    .withColumn("is_cbd_trip",
        col("cbd_congestion_fee").isNotNull() & (col("cbd_congestion_fee") > 0)
    )

    # Extract pickup date using .cast("date") — works on timestamp_ntz
    .withColumn("pickup_date", col("tpep_pickup_datetime").cast("date"))

    # Extract pickup hour using the hour() function — cleaner than string substr
    # and works correctly on timestamp_ntz
    .withColumn("pickup_hour", spark_hour(col("tpep_pickup_datetime")))

    # ── DROP: Remove columns not needed downstream ────────────────────────────
    .drop("_source_file", "store_and_fwd_flag")

    # ── DEDUPLICATE: Remove duplicate rows ───────────────────────────────────
    .dropDuplicates([
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "fare_amount"
    ])
)

print(f"Silver rows after cleaning: {df_silver.count():,}")

# COMMAND ----------

bronze_count = df_bronze.count()
silver_count = df_silver.count()
removed = bronze_count - silver_count
pct_removed = round((removed / bronze_count) * 100, 2)

print(f"Bronze rows:   {bronze_count:,}")
print(f"Silver rows:   {silver_count:,}")
print(f"Rows removed:  {removed:,} ({pct_removed}% of Bronze)")

# COMMAND ----------

(df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_TABLE)
)

print(f"Silver table written: {SILVER_TABLE}")
spark.read.table(SILVER_TABLE).printSchema()

# COMMAND ----------

from delta.tables import DeltaTable

def upsert_to_silver(df_new):
    """
    Merge new Silver rows into the existing Silver table.
    If a row with the same composite key already exists, update it.
    If it's new, insert it.
    """

    # Only run MERGE if the Silver table already exists
    if spark.catalog.tableExists(SILVER_TABLE):
        delta_table = DeltaTable.forName(spark, SILVER_TABLE)

        (delta_table.alias("existing")
            .merge(
                df_new.alias("new"),
                # Match on composite key — same trip = same pickup/dropoff time + locations + fare
                """
                existing.tpep_pickup_datetime = new.tpep_pickup_datetime
                AND existing.tpep_dropoff_datetime = new.tpep_dropoff_datetime
                AND existing.PULocationID = new.PULocationID
                AND existing.DOLocationID = new.DOLocationID
                AND existing.fare_amount = new.fare_amount
                """
            )
            .whenMatchedUpdateAll()    # if row exists, update all columns
            .whenNotMatchedInsertAll() # if row is new, insert it
            .execute()
        )
        print("MERGE complete (incremental run).")
    else:
        # First run — just write the table
        (df_new.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(SILVER_TABLE)
        )
        print("First run — Silver table created.")

# Run the upsert
upsert_to_silver(df_silver)

# COMMAND ----------

# Row count and schema
df_s = spark.read.table(SILVER_TABLE)
print(f"Silver rows: {df_s.count():,}")
df_s.printSchema()

# Check derived columns
df_s.select(
    "trip_duration_minutes", "tip_pct",
    "payment_type_label", "is_airport_trip",
    "pickup_date", "pickup_hour"
).limit(5).display()

# No negative fares
neg_fares = df_s.filter(col("fare_amount") <= 0).count()
print(f"Negative fares (should be 0): {neg_fares}")

# No invalid passenger counts
bad_pax = df_s.filter(~col("passenger_count").between(1, 6)).count()
print(f"Invalid passenger counts (should be 0): {bad_pax}")