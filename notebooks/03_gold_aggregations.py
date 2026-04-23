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
    col, count, avg, sum as spark_sum,
    round as spark_round, countDistinct,
    min as spark_min, max as spark_max, when, lit
)

df_silver = spark.read.table(SILVER_TABLE)

gold_daily = (
    df_silver
    .groupBy("pickup_date")
    .agg(
        # Volume metrics
        count("*")                                        .alias("total_trips"),
        spark_sum("passenger_count")                      .alias("total_passengers"),

        # Revenue metrics
        spark_round(spark_sum("fare_amount"), 2)           .alias("total_fare_revenue"),
        spark_round(spark_sum("tip_amount"), 2)            .alias("total_tips"),
        spark_round(spark_sum("total_amount"), 2)          .alias("total_revenue"),
        spark_round(avg("fare_amount"), 2)                 .alias("avg_fare"),
        spark_round(avg("total_amount"), 2)                .alias("avg_order_value"),

        # Trip quality metrics
        spark_round(avg("trip_distance"), 2)               .alias("avg_distance_miles"),
        spark_round(avg("trip_duration_minutes"), 2)       .alias("avg_duration_minutes"),
        spark_round(avg("tip_pct"), 2)                     .alias("avg_tip_pct"),

        # Airport and CBD trip counts
        spark_sum(col("is_airport_trip").cast("int"))      .alias("airport_trips"),
        spark_sum(col("is_cbd_trip").cast("int"))          .alias("cbd_congestion_trips"),
        spark_round(spark_sum(
            when(col("is_cbd_trip"), col("cbd_congestion_fee")).otherwise(lit(0.0))
        ), 2)                                              .alias("total_cbd_fees"),

        # Payment breakdown
        spark_sum(
            when(col("payment_type_label") == "credit_card", 1).otherwise(0)
        )                                                  .alias("credit_card_trips"),
        spark_sum(
            when(col("payment_type_label") == "cash", 1).otherwise(0)
        )                                                  .alias("cash_trips"),

        # Location diversity
        countDistinct("PULocationID")                      .alias("unique_pickup_zones"),
    )
    .orderBy("pickup_date")
)

print(f"Daily gold rows: {gold_daily.count()}")
gold_daily.limit(5).display()

# COMMAND ----------

(gold_daily.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(GOLD_DAILY)
)
print(f"Written: {GOLD_DAILY}")

# COMMAND ----------

gold_zones = (
    df_silver
    .groupBy("PULocationID")
    .agg(
        count("*")                                           .alias("total_trips"),
        spark_round(spark_sum("total_amount"), 2)            .alias("total_revenue"),
        spark_round(avg("total_amount"), 2)                  .alias("avg_revenue_per_trip"),
        spark_round(avg("trip_distance"), 2)                 .alias("avg_distance"),
        spark_round(avg("trip_duration_minutes"), 2)         .alias("avg_duration"),
        spark_round(avg("tip_pct"), 2)                       .alias("avg_tip_pct"),
        spark_sum(col("is_airport_trip").cast("int"))        .alias("airport_trips"),
        countDistinct("DOLocationID")                        .alias("unique_destinations"),
    )
    .orderBy(col("total_revenue").desc())
)

print(f"Zone gold rows: {gold_zones.count()}")
gold_zones.limit(10).display()

# COMMAND ----------

(gold_zones.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(GOLD_ZONES)
)
print(f"Written: {GOLD_ZONES}")

# COMMAND ----------

GOLD_HOURLY = "taxi_project.gold.trips_hourly"

gold_hourly = (
    df_silver
    .groupBy("pickup_hour")
    .agg(
        count("*")                                        .alias("total_trips"),
        spark_round(avg("fare_amount"), 2)                .alias("avg_fare"),
        spark_round(avg("trip_distance"), 2)              .alias("avg_distance"),
        spark_round(spark_sum("total_amount"), 2)         .alias("total_revenue"),
    )
    .orderBy("pickup_hour")
)

gold_hourly.write.format("delta").mode("overwrite").saveAsTable(GOLD_HOURLY)
print(f"Written: {GOLD_HOURLY}")
gold_hourly.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Daily summary: revenue trend
# MAGIC SELECT pickup_date, total_trips, total_revenue, avg_fare
# MAGIC FROM taxi_project.gold.trips_daily
# MAGIC ORDER BY pickup_date;
# MAGIC
# MAGIC -- Top 10 zones by revenue
# MAGIC SELECT PULocationID, total_trips, total_revenue, avg_tip_pct
# MAGIC FROM taxi_project.gold.revenue_by_zone
# MAGIC LIMIT 10;
# MAGIC
# MAGIC -- Busiest hours
# MAGIC SELECT pickup_hour, total_trips, avg_fare
# MAGIC FROM taxi_project.gold.trips_hourly
# MAGIC ORDER BY total_trips DESC;

# COMMAND ----------

