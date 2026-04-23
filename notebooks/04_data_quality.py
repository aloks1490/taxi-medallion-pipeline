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

from pyspark.sql.functions import col, count, when, round as spark_round

def run_quality_checks(df, table_name):
    """
    Run a set of data quality checks on a DataFrame.
    Prints PASS or FAIL for each check.
    Raises an exception if any critical check fails.
    """
    print(f"\n=== Data Quality Report: {table_name} ===\n")

    failures = []
    total_rows = df.count()

    def check(name, condition, critical=True):
        result = df.filter(condition).count()
        pct = round((result / total_rows) * 100, 2) if total_rows > 0 else 0
        status = "PASS" if result == 0 else ("FAIL" if critical else "WARN")
        print(f"  [{status}]  {name}")
        if result > 0:
            print(f"         {result:,} rows ({pct}%) violated this rule")
        if status == "FAIL":
            failures.append(name)

    # Critical checks — pipeline should stop if these fail
    check("No negative fares",            col("fare_amount") <= 0)
    check("No zero distances",            col("trip_distance") <= 0)
    check("No null pickup datetime",      col("tpep_pickup_datetime").isNull())
    check("No null dropoff datetime",     col("tpep_dropoff_datetime").isNull())
    check("Passenger count in range",     ~col("passenger_count").between(1, 6))
    check("Dropoff after pickup",         col("tpep_dropoff_datetime") <= col("tpep_pickup_datetime"))
    check("No negative tip",              col("tip_amount") < 0)
    check("No negative total amount",     col("total_amount") < 0)

    # Warning checks — note the issue but continue
    check("No zero-minute trips",         col("trip_duration_minutes") <= 0, critical=False)
    check("No extreme durations (>5hr)",  col("trip_duration_minutes") > 300, critical=False)
    check("No extreme fares (>$500)",     col("fare_amount") > 500, critical=False)

    print(f"\nTotal rows checked: {total_rows:,}")
    print(f"Critical failures: {len(failures)}")

    if failures:
        raise ValueError(f"Data quality FAILED on {table_name}. Failed checks: {failures}")
    else:
        print("\nAll critical checks PASSED.")

    return total_rows

# COMMAND ----------

df_silver = spark.read.table(SILVER_TABLE)
run_quality_checks(df_silver, SILVER_TABLE)