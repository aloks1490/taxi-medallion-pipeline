# NYC Taxi Medallion Architecture Pipeline

A production-style ETL pipeline on Databricks Free Edition using Delta Lake,
Auto Loader, and PySpark to process NYC Yellow Taxi trip data through
Bronze → Silver → Gold layers.

## Architecture

![architecture](docs/architecture.png)

## Tech Stack

| Tool | Purpose |
|---|---|
| Databricks Free Edition | Compute platform |
| Delta Lake | Storage format (ACID, time travel, upserts) |
| Auto Loader | Incremental file ingestion |
| PySpark | Distributed transformations |
| Databricks SQL | Querying and dashboarding |
| Databricks Workflows | Orchestration and scheduling |
| Unity Catalog | Data governance |

## Dataset

NYC TLC Yellow Taxi Trip Records — Jan–Mar 2023
~9 million rows across 3 monthly Parquet files.
Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

## Pipeline Layers

| Layer | Table | Rows | Description |
|---|---|---|---|
| Bronze | main.bronze.raw_taxi | ~9M | Raw append-only ingestion via Auto Loader |
| Silver | main.silver.clean_taxi | ~8.7M | Cleaned, typed, deduped, MERGE upsert |
| Gold | main.gold.trips_daily | ~90 | Daily revenue + quality aggregations |
| Gold | main.gold.revenue_by_zone | ~262 | Revenue per pickup zone |
| Gold | main.gold.trips_hourly | 24 | Hourly pattern analysis |

## Dashboard


![dashboard](docs/dashboard.png)
## How to Run

1. Sign up at https://signup.databricks.com (free, no credit card)
2. Create schemas: `bronze`, `silver`, `gold` inside catalog `main`
3. Create Volume `raw_taxi` inside `main.default`
4. Upload 2–3 NYC TLC Parquet files to the Volume
5. Import notebooks from `notebooks/` folder into your Workspace
6. Run in order: 01 → 02 → 03

Or create a Workflow that chains all 3 with dependency ordering.

## What I Would Add Next

- Delta Live Tables (DLT) to replace manual notebook orchestration
- dbt transformations on top of Gold for SQL-first modeling
- Great Expectations integration for richer data quality rules
- Cost optimization: Z-Order on frequently filtered columns
- SCD Type 2 dimension table for location zone names