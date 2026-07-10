# Technical Write-up: StayNest PySpark Challenge

## 📌 Objective
To build an end-to-end data processing pipeline using PySpark DataFrame API and Spark SQL on Databricks, addressing StayNest's requirement for fast, scalable analytics on hotel booking data.

## 🏗️ Pipeline Architecture & Logic

### 1. Data Ingestion & Setup
- **Volume Loading:** Datasets (`bookings.csv`, `hotels.csv`, `customers.csv`) are ingested directly from a Databricks Volume (`/Volumes/workspace/default/staynest`).
- **Schema Inference:** Using `spark.read.csv` with `inferSchema=True` and `header=True` simplifies the initial load process, ensuring that the DataFrames are strongly typed upon read.

### 2. Data Shaping & Derivation
- **Filtering:** Isolated relevant data by filtering for `completed` status and `amount > 10000` using bitwise operators (`&`) and `.isin("Goa", "Mumbai")` for precise extraction.
- **Derived Columns:** 
  - Added complex conditional logic using `.when().otherwise()` to bucket bookings into `premium`, `standard`, and `budget` value tiers.
  - Utilized scalar math to compute tax amounts (`amount_with_gst`) and extracted the month from the booking date using the built-in `month()` function.

### 3. Complex Aggregations & Joins
- **Aggregations:** Performed multi-column grouping on `city`, employing a combination of `count()`, `sum()`, `avg()`, `max()`, and `countDistinct()` to build a comprehensive city-level revenue snapshot.
- **Joins (Inner, Left, Left Anti):** 
  - Enriched the fact table (`bookings`) with dimensional data (`hotels`, `customers`) via inner and left joins. 
  - A `left_anti` join was used as an essential data quality check to verify that no orphaned bookings existed without an associated hotel record.

### 4. Windowing via Spark SQL
- **Temporary Views:** Registered the DataFrames as temporary views (`createOrReplaceTempView`) to expose them to the Spark SQL engine.
- **Ranking Functions:** Applied a Window function `ROW_NUMBER() OVER (PARTITION BY city ORDER BY revenue DESC)` to rank and isolate the top 3 hotels by revenue in each city, demonstrating interoperability between the Python DataFrame API and SQL paradigms.

### 5. Data Lake Persistence
- **Storage Formats:** Wrote output tables using `.mode("overwrite")` into standard `Parquet` files and a managed `Delta` table (`saveAsTable()`). 
- This highlights best practices in modern lakehouse architectures, providing transactional guarantees through Delta Lake.

### 6. Chained Pipeline Optimization
- **Execution Plan:** Packaged a multi-step sequence (filter -> join -> filter -> aggregate -> sort -> limit) into a single, readable chained expression.
- **Lazy Evaluation:** By chaining transformations and executing a single action (`.show()`) at the end, the Catalyst Optimizer is able to construct the most optimal execution plan before any physical execution begins.
