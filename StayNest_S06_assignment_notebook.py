# Databricks notebook source
# MAGIC %md
# MAGIC # StayNest - Session 6 Assignment (PySpark Deep Dive)
# MAGIC Work through the 8 tasks below in order. Read the Assignment Questions PDF for the
# MAGIC full detail and acceptance criteria. Fill in each `# TODO` cell, run it, and keep the
# MAGIC output visible. Run on Databricks Free Edition (serverless).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 0 - Setup (already done for you)
# MAGIC Upload `bookings.csv`, `hotels.csv`, `customers.csv` to a Volume, then set `BASE`
# MAGIC to that path and run this cell. Counts should be 12000 / 200 / 2000.

# COMMAND ----------

# Point BASE at YOUR Volume path
BASE = "/Volumes/cb_rish/default/staynest_cb_challenge"

print(spark.version)

read_csv = lambda name: (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{BASE}/{name}.csv"))

bookings_df   = read_csv("bookings")
hotels_df     = read_csv("hotels")
customers_df  = read_csv("customers")

print(f"bookings: {bookings_df.count()}, "
      f"hotels: {hotels_df.count()}, "
      f"customers: {customers_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1 - Read and inspect
# MAGIC Show the schema, a few sample rows, the row count, and summary stats for the
# MAGIC numeric columns of `bookings_df`.

# COMMAND ----------

# TODO: printSchema, show(5), count, describe(...)

# Print the schema of the bookings DataFrame
bookings_df.printSchema()

# Show the first 5 rows
bookings_df.show(5)

# Print the total row count
print(f"Row count: {bookings_df.count()}")

# Show summary statistics for the numeric columns
bookings_df.describe("nights", "amount").show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2 - Select and filter
# MAGIC From `bookings_df`, select a few useful columns and return the **completed**
# MAGIC bookings with `amount` over 10000 in the cities Goa or Mumbai. Use `col()`, combine
# MAGIC conditions with `&`, and use `.isin(...)`.

# COMMAND ----------

# TODO

from pyspark.sql.functions import col

# Select useful columns, filter for completed status, amount > 10000, and city in Goa or Mumbai
completed_goa_mumbai_df = bookings_df.select("booking_id", "hotel_id", "city", "amount", "status") \
    .filter((col("status") == "completed") & 
            (col("amount") > 10000) & 
            col("city").isin("Goa", "Mumbai"))
            
completed_goa_mumbai_df.show(5)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3 - Derived columns
# MAGIC Add: `amount_with_gst` (amount plus 12% tax), a `value_tier`
# MAGIC (premium / standard / budget) using `when`/`otherwise`, and a `booking_month`
# MAGIC from `booking_date`.

# COMMAND ----------

# TODO

from pyspark.sql.functions import when, month

# Add amount_with_gst, value_tier, and booking_month columns
derived_df = bookings_df.withColumn("amount_with_gst", col("amount") * 1.12) \
    .withColumn("value_tier", when(col("amount") >= 20000, "premium")
                              .when(col("amount") >= 5000, "standard")
                              .otherwise("budget")) \
    .withColumn("booking_month", month(col("booking_date")))

derived_df.show(5)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4 - Aggregations
# MAGIC For **completed** bookings, group by `city` and return: number of bookings, total
# MAGIC revenue, average amount, biggest booking, and the count of unique customers.
# MAGIC Order by revenue, highest first.

# COMMAND ----------

# TODO

from pyspark.sql.functions import count, sum, avg, max, countDistinct

# Group by city for completed bookings and aggregate
city_revenue_df = bookings_df.filter(col("status") == "completed") \
    .groupBy("city") \
    .agg(
        count("booking_id").alias("number_of_bookings"),
        sum("amount").alias("total_revenue"),
        avg("amount").alias("average_amount"),
        max("amount").alias("biggest_booking"),
        countDistinct("customer_id").alias("unique_customers")
    ) \
    .orderBy(col("total_revenue").desc())
    
city_revenue_df.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5 - Joins
# MAGIC Inner-join bookings to hotels to enrich each booking. Do a left join too. Use
# MAGIC `left_anti` to check for orphaned bookings (expect 0). Then do a three-way join
# MAGIC with customers.

# COMMAND ----------

# TODO

# Inner join with hotels
inner_join_df = bookings_df.join(hotels_df, on="hotel_id", how="inner")

# Left join with hotels
left_join_df = bookings_df.join(hotels_df, on="hotel_id", how="left")

# Left anti join to find orphaned bookings (expecting 0)
orphans_df = bookings_df.join(hotels_df, on="hotel_id", how="left_anti")
print(f"Orphaned bookings: {orphans_df.count()}")

# Three-way inner join: bookings + hotels + customers
three_way_df = bookings_df.join(hotels_df, on="hotel_id", how="inner") \
    .join(customers_df, on="customer_id", how="inner")

three_way_df.show(5)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 6 - Spark SQL + a window function
# MAGIC Register temp views and use `spark.sql` to get revenue by hotel `category` for
# MAGIC completed bookings. Then use a window function to rank the **top 3 hotels by
# MAGIC revenue within each city**.

# COMMAND ----------

# TODO: spark.sql(...) for revenue by category

# Register DataFrames as temporary views
bookings_df.createOrReplaceTempView("bookings")
hotels_df.createOrReplaceTempView("hotels")
# Revenue by hotel category
revenue_by_category = spark.sql("""
    SELECT h.category, SUM(b.amount) as total_revenue
    FROM bookings b
    JOIN hotels h ON b.hotel_id = h.hotel_id
    WHERE b.status = 'completed'
    GROUP BY h.category
""")
revenue_by_category.show()


# COMMAND ----------

# TODO: window function for top 3 hotels per city

# Window function: top 3 hotels by revenue within each city
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
hotel_revenue_df = spark.sql("""
    SELECT b.city, h.hotel_name, SUM(b.amount) as revenue
    FROM bookings b
    JOIN hotels h ON b.hotel_id = h.hotel_id
    WHERE b.status = 'completed'
    GROUP BY b.city, h.hotel_name
""")
windowSpec = Window.partitionBy("city").orderBy(col("revenue").desc())
top_3_hotels = hotel_revenue_df.withColumn("rank", row_number().over(windowSpec)) \
    .filter(col("rank") <= 3)
top_3_hotels.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 7 - Write the result
# MAGIC Write your city-revenue result as **Parquet**, and also as a **Delta table** with
# MAGIC `saveAsTable`. Read the Delta table back to confirm.

# COMMAND ----------

# TODO

# Write the city_revenue_df as Parquet
city_revenue_df.write.mode("overwrite").parquet(f"{BASE}/city_revenue.parquet")

# Write as a Delta table
city_revenue_df.write.mode("overwrite").format("delta").saveAsTable("workspace.default.city_revenue")

# Read the Delta table back to confirm
read_back_df = spark.table("workspace.default.city_revenue")
read_back_df.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 8 - One chained pipeline
# MAGIC In a single chain: keep completed bookings, join hotels, keep hotels with
# MAGIC `star_rating >= 4.0`, group by `category`, sum revenue, order descending, take the
# MAGIC top 5. End with one `.show()`.

# COMMAND ----------

# TODO

# A single chained pipeline
(bookings_df.filter(col("status") == "completed")
    .join(hotels_df, on="hotel_id", how="inner")
    .filter(col("star_rating") >= 4.0)
    .groupBy("category")
    .agg(sum("amount").alias("total_revenue"))
    .orderBy(col("total_revenue").desc())
    .limit(5)
    .show())
