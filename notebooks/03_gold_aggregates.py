# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold aggregates
# MAGIC Business-ready Delta tables so Power BI / analysts never scan raw orders:
# MAGIC daily sales, category performance, customer RFM summary, returns summary.

# COMMAND ----------
dbutils.widgets.text("catalog", "ecommerce_dev", "Unity Catalog catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
NS = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------
from pyspark.sql import functions as F

orders = spark.table(f"{NS}.silver_orders")
products = spark.table(f"{NS}.bronze_products")
returns = spark.table(f"{NS}.bronze_returns")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Daily sales (revenue recognised on delivered orders only)

# COMMAND ----------
daily_sales = (
    orders.groupBy("order_date")
    .agg(
        F.count("*").alias("total_orders"),
        F.sum(F.when(F.col("status") == "delivered", 1).otherwise(0)).alias("delivered_orders"),
        F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).alias("cancelled_orders"),
        F.sum(F.when(F.col("status") == "returned", 1).otherwise(0)).alias("returned_orders"),
        F.round(F.sum(F.when(F.col("status") == "delivered", F.col("total_amount")).otherwise(0)), 2)
        .alias("delivered_revenue"),
    )
    .withColumn(
        "avg_order_value",
        F.when(F.col("delivered_orders") > 0,
               F.round(F.col("delivered_revenue") / F.col("delivered_orders"), 2))
        .otherwise(F.lit(0)),
    )
    .orderBy("order_date")
)
daily_sales.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(f"{NS}.gold_daily_sales")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Category performance + returns summary

# COMMAND ----------
category = (
    orders.join(F.broadcast(products.select("product_id", "category")), "product_id")
    .groupBy("category")
    .agg(
        F.count("*").alias("total_orders"),
        F.sum(F.when(F.col("status") == "delivered", 1).otherwise(0)).alias("delivered_orders"),
        F.round(F.sum(F.when(F.col("status") == "delivered", F.col("total_amount")).otherwise(0)), 2)
        .alias("delivered_revenue"),
        F.round(
            100 * F.sum(F.when(F.col("status") == "returned", 1).otherwise(0)) / F.count("*"), 2
        ).alias("return_rate_pct"),
    )
    .orderBy(F.desc("delivered_revenue"))
)
category.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(f"{NS}.gold_category_performance")

returns_summary = (
    returns.groupBy("reason")
    .agg(F.count("*").alias("returns"),
         F.round(F.sum(F.col("refund_amount").cast("decimal(12,2)")), 2).alias("refund_amount"))
    .orderBy(F.desc("returns"))
)
returns_summary.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(f"{NS}.gold_returns_summary")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Customer RFM-style summary (delivered orders)
# MAGIC Recency = days since last delivered order, Frequency = delivered order
# MAGIC count, Monetary = delivered spend. Simple rule-based segments.

# COMMAND ----------
delivered = orders.filter(F.col("status") == "delivered")
max_date = delivered.agg(F.max("order_date").alias("m")).collect()[0]["m"]

rfm = (
    delivered.groupBy("customer_id")
    .agg(
        F.datediff(F.lit(max_date), F.max("order_date")).alias("recency_days"),
        F.count("*").alias("frequency"),
        F.round(F.sum("total_amount"), 2).alias("monetary"),
    )
    .withColumn(
        "rfm_segment",
        F.when((F.col("frequency") >= 10) & (F.col("monetary") >= 20000), "champion")
        .when(F.col("recency_days") > 120, "at_risk")
        .when(F.col("frequency") >= 5, "loyal")
        .otherwise("regular"),
    )
)
rfm.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(f"{NS}.gold_customer_rfm_summary")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Layout: liquid clustering instead of manual partitioning
# MAGIC This dataset is small, so partitioning by date would create many tiny
# MAGIC files (the small-files problem). On Unity Catalog tables, liquid
# MAGIC clustering (Databricks Runtime 15.2+) reorganises data incrementally
# MAGIC with OPTIMIZE and adapts as data grows — no partition column to guess.
# MAGIC Run once after first load; harmless to re-run.

# COMMAND ----------
spark.sql(f"ALTER TABLE {NS}.gold_daily_sales CLUSTER BY (order_date)")
spark.sql(f"OPTIMIZE {NS}.gold_daily_sales")
spark.sql(f"OPTIMIZE {NS}.silver_orders")

for table in ["gold_daily_sales", "gold_category_performance",
              "gold_customer_rfm_summary", "gold_returns_summary"]:
    print(table, spark.table(f"{NS}.{table}").count(), "rows")
