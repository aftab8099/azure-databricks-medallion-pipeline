# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver transform
# MAGIC Cleaning, deduplication (window function), data-quality checks with a
# MAGIC quarantine table, idempotent Delta MERGE upsert into `silver_orders`,
# MAGIC and an SCD Type 2 customer dimension (`dim_customer`).

# COMMAND ----------
dbutils.widgets.text("catalog", "ecommerce_dev", "Unity Catalog catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
NS = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

bronze_orders = spark.table(f"{NS}.bronze_orders")
customers = spark.table(f"{NS}.bronze_customers")
products = spark.table(f"{NS}.bronze_products")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Dedup + data-quality flags
# MAGIC Keep the first copy of each order_id (window ROW_NUMBER), then tag every
# MAGIC row with the first DQ rule it fails. Bad rows are quarantined with the
# MAGIC reason — never silently deleted.

# COMMAND ----------
typed = (
    bronze_orders
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("total_amount", F.col("total_amount").cast("decimal(12,2)"))
)

window = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").asc())
deduped = typed.withColumn("_rn", F.row_number().over(window))

customer_ids = customers.select(F.col("customer_id").alias("_cid")).distinct()
product_ids = products.select(F.col("product_id").alias("_pid")).distinct()

checked = (
    deduped
    .join(F.broadcast(customer_ids), F.col("customer_id") == F.col("_cid"), "left")
    .join(F.broadcast(product_ids), F.col("product_id") == F.col("_pid"), "left")
    .withColumn(
        "quarantine_reason",
        F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing_customer_id")
        .when(F.col("_cid").isNull(), "unknown_customer_id")
        .when(F.col("_pid").isNull(), "unknown_product_id")
        .when(F.col("order_date").isNull(), "invalid_order_date")
        .when(~F.col("status").isin("delivered", "shipped", "cancelled", "returned"), "invalid_status")
        .when((F.col("quantity") <= 0) | (F.col("total_amount") <= 0), "negative_amount")
        .when(F.col("_rn") > 1, "duplicate_order_id"),
    )
    .drop("_rn", "_cid", "_pid")
)

clean = checked.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
quarantine = checked.filter(F.col("quarantine_reason").isNotNull()) \
    .withColumn("_quarantined_at", F.current_timestamp())

quarantine.write.format("delta").mode("overwrite") \
    .saveAsTable(f"{NS}.quarantine_orders")
print(f"clean={clean.count()} quarantined={quarantine.count()}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Idempotent upsert into silver_orders (Delta MERGE)
# MAGIC Re-running this notebook updates existing orders and inserts new ones —
# MAGIC it never creates duplicates. That property is called idempotency.

# COMMAND ----------
if not spark.catalog.tableExists(f"{NS}.silver_orders"):
    clean.write.format("delta").saveAsTable(f"{NS}.silver_orders")
else:
    target = DeltaTable.forName(spark, f"{NS}.silver_orders")
    (
        target.alias("t")
        .merge(clean.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ## SCD Type 2 customer dimension
# MAGIC When a customer changes city/segment we do NOT overwrite history: the
# MAGIC current row is expired (effective_end set, is_current=false) and a new
# MAGIC version row is inserted. No-op updates create nothing.
# MAGIC Step 1 = expire changed current rows. Step 2 = insert new versions.

# COMMAND ----------
updates = spark.table(f"{NS}.bronze_customer_updates") \
    .withColumn("effective_date", F.to_date("effective_date"))

if not spark.catalog.tableExists(f"{NS}.dim_customer"):
    initial = customers.select(
        "customer_id", "customer_name", "city", "segment",
        F.to_date("updated_at").alias("effective_start"),
        F.to_date(F.lit("9999-12-31")).alias("effective_end"),
        F.lit(True).alias("is_current"),
    )
    initial.write.format("delta").saveAsTable(f"{NS}.dim_customer")

dim = DeltaTable.forName(spark, f"{NS}.dim_customer")
changed = (
    updates.alias("u")
    .join(
        spark.table(f"{NS}.dim_customer").filter("is_current").alias("d"),
        "customer_id",
    )
    .filter((F.col("u.city") != F.col("d.city")) | (F.col("u.segment") != F.col("d.segment")))
    .select(
        F.col("u.customer_id"), F.col("d.customer_name"),
        F.col("u.city"), F.col("u.segment"), F.col("u.effective_date"),
    )
)

# Step 1: expire the current version of every changed customer.
(
    dim.alias("d")
    .merge(
        changed.alias("c"),
        "d.customer_id = c.customer_id AND d.is_current = true",
    )
    .whenMatchedUpdate(set={
        "effective_end": F.date_sub(F.col("c.effective_date"), 1),
        "is_current": F.lit(False),
    })
    .execute()
)

# Step 2: insert the new current versions.
new_versions = changed.select(
    "customer_id", "customer_name", "city", "segment",
    F.col("effective_date").alias("effective_start"),
    F.to_date(F.lit("9999-12-31")).alias("effective_end"),
    F.lit(True).alias("is_current"),
)
new_versions.write.format("delta").mode("append").saveAsTable(f"{NS}.dim_customer")

dim_df = spark.table(f"{NS}.dim_customer")
print(f"dim_customer rows={dim_df.count()} current={dim_df.filter('is_current').count()}")

# COMMAND ----------
# MAGIC %md
# MAGIC Next: `03_gold_aggregates` — business-ready Delta tables for BI.
