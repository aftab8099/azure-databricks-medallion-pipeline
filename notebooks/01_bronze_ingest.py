# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze ingest (Auto Loader)
# MAGIC Raw CSV files land in ADLS Gen2. Auto Loader (`cloudFiles`) incrementally
# MAGIC ingests only new files into bronze Delta tables in Unity Catalog.
# MAGIC Bronze = raw and untouched, plus ingestion metadata. No cleaning here:
# MAGIC if silver logic is ever wrong, we reprocess from bronze.

# COMMAND ----------
dbutils.widgets.text("catalog", "ecommerce_dev", "Unity Catalog catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
dbutils.widgets.text("landing_path", "abfss://landing@<storage-account>.dfs.core.windows.net/ecommerce", "ADLS landing path")
dbutils.widgets.text("checkpoint_root", "abfss://bronze@<storage-account>.dfs.core.windows.net/_checkpoints", "Checkpoint root")
dbutils.widgets.dropdown("ingest_mode", "autoloader", ["autoloader", "batch"], "Ingest mode")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
LANDING = dbutils.widgets.get("landing_path")
CHECKPOINTS = dbutils.widgets.get("checkpoint_root")
MODE = dbutils.widgets.get("ingest_mode")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------
from pyspark.sql import functions as F

TABLES = ["orders", "customers", "customer_updates", "products", "returns"]


def ingest_autoloader(table: str) -> None:
    """Incremental file ingestion with schema inference + checkpointing.

    - cloudFiles tracks which files were already processed (checkpoint), so
      re-running never re-ingests the same file.
    - schemaLocation stores the inferred schema; new columns are handled by
      schema evolution instead of silently breaking the pipeline.
    - trigger(availableNow=True) = process everything available, then stop.
      That makes it behave like a scheduled batch job, not a 24x7 stream.
    """
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{table}/schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING}/{table}/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    (
        stream.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/{table}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.{SCHEMA}.bronze_{table}")
        .awaitTermination()
    )


def ingest_batch(table: str) -> None:
    """Fallback when Auto Loader is unavailable (e.g. tiny one-off load).
    Simple, but re-reads every file each run — fine for demos, wasteful at
    scale, which is exactly why Auto Loader is the default above."""
    df = (
        spark.read.format("csv").option("header", "true")
        .option("inferSchema", "true")
        .load(f"{LANDING}/{table}/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    df.write.format("delta").mode("overwrite").option("mergeSchema", "true") \
        .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_{table}")


for table in TABLES:
    if MODE == "autoloader":
        ingest_autoloader(table)
    else:
        ingest_batch(table)
    count = spark.table(f"{CATALOG}.{SCHEMA}.bronze_{table}").count()
    print(f"bronze_{table}: {count} rows")

# COMMAND ----------
# MAGIC %md
# MAGIC Next: `02_silver_transform` — dedup, data-quality checks, quarantine,
# MAGIC Delta MERGE upsert and the SCD Type 2 customer dimension.
