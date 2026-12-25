# Resume bullets — Azure Databricks Medallion Pipeline

Paste-ready, honest numbers only (synthetic data, locally verified;
live Databricks deployment is the next step — say so if asked).

- Built a medallion-architecture (bronze/silver/gold) data pipeline for
  e-commerce sales on Azure Databricks: Auto Loader ingests CSV files from
  ADLS Gen2 into bronze Delta tables in Unity Catalog with checkpointing and
  schema evolution.
- Implemented PySpark silver-layer transformations — window-function
  deduplication, data-quality checks quarantining 125 of 6,125 raw orders
  with reason codes, and idempotent Delta MERGE upserts into silver_orders.
- Modelled an SCD Type 2 customer dimension (600 customers, 65 history
  versions from city changes) and gold Delta aggregates (daily sales,
  category performance, customer RFM) covering ₹1.15 crore of synthetic
  delivered revenue; logic verified locally with 14 pytest tests.
