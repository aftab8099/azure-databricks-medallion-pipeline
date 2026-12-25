-- Unity Catalog DDL for the medallion pipeline.
-- Three-level namespace: <catalog>.<schema>.<table>
-- Replace ecommerce_dev with your catalog. Run in a Databricks SQL editor
-- or notebook. Tables are normally created by the notebooks; this file
-- documents the intended schema and constraints.

CREATE CATALOG IF NOT EXISTS ecommerce_dev;
CREATE SCHEMA IF NOT EXISTS ecommerce_dev.medallion;

-- Silver orders: one row per valid order, upserted by Delta MERGE.
CREATE TABLE IF NOT EXISTS ecommerce_dev.medallion.silver_orders (
    order_id        STRING        NOT NULL,
    customer_id     STRING        NOT NULL,
    product_id      STRING        NOT NULL,
    order_date      DATE          NOT NULL,
    quantity        INT           NOT NULL,
    unit_price      DECIMAL(12,2),
    discount_amount DECIMAL(12,2),
    shipping_amount DECIMAL(12,2),
    total_amount    DECIMAL(12,2) NOT NULL,
    status          STRING        NOT NULL,
    payment_method  STRING,
    _ingested_at    TIMESTAMP,
    _source_file    STRING,
    CONSTRAINT chk_quantity_positive CHECK (quantity > 0),
    CONSTRAINT chk_amount_positive   CHECK (total_amount > 0),
    CONSTRAINT chk_status_valid      CHECK (status IN ('delivered','shipped','cancelled','returned'))
)
USING DELTA
COMMENT 'Cleaned e-commerce orders (silver layer), MERGE-upserted on order_id';

-- SCD Type 2 customer dimension: full history, one current row per customer.
CREATE TABLE IF NOT EXISTS ecommerce_dev.medallion.dim_customer (
    customer_id     STRING  NOT NULL,
    customer_name   STRING,
    city            STRING,
    segment         STRING,
    effective_start DATE    NOT NULL,
    effective_end   DATE    NOT NULL,  -- 9999-12-31 while current
    is_current      BOOLEAN NOT NULL
)
USING DELTA
COMMENT 'SCD Type 2 customer dimension';

-- Quarantine: bad rows kept with the rule they failed, never deleted.
CREATE TABLE IF NOT EXISTS ecommerce_dev.medallion.quarantine_orders (
    order_id          STRING,
    customer_id       STRING,
    product_id        STRING,
    quarantine_reason STRING,
    _quarantined_at   TIMESTAMP
)
USING DELTA
COMMENT 'Orders rejected by silver DQ checks, with reason codes';

-- Gold tables are written by notebooks/03_gold_aggregates.py:
--   gold_daily_sales, gold_category_performance,
--   gold_customer_rfm_summary, gold_returns_summary
