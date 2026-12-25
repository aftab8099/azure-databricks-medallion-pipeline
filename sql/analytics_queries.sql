-- Spark SQL analytics + Delta Lake maintenance examples.
-- Catalog/schema: ecommerce_dev.medallion (change to yours).

-- 1. Revenue trend by month
SELECT date_trunc('month', order_date) AS month,
       SUM(delivered_orders)           AS delivered_orders,
       SUM(delivered_revenue)          AS revenue
FROM ecommerce_dev.medallion.gold_daily_sales
GROUP BY 1 ORDER BY 1;

-- 2. Top categories by delivered revenue
SELECT category, total_orders, delivered_revenue, return_rate_pct
FROM ecommerce_dev.medallion.gold_category_performance
ORDER BY delivered_revenue DESC;

-- 3. RFM segment sizes
SELECT rfm_segment, COUNT(*) AS customers, ROUND(SUM(monetary), 2) AS total_spend
FROM ecommerce_dev.medallion.gold_customer_rfm_summary
GROUP BY rfm_segment ORDER BY total_spend DESC;

-- 4. Quarantine reasons (data-quality report)
SELECT quarantine_reason, COUNT(*) AS rows_rejected
FROM ecommerce_dev.medallion.quarantine_orders
GROUP BY quarantine_reason ORDER BY rows_rejected DESC;

-- 5. SCD2: where did a customer live on a given date? (point-in-time join)
SELECT customer_id, city, segment, effective_start, effective_end
FROM ecommerce_dev.medallion.dim_customer
WHERE customer_id = 'C1000'
ORDER BY effective_start;

-- 6. Current customers per city
SELECT city, COUNT(*) AS customers
FROM ecommerce_dev.medallion.dim_customer
WHERE is_current
GROUP BY city ORDER BY customers DESC;

-- ---------------------------------------------------------------------------
-- Delta Lake time travel: read an older version of a table.
-- Every write creates a new version in the transaction log; nothing is
-- overwritten in place. Find versions first, then query one.
-- ---------------------------------------------------------------------------
DESCRIBE HISTORY ecommerce_dev.medallion.silver_orders;

-- SELECT COUNT(*) FROM ecommerce_dev.medallion.silver_orders VERSION AS OF 0;
-- SELECT COUNT(*) FROM ecommerce_dev.medallion.silver_orders
--   TIMESTAMP AS OF '2026-01-01 00:00:00';

-- ---------------------------------------------------------------------------
-- Maintenance: OPTIMIZE compacts small files; liquid clustering keeps data
-- organised by the columns you filter on. VACUUM deletes files no longer
-- referenced by the log.
-- SAFETY: never VACUUM with retention below 7 days (168 hours) unless you
-- are sure no reader/time-travel query needs those files — Delta refuses
-- shorter retention by default for exactly this reason.
-- ---------------------------------------------------------------------------
ALTER TABLE ecommerce_dev.medallion.gold_daily_sales CLUSTER BY (order_date);
OPTIMIZE ecommerce_dev.medallion.silver_orders;
-- VACUUM ecommerce_dev.medallion.silver_orders RETAIN 168 HOURS;
