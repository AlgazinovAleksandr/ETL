-- Сверка с Grafana по деталям: category=beauty и такой же интервал UTC
\pset pager off
SET TIME ZONE 'UTC';

WITH selected AS (
    SELECT batch_id, observed_at FROM ods.catalog_batches
    WHERE observed_at BETWEEN :'from'::timestamptz AND :'to'::timestamptz
    ORDER BY observed_at DESC LIMIT 1
)
SELECT b.batch_id, b.observed_at, d.category, sum(d.stock) AS kpi_stock_units,
       count(*) AS product_count, count(*) FILTER (WHERE d.stock < 25) AS low_stock_count,
       round(100.0 * count(*) FILTER (WHERE d.stock < 25) / count(*), 2) AS low_stock_percent
FROM selected AS b
JOIN ods.product_stock_snapshot AS d USING (batch_id)
WHERE d.category = :'category'
GROUP BY b.batch_id, b.observed_at, d.category;

SELECT b.observed_at, sum(d.stock) AS trend_stock_units
FROM ods.product_stock_snapshot AS d
JOIN ods.catalog_batches AS b USING (batch_id)
WHERE d.category = :'category'
  AND b.observed_at BETWEEN :'from'::timestamptz AND :'to'::timestamptz
GROUP BY b.observed_at
ORDER BY b.observed_at;
