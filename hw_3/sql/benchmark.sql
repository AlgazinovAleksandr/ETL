\pset pager off
BEGIN;
SET LOCAL TIME ZONE 'UTC';

-- На шести строках оптимизировать нечего, увеличиваем только тестовый набор
CREATE TEMP TABLE bench_category_stock (LIKE mart.category_stock INCLUDING CONSTRAINTS);
ALTER TABLE bench_category_stock ADD PRIMARY KEY (batch_id, category);

INSERT INTO bench_category_stock
SELECT 'snapshot_' || day_no,
       timestamptz '2026-01-01 05:49:57+00' + day_no * interval '1 day',
       CASE WHEN category_no = 1 THEN 'beauty' ELSE 'category_' || category_no END,
       5, 150 + (day_no * category_no) % 500, 1
FROM generate_series(0, 364) AS day_no
CROSS JOIN generate_series(1, 100) AS category_no;
ANALYZE bench_category_stock;
SELECT count(*) AS benchmark_rows FROM bench_category_stock;

-- Тот же запрос графика, только подставили значения фильтров
CREATE TEMP VIEW bench_trend AS
SELECT observed_at AS time, sum(stock_units) AS stock_units
FROM bench_category_stock
WHERE category IN ('beauty')
  AND observed_at BETWEEN timestamptz '2026-06-01 00:00:00+00'
                      AND timestamptz '2026-06-30 23:59:59+00'
GROUP BY observed_at
ORDER BY observed_at;

CREATE TEMP TABLE trend_before AS TABLE bench_trend;
\echo До индекса
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM bench_trend;

CREATE INDEX ON bench_category_stock (category, observed_at);
ANALYZE bench_category_stock;
\echo После индекса
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM bench_trend;

DO $$
BEGIN
    IF EXISTS (
        (TABLE trend_before EXCEPT ALL TABLE bench_trend)
        UNION ALL
        (TABLE bench_trend EXCEPT ALL TABLE trend_before)
    ) THEN
        RAISE EXCEPTION 'Индекс поменял результат запроса';
    END IF;
    RAISE NOTICE 'OK - результаты запроса до и после индекса совпали';
END;
$$;

SELECT count(*) AS trend_points FROM bench_trend;
ROLLBACK;
