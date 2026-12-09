DO $$
BEGIN
    -- Ключ проверяем и в фактических данных, а не только в DDL
    IF NOT EXISTS (SELECT 1 FROM mart.category_stock)
       OR EXISTS (
           SELECT batch_id, category FROM mart.category_stock
           GROUP BY batch_id, category HAVING count(*) > 1
       )
       OR EXISTS (
           SELECT 1 FROM mart.category_stock
           WHERE batch_id IS NULL OR observed_at IS NULL OR coalesce(btrim(category), '') = ''
              OR product_count IS NULL OR stock_units IS NULL OR low_stock_count IS NULL
       ) THEN
        RAISE EXCEPTION 'Проверка ключа и обязательных полей не прошла';
    END IF;
    RAISE NOTICE 'OK - ключ и обязательные поля';

    IF EXISTS (
        WITH from_ods AS (
            SELECT d.batch_id, b.observed_at, d.category, count(*) AS product_count,
                   sum(d.stock) AS stock_units,
                   sum(CASE WHEN d.stock < 25 THEN 1 ELSE 0 END) AS low_stock_count
            FROM ods.product_stock_snapshot AS d
            JOIN ods.catalog_batches AS b USING (batch_id)
            GROUP BY d.batch_id, b.observed_at, d.category
        )
        SELECT 1 FROM from_ods AS o
        FULL JOIN mart.category_stock AS m USING (batch_id, category)
        WHERE (m.observed_at, m.product_count, m.stock_units, m.low_stock_count)
              IS DISTINCT FROM (o.observed_at, o.product_count, o.stock_units, o.low_stock_count)
    ) THEN
        RAISE EXCEPTION 'Витрина расходится с деталями ODS';
    END IF;
    RAISE NOTICE 'OK - остатки и счетчики по всем группам совпали с ODS';
END;
$$;

SELECT * FROM mart.category_stock ORDER BY observed_at, category;
