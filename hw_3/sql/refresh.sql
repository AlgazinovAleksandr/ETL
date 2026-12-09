CREATE TEMP TABLE incoming_batch ON COMMIT DROP AS
SELECT :'batch_id' AS batch_id, min(observed_at) AS observed_at,
       :'content_sha256' AS content_sha256
FROM incoming_stock;

-- По одному обновлению за раз. Иначе можно принять две разные версии одного CSV
SELECT pg_advisory_xact_lock(394416, 3) AS refresh_lock \gset

DO $$
BEGIN
    IF (SELECT count(DISTINCT (batch_id, observed_at)) FROM incoming_stock) <> 1
       OR EXISTS (
           SELECT 1 FROM incoming_stock
           WHERE batch_id <> (SELECT batch_id FROM incoming_batch)
       ) THEN
        RAISE EXCEPTION 'Ожидался один непустой снимок с тем же batch_id, что у файла';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM ods.catalog_batches AS saved
        JOIN incoming_batch AS fresh USING (batch_id)
        WHERE saved.content_sha256 <> fresh.content_sha256
    ) THEN
        RAISE EXCEPTION 'Снимок уже загружен, а CSV изменился';
    END IF;
END;
$$;

WITH new_batch AS (
    INSERT INTO ods.catalog_batches (batch_id, observed_at, content_sha256)
    SELECT batch_id, observed_at, content_sha256 FROM incoming_batch
    ON CONFLICT (batch_id) DO NOTHING
    RETURNING batch_id, observed_at
), new_details AS (
    INSERT INTO ods.product_stock_snapshot (batch_id, product_id, category, stock)
    SELECT s.batch_id, s.product_id, s.category, s.stock
    FROM incoming_stock AS s
    JOIN new_batch USING (batch_id)
    RETURNING batch_id, category, stock
), new_groups AS (
    -- Same CSV, zero new groups. Ура, старые дни не пересчитываем
    INSERT INTO mart.category_stock (
        batch_id, observed_at, category, product_count, stock_units, low_stock_count
    )
    SELECT batch_id, observed_at, category,
           count(*), sum(stock), count(*) FILTER (WHERE stock < 25)
    FROM new_details
    JOIN new_batch USING (batch_id)
    GROUP BY batch_id, observed_at, category
    RETURNING batch_id
)
SELECT (SELECT count(*) FROM new_batch) AS new_batches,
       (SELECT count(*) FROM new_details) AS new_ods_rows,
       (SELECT count(*) FROM new_groups) AS new_mart_rows;
