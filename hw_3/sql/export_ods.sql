-- Запускать в warehouse из ДЗ2 с параметром batch_id=a или batch_id=b
SET TIME ZONE 'UTC';

COPY (
    SELECT b.batch_id, b.observed_at, h.product_id, h.category, h.stock
    FROM ods.applied_batches AS b
    JOIN ods.product_history AS h
      ON h.valid_from <= b.observed_at
     AND (h.valid_to IS NULL OR b.observed_at < h.valid_to)
    WHERE b.batch_id = :'batch_id'
    ORDER BY h.product_id
) TO STDOUT WITH (FORMAT CSV, HEADER true);
