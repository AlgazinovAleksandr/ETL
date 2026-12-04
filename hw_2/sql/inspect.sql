\pset pager off
SET TIME ZONE 'UTC';

SELECT batch.batch_id, batch.observed_at, batch.content_sha256,
    batch.row_count AS expected_count, count(rows.row_number) AS raw_count,
    count(DISTINCT rows.payload ->> 'id') AS unique_raw_ids
FROM raw.catalog_batches AS batch
LEFT JOIN raw.product_rows AS rows USING (batch_id)
GROUP BY batch.batch_id
ORDER BY batch.observed_at, batch.batch_id;

SELECT batch_id, observed_at, inserted_ids, updated_ids, deleted_ids, unchanged_count
FROM ods.applied_batches
ORDER BY observed_at;

SELECT count(*) AS ods_count, count(DISTINCT product_id) AS unique_ods_ids,
    encode(sha256(convert_to(coalesce(string_agg(
        to_jsonb(products)::TEXT, E'\n' ORDER BY product_id
    ), ''), 'UTF8')), 'hex') AS ods_sha256
FROM ods.products AS products;

SELECT product_id, title, category, price, discounted_price, rating,
    rating_percentile, rating_segment, category_size
FROM ods.products_ranked
ORDER BY product_id;

SELECT count(*) AS history_count, count(*) FILTER (WHERE is_current) AS current_count,
    encode(sha256(convert_to(coalesce(string_agg(
        to_jsonb(history)::TEXT, E'\n' ORDER BY product_id, valid_from
    ), ''), 'UTF8')), 'hex') AS history_sha256
FROM ods.product_history AS history;

SELECT product_id, title, price, rating, stock, valid_from, valid_to,
    is_current, start_batch_id, end_batch_id
FROM ods.product_history
ORDER BY product_id, valid_from;
