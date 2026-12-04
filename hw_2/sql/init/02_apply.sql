CREATE FUNCTION ods.apply_catalog_batch(requested_batch_id TEXT)
RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE
    batch raw.catalog_batches%ROWTYPE;
    previous_digest TEXT;
    watermark TIMESTAMPTZ;
    candidate_count INTEGER;
    distinct_count INTEGER;
    wrong_batch_count INTEGER;
    inserted_ids INTEGER[];
    updated_ids INTEGER[];
    deleted_ids INTEGER[];
    unchanged_count INTEGER;
BEGIN
    -- Один автор актуального снимка, даже при ручном вызове из psql
    PERFORM pg_advisory_xact_lock(394416, 1);
    SELECT * INTO STRICT batch FROM raw.catalog_batches WHERE batch_id = requested_batch_id;

    SELECT content_sha256 INTO previous_digest
    FROM ods.applied_batches WHERE batch_id = requested_batch_id;

    IF FOUND THEN
        IF previous_digest IS DISTINCT FROM batch.content_sha256 THEN
            RAISE EXCEPTION 'Пакет % уже применен с другой контрольной суммой', requested_batch_id
                USING ERRCODE = '22023';
        END IF;
        RETURN jsonb_build_object(
            'batch_id', requested_batch_id, 'status', 'replay',
            'inserted_ids', ARRAY[]::INTEGER[], 'updated_ids', ARRAY[]::INTEGER[],
            'deleted_ids', ARRAY[]::INTEGER[], 'unchanged_count', batch.row_count
        );
    END IF;

    SELECT max(observed_at) INTO watermark FROM ods.applied_batches;
    IF watermark IS NOT NULL AND batch.observed_at <= watermark THEN
        RAISE EXCEPTION 'Пакет % опоздал: время % не позже границы %',
            requested_batch_id, batch.observed_at, watermark
            USING ERRCODE = '22023';
    END IF;

    LOCK TABLE work.batch_products IN SHARE MODE;
    SELECT count(*), count(DISTINCT product_id),
        count(*) FILTER (WHERE batch_id IS DISTINCT FROM requested_batch_id)
    INTO candidate_count, distinct_count, wrong_batch_count
    FROM work.batch_products;

    IF candidate_count <> batch.row_count OR distinct_count <> batch.row_count OR wrong_batch_count <> 0 THEN
        RAISE EXCEPTION 'Рабочая таблица не соответствует входному пакету %', requested_batch_id
            USING ERRCODE = '22023';
    END IF;

    WITH delta AS (
        SELECT coalesce(incoming.product_id, current.product_id) AS product_id,
            CASE
                WHEN current.product_id IS NULL THEN 'insert'
                WHEN incoming.product_id IS NULL THEN 'delete'
                WHEN ROW(incoming.title, incoming.category, incoming.brand, incoming.price,
                         incoming.discount_percentage, incoming.discounted_price, incoming.rating,
                         incoming.stock, incoming.width, incoming.height, incoming.depth)
                     IS DISTINCT FROM
                     ROW(current.title, current.category, current.brand, current.price,
                         current.discount_percentage, current.discounted_price, current.rating,
                         current.stock, current.width, current.height, current.depth) THEN 'update'
                ELSE 'same'
            END AS change_type
        FROM work.batch_products AS incoming
        FULL JOIN ods.products AS current USING (product_id)
    )
    SELECT
        coalesce(array_agg(product_id ORDER BY product_id) FILTER (WHERE change_type = 'insert'), '{}'),
        coalesce(array_agg(product_id ORDER BY product_id) FILTER (WHERE change_type = 'update'), '{}'),
        coalesce(array_agg(product_id ORDER BY product_id) FILTER (WHERE change_type = 'delete'), '{}'),
        count(*) FILTER (WHERE change_type = 'same')
    INTO inserted_ids, updated_ids, deleted_ids, unchanged_count
    FROM delta;

    -- Close first, open second. Иначе exclusion constraint скажет OMG NO
    UPDATE ods.product_history
    SET valid_to = batch.observed_at, end_batch_id = requested_batch_id
    WHERE is_current AND product_id = ANY(updated_ids || deleted_ids);

    DELETE FROM ods.products WHERE product_id = ANY(deleted_ids);

    INSERT INTO ods.products (
        product_id, title, category, brand, price, discount_percentage, discounted_price,
        rating, stock, width, height, depth
    )
    SELECT product_id, title, category, brand, price, discount_percentage, discounted_price,
        rating, stock, width, height, depth
    FROM work.batch_products WHERE product_id = ANY(inserted_ids || updated_ids)
    ON CONFLICT (product_id) DO UPDATE SET
        title = EXCLUDED.title, category = EXCLUDED.category, brand = EXCLUDED.brand,
        price = EXCLUDED.price, discount_percentage = EXCLUDED.discount_percentage,
        discounted_price = EXCLUDED.discounted_price, rating = EXCLUDED.rating,
        stock = EXCLUDED.stock, width = EXCLUDED.width, height = EXCLUDED.height,
        depth = EXCLUDED.depth;

    INSERT INTO ods.product_history (
        product_id, title, category, brand, price, discount_percentage, discounted_price,
        rating, stock, width, height, depth, valid_from, start_batch_id
    )
    SELECT product_id, title, category, brand, price, discount_percentage, discounted_price,
        rating, stock, width, height, depth, batch.observed_at, requested_batch_id
    FROM ods.products WHERE product_id = ANY(inserted_ids || updated_ids);

    IF (SELECT count(*) FROM ods.products) <> batch.row_count THEN
        RAISE EXCEPTION 'Размер актуального каталога не совпадает с пакетом %', requested_batch_id;
    END IF;

    INSERT INTO ods.applied_batches (
        batch_id, observed_at, content_sha256, inserted_ids, updated_ids, deleted_ids, unchanged_count
    ) VALUES (
        requested_batch_id, batch.observed_at, batch.content_sha256,
        inserted_ids, updated_ids, deleted_ids, unchanged_count
    );

    RETURN jsonb_build_object(
        'batch_id', requested_batch_id, 'status', 'applied',
        'inserted_ids', inserted_ids, 'updated_ids', updated_ids,
        'deleted_ids', deleted_ids, 'unchanged_count', unchanged_count
    );
END;
$$;
