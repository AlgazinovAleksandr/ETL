CREATE FUNCTION ods.verify_catalog_batch(requested_batch_id TEXT)
RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE
    latest_batch_id TEXT;
    expected_count INTEGER;
    product_count INTEGER;
    unique_count INTEGER;
    version_count INTEGER;
    current_versions INTEGER;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(394416, 1);

    IF NOT EXISTS (SELECT 1 FROM ods.applied_batches WHERE batch_id = requested_batch_id) THEN
        RAISE EXCEPTION 'Пакет % не применен', requested_batch_id;
    END IF;

    SELECT batch_id INTO STRICT latest_batch_id FROM ods.applied_batches ORDER BY observed_at DESC LIMIT 1;
    SELECT row_count INTO STRICT expected_count FROM raw.catalog_batches WHERE batch_id = latest_batch_id;
    SELECT count(*), count(DISTINCT product_id) INTO product_count, unique_count FROM ods.products;
    SELECT count(*), count(*) FILTER (WHERE is_current)
    INTO version_count, current_versions FROM ods.product_history;

    IF product_count <> expected_count OR unique_count <> product_count OR current_versions <> product_count THEN
        RAISE EXCEPTION 'Число строк или уникальных ключей не совпадает с актуальным пакетом %', latest_batch_id;
    END IF;

    IF EXISTS (
        SELECT 1 FROM ods.products AS current
        FULL JOIN (SELECT * FROM ods.product_history WHERE is_current) AS history USING (product_id)
        WHERE to_jsonb(current) IS DISTINCT FROM to_jsonb(history) -
            ARRAY['valid_from', 'valid_to', 'is_current', 'start_batch_id', 'end_batch_id']
    ) THEN
        RAISE EXCEPTION 'Актуальные версии истории расходятся с ods.products';
    END IF;

    -- Старый повтор проверяем относительно последнего принятого каталога
    IF requested_batch_id = latest_batch_id THEN
        LOCK TABLE work.batch_products IN SHARE MODE;
        IF EXISTS (
            SELECT 1 FROM ods.products AS current
            FULL JOIN work.batch_products AS incoming USING (product_id)
            WHERE incoming.batch_id IS DISTINCT FROM latest_batch_id
                OR ROW(current.product_id, current.title, current.category, current.brand, current.price,
                       current.discount_percentage, current.discounted_price, current.rating,
                       current.stock, current.width, current.height, current.depth)
                   IS DISTINCT FROM
                   ROW(incoming.product_id, incoming.title, incoming.category, incoming.brand, incoming.price,
                       incoming.discount_percentage, incoming.discounted_price, incoming.rating,
                       incoming.stock, incoming.width, incoming.height, incoming.depth)
        ) THEN
            RAISE EXCEPTION 'Результат не совпадает с типизированным входом %', latest_batch_id;
        END IF;
    END IF;

    RETURN jsonb_build_object(
        'batch_id', requested_batch_id, 'latest_batch_id', latest_batch_id,
        'product_count', product_count, 'unique_product_count', unique_count,
        'history_versions', version_count, 'current_versions', current_versions
    );
END;
$$;
