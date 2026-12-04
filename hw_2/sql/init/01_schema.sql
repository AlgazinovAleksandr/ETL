CREATE SCHEMA raw;
CREATE SCHEMA work;
CREATE SCHEMA ods;
CREATE EXTENSION btree_gist;

CREATE TABLE raw.catalog_batches (
    batch_id TEXT PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    row_count INTEGER NOT NULL CHECK (row_count > 0)
);

CREATE TABLE raw.product_rows (
    batch_id TEXT NOT NULL REFERENCES raw.catalog_batches (batch_id),
    row_number INTEGER NOT NULL CHECK (row_number > 0),
    payload JSONB NOT NULL,
    PRIMARY KEY (batch_id, row_number)
);

CREATE TABLE ods.products (
    product_id INTEGER PRIMARY KEY CHECK (product_id > 0),
    title TEXT NOT NULL CHECK (btrim(title) <> ''),
    category TEXT NOT NULL CHECK (btrim(category) <> ''),
    brand TEXT,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    discount_percentage NUMERIC(5, 2) NOT NULL CHECK (discount_percentage BETWEEN 0 AND 100),
    discounted_price NUMERIC(12, 2) NOT NULL CHECK (discounted_price BETWEEN 0 AND price),
    rating NUMERIC(3, 2) NOT NULL CHECK (rating BETWEEN 0 AND 5),
    stock INTEGER NOT NULL CHECK (stock >= 0),
    width NUMERIC(10, 2) NOT NULL CHECK (width >= 0),
    height NUMERIC(10, 2) NOT NULL CHECK (height >= 0),
    depth NUMERIC(10, 2) NOT NULL CHECK (depth >= 0)
);

CREATE TABLE ods.product_history (
    LIKE ods.products INCLUDING CONSTRAINTS,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    is_current BOOLEAN GENERATED ALWAYS AS (valid_to IS NULL) STORED,
    start_batch_id TEXT NOT NULL REFERENCES raw.catalog_batches (batch_id),
    end_batch_id TEXT REFERENCES raw.catalog_batches (batch_id),
    PRIMARY KEY (product_id, valid_from),
    CHECK (valid_to IS NULL OR valid_from < valid_to),
    CHECK ((valid_to IS NULL) = (end_batch_id IS NULL)),
    EXCLUDE USING gist (product_id WITH =, tstzrange(valid_from, valid_to, '[)') WITH &&)
);

CREATE UNIQUE INDEX one_current_version ON ods.product_history (product_id) WHERE is_current;

CREATE TABLE ods.applied_batches (
    batch_id TEXT PRIMARY KEY REFERENCES raw.catalog_batches (batch_id),
    observed_at TIMESTAMPTZ NOT NULL UNIQUE,
    content_sha256 TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    inserted_ids INTEGER[] NOT NULL,
    updated_ids INTEGER[] NOT NULL,
    deleted_ids INTEGER[] NOT NULL,
    unchanged_count INTEGER NOT NULL CHECK (unchanged_count >= 0)
);

-- Перцентиль зависит от соседей. Не превращаем соседей в новую SCD2 версию
CREATE VIEW ods.products_ranked AS
WITH ranks AS (
    SELECT products.*,
        count(*) OVER (PARTITION BY category) AS category_size,
        rank() OVER (PARTITION BY category ORDER BY rating) - 1 AS lower_count,
        count(*) OVER (PARTITION BY category, rating) AS equal_count,
        min(rating) OVER (PARTITION BY category) AS min_rating,
        max(rating) OVER (PARTITION BY category) AS max_rating
    FROM ods.products AS products
), normalized AS (
    SELECT ranks.*,
        100 * lower_count + 50 * equal_count AS numerator,
        min_rating <> max_rating AS comparable
    FROM ranks
)
SELECT product_id, title, category, brand, price, discount_percentage, discounted_price,
    rating, stock, width, height, depth,
    CASE WHEN comparable THEN round(numerator::NUMERIC / category_size, 2) END AS rating_percentile,
    CASE
        WHEN NOT comparable THEN 'not comparable'
        WHEN numerator >= 80 * category_size THEN 'top20%'
        WHEN numerator >= 50 * category_size THEN 'top50%'
        ELSE 'not ranked high'
    END AS rating_segment,
    category_size
FROM normalized;
