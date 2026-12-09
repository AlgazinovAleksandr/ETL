CREATE SCHEMA ods;
CREATE SCHEMA mart;

CREATE TABLE ods.catalog_batches (
    batch_id text PRIMARY KEY CHECK (btrim(batch_id) <> ''),
    observed_at timestamptz NOT NULL UNIQUE,
    content_sha256 text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE TABLE ods.product_stock_snapshot (
    batch_id text NOT NULL REFERENCES ods.catalog_batches,
    product_id integer NOT NULL CHECK (product_id > 0),
    category text NOT NULL CHECK (btrim(category) <> ''),
    stock integer NOT NULL CHECK (stock >= 0),
    PRIMARY KEY (batch_id, product_id)
);

CREATE TABLE mart.category_stock (
    batch_id text NOT NULL REFERENCES ods.catalog_batches,
    observed_at timestamptz NOT NULL,
    category text NOT NULL CHECK (btrim(category) <> ''),
    product_count bigint NOT NULL CHECK (product_count > 0),
    stock_units bigint NOT NULL CHECK (stock_units >= 0),
    low_stock_count bigint NOT NULL CHECK (low_stock_count BETWEEN 0 AND product_count),
    PRIMARY KEY (batch_id, category)
);

CREATE INDEX category_stock_category_time_idx ON mart.category_stock (category, observed_at);
