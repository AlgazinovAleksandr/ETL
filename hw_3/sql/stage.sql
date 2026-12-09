BEGIN;
SET LOCAL TIME ZONE 'UTC';

CREATE TEMP TABLE incoming_stock (
    batch_id text NOT NULL,
    observed_at timestamptz NOT NULL,
    product_id integer PRIMARY KEY CHECK (product_id > 0),
    category text NOT NULL CHECK (btrim(category) <> ''),
    stock integer NOT NULL CHECK (stock >= 0)
) ON COMMIT DROP;

COPY incoming_stock FROM STDIN WITH (FORMAT CSV, HEADER MATCH);
