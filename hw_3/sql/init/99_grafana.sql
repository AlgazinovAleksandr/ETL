\getenv reader_password GRAFANA_DB_PASSWORD

CREATE ROLE grafana_reader LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE warehouse TO grafana_reader;
GRANT USAGE ON SCHEMA mart TO grafana_reader;
GRANT SELECT ON mart.category_stock TO grafana_reader;
