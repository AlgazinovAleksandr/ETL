# Граф catalog_etl из Airflow

Связи из [экспорта Airflow](catalog_etl.dot).

```mermaid
flowchart LR
    apply_changes --> verify_result
    dbt_build --> apply_changes
    extract_to_raw --> dbt_build
```
