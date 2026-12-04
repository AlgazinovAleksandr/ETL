#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

project=${1:-etl-hw2}
compose=(docker compose --project-name "$project")
dag_id=catalog_etl

warehouse_sql() {
    "${compose[@]}" exec -T warehouse psql -X -v ON_ERROR_STOP=1 -At -U catalog -d warehouse -c "$1"
}

dag_state() {
    "${compose[@]}" exec -T metadata psql -X -v ON_ERROR_STOP=1 -At -U airflow -d airflow \
        -c "SELECT state FROM dag_run WHERE dag_id = '$dag_id' AND run_id = '$1'"
}

snapshot_signature() {
    warehouse_sql "SELECT md5(coalesce(jsonb_agg(to_jsonb(p) ORDER BY product_id)::text, '[]'))
                      FROM ods.products_ranked p;
                   SELECT md5(coalesce(jsonb_agg(to_jsonb(h) ORDER BY product_id, valid_from)::text, '[]'))
                      FROM ods.product_history h;"
}

show_result() {
    warehouse_sql "SELECT 'raw_rows=' || COALESCE(string_agg(batch_id || ':' || row_count, ', ' ORDER BY batch_id), '')
                      FROM raw.catalog_batches;
                   SELECT format('ods_rows=%s, unique_ids=%s', count(*), count(DISTINCT product_id)) FROM ods.products;
                   SELECT format('history_versions=%s, current_versions=%s', count(*), count(*) FILTER (WHERE is_current))
                      FROM ods.product_history;
                   SELECT 'applied=' || string_agg(batch_id, ', ' ORDER BY observed_at) FROM ods.applied_batches;"
    echo 'Signatures (ODS and SCD2):'
    snapshot_signature
}

run_batch() {
    local run_id=$1 batch_id=$2 expected=$3 state=''
    printf '\n%s (batch_id=%s)\n' "$run_id" "$batch_id"
    "${compose[@]}" exec -T airflow-scheduler airflow dags trigger "$dag_id" \
        --run-id "$run_id" --conf "{\"batch_id\":\"$batch_id\"}" >/dev/null
    for harley in {1..100}; do
        state=$(dag_state "$run_id")
        case "$state" in
            success|failed) break ;;
        esac
        sleep 3
    done
    printf 'DAG %s: %s\n' "$run_id" "${state:-missing}"
    "${compose[@]}" exec -T metadata psql -X -v ON_ERROR_STOP=1 -U airflow -d airflow \
        -c "SELECT task_id, state FROM task_instance WHERE dag_id = '$dag_id' AND run_id = '$run_id' ORDER BY task_id;"
    if [[ "$state" != "$expected" ]]; then
        echo "Expected $expected, got ${state:-missing}" >&2
        return 1
    fi
    show_result
}

if [[ $(warehouse_sql 'SELECT count(*) FROM raw.catalog_batches') != 0 ]]; then
    echo 'Use a fresh Compose project for the A -> B -> repeat -> bad demonstration' >&2
    exit 1
fi

run_batch demo_a a success
[[ $(warehouse_sql 'SELECT count(*) FROM ods.products') == 15 ]]
run_batch demo_b b success
[[ $(warehouse_sql "SELECT inserted_ids || updated_ids || deleted_ids FROM ods.applied_batches WHERE batch_id = 'b'") == '{10001,1,5}' ]]
after_b=$(snapshot_signature)
run_batch demo_b_repeat b success
[[ $(snapshot_signature) == "$after_b" ]]
run_batch demo_bad bad failed
[[ $(snapshot_signature) == "$after_b" ]]
[[ $(warehouse_sql "SELECT count(*) FROM ods.applied_batches WHERE batch_id = 'bad'") == 0 ]]

printf '\n%s\n' 'Increment, history and quality rules verified'
"${compose[@]}" exec -T warehouse psql -X -v ON_ERROR_STOP=1 -U catalog -d warehouse < sql/inspect.sql
