FROM apache/airflow:2.10.5-python3.12

COPY --chown=airflow:root requirements.txt /tmp/catalog-requirements.txt
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/catalog-requirements.txt
