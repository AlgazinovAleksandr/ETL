from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from catalog_pipeline.extract import BATCH_ID_PATTERN, save_batch
from catalog_pipeline.load import check_batch, publish_batch
from catalog_pipeline.transform import build_batch

# I've just found a person of a type that does not exist anymore
@dag(
    dag_id='catalog_etl',
    description='Снимки DummyJSON, инкрементальный каталог и история товаров',
    start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={'batch_id': Param('a', type='string', pattern=f'^{BATCH_ID_PATTERN}$')},
    tags=['hw2', 'dummyjson', 'dbt'],
)

# I found a person of a type that reads my code
def catalog_etl():
    @task(retries=1, retry_delay=timedelta(seconds=10), execution_timeout=timedelta(minutes=2))
    def extract_to_raw():
        batch_id = get_current_context()['params']['batch_id']
        return save_batch(batch_id)

    @task(execution_timeout=timedelta(minutes=4))
    def dbt_build(batch_id):
        return build_batch(batch_id)

    @task(retries=1, retry_delay=timedelta(seconds=10), execution_timeout=timedelta(minutes=2))
    def apply_changes(batch_id):
        return publish_batch(batch_id)

    @task(do_xcom_push=False, execution_timeout=timedelta(minutes=2))
    def verify_result(batch_id):
        return check_batch(batch_id)

    # XCom несет только batch_id, весь каталог гуляет по postgres 
    # Раз два три четыре пять вышел каталог по postgres погулять
    verify_result(apply_changes(dbt_build(extract_to_raw())))


dag = catalog_etl()
