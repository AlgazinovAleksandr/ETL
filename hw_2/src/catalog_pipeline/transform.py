import json
import logging
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow.exceptions import AirflowFailException

from catalog_pipeline.database import PROJECT_ROOT, database_config


logger = logging.getLogger(__name__)
DBT_BIN = '/home/airflow/dbt-venv/bin/dbt'


def build_batch(batch_id):
    connection = database_config()
    project_dir = PROJECT_ROOT / 'dbt'
    mapping = {
        'host': 'DBT_HOST', 'port': 'DBT_PORT', 'user': 'DBT_USER',
        'password': 'DBT_PASSWORD', 'dbname': 'DBT_DBNAME',
    }
    env = os.environ.copy()
    for harley, variable in mapping.items():
        env[variable] = str(connection[harley])
    env['DBT_ENV_SECRET_PASSWORD'] = env['DBT_PASSWORD']
    env['DBT_SEND_ANONYMOUS_USAGE_STATS'] = 'false'
    env['DBT_USE_COLORS'] = 'false'

    with TemporaryDirectory(prefix='catalog-dbt-') as scratch:
        # A tiny folder for dbt's feelings. DAG source stays clean
        env['DBT_TARGET_PATH'] = str(Path(scratch) / 'target')
        env['DBT_LOG_PATH'] = str(Path(scratch) / 'logs')
        command = [
            DBT_BIN, 'build', '--project-dir', str(project_dir), '--profiles-dir', str(project_dir),
            '--vars', json.dumps({'batch_id': batch_id}),
        ]
        logger.info(f'dbt build batch={batch_id}')
        otvet = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    logger.info(otvet.stdout.rstrip())
    if otvet.returncode:
        raise AirflowFailException(f'dbt build для пакета {batch_id} завершился с кодом {otvet.returncode}')

    logger.info(f'Пакет {batch_id} прошел проверки. ПОГНАЛИ ДАЛЬШЕ')
    # logger.info('OMG неужели эта домашка скоро закончится...')
    return batch_id
