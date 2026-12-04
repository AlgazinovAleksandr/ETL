import json
import logging

from airflow.exceptions import AirflowFailException
from psycopg2.errors import InvalidParameterValue

from catalog_pipeline.database import warehouse_cursor


logger = logging.getLogger(__name__)


def publish_batch(batch_id):
    try:
        with warehouse_cursor() as cursor:
            cursor.execute('SELECT ods.apply_catalog_batch(%s)', (batch_id,)) # I have some vscode substitutors flashbacks
            raznica, = cursor.fetchone()
    except InvalidParameterValue as error:
        raise AirflowFailException(error.diag.message_primary) from error

    logger.info(f'ODS changes {json.dumps(raznica, sort_keys=True)}')
    return batch_id


def check_batch(batch_id):
    with warehouse_cursor() as cursor:
        cursor.execute('SELECT ods.verify_catalog_batch(%s)', (batch_id,))
        sverka, = cursor.fetchone()

    logger.info(f'ODS verification {json.dumps(sverka, sort_keys=True)}')
    return sverka
