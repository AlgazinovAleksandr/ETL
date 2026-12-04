from contextlib import closing, contextmanager
from pathlib import Path

import psycopg2
from airflow.hooks.base import BaseHook


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def database_config():
    connection = BaseHook.get_connection('catalog_postgres')
    return {
        'host': connection.host,
        'port': connection.port or 5432,
        'dbname': connection.schema,
        'user': connection.login,
        'password': connection.password,
    }


@contextmanager
def warehouse_cursor():
    with closing(psycopg2.connect(**database_config(), connect_timeout=10)) as db:
        with db, db.cursor() as cursor:
            yield cursor
