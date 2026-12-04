import hashlib
import json
import logging
import re
from datetime import datetime, timedelta

from airflow.exceptions import AirflowFailException

from catalog_pipeline.database import PROJECT_ROOT, warehouse_cursor

logger = logging.getLogger(__name__)
BATCH_ID_PATTERN = '[a-z][a-z0-9_-]{0,31}'
MANIFEST_FIELDS = ('batch_id', 'observed_at', 'expected_count', 'products')

def read_batch(batch_id):
    if not isinstance(batch_id, str) or re.fullmatch(BATCH_ID_PATTERN, batch_id) is None:
        raise AirflowFailException('batch_id должен содержать только строчные ASCII буквы, цифры, дефис или подчеркивание')

    path = PROJECT_ROOT / 'sample_data' / f'{batch_id}.json'
    if not path.is_file():
        raise AirflowFailException(f'Для пакета {batch_id} нет входного файла')

    source_bytes = path.read_bytes()
    source_text = source_bytes.decode('utf-8')
    paket = json.loads(source_text)
    if not isinstance(paket, dict):
        raise AirflowFailException('Ожидался JSON объект с метаданными пакета')

    propuski = [batman for batman in MANIFEST_FIELDS if batman not in paket] # BATMAN (althought I kinda like Joker more)
    if propuski:
        raise AirflowFailException(f'В заголовке пакета не хватает полей {propuski}')
    if paket['batch_id'] != batch_id:
        raise AirflowFailException(f'batch_id во входном файле не совпадает с {batch_id}')

    observed_at = datetime.fromisoformat(paket['observed_at'])
    if observed_at.utcoffset() != timedelta(0):
        raise AirflowFailException(f'Для пакета {batch_id} время наблюдения должно быть в UTC')

    expected_count = paket['expected_count']
    products = paket['products']
    if (type(expected_count) is not int or expected_count < 1
            or not isinstance(products, list) or len(products) != expected_count):
        raise AirflowFailException(f'Для пакета {batch_id} ожидался непустой массив из expected_count товаров')

    digest = hashlib.sha256(source_bytes).hexdigest()
    return source_text, observed_at, expected_count, digest


def save_batch(batch_id):
    source_text, observed_at, expected_count, digest = read_batch(batch_id)
    with warehouse_cursor() as cursor:
        cursor.execute('''
            INSERT INTO raw.catalog_batches (batch_id, observed_at, content_sha256, row_count)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (batch_id) DO NOTHING
            RETURNING batch_id
        ''', (batch_id, observed_at, digest, expected_count))
        saved = cursor.fetchone() is not None
        if saved:
            # JSON разбирает postgres, поэтому числа в raw не проходят через float
            cursor.execute('''
                INSERT INTO raw.product_rows (batch_id, row_number, payload)
                SELECT %s, row_number::INTEGER, payload
                FROM jsonb_array_elements(%s::JSONB -> 'products') WITH ORDINALITY
                    AS product_rows(payload, row_number)
            ''', (batch_id, source_text))
        else:
            cursor.execute('SELECT content_sha256 FROM raw.catalog_batches WHERE batch_id = %s', (batch_id,))
            stored_digest, = cursor.fetchone()
            if stored_digest != digest:
                raise AirflowFailException(f'Пакет {batch_id} уже сохранен с другой контрольной суммой')

    status = 'stored' if saved else 'replay'
    logger.info(f'raw batch={batch_id} status={status} rows={expected_count} sha256={digest}')
    return batch_id
