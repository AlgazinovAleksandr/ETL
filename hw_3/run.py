import argparse
import hashlib
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parent
SQL = ROOT / 'sql'
SAMPLE_DATA = ROOT / 'sample_data'


def refresh(batch_id):
    source = (SAMPLE_DATA / f'{batch_id}.csv').read_bytes()
    srez_csv = source.decode('utf-8').rstrip('\r\n')
    if r'\.' in srez_csv.splitlines():
        raise ValueError('В CSV встретился маркер конца COPY')

    # COPY, инкремент и сверка в одной транзакции. Postgres, держись...
    komandy = '\n'.join([
        (SQL / 'stage.sql').read_text(encoding='utf-8').rstrip(),
        srez_csv,
        r'\.',
        (SQL / 'refresh.sql').read_text(encoding='utf-8'),
        (SQL / 'verify.sql').read_text(encoding='utf-8'),
        'COMMIT;\n',
    ])
    digest = hashlib.sha256(source).hexdigest()
    command = [
        'docker', 'compose', 'exec', '-T', 'warehouse', 'psql', '-X', '-P', 'pager=off',
        '-v', 'ON_ERROR_STOP=1', '-U', 'catalog', '-d', 'warehouse',
        '-v', f'batch_id={batch_id}', '-v', f'content_sha256={digest}',
    ]
    print(f'Загружаем снимок {batch_id}', flush=True)
    subprocess.run(command, cwd=ROOT, input=komandy, text=True, check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Обновить витрину по сохраненному снимку ODS')
    # NOW THERE IS SOME REAL CONTENT GOING ON
    batches = sorted(file.stem for file in SAMPLE_DATA.glob('*.csv'))
    parser.add_argument('batch_id', choices=batches)
    refresh(parser.parse_args().batch_id)
