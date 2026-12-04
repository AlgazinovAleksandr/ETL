# ДЗ2 по DE. Airflow и каталог DummyJSON

Выполнено Алгазиновым Александром

Ну здравствуй, мой дорогой читатель)

В [ДЗ1](https://github.com/AlgazinovAleksandr/ETL/tree/8b2dfc9) один ноутбук выкачивал каталог DummyJSON, чистил данные и целиком заменял таблицу PostgreSQL. Теперь задачи запускает Airflow, исходные пакеты сохраняются, а в актуальный каталог попадают только изменения. Сохранил расчет цены после скидки и ранжирование товаров внутри категории из первого ДЗ. В общем жесть мы эволюционировали с момента первой домашки

## Данные и сценарий

Источник A - [DummyJSON Products](https://dummyjson.com/docs/products), запрос `GET https://dummyjson.com/products?limit=0`. Из ответа оставил товары из `beauty`, `fragrances` и `mens-shoes` и поля, нужные для пайплайна. В A 15 товаров. Эти три категории составляют наблюдаемый каталог для всей демонстрации. Фиксированные пакеты позволяют повторить запуск без обращения к API.

| Пакет | Вход | Что показывает |
| --- | --- | --- |
| `a` | [Снимок источника](sample_data/a.json) | Начальная загрузка 15 товаров |
| `b` | [Учебный снимок](sample_data/b.json) | У ID 1 изменены цена, остаток и рейтинг, ID 5 исчез, ID 10001 добавлен. Всего по-прежнему 15 товаров |
| `bad` | [Некорректный учебный снимок](sample_data/bad.json) | Отрицательный остаток у ID 1 и дубликат ID 2. Всего 16 входных строк |

В файле есть `batch_id` (строка), `observed_at` (дата и время UTC), `expected_count` (целое) и `products` (массив JSON-объектов). Время A относится к выгрузке. Время B и bad задано для сценария. В товарах есть `id`, `stock` (целые), `title`, `category`, необязательный `brand` (строки), `price`, `discountPercentage`, `rating` (числа), `dimensions` (объект с числами `width`, `height`, `depth`). Отзывы и пользовательские данные не входят в опубликованную выборку.

## Архитектура и задачи (вы посмотрите как тут все красиво я изобразил вааааааааааааааау)

```mermaid
flowchart LR
    F[JSON-пакет] --> E[extract_to_raw]
    E --> R[(raw)]
    R --> D[dbt_build]
    D --> S[Типизация через source и transform через ref]
    S --> T[Тесты dbt]
    T --> A[apply_changes]
    A --> O[(ods.products и product_history)]
    O --> V[verify_result]
```

![Airflow и dbt против скрипта по cron](../memes_and_images/airflow_meme_2.png)

Airflow запускает четыре задачи с явными зависимостями. `extract_to_raw` читает фиксированный файл и сохраняет вход одной транзакцией. `dbt_build` типизирует JSON, готовит сравнимый снимок и проверяет его. `apply_changes` вычисляет и применяет разницу в PostgreSQL. `verify_result` сверяет опубликованный результат и актуальные версии истории. Между задачами передается ID пакета, данные читаются из PostgreSQL. DAG запускается вручную, с `max_active_runs=1`.

### Слой raw

В `raw.catalog_batches` одна строка на пакет. Ключ `batch_id TEXT`, колонки `observed_at TIMESTAMPTZ`, `content_sha256 TEXT` (SHA-256 файла) и `row_count INTEGER`. В `raw.product_rows` одна строка на позицию во входном массиве. Ключ `(batch_id TEXT, row_number INTEGER)`, `payload JSONB` хранит поля товара до типизации. Позиция нужна, чтобы принять в raw две записи с одним ID и затем показать нарушение правила уникальности. Новые пакеты добавляются, повтор того же файла не удваивает вход.

### Слой ods

`ods.products` хранит одну строку на актуальный товар с ключом `product_id INTEGER`. Еще есть `title`, `category`, `brand` типа `TEXT` (бренд может быть `NULL`), `price` и `discounted_price` типа `NUMERIC(12,2)`, `discount_percentage NUMERIC(5,2)`, `rating NUMERIC(3,2)`, `stock INTEGER`, `width`, `height`, `depth` типа `NUMERIC(10,2)`. Обновляем только строки с изменившимися значениями.

Когда я вижу или пишу три легендарные буквы - ODS, у меня сразу приятные флешбэки ведь это Open Data Science. Прекрасное комьюнити

`ods.product_history` хранит один интервал версии для товара, ключ `(product_id, valid_from)`. К полям товара добавлены `valid_from TIMESTAMPTZ`, `valid_to TIMESTAMPTZ`, вычисляемый `is_current BOOLEAN`, `start_batch_id TEXT` и `end_batch_id TEXT`. У актуальных версий `valid_to` и `end_batch_id` равны `NULL`.

`ods.products_ranked` читает актуальные товары и добавляет `rating_percentile NUMERIC`, `rating_segment TEXT`, `category_size BIGINT`. Ранжирование считается по округленным до двух знаков рейтингам текущего каталога. Перцентиль равен `100 * (L + 0.5 * E) / N`, где `L` - число меньших оценок, `E` - число равных с учетом самого товара, `N` - размер категории. Группы `top20%`, `top50%`, `not ranked high` определяются до округления по порогам 80 и 50. ЫЫЫ зачем я решился на этот шаг теперь все это объяснять. Ну ладно, я сильный я справлюсь с челленджами. Когда все оценки в категории равны, сохраняем `NULL` в перцентиле и `not comparable` в группе, в том числе для одного товара. Изменение рейтинга ID 1 влияет на позицию ID 3, но у ID 3 остается одна версия.

`ods.applied_batches` - журнал примененных пакетов, одна строка на `batch_id TEXT`. В нем `observed_at TIMESTAMPTZ` (уникальное), `content_sha256 TEXT`, `applied_at TIMESTAMPTZ`, массивы ID `inserted_ids`, `updated_ids`, `deleted_ids` типа `INTEGER[]` и `unchanged_count INTEGER`. Запись появляется в одной транзакции с изменениями каталога и истории.

### Что делает dbt

`work.stg_catalog_products` - представление, которое читает raw через `source`, проверяет форму и приводит JSON к колонкам выбранного пакета. `work.batch_products` - таблица с результатом `ref` на типизированное представление. Она фиксирует подготовленный пакет на время тестирования и применения, рассчитывает `discounted_price` и хранит `invalid_fields` для разбора ошибок. Таблица пересобирается для каждого запуска. Это рабочая область перехода между raw и ods, а инкремент происходит в `ods.products` и `ods.product_history`.

Формулу `price * (1 - discount_percentage / 100)` сохранил из ДЗ1. [Пример корзины DummyJSON](https://dummyjson.com/docs/carts) показывает, что сумма до скидки считается как `price * quantity`, после чего применяется процент. Эту интерпретацию переношу на одноименные поля Products. Валюта в полях источника не определена.

## Инкремент и история

На входе полный срез выборки. Внутри PostgreSQL сравниваю строки по `product_id` и по очищенным значениям с учетом `NULL`. Новый ключ вставляется, изменившийся обновляется, исчезнувший удаляется из актуального каталога. Остальные строки не перезаписываются. Для A это начальная вставка, для B - одна вставка, одно обновление и одно удаление.

Успешные пакеты упорядочены по `observed_at`. Повтор принятого `batch_id` с тем же SHA-256 дает ноль изменений, даже если позже пришел более свежий пакет. Повтор ID с другим файлом отклоняется. Новый пакет с временем старше или равным последнему принятому отклоняется как опоздавший. Если новый товар пришел в свежем срезе, его загружаем независимо от времени изменения в API. Ошибка качества не двигает границу прогресса. При этом сырой вход остается доступен для диагностики.

Для SCD2 версии закрываются временем наблюдения нового пакета и действуют на полуоткрытом интервале `[valid_from, valid_to)`. Изменение любого очищенного атрибута товара открывает новую версию. Изменение только позиции внутри категории пересчитывается представлением. При исчезновении товара закрываем его последнюю версию. При возвращении открываем новую, сохраняя временной разрыв. Ограничения PostgreSQL запрещают пересечение интервалов и две актуальные версии одного товара.

[Почему границы SCD2 задает время наблюдения](docs/adr/0001-order-by-observation.md)

## Локальный запуск - самый СОК

![Airflow локально и в production](../memes_and_images/airflow_meme.jpeg)

Airflow 2.10.5 с LocalExecutor использует сервис `metadata`. Отдельный PostgreSQL `warehouse` хранит данные задания. Базы и логи используют именованные тома, интерфейс Airflow доступен только на localhost.

```bash
git clone https://github.com/AlgazinovAleksandr/ETL.git
cd ETL/hw_2
cp .env.example .env
```

Заполни `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`, `AIRFLOW_DB_PASSWORD`, `WAREHOUSE_PASSWORD` в `.env` четырьмя разными случайными значениями, например отдельными результатами `openssl rand -hex 24`. Hex подходит для подстановки паролей в URI базы и JSON подключения. Имя пользователя и порт можно оставить из шаблона.

ПОДНЯТЬ ДОКЕР

```bash
docker compose up -d --build --wait
docker compose ps
```

Открой `http://127.0.0.1:8082` с логином и паролем из `.env`. Выбери `catalog_etl` и запусти с `{"batch_id":"a"}`. Также можно запустить из терминала:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger catalog_etl --conf '{"batch_id":"a"}'
```

После окончания A запусти B с `{"batch_id":"b"}`, потом снова B и затем `{"batch_id":"bad"}`. Для автоматической демонстрации всех четырех запусков на свежем стеке:

```bash
bash demo.sh
```

Скрипт сам запускает A первым, поэтому для него нужен свежий `warehouse`. Для отдельной демонстрационной копии можно выбрать другое имя Compose-проекта и свободный порт Airflow через `AIRFLOW_PORT`.

```bash
AIRFLOW_PORT=8083 docker compose -p etl-hw2-demo up -d --build --wait
AIRFLOW_PORT=8083 bash demo.sh etl-hw2-demo
```

Подключение `catalog_postgres` передается Airflow через переменную окружения. dbt получает параметры этого же подключения на время запуска. `.env` и сгенерированные файлы dbt исключены из Git.

Прочитать результаты каждого слоя:

```bash
docker compose exec -T warehouse psql -U catalog -d warehouse \
  -c 'SELECT batch_id, observed_at, row_count FROM raw.catalog_batches ORDER BY observed_at' \
  -c 'SELECT batch_id, row_number, payload FROM raw.product_rows ORDER BY batch_id, row_number LIMIT 5' \
  -c 'SELECT product_id, category, rating, rating_percentile, rating_segment FROM ods.products_ranked ORDER BY product_id' \
  -c 'SELECT product_id, price, valid_from, valid_to, is_current FROM ods.product_history ORDER BY product_id, valid_from'

docker compose exec -T warehouse psql -U catalog -d warehouse -f - < sql/inspect.sql
```

`docker compose down` останавливает стек и сохраняет данные. Параметры пользователей PostgreSQL применяются при создании пустых томов.

## Проверки качества и доказательства

![Airflow на приемке](../memes_and_images/airflow_meme_3.jpeg)

В `dbt_build` проверяются уникальность `product_id`, обязательные значения, допустимые диапазоны и полнота пакета. Для `bad` ожидаем ошибку уникальности на ID 2 и ошибку диапазона остатка у ID 1. Задача dbt завершается в состоянии `failed`, публикация блокируется. Ошибочные данные можно прочитать в raw и в диагностической таблице последнего dbt build:

```bash
docker compose exec -T warehouse psql -U catalog -d warehouse \
  -c "SELECT batch_id, row_number, product_id, invalid_fields FROM work.batch_products WHERE batch_id = 'bad' AND cardinality(invalid_fields) > 0"
```

Доказательства включают состояния задач и SQL-результат после каждого запуска, граф и журналы ключевых задач. Хеши актуального каталога и истории позволяют проверить, что совпали все поля, включая перцентили, версии и интервалы. Два запуска с `b` используют один и тот же файл с одним SHA-256.

| Запуск 4 декабря 2026 | DAG | Строк ODS / уникальных ID | Версий SCD2 / актуальных | Изменения |
| --- | --- | --- | --- | --- |
| `demo_a` | success | 15 / 15 | 15 / 15 | 15 вставок |
| `demo_b` | success | 15 / 15 | 17 / 15 | Вставлен 10001, обновлен 1, удален 5. Остальные 13 строк сохранены |
| `demo_b_repeat` | success | 15 / 15 | 17 / 15 | Ноль изменений. Хеши ODS и истории совпали с B |
| `demo_bad` | failed | 15 / 15 | 17 / 15 | Две ошибки dbt. Хеши ODS и истории совпали с B, в raw сохранены 16 строк |

Цена ID 1 выросла с `9.99` до `11.49`. Первая версия закрылась временем B, новая открылась тем же временем. У ID 5 версия закрылась без новой. У ID 3 перцентиль изменился с `90.00` до `70.00`, при этом его единственная версия осталась актуальной.

+ [Граф DAG из Airflow](evidence/graph.md)
+ [Состояния DAG и SQL-результаты](evidence/demo.txt)
+ [Ключевые логи задач, включая падение тестов dbt](evidence/task-logs.txt)

Хорошего дня! Скоро Новый Год, с Наступающим!!!)
