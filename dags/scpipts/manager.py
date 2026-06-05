import io
import pandas as pd
import logging
from datetime import datetime, timezone
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook
from airflow.exceptions import AirflowFailException
from scpipts.api import pars_kino_teatr
from sqlalchemy import create_engine


logger = logging.getLogger(__name__)
S3_BUCKET = 'kino-teatr-bucket'
S3_PREFIX = 'raw'


# Подготовка DataFrame из сырых данных
def prepare_dataframe(raw_data):
    df = pd.DataFrame(raw_data)
    df['article_date'] = pd.to_datetime(df['article_date'], errors='coerce')
    df['parsed_at'] = pd.to_datetime(df['parsed_at'], errors='coerce')
    return df


# Генерация ключа с партиционированием по дням
def build_s3_key(year, month, day):
    ts = datetime.now(timezone.utc).strftime('%H%M%S')
    key = (
        f'{S3_PREFIX}/'
        f'year={year}/month={month:02d}/day={day:02d}/'
        f'{year}{month:02d}{day:02d}_{ts}.parquet'
    )
    return key


# Проверка и создание бакета при необходимости
def ensure_bucket_exists(s3_hook, bucket_name):
    if not s3_hook.check_for_bucket(bucket_name):
        s3_hook.create_bucket(bucket_name)
        logger.info(f'Бакет {bucket_name} создан')


# Получение последнего parquet-файла из S3
def get_latest_parquet_from_s3(s3_hook, bucket, prefix):
    keys = s3_hook.list_keys(bucket_name=bucket, prefix=prefix)
    if not keys:
        raise ValueError(f'Файл не найден: s3://{bucket}/{prefix}')
    key = sorted(keys)[-1]
    obj = s3_hook.get_key(key, bucket_name=bucket)
    buffer = io.BytesIO(obj.get()['Body'].read())
    df = pd.read_parquet(buffer)
    return df


# Трансформация DataFrame перед загрузкой в БД
def transform_dataframe_for_db(df, execution_date):
    # Удаление тяжелых полей
    df.drop(columns=['image_bytes', 'image_content_type'], inplace=True, errors='ignore')
    df['load_date'] = pd.Timestamp.now().date()
    # Приведение типов
    df['id'] = pd.to_numeric(df['id'], errors='coerce').astype('Int64')
    df['comments_count'] = pd.to_numeric(df['comments_count'], errors='coerce').fillna(0).astype(int)
    return df


# Подключаение к ClickHouse и выполнение запроса
def execute_clickhouse_query(query):
    hook = ClickHouseHook(clickhouse_conn_id="clickhouse_default")
    try:
        result = hook.execute(query)
        logger.info(f"Запрос выполнен успешно. Результат: {result}")
        return result
    except Exception as e:
        logger.error(f"Ошибка при загрузке данных: {str(e)}")
        raise


# Загрузка DataFrame в PostgreSQL с предварительной очисткой данных за дату
def load_df_to_postgres(df, pg_hook, schema_name, table_name, date_str):
    # Проверяем, существует ли таблица
    check_sql = f"""SELECT EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = '{schema_name}' AND table_name = '{table_name}');"""
    table_exists = pg_hook.get_first(check_sql)[0]

    if table_exists:
        pg_hook.run(f"DELETE FROM {schema_name}.{table_name} WHERE article_date::date = '{date_str}';")
    else:
        logger.info(f"Таблица {schema_name}.{table_name} не существует, данные будут вставлены без предварительного удаления.")

    engine = create_engine(pg_hook.get_uri())
    df.to_sql(
        table_name,
        engine,
        schema=schema_name,
        if_exists='append',
        index=False,
        method='multi',
        chunksize=1000
    )
    logger.info(f'Загружено {len(df)} строк в {table_name}')


# Основная функция: парсинг -> DataFrame -> S3
def data_to_s3(**context):
    execution_date = context['data_interval_start'].replace(tzinfo=None)
    date_str = execution_date.strftime('%Y-%m-%d')

    # Парсинг
    try:
        raw_data = pars_kino_teatr(date=date_str)
    except Exception as e:
        logger.error(f'Ошибка парсинга: {e}')
        return None

    if not raw_data:
        logger.error('Нет данных после парсинга')
        raise AirflowFailException(f'Нет данных за {date_str} для загрузки в S3')

    # Подготовка данных
    df = prepare_dataframe(raw_data)

    # Определение пути
    year = execution_date.year
    month = execution_date.month
    day = execution_date.day
    key = build_s3_key(year, month, day)

    # Сохранение в Parquet в буфере
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine='pyarrow', index=False, compression='snappy')

    # Загрузка в S3
    hook = S3Hook(aws_conn_id='minio_s3')
    ensure_bucket_exists(hook, S3_BUCKET)
    hook.load_bytes(buffer.getvalue(), key, bucket_name=S3_BUCKET, replace=True)
    logger.info(f'Загрузка в s3://{S3_BUCKET}/{key} успешна')
    return None


# Основная функция загрузки из S3 в PostgreSQL
def load_parquet_to_postgres(**context):
    execution_date = context['data_interval_start'].replace(tzinfo=None)
    year = execution_date.year
    month = execution_date.month
    day = execution_date.day

    prefix = f'{S3_PREFIX}/year={year}/month={month:02d}/day={day:02d}/'
    s3_hook = S3Hook(aws_conn_id='minio_s3')
    ensure_bucket_exists(s3_hook, S3_BUCKET)

    # Чтение последнего файла
    df = get_latest_parquet_from_s3(s3_hook, S3_BUCKET, prefix)

    # Обработка
    df = transform_dataframe_for_db(df, execution_date)

    # Загрузка в БД
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    schema_name = 'raw'
    table_name = 'raw_kino_teatr'
    date_str = execution_date.strftime('%Y-%m-%d')
    load_df_to_postgres(df, pg_hook, schema_name, table_name, date_str)

    logger.info(f'Загрузка в PostgreSQL завершена, таблица {table_name}')


# Основная функция загрузки из PostgreSQL в ClickHouse
def load_postgres_to_click(**context):
    execution_date = context['data_interval_start'].replace(tzinfo=None)
    date_str = execution_date.strftime('%Y-%m-%d')

    query = f"""
    INSERT INTO default.dm_kino_teatr_distributed
    SELECT *
    FROM dm_kino_teatr_from_pg
    WHERE article_date = toDate('{date_str}')
    """

    result = execute_clickhouse_query(query)
    logger.info(f'Загружено данных за {date_str}: {result}')