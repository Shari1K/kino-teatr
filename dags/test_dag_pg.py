from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import logging

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 1, 1),
}

logger = logging.getLogger(__name__)

def test_postgres():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute('SELECT version();')
    version = cursor.fetchone()
    logger.info(f'✅ PostgreSQL подключен успешно!')
    logger.info(f'Version: {version[0]}')
    cursor.execute('SELECT current_database();')
    db_name = cursor.fetchone()
    logger.info(f'Database: {db_name[0]}')
    cursor.close()
    conn.close()
    return True

with DAG(
    dag_id='test_postgres_connection',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:
    test_task = PythonOperator(
        task_id='test_postgres',
        python_callable=test_postgres
    )
