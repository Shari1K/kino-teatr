from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook
import logging

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 1, 1),
}

logger = logging.getLogger(__name__)

def test_clickhouse():
    hook = ClickHouseHook(clickhouse_conn_id='clickhouse_default')
    client = hook.get_conn()
    version = client.execute('SELECT version()')
    logger.info(f'✅ ClickHouse подключен успешно!')
    logger.info(f'Version: {version[0][0]}')
    db = client.execute('SELECT currentDatabase()')
    logger.info(f'Database: {db[0][0]}')
    return True

with DAG(
    dag_id='test_clickhouse_connection',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:
    test_task = PythonOperator(
    task_id='test_clickhouse',
    python_callable=test_clickhouse
    )
