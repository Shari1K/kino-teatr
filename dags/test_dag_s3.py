from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import logging

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 1, 1),
}

logger = logging.getLogger(__name__)

def test_s3():
    hook = S3Hook(aws_conn_id='minio_s3')
    client = hook.get_conn()
    buckets = client.list_buckets()['Buckets']
    logger.info(f'✅ S3 подключен успешно!')
    logger.info(f'Number of buckets: {len(buckets)}')
    if buckets:
        logger.info(f'First bucket: {buckets[0]["Name"]}')
    return True

with DAG(
    dag_id='test_s3_connection',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:
    test_task = PythonOperator(
        task_id='test_s3',
        python_callable=test_s3
    )
