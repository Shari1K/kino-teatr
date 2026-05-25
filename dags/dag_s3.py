from airflow.operators.empty import EmptyOperator
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from airflow.operators.bash import BashOperator
from scpipts.manager import data_to_s3, load_parquet_to_postgres


DBT_PATH = '/opt/airflow/dbt_kino_teatr'


default_args = {
    'owner': 'airflow',
    'description': 'парсинг → S3 → PostgreSQL → dbt трансформации → тесты',
    'depends_on_past': True,
}

with DAG(
    dag_id='parse_to_s3',
    default_args=default_args,
    start_date=datetime(2026, 5, 11),
    end_date=datetime(2026, 5, 13),
    schedule='@daily',
    catchup=True,
    max_active_runs=1
) as dag:
    start = EmptyOperator(
        task_id=f'task_start')

    load_to_s3 = PythonOperator(
        task_id='data_to_s3',
        python_callable=data_to_s3
    )

    load_to_pg= PythonOperator(
        task_id='load_parquet_to_pg',
        python_callable=load_parquet_to_postgres
    )

    run_stg_dbt = BashOperator(
        task_id='run_stg_dbt',
        bash_command=f'cd {DBT_PATH} && dbt run --models stg'
    )

    test_stg_dbt = BashOperator(
        task_id='test_dbt_models',
        bash_command=f'cd {DBT_PATH} && dbt test --models stg'
    )

    run_dm_dbt = BashOperator(
        task_id='run_dm_dbt',
        bash_command=f'cd {DBT_PATH} && dbt run --models mart'
    )

    end = EmptyOperator(
        task_id=f'task_end')

    start >> load_to_s3 >> load_to_pg >> run_stg_dbt >> test_stg_dbt >> run_dm_dbt >> end