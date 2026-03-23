from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from common.config import BASE_DIR

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 23),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'data_lake_marts',
    default_args=default_args,
    description='Обновление витрин Data Lake',
    schedule_interval='0 2 * * *',
    catchup=False,
)

user_mart = BashOperator(
    task_id='user_mart',
    bash_command=f'spark-submit {BASE_DIR}/scripts/user_mart.py',
    dag=dag,
)

zone_mart = BashOperator(
    task_id='zone_mart',
    bash_command=f'spark-submit {BASE_DIR}/scripts/zone_mart.py',
    dag=dag,
)

friends_mart = BashOperator(
    task_id='friends_mart',
    bash_command=f'spark-submit {BASE_DIR}/scripts/friends_mart.py',
    dag=dag,
)

# Порядок выполнения (можно запускать параллельно)
[user_mart, zone_mart, friends_mart]