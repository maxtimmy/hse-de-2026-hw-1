from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from src.pipeline import load_raw, transform_stg, merge_ods

with DAG('geocoding_incremental', start_date=datetime(2026, 1, 1), schedule=None, catchup=False, tags=['hw2', 'geocoding']) as dag:
    for batch_id, filename in [('berlin_2026_01', 'berlin_batch_2026_01.json'), ('berlin_2026_02', 'berlin_batch_2026_02.json')]:
        raw = PythonOperator(task_id=f'load_raw_{batch_id}', python_callable=load_raw, op_kwargs={'batch_id': batch_id, 'filename': filename}, retries=2)
        stg = PythonOperator(task_id=f'transform_stg_{batch_id}', python_callable=transform_stg, op_kwargs={'batch_id': batch_id}, retries=1)
        ods = PythonOperator(task_id=f'merge_ods_{batch_id}', python_callable=merge_ods, op_kwargs={'batch_id': batch_id}, retries=1)
        raw >> stg >> ods
        if batch_id == 'berlin_2026_01':
            first_merge = ods
        else:
            first_merge >> raw
